/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	infrav1 "github.com/sean/workerset-operator/api/v1"
)

// WorkerSetReconciler reconciles a WorkerSet object
type WorkerSetReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=infra.sean.dev,resources=workersets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=infra.sean.dev,resources=workersets/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=infra.sean.dev,resources=workersets/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups="",resources=services,verbs=get;list;watch;create;update;patch;delete

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
// TODO(user): Modify the Reconcile function to compare the state specified by
// the WorkerSet object against the actual cluster state, and then
// perform operations to make the cluster state reflect the state specified by
// the user.
//
// For more details, check Reconcile and its Result here:
// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.25.0/pkg/reconcile
func (r *WorkerSetReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	var ws infrav1.WorkerSet
	if err := r.Get(ctx, req.NamespacedName, &ws); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	if !ws.DeletionTimestamp.IsZero() {
		if controllerutil.ContainsFinalizer(&ws, vmFinalizer) {
			if err := r.deleteVM(ctx, &ws); err != nil {
				return ctrl.Result{}, err
			}
			controllerutil.RemoveFinalizer(&ws, vmFinalizer)
			if err := r.Update(ctx, &ws); err != nil {
				return ctrl.Result{}, err
			}
			log.Info("VM cleaned up, finalizer removed")
		}
		return ctrl.Result{}, nil
	}

	if !controllerutil.ContainsFinalizer(&ws, vmFinalizer) {
		controllerutil.AddFinalizer(&ws, vmFinalizer)
		if err := r.Update(ctx, &ws); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, nil
	}

	if err := r.ensureVM(ctx, &ws); err != nil {
		return ctrl.Result{}, err
	}

	newSvc, err := r.desiredService(ctx, &ws)
	if err != nil {
		return ctrl.Result{}, err
	}

	var existingSvc corev1.Service
	err = r.Get(ctx, types.NamespacedName{Namespace: newSvc.Namespace, Name: newSvc.Name}, &existingSvc)
	if err != nil && apierrors.IsNotFound(err) {
		if err := r.Create(ctx, newSvc); err != nil {
			return ctrl.Result{}, err
		}
	} else if err != nil {
		return ctrl.Result{}, err
	}

	//pods logic
	var pods corev1.PodList
	if err := r.List(ctx, &pods, client.InNamespace(ws.Namespace)); err != nil {
		return ctrl.Result{}, err
	}

	mine := map[string]*corev1.Pod{}
	for i := range pods.Items {
		if metav1.IsControlledBy(&pods.Items[i], &ws) {
			mine[pods.Items[i].Name] = &pods.Items[i]
		}
	}

	// gang logic: the ranks form one process group, so they live and die together.
	// The Ready condition from the last reconcile is our memory of "the group formed".
	readyCond := meta.FindStatusCondition(ws.Status.Conditions, conditionReady)
	wasReady := readyCond != nil && readyCond.Status == metav1.ConditionTrue
	restarting := readyCond != nil && readyCond.Reason == reasonRestarting

	var ready, present, terminating, broken int32
	for name, pod := range mine {
		idx, err := strconv.Atoi(strings.TrimPrefix(name, ws.Name+"-worker-"))
		switch {
		case !pod.DeletionTimestamp.IsZero():
			terminating++
		case err != nil || int32(idx) >= ws.Spec.Replicas:
			broken++ //extra pod after a scale down
		case pod.Labels[worldSizeLabel] != strconv.Itoa(int(ws.Spec.Replicas)):
			broken++ //this rank started with an old WORLD_SIZE
		case pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded:
			broken++ //the process of this rank exited
		default:
			present++
			if pod.Status.Phase == corev1.PodRunning {
				ready++
			}
		}
	}
	if wasReady && (present < ws.Spec.Replicas || terminating > 0) {
		broken++ //a rank that was part of the group is gone
	}

	if broken > 0 {
		for _, pod := range mine {
			if !pod.DeletionTimestamp.IsZero() {
				continue
			}
			log.Info("Deleting Pod for gang restart", "pod", pod.Name)
			if err := r.Delete(ctx, pod); client.IgnoreNotFound(err) != nil {
				return ctrl.Result{}, err
			}
		}
		if !restarting { //count one restart, also if we run this branch again before the cache catches up
			ws.Status.Restarts++
		}
		return ctrl.Result{}, r.updateStatus(ctx, &ws, 0, metav1.ConditionFalse, reasonRestarting, "A rank was lost, all ranks restart together")
	}

	if terminating > 0 { //old ranks must be gone before the new group forms, the pod delete events call us again
		return ctrl.Result{}, r.updateStatus(ctx, &ws, 0, metav1.ConditionFalse, reasonRestarting, "Waiting for old ranks to terminate")
	}

	for i := int32(0); i < ws.Spec.Replicas; i++ {
		name := fmt.Sprintf("%s-worker-%d", ws.Name, i)
		_, found := mine[name]
		switch {
		case !found: //if this pod is not found, we want to create it
			newPod := desiredPod(&ws, name, int(i))                                     //a function we implement downstairs
			if err := ctrl.SetControllerReference(&ws, &newPod, r.Scheme); err != nil { //tell our controller this pod now exists and is assigned to this workerset
				return ctrl.Result{}, err
			}
			log.Info("creating pod", "pod", name)
			err := r.Create(ctx, &newPod) // actually create the pod
			if err == nil {
				continue
			}
			if !apierrors.IsAlreadyExists(err) {
				return ctrl.Result{}, err
			}
			var existing corev1.Pod
			if err := r.Get(ctx, types.NamespacedName{Namespace: ws.Namespace, Name: name}, &existing); err != nil {
				return ctrl.Result{}, err
			}
			switch {
			case metav1.IsControlledBy(&existing, &ws):

			case metav1.GetControllerOf(&existing) != nil:
				log.Info("pod owned by another controller", "pod", name)
			default:
				if err := ctrl.SetControllerReference(&ws, &existing, r.Scheme); err != nil { //tell our controller this pod now exists and is assigned to this workerset
					return ctrl.Result{}, err
				}
				log.Info("adopting orphaned pod", "pod", name)
				if err := r.Update(ctx, &existing); err != nil {
					return ctrl.Result{}, err
				}
			}
		}
	}

	//all done reconciling
	if ready == ws.Spec.Replicas {
		return ctrl.Result{}, r.updateStatus(ctx, &ws, ready, metav1.ConditionTrue, reasonAllRanksRunning, "All ranks run")
	}
	return ctrl.Result{}, r.updateStatus(ctx, &ws, ready, metav1.ConditionFalse, reasonStarting, "Waiting for all ranks to run")
} //if you return a non-nil error, the controller will retry

const (
	conditionReady        = "Ready"
	reasonStarting        = "Starting"
	reasonAllRanksRunning = "AllRanksRunning"
	reasonRestarting      = "Restarting"
)

// updateStatus writes readyReplicas and the Ready condition to the status subresource
func (r *WorkerSetReconciler) updateStatus(ctx context.Context, ws *infrav1.WorkerSet, ready int32, status metav1.ConditionStatus, reason, message string) error {
	ws.Status.ReadyReplicas = ready
	meta.SetStatusCondition(&ws.Status.Conditions, metav1.Condition{
		Type:               conditionReady,
		Status:             status,
		Reason:             reason,
		Message:            message,
		ObservedGeneration: ws.Generation,
	})
	return r.Status().Update(ctx, ws) //make an http request to the Kube api server to update etcd, if fail try again
}

// SetupWithManager wires up the watches: For = the object we reconcile,
// Owns = child objects whose changes requeue their owner.
func (r *WorkerSetReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&infrav1.WorkerSet{}).
		Owns(&corev1.Pod{}).
		Owns(&corev1.Service{}).
		Named("workerset").
		Complete(r)
}
