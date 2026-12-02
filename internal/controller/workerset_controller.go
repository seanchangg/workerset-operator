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

const vmFinalizer = "infra.sean.dev/vm-cleanup"
const fakeCloudNS = "fake-cloud"

func vmKey(ws *infrav1.WorkerSet) types.NamespacedName {
	return types.NamespacedName{
		Namespace: fakeCloudNS,
		Name:      "vm-" + ws.Namespace + "-" + ws.Name,
	}
}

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

	var ready int32
	for i := int32(0); i < ws.Spec.Replicas; i++ {
		name := fmt.Sprintf("%s-worker-%d", ws.Name, i)
		pod, found := mine[name]
		switch {
		case !found: //if this pod is not found, we want to create it
			newPod := desiredPod(&ws, name)                                             //a function we implement downstairs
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
				log.Info("pod owned by another controller", "pod", pod.Name)
			default:
				if err := ctrl.SetControllerReference(&ws, &existing, r.Scheme); err != nil { //tell our controller this pod now exists and is assigned to this workerset
					return ctrl.Result{}, err
				}
				log.Info("adopting orphaned pod", "pod", name)
				if err := r.Update(ctx, &existing); err != nil {
					return ctrl.Result{}, err
				}
			}
		case pod.Status.Phase == corev1.PodRunning:
			ready++
		}
	}

	for name, pod := range mine {
		idx, err := strconv.Atoi(strings.TrimPrefix(name, ws.Name+"-worker-"))
		if err != nil || int32(idx) >= ws.Spec.Replicas {
			log.Info("deleting extra pod", "pod", pod.Name)
			if err := r.Delete(ctx, pod); client.IgnoreNotFound(err) != nil {
				return ctrl.Result{}, err
			}
		}
	}

	ws.Status.ReadyReplicas = ready                     //all done reconciling
	if err := r.Status().Update(ctx, &ws); err != nil { //make an http request to the Kube api server to update etcd, if fail try again
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
} //if you return a non-nil error, the controller will retry

func desiredPod(ws *infrav1.WorkerSet, name string) corev1.Pod {
	return corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ws.Namespace,
			Labels:    map[string]string{"workerset": ws.Name},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:    "worker",
				Image:   ws.Spec.Image,
				Command: []string{"sh", "-c", "echo worker up; sleep infinity"},
			}},
		},
	}
}

func (r *WorkerSetReconciler) deleteVM(ctx context.Context, ws *infrav1.WorkerSet) error {
	key := vmKey(ws)
	cm := corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      key.Name,
			Namespace: key.Namespace,
		},
	}
	logf.FromContext(ctx).Info("Deleting fake VM", "vm", key.Name)
	return client.IgnoreNotFound(r.Delete(ctx, &cm)) //in real life we would have to actually close the VM but here we just remove it from the map cuz it's fake
}

// in this implementation each workerset gets 1 vm for learning purposes, so this function is a simple way to check if
// the VM exists and create it if not
func (r *WorkerSetReconciler) ensureVM(ctx context.Context, ws *infrav1.WorkerSet) error {
	key := vmKey(ws)
	var cm corev1.ConfigMap
	err := r.Get(ctx, key, &cm)
	if err == nil { //already exists
		return nil
	}
	if !apierrors.IsNotFound(err) { //random error
		return err
	}
	cm = corev1.ConfigMap{ //a config map is basically just a wrapper class around some key:value struct that we define
		//in this case we have a metadata field and a data field, each of which are maps themselves
		ObjectMeta: metav1.ObjectMeta{
			Name:      key.Name,
			Namespace: key.Namespace,
			Labels: map[string]string{
				"owner-namespace": ws.Namespace,
				"owner-name":      ws.Name,
			},
		},
		Data: map[string]string{"gpus": "8", "status": "running"},
	}
	logf.FromContext(ctx).Info("creating fake VM", "vm", key.Name)
	if err := r.Create(ctx, &cm); err != nil && !apierrors.IsAlreadyExists(err) { //create config map and register it in etcd through r(api server)
		return err
	}
	return nil
}

// SetupWithManager wires up the watches: For = the object we reconcile,
// Owns = child objects whose changes requeue their owner.
func (r *WorkerSetReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&infrav1.WorkerSet{}).
		Owns(&corev1.Pod{}).
		Named("workerset").
		Complete(r)
}
