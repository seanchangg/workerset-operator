package controller

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	infrav1 "github.com/sean/workerset-operator/api/v1"
)

const vmFinalizer = "infra.sean.dev/vm-cleanup"
const fakeCloudNS = "fake-cloud"

func vmKey(ws *infrav1.WorkerSet) types.NamespacedName {
	return types.NamespacedName{
		Namespace: fakeCloudNS,
		Name:      "vm-" + ws.Namespace + "-" + ws.Name,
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
