package controller

import (
	"context"

	infrav1 "github.com/sean/workerset-operator/api/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

func svcKey(ws *infrav1.WorkerSet) types.NamespacedName {
	return types.NamespacedName{
		Namespace: ws.Namespace,
		Name:      "svc-" + ws.Namespace + "-" + ws.Name,
	}
}

func (r *WorkerSetReconciler) desiredService(ctx context.Context, ws *infrav1.WorkerSet) (*corev1.Service, error) {
	key := svcKey(ws)
	labels := map[string]string{
		"app": ws.Name,
	}
	svc := corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      key.Name,
			Namespace: key.Namespace,
			Labels:    labels,
		},
		Spec: corev1.ServiceSpec{
			ClusterIP: "None", //makes it headless
			Selector:  labels,
			Type:      corev1.ServiceTypeClusterIP,
			Ports: []corev1.ServicePort{
				{
					Name:       "http",
					Protocol:   corev1.ProtocolTCP,
					Port:       80,
					TargetPort: intstr.FromInt(8080),
				},
			},
		},
	}
	logf.FromContext(ctx).Info("Creating service", "service", key.Name)
	if err := controllerutil.SetControllerReference(ws, &svc, r.Scheme); err != nil { //tell our controller this pod now exists and is assigned to this workerset
		return nil, err
	}
	return &svc, nil
}
