package controller

import (
	infrav1 "github.com/sean/workerset-operator/api/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"strconv"
)

// worldSizeLabel records the WORLD_SIZE that a pod started with, so the controller
// can find ranks that are stale after a change of spec.replicas
const worldSizeLabel = "infra.sean.dev/world-size"

// env : world size, local rank, master addr, master port
func desiredPod(ws *infrav1.WorkerSet, name string, idx int) corev1.Pod {
	return corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ws.Namespace,
			Labels: map[string]string{
				"workerset":    ws.Name,
				worldSizeLabel: strconv.Itoa(int(ws.Spec.Replicas)),
			},
		},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever, //a dead rank must show as a Failed pod, the kubelet must not restart it alone
			Containers: []corev1.Container{{
				Name:    "worker",
				Image:   ws.Spec.Image,
				Command: []string{"sh", "-c", "echo worker up; sleep infinity"},
				Env: []corev1.EnvVar{
					{
						Name:  "WORLD_SIZE",
						Value: strconv.Itoa(int(ws.Spec.Replicas)),
					},
					{
						Name:  "RANK",
						Value: strconv.Itoa(idx),
					},
					{
						Name:  "LOCAL_RANK",
						Value: "0",
					},
					{
						Name:  "MASTER_ADDR",
						Value: ws.Name + "-worker-0." + svcKey(ws).Name,
					},
					{
						Name:  "MASTER_PORT",
						Value: strconv.Itoa(8080),
					},
				},
			}},
			Hostname:  name,
			Subdomain: svcKey(ws).Name,
		},
	}
}
