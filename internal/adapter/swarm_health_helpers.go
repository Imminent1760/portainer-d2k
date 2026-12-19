package adapter

import (
	"context"
	"fmt"
	"io"

	dockcontainer "github.com/moby/moby/api/types/container"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/remotecommand"

	"github.com/portainer/d2k/internal/errdefs"
	"github.com/portainer/d2k/internal/types"
)

func healthcheckEnabled(h *dockcontainer.HealthConfig) bool {
	return h != nil && len(h.Test) > 0 && (h.Test[0] == "CMD" || h.Test[0] == "CMD-SHELL")
}

func dockerHealthCommand(test []string) ([]string, bool, string, error) {
	if len(test) == 0 {
		return nil, false, "image healthcheck not inherited", nil
	}
	if err := validateDockerHealthConfig(&dockcontainer.HealthConfig{Test: test}); err != nil {
		return nil, false, "", err
	}
	switch test[0] {
	case "NONE":
		return nil, true, "", nil
	case "CMD":
		return append([]string{}, test[1:]...), false, "", nil
	case "CMD-SHELL":
		return []string{"/bin/sh", "-c", test[1]}, false, "", nil
	}
	return nil, false, "", fmt.Errorf("invalid health command")
}

func swarmHealthGateEnabled(spec corev1.PodSpec) bool {
	for _, gate := range spec.ReadinessGates {
		if gate.ConditionType == corev1.PodConditionType(types.HealthReadinessGate) {
			return true
		}
	}
	return false
}

func swarmServiceContainer(d *appsv1.Deployment) (*corev1.Container, error) {
	for i := range d.Spec.Template.Spec.Containers {
		if d.Spec.Template.Spec.Containers[i].Name == d.Name {
			return &d.Spec.Template.Spec.Containers[i], nil
		}
	}
	return nil, errdefs.Conflict(fmt.Errorf("service %q has no named application container", d.Name))
}

func swarmTargetContainerName(p corev1.Pod) string {
	for _, k := range []string{types.LabelSwarmService, types.LabelWorkloadName, "app"} {
		if p.Labels[k] != "" {
			return p.Labels[k]
		}
	}
	return ""
}

func (a *KubernetesDockerAdapter) ownedSwarmPods(ctx context.Context, d appsv1.Deployment) (*corev1.PodList, error) {
	pods, err := a.client.CoreV1().Pods(a.namespace).List(ctx, metav1.ListOptions{LabelSelector: fmt.Sprintf("app=%s,%s=%s", d.Name, types.LabelSwarmManagedBy, types.LabelSwarmManagedByValue)})
	if err != nil {
		return nil, err
	}
	result := &corev1.PodList{}
	for _, p := range pods.Items {
		owner := metav1.GetControllerOf(&p)
		if owner == nil || owner.Kind != "ReplicaSet" {
			continue
		}
		rs, err := a.client.AppsV1().ReplicaSets(a.namespace).Get(ctx, owner.Name, metav1.GetOptions{})
		if err != nil {
			return nil, err
		}
		if rs.UID != owner.UID {
			continue
		}
		parent := metav1.GetControllerOf(rs)
		if parent != nil && parent.Kind == "Deployment" && parent.UID == d.UID && parent.Name == d.Name {
			result.Items = append(result.Items, p)
		}
	}
	return result, nil
}

func (a *KubernetesDockerAdapter) execInPod(ctx context.Context, podName, containerName string, command []string, stdin io.Reader, stdout, stderr io.Writer, tty bool) error {
	req := a.client.CoreV1().RESTClient().Post().Resource("pods").Name(podName).Namespace(a.namespace).SubResource("exec").VersionedParams(&corev1.PodExecOptions{
		Container: containerName, Command: command, Stdin: stdin != nil, Stdout: stdout != nil, Stderr: stderr != nil && !tty, TTY: tty,
	}, scheme.ParameterCodec)
	executor, err := remotecommand.NewSPDYExecutor(a.restConfig, "POST", req.URL())
	if err != nil {
		return fmt.Errorf("unable to create SPDY executor: %w", err)
	}
	return executor.StreamWithContext(ctx, remotecommand.StreamOptions{Stdin: stdin, Stdout: stdout, Stderr: stderr, Tty: tty})
}
