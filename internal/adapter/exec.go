package adapter

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/remotecommand"
	utilexec "k8s.io/client-go/util/exec"

	"github.com/portainer/d2k/internal/errdefs"
)

// ExecOptions mirrors the subset of docker exec flags d2k supports.
type ExecOptions struct {
	Name         string
	Cmd          []string
	AttachStdin  bool
	AttachStdout bool
	AttachStderr bool
	Tty          bool
}

// ExecStreams connects an exec to its client. Unset streams are not attached.
type ExecStreams struct {
	Stdin  io.Reader
	Stdout io.Writer
	Stderr io.Writer
	Resize remotecommand.TerminalSizeQueue
}

// ExecContainer runs a command in the container's pod and returns its exit
// code. An error means the command could not be run or streamed.
func (a *KubernetesDockerAdapter) ExecContainer(ctx context.Context, opts ExecOptions, streams ExecStreams) (int, error) {
	pod, target, err := a.runningPod(ctx, opts.Name)
	if err != nil {
		return 0, err
	}

	// Kubernetes needs at least one stream; Docker runs execs with none, as
	// compose does for its hooks.
	if streams.Stdin == nil && streams.Stdout == nil && streams.Stderr == nil {
		streams.Stdout = io.Discard
	}

	req := a.client.CoreV1().RESTClient().Post().
		Resource("pods").
		Name(pod.Name).
		Namespace(a.namespace).
		SubResource("exec").
		VersionedParams(&corev1.PodExecOptions{
			Container: target,
			Command:   opts.Cmd,
			Stdin:     streams.Stdin != nil,
			Stdout:    streams.Stdout != nil,
			Stderr:    streams.Stderr != nil && !opts.Tty,
			TTY:       opts.Tty,
		}, scheme.ParameterCodec)

	executor, err := remotecommand.NewSPDYExecutor(a.restConfig, "POST", req.URL())
	if err != nil {
		return 0, fmt.Errorf("unable to create SPDY executor: %w", err)
	}

	err = executor.StreamWithContext(ctx, remotecommand.StreamOptions{
		Stdin:             streams.Stdin,
		Stdout:            streams.Stdout,
		Stderr:            streams.Stderr,
		Tty:               opts.Tty,
		TerminalSizeQueue: streams.Resize,
	})
	var exitErr utilexec.ExitError
	if errors.As(err, &exitErr) {
		return exitErr.ExitStatus(), nil
	}
	return 0, err
}

// AttachContainer connects streams to the running process of the
// container, as `kubectl attach` does. It returns when the process ends or
// the streams close.
func (a *KubernetesDockerAdapter) AttachContainer(ctx context.Context, name string, tty bool, streams ExecStreams) error {
	pod, target, err := a.runningPod(ctx, name)
	if err != nil {
		return err
	}

	req := a.client.CoreV1().RESTClient().Post().
		Resource("pods").
		Name(pod.Name).
		Namespace(a.namespace).
		SubResource("attach").
		VersionedParams(&corev1.PodAttachOptions{
			Container: target,
			Stdin:     streams.Stdin != nil,
			Stdout:    streams.Stdout != nil,
			Stderr:    streams.Stderr != nil && !tty,
			TTY:       tty,
		}, scheme.ParameterCodec)

	executor, err := remotecommand.NewSPDYExecutor(a.restConfig, "POST", req.URL())
	if err != nil {
		return fmt.Errorf("unable to create SPDY executor: %w", err)
	}
	return executor.StreamWithContext(ctx, remotecommand.StreamOptions{
		Stdin:             streams.Stdin,
		Stdout:            streams.Stdout,
		Stderr:            streams.Stderr,
		Tty:               tty,
		TerminalSizeQueue: streams.Resize,
	})
}

// workloadContainer returns the same primary container used for exec, logs and readback.
func workloadContainer(deployment string, containers []corev1.Container) *corev1.Container {
	target := workloadContainerName(deployment, containers)
	for i := range containers {
		if target != "" && containers[i].Name == target {
			return &containers[i]
		}
	}
	return nil
}

// workloadContainerName identifies the primary container of a d2k workload.
// Older deployments can have a different name, but only a single-container
// template is unambiguous in that case.
func workloadContainerName(deployment string, containers []corev1.Container) string {
	for _, c := range containers {
		if c.Name == deployment {
			return c.Name
		}
	}
	if len(containers) == 1 {
		return containers[0].Name
	}
	return ""
}

// runningPod resolves the primary container before starting an exec/attach.
// A running sidecar is not evidence that the managed container is running.
func (a *KubernetesDockerAdapter) runningPod(ctx context.Context, name string) (*corev1.Pod, string, error) {
	d, err := a.readContainerDeployment(ctx, name)
	if err != nil {
		return nil, "", err
	}
	target := workloadContainerName(d.Name, d.Spec.Template.Spec.Containers)
	if target == "" {
		return nil, "", errdefs.Conflict(fmt.Errorf("container %s has no unambiguous managed container", name))
	}
	pod, err := a.currentPodForDeployment(ctx, d)
	if err != nil && !errors.Is(err, errNoPod) {
		return nil, "", err
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for pod != nil && pod.DeletionTimestamp == nil {
		found := false
		for _, c := range pod.Spec.Containers {
			if c.Name == target {
				found = true
				break
			}
		}
		if !found {
			break
		}
		waiting := true
		for _, s := range pod.Status.ContainerStatuses {
			if s.Name != target {
				continue
			}
			if s.State.Running != nil && pod.Status.Phase == corev1.PodRunning {
				if err := a.verifyReadPod(ctx, d, pod); err != nil {
					return nil, "", err
				}
				return pod, target, nil
			}
			waiting = s.State.Waiting != nil && waitingWhileCreating[s.State.Waiting.Reason]
			break
		}
		if !waiting || unschedulable(pod) || pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			break
		}
		select {
		case <-ctx.Done():
			return nil, "", errdefs.Conflict(fmt.Errorf("container %s is not running", name))
		case <-time.After(200 * time.Millisecond):
		}
		next, err := a.client.CoreV1().Pods(a.namespace).Get(ctx, pod.Name, metav1.GetOptions{})
		if err != nil || next.UID != pod.UID {
			break
		}
		pod = next
	}
	return nil, "", errdefs.Conflict(fmt.Errorf("container %s is not running", name))
}
