package adapter

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/portainer/d2k/internal/errdefs"
	"github.com/portainer/d2k/internal/types"
)

// LogOptions mirrors the docker logs settings Kubernetes can apply.
type LogOptions struct {
	Follow     bool
	Timestamps bool
	Tail       string // "all" (or empty) or a number of lines
	Since      time.Time
}

// errNoPod means the container's Deployment has no pod: it never ran.
var errNoPod = errors.New("no pod")

// GetContainerLogs streams the logs of the container's current pod, and
// reports whether the container runs with a TTY. A container that never ran
// has an empty log. The caller closes the stream.
func (a *KubernetesDockerAdapter) GetContainerLogs(ctx context.Context, name string, opts LogOptions) (io.ReadCloser, bool, error) {
	d, err := a.readContainerDeployment(ctx, name)
	if err != nil {
		return nil, false, err
	}
	target := workloadContainerName(d.Name, d.Spec.Template.Spec.Containers)
	if target == "" {
		return nil, false, errdefs.Conflict(fmt.Errorf("container %q has no unambiguous managed container", name))
	}
	var tty bool
	for _, c := range d.Spec.Template.Spec.Containers {
		if c.Name == target {
			tty = c.TTY
		}
	}

	logOpts := &corev1.PodLogOptions{Container: target, Follow: opts.Follow, Timestamps: opts.Timestamps}
	if opts.Tail != "" && opts.Tail != "all" {
		n, err := strconv.ParseInt(opts.Tail, 10, 64)
		if err != nil || n < 0 {
			return nil, false, errdefs.InvalidParameter(fmt.Errorf("invalid tail %q: expected \"all\" or a number of lines", opts.Tail))
		}
		logOpts.TailLines = &n
	}
	if !opts.Since.IsZero() {
		since := metav1.NewTime(opts.Since)
		logOpts.SinceTime = &since
	}

	pod, err := a.currentPodForDeployment(ctx, d)
	if errors.Is(err, errNoPod) {
		// A stopped container's log went with its pod: serve the part kept
		// when it stopped, if any. A container that never ran has none.
		return io.NopCloser(strings.NewReader(keptLog(d.Annotations[types.AnnotationLastLog], logOpts))), tty, nil
	}
	if err != nil {
		return nil, false, err
	}
	pod, err = a.waitForContainerStarted(ctx, pod, target, 30*time.Second)
	if err != nil {
		return nil, false, err
	}
	if err := a.verifyReadPod(ctx, d, pod); err != nil {
		return nil, false, err
	}
	if !opts.Follow {
		stream, err := a.client.CoreV1().Pods(a.namespace).GetLogs(pod.Name, logOpts).Stream(ctx)
		return stream, tty, err
	}
	// Follow with timestamps, to resume after the last line sent if the
	// stream ends while the container still runs; they are removed again
	// unless the client asked for them.
	withStamps := *logOpts
	withStamps.Timestamps = true
	stream, err := a.client.CoreV1().Pods(a.namespace).GetLogs(pod.Name, &withStamps).Stream(ctx)
	if err != nil {
		return nil, tty, err
	}
	return a.followLogs(ctx, pod, target, stream, opts.Timestamps), tty, nil
}

// followLogs follows the log of the container in pod from stream until the
// container stops, as docker logs -f does: if the stream ends while the
// same container still runs (the API server or kubelet restarting), it
// opens a new one from the last line sent. A container that exits, even
// one the kubelet restarts, ends the follow, as in Docker. Lines carry the
// kubelet's timestamps, removed unless keepStamps.
func (a *KubernetesDockerAdapter) followLogs(ctx context.Context, pod *corev1.Pod, target string, stream io.ReadCloser, keepStamps bool) io.ReadCloser {
	ctx, cancel := context.WithCancel(ctx)
	pr, pw := io.Pipe()
	go func() {
		defer cancel()
		var last time.Time
		for {
			err := copyLogLines(stream, pw, &last, keepStamps)
			_ = stream.Close()
			if err != nil || !a.stillRunning(ctx, pod, target) {
				_ = pw.CloseWithError(err)
				return
			}
			select {
			case <-ctx.Done():
				_ = pw.Close()
				return
			case <-time.After(500 * time.Millisecond):
			}
			if !a.stillRunning(ctx, pod, target) {
				_ = pw.Close()
				return
			}
			resume := &corev1.PodLogOptions{Container: target, Follow: true, Timestamps: true}
			if !last.IsZero() {
				since := metav1.NewTime(last)
				resume.SinceTime = &since
			}
			next, err := a.client.CoreV1().Pods(a.namespace).GetLogs(pod.Name, resume).Stream(ctx)
			if err != nil {
				stream = io.NopCloser(strings.NewReader(""))
				continue
			}
			stream = next
		}
	}()
	return &followReader{PipeReader: pr, cancel: cancel}
}

type followReader struct {
	*io.PipeReader
	cancel context.CancelFunc
}

func (r *followReader) Close() error {
	r.cancel()
	return r.PipeReader.Close()
}

// copyLogLines copies timestamped log lines from src to dst, skipping lines
// at or before *last (sent from an earlier stream; the API's since is in
// whole seconds) and recording the last time sent. An error writing to dst
// (the client went) is returned; the end of src is not an error.
func copyLogLines(src io.Reader, dst io.Writer, last *time.Time, keepStamps bool) error {
	r := bufio.NewReader(src)
	for {
		line, readErr := r.ReadString('\n')
		if line != "" {
			out := line
			if stamp, text, ok := strings.Cut(line, " "); ok {
				if at, err := time.Parse(time.RFC3339Nano, stamp); err == nil {
					if !at.After(*last) && !last.IsZero() {
						out = ""
					} else {
						*last = at
						if !keepStamps {
							out = text
						}
					}
				}
			}
			if out != "" {
				if _, err := io.WriteString(dst, out); err != nil {
					return err
				}
			}
		}
		if readErr != nil {
			return nil
		}
	}
}

func targetContainerStatus(pod *corev1.Pod, target string) *corev1.ContainerStatus {
	if target == "" {
		return nil
	}
	for i := range pod.Status.ContainerStatuses {
		if pod.Status.ContainerStatuses[i].Name == target {
			return &pod.Status.ContainerStatuses[i]
		}
	}
	return nil
}

// A reopened log stream must not follow a successor Pod or container run.
func (a *KubernetesDockerAdapter) stillRunning(ctx context.Context, original *corev1.Pod, target string) bool {
	p, err := a.client.CoreV1().Pods(a.namespace).Get(ctx, original.Name, metav1GetOptions())
	if err != nil || p.UID != original.UID || p.DeletionTimestamp != nil {
		return false
	}
	before, after := targetContainerStatus(original, target), targetContainerStatus(p, target)
	return before != nil && after != nil && after.State.Running != nil && before.ContainerID == after.ContainerID && before.RestartCount == after.RestartCount
}

// waitForContainerStarted waits for pod's container to leave the transitional
// states (no container status yet, ContainerCreating, PodInitializing) that
// Docker has no equivalent of. The kubelet refuses to stream a container's
// logs during them, unlike Docker, which has nothing to refuse: a created
// container only starts running. A pod the scheduler cannot place is not
// waited for: it gets no container status. Left waiting past timeout, the pod is
// returned as is, so the kubelet's error passes through as before.
func (a *KubernetesDockerAdapter) waitForContainerStarted(ctx context.Context, pod *corev1.Pod, target string, timeout time.Duration) (*corev1.Pod, error) {
	waiting := func(p *corev1.Pod) bool {
		if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			return false
		}
		s := targetContainerStatus(p, target)
		if s == nil {
			return !slices.ContainsFunc(p.Status.Conditions, func(c corev1.PodCondition) bool {
				return c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse && c.Reason == corev1.PodReasonUnschedulable
			})
		}
		return s.State.Waiting != nil && waitingWhileCreating[s.State.Waiting.Reason]
	}
	if !waiting(pod) {
		return pod, nil
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	for waiting(pod) {
		select {
		case <-ctx.Done():
			return pod, nil
		case <-time.After(200 * time.Millisecond):
		}
		p, err := a.client.CoreV1().Pods(a.namespace).Get(ctx, pod.Name, metav1GetOptions())
		if err != nil {
			return nil, err
		}
		if p.UID != pod.UID || p.DeletionTimestamp != nil {
			return nil, errdefs.Conflict(fmt.Errorf("pod %q changed while waiting for logs", pod.Name))
		}
		pod = p
	}
	return pod, nil
}

// readContainerDeployment verifies a name or ID still resolves to the managed workload.
func (a *KubernetesDockerAdapter) readContainerDeployment(ctx context.Context, name string) (*appsv1.Deployment, error) {
	resolved, err := a.resolveDeploymentName(ctx, name)
	if err != nil {
		return nil, err
	}
	d, err := a.client.AppsV1().Deployments(a.namespace).Get(ctx, resolved, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	ref := strings.TrimPrefix(name, "/")
	if d.UID == "" || d.Labels[types.LabelManagedBy] != types.LabelManagedByValue || d.DeletionTimestamp != nil || ref == "" || (dockerName(*d) != ref && !strings.HasPrefix(containerID(d.UID), ref)) {
		return nil, errdefs.Conflict(fmt.Errorf("container %q changed during resolution", name))
	}
	return d, nil
}

// Recheck both identities before a name-addressed subresource request.
// Kubernetes exec, attach and logs have no atomic UID precondition.
func (a *KubernetesDockerAdapter) verifyReadPod(ctx context.Context, d *appsv1.Deployment, pod *corev1.Pod) error {
	current, err := a.client.AppsV1().Deployments(a.namespace).Get(ctx, d.Name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if current.UID != d.UID || current.DeletionTimestamp != nil || current.Labels[types.LabelManagedBy] != types.LabelManagedByValue {
		return errdefs.Conflict(fmt.Errorf("container %q changed", d.Name))
	}
	p, err := a.client.CoreV1().Pods(a.namespace).Get(ctx, pod.Name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	owned, err := a.podOwnedByDeployment(ctx, current, *p)
	if err != nil {
		return err
	}
	if !owned || p.UID != pod.UID || p.DeletionTimestamp != nil {
		return errdefs.Conflict(fmt.Errorf("pod %q changed", pod.Name))
	}
	return nil
}

// currentPodForDeployment prefers a Running Pod of the pinned Deployment.
func (a *KubernetesDockerAdapter) currentPodForDeployment(ctx context.Context, d *appsv1.Deployment) (*corev1.Pod, error) {
	pods, err := a.client.CoreV1().Pods(a.namespace).List(ctx, podsOf(d.Name))
	if err != nil {
		return nil, fmt.Errorf("unable to list pods for deployment %q: %w", d.Name, err)
	}

	var current []corev1.Pod
	for _, p := range pods.Items {
		if p.DeletionTimestamp != nil {
			continue
		}
		owned, err := a.podOwnedByDeployment(ctx, d, p)
		if err != nil {
			return nil, err
		}
		if owned {
			current = append(current, p)
		}
	}
	for _, p := range current {
		if p.Status.Phase == corev1.PodRunning {
			return &p, nil
		}
	}

	if len(current) > 0 {
		newest := slices.MaxFunc(current, func(a, b corev1.Pod) int { return a.CreationTimestamp.Compare(b.CreationTimestamp.Time) })
		return &newest, nil
	}

	return nil, fmt.Errorf("deployment %q: %w", d.Name, errNoPod)
}

// The part of a stopped container's log d2k keeps (AnnotationLastLog): the
// last keptLogLines lines, at most keptLogBytes, so the Deployment's
// annotations stay well below Kubernetes' 256 KiB limit.
const (
	keptLogLines = 1000
	keptLogBytes = 64 << 10
)

// logTail reads the last part of the pod's log, with timestamps, to keep
// when its container stops.
func (a *KubernetesDockerAdapter) logTail(ctx context.Context, pod *corev1.Pod, target string) (string, bool) {
	if pod.UID == "" || target == "" {
		return "", false
	}
	pods := a.client.CoreV1().Pods(a.namespace)
	current, err := pods.Get(ctx, pod.Name, metav1.GetOptions{})
	if err != nil || current.UID != pod.UID {
		return "", false
	}
	lines := int64(keptLogLines)
	stream, err := pods.GetLogs(pod.Name, &corev1.PodLogOptions{Container: target, Timestamps: true, TailLines: &lines}).Stream(ctx)
	if err != nil {
		return "", false
	}
	defer func() { _ = stream.Close() }()
	// Bound the read: a thousand very long lines is still only kept in part.
	data, err := io.ReadAll(io.LimitReader(stream, 16*keptLogBytes))
	if err != nil {
		return "", false
	}
	// The log subresource is name-addressed; discard the result if the
	// observed Pod changed while reading it.
	current, err = pods.Get(ctx, pod.Name, metav1.GetOptions{})
	if err != nil || current.UID != pod.UID {
		return "", false
	}
	return capLog(string(data)), true
}

// keptLog applies docker logs' --since, --tail and --timestamps to a kept
// log, whose lines start with the kubelet's RFC 3339 timestamp.
func keptLog(log string, opts *corev1.PodLogOptions) string {
	var out []string
	for line := range strings.Lines(log) {
		stamp, text, _ := strings.Cut(line, " ")
		at, err := time.Parse(time.RFC3339Nano, stamp)
		if err != nil {
			// Not a timestamped line: keep it as it is.
			out = append(out, line)
			continue
		}
		if opts.SinceTime != nil && at.Before(opts.SinceTime.Time) {
			continue
		}
		if opts.Timestamps {
			text = line
		}
		out = append(out, text)
	}
	if opts.TailLines != nil && int64(len(out)) > *opts.TailLines {
		out = out[int64(len(out))-*opts.TailLines:]
	}
	return strings.Join(out, "")
}

// mergeLogTail adds to kept the lines of tail newer than kept's last, by
// the kubelet's timestamps, and keeps the result within keptLogLines and
// keptLogBytes. A later read of a stopping pod's log can hold only its
// newest lines, so it adds to the copy rather than replacing it.
func mergeLogTail(kept, tail string) string {
	var last time.Time
	for line := range strings.Lines(kept) {
		if stamp, _, ok := strings.Cut(line, " "); ok {
			if at, err := time.Parse(time.RFC3339Nano, stamp); err == nil {
				last = at
			}
		}
	}
	var b strings.Builder
	b.WriteString(kept)
	for line := range strings.Lines(tail) {
		stamp, _, _ := strings.Cut(line, " ")
		if at, err := time.Parse(time.RFC3339Nano, stamp); err == nil && !last.IsZero() && !at.After(last) {
			continue
		}
		b.WriteString(line)
	}
	return capLog(b.String())
}

// capLog keeps the last keptLogLines lines of log, at most keptLogBytes,
// whole lines only.
func capLog(log string) string {
	lines := strings.SplitAfter(log, "\n")
	if lines[len(lines)-1] == "" {
		lines = lines[:len(lines)-1]
	}
	if len(lines) > keptLogLines {
		lines = lines[len(lines)-keptLogLines:]
	}
	log = strings.Join(lines, "")
	if len(log) > keptLogBytes {
		log = log[len(log)-keptLogBytes:]
		if i := strings.IndexByte(log, '\n'); i >= 0 {
			log = log[i+1:]
		}
	}
	return log
}
