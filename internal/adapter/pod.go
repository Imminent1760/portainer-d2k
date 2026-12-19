package adapter

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/moby/moby/api/types/container"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/client-go/util/retry"

	"github.com/portainer/d2k/internal/errdefs"
	"github.com/portainer/d2k/internal/types"
)

// Containers whose restart policy is "no" or "on-failure" run as a pod
// created from their Deployment's template on each start, so they can exit;
// the Deployment, never scaled up, is the container's record. The pod is
// controlled by the Deployment: its ReplicaSet leaves it alone, and removing
// the container deletes it.

// runsAsPod reports whether the container runs as a pod.
func runsAsPod(d appsv1.Deployment) bool {
	p := container.RestartPolicyMode(d.Annotations[types.AnnotationRestartPolicy])
	return p == container.RestartPolicyDisabled || p == container.RestartPolicyOnFailure
}

// restartPolicyOf returns the container's Docker restart policy. Containers
// created before it was recorded are always restarted.
func restartPolicyOf(d appsv1.Deployment) container.RestartPolicyMode {
	if p := d.Annotations[types.AnnotationRestartPolicy]; p != "" {
		return container.RestartPolicyMode(p)
	}
	return container.RestartPolicyAlways
}

// runPodName names the pod a start runs after the version of the container
// it read: two starts of the same version at once create the same pod, and
// only one of them succeeds.
func runPodName(d *appsv1.Deployment) string {
	sum := sha256.Sum256([]byte(string(d.UID) + "/" + d.ResourceVersion))
	return truncate(d.Name, 57) + "-" + hex.EncodeToString(sum[:])[:5]
}

// startPod runs a new pod for the container, replacing any previous one.
func (a *KubernetesDockerAdapter) startPod(ctx context.Context, d *appsv1.Deployment) error {
	// Serialize direct-Pod starts against template copy and removal in both
	// modes. Do not hold these locks during waitForStart.
	defer a.lockIsolation()()
	a.directRunMu.Lock()
	defer a.directRunMu.Unlock()
	ctx, err := a.pinIsolationMutation(ctx, d, dockerName(*d))
	if err != nil {
		return err
	}
	if err := a.verifyIsolationPodTemplate(ctx, d); err != nil {
		return err
	}
	pods := a.client.CoreV1().Pods(a.namespace)
	previous, err := a.lifecyclePods(ctx, d)
	if err != nil {
		return fmt.Errorf("unable to list the pods of %q: %w", d.Name, err)
	}
	target := workloadContainerName(d.Name, d.Spec.Template.Spec.Containers)
	if target == "" {
		return errdefs.Conflict(fmt.Errorf("container %q has no unambiguous application container", d.Name))
	}
	// As in Docker, a container that is running, or starting, keeps its run.
	if slices.ContainsFunc(previous.Items, func(p corev1.Pod) bool { return p.DeletionTimestamp == nil && !podEnded(p, target) }) {
		return nil
	}

	// The previous run is replaced only once the new pod exists: a start
	// Kubernetes rejects keeps it, and the container is never without a run.
	tmpl := d.Spec.Template.DeepCopy()
	tmpl.Spec.RestartPolicy = corev1.RestartPolicyNever
	if restartPolicyOf(*d) == container.RestartPolicyOnFailure {
		tmpl.Spec.RestartPolicy = corev1.RestartPolicyOnFailure
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        runPodName(d),
			Namespace:   a.namespace,
			Labels:      tmpl.Labels,
			Annotations: tmpl.Annotations,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1", Kind: "Deployment", Name: d.Name, UID: d.UID, Controller: ptr(true), BlockOwnerDeletion: ptr(true),
			}},
		},
		Spec: tmpl.Spec,
	}
	if err := a.verifyIsolationPodTemplate(ctx, d); err != nil {
		return err
	}
	_, err = pods.Create(ctx, pod, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		// Another start of the same version of the container created it:
		// the container runs once. A pod of that name whose run ended is an
		// earlier run's: this start runs a new one.
		if existing, getErr := pods.Get(ctx, pod.Name, metav1.GetOptions{}); getErr == nil {
			owned, ownerErr := a.podOwnedByDeployment(ctx, d, *existing)
			if ownerErr != nil {
				return ownerErr
			}
			if !owned || existing.UID == "" {
				return errdefs.Conflict(fmt.Errorf("direct Pod name is occupied by a foreign workload"))
			}
			if existing.DeletionTimestamp == nil && !podEnded(*existing, target) {
				return nil
			}
		} else {
			return getErr
		}
		pod.Name = truncate(d.Name, 57) + "-" + rand.String(5)
		if err := a.verifyIsolationPodTemplate(ctx, d); err != nil {
			return err
		}
		_, err = pods.Create(ctx, pod, metav1.CreateOptions{})
	}
	if err != nil {
		return fmt.Errorf("unable to create the pod of %q: %w", d.Name, err)
	}
	if err := a.annotate(ctx, d.Name, map[string]*string{
		types.AnnotationStartedAt: ptr(time.Now().UTC().Format(time.RFC3339Nano)),
		types.AnnotationStoppedAt: nil,
		types.AnnotationExitCode:  nil,
	}); err != nil {
		return err
	}
	for _, p := range previous.Items {
		if err := a.verifyIsolationMutation(ctx); err != nil {
			return err
		}
		if err := pods.Delete(ctx, p.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &p.UID}}); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("unable to delete the previous pod of %q: %w", d.Name, err)
		}
	}
	return nil
}

// stopPod stops the container's pod, as docker stop does: it waits for the
// pod to end and records its exit code. A pod that has ended is kept, with
// its logs.
func (a *KubernetesDockerAdapter) stopPod(ctx context.Context, d *appsv1.Deployment, timeout *int) error {
	a.directRunMu.Lock()
	defer a.directRunMu.Unlock()
	if err := a.verifyIsolationMutation(ctx); err != nil {
		return err
	}
	target := workloadContainerName(d.Name, d.Spec.Template.Spec.Containers)
	if target == "" {
		return errdefs.Conflict(fmt.Errorf("container %q has no unambiguous application container", d.Name))
	}
	pods := a.client.CoreV1().Pods(a.namespace)
	list, err := a.lifecyclePods(ctx, d)
	if err != nil {
		return fmt.Errorf("unable to list the pods of %q: %w", d.Name, err)
	}
	if !slices.ContainsFunc(list.Items, func(p corev1.Pod) bool { return !podEnded(p, target) }) {
		// Not running: as Docker, change nothing.
		return errdefs.NotModified(fmt.Errorf("container %q is not running", d.Name))
	}
	grace := int64(corev1.DefaultTerminationGracePeriodSeconds)
	if g := d.Spec.Template.Spec.TerminationGracePeriodSeconds; g != nil {
		grace = *g
	}
	if timeout != nil && *timeout >= 0 {
		grace = stopGracePeriod(*timeout)
	}
	var active []corev1.Pod
	log := ""
	for _, p := range list.Items {
		if podEnded(p, target) {
			continue
		}
		// The log goes with the pod: keep its end, as for a Deployment's.
		active = append(active, p)
		if tail, ok := a.logTail(ctx, &p, target); ok {
			log = mergeLogTail(log, tail)
		}
		if err := a.verifyIsolationMutation(ctx); err != nil {
			return err
		}
		if err := pods.Delete(ctx, p.Name, metav1.DeleteOptions{GracePeriodSeconds: &grace, Preconditions: &metav1.Preconditions{UID: &p.UID}}); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("unable to stop the pod of %q: %w", d.Name, err)
		}
	}
	exitCode, finalLog, _, err := a.waitForPodsGoneKeepingLog(ctx, d, active, false, time.Duration(grace+30)*time.Second)
	if err != nil {
		return err
	}
	log = mergeLogTail(log, finalLog)
	updates := map[string]*string{types.AnnotationStoppedAt: ptr(time.Now().UTC().Format(time.RFC3339Nano))}
	if exitCode != "" {
		updates[types.AnnotationExitCode] = &exitCode
	}
	if log != "" {
		updates[types.AnnotationLastLog] = &log
	}
	err = a.annotate(ctx, d.Name, updates)
	if apierrors.IsNotFound(err) && d.Annotations[types.AnnotationAutoRemove] == "true" {
		// The end of its run removed the container meanwhile.
		return nil
	}
	return err
}

// Wait for the observed Pod UIDs, even if their ReplicaSet disappears.
// In replicated mode also discover late descendants and require scale-down
// acknowledgement before declaring the volumes free.
func (a *KubernetesDockerAdapter) waitForPodsGoneKeepingLog(ctx context.Context, d *appsv1.Deployment, initial []corev1.Pod, discover bool, timeout time.Duration) (string, string, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	target := workloadContainerName(d.Name, d.Spec.Template.Spec.Containers)
	known := map[k8stypes.UID]string{}
	code, log, seen := "", "", false
	remember := func(p corev1.Pod) {
		known[p.UID] = p.Name
		if s := targetContainerStatus(&p, target); s != nil && s.State.Terminated != nil {
			code, seen = strconv.Itoa(int(s.State.Terminated.ExitCode)), true
		}
	}
	for _, p := range initial {
		if p.UID == "" {
			return code, log, seen, errdefs.Conflict(fmt.Errorf("stopped Pod %q has no UID", p.Name))
		}
		remember(p)
	}
	for {
		if discover {
			list, err := a.lifecyclePods(ctx, d)
			if err != nil {
				return code, log, seen, err
			}
			for _, p := range list.Items {
				remember(p)
			}
		}
		for uid, name := range known {
			p, err := a.client.CoreV1().Pods(a.namespace).Get(ctx, name, metav1.GetOptions{})
			if apierrors.IsNotFound(err) || err == nil && p.UID != uid {
				delete(known, uid)
				continue
			}
			if err != nil {
				return code, log, seen, err
			}
			remember(*p)
			if tail, ok := a.logTail(ctx, p, target); ok {
				log = mergeLogTail(log, tail)
			}
		}
		if len(known) == 0 {
			if !discover {
				return code, log, seen, nil
			}
			current, err := a.client.AppsV1().Deployments(a.namespace).Get(ctx, d.Name, metav1.GetOptions{})
			if apierrors.IsNotFound(err) || err == nil && current.UID != d.UID {
				return code, log, seen, nil
			}
			if err != nil {
				return code, log, seen, err
			}
			if replicasOf(current) != 0 {
				return code, log, seen, errdefs.Conflict(fmt.Errorf("container %q is no longer scaled down", d.Name))
			}
			if current.Status.ObservedGeneration >= current.Generation && current.Status.Replicas == 0 {
				return code, log, seen, nil
			}
		}
		select {
		case <-ctx.Done():
			return code, log, seen, fmt.Errorf("waiting for container %q stop: %w", d.Name, ctx.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// restartStartTimeout bounds how long a restart waits for the container to
// run again. A pod that takes longer, pulling its image on another node for
// one, is reported starting meanwhile.
const restartStartTimeout = 30 * time.Second

// waitUntilRunStarted waits until the container's run has begun, or failed
// to, or timeout passes.
func (a *KubernetesDockerAdapter) waitUntilRunStarted(ctx context.Context, deployment string, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	for {
		d, err := a.client.AppsV1().Deployments(a.namespace).Get(ctx, deployment, metav1GetOptions())
		if err != nil {
			return err
		}
		ctx, err = a.pinIsolationMutation(ctx, d, dockerName(*d))
		if err != nil {
			return err
		}
		pods, err := a.lifecyclePods(ctx, d)
		if err != nil {
			return err
		}
		if state := containerState(*d, pods.Items, time.Now()); !IsStarting(&state) {
			return nil
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(250 * time.Millisecond):
		}
	}
}

// startWaitTimeout bounds how long docker start waits for the container to
// run, or for its image pull to fail for good. A pull that takes longer (a
// large image) is reported starting meanwhile.
const startWaitTimeout = 30 * time.Second

// waitForStart waits until the container's newest pod runs (or has already
// ended), up to a.startWait, and fails when its image can't be pulled for
// good, as Docker's run fails instead of pulling: the kubelet would retry
// forever. A pod the scheduler can't place, or a pull the kubelet may still
// get past, is not a failure.
func (a *KubernetesDockerAdapter) waitForStart(ctx context.Context, deployment string) error {
	if a.startWait == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, a.startWait)
	defer cancel()
	for {
		d, err := a.client.AppsV1().Deployments(a.namespace).Get(ctx, deployment, metav1GetOptions())
		if err != nil {
			return err
		}
		ctx, err = a.pinIsolationMutation(ctx, d, dockerName(*d))
		if err != nil {
			return err
		}
		target := workloadContainerName(d.Name, d.Spec.Template.Spec.Containers)
		if target == "" {
			return errdefs.Conflict(fmt.Errorf("container %q has no unambiguous application container", deployment))
		}
		pods, err := a.lifecyclePods(ctx, d)
		if err != nil {
			return err
		}
		var newest *corev1.Pod
		for i, p := range pods.Items {
			if p.DeletionTimestamp == nil && (newest == nil || p.CreationTimestamp.After(newest.CreationTimestamp.Time)) {
				newest = &pods.Items[i]
			}
		}
		if newest != nil {
			if unschedulable(newest) || newest.Status.Phase == corev1.PodSucceeded || newest.Status.Phase == corev1.PodFailed {
				return nil
			}
			if s := targetContainerStatus(newest, target); s != nil {
				switch st := s.State; {
				case st.Running != nil, st.Terminated != nil:
					return nil
				case st.Waiting != nil:
					image := ""
					if c := workloadContainer(d.Name, newest.Spec.Containers); c != nil {
						image = c.Image
					}
					if err := pullFailure(st.Waiting, image); err != nil {
						return err
					}
				}
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func unschedulable(p *corev1.Pod) bool {
	return slices.ContainsFunc(p.Status.Conditions, func(c corev1.PodCondition) bool {
		return c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse && c.Reason == corev1.PodReasonUnschedulable
	})
}

// pullFailure is the error of a start whose image can't be pulled for good:
// not found, or not readable without credentials (Docker answers both 404),
// or an invalid name (400). Other pull errors, a registry that times out or
// rate-limits, are left to the kubelet's retries.
func pullFailure(w *corev1.ContainerStateWaiting, image string) error {
	switch w.Reason {
	case "InvalidImageName":
		return errdefs.InvalidParameter(fmt.Errorf("invalid image name %q: %s", image, w.Message))
	case "ErrImageNeverPull":
		return errdefs.NotFound(fmt.Errorf("image %q is not on the node and its pull policy is Never", image))
	case "ErrImagePull", "ImagePullBackOff":
		msg := strings.ToLower(w.Message)
		for _, forGood := range []string{"not found", "manifest unknown", "pull access denied", "repository does not exist", "insufficient_scope", "authorization failed", "unauthorized", "403 forbidden"} {
			if strings.Contains(msg, forGood) {
				return errdefs.NotFound(fmt.Errorf("unable to pull image %q: %s", image, w.Message))
			}
		}
	}
	return nil
}

// podCreateTimeout bounds how long a start waits for Kubernetes to create
// the container's pod, or refuse to.
const podCreateTimeout = 10 * time.Second

// waitUntilPodCreated waits until the Deployment's pod has been created,
// and fails with the reason Kubernetes gives when it cannot be, as a full pod
// quota makes it (D2K-084): Docker's start fails when the container cannot
// run. A pod that waits to be scheduled is not a failure here.
func (a *KubernetesDockerAdapter) waitUntilPodCreated(ctx context.Context, deployment string, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	for {
		d, err := a.client.AppsV1().Deployments(a.namespace).Get(ctx, deployment, metav1GetOptions())
		if err != nil {
			return err
		}
		ctx, err = a.pinIsolationMutation(ctx, d, dockerName(*d))
		if err != nil {
			return err
		}
		// Once it has seen the start, the Deployment controller copies its
		// ReplicaSet's failure to create the pod onto the Deployment. It
		// always records a condition: with none, no controller runs it.
		if d.Status.ObservedGeneration >= d.Generation {
			if d.Status.Replicas > 0 || len(d.Status.Conditions) == 0 {
				return nil
			}
			for _, c := range d.Status.Conditions {
				if c.Type == appsv1.DeploymentReplicaFailure && c.Status == corev1.ConditionTrue {
					return fmt.Errorf("unable to start container %q: %s", dockerName(*d), c.Message)
				}
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(250 * time.Millisecond):
		}
	}
}

// podEnded reports whether the pod's container has exited for good. The
// kubelet reports the container terminated, which is the container's die,
// before it reports the pod's phase.
func podEnded(p corev1.Pod, target string) bool {
	if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
		return true
	}
	s := targetContainerStatus(&p, target)
	if s == nil || s.State.Terminated == nil {
		return false
	}
	return p.Spec.RestartPolicy == corev1.RestartPolicyNever || p.Spec.RestartPolicy == corev1.RestartPolicyOnFailure && s.State.Terminated.ExitCode == 0
}

// annotate sets (or, for nil values, removes) annotations of the Deployment.
func (a *KubernetesDockerAdapter) annotate(ctx context.Context, name string, updates map[string]*string) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		d, err := a.client.AppsV1().Deployments(a.namespace).Get(ctx, name, metav1GetOptions())
		if err != nil {
			return err
		}
		ctx, err = a.pinIsolationMutation(ctx, d, dockerName(*d))
		if err != nil {
			return err
		}
		if d.Annotations == nil {
			d.Annotations = map[string]string{}
		}
		for k, v := range updates {
			if v == nil {
				delete(d.Annotations, k)
			} else {
				d.Annotations[k] = *v
			}
		}
		_, err = a.client.AppsV1().Deployments(a.namespace).Update(ctx, d, metav1.UpdateOptions{})
		return err
	})
}

func ptr[T any](v T) *T { return &v }
