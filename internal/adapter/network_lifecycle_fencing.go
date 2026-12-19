package adapter

import (
	"context"
	"fmt"
	"reflect"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"

	"github.com/portainer/d2k/internal/errdefs"
	"github.com/portainer/d2k/internal/types"
)

// The fence follows a lifecycle operation, including its deferred cleanup
// and restart recovery. A retry must not silently bind to a new Deployment.
type isolationMutationKey struct{}

type isolationMutationIdentity struct {
	name  string
	uid   k8stypes.UID
	token string
}

// Pin workload identity in both networking modes; isolated workloads also
// require the current lease and membership token.
func (a *KubernetesDockerAdapter) pinIsolationMutation(ctx context.Context, d *appsv1.Deployment, ref string) (context.Context, error) {
	if err := a.checkIsolationLease(ctx); err != nil {
		return ctx, err
	}
	if d.UID == "" || d.Labels[types.LabelManagedBy] != types.LabelManagedByValue || d.DeletionTimestamp != nil {
		return ctx, errdefs.Conflict(fmt.Errorf("workload %q has no valid managed identity", d.Name))
	}
	if a.isolation != nil && (d.Labels[isolationMemberLabel] == "" || d.Labels[isolationMemberLabel] != d.Spec.Template.Labels[isolationMemberLabel]) {
		return ctx, errdefs.Conflict(fmt.Errorf("workload %q has no valid isolation identity", d.Name))
	}
	if old, ok := ctx.Value(isolationMutationKey{}).(isolationMutationIdentity); ok {
		if old.name != d.Name || old.uid != d.UID || old.token != d.Labels[isolationMemberLabel] {
			return ctx, errdefs.Conflict(fmt.Errorf("workload identity changed during lifecycle operation"))
		}
		return ctx, nil
	}
	ref = strings.TrimPrefix(ref, "/")
	if ref == "" || (dockerName(*d) != ref && !strings.HasPrefix(containerID(d.UID), ref)) {
		return ctx, errdefs.Conflict(fmt.Errorf("workload reference changed during resolution"))
	}
	return context.WithValue(ctx, isolationMutationKey{}, isolationMutationIdentity{name: d.Name, uid: d.UID, token: d.Labels[isolationMemberLabel]}), nil
}

// A Swarm service is changed through the service API, not container mutations.
func (a *KubernetesDockerAdapter) pinStandaloneMutation(ctx context.Context, d *appsv1.Deployment, ref string) (context.Context, error) {
	if d.Labels[types.LabelSwarmManagedBy] == types.LabelSwarmManagedByValue {
		return ctx, errdefs.Conflict(fmt.Errorf("container is managed by swarm: use the service API instead"))
	}
	return a.pinIsolationMutation(ctx, d, ref)
}

// Re-read the pinned workload before starting or deleting a Pod. Deployment
// Update itself carries resourceVersion; Pod DELETE has its own preconditions.
// There is still no atomic cross-object transaction in Kubernetes.
func (a *KubernetesDockerAdapter) verifyIsolationMutation(ctx context.Context) error {
	if err := a.checkIsolationLease(ctx); err != nil {
		return err
	}
	fence, ok := ctx.Value(isolationMutationKey{}).(isolationMutationIdentity)
	if !ok {
		return errdefs.Conflict(fmt.Errorf("lifecycle operation has no pinned workload"))
	}
	d, err := a.client.AppsV1().Deployments(a.namespace).Get(ctx, fence.name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	_, err = a.pinIsolationMutation(ctx, d, "")
	return err
}

func (a *KubernetesDockerAdapter) isolatedPodOwnedBy(ctx context.Context, d *appsv1.Deployment, p corev1.Pod) (bool, error) {
	if a.isolation == nil {
		return true, nil
	}
	return a.podOwnedByDeployment(ctx, d, p)
}

// Labels select candidates; controller UIDs establish their workload identity.
func (a *KubernetesDockerAdapter) podOwnedByDeployment(ctx context.Context, d *appsv1.Deployment, p corev1.Pod) (bool, error) {
	if d.UID == "" || p.Labels[types.LabelManagedBy] != types.LabelManagedByValue {
		return false, nil
	}
	if a.isolation != nil && (d.Labels[isolationMemberLabel] == "" || p.Labels[isolationMemberLabel] != d.Labels[isolationMemberLabel]) {
		return false, nil
	}
	owner := metav1.GetControllerOf(&p)
	if owner == nil || owner.APIVersion != "apps/v1" {
		return false, nil
	}
	if owner.Kind == "Deployment" {
		return owner.Name == d.Name && owner.UID == d.UID, nil
	}
	if owner.Kind != "ReplicaSet" {
		return false, nil
	}
	rs, err := a.client.AppsV1().ReplicaSets(a.namespace).Get(ctx, owner.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if rs.UID != owner.UID {
		return false, nil
	}
	parent := metav1.GetControllerOf(rs)
	return parent != nil && parent.APIVersion == "apps/v1" && parent.Kind == "Deployment" && parent.Name == d.Name && parent.UID == d.UID, nil
}

func (a *KubernetesDockerAdapter) lifecyclePods(ctx context.Context, d *appsv1.Deployment) (*corev1.PodList, error) {
	list, err := a.client.CoreV1().Pods(a.namespace).List(ctx, podsOf(d.Name))
	if err != nil || a.isolation == nil {
		return list, err
	}
	result := list.DeepCopy()
	result.Items = nil
	for _, p := range list.Items {
		owned, err := a.isolatedPodOwnedBy(ctx, d, p)
		if err != nil {
			return nil, err
		}
		if owned {
			result.Items = append(result.Items, p)
		}
	}
	return result, nil
}

// CheckNetworkIsolation is used at the Docker API boundary. Flat mode
// remains unchanged. An inactive isolation controller never answers a
// request as though its guarantees were still established.
func (a *KubernetesDockerAdapter) CheckNetworkIsolation(ctx context.Context) error {
	if err := a.checkIsolationLease(ctx); err != nil {
		return errdefs.Unavailable(fmt.Errorf("network isolation unavailable: %w", err))
	}
	return nil
}

// A direct Pod is built from a particular template, not just a workload
// name. Re-check the template after the local start serialization boundary.
func (a *KubernetesDockerAdapter) verifyIsolationPodTemplate(ctx context.Context, expected *appsv1.Deployment) error {
	if err := a.verifyIsolationMutation(ctx); err != nil {
		return err
	}
	current, err := a.client.AppsV1().Deployments(a.namespace).Get(ctx, expected.Name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if current.UID != expected.UID || current.Generation != expected.Generation || !reflect.DeepEqual(current.Spec.Template, expected.Spec.Template) {
		return errdefs.Conflict(fmt.Errorf("workload template changed before direct Pod start"))
	}
	return a.checkIsolationLease(ctx)
}
