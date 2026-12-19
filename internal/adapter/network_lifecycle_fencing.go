package adapter

import (
	"context"
	"fmt"
	"reflect"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"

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
	if err != nil {
		return nil, err
	}
	result := list.DeepCopy()
	result.Items = nil
	for _, p := range list.Items {
		owned, err := a.podOwnedByDeployment(ctx, d, p)
		if err != nil {
			return nil, err
		}
		if owned {
			if p.UID == "" {
				return nil, errdefs.Conflict(fmt.Errorf("owned Pod %q has no UID", p.Name))
			}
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
	if current.UID != expected.UID || current.Generation != expected.Generation || !apiequality.Semantic.DeepEqual(current.Spec.Template, expected.Spec.Template) {
		return errdefs.Conflict(fmt.Errorf("workload template changed before direct Pod start"))
	}
	return a.checkIsolationLease(ctx)
}

// deleteUnchangedDeployment retries resource-version conflicts caused by native
// status updates, not a concurrent change to the workload or its ownership.
func (a *KubernetesDockerAdapter) deleteUnchangedDeployment(ctx context.Context, expected *appsv1.Deployment) error {
	api := a.client.AppsV1().Deployments(a.namespace)
	// The Deployment controller owns its revision annotation and managedFields.
	// Compare every other metadata field, including the run and network intent.
	intent := func(d *appsv1.Deployment) *metav1.ObjectMeta {
		m := d.ObjectMeta.DeepCopy()
		m.ResourceVersion = ""
		m.ManagedFields = nil
		delete(m.Annotations, "deployment.kubernetes.io/revision")
		if len(m.Annotations) == 0 {
			m.Annotations = nil
		}
		if len(m.Labels) == 0 {
			m.Labels = nil
		}
		return m
	}
	want := intent(expected)
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if err := a.checkIsolationLease(ctx); err != nil {
			return err
		}
		current, err := api.Get(ctx, expected.Name, metav1.GetOptions{})
		if err != nil {
			return err
		}
		if current.UID != expected.UID || current.DeletionTimestamp != nil ||
			!reflect.DeepEqual(intent(current), want) || !apiequality.Semantic.DeepEqual(current.Spec, expected.Spec) {
			return errdefs.Conflict(fmt.Errorf("workload %q changed before removal", expected.Name))
		}
		if err := a.checkIsolationLease(ctx); err != nil {
			return err
		}
		return api.Delete(ctx, current.Name, metav1.DeleteOptions{
			PropagationPolicy: ptr(metav1.DeletePropagationForeground),
			Preconditions:     &metav1.Preconditions{UID: &current.UID, ResourceVersion: &current.ResourceVersion},
		})
	})
}
