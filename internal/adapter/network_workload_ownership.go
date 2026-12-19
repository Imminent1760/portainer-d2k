package adapter

import (
	"context"
	"fmt"
	"maps"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/portainer/d2k/internal/types"
)

// Bind Service metadata to the immutable workload identity in both modes.
// Only isolated workloads carry the isolation token in their selector.
func (a *KubernetesDockerAdapter) bindWorkloadService(svc *corev1.Service, d *appsv1.Deployment) {
	svc.Labels = maps.Clone(svc.Labels)
	if svc.Labels == nil {
		svc.Labels = map[string]string{}
	}
	svc.Spec.Selector = maps.Clone(svc.Spec.Selector)
	if svc.Spec.Selector == nil {
		svc.Spec.Selector = map[string]string{}
	}
	svc.Spec.Selector[types.LabelManagedBy] = types.LabelManagedByValue
	if a.isolation != nil {
		token := d.Labels[isolationMemberLabel]
		svc.Labels[isolationMemberLabel] = token
		svc.Spec.Selector[isolationMemberLabel] = token
	}
	svc.OwnerReferences = []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "Deployment", Name: d.Name, UID: d.UID}}
}

// Legacy labels alone cannot prove which incarnation owns a Service.
func serviceBoundToDeployment(svc *corev1.Service, d *appsv1.Deployment) bool {
	if d.UID == "" || svc.UID == "" || svc.Labels[types.LabelManagedBy] != types.LabelManagedByValue ||
		svc.Spec.Selector["app"] != d.Name || len(svc.OwnerReferences) != 1 {
		return false
	}
	token := d.Labels[isolationMemberLabel]
	if svc.Labels[isolationMemberLabel] != token || svc.Spec.Selector[isolationMemberLabel] != token {
		return false
	}
	ref := svc.OwnerReferences[0]
	return ref.APIVersion == "apps/v1" && ref.Kind == "Deployment" && ref.Name == d.Name && ref.UID == d.UID
}

func (a *KubernetesDockerAdapter) containerServiceMatches(ctx context.Context, name string, d *appsv1.Deployment) bool {
	return a.ownService(ctx, name, d) != nil
}

func (a *KubernetesDockerAdapter) deleteContainerService(ctx context.Context, name string, d *appsv1.Deployment) {
	if svc := a.ownService(ctx, name, d); svc != nil {
		_ = a.client.CoreV1().Services(a.namespace).Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &svc.UID, ResourceVersion: &svc.ResourceVersion}})
	}
}

const composeProjectNameAnnotation = types.LabelPrefix + "/compose-project-name"

// A shared headless Service cannot carry one workload token. Bind it to the
// exact Compose project, managed Pods, and the live Deployment owner UIDs.
func validateProjectDNSService(svc *corev1.Service, project string, deployments []appsv1.Deployment) error {
	label := sanitiseResourceName(project)
	selector := map[string]string{types.LabelComposeProject: label}
	strict := map[string]string{types.LabelComposeProject: label, types.LabelManagedBy: types.LabelManagedByValue}
	if project == "" || svc.Name != projectDNSName(project) || svc.Labels[types.LabelManagedBy] != types.LabelManagedByValue ||
		svc.Labels[types.LabelComposeProject] != label || svc.Spec.ClusterIP != corev1.ClusterIPNone ||
		(svc.Spec.Type != "" && svc.Spec.Type != corev1.ServiceTypeClusterIP) || len(svc.Spec.ExternalIPs) != 0 ||
		len(svc.Spec.Ports) != 0 || svc.Spec.ExternalName != "" || !svc.Spec.PublishNotReadyAddresses ||
		(!maps.Equal(svc.Spec.Selector, selector) && !maps.Equal(svc.Spec.Selector, strict)) || svc.DeletionTimestamp != nil {
		return fmt.Errorf("service %q is not a compatible Compose DNS service", svc.Name)
	}
	if raw := svc.Annotations[composeProjectNameAnnotation]; raw != "" && raw != project {
		return fmt.Errorf("service %q belongs to a different Compose project", svc.Name)
	}
	members := map[string]appsv1.Deployment{}
	for _, d := range deployments {
		if d.Labels[types.LabelComposeProject] != label && d.Spec.Template.Labels[types.LabelComposeProject] != label {
			continue
		}
		if d.UID == "" || d.Labels[types.LabelManagedBy] != types.LabelManagedByValue ||
			d.Spec.Template.Labels[types.LabelManagedBy] != types.LabelManagedByValue ||
			d.Labels[types.LabelComposeProject] != label || d.Spec.Template.Labels[types.LabelComposeProject] != label ||
			recordedLabels(d.ObjectMeta)["com.docker.compose.project"] != project || d.Spec.Template.Spec.Subdomain != svc.Name {
			return fmt.Errorf("workload %q has a conflicting Compose project DNS identity", d.Name)
		}
		members[d.Name] = d
	}
	if len(svc.OwnerReferences) == 0 {
		return fmt.Errorf("service %q has no Compose Deployment owners", svc.Name)
	}
	for _, owner := range svc.OwnerReferences {
		d, ok := members[owner.Name]
		if !ok || owner.APIVersion != "apps/v1" || owner.Kind != "Deployment" || owner.UID != d.UID {
			return fmt.Errorf("service %q has a foreign or stale Compose owner", svc.Name)
		}
	}
	return nil
}

func bindProjectDNSService(svc *corev1.Service, project string) {
	if svc.Annotations == nil {
		svc.Annotations = map[string]string{}
	}
	svc.Annotations[composeProjectNameAnnotation] = project
	svc.Spec.Selector[types.LabelManagedBy] = types.LabelManagedByValue
}
