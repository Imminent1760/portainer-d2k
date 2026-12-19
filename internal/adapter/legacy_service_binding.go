package adapter

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"maps"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/portainer/d2k/internal/types"
)

// LegacyServiceBindingPlan identifies the exact objects and routing metadata
// an operator reviewed. Legacy labels are not proof of ownership on their own.
type LegacyServiceBindingPlan struct {
	Namespace         string               `json:"namespace"`
	NamespaceUID      string               `json:"namespace_uid"`
	NamespaceVersion  string               `json:"namespace_resource_version"`
	Deployment        string               `json:"deployment"`
	DeploymentUID     string               `json:"deployment_uid"`
	DeploymentVersion string               `json:"deployment_resource_version"`
	Service           string               `json:"service"`
	ServiceUID        string               `json:"service_uid"`
	ServiceVersion    string               `json:"service_resource_version"`
	ServiceType       corev1.ServiceType   `json:"service_type"`
	ClusterIP         string               `json:"cluster_ip"`
	Ports             []corev1.ServicePort `json:"ports"`
	OldSelector       map[string]string    `json:"old_selector"`
	NewSelector       map[string]string    `json:"new_selector"`
	Digest            string               `json:"digest"`
}

func validateLegacyServiceBinding(svc *corev1.Service, d *appsv1.Deployment) error {
	if d.UID == "" || d.ResourceVersion == "" || svc.UID == "" || svc.ResourceVersion == "" ||
		d.Namespace != svc.Namespace || d.DeletionTimestamp != nil || svc.DeletionTimestamp != nil ||
		d.CreationTimestamp.IsZero() || svc.CreationTimestamp.IsZero() || svc.CreationTimestamp.Before(&d.CreationTimestamp) ||
		len(svc.OwnerReferences) != 0 {
		return fmt.Errorf("service or Deployment has ambiguous, stale or already-bound identity")
	}
	for _, labels := range []map[string]string{d.Labels, d.Spec.Template.Labels, svc.Labels} {
		if labels[types.LabelManagedBy] != types.LabelManagedByValue || labels["app"] != d.Name || labels[isolationMemberLabel] != "" {
			return fmt.Errorf("legacy workload and Service labels do not match")
		}
	}
	if !maps.Equal(svc.Spec.Selector, map[string]string{"app": d.Name}) &&
		!maps.Equal(svc.Spec.Selector, map[string]string{"app": d.Name, types.LabelManagedBy: types.LabelManagedByValue}) {
		return fmt.Errorf("service has an unexpected legacy selector")
	}
	if svc.Spec.ExternalName != "" || len(svc.Spec.ExternalIPs) != 0 {
		return fmt.Errorf("external routing requires separate operator review")
	}
	dns := svc.Annotations[types.LabelPrefix+"/dns-service"] == "true"
	swarm := d.Labels[types.LabelSwarmManagedBy] == types.LabelSwarmManagedByValue
	if swarm {
		if svc.Labels[types.LabelSwarmManagedBy] != types.LabelSwarmManagedByValue ||
			d.Labels[types.LabelSwarmService] != d.Name || svc.Labels[types.LabelSwarmService] != d.Name ||
			svc.Labels[types.LabelSwarmStack] != d.Labels[types.LabelSwarmStack] {
			return fmt.Errorf("legacy Swarm Service identity does not match")
		}
		if dns {
			if svc.Annotations[types.LabelPrefix+"/dns-for-deploy"] != d.Name {
				return fmt.Errorf("legacy Swarm DNS owner does not match")
			}
		} else if svc.Name != serviceName(d.Name)+"-lb" {
			return fmt.Errorf("unexpected legacy Swarm publication name")
		}
	} else {
		if svc.Labels[types.LabelSwarmManagedBy] != "" || svc.Labels[types.LabelWorkloadName] != d.Name {
			return fmt.Errorf("legacy standalone Service identity does not match")
		}
		if dns && svc.Name != serviceName(d.Name) || !dns && svc.Name != publishedServiceName(d.Name) {
			return fmt.Errorf("unexpected legacy standalone Service name")
		}
	}
	if dns {
		if svc.Spec.Type != corev1.ServiceTypeClusterIP && svc.Spec.Type != "" {
			return fmt.Errorf("legacy DNS Service has unexpected type")
		}
	} else if svc.Spec.Type != corev1.ServiceTypeLoadBalancer && svc.Spec.Type != corev1.ServiceTypeNodePort {
		return fmt.Errorf("legacy published Service has unexpected type")
	}
	return nil
}

// PlanLegacyServiceBinding is an offline, read-only preview for one explicitly
// selected Service. It never infers consent from a label or starts a listener.
func (a *KubernetesDockerAdapter) PlanLegacyServiceBinding(ctx context.Context, service, deployment string) (LegacyServiceBindingPlan, error) {
	plan, _, err := a.planLegacyServiceBinding(ctx, service, deployment)
	return plan, err
}

func (a *KubernetesDockerAdapter) planLegacyServiceBinding(ctx context.Context, service, deployment string) (LegacyServiceBindingPlan, *corev1.Service, error) {
	var plan LegacyServiceBindingPlan
	if a.isolation != nil || service == "" || deployment == "" {
		return plan, nil, fmt.Errorf("explicit Service and Deployment names in flat mode are required")
	}
	if err := a.ValidateNetworkIsolationMode(ctx); err != nil {
		return plan, nil, err
	}
	ns, err := a.client.CoreV1().Namespaces().Get(ctx, a.namespace, metav1.GetOptions{})
	if err != nil {
		return plan, nil, err
	}
	if ns.UID == "" || ns.ResourceVersion == "" || ns.DeletionTimestamp != nil {
		return plan, nil, fmt.Errorf("namespace has no stable identity")
	}
	deps, err := a.client.AppsV1().Deployments(a.namespace).List(ctx, metav1.ListOptions{LabelSelector: "app=d2k"})
	if err != nil {
		return plan, nil, err
	}
	for _, daemon := range deps.Items {
		if daemon.Labels[types.LabelManagedBy] != types.LabelManagedByValue && (daemon.Spec.Replicas == nil || *daemon.Spec.Replicas != 0) {
			return plan, nil, fmt.Errorf("stop daemon Deployment %q before binding Services", daemon.Name)
		}
	}
	pods, err := a.client.CoreV1().Pods(a.namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return plan, nil, err
	}
	for _, pod := range pods.Items {
		if pod.Labels["app"] == "d2k" && pod.Labels[types.LabelManagedBy] != types.LabelManagedByValue &&
			pod.Status.Phase != corev1.PodSucceeded && pod.Status.Phase != corev1.PodFailed {
			return plan, nil, fmt.Errorf("wait for daemon Pod %q to stop", pod.Name)
		}
	}
	d, err := a.client.AppsV1().Deployments(a.namespace).Get(ctx, deployment, metav1.GetOptions{})
	if err != nil {
		return plan, nil, err
	}
	svc, err := a.client.CoreV1().Services(a.namespace).Get(ctx, service, metav1.GetOptions{})
	if err != nil {
		return plan, nil, err
	}
	if err := validateLegacyServiceBinding(svc, d); err != nil {
		return plan, nil, err
	}
	for _, pod := range pods.Items {
		if pod.Labels["app"] != d.Name || pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			continue
		}
		owned, err := a.podOwnedByDeployment(ctx, d, pod)
		if err != nil {
			return plan, nil, err
		}
		if !owned || pod.UID == "" {
			return plan, nil, fmt.Errorf("pod %q makes the legacy selector ambiguous", pod.Name)
		}
	}
	plan = LegacyServiceBindingPlan{
		Namespace: ns.Name, NamespaceUID: string(ns.UID), NamespaceVersion: ns.ResourceVersion,
		Deployment: d.Name, DeploymentUID: string(d.UID), DeploymentVersion: d.ResourceVersion,
		Service: svc.Name, ServiceUID: string(svc.UID), ServiceVersion: svc.ResourceVersion,
		ServiceType: svc.Spec.Type, ClusterIP: svc.Spec.ClusterIP, Ports: svc.Spec.Ports,
		OldSelector: maps.Clone(svc.Spec.Selector),
	}
	a.bindWorkloadService(svc, d)
	plan.NewSelector = maps.Clone(svc.Spec.Selector)
	raw, err := json.Marshal(plan)
	if err != nil {
		return plan, nil, err
	}
	plan.Digest = fmt.Sprintf("%x", sha256.Sum256(raw))
	return plan, svc, nil
}

// ApplyLegacyServiceBinding repeats the review and uses the Service's original
// resourceVersion. Keep every daemon and other writer stopped; a Deployment
// replacement and a Service update cannot form one Kubernetes transaction.
func (a *KubernetesDockerAdapter) ApplyLegacyServiceBinding(ctx context.Context, service, deployment, confirm string) error {
	plan, svc, err := a.planLegacyServiceBinding(ctx, service, deployment)
	if err != nil {
		return err
	}
	if confirm == "" || confirm != plan.Digest {
		return fmt.Errorf("service binding plan changed; review a fresh preview")
	}
	_, err = a.client.CoreV1().Services(a.namespace).Update(ctx, svc, metav1.UpdateOptions{})
	return err
}
