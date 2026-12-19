package adapter

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/portainer/d2k/internal/errdefs"
)

// Refuse removal when an observed Pod or built-in controller template
// references the object. The caller serializes managed reference creation
// against removal; native writers can still race across Kubernetes objects.
func (a *KubernetesDockerAdapter) ensureResourceUnused(ctx context.Context, kind, name string) error {
	inUse := func(owner string) error {
		return errdefs.Conflict(fmt.Errorf("%s %q is in use by %s", kind, name, owner))
	}
	uses := func(spec corev1.PodSpec) bool { return podReferencesResource(spec, kind, name) }
	opts := metav1.ListOptions{}
	apps := a.client.AppsV1()
	deps, err := apps.Deployments(a.namespace).List(ctx, opts)
	if err != nil {
		return fmt.Errorf("unable to list deployments: %w", err)
	}
	for _, d := range deps.Items {
		if uses(d.Spec.Template.Spec) {
			return inUse("Deployment/" + d.Name)
		}
	}
	rs, err := apps.ReplicaSets(a.namespace).List(ctx, opts)
	if err != nil {
		return fmt.Errorf("unable to list replicasets: %w", err)
	}
	for _, d := range rs.Items {
		if uses(d.Spec.Template.Spec) {
			return inUse("ReplicaSet/" + d.Name)
		}
	}
	sts, err := apps.StatefulSets(a.namespace).List(ctx, opts)
	if err != nil {
		return fmt.Errorf("unable to list statefulsets: %w", err)
	}
	for _, d := range sts.Items {
		if uses(d.Spec.Template.Spec) {
			return inUse("StatefulSet/" + d.Name)
		}
		if kind == "volume" {
			for _, template := range d.Spec.VolumeClaimTemplates {
				prefix := template.Name + "-" + d.Name + "-"
				if ordinal, ok := strings.CutPrefix(name, prefix); ok {
					if n, err := strconv.ParseUint(ordinal, 10, 32); err == nil && strconv.FormatUint(n, 10) == ordinal {
						return inUse("StatefulSet/" + d.Name + " claim template")
					}
				}
			}
		}
	}
	ds, err := apps.DaemonSets(a.namespace).List(ctx, opts)
	if err != nil {
		return fmt.Errorf("unable to list daemonsets: %w", err)
	}
	for _, d := range ds.Items {
		if uses(d.Spec.Template.Spec) {
			return inUse("DaemonSet/" + d.Name)
		}
	}
	batch := a.client.BatchV1()
	jobs, err := batch.Jobs(a.namespace).List(ctx, opts)
	if err != nil {
		return fmt.Errorf("unable to list jobs: %w", err)
	}
	for _, d := range jobs.Items {
		if uses(d.Spec.Template.Spec) {
			return inUse("Job/" + d.Name)
		}
	}
	cron, err := batch.CronJobs(a.namespace).List(ctx, opts)
	if err != nil {
		return fmt.Errorf("unable to list cronjobs: %w", err)
	}
	for _, d := range cron.Items {
		if uses(d.Spec.JobTemplate.Spec.Template.Spec) {
			return inUse("CronJob/" + d.Name)
		}
	}
	core := a.client.CoreV1()
	rc, err := core.ReplicationControllers(a.namespace).List(ctx, opts)
	if err != nil {
		return fmt.Errorf("unable to list replicationcontrollers: %w", err)
	}
	for _, d := range rc.Items {
		if d.Spec.Template != nil && uses(d.Spec.Template.Spec) {
			return inUse("ReplicationController/" + d.Name)
		}
	}
	pods, err := core.Pods(a.namespace).List(ctx, opts)
	if err != nil {
		return fmt.Errorf("unable to list pods: %w", err)
	}
	for _, p := range pods.Items {
		if uses(p.Spec) {
			return inUse("Pod/" + p.Name)
		}
	}
	return nil
}

func podReferencesResource(spec corev1.PodSpec, kind, name string) bool {
	for _, v := range spec.Volumes {
		switch kind {
		case "volume":
			if v.PersistentVolumeClaim != nil && v.PersistentVolumeClaim.ClaimName == name {
				return true
			}
		case "secret":
			if v.Secret != nil && v.Secret.SecretName == name || v.CSI != nil && v.CSI.NodePublishSecretRef != nil && v.CSI.NodePublishSecretRef.Name == name {
				return true
			}
		case "config":
			if v.ConfigMap != nil && v.ConfigMap.Name == name {
				return true
			}
		}
		if v.Projected != nil {
			for _, source := range v.Projected.Sources {
				if kind == "secret" && source.Secret != nil && source.Secret.Name == name || kind == "config" && source.ConfigMap != nil && source.ConfigMap.Name == name {
					return true
				}
			}
		}
	}
	if kind == "secret" {
		for _, ref := range spec.ImagePullSecrets {
			if ref.Name == name {
				return true
			}
		}
	}
	for _, c := range spec.Containers {
		if envReferencesResource(c.Env, c.EnvFrom, kind, name) {
			return true
		}
	}
	for _, c := range spec.InitContainers {
		if envReferencesResource(c.Env, c.EnvFrom, kind, name) {
			return true
		}
	}
	for _, c := range spec.EphemeralContainers {
		if envReferencesResource(c.Env, c.EnvFrom, kind, name) {
			return true
		}
	}
	return false
}

func envReferencesResource(env []corev1.EnvVar, from []corev1.EnvFromSource, kind, name string) bool {
	for _, source := range from {
		if kind == "secret" && source.SecretRef != nil && source.SecretRef.Name == name || kind == "config" && source.ConfigMapRef != nil && source.ConfigMapRef.Name == name {
			return true
		}
	}
	for _, variable := range env {
		source := variable.ValueFrom
		if source != nil && (kind == "secret" && source.SecretKeyRef != nil && source.SecretKeyRef.Name == name || kind == "config" && source.ConfigMapKeyRef != nil && source.ConfigMapKeyRef.Name == name) {
			return true
		}
	}
	return false
}
