package adapter

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"

	"github.com/portainer/d2k/internal/errdefs"
	"github.com/portainer/d2k/internal/types"
)

func (a *KubernetesDockerAdapter) configureSwarmHealth(d *appsv1.Deployment, spec swarmServiceSpec) error {
	if !a.swarmHealthController {
		if swarmHealthGateEnabled(d.Spec.Template.Spec) {
			return errdefs.Conflict(fmt.Errorf("cannot disable health controller on a gated service; migrate explicitly"))
		}
		return nil
	}
	h, err := readDockerHealthConfig(d)
	if err != nil {
		return err
	}
	enabled := healthcheckEnabled(h)
	if enabled {
		if strings.EqualFold(spec.EndpointSpec.Mode, "dnsrr") || d.Annotations[types.AnnotationEndpointMode] == "dnsrr" {
			return errdefs.InvalidParameter(fmt.Errorf("health-gated services do not support dnsrr"))
		}
		for _, p := range spec.EndpointSpec.Ports {
			if strings.EqualFold(p.PublishMode, "host") {
				return errdefs.InvalidParameter(fmt.Errorf("health-gated services do not support host publication"))
			}
		}
		for _, c := range d.Spec.Template.Spec.Containers {
			for _, p := range c.Ports {
				if p.HostPort != 0 {
					return errdefs.InvalidParameter(fmt.Errorf("health-gated services do not support host ports"))
				}
			}
		}
	}
	gate := corev1.PodConditionType(types.HealthReadinessGate)
	gates := d.Spec.Template.Spec.ReadinessGates[:0]
	for _, g := range d.Spec.Template.Spec.ReadinessGates {
		if g.ConditionType != gate {
			gates = append(gates, g)
		}
	}
	if enabled {
		c, err := swarmServiceContainer(d)
		if err != nil {
			return err
		}
		gates = append(gates, corev1.PodReadinessGate{ConditionType: gate})
		c.ReadinessProbe = nil
	}
	d.Spec.Template.Spec.ReadinessGates = gates
	policy, err := decodeSwarmHealthRestartPolicyStrict(d.Annotations[types.AnnotationSwarmRestartPolicy])
	if err != nil {
		return err
	}
	if req := spec.TaskTemplate.RestartPolicy; req != nil {
		policy = defaultSwarmHealthRestartPolicy()
		if req.Condition != "" {
			policy.Condition = req.Condition
		}
		if req.Delay != nil {
			policy.Delay = time.Duration(*req.Delay)
		}
		policy.MaxAttempts = req.MaxAttempts
		policy.Window = time.Duration(req.Window)
	}
	raw, err := json.Marshal(policy)
	if err != nil {
		return err
	}
	d.Annotations[types.AnnotationSwarmRestartPolicy] = string(raw)
	if d.Spec.Template.Annotations == nil {
		d.Spec.Template.Annotations = map[string]string{}
	}
	// A rolling update must not run the new health command in an old Pod.
	// Store the exact settings in the Pod template, making them revision-local.
	if enabled {
		if err := storeDockerHealthConfig(d.Spec.Template.Annotations, h); err != nil {
			return err
		}
		d.Spec.Template.Annotations[types.AnnotationSwarmRestartPolicy] = string(raw)
	} else {
		delete(d.Spec.Template.Annotations, types.AnnotationHealthcheck)
		delete(d.Spec.Template.Annotations, types.AnnotationSwarmRestartPolicy)
	}
	return nil
}
