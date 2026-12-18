package adapter

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/uuid"

	"github.com/portainer/d2k/internal/types"
)

const legacyNetworkStateLabel = types.LabelPrefix + "/network-state"
const legacyNetworkIDsAnnotation = types.LabelPrefix + "/network-ids"

// legacyNetworkStateName matches the published 1.2.x isolation fork.
func legacyNetworkStateName(id string) string {
	sum := sha256.Sum256([]byte(id))
	return fmt.Sprintf("d2k-network-%x", sum[:8])
}

func reservedNetworkName(name, namespace string) bool {
	switch name {
	case namespace, "bridge", "host", "none", "ingress", "default":
		return true
	}
	return false
}

// legacyNetworkRecord validates the old state without trusting arbitrary
// ConfigMaps or accepting an unknown internal/attachable setting.
func legacyNetworkRecord(cm corev1.ConfigMap, namespace string) (networkRecord, error) {
	var r networkRecord
	if cm.Labels[legacyNetworkStateLabel] != "true" || cm.Labels[types.LabelManagedBy] != types.LabelManagedByValue {
		return r, fmt.Errorf("legacy network ConfigMap %q is not owned by d2k", cm.Name)
	}
	r.Name, r.Driver = cm.Data["name"], cm.Data["driver"]
	if strings.TrimSpace(r.Name) == "" || reservedNetworkName(r.Name, namespace) {
		return r, fmt.Errorf("legacy network ConfigMap %q has invalid network name", cm.Name)
	}
	id := networkIDForName(r.Name, namespace)
	if cm.Data["id"] != id || cm.Name != legacyNetworkStateName(id) {
		return r, fmt.Errorf("legacy network ConfigMap %q has inconsistent network identity", cm.Name)
	}
	if r.Driver != "bridge" && r.Driver != "overlay" {
		return r, fmt.Errorf("legacy network %q has unsupported driver %q", r.Name, r.Driver)
	}
	if scope := cm.Data["scope"]; scope != "" && scope != r.summary(namespace).Scope {
		return r, fmt.Errorf("legacy network %q has inconsistent scope", r.Name)
	}
	var err error
	r.Internal, err = strconv.ParseBool(cm.Data["internal"])
	if err != nil {
		return r, fmt.Errorf("legacy network %q has invalid internal setting: %w", r.Name, err)
	}
	r.Attachable, err = strconv.ParseBool(cm.Data["attachable"])
	if err != nil {
		return r, fmt.Errorf("legacy network %q has invalid attachable setting: %w", r.Name, err)
	}
	r.Labels = map[string]string{}
	if raw := cm.Data["labels"]; raw != "" {
		if err := json.Unmarshal([]byte(raw), &r.Labels); err != nil || r.Labels == nil {
			return r, fmt.Errorf("legacy network %q has malformed labels", r.Name)
		}
	}
	for k := range r.Labels {
		if strings.HasPrefix(k, types.LabelPrefix+"/") {
			delete(r.Labels, k)
		}
	}
	r.Labels[types.LabelManagedBy] = types.LabelManagedByValue
	r.Labels[types.LabelWorkloadName] = r.Name
	if r.Internal {
		r.Warnings = []string{"internal is not enforced: containers can reach outside the cluster"}
	}
	return r, nil
}

// planLegacyNetworkImport constructs one conditional namespace patch. Existing
// namespace records remain authoritative: conflicting records are never
// overwritten. The old ConfigMaps remain intact for rollback/inspection.
func planLegacyNetworkImport(annotations map[string]string, legacy []corev1.ConfigMap, namespace string) ([]patchOp, error) {
	current, err := parseNetworkRecords(annotations)
	if err != nil {
		return nil, err
	}
	byName := map[string]networkRecord{}
	for _, r := range current {
		byName[r.Name] = r
	}
	add := map[string]string{}
	for _, cm := range legacy {
		r, err := legacyNetworkRecord(cm, namespace)
		if err != nil {
			return nil, err
		}
		if old, exists := byName[r.Name]; exists {
			if old.summary(namespace).Driver != r.Driver || old.Internal != r.Internal || old.Attachable != r.Attachable || !maps.Equal(old.Labels, r.Labels) {
				return nil, fmt.Errorf("legacy network %q conflicts with the authoritative namespace record", r.Name)
			}
			continue
		}
		key := networkAnnotation(r.Name)
		if _, exists := add[key]; exists {
			return nil, fmt.Errorf("legacy network %q has colliding annotation identity", r.Name)
		}
		raw, err := json.Marshal(r)
		if err != nil {
			return nil, err
		}
		add[key] = string(raw)
		byName[r.Name] = r
	}
	if len(add) == 0 {
		return nil, nil
	}
	if annotations == nil {
		return []patchOp{{Op: "add", Path: "/metadata/annotations", Value: add}}, nil
	}
	ops := make([]patchOp, 0, len(add))
	for key, value := range add {
		ops = append(ops, patchOp{Op: "add", Path: "/metadata/annotations/" + jsonPointerEscape(key), Value: value})
	}
	return ops, nil
}

// importLegacyNetworkRecords is an explicitly invoked maintenance operation,
// not a second network store. Never delete source records during import.
func (a *KubernetesDockerAdapter) importLegacyNetworkRecords(ctx context.Context) error {
	cms, err := a.client.CoreV1().ConfigMaps(a.namespace).List(ctx, metav1.ListOptions{LabelSelector: legacyNetworkStateLabel + "=true"})
	if err != nil {
		return err
	}
	return a.patchNamespace(ctx, func(annotations map[string]string) ([]patchOp, error) {
		return planLegacyNetworkImport(annotations, cms.Items, a.namespace)
	})
}

// LegacyNetworkMigrationPlan is a read-only summary. It deliberately excludes
// workload specifications, credentials, and environment values.
type LegacyNetworkMigrationPlan struct {
	Namespace string   `json:"namespace"`
	Digest    string   `json:"digest"`
	Networks  []string `json:"networks"`
	Workloads []string `json:"workloads_to_update"`
	Services  []string `json:"services_to_update"`
}

type legacyMigrationSnapshot struct {
	NamespaceUID string
	NamespaceRV  string
	Operations   []patchOp
	World        []networkingv1.NetworkPolicyPeer
	Sources      []corev1.ConfigMap
	Deployments  []*appsv1.Deployment
	Services     []*corev1.Service
	Plan         LegacyNetworkMigrationPlan
}

// PlanLegacyNetworkIsolation validates all stopped workloads and their
// Services before changing any namespace annotation or workload.
func (a *KubernetesDockerAdapter) PlanLegacyNetworkIsolation(ctx context.Context) (LegacyNetworkMigrationPlan, error) {
	defer a.lockIsolation()()
	snapshot, err := a.planLegacyMigration(ctx, "")
	if err != nil {
		return LegacyNetworkMigrationPlan{}, err
	}
	return snapshot.Plan, nil
}

func (a *KubernetesDockerAdapter) planLegacyMigration(ctx context.Context, ownLeaseID string) (*legacyMigrationSnapshot, error) {
	if a.isolation == nil {
		return nil, fmt.Errorf("migration requires isolation configuration")
	}
	lease, err := a.client.CoordinationV1().Leases(a.namespace).Get(ctx, isolationLeaseName, metav1.GetOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return nil, err
	}
	if err == nil && lease.Spec.HolderIdentity != nil && *lease.Spec.HolderIdentity != "" && !isolationLeaseExpired(lease, time.Now()) && *lease.Spec.HolderIdentity != ownLeaseID {
		return nil, fmt.Errorf("stop the active isolation controller before migration")
	}
	ns, err := a.client.CoreV1().Namespaces().Get(ctx, a.namespace, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	if ns.UID == "" || ns.ResourceVersion == "" || ns.DeletionTimestamp != nil {
		return nil, fmt.Errorf("namespace has no stable migration identity")
	}
	snapshot := &legacyMigrationSnapshot{
		NamespaceUID: string(ns.UID), NamespaceRV: ns.ResourceVersion,
		World: a.isolation.world,
		Plan:  LegacyNetworkMigrationPlan{Namespace: a.namespace, Networks: []string{}, Workloads: []string{}, Services: []string{}},
	}
	pods, err := a.client.CoreV1().Pods(a.namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	for _, pod := range pods.Items {
		if (pod.Labels[types.LabelManagedBy] == types.LabelManagedByValue || pod.Labels["app"] == "d2k") && pod.Status.Phase != corev1.PodSucceeded && pod.Status.Phase != corev1.PodFailed {
			return nil, fmt.Errorf("stop managed Pod or daemon %q before migration", pod.Name)
		}
	}
	api := a.client.AppsV1().Deployments(a.namespace)
	deps, err := api.List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	cms, err := a.client.CoreV1().ConfigMaps(a.namespace).List(ctx, metav1.ListOptions{LabelSelector: legacyNetworkStateLabel + "=true"})
	if err != nil {
		return nil, err
	}
	snapshot.Operations, err = planLegacyNetworkImport(ns.Annotations, cms.Items, a.namespace)
	if err != nil {
		return nil, err
	}
	// Mark the namespace even when no legacy network records need importing.
	// If the import creates the annotations map, add the marker to that same
	// operation instead of replacing the map in a later JSON patch step.
	modeOps, err := isolationModePatch(ns.Annotations)
	if err != nil {
		return nil, err
	}
	if len(modeOps) != 0 && ns.Annotations == nil && len(snapshot.Operations) == 1 && snapshot.Operations[0].Path == "/metadata/annotations" {
		annotations, ok := snapshot.Operations[0].Value.(map[string]string)
		if !ok {
			return nil, fmt.Errorf("invalid migration annotation operation")
		}
		annotations[isolationModeAnnotation] = isolationModeValue
	} else {
		snapshot.Operations = append(snapshot.Operations, modeOps...)
	}
	snapshot.Sources = cms.Items
	slices.SortFunc(snapshot.Sources, func(a, b corev1.ConfigMap) int { return strings.Compare(a.Name, b.Name) })
	slices.SortFunc(snapshot.Operations, func(a, b patchOp) int { return strings.Compare(a.Path, b.Path) })
	records, err := parseNetworkRecords(ns.Annotations)
	if err != nil {
		return nil, err
	}
	for _, cm := range cms.Items {
		r, err := legacyNetworkRecord(cm, a.namespace)
		if err != nil {
			return nil, err
		}
		if !slices.ContainsFunc(records, func(existing networkRecord) bool { return existing.Name == r.Name }) {
			records = append(records, r)
		}
	}
	catalog, err := isolationNetworkCatalog(records, a.namespace)
	if err != nil {
		return nil, err
	}
	for _, r := range records {
		snapshot.Plan.Networks = append(snapshot.Plan.Networks, r.Name)
	}
	slices.Sort(snapshot.Plan.Networks)

	services, err := a.client.CoreV1().Services(a.namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	var desired []appsv1.Deployment
	slices.SortFunc(deps.Items, func(a, b appsv1.Deployment) int { return strings.Compare(a.Name, b.Name) })
	slices.SortFunc(services.Items, func(a, b corev1.Service) int { return strings.Compare(a.Name, b.Name) })
	for _, d := range deps.Items {
		managed := d.Labels[types.LabelManagedBy] == types.LabelManagedByValue
		if !managed && d.Labels["app"] != "d2k" {
			continue
		}
		if d.Spec.Replicas == nil || *d.Spec.Replicas != 0 || d.DeletionTimestamp != nil {
			return nil, fmt.Errorf("scale managed Deployment or daemon %q to zero before migration", d.Name)
		}
		if !managed {
			continue
		}
		if d.UID == "" || d.ResourceVersion == "" {
			return nil, fmt.Errorf("workload %q has no stable identity", d.Name)
		}
		next := d.DeepCopy()
		swarm := d.Labels[types.LabelSwarmManagedBy] == types.LabelSwarmManagedByValue
		var refs []string
		if raw, ok := d.Annotations[legacyNetworkIDsAnnotation]; ok {
			if err := json.Unmarshal([]byte(raw), &refs); err != nil || refs == nil {
				return nil, fmt.Errorf("invalid legacy membership on %q", d.Name)
			}
		} else {
			refs, err = strictIsolationMembership(d)
			if err != nil {
				return nil, err
			}
		}
		names, err := resolveIsolationNetworks(catalog, a.namespace, refs, swarm)
		if err != nil {
			return nil, err
		}
		if d.Labels[isolationMemberLabel] != "" {
			current, err := strictIsolationMembership(d)
			if err != nil || !slices.Equal(current, names) || d.Spec.Template.Labels[isolationMemberLabel] != d.Labels[isolationMemberLabel] {
				return nil, fmt.Errorf("conflicting migrated membership on %q", d.Name)
			}
		} else {
			// Derive a stable token from the actual workload UID so repeated
			// previews do not generate different plans.
			next.Labels[isolationMemberLabel] = string(d.UID)
		}
		var ports []isolationPort
		for _, service := range services.Items {
			labelOwner := service.Labels[types.LabelWorkloadName]
			if swarm {
				labelOwner = service.Labels[types.LabelSwarmService]
			}
			if labelOwner != d.Name && service.Spec.Selector["app"] != d.Name {
				continue
			}
			if service.Labels[types.LabelManagedBy] != types.LabelManagedByValue || labelOwner != d.Name || service.Spec.Selector["app"] != d.Name || service.UID == "" || service.ResourceVersion == "" {
				return nil, fmt.Errorf("service %q has ambiguous workload ownership", service.Name)
			}
			if service.Spec.Type == corev1.ServiceTypeExternalName || len(service.Spec.ExternalIPs) != 0 {
				return nil, fmt.Errorf("service %q has unsupported external routing; review it manually", service.Name)
			}
			for _, owner := range service.OwnerReferences {
				if owner.APIVersion != "apps/v1" || owner.Kind != "Deployment" || owner.Name != d.Name || owner.UID != d.UID {
					return nil, fmt.Errorf("service %q has a foreign owner", service.Name)
				}
			}
			if service.Spec.Type == corev1.ServiceTypeLoadBalancer || service.Spec.Type == corev1.ServiceTypeNodePort {
				for _, p := range service.Spec.Ports {
					if p.TargetPort.Type != intstr.Int {
						return nil, fmt.Errorf("service %q uses a named targetPort; review it manually", service.Name)
					}
					target := p.TargetPort.IntVal
					if target == 0 {
						target = p.Port
					}
					protocol := p.Protocol
					if protocol == "" {
						protocol = corev1.ProtocolTCP
					}
					port := isolationPort{Protocol: protocol, Port: target}
					if !slices.Contains(ports, port) {
						ports = append(ports, port)
					}
				}
			}
			bound := service.DeepCopy()
			a.bindIsolationService(bound, next)
			if !reflect.DeepEqual(bound, &service) {
				snapshot.Services = append(snapshot.Services, bound)
				snapshot.Plan.Services = append(snapshot.Plan.Services, service.Name)
			}
		}
		slices.SortFunc(ports, func(a, b isolationPort) int {
			if a.Protocol != b.Protocol {
				return strings.Compare(string(a.Protocol), string(b.Protocol))
			}
			return cmp.Compare(a.Port, b.Port)
		})
		if err := prepareIsolationDeploymentWithCatalog(next, catalog, a.namespace, names, swarm, ports); err != nil {
			return nil, err
		}
		desired = append(desired, *next)
		if !reflect.DeepEqual(next, &d) {
			snapshot.Deployments = append(snapshot.Deployments, next)
			snapshot.Plan.Workloads = append(snapshot.Plan.Workloads, d.Name)
		}
	}
	// Project DNS Services are shared by several Deployments, not owned by
	// a single network token. Validate the actual owners before narrowing
	// their selector and recording the exact project identity.
	for _, service := range services.Items {
		if service.Labels[types.LabelComposeProject] == "" && service.Spec.Selector[types.LabelComposeProject] == "" {
			continue
		}
		var project string
		for _, owner := range service.OwnerReferences {
			for _, d := range desired {
				if d.Name == owner.Name && d.UID == owner.UID {
					project = recordedLabels(d.ObjectMeta)["com.docker.compose.project"]
					break
				}
			}
			if project != "" {
				break
			}
		}
		if service.UID == "" || service.ResourceVersion == "" {
			return nil, fmt.Errorf("project DNS service %q has no stable identity", service.Name)
		}
		if err := validateProjectDNSService(&service, project, desired); err != nil {
			return nil, err
		}
		bound := service.DeepCopy()
		bindProjectDNSService(bound, project)
		if !reflect.DeepEqual(bound, &service) {
			snapshot.Services = append(snapshot.Services, bound)
			snapshot.Plan.Services = append(snapshot.Plan.Services, service.Name)
		}
	}
	if _, err := compileIsolationPolicies(a.namespace, records, desired, a.isolation.world); err != nil {
		return nil, err
	}
	encoded, err := json.Marshal(snapshot)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(encoded)
	snapshot.Plan.Digest = fmt.Sprintf("%x", sum)
	return snapshot, nil
}

// ApplyLegacyNetworkIsolation re-plans before mutation and requires the exact
// preview digest. Each write is conditional on its observed version. This is
// not a multi-object transaction: on interruption, stay offline and re-plan.
// Legacy ConfigMaps and NetworkPolicies are intentionally preserved.
func (a *KubernetesDockerAdapter) ApplyLegacyNetworkIsolation(ctx context.Context, confirmation string) error {
	defer a.lockIsolation()()
	snapshot, err := a.planLegacyMigration(ctx, "")
	if err != nil {
		return err
	}
	if confirmation == "" || confirmation != snapshot.Plan.Digest {
		return fmt.Errorf("migration plan changed or confirmation digest is missing; preview again")
	}
	// Reserve the same Lease used by serving controllers. Keep the migration
	// adapter separate so a read-only preview never activates a reconciler.
	leaseAdapter := NewWithClient(a.client, a.namespace)
	leaseAdapter.isolation = &networkIsolationController{leaseID: string(uuid.NewUUID())}
	if err := leaseAdapter.acquireIsolationLease(ctx); err != nil {
		return err
	}
	leaseAdapter.isolation.active.Store(true)
	leaseCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		leaseAdapter.runIsolationLease(leaseCtx, cancel)
	}()
	defer func() {
		cancel()
		<-done
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		leaseAdapter.releaseIsolationLease(cleanup)
	}()
	snapshot, err = a.planLegacyMigration(leaseCtx, leaseAdapter.isolation.leaseID)
	if err != nil {
		return err
	}
	if snapshot.Plan.Digest != confirmation {
		return fmt.Errorf("migration plan changed while reserving the Lease; preview again")
	}
	check := func() error {
		return leaseAdapter.checkIsolationLease(leaseCtx)
	}
	if len(snapshot.Operations) != 0 {
		ops := append([]patchOp{
			{Op: "test", Path: "/metadata/uid", Value: snapshot.NamespaceUID},
			{Op: "test", Path: "/metadata/resourceVersion", Value: snapshot.NamespaceRV},
		}, snapshot.Operations...)
		body, err := json.Marshal(ops)
		if err != nil {
			return err
		}
		if err := check(); err != nil {
			return err
		}
		if _, err := a.client.CoreV1().Namespaces().Patch(leaseCtx, a.namespace, k8stypes.JSONPatchType, body, metav1.PatchOptions{}); err != nil {
			return err
		}
	}
	for _, d := range snapshot.Deployments {
		if err := check(); err != nil {
			return err
		}
		if _, err := a.client.AppsV1().Deployments(a.namespace).Update(leaseCtx, d, metav1.UpdateOptions{}); err != nil {
			return fmt.Errorf("migration interrupted at workload %q; keep workloads stopped and preview again: %w", d.Name, err)
		}
	}
	for _, svc := range snapshot.Services {
		if err := check(); err != nil {
			return err
		}
		if _, err := a.client.CoreV1().Services(a.namespace).Update(leaseCtx, svc, metav1.UpdateOptions{}); err != nil {
			return fmt.Errorf("migration interrupted at Service %q; keep workloads stopped and preview again: %w", svc.Name, err)
		}
	}
	return nil
}
