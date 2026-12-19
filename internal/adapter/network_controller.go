package adapter

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog/log"
	appsv1 "k8s.io/api/apps/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/client-go/util/retry"

	"github.com/portainer/d2k/internal/errdefs"
	"github.com/portainer/d2k/internal/types"
)

type networkIsolationController struct {
	mu        sync.Mutex
	lifecycle sync.Mutex
	world     []networkingv1.NetworkPolicyPeer
	active    atomic.Bool
	leaseID   string
	cancel    context.CancelFunc
	leaseDone chan struct{}
	runDone   chan struct{}
}

func (a *KubernetesDockerAdapter) lockIsolation() func() {
	if a.isolation == nil {
		return func() {}
	}
	a.isolation.mu.Lock()
	return a.isolation.mu.Unlock
}

func (a *KubernetesDockerAdapter) isolationCatalog(ctx context.Context) (map[string]networkRecord, error) {
	records, err := a.networkRecords(ctx)
	if err != nil {
		return nil, err
	}
	return isolationNetworkCatalog(records, a.namespace)
}

func (a *KubernetesDockerAdapter) prepareIsolationDeployment(ctx context.Context, d *appsv1.Deployment, refs []string, swarm bool, ports []isolationPort) error {
	if a.isolation == nil {
		return nil
	}
	catalog, err := a.isolationCatalog(ctx)
	if err != nil {
		return err
	}
	return prepareIsolationDeploymentWithCatalog(d, catalog, a.namespace, refs, swarm, ports)
}

func prepareIsolationDeploymentWithCatalog(d *appsv1.Deployment, catalog map[string]networkRecord, namespace string, refs []string, swarm bool, ports []isolationPort) error {
	if refs == nil {
		refs = []string{"bridge"}
		if swarm {
			refs = []string{namespace}
		}
	}
	names, err := resolveIsolationNetworks(catalog, namespace, refs, swarm)
	if err != nil {
		return errdefs.InvalidParameter(err)
	}
	if len(ports) > 0 && (len(names) == 0 || slices.Contains(names, "none")) {
		return errdefs.InvalidParameter(fmt.Errorf("cannot publish ports on a disconnected workload"))
	}
	if d.Annotations == nil {
		d.Annotations = map[string]string{}
	}
	if d.Labels == nil {
		d.Labels = map[string]string{}
	}
	if d.Spec.Template.Labels == nil {
		d.Spec.Template.Labels = map[string]string{}
	}
	// A new workload gets a fresh identity even if a name is reused.
	// Re-deploying an existing service explicitly preserves its token.
	token := d.Labels[isolationMemberLabel]
	if token == "" {
		token = string(uuid.NewUUID())
	}
	d.Labels[types.LabelManagedBy] = types.LabelManagedByValue
	d.Spec.Template.Labels[types.LabelManagedBy] = types.LabelManagedByValue
	d.Labels[isolationMemberLabel] = token
	d.Spec.Template.Labels[isolationMemberLabel] = token
	raw, err := json.Marshal(names)
	if err != nil {
		return err
	}
	d.Annotations[types.AnnotationNetworks] = string(raw)
	if ports == nil {
		ports = []isolationPort{}
	}
	raw, err = json.Marshal(ports)
	if err != nil {
		return err
	}
	d.Annotations[isolationPublishedAnnotation] = string(raw)
	return nil
}

func ownedIsolationPolicy(p *networkingv1.NetworkPolicy) bool {
	return p.Labels[types.LabelManagedBy] == types.LabelManagedByValue && p.Labels[isolationPolicyLabel] == isolationPolicyValue &&
		strings.HasPrefix(p.Name, "d2k-isolation-v2-")
}

// A foreign allow policy can defeat standard NetworkPolicy's additive
// isolation. Accept only policies whose selectors explicitly exclude all
// d2k workload labels, or policies that grant no ingress or egress.
func foreignPolicyExcludesD2K(p networkingv1.NetworkPolicy) bool {
	if len(p.Spec.Ingress) == 0 && len(p.Spec.Egress) == 0 {
		return true
	}
	if value, ok := p.Spec.PodSelector.MatchLabels[types.LabelManagedBy]; ok && value != types.LabelManagedByValue {
		return true
	}
	for _, expr := range p.Spec.PodSelector.MatchExpressions {
		if expr.Key != types.LabelManagedBy {
			continue
		}
		switch expr.Operator {
		case metav1.LabelSelectorOpDoesNotExist:
			return true
		case metav1.LabelSelectorOpIn:
			if !slices.Contains(expr.Values, types.LabelManagedByValue) {
				return true
			}
		case metav1.LabelSelectorOpNotIn:
			if slices.Contains(expr.Values, types.LabelManagedByValue) {
				return true
			}
		}
	}
	return false
}

func (a *KubernetesDockerAdapter) applyIsolationPolicy(ctx context.Context, desired *networkingv1.NetworkPolicy) error {
	api := a.client.NetworkingV1().NetworkPolicies(a.namespace)
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if err := a.checkIsolationLease(ctx); err != nil {
			return err
		}
		current, err := api.Get(ctx, desired.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			if err := a.checkIsolationLease(ctx); err != nil {
				return err
			}
			_, err = api.Create(ctx, desired, metav1.CreateOptions{})
			return err
		}
		if err != nil {
			return err
		}
		if !ownedIsolationPolicy(current) {
			return fmt.Errorf("refusing to overwrite foreign NetworkPolicy %q", current.Name)
		}
		if reflect.DeepEqual(current.Spec, desired.Spec) {
			return nil
		}
		next := current.DeepCopy()
		next.Spec = *desired.Spec.DeepCopy()
		if err := a.checkIsolationLease(ctx); err != nil {
			return err
		}
		_, err = api.Update(ctx, next, metav1.UpdateOptions{})
		return err
	})
}

func (a *KubernetesDockerAdapter) deleteIsolationPolicy(ctx context.Context, name string) error {
	api := a.client.NetworkingV1().NetworkPolicies(a.namespace)
	p, err := api.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if !ownedIsolationPolicy(p) {
		return fmt.Errorf("refusing to delete foreign NetworkPolicy %q", name)
	}
	if err := a.checkIsolationLease(ctx); err != nil {
		return err
	}
	err = api.Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &p.UID, ResourceVersion: &p.ResourceVersion}})
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

// revokeIsolationMembership withdraws old grants before changing persistent
// membership. The affected network may briefly be unavailable for its other
// members; it is safer than allowing a removed member to inherit stale access.
func (a *KubernetesDockerAdapter) revokeIsolationMembership(ctx context.Context, d appsv1.Deployment, remaining []string) error {
	if a.isolation == nil {
		return nil
	}
	if err := a.checkIsolationLease(ctx); err != nil {
		return err
	}
	old, err := strictIsolationMembership(d)
	if err != nil {
		return err
	}
	for _, name := range old {
		if name != "none" && !slices.Contains(remaining, name) {
			if err := a.deleteIsolationPolicy(ctx, isolationNetworkPolicyName(a.namespace, name)); err != nil {
				return err
			}
		}
	}
	if len(remaining) == 0 || slices.Contains(remaining, "none") {
		return a.deleteIsolationPolicy(ctx, isolationPublishedPolicyName(d.Labels[isolationMemberLabel]))
	}
	return nil
}

// InitializeNetworkIsolation validates the whole existing namespace before
// installing default deny. This intentionally refuses unmigrated workloads.
func (a *KubernetesDockerAdapter) InitializeNetworkIsolation(ctx context.Context) error {
	if a.isolation == nil {
		return nil
	}
	controller := a.isolation
	controller.lifecycle.Lock()
	defer controller.lifecycle.Unlock()
	if controller.leaseID != "" {
		return fmt.Errorf("network isolation controller cannot be initialized twice; create a new adapter")
	}
	controller.leaseID = string(uuid.NewUUID())
	acquireCtx, done := context.WithTimeout(ctx, 5*time.Second)
	err := a.acquireIsolationLease(acquireCtx)
	done()
	if err != nil {
		return err
	}
	runCtx, cancel := context.WithCancel(ctx)
	controller.cancel = cancel
	controller.leaseDone = make(chan struct{})
	controller.runDone = make(chan struct{})
	controller.active.Store(true)
	go func() {
		defer close(controller.leaseDone)
		a.runIsolationLease(runCtx, cancel)
	}()
	unlock := a.lockIsolation()
	err = a.reconcileIsolationLocked(runCtx)
	unlock()
	if err != nil {
		controller.active.Store(false)
		cancel()
		<-controller.leaseDone
		close(controller.runDone)
		releaseCtx, releaseDone := context.WithTimeout(context.Background(), 5*time.Second)
		defer releaseDone()
		a.releaseIsolationLease(releaseCtx)
		controller.cancel = nil
		return err
	}
	go func() {
		defer close(controller.runDone)
		defer cancel()
		defer controller.active.Store(false)
		a.RunNetworkIsolation(runCtx)
	}()
	return nil
}

// StopNetworkIsolation drains both loops and locally serialized mutations
// before releasing the Lease. It never deletes policies on shutdown.
func (a *KubernetesDockerAdapter) StopNetworkIsolation() {
	if a.isolation == nil {
		return
	}
	controller := a.isolation
	controller.lifecycle.Lock()
	defer controller.lifecycle.Unlock()
	if controller.cancel == nil {
		return
	}
	controller.active.Store(false)
	controller.cancel()
	<-controller.runDone
	<-controller.leaseDone
	unlock := a.lockIsolation()
	defer unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	a.releaseIsolationLease(ctx)
	controller.cancel = nil
}

func (a *KubernetesDockerAdapter) reconcileIsolationLocked(ctx context.Context) error {
	if a.isolation == nil {
		return nil
	}
	if err := a.checkIsolationLease(ctx); err != nil {
		return err
	}
	records, err := a.networkRecords(ctx)
	if err != nil {
		return err
	}
	deps, err := a.client.AppsV1().Deployments(a.namespace).List(ctx, metav1ListOptions())
	if err != nil {
		return err
	}
	desired, err := compileIsolationPolicies(a.namespace, records, deps.Items, a.isolation.world)
	if err != nil {
		return err
	}
	policies, err := a.client.NetworkingV1().NetworkPolicies(a.namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}
	for _, p := range policies.Items {
		if !ownedIsolationPolicy(&p) && !foreignPolicyExcludesD2K(p) {
			return fmt.Errorf("NetworkPolicy %q may permit traffic outside d2k isolation; remove it or exclude managed workloads", p.Name)
		}
	}
	if err := a.ensureIsolationMode(ctx); err != nil {
		return err
	}
	if err := a.applyIsolationPolicy(ctx, desired[isolationBaselineName]); err != nil {
		return err
	}
	// Delete stale owned grants first, never foreign objects.
	for _, p := range policies.Items {
		if ownedIsolationPolicy(&p) && desired[p.Name] == nil {
			if err := a.deleteIsolationPolicy(ctx, p.Name); err != nil {
				return err
			}
		}
	}
	for name, p := range desired {
		if name != isolationBaselineName {
			if err := a.applyIsolationPolicy(ctx, p); err != nil {
				return err
			}
		}
	}
	return nil
}

// RunNetworkIsolation reconciles from API state rather than an in-memory
// network cache. It also repairs policies removed while d2k was offline.
func (a *KubernetesDockerAdapter) RunNetworkIsolation(ctx context.Context) {
	if a.isolation == nil {
		return
	}
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			unlock := a.lockIsolation()
			err := a.reconcileIsolationLocked(ctx)
			unlock()
			if err != nil && ctx.Err() == nil {
				log.Error().Err(err).Msg("Network isolation reconciliation failed; controller stopped")
				return
			}
		}
	}
}

// NetworkIsolationDone closes when the controller can no longer maintain its policy state.
// Call after successful initialization.
func (a *KubernetesDockerAdapter) NetworkIsolationDone() <-chan struct{} {
	if a.isolation == nil {
		return nil
	}
	return a.isolation.runDone
}

func (a *KubernetesDockerAdapter) NetworkIsolationEnabled() bool {
	return a.isolation != nil
}

func (a *KubernetesDockerAdapter) networkSummary(r networkRecord) NetworkSummary {
	s := r.summary(a.namespace)
	if a.isolation != nil {
		s.Internal = r.Internal
		s.Attachable = r.Attachable
	}
	return s
}

func (a *KubernetesDockerAdapter) removeIsolatedNetwork(ctx context.Context, ref string) error {
	if err := a.checkIsolationLease(ctx); err != nil {
		return err
	}
	for _, name := range []string{"bridge", "host", "none", "ingress", "default", a.namespace} {
		if ref == name || ref == networkIDForName(name, a.namespace) {
			return errdefs.Forbidden(fmt.Errorf("network %q is predefined", ref))
		}
	}
	records, err := a.networkRecords(ctx)
	if err != nil {
		return err
	}
	for _, r := range records {
		if ref != r.Name && ref != networkIDForName(r.Name, a.namespace) {
			continue
		}
		deps, err := a.client.AppsV1().Deployments(a.namespace).List(ctx, metav1ListOptions())
		if err != nil {
			return err
		}
		for _, d := range deps.Items {
			if d.Labels[types.LabelManagedBy] != types.LabelManagedByValue {
				continue
			}
			names, err := strictIsolationMembership(d)
			if err != nil {
				return err
			}
			if slices.Contains(names, r.Name) {
				return errdefs.Forbidden(fmt.Errorf("network %s has attached workloads", r.Name))
			}
		}
		if err := a.deleteIsolationPolicy(ctx, isolationNetworkPolicyName(a.namespace, r.Name)); err != nil {
			return err
		}
		return a.removeNetworks(ctx, func(n networkRecord) bool { return n.Name == r.Name })
	}
	return nil
}

func (a *KubernetesDockerAdapter) changeIsolatedMembership(ctx context.Context, ref, containerRef string, connect bool) error {
	defer a.lockIsolation()()
	catalog, err := a.isolationCatalog(ctx)
	if err != nil {
		return err
	}
	names, err := resolveIsolationNetworks(catalog, a.namespace, []string{ref}, false)
	if err != nil {
		return errdefs.InvalidParameter(err)
	}
	name := names[0]
	original, err := a.readContainerDeployment(ctx, containerRef)
	if err != nil {
		return err
	}
	resolved := original.Name
	api := a.client.AppsV1().Deployments(a.namespace)
	err = retry.RetryOnConflict(retry.DefaultRetry, func() error {
		d, err := api.Get(ctx, resolved, metav1GetOptions())
		if err != nil {
			return err
		}
		if d.UID != original.UID || d.DeletionTimestamp != nil || d.Labels[isolationMemberLabel] != original.Labels[isolationMemberLabel] || d.Labels[types.LabelManagedBy] != types.LabelManagedByValue {
			return fmt.Errorf("workload identity changed")
		}
		if d.Labels[types.LabelSwarmManagedBy] == types.LabelSwarmManagedByValue {
			return errdefs.Forbidden(fmt.Errorf("change service networks through the service API"))
		}
		old, err := strictIsolationMembership(*d)
		if err != nil {
			return err
		}
		next := slices.Clone(old)
		if connect {
			if !slices.Contains(next, name) {
				next = append(next, name)
			}
		} else {
			next = slices.DeleteFunc(next, func(n string) bool { return n == name })
		}
		next, err = resolveIsolationNetworks(catalog, a.namespace, next, false)
		if err != nil {
			return errdefs.InvalidParameter(err)
		}
		if slices.Equal(old, next) {
			return nil
		}
		if err := a.revokeIsolationMembership(ctx, *d, next); err != nil {
			return err
		}
		raw, err := json.Marshal(next)
		if err != nil {
			return err
		}
		d.Annotations[types.AnnotationNetworks] = string(raw)
		if err := a.checkIsolationLease(ctx); err != nil {
			return err
		}
		_, err = api.Update(ctx, d, metav1.UpdateOptions{})
		return err
	})
	if err != nil {
		return err
	}
	return a.reconcileIsolationLocked(ctx)
}
