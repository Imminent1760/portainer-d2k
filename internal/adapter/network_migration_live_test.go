//go:build livek8s

package adapter

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	authv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/util/retry"

	d2ktypes "github.com/portainer/d2k/internal/types"
)

type migrationFaultTransport struct {
	http.RoundTripper
	path string
}

func (t migrationFaultTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Method == http.MethodPut && r.URL.Path == t.path {
		return nil, fmt.Errorf("injected service update interruption")
	}
	return t.RoundTripper.RoundTrip(r)
}

// Run against an explicitly disposable cluster. The shipped roles and
// admission policy are installed by the workflow, not by this test.
func TestLiveMigrationWithServiceAccountAndInterruption(t *testing.T) {
	if os.Getenv("D2K_LIVE_MIGRATION") != "1" {
		t.Skip("requires disposable Kind cluster and shipped RBAC/admission")
	}
	kubeconfig := os.Getenv("KUBECONFIG")
	if kubeconfig == "" {
		t.Fatal("explicit disposable kubeconfig required")
	}
	cfg, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		t.Fatal(err)
	}
	admin, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	const ns = "d2k"
	const workload = "migration-web"
	const network = "migration-backend"
	token, err := admin.CoreV1().ServiceAccounts(ns).CreateToken(ctx, "d2k", &authv1.TokenRequest{}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	saConfig := rest.AnonymousClientConfig(cfg)
	saConfig.BearerToken = token.Status.Token
	client, err := kubernetes.NewForConfig(saConfig)
	if err != nil {
		t.Fatal(err)
	}
	// These requests use the actual ServiceAccount bearer token. Check a
	// permitted annotation first so an unrelated authorization/transport
	// failure cannot count as the admission denial.
	namespaces := client.CoreV1().Namespaces()
	allowed := []byte(`{"metadata":{"annotations":{"d2k.portainer.io/network-probe":"test"}}}`)
	if _, err := namespaces.Patch(ctx, ns, types.MergePatchType, allowed, metav1.PatchOptions{DryRun: []string{metav1.DryRunAll}}); err != nil {
		t.Fatalf("namespace network annotation not permitted: %v", err)
	}
	denied := []byte(`{"metadata":{"labels":{"pod-security.kubernetes.io/enforce":"privileged"}}}`)
	if _, err := namespaces.Patch(ctx, ns, types.MergePatchType, denied, metav1.PatchOptions{DryRun: []string{metav1.DryRunAll}}); err == nil || !strings.Contains(err.Error(), "d2k may not change") {
		t.Fatalf("expected admission-policy label denial, got %v", err)
	}
	if _, err := namespaces.Get(ctx, "kube-system", metav1.GetOptions{}); err == nil {
		t.Fatal("ServiceAccount could read another namespace")
	}
	if _, err := client.CoreV1().Secrets("kube-system").List(ctx, metav1.ListOptions{}); err == nil {
		t.Fatal("ServiceAccount could read Secrets outside its namespace")
	}

	id := networkIDForName(network, ns)
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: legacyNetworkStateName(id), Namespace: ns, Labels: map[string]string{legacyNetworkStateLabel: "true", d2ktypes.LabelManagedBy: d2ktypes.LabelManagedByValue}},
		Data:       map[string]string{"name": network, "id": id, "driver": "bridge", "internal": "true", "attachable": "true", "labels": "{}"},
	}
	legacyRecord, err := admin.CoreV1().ConfigMaps(ns).Create(ctx, cm, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	labels := map[string]string{"app": workload, d2ktypes.LabelManagedBy: d2ktypes.LabelManagedByValue, d2ktypes.LabelWorkloadName: workload}
	zero := int32(0)
	d := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: workload, Namespace: ns, Labels: labels, Annotations: map[string]string{legacyNetworkIDsAnnotation: fmt.Sprintf("[%q]", id), d2ktypes.AnnotationRestartPolicy: "no"}},
		Spec: appsv1.DeploymentSpec{
			Replicas: &zero,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": workload}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: workload, Image: "busybox:1.37.0", Command: []string{"sleep", "3600"}}}},
			},
		},
	}
	const project = "migration-project"
	d.Labels[d2ktypes.LabelComposeProject] = project
	d.Spec.Template.Labels[d2ktypes.LabelComposeProject] = project
	d.Spec.Template.Spec.Hostname = "web"
	d.Spec.Template.Spec.Subdomain = projectDNSName(project)
	d.Annotations[d2ktypes.AnnotationDockerLabels] = `{"com.docker.compose.project":"migration-project","com.docker.compose.service":"web"}`
	depAPI := admin.AppsV1().Deployments(ns)
	created, err := depAPI.Create(ctx, d, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	waitObserved := func() {
		t.Helper()
		until := time.Now().Add(45 * time.Second)
		for time.Now().Before(until) {
			current, err := depAPI.Get(ctx, workload, metav1.GetOptions{})
			if err == nil && current.Status.ObservedGeneration == current.Generation && current.Status.Replicas == 0 {
				return
			}
			time.Sleep(500 * time.Millisecond)
		}
		t.Fatal("stopped Deployment did not converge")
	}
	waitObserved()
	// Snapshot only after the native Deployment controller has observed the
	// original revision. It owns the revision annotation, not the operator.
	const revisionAnnotation = "deployment.kubernetes.io/revision"
	backup, err := depAPI.Get(ctx, workload, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if backup.UID != created.UID {
		t.Fatal("original Deployment changed before the backup")
	}
	backupAnnotations := maps.Clone(backup.Annotations)
	delete(backupAnnotations, revisionAnnotation)
	svc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: workload, Namespace: ns, Labels: map[string]string{d2ktypes.LabelManagedBy: d2ktypes.LabelManagedByValue, d2ktypes.LabelWorkloadName: workload}},
		Spec: corev1.ServiceSpec{
			Type:     corev1.ServiceTypeNodePort,
			Selector: map[string]string{"app": workload},
			Ports:    []corev1.ServicePort{{Port: 8080, Protocol: corev1.ProtocolTCP, TargetPort: intstr.FromInt(8080)}},
		},
	}
	legacyService, err := admin.CoreV1().Services(ns).Create(ctx, svc, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	projectService := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name: projectDNSName(project), Namespace: ns,
			Labels:          map[string]string{d2ktypes.LabelManagedBy: d2ktypes.LabelManagedByValue, d2ktypes.LabelComposeProject: project},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "Deployment", Name: created.Name, UID: created.UID}},
		},
		Spec: corev1.ServiceSpec{ClusterIP: corev1.ClusterIPNone, Selector: map[string]string{d2ktypes.LabelComposeProject: project}, PublishNotReadyAddresses: true},
	}
	legacyProjectService, err := admin.CoreV1().Services(ns).Create(ctx, projectService, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	legacyPolicy := &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "legacy-migration-allow", Namespace: ns},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{},
			Ingress:     []networkingv1.NetworkPolicyIngressRule{{}},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
		},
	}
	legacyPolicy, err = admin.NetworkingV1().NetworkPolicies(ns).Create(ctx, legacyPolicy, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}

	world, err := parseIsolationCIDRs("10.244.0.0/16", "10.96.0.0/12", "")
	if err != nil {
		t.Fatal(err)
	}
	newAdapter := func(c kubernetes.Interface) *KubernetesDockerAdapter {
		a := NewWithClient(c, ns)
		a.isolation = &networkIsolationController{world: world}
		return a
	}
	a := newAdapter(client)
	initial, err := a.PlanLegacyNetworkIsolation(ctx)
	if err != nil || len(initial.Workloads) != 1 || len(initial.Services) != 2 || len(initial.Networks) != 1 {
		t.Fatalf("unexpected real migration preview: %+v %v", initial, err)
	}
	// Namespace resourceVersion change invalidates the exact reviewed plan.
	if _, err := admin.CoreV1().Namespaces().Patch(ctx, ns, types.MergePatchType, []byte(`{"metadata":{"annotations":{"migration-test/review":"changed"}}}`), metav1.PatchOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := a.ApplyLegacyNetworkIsolation(ctx, initial.Digest); err == nil {
		t.Fatal("stale preview accepted")
	}
	legacyNamespace, err := admin.CoreV1().Namespaces().Get(ctx, ns, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	confirmed, err := a.PlanLegacyNetworkIsolation(ctx)
	if err != nil {
		t.Fatal(err)
	}
	faultConfig := rest.CopyConfig(saConfig)
	faultConfig.WrapTransport = func(rt http.RoundTripper) http.RoundTripper {
		return migrationFaultTransport{RoundTripper: rt, path: "/api/v1/namespaces/" + ns + "/services/" + workload}
	}
	faultClient, err := kubernetes.NewForConfig(faultConfig)
	if err != nil {
		t.Fatal(err)
	}
	if err := newAdapter(faultClient).ApplyLegacyNetworkIsolation(ctx, confirmed.Digest); err == nil || !strings.Contains(err.Error(), "injected service update interruption") {
		t.Fatalf("expected controlled partial migration, got %v", err)
	}
	waitObserved()
	partial, err := depAPI.Get(ctx, workload, metav1.GetOptions{})
	if err != nil || partial.UID != created.UID || partial.Labels[isolationMemberLabel] == "" {
		t.Fatalf("workload metadata did not survive partial migration: %v", err)
	}
	recovered, err := a.PlanLegacyNetworkIsolation(ctx)
	if err != nil || len(recovered.Workloads) != 0 || len(recovered.Services) != 2 {
		t.Fatalf("recovery plan did not isolate remaining mutation: %+v %v", recovered, err)
	}
	if err := a.ApplyLegacyNetworkIsolation(ctx, recovered.Digest); err != nil {
		t.Fatal(err)
	}
	final, err := a.PlanLegacyNetworkIsolation(ctx)
	if err != nil || len(final.Workloads) != 0 || len(final.Services) != 0 {
		t.Fatalf("real migration did not converge: %+v %v", final, err)
	}
	bound, err := client.CoreV1().Services(ns).Get(ctx, workload, metav1.GetOptions{})
	if err != nil || !serviceBoundToDeployment(bound, partial) {
		t.Fatalf("service not bound after recovery: %v", err)
	}
	projectBound, err := client.CoreV1().Services(ns).Get(ctx, projectService.Name, metav1.GetOptions{})
	if err != nil || projectBound.Annotations[composeProjectNameAnnotation] != project || projectBound.Spec.Selector[d2ktypes.LabelManagedBy] != d2ktypes.LabelManagedByValue || len(projectBound.OwnerReferences) != 1 || projectBound.OwnerReferences[0].UID != created.UID {
		t.Fatalf("shared DNS service not safely migrated: %v", err)
	}
	if _, err := client.CoreV1().ConfigMaps(ns).Get(ctx, cm.Name, metav1.GetOptions{}); err != nil {
		t.Fatalf("legacy recovery record lost: %v", err)
	}
	if err := newAdapter(client).InitializeNetworkIsolation(ctx); err == nil {
		t.Fatal("foreign legacy allow policy accepted")
	}
	// This exact fixture is the only legacy policy removed, by the
	// disposable cluster administrator. Real migration never auto-deletes.
	if err := admin.NetworkingV1().NetworkPolicies(ns).Delete(ctx, legacyPolicy.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &legacyPolicy.UID}}); err != nil {
		t.Fatal(err)
	}
	active := newAdapter(client)
	if err := active.InitializeNetworkIsolation(ctx); err != nil {
		t.Fatal(err)
	}
	defer active.StopNetworkIsolation()
	if err := active.CheckNetworkIsolation(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := a.PlanLegacyNetworkIsolation(ctx); err == nil {
		t.Fatal("offline migration preview accepted active controller")
	}
	t.Log("actual ServiceAccount admission, stale digest rejection, interrupted write recovery, legacy policy refusal and Lease exclusion passed")

	// Exercise the documented manual rollback with an explicitly disposable
	// stopped fixture. This is not automatic production rollback.
	active.StopNetworkIsolation()
	flat := NewWithClient(client, ns)
	if err := flat.ValidateNetworkIsolationMode(ctx); err == nil {
		t.Fatal("stopped isolated namespace silently fell back to flat mode")
	}
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		current, err := depAPI.Get(ctx, workload, metav1.GetOptions{})
		if err != nil {
			return err
		}
		if current.UID != created.UID || current.Spec.Replicas == nil || *current.Spec.Replicas != 0 {
			return fmt.Errorf("rollback workload identity or stopped state changed")
		}
		current.Labels = maps.Clone(backup.Labels)
		annotations := maps.Clone(backupAnnotations)
		if revision, ok := current.Annotations[revisionAnnotation]; ok {
			annotations[revisionAnnotation] = revision
		}
		current.Annotations = annotations
		current.Spec = *backup.Spec.DeepCopy()
		_, err = depAPI.Update(ctx, current, metav1.UpdateOptions{})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	waitObserved()
	restoreService := func(backup *corev1.Service) {
		t.Helper()
		api := admin.CoreV1().Services(ns)
		if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
			current, err := api.Get(ctx, backup.Name, metav1.GetOptions{})
			if err != nil {
				return err
			}
			if current.UID != backup.UID {
				return fmt.Errorf("rollback Service %q identity changed", backup.Name)
			}
			current.Labels = backup.Labels
			current.Annotations = backup.Annotations
			current.OwnerReferences = backup.OwnerReferences
			current.Spec = *backup.Spec.DeepCopy()
			_, err = api.Update(ctx, current, metav1.UpdateOptions{})
			return err
		}); err != nil {
			t.Fatal(err)
		}
		current, err := api.Get(ctx, backup.Name, metav1.GetOptions{})
		if err != nil || current.UID != backup.UID || !reflect.DeepEqual(current.Spec, backup.Spec) ||
			!reflect.DeepEqual(current.Labels, backup.Labels) || !reflect.DeepEqual(current.Annotations, backup.Annotations) ||
			!reflect.DeepEqual(current.OwnerReferences, backup.OwnerReferences) {
			t.Fatalf("Service %q rollback did not restore identity and metadata: %v", backup.Name, err)
		}
	}
	restoreService(legacyService)
	restoreService(legacyProjectService)
	// Remove only the exact v2 policies created for this fixture. Keep the
	// old state record and restore the old policy before clearing the marker.
	policyAPI := admin.NetworkingV1().NetworkPolicies(ns)
	policies, err := policyAPI.List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for _, policy := range policies.Items {
		if !ownedIsolationPolicy(&policy) {
			continue
		}
		if err := policyAPI.Delete(ctx, policy.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &policy.UID, ResourceVersion: &policy.ResourceVersion}}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := policyAPI.Create(ctx, &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: legacyPolicy.Name, Namespace: ns},
		Spec:       *legacyPolicy.Spec.DeepCopy(),
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		current, err := admin.CoreV1().Namespaces().Get(ctx, ns, metav1.GetOptions{})
		if err != nil {
			return err
		}
		if current.UID != legacyNamespace.UID || current.Annotations[isolationModeAnnotation] != isolationModeValue {
			return fmt.Errorf("rollback namespace identity or mode changed")
		}
		delete(current.Annotations, networkAnnotation(network))
		delete(current.Annotations, isolationModeAnnotation)
		if !reflect.DeepEqual(current.Annotations, legacyNamespace.Annotations) {
			return fmt.Errorf("unexpected namespace metadata change during rollback")
		}
		_, err = admin.CoreV1().Namespaces().Update(ctx, current, metav1.UpdateOptions{})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	rolledBack, err := depAPI.Get(ctx, workload, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if rolledBack.UID != backup.UID || rolledBack.Status.ObservedGeneration != rolledBack.Generation || rolledBack.Status.Replicas != 0 {
		t.Fatalf("rollback did not retain the original stopped Deployment: UID %s, generation %d/%d, replicas %d",
			rolledBack.UID, rolledBack.Status.ObservedGeneration, rolledBack.Generation, rolledBack.Status.Replicas)
	}
	if !reflect.DeepEqual(rolledBack.Spec, backup.Spec) {
		want, _ := json.Marshal(backup.Spec)
		got, _ := json.Marshal(rolledBack.Spec)
		t.Fatalf("rollback Deployment spec mismatch: want %s, got %s", want, got)
	}
	if !maps.Equal(rolledBack.Labels, backup.Labels) {
		t.Fatalf("rollback Deployment labels mismatch: want %v, got %v", backup.Labels, rolledBack.Labels)
	}
	actualAnnotations := maps.Clone(rolledBack.Annotations)
	delete(actualAnnotations, revisionAnnotation)
	if !maps.Equal(actualAnnotations, backupAnnotations) {
		t.Fatalf("rollback Deployment annotations mismatch: want %v, got %v", backupAnnotations, actualAnnotations)
	}
	policies, err = policyAPI.List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for _, policy := range policies.Items {
		if ownedIsolationPolicy(&policy) {
			t.Fatalf("rollback left active v2 policy %q", policy.Name)
		}
	}
	restoredPolicy, err := policyAPI.Get(ctx, legacyPolicy.Name, metav1.GetOptions{})
	if err != nil || !reflect.DeepEqual(restoredPolicy.Spec, legacyPolicy.Spec) {
		t.Fatalf("rollback did not restore original policy spec: %v", err)
	}
	record, err := admin.CoreV1().ConfigMaps(ns).Get(ctx, cm.Name, metav1.GetOptions{})
	if err != nil || record.UID != legacyRecord.UID || !reflect.DeepEqual(record.Data, legacyRecord.Data) {
		t.Fatalf("legacy network record changed during rollback: %v", err)
	}
	if err := flat.ValidateNetworkIsolationMode(ctx); err == nil || !strings.Contains(err.Error(), "legacy network-isolation state remains") {
		t.Fatalf("legacy rollback state must still prevent flat startup: %v", err)
	}
	t.Log("stopped fixture rollback restored original workload, allocated Service identities and selectors, legacy state and policy")
}
