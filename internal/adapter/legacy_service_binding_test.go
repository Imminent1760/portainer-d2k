package adapter

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/portainer/d2k/internal/types"
)

func TestLegacyServiceBindingRequiresExactReview(t *testing.T) {
	ctx := context.Background()
	d := legacyDeployment("web", 0, nil)
	d.ResourceVersion = "1"
	d.Spec.Template.Labels = managedLabels(d.Name)
	svc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name: "web", Namespace: testNamespace, UID: "service", ResourceVersion: "1",
			CreationTimestamp: d.CreationTimestamp, Labels: managedLabels(d.Name),
			Annotations: map[string]string{types.LabelPrefix + "/dns-service": "true"},
		},
		Spec: corev1.ServiceSpec{Type: corev1.ServiceTypeClusterIP, Selector: map[string]string{"app": d.Name}},
	}
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: testNamespace, UID: "namespace", ResourceVersion: "1"}}
	a, client := newTestAdapter(t, ns, d, svc)
	plan, err := a.PlanLegacyServiceBinding(ctx, svc.Name, d.Name)
	if err != nil || plan.Digest == "" || plan.ServiceUID != string(svc.UID) || plan.DeploymentUID != string(d.UID) {
		t.Fatalf("preview: %+v, %v", plan, err)
	}
	current, err := client.CoreV1().Services(testNamespace).Get(ctx, svc.Name, metav1.GetOptions{})
	if err != nil || len(current.OwnerReferences) != 0 {
		t.Fatalf("preview mutated Service: %+v, %v", current, err)
	}
	current.ResourceVersion = "2"
	if _, err := client.CoreV1().Services(testNamespace).Update(ctx, current, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := a.ApplyLegacyServiceBinding(ctx, svc.Name, d.Name, plan.Digest); err == nil {
		t.Fatal("stale preview was accepted")
	}
	plan, err = a.PlanLegacyServiceBinding(ctx, svc.Name, d.Name)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.ApplyLegacyServiceBinding(ctx, svc.Name, d.Name, plan.Digest); err != nil {
		t.Fatal(err)
	}
	current, err = client.CoreV1().Services(testNamespace).Get(ctx, svc.Name, metav1.GetOptions{})
	if err != nil || !serviceBoundToDeployment(current, d) || current.UID != svc.UID || current.Spec.Selector[types.LabelManagedBy] != types.LabelManagedByValue {
		t.Fatalf("incorrect binding: %+v, %v", current, err)
	}
}

func TestLegacyServiceBindingRejectsForeignSelectorCandidate(t *testing.T) {
	d := legacyDeployment("web", 0, nil)
	d.ResourceVersion = "1"
	d.Spec.Template.Labels = managedLabels(d.Name)
	svc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name: "web", Namespace: testNamespace, UID: "service", ResourceVersion: "1",
			CreationTimestamp: d.CreationTimestamp, Labels: managedLabels(d.Name),
			Annotations: map[string]string{types.LabelPrefix + "/dns-service": "true"},
		},
		Spec: corev1.ServiceSpec{Type: corev1.ServiceTypeClusterIP, Selector: map[string]string{"app": d.Name}},
	}
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: testNamespace, UID: "namespace", ResourceVersion: "1"}}
	foreign := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "foreign", Namespace: testNamespace, UID: "foreign", Labels: map[string]string{"app": d.Name}}}
	a, _ := newTestAdapter(t, ns, d, svc, foreign)
	if _, err := a.PlanLegacyServiceBinding(context.Background(), svc.Name, d.Name); err == nil {
		t.Fatal("ambiguous legacy selector accepted")
	}
}
