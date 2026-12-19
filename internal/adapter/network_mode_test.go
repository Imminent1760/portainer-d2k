package adapter

import (
	"context"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestIsolationModeCannotSilentlyFallBackToFlat(t *testing.T) {
	ctx := context.Background()
	a, client := newTestAdapter(t)
	if err := a.ValidateNetworkIsolationMode(ctx); err != nil {
		t.Fatal(err)
	}
	world, err := parseIsolationCIDRs("10.244.0.0/16", "10.96.0.0/12", "")
	if err != nil {
		t.Fatal(err)
	}
	a.isolation = &networkIsolationController{world: world}
	if err := a.InitializeNetworkIsolation(ctx); err != nil {
		t.Fatal(err)
	}
	a.StopNetworkIsolation()
	flat := NewWithClient(client, testNamespace)
	if err := flat.ValidateNetworkIsolationMode(ctx); err == nil {
		t.Fatal("empty isolated namespace silently fell back to flat mode")
	}
	records, err := flat.networkRecords(ctx)
	if err != nil || len(records) != 0 {
		t.Fatalf("mode marker parsed as network record: %v %v", records, err)
	}
}

func TestIsolationModeRejectsUnrecognizedMarker(t *testing.T) {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: testNamespace, Annotations: map[string]string{isolationModeAnnotation: "unknown"}}}
	a, _ := newTestAdapter(t, ns)
	if err := a.ValidateNetworkIsolationMode(context.Background()); err == nil {
		t.Fatal("unknown persisted isolation mode accepted")
	}
	if _, err := parseNetworkRecords(ns.Annotations); err == nil {
		t.Fatal("unknown isolation mode silently skipped")
	}
}

// The daemon and native Deployments do not have Docker membership metadata.
func TestRemoveIsolatedNetworkIgnoresUnmanagedDeployments(t *testing.T) {
	ctx := context.Background()
	daemon := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "d2k", Namespace: testNamespace, Labels: map[string]string{"app": "d2k"}}}
	member := isolationDeployment("workload", "member", `["attached"]`)
	a, _ := newTestAdapter(t, daemon, &member)
	world, err := parseIsolationCIDRs("10.244.0.0/16", "10.96.0.0/12", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := a.CreateNetwork(ctx, CreateNetworkOptions{Name: "attached"}); err != nil {
		t.Fatal(err)
	}
	a.isolation = &networkIsolationController{world: world}
	if err := a.InitializeNetworkIsolation(ctx); err != nil {
		t.Fatal(err)
	}
	defer a.StopNetworkIsolation()
	if _, _, err := a.CreateNetwork(ctx, CreateNetworkOptions{Name: "unused"}); err != nil {
		t.Fatal(err)
	}
	if err := a.RemoveNetwork(ctx, "unused"); err != nil {
		t.Fatalf("unmanaged Deployment prevented network removal: %v", err)
	}
	if _, err := a.InspectNetwork(ctx, "unused"); err == nil {
		t.Fatal("unused network remains in catalog")
	}
	if err := a.RemoveNetwork(ctx, "attached"); err == nil {
		t.Fatal("network with managed membership was removed")
	}
	if _, err := a.InspectNetwork(ctx, "attached"); err != nil {
		t.Fatalf("attached network was removed: %v", err)
	}
}
