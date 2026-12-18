package adapter

import (
	"context"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/portainer/d2k/internal/types"
)

func TestIsolationComposeDNSRefusesCollidingProject(t *testing.T) {
	ctx := context.Background()
	a, client := newTestAdapter(t)
	world, err := parseIsolationCIDRs("10.244.0.0/16", "10.96.0.0/12", "")
	if err != nil {
		t.Fatal(err)
	}
	a.isolation = &networkIsolationController{world: world}
	if err := a.InitializeNetworkIsolation(ctx); err != nil {
		t.Fatal(err)
	}
	defer a.StopNetworkIsolation()
	create := func(name, project string) error {
		_, _, err := a.CreateContainer(ctx, RunOptions{Name: name, Image: "busybox", Labels: map[string]string{
			"com.docker.compose.project": project, "com.docker.compose.service": "web",
		}})
		return err
	}
	if err := create("first", "demo_one"); err != nil {
		t.Fatal(err)
	}
	if err := create("second", "demo_one"); err != nil {
		t.Fatal(err)
	}
	if err := create("collision", "demo-one"); err == nil {
		t.Fatal("distinct projects sharing sanitized name were merged")
	}
	svc, err := client.CoreV1().Services(testNamespace).Get(ctx, projectDNSName("demo_one"), metav1.GetOptions{})
	if err != nil || svc.Annotations[composeProjectNameAnnotation] != "demo_one" || svc.Spec.Selector[types.LabelManagedBy] != types.LabelManagedByValue || len(svc.OwnerReferences) != 2 {
		t.Fatalf("shared DNS identity changed: %v %v", svc, err)
	}
}
