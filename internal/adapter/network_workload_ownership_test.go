package adapter

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/portainer/d2k/internal/types"
)

func TestServiceDeletionFencesReplacement(t *testing.T) {
	for _, isolated := range []bool{false, true} {
		a, client := newTestAdapter(t)
		if isolated {
			a.isolation = &networkIsolationController{}
		}
		ctx := context.Background()
		old := isolationDeployment("web", "old", `["bridge"]`)
		old.UID = "old-deployment"
		replacement := isolationDeployment("web", "new", `["bridge"]`)
		replacement.UID = "new-deployment"
		if !isolated {
			delete(old.Labels, isolationMemberLabel)
			delete(replacement.Labels, isolationMemberLabel)
		}
		svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{
			Name: "web", Namespace: testNamespace, UID: "new-service", Labels: managedLabels("web"),
		}, Spec: corev1.ServiceSpec{Selector: map[string]string{"app": "web"}}}
		a.bindWorkloadService(svc, &replacement)
		if svc.Labels[types.LabelWorkloadName] != "web" || !serviceBoundToDeployment(svc, &replacement) || serviceBoundToDeployment(svc, &old) {
			t.Fatalf("invalid Service binding: %+v", svc)
		}
		if _, err := client.CoreV1().Services(testNamespace).Create(ctx, svc, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		a.deleteContainerService(ctx, "web", &old)
		if _, err := client.CoreV1().Services(testNamespace).Get(ctx, "web", metav1.GetOptions{}); err != nil {
			t.Fatalf("stale removal deleted replacement: %v", err)
		}
		a.deleteContainerService(ctx, "web", &replacement)
		if _, err := client.CoreV1().Services(testNamespace).Get(ctx, "web", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("owned Service still exists: %v", err)
		}
	}
}

func TestIsolationRejectsReservedDefaultNetwork(t *testing.T) {
	a, _ := newTestAdapter(t)
	a.isolation = &networkIsolationController{}
	if _, _, err := a.CreateNetwork(context.Background(), CreateNetworkOptions{Name: "default"}); err == nil {
		t.Fatal("reserved default network was accepted")
	}
}
