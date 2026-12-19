package adapter

import (
	"context"
	"fmt"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8stesting "k8s.io/client-go/testing"

	"github.com/portainer/d2k/internal/errdefs"
	"github.com/portainer/d2k/internal/types"
)

func TestIsolationScaleConflictCannotRebindWorkload(t *testing.T) {
	ctx := context.Background()
	old := isolationDeployment("web", "old-token", `["bridge"]`)
	old.UID, old.ResourceVersion = "old-uid", "1"
	zero := int32(0)
	old.Spec.Replicas = &zero
	a, client := newTestAdapter(t, &old)
	world, err := parseIsolationCIDRs("10.244.0.0/16", "10.96.0.0/12", "")
	if err != nil {
		t.Fatal(err)
	}
	a.isolation = &networkIsolationController{world: world}
	if err := a.InitializeNetworkIsolation(ctx); err != nil {
		t.Fatal(err)
	}
	defer a.StopNetworkIsolation()
	ctx, err = a.pinIsolationMutation(ctx, &old, "web")
	if err != nil {
		t.Fatal(err)
	}
	replacement := old.DeepCopy()
	replacement.UID, replacement.ResourceVersion = "new-uid", "2"
	replacement.Labels[isolationMemberLabel] = "new-token"
	replacement.Spec.Template.Labels[isolationMemberLabel] = "new-token"
	resource := appsv1.SchemeGroupVersion.WithResource("deployments")
	updates := 0
	client.PrependReactor("update", "deployments", func(action k8stesting.Action) (bool, runtime.Object, error) {
		updates++
		if updates != 1 {
			return false, nil, nil
		}
		if err := client.Tracker().Update(resource, replacement, testNamespace); err != nil {
			return true, nil, err
		}
		return true, nil, apierrors.NewConflict(resource.GroupResource(), old.Name, fmt.Errorf("workload recreated"))
	})
	if err := a.scaleDeployment(ctx, "web", 1); err == nil {
		t.Fatal("stale lifecycle retry succeeded")
	}
	if updates != 1 {
		t.Fatalf("stale operation attempted %d updates", updates)
	}
	current, err := client.AppsV1().Deployments(testNamespace).Get(ctx, old.Name, metav1.GetOptions{})
	if err != nil || current.UID != replacement.UID || current.Spec.Replicas == nil || *current.Spec.Replicas != 0 {
		t.Fatalf("replacement workload mutated: %v %v", current, err)
	}
	if err := a.annotate(ctx, old.Name, map[string]*string{types.AnnotationRestarting: ptr("stale")}); err == nil {
		t.Fatal("stale deferred annotation accepted")
	}
}

func TestIsolationLifecyclePodOwnership(t *testing.T) {
	ctx := context.Background()
	d := isolationDeployment("web", "web-token", `["bridge"]`)
	d.UID = "web-uid"
	labels := map[string]string{"app": d.Name, types.LabelManagedBy: types.LabelManagedByValue, isolationMemberLabel: "web-token"}
	owned := corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "owned", Namespace: testNamespace, UID: "owned-uid", Labels: labels,
		OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "Deployment", Name: d.Name, UID: d.UID, Controller: ptr(true)}},
	}}
	stale := owned.DeepCopy()
	stale.Name, stale.UID = "stale", "stale-uid"
	stale.OwnerReferences[0].UID = "old-uid"
	unowned := owned.DeepCopy()
	unowned.Name, unowned.UID, unowned.OwnerReferences = "unowned", "unowned-uid", nil
	rs := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Name: "web-rs", Namespace: testNamespace, UID: "rs-uid", OwnerReferences: owned.OwnerReferences}}
	child := owned.DeepCopy()
	child.Name, child.UID = "replica", "replica-uid"
	child.OwnerReferences = []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: rs.Name, UID: rs.UID, Controller: ptr(true)}}
	a, _ := newTestAdapter(t, &d, &owned, stale, unowned, rs, child)
	for _, isolated := range []bool{false, true} {
		if isolated {
			a.isolation = &networkIsolationController{}
		}
		list, err := a.lifecyclePods(ctx, &d)
		if err != nil || len(list.Items) != 2 {
			t.Fatalf("isolation %v ownership filter: %v %v", isolated, list, err)
		}
		for _, pod := range list.Items {
			if pod.Name != "owned" && pod.Name != "replica" {
				t.Fatalf("unexpected Pod %q", pod.Name)
			}
		}
	}
}

func TestFlatLifecycleConflictCannotRebindWorkload(t *testing.T) {
	ctx := context.Background()
	old := deployment("web", "old-uid", managed())
	old.ResourceVersion = "1"
	old.Spec.Replicas = ptr(int32(0))
	a, client := newTestAdapter(t, old)
	replacement := old.DeepCopy()
	replacement.UID, replacement.ResourceVersion = "new-uid", "2"
	resource := appsv1.SchemeGroupVersion.WithResource("deployments")
	updates := 0
	client.PrependReactor("update", "deployments", func(action k8stesting.Action) (bool, runtime.Object, error) {
		updates++
		if updates != 1 {
			return false, nil, nil
		}
		if err := client.Tracker().Update(resource, replacement, testNamespace); err != nil {
			return true, nil, err
		}
		return true, nil, apierrors.NewConflict(resource.GroupResource(), old.Name, fmt.Errorf("workload recreated"))
	})
	if err := a.scaleDeployment(ctx, "web", 1); err == nil || updates != 1 {
		t.Fatalf("stale scaling retry: %v, updates %d", err, updates)
	}
	pinned, err := a.pinIsolationMutation(ctx, old, "web")
	if err != nil {
		t.Fatal(err)
	}
	if err := a.annotate(pinned, old.Name, map[string]*string{types.AnnotationRestarting: ptr("stale")}); err == nil {
		t.Fatal("stale deferred annotation accepted")
	}
	if err := a.verifyIsolationPodTemplate(pinned, old); err == nil {
		t.Fatal("stale direct Pod template accepted")
	}
	current, err := client.AppsV1().Deployments(testNamespace).Get(ctx, old.Name, metav1.GetOptions{})
	if err != nil || current.UID != replacement.UID || current.Spec.Replicas == nil || *current.Spec.Replicas != 0 {
		t.Fatalf("replacement workload mutated: %v %v", current, err)
	}
}

func TestStandaloneMutationsRejectSwarmWorkloads(t *testing.T) {
	ctx := context.Background()
	d := deployment("web", "web-uid", swarmManaged("web"))
	d.Spec.Replicas = ptr(int32(0))
	a, client := newTestAdapter(t, d)
	operations := []struct {
		name string
		run  func() error
	}{
		{"start", func() error { return a.StartContainer(ctx, "web") }},
		{"stop", func() error { return a.StopContainer(ctx, "web", nil) }},
		{"restart", func() error { return a.RestartContainer(ctx, "web", nil) }},
		{"remove", func() error { return a.RemoveContainer(ctx, "web") }},
		{"rename", func() error { return a.RenameContainer(ctx, "web", "renamed") }},
		{"connect", func() error { return a.ConnectNetwork(ctx, "bridge", "web", true) }},
	}
	for _, op := range operations {
		t.Run(op.name, func(t *testing.T) {
			client.ClearActions()
			if err := op.run(); !errdefs.IsConflict(err) {
				t.Fatalf("standalone mutation was not refused: %v", err)
			}
			for _, action := range client.Actions() {
				switch action.GetVerb() {
				case "create", "update", "patch", "delete", "delete-collection":
					t.Fatalf("Swarm workload mutation attempted: %v", action)
				}
			}
		})
	}
}

func TestDirectStartRejectsForeignPodAtRunName(t *testing.T) {
	ctx := context.Background()
	a, client := newTestAdapter(t)
	mustCreate(t, a, RunOptions{Name: "job", Image: "busybox", RestartPolicy: "no"})
	d, err := client.AppsV1().Deployments(testNamespace).Get(ctx, "job", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	foreign := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: runPodName(d), Namespace: testNamespace, Labels: d.Spec.Template.Labels}}
	if _, err := client.CoreV1().Pods(testNamespace).Create(ctx, foreign, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := a.StartContainer(ctx, "job"); !errdefs.IsConflict(err) {
		t.Fatalf("foreign Pod collision accepted: %v", err)
	}
	pods, err := client.CoreV1().Pods(testNamespace).List(ctx, podsOf("job"))
	if err != nil || len(pods.Items) != 1 || pods.Items[0].Name != foreign.Name {
		t.Fatalf("foreign Pod was replaced: %v, %v", pods, err)
	}
}
