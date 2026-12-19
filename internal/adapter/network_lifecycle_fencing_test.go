package adapter

import (
	"context"
	"fmt"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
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

func TestDeleteUnchangedDeploymentRetriesOnlyControllerStatus(t *testing.T) {
	for _, tt := range []struct {
		name   string
		change func(*appsv1.Deployment)
		retry  bool
	}{
		{"status and controller revision", func(d *appsv1.Deployment) {
			d.Status.ObservedGeneration = d.Generation
			d.Annotations["deployment.kubernetes.io/revision"] = "2"
		}, true},
		{"successor", func(d *appsv1.Deployment) { d.UID = "new-uid" }, false},
		{"desired replicas", func(d *appsv1.Deployment) { d.Spec.Replicas = ptr(int32(1)); d.Generation++ }, false},
		{"run metadata", func(d *appsv1.Deployment) { d.Annotations[types.AnnotationStartedAt] = "new-run" }, false},
		{"ownership", func(d *appsv1.Deployment) { delete(d.Labels, types.LabelManagedBy) }, false},
		{"swarm ownership", func(d *appsv1.Deployment) { d.Labels[types.LabelSwarmManagedBy] = types.LabelSwarmManagedByValue }, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			old := deployment("web", "old-uid", managed())
			old.ResourceVersion, old.Generation = "1", 1
			old.Spec.Replicas = ptr(int32(0))
			old.Annotations = map[string]string{types.AnnotationStartedAt: "old-run", "deployment.kubernetes.io/revision": "1"}
			a, client := newTestAdapter(t, old)
			next := old.DeepCopy()
			next.ResourceVersion = "2"
			tt.change(next)
			resource := appsv1.SchemeGroupVersion.WithResource("deployments")
			attempts := 0
			client.PrependReactor("delete", "deployments", func(action k8stesting.Action) (bool, runtime.Object, error) {
				attempts++
				options := action.(k8stesting.DeleteAction).GetDeleteOptions()
				wantVersion := "1"
				if attempts > 1 {
					wantVersion = "2"
				}
				if options.Preconditions == nil || options.Preconditions.UID == nil || *options.Preconditions.UID != old.UID ||
					options.Preconditions.ResourceVersion == nil || *options.Preconditions.ResourceVersion != wantVersion {
					t.Fatalf("delete lost pinned UID/current resource version: %#v", options.Preconditions)
				}
				if attempts == 1 {
					if err := client.Tracker().Update(resource, next, testNamespace); err != nil {
						return true, nil, err
					}
					return true, nil, apierrors.NewConflict(resource.GroupResource(), old.Name, fmt.Errorf("resource version changed"))
				}
				return false, nil, nil
			})
			err := a.RemoveContainer(ctx, old.Name)
			current, getErr := client.AppsV1().Deployments(testNamespace).Get(ctx, old.Name, metav1.GetOptions{})
			if tt.retry {
				if err != nil || attempts != 2 || !apierrors.IsNotFound(getErr) {
					t.Fatalf("status-only conflict did not converge: %v, attempts=%d, remaining=%v", err, attempts, getErr)
				}
			} else if err == nil || attempts != 1 || getErr != nil || current.UID != next.UID || current.ResourceVersion != next.ResourceVersion {
				t.Fatalf("stale removal mutated changed workload: err=%v, attempts=%d, current=%v, getErr=%v", err, attempts, current, getErr)
			}
		})
	}
}

func TestDirectStartFenceComparesQuantityValues(t *testing.T) {
	ctx := context.Background()
	d := deployment("job", "job-uid", managed())
	d.Generation = 1
	d.Spec.Template.Spec.Volumes = []corev1.Volume{{
		Name: "shm",
		VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{
			Medium: corev1.StorageMediumMemory, SizeLimit: ptr(resource.MustParse("64Mi")),
		}},
	}}
	a, _ := newTestAdapter(t, d)
	pinned, err := a.pinIsolationMutation(ctx, d, "job")
	if err != nil {
		t.Fatal(err)
	}
	expected := d.DeepCopy()
	expected.Spec.Template.Spec.Volumes[0].EmptyDir.SizeLimit = ptr(resource.MustParse("67108864"))
	if err := a.verifyIsolationPodTemplate(pinned, expected); err != nil {
		t.Fatalf("equivalent quantity rejected: %v", err)
	}
	expected.Spec.Template.Spec.Volumes[0].EmptyDir.SizeLimit = ptr(resource.MustParse("128Mi"))
	if err := a.verifyIsolationPodTemplate(pinned, expected); !errdefs.IsConflict(err) {
		t.Fatalf("changed quantity accepted: %v", err)
	}
}

func TestAutoRemoveAlreadyRemovedPinnedRun(t *testing.T) {
	ctx := context.Background()
	old := deployment("job", "original-uid", managed())
	a, client := newTestAdapter(t, old)
	pinned, err := a.pinStandaloneMutation(ctx, old, "job")
	if err != nil {
		t.Fatal(err)
	}
	deployments := client.AppsV1().Deployments(testNamespace)
	if err := deployments.Delete(ctx, old.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	// A concurrent event-driven removal can finish before stop's final cleanup.
	if err := a.removeFinishedRun(pinned, containerID(old.UID), "original-run"); err != nil {
		t.Fatalf("already removed original run: %v", err)
	}
	next := old.DeepCopy()
	next.UID = "successor-uid"
	if _, err := deployments.Create(ctx, next, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := a.removeFinishedRun(pinned, containerID(old.UID), "original-run"); !errdefs.IsConflict(err) {
		t.Fatalf("replacement must remain a conflict: %v", err)
	}
	current, err := deployments.Get(ctx, next.Name, metav1.GetOptions{})
	if err != nil || current.UID != next.UID || current.DeletionTimestamp != nil {
		t.Fatalf("replacement was not preserved: %v, %v", current, err)
	}
}
