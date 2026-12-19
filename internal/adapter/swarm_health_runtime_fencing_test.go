package adapter

import (
	"context"
	"fmt"
	"testing"
	"time"

	dockcontainer "github.com/moby/moby/api/types/container"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/portainer/d2k/internal/types"
)

func TestHealthMonitorStatusConflictRejectsNewRuntime(t *testing.T) {
	ctx := context.Background()
	a := newHealthcheckTestAdapter()
	if err := a.acquireHealthManagerLease(ctx); err != nil {
		t.Fatal(err)
	}
	pod := testSwarmPod("web-a", "uid-a", "web", "containerd://old", time.Now())
	if _, err := a.client.CoreV1().Pods(a.namespace).Create(ctx, &pod, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	spec := dockerHealthMonitorSpec{Key: "old", PodUID: string(pod.UID), PodName: pod.Name, ContainerName: "web", ContainerID: "containerd://old"}
	a.healthMonitors = map[string]*healthMonitorRegistration{"old": {token: 1, podUID: string(pod.UID), containerID: spec.ContainerID}}
	a.healthCurrent = map[string]healthMonitorOwner{string(pod.UID): {key: "old", token: 1, containerID: spec.ContainerID}}
	client := a.client.(*fake.Clientset)
	tracker := client.Tracker()
	resource := corev1.SchemeGroupVersion.WithResource("pods")
	updates := 0
	client.PrependReactor("update", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if action.GetSubresource() != "status" {
			return false, nil, nil
		}
		updates++
		if updates != 1 {
			return false, nil, nil
		}
		next := pod.DeepCopy()
		next.Status.ContainerStatuses[0].ContainerID = "containerd://new"
		if err := tracker.Update(resource, next, a.namespace); err != nil {
			return true, nil, err
		}
		return true, nil, apierrors.NewConflict(resource.GroupResource(), pod.Name, fmt.Errorf("runtime changed"))
	})
	if err := a.setPodHealthConditionForMonitor(ctx, spec, 1, corev1.ConditionTrue, "HealthHealthy", "old runtime"); err == nil {
		t.Fatal("stale monitor published readiness to new runtime")
	}
	if updates != 1 {
		t.Fatalf("stale status update retried %d times", updates)
	}
}

func TestSwarmLifecycleRejectsStaleGeneration(t *testing.T) {
	ctx := context.Background()
	a := newHealthcheckTestAdapter()
	if err := a.acquireHealthManagerLease(ctx); err != nil {
		t.Fatal(err)
	}
	dep := testSwarmDeployment("web", 1)
	current := dep.DeepCopy()
	current.Generation++
	if _, err := a.client.AppsV1().Deployments(a.namespace).Create(ctx, current, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.saveSwarmHealthLifecycleState(ctx, dep, newSwarmHealthLifecycleState(dep), nil); err == nil {
		t.Fatal("stale generation wrote lifecycle state")
	}
}

func TestSwarmReplacementDoesNotDeleteNewContainerInSamePod(t *testing.T) {
	ctx := context.Background()
	a := newHealthcheckTestAdapter()
	if err := a.acquireHealthManagerLease(ctx); err != nil {
		t.Fatal(err)
	}
	dep := testSwarmDeployment("web", 1)
	pod := testSwarmPod("web-a", "uid-a", "web", "containerd://old", time.Now())
	if _, err := a.client.AppsV1().Deployments(a.namespace).Create(ctx, &dep, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.client.CoreV1().Pods(a.namespace).Create(ctx, &pod, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.ensureSwarmSlotAssignments(ctx, dep, []corev1.Pod{pod}); err != nil {
		t.Fatal(err)
	}
	ok, err := a.beginSwarmHealthReplacement(ctx, dep, pod, 1, swarmHealthRestartPolicy{Condition: "any", MaxAttempts: 1}, &dockcontainer.Health{Status: dockcontainer.Unhealthy})
	if err != nil || !ok {
		t.Fatalf("begin: %v, %v", ok, err)
	}
	next, err := a.client.CoreV1().Pods(a.namespace).Get(ctx, pod.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	next.Status.ContainerStatuses[0].ContainerID = "containerd://new"
	if _, err := a.client.CoreV1().Pods(a.namespace).UpdateStatus(ctx, next, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := a.advancePendingSwarmReplacement(ctx, dep, 1, map[string]corev1.Pod{string(pod.UID): pod}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.client.CoreV1().Pods(a.namespace).Get(ctx, pod.Name, metav1.GetOptions{}); err != nil {
		t.Fatalf("new runtime was deleted: %v", err)
	}
	state, _, err := a.loadSwarmHealthLifecycleState(ctx, dep)
	if err != nil {
		t.Fatal(err)
	}
	slot := state.Slots["1"]
	if slot.Pending != nil || len(slot.RestartHistory) != 0 || slot.CurrentContainerID != "containerd://new" {
		t.Fatalf("stale replacement consumed state: %+v", slot)
	}
}

func TestHealthMutationRequiresLease(t *testing.T) {
	a := newHealthcheckTestAdapter()
	if err := a.checkHealthLease(context.Background()); err == nil {
		t.Fatal("empty lease identity bypassed leadership validation")
	}
}

func TestHealthStateRejectsCrashLoopTargetWithRunningSidecar(t *testing.T) {
	a := newHealthcheckTestAdapter()
	pod := testSwarmPod("web-a", "uid-a", "web", "containerd://old", time.Now())
	a.healthStates = map[string]*dockerHealthState{
		string(pod.UID): {ContainerID: "containerd://old", Health: dockcontainer.Health{Status: dockcontainer.Healthy}},
	}
	if got := a.healthStateForPod(pod); got == nil || got.Status != dockcontainer.Healthy {
		t.Fatal("healthy running target not reported")
	}
	pod.Status.ContainerStatuses[0].State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}}
	pod.Status.ContainerStatuses = append(pod.Status.ContainerStatuses, corev1.ContainerStatus{
		Name: "sidecar", Ready: true, ContainerID: "containerd://sidecar",
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
	})
	if got := a.healthStateForPod(pod); got != nil {
		t.Fatalf("cached health exposed for stopped target while sidecar is running: %+v", got)
	}
}

func TestHealthLifecycleIgnoresNativeWorkloadWithSwarmMarker(t *testing.T) {
	ctx := context.Background()
	a := newHealthcheckTestAdapter()
	d := testSwarmDeployment("native", 1)
	delete(d.Labels, types.LabelManagedBy)
	gate := corev1.PodReadinessGate{ConditionType: corev1.PodConditionType(types.HealthReadinessGate)}
	d.Spec.Template.Spec.ReadinessGates = []corev1.PodReadinessGate{gate}
	pod := testSwarmPod("native-a", "native-pod", d.Name, "containerd://native", time.Now())
	delete(pod.Labels, types.LabelManagedBy)
	pod.Spec.ReadinessGates = []corev1.PodReadinessGate{gate}
	pod.Status.Conditions = []corev1.PodCondition{{Type: gate.ConditionType, Status: corev1.ConditionTrue}}
	controller := true
	rs := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{
		Name: "native-rs", Namespace: a.namespace, UID: "native-rs",
		OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "Deployment", Name: d.Name, UID: d.UID, Controller: &controller}},
	}}
	pod.OwnerReferences = []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: rs.Name, UID: rs.UID, Controller: &controller}}
	client := fake.NewSimpleClientset(&d, rs, &pod)
	a.client = client
	if err := a.ValidateSwarmHealthMode(ctx); err != nil {
		t.Fatalf("native readiness gate blocked ordinary daemon startup: %v", err)
	}
	a.swarmHealthController = true
	if err := a.ValidateSwarmHealthMode(ctx); err != nil {
		t.Fatalf("native health metadata blocked controller startup: %v", err)
	}
	if err := a.acquireHealthManagerLease(ctx); err != nil {
		t.Fatal(err)
	}
	client.ClearActions()
	if err := a.reconcileSwarmHealthLifecycle(ctx); err != nil {
		t.Fatal(err)
	}
	for _, action := range client.Actions() {
		switch action.GetVerb() {
		case "create", "update", "patch", "delete", "delete-collection":
			t.Fatalf("native workload caused a controller mutation: %v", action)
		}
	}
	current, err := client.CoreV1().Pods(a.namespace).Get(ctx, pod.Name, metav1.GetOptions{})
	if err != nil || !podHealthConditionReady(*current) {
		t.Fatalf("native readiness changed: %v", err)
	}
}
