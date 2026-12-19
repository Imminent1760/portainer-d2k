package adapter

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/portainer/d2k/internal/errdefs"
	"github.com/portainer/d2k/internal/types"
)

func TestSwarmHealthPendingAndHistoricalTaskReadback(t *testing.T) {
	ctx := context.Background()
	a := newHealthcheckTestAdapter()
	a.swarmHealthController = true
	if err := a.acquireHealthManagerLease(ctx); err != nil {
		t.Fatal(err)
	}
	dep := testSwarmDeployment("web", 3)
	dep.UID = "12345678-1234-1234-1234-123456789abc"
	dep.Spec.Template.Spec.ReadinessGates = []corev1.PodReadinessGate{{ConditionType: corev1.PodConditionType(types.HealthReadinessGate)}}
	if _, err := a.client.AppsV1().Deployments(a.namespace).Create(ctx, &dep, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	state := newSwarmHealthLifecycleState(dep)
	first := state.ensureSlot(1)
	now := time.Now().Add(-time.Minute)
	first.Pending = &swarmHealthReplacementIntent{
		FailedPodUID:      "old-pod-uid",
		FailedPodName:     "old-pod",
		FailedTaskID:      "OLDTASK",
		ReplacementTaskID: "NEWTASK",
		DeleteCommittedAt: now.UnixNano(),
	}
	first.TaskHistory = []swarmHealthTaskRecord{{
		ID: "OLDTASK", ServiceID: serviceSwarmID(dep), Slot: 1,
		State: "failed", Error: "container unhealthy", CreatedAt: now.Format(time.RFC3339Nano), UpdatedAt: now.Format(time.RFC3339Nano),
	}}
	if _, err := a.saveSwarmHealthLifecycleState(ctx, dep, state, nil); err != nil {
		t.Fatal(err)
	}

	tasks, err := a.SwarmListTasks(ctx, serviceSwarmID(dep), "")
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, task := range tasks {
		id, ok := task["ID"].(string)
		if !ok || id == "" || seen[id] {
			t.Fatalf("invalid or duplicate task identity: %v", tasks)
		}
		seen[id] = true
		if id == "OLDTASK" && task["DesiredState"] != "shutdown" {
			t.Fatalf("historical task is not shutdown: %v", task)
		}
	}
	if len(tasks) != 4 || !seen["NEWTASK"] || !seen["OLDTASK"] {
		t.Fatalf("expected three desired tasks and one historical task: %v", tasks)
	}
	for _, id := range []string{"OLDTASK", "NEWTASK"} {
		task, err := a.SwarmInspectTask(ctx, id)
		if err != nil || task["ID"] != id {
			t.Fatalf("inspect %q: %v, %v", id, task, err)
		}
	}
}

func TestSwarmSyntheticTasksHaveDistinctIDs(t *testing.T) {
	ctx := context.Background()
	a := newHealthcheckTestAdapter()
	dep := testSwarmDeployment("web", 2)
	dep.UID = "12345678-1234-1234-1234-123456789abc"
	if _, err := a.client.AppsV1().Deployments(a.namespace).Create(ctx, &dep, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	tasks, err := a.SwarmListTasks(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	if len(tasks) != 2 || tasks[0]["ID"] == tasks[1]["ID"] {
		t.Fatalf("synthetic slots must have distinct IDs: %v", tasks)
	}
}

func TestSwarmTaskCapacityRejectsNativeOversizedState(t *testing.T) {
	ctx := context.Background()
	dep := testSwarmDeployment("web", maxSwarmReplicas+1)
	dep.Namespace = testNamespace
	a, _ := newTestAdapter(t, &dep)
	if _, err := a.SwarmListTasks(ctx, "", ""); err == nil {
		t.Fatal("oversized native replica count accepted")
	}
	if _, err := a.ensureSwarmSlotAssignments(ctx, dep, nil); err == nil {
		t.Fatal("oversized native slot count accepted")
	}
	if _, err := a.SwarmCreateService(ctx, strings.NewReader(fmt.Sprintf(`{"Name":"large","Mode":{"Replicated":{"Replicas":%d}},"TaskTemplate":{"ContainerSpec":{"Image":"nginx"}}}`, maxSwarmReplicas+1))); !errdefs.IsInvalidParameter(err) {
		t.Fatalf("oversized service create was not refused: %v", err)
	}
}

func TestSwarmSlotValidationRejectsCorruptIdentity(t *testing.T) {
	dep := testSwarmDeployment("web", 2)
	for _, corrupt := range []func(*swarmHealthLifecycleState){
		func(s *swarmHealthLifecycleState) { s.Slots["99"] = s.Slots["1"] },
		func(s *swarmHealthLifecycleState) { s.Slots["2"] = nil },
		func(s *swarmHealthLifecycleState) {
			s.ensureSlot(2).CurrentPodUID = "pod-uid"
			s.Slots["2"].CurrentPodName = "other-pod"
		},
		func(s *swarmHealthLifecycleState) {
			s.ensureSlot(2).TaskHistory = []swarmHealthTaskRecord{{ID: "history", Slot: 1}}
		},
		func(s *swarmHealthLifecycleState) {
			s.ensureSlot(2).Pending = &swarmHealthReplacementIntent{FailedTaskID: "failed"}
		},
	} {
		state := newSwarmHealthLifecycleState(dep)
		first := state.ensureSlot(1)
		first.CurrentPodUID, first.CurrentPodName, first.CurrentTaskID = "pod-uid", "web-pod", "task"
		corrupt(state)
		if err := validateSwarmSlots(state); !errors.Is(err, errCorruptSwarmHealthState) {
			t.Fatalf("corrupt slot state accepted: %+v, %v", state, err)
		}
	}
}
