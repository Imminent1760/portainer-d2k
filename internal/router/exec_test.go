package router

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Docker's start returns once the container runs, and compose runs
// post_start hooks right after it. Exec on a container whose pod is still
// starting waits for it; exec on a stopped container fails at once.
func TestExecWaitsForAStartingContainer(t *testing.T) {
	h, client := newTestRouter()
	if rec := do(t, h, "POST", "/containers/create?name=web", `{"Image":"nginx"}`); rec.Code != http.StatusCreated {
		t.Fatalf("create = %d %s", rec.Code, rec.Body)
	}
	if rec := do(t, h, "POST", "/containers/web/exec", `{"Cmd":["true"]}`); rec.Code != http.StatusConflict {
		t.Fatalf("exec on a container never started = %d, want 409", rec.Code)
	}
	if rec := do(t, h, "POST", "/containers/web/start", ""); rec.Code != http.StatusNoContent {
		t.Fatalf("start = %d %s", rec.Code, rec.Body)
	}

	ctx := context.Background()
	pods, err := client.CoreV1().Pods("d2k").List(ctx, metav1.ListOptions{LabelSelector: "app=web"})
	if err != nil || len(pods.Items) != 1 {
		t.Fatalf("expected original direct-run Pod: %v, %v", pods, err)
	}
	pod := pods.Items[0]
	updated := make(chan error, 1)
	go func() {
		time.Sleep(300 * time.Millisecond)
		pod.Status = corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: []corev1.ContainerStatus{{
			Name:  "web",
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now()}},
		}}}
		_, err := client.CoreV1().Pods("d2k").UpdateStatus(ctx, &pod, metav1.UpdateOptions{})
		updated <- err
	}()
	if rec := do(t, h, "POST", "/containers/web/exec", `{"Cmd":["true"]}`); rec.Code != http.StatusCreated {
		t.Fatalf("exec on a starting container = %d %s, want 201 once it runs", rec.Code, rec.Body)
	}
	if err := <-updated; err != nil {
		t.Fatal(err)
	}
}

// Docker's start returns once the container runs, so `docker start` then
// `docker wait` waits for that run to end. d2k's start returns while the pod
// is starting: wait must not answer before the run.
func TestWaitAfterStartWaitsForTheRun(t *testing.T) {
	h, client := newTestRouter()
	if rec := do(t, h, "POST", "/containers/create?name=job", `{"Image":"busybox"}`); rec.Code != http.StatusCreated {
		t.Fatalf("create = %d %s", rec.Code, rec.Body)
	}
	if rec := do(t, h, "POST", "/containers/job/start", ""); rec.Code != http.StatusNoContent {
		t.Fatalf("start = %d %s", rec.Code, rec.Body)
	}
	go func() {
		time.Sleep(300 * time.Millisecond)
		pods, _ := client.CoreV1().Pods("d2k").List(context.Background(), metav1.ListOptions{LabelSelector: "app=job"})
		for _, p := range pods.Items {
			p.Status = corev1.PodStatus{Phase: corev1.PodFailed, ContainerStatuses: []corev1.ContainerStatus{{
				Name:  "job",
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 3, StartedAt: metav1.Now(), FinishedAt: metav1.Now()}},
			}}}
			_, _ = client.CoreV1().Pods("d2k").UpdateStatus(context.Background(), &p, metav1.UpdateOptions{})
		}
	}()
	if rec := do(t, h, "POST", "/containers/job/wait", ""); !strings.Contains(rec.Body.String(), `"StatusCode":3`) {
		t.Fatalf("wait = %d %s, want the run's exit code 3", rec.Code, rec.Body)
	}
}

// Docker refuses exec into a container its restart policy is restarting:
// 409 "is restarting, wait until the container is running", at create and
// at start. d2k reports a crash-looping pod's container as restarting, and
// the kubelet cannot exec into it either.
func TestExecRefusesARestartingContainer(t *testing.T) {
	h, client := newTestRouter()
	if rec := do(t, h, "POST", "/containers/create?name=web", `{"Image":"busybox","HostConfig":{"RestartPolicy":{"Name":"always"}}}`); rec.Code != http.StatusCreated {
		t.Fatalf("create = %d %s", rec.Code, rec.Body)
	}
	if rec := do(t, h, "POST", "/containers/web/start", ""); rec.Code != http.StatusNoContent {
		t.Fatalf("start = %d %s", rec.Code, rec.Body)
	}
	ctx := context.Background()
	dep, err := client.AppsV1().Deployments("d2k").Get(ctx, "web", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	rs, err := client.AppsV1().ReplicaSets("d2k").Create(ctx, &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{
		Name: "web-rs", Namespace: "d2k", OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(dep, appsv1.SchemeGroupVersion.WithKind("Deployment"))},
	}}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	pod, err := client.CoreV1().Pods("d2k").Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "web-abc", Namespace: "d2k", Labels: dep.Spec.Template.Labels, CreationTimestamp: metav1.Now(), OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(rs, appsv1.SchemeGroupVersion.WithKind("ReplicaSet"))}},
		Spec:       *dep.Spec.Template.Spec.DeepCopy(),
		Status: corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: []corev1.ContainerStatus{{
			Name:  "web",
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now()}},
		}}},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	rec := do(t, h, "POST", "/containers/web/exec", `{"Cmd":["true"]}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("exec create on a running container = %d %s", rec.Code, rec.Body)
	}
	var created struct{ Id string }
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}

	// The container crashes; the kubelet backs off before restarting it.
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name:                 "web",
		RestartCount:         1,
		State:                corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
		LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 2, FinishedAt: metav1.Now()}},
	}}
	if _, err := client.CoreV1().Pods("d2k").UpdateStatus(ctx, pod, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if rec := do(t, h, "POST", "/containers/web/exec", `{"Cmd":["true"]}`); rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), "is restarting") {
		t.Errorf("exec create on a restarting container = %d %s, want 409 is restarting", rec.Code, rec.Body)
	}
	if rec := do(t, h, "POST", "/exec/"+created.Id+"/start", `{}`); rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), "is restarting") {
		t.Errorf("exec start on a restarting container = %d %s, want 409 is restarting", rec.Code, rec.Body)
	}
}
