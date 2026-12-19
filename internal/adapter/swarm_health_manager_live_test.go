//go:build livek8s

package adapter

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	dockcontainer "github.com/moby/moby/api/types/container"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"

	"github.com/portainer/d2k/internal/types"
)

func TestLiveManagerExecHealthGateAndInvalidMetadata(t *testing.T) {
	a, placeholder := liveSlotTestAdapter(t, 0)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	api := a.client.AppsV1().Deployments(a.namespace)
	if err := api.Delete(ctx, placeholder.Name, metav1.DeleteOptions{Preconditions: metav1.NewUIDPreconditions(string(placeholder.UID))}); err != nil {
		t.Fatal(err)
	}
	if err := a.StartHealthManager(ctx); err != nil {
		t.Fatal(err)
	}
	defer a.StopHealthManager()
	spec := `{"Name":"probe","TaskTemplate":{"ContainerSpec":{"Image":"busybox:1.37.0","Command":["sh","-c"],"Args":["touch /tmp/ready; exec sleep 3600"],"Healthcheck":{"Test":["CMD-SHELL","test -e /tmp/ready && echo health-ok"],"Interval":1000000000,"Timeout":2000000000,"Retries":2}},"RestartPolicy":{"Condition":"none"}},"Mode":{"Replicated":{"Replicas":1}}}`
	if _, err := a.SwarmCreateService(ctx, strings.NewReader(spec)); err != nil {
		t.Fatal(err)
	}
	flat := NewWithClient(a.client, a.namespace)
	if err := flat.ValidateSwarmHealthMode(ctx); err == nil {
		t.Fatal("disabled manager accepted a service with precise health gates")
	}
	var original corev1.Pod
	waitForLiveCondition(t, "actual exec health result and open readiness gate", func() (bool, error) {
		pods, err := a.client.CoreV1().Pods(a.namespace).List(ctx, podsOf("probe"))
		if err != nil {
			return false, err
		}
		for _, pod := range pods.Items {
			health := a.healthStateForPod(pod)
			if pod.DeletionTimestamp != nil || health == nil || health.Status != dockcontainer.Healthy || !podHealthConditionReady(pod) {
				continue
			}
			for _, entry := range health.Log {
				if entry.ExitCode == 0 && strings.Contains(entry.Output, "health-ok") {
					original = pod
					return true, nil
				}
			}
		}
		return false, nil
	})
	// Verify real EndpointSlice readiness, not only d2k's in-memory result.
	endpointReady := func() (bool, error) {
		slices, err := a.client.DiscoveryV1().EndpointSlices(a.namespace).List(ctx, metav1.ListOptions{LabelSelector: "kubernetes.io/service-name=probe"})
		if err != nil {
			return false, err
		}
		for _, slice := range slices.Items {
			for _, endpoint := range slice.Endpoints {
				if endpoint.TargetRef != nil && endpoint.TargetRef.UID == original.UID && endpoint.Conditions.Ready != nil && *endpoint.Conditions.Ready {
					return true, nil
				}
			}
		}
		return false, nil
	}
	waitForLiveCondition(t, "original task is a ready Service endpoint", endpointReady)
	a.StopHealthManager()
	waitForLiveCondition(t, "graceful manager stop withdraws the original readiness gate and endpoint", func() (bool, error) {
		pod, err := a.client.CoreV1().Pods(a.namespace).Get(ctx, original.Name, metav1.GetOptions{})
		if err != nil {
			return false, err
		}
		ready, err := endpointReady()
		return err == nil && pod.UID == original.UID && !podHealthConditionReady(*pod) && !ready, err
	})
	if err := a.StartHealthManager(ctx); err != nil {
		t.Fatal(err)
	}
	waitForLiveCondition(t, "fresh controller probe reopens original endpoint", func() (bool, error) {
		pod, err := a.client.CoreV1().Pods(a.namespace).Get(ctx, original.Name, metav1.GetOptions{})
		if err != nil {
			return false, err
		}
		ready, err := endpointReady()
		health := a.healthStateForPod(*pod)
		return err == nil && pod.UID == original.UID && podHealthConditionReady(*pod) && ready && health != nil && health.Status == dockcontainer.Healthy, err
	})
	deployment, err := api.Get(ctx, "probe", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	raw := deployment.Annotations[types.AnnotationHealthcheck]
	writeHealth := func(value string) {
		t.Helper()
		if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
			d, err := api.Get(ctx, "probe", metav1.GetOptions{})
			if err != nil {
				return err
			}
			d.Annotations[types.AnnotationHealthcheck] = value
			_, err = api.Update(ctx, d, metav1.UpdateOptions{})
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
	// A valid but different health command is just as unsafe as malformed
	// JSON when the running revision still contains the original command.
	writeHealth(`{"Test":["CMD-SHELL","exit 0"],"Interval":1000000000}`)
	waitForLiveCondition(t, "withdrawal on revision metadata mismatch", func() (bool, error) {
		p, err := a.client.CoreV1().Pods(a.namespace).Get(ctx, original.Name, metav1.GetOptions{})
		return err == nil && p.UID == original.UID && !podHealthConditionReady(*p), err
	})
	for i := 0; i < 3; i++ {
		time.Sleep(time.Second)
		p, err := a.client.CoreV1().Pods(a.namespace).Get(ctx, original.Name, metav1.GetOptions{})
		if err != nil || p.UID != original.UID || podHealthConditionReady(*p) {
			t.Fatalf("invalid metadata reopened gate or replaced workload: %v", err)
		}
	}
	writeHealth(raw)
	waitForLiveCondition(t, "restored metadata permits new probe", func() (bool, error) {
		p, err := a.client.CoreV1().Pods(a.namespace).Get(ctx, original.Name, metav1.GetOptions{})
		return err == nil && p.UID == original.UID && podHealthConditionReady(*p), err
	})
	var output bytes.Buffer
	if err := a.execInPod(ctx, original.Name, "probe", []string{"rm", "/tmp/ready"}, nil, &output, &output, false); err != nil {
		t.Fatalf("change probe fixture: %v: %s", err, output.String())
	}
	waitForLiveCondition(t, "real failing command withdraws readiness", func() (bool, error) {
		p, err := a.client.CoreV1().Pods(a.namespace).Get(ctx, original.Name, metav1.GetOptions{})
		if err != nil {
			return false, err
		}
		health := a.healthStateForPod(*p)
		return p.UID == original.UID && !podHealthConditionReady(*p) && health != nil && health.Status == dockcontainer.Unhealthy && health.FailingStreak >= 2, nil
	})
	t.Log("real remote exec produced healthy output and later two failures without replacing a restart-none task")
}
