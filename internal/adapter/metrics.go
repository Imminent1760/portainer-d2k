package adapter

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/portainer/d2k/internal/errdefs"

	"github.com/rs/zerolog/log"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	metricsclient "k8s.io/metrics/pkg/client/clientset/versioned"
)

// Usage is a container's current resource use, as Kubernetes measures it.
type Usage struct {
	CPUNanoCores int64 // CPU in use, in billionths of a CPU
	MemoryBytes  int64 // working set
	MemoryLimit  int64 // the container's limit (its pod's, else its template's), else the host's memory
	OnlineCPUs   int   // the host's CPUs
}

// initMetricsClient creates a client for the metrics API (metrics-server).
// Whether the API is served is checked per request: it may be installed
// after d2k starts.
func initMetricsClient(restCfg *rest.Config) *metricsclient.Clientset {
	mc, err := metricsclient.NewForConfig(restCfg)
	if err != nil {
		return nil
	}
	return mc
}

// ContainerUsage reads the container's CPU and memory use from the metrics
// API. Without the metrics API, or before its first sample, use is zero.
func (a *KubernetesDockerAdapter) ContainerUsage(ctx context.Context, name string) (Usage, error) {
	d, err := a.readContainerDeployment(ctx, name)
	if err != nil {
		return Usage{}, err
	}
	target := workloadContainerName(d.Name, d.Spec.Template.Spec.Containers)
	if target == "" {
		return Usage{}, errdefs.Conflict(fmt.Errorf("container %q has no unambiguous managed container", name))
	}
	// docker stats answers from the container's own limit, as reported
	// below, when host-wide node access isn't granted; see /info's Info.
	ncpu, hostMemory, err := a.statsHostResources(ctx)
	if err != nil {
		log.Warn().Str("context", "KubernetesAdapter").Err(err).Msg("ContainerUsage: unable to read host resources")
	}
	u := Usage{OnlineCPUs: max(ncpu, 1), MemoryLimit: hostMemory}
	for _, c := range d.Spec.Template.Spec.Containers {
		if limit, ok := c.Resources.Limits[corev1.ResourceMemory]; c.Name == target && ok {
			u.MemoryLimit = limit.Value()
		}
	}

	pod, err := a.currentPodForDeployment(ctx, d)
	if err == nil {
		// A LimitRange's default limit is set on the pod only.
		for _, c := range pod.Spec.Containers {
			if limit, ok := c.Resources.Limits[corev1.ResourceMemory]; c.Name == target && ok {
				u.MemoryLimit = limit.Value()
			}
		}
	}
	if errors.Is(err, errNoPod) {
		return u, nil
	}
	if err != nil {
		return Usage{}, err
	}
	if a.metricsClient == nil {
		return u, nil
	}
	if err := a.verifyReadPod(ctx, d, pod); err != nil {
		return Usage{}, err
	}
	metrics, err := a.metricsClient.MetricsV1beta1().PodMetricses(a.namespace).Get(ctx, pod.Name, metav1.GetOptions{})
	if err != nil {
		log.Debug().Str("context", "KubernetesAdapter").Str("pod", pod.Name).Err(err).Msg("No metrics for pod")
		return u, nil
	}
	for _, c := range metrics.Containers {
		if c.Name == target {
			u.CPUNanoCores = c.Usage.Cpu().ScaledValue(resource.Nano)
			u.MemoryBytes = c.Usage.Memory().Value()
		}
	}
	return u, nil
}

// statsHostTTL is how long docker stats reuses the host's CPUs and memory.
const statsHostTTL = 10 * time.Second

type hostResources struct {
	cpus    int
	memory  int64
	expires time.Time
}

// statsHostResources returns HostResources, reread at most every
// statsHostTTL: docker stats samples each container every second, and
// HostResources lists every Node and ResourceQuota. A failed read is not
// cached.
func (a *KubernetesDockerAdapter) statsHostResources(ctx context.Context) (int, int64, error) {
	a.statsHostMu.Lock()
	defer a.statsHostMu.Unlock()
	if time.Now().Before(a.statsHost.expires) {
		return a.statsHost.cpus, a.statsHost.memory, nil
	}
	cpus, memory, err := a.HostResources(ctx)
	if err != nil {
		return cpus, memory, err
	}
	a.statsHost = hostResources{cpus: cpus, memory: memory, expires: time.Now().Add(statsHostTTL)}
	return cpus, memory, nil
}
