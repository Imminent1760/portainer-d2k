//go:build livek8s

package adapter

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"sort"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
)

func TestLiveCiliumNetworkIsolation(t *testing.T) {
	if os.Getenv("D2K_LIVE_CILIUM") != "1" {
		t.Skip("set D2K_LIVE_CILIUM=1 on a disposable Cilium cluster")
	}
	kubeconfig, worldIP := os.Getenv("KUBECONFIG"), os.Getenv("D2K_TEST_WORLD_IP")
	if kubeconfig == "" || net.ParseIP(worldIP) == nil {
		t.Fatal("explicit disposable KUBECONFIG and reachable external HTTP fixture are required")
	}
	cfg, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		t.Fatal(err)
	}
	client, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	defer cancel()
	ns := fmt.Sprintf("d2k-network-%d", time.Now().UnixNano())
	if _, err := client.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, done := context.WithTimeout(context.Background(), 30*time.Second)
		defer done()
		_ = client.CoreV1().Namespaces().Delete(cleanup, ns, metav1.DeleteOptions{})
	})
	world, err := parseIsolationCIDRs("10.244.0.0/16", "10.96.0.0/12", "")
	if err != nil {
		t.Fatal(err)
	}
	a := NewWithClient(client, ns)
	a.restConfig = cfg
	dns, err := client.CoreV1().Services("kube-system").Get(ctx, "kube-dns", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	a.clusterDNS, a.clusterDomain = dns.Spec.ClusterIP, "cluster.local"
	a.isolation = &networkIsolationController{world: world}
	if err := a.InitializeNetworkIsolation(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(a.StopNetworkIsolation)
	nodes, err := client.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var workers []string
	nodeIPs := map[string]string{}
	for _, node := range nodes.Items {
		for _, address := range node.Status.Addresses {
			if address.Type == corev1.NodeInternalIP && net.ParseIP(address.Address).To4() != nil {
				nodeIPs[node.Name] = address.Address
			}
		}
		if _, controlPlane := node.Labels["node-role.kubernetes.io/control-plane"]; !controlPlane {
			workers = append(workers, node.Name)
		}
	}
	sort.Strings(workers)
	if len(workers) < 2 {
		t.Fatal("cross-node enforcement requires at least two workers")
	}
	for _, network := range []CreateNetworkOptions{
		{Name: "private-a", Driver: "bridge", Internal: true},
		{Name: "public-b", Driver: "bridge"},
		{Name: "locked-overlay", Driver: "overlay"},
	} {
		if _, _, err := a.CreateNetwork(ctx, network); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := a.CreateContainer(ctx, RunOptions{Name: "reject-overlay", Image: "busybox:1.37.0", Networks: []string{"locked-overlay"}}); err == nil {
		t.Fatal("non-attachable overlay accepted standalone workload")
	}
	if _, _, err := a.CreateContainer(ctx, RunOptions{Name: "reject-host", Image: "busybox:1.37.0", NetworkMode: "host"}); err == nil {
		t.Fatal("host networking accepted")
	}

	start := func(name, network, node, restart string, server bool) corev1.Pod {
		t.Helper()
		command := "sleep 3600"
		if server {
			command = "mkdir -p /www; echo d2k-ok >/www/index.html; exec httpd -f -p 8080 -h /www"
		}
		opts := RunOptions{
			Name: name, Image: "busybox:1.37.0", Entrypoint: []string{"sh", "-c"},
			Cmd: []string{command}, Networks: []string{network}, RestartPolicy: restart,
		}
		project := "project-" + strings.TrimPrefix(network, "private-")
		if network == "public-b" {
			project = "project-b"
		}
		service := "probe"
		if server {
			service = "web"
		}
		opts.Labels = map[string]string{"com.docker.compose.project": project, "com.docker.compose.service": service}
		if name == "server-a" {
			opts.PublishAll = true
			opts.ExposedPorts = map[string]struct{}{"8080/tcp": {}}
		}
		_, _, err := a.CreateContainer(ctx, opts)
		if err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
		api := client.AppsV1().Deployments(ns)
		d, err := api.Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		d.Spec.Template.Spec.NodeName = node
		d.Spec.Template.Spec.Containers[0].ImagePullPolicy = corev1.PullIfNotPresent
		if _, err := api.Update(ctx, d, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		if err := a.StartContainer(ctx, name); err != nil {
			t.Fatalf("start %s: %v", name, err)
		}
		until := time.Now().Add(2 * time.Minute)
		for time.Now().Before(until) {
			pods, err := client.CoreV1().Pods(ns).List(ctx, podsOf(name))
			if err != nil {
				t.Fatal(err)
			}
			for _, p := range pods.Items {
				if p.Status.PodIP != "" && p.Status.Phase == corev1.PodRunning && p.DeletionTimestamp == nil {
					for _, status := range p.Status.ContainerStatuses {
						if status.Name == name && status.Ready {
							return p
						}
					}
				}
			}
			time.Sleep(time.Second)
		}
		t.Fatalf("Pod %s did not become ready", name)
		return corev1.Pod{}
	}

	serverA := start("server-a", "private-a", workers[1], "always", true)
	serverB := start("server-b", "public-b", workers[0], "always", true)
	probeA := start("probe-a", "private-a", workers[0], "no", false)
	probeB := start("probe-b", "public-b", workers[1], "always", false)
	if probeA.Spec.NodeName == serverA.Spec.NodeName || probeB.Spec.NodeName == serverB.Spec.NodeName {
		t.Fatal("cross-node placement was not achieved")
	}
	// A successful kubectl exec must report a marker from the remote shell.
	// An exec error, missing Pod, or kubelet transport error cannot count as deny.
	reaches := func(pod corev1.Pod, host string, port int32) (bool, error) {
		probeCtx, done := context.WithTimeout(ctx, 15*time.Second)
		defer done()
		out, err := exec.CommandContext(probeCtx, "kubectl", "--kubeconfig", kubeconfig, "-n", ns, "exec", pod.Name, "--", "sh", "-c",
			`if wget -q -T 2 -O - "http://$1:$2/" 2>/dev/null | grep -q d2k-ok; then echo D2K_REACHABLE; else echo D2K_BLOCKED; fi`, "probe", host, fmt.Sprint(port)).CombinedOutput()
		if err != nil {
			return false, fmt.Errorf("exec failed: %w: %s", err, out)
		}
		switch strings.TrimSpace(string(out)) {
		case "D2K_REACHABLE":
			return true, nil
		case "D2K_BLOCKED":
			return false, nil
		default:
			return false, fmt.Errorf("unexpected probe output: %q", out)
		}
	}
	expectPort := func(pod corev1.Pod, target string, port int32, want bool) {
		t.Helper()
		consecutive := 0
		var last error
		until := time.Now().Add(60 * time.Second)
		for time.Now().Before(until) {
			got, err := reaches(pod, target, port)
			last = err
			if err == nil && got == want {
				consecutive++
				if consecutive == 3 {
					t.Logf("%s -> %s:%d reachable=%t", pod.Name, target, port, want)
					return
				}
			} else {
				consecutive = 0
			}
			time.Sleep(time.Second)
		}
		t.Fatalf("%s -> %s:%d did not converge to reachable=%t: %v", pod.Name, target, port, want, last)
	}
	expect := func(pod corev1.Pod, target string, want bool) {
		t.Helper()
		expectPort(pod, target, 8080, want)
	}

	expect(probeA, serverA.Status.PodIP, true)
	expect(probeB, serverB.Status.PodIP, true)
	expect(probeA, "server-a", true)
	expect(probeB, "server-b", true)
	expect(probeA, "web", true)
	expect(probeB, "web", true)
	expect(probeA, "web.compose-project-a."+ns+".svc.cluster.local", true)
	expect(probeB, "web.compose-project-b."+ns+".svc.cluster.local", true)
	expect(probeA, "web.compose-project-b."+ns+".svc.cluster.local", false)
	expect(probeB, "web.compose-project-a."+ns+".svc.cluster.local", false)
	expect(probeA, serverB.Status.PodIP, false)
	expect(probeB, serverA.Status.PodIP, false)
	expect(probeB, worldIP, true)
	expect(probeA, worldIP, false)

	// A published port is not a license for an unrelated network to use
	// the Kubernetes Service or its NodePort as a cross-network bypass.
	published, err := client.CoreV1().Services(ns).Get(ctx, publishedServiceName("server-a"), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if published.Spec.Type != corev1.ServiceTypeNodePort || len(published.Spec.Ports) != 1 || published.Spec.Ports[0].NodePort == 0 {
		t.Fatal("expected an actual allocated NodePort for server-a")
	}
	nodePort := published.Spec.Ports[0].NodePort
	hostIP := nodeIPs[serverA.Spec.NodeName]
	if hostIP == "" {
		t.Fatal("missing IPv4 address for publishing node")
	}
	// Establish the positive control from the independent Docker fixture.
	// A negative Pod assertion cannot pass merely because the Service is down.
	until := time.Now().Add(60 * time.Second)
	for {
		out, err := exec.CommandContext(ctx, "docker", "exec", "d2k-world", "wget", "-q", "-T", "2", "-O", "-", fmt.Sprintf("http://%s:%d/", hostIP, nodePort)).CombinedOutput()
		if err == nil && strings.Contains(string(out), "d2k-ok") {
			t.Logf("external fixture -> %s:%d reachable=true", hostIP, nodePort)
			break
		}
		if time.Now().After(until) {
			t.Fatalf("published NodePort positive control unavailable: %v: %s", err, out)
		}
		time.Sleep(time.Second)
	}
	expectPort(probeB, published.Spec.ClusterIP, published.Spec.Ports[0].Port, false)
	for _, node := range workers {
		if nodeIPs[node] == "" {
			t.Fatalf("missing IPv4 address for worker %s", node)
		}
		expectPort(probeB, nodeIPs[node], nodePort, false)
	}

	if err := a.RemoveNetwork(ctx, "private-a"); err == nil {
		t.Fatal("removed network with attached workloads")
	}
	if err := a.ConnectNetwork(ctx, "public-b", "probe-a", true); err != nil {
		t.Fatal(err)
	}
	expect(probeA, serverA.Status.PodIP, true)
	expect(probeA, serverB.Status.PodIP, true)
	expect(probeA, worldIP, true)
	if err := a.ConnectNetwork(ctx, "public-b", "probe-a", false); err != nil {
		t.Fatal(err)
	}
	expect(probeA, serverB.Status.PodIP, false)
	expect(probeA, worldIP, false)
	if err := a.ConnectNetwork(ctx, "private-a", "probe-a", false); err != nil {
		t.Fatal(err)
	}
	expect(probeA, serverA.Status.PodIP, false)
	expect(probeB, serverB.Status.PodIP, true)
	expect(probeB, worldIP, true)
	unchanged, err := client.CoreV1().Pods(ns).Get(ctx, probeA.Name, metav1.GetOptions{})
	if err != nil || unchanged.UID != probeA.UID {
		t.Fatalf("membership updates replaced direct Pod: %v", err)
	}
}
