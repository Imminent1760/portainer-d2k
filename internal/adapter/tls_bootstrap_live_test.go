//go:build livek8s

package adapter

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
)

func TestLiveTLSBootstrapConcurrentRecovery(t *testing.T) {
	if os.Getenv("D2K_LIVE_TLS") != "1" || os.Getenv("KUBECONFIG") == "" {
		t.Skip("explicit disposable cluster required")
	}
	cfg, err := clientcmd.BuildConfigFromFlags("", os.Getenv("KUBECONFIG"))
	if err != nil {
		t.Fatal(err)
	}
	client, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	ns := fmt.Sprintf("d2k-tls-test-%d", time.Now().UnixNano())
	if _, err := client.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, done := context.WithTimeout(context.Background(), 30*time.Second)
		defer done()
		_ = client.CoreV1().Namespaces().Delete(cleanup, ns, metav1.DeleteOptions{})
	})
	a := NewWithClient(client, ns)
	secrets := client.CoreV1().Secrets(ns)
	// Simulate an interrupted initializer after it creates a durable
	// generation and the pending server, but before publishing the client.
	stage, err := a.tlsBootstrap(ctx, secrets, nil, []string{"docker.test"})
	if err != nil {
		t.Fatal(err)
	}
	pending := tlsSecret(TLSSecretName, map[string][]byte{
		"tls.crt": stage.Data["server.crt"], "tls.key": stage.Data["server.key"], "ca.crt": stage.Data["ca.crt"],
	})
	pending.Annotations = map[string]string{
		annotationGeneratedTLS: "true", annotationClientPending: "true", annotationTLSGeneration: stage.Annotations[annotationTLSGeneration],
	}
	pending, err = secrets.Create(ctx, pending, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	// Competing recoveries use independent adapters, actual server-side
	// resourceVersion conflicts, and the mounted-Secret recovery path.
	const workers = 8
	var wg sync.WaitGroup
	results := make([]TLSMaterial, workers)
	errs := make([]error, workers)
	for i := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			worker := NewWithClient(client, ns)
			results[i], _, errs[i] = worker.RecoverMountedTLS(ctx, nil)
		}()
	}
	wg.Wait()
	for i := range workers {
		if errs[i] != nil || !bytes.Equal(results[i].CA, pending.Data["ca.crt"]) || !bytes.Equal(results[i].Cert, pending.Data["tls.crt"]) {
			t.Fatalf("recovery %d did not converge on original generation: %v", i, errs[i])
		}
	}
	server, err := secrets.Get(ctx, TLSSecretName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	published, err := secrets.Get(ctx, ClientTLSSecretName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	retired, err := secrets.Get(ctx, tlsBootstrapName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if server.UID != pending.UID || server.Annotations[annotationClientPending] != "" || !tlsClientMatches(server, published) || len(retired.Data) != 0 || retired.Annotations[annotationTLSRetired] != "true" {
		t.Fatal("the generation was replaced, mismatched, or retained staging keys")
	}
	if _, err := a.tlsBootstrap(ctx, secrets, nil, nil); err == nil {
		t.Fatal("stale initializer reopened committed bootstrap")
	}
	t.Log("actual Kubernetes concurrent mounted recovery: one generation, verified client, CAS-scrubbed reservation")
}
