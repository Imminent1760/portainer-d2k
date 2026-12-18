//go:build livek8s

package adapter

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/portainer/d2k/internal/errdefs"
	"github.com/portainer/d2k/internal/types"
)

type archiveCommitTransport struct {
	http.RoundTripper
	path   string
	before func()
	once   sync.Once
}

func (t *archiveCommitTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method == http.MethodPut && req.URL.Path == t.path {
		t.once.Do(t.before)
	}
	return t.RoundTripper.RoundTrip(req)
}

func TestLiveArchiveSnapshotCommit(t *testing.T) {
	if os.Getenv("D2K_LIVE_TLS") != "1" || os.Getenv("KUBECONFIG") == "" {
		t.Skip("explicit disposable cluster required")
	}
	cfg, err := clientcmd.BuildConfigFromFlags("", os.Getenv("KUBECONFIG"))
	if err != nil {
		t.Fatal(err)
	}
	admin, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	ns := fmt.Sprintf("d2k-copy-test-%d", time.Now().UnixNano())
	if _, err := admin.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, done := context.WithTimeout(context.Background(), 30*time.Second)
		defer done()
		_ = admin.CoreV1().Namespaces().Delete(cleanup, ns, metav1.DeleteOptions{})
	})
	deployments := admin.AppsV1().Deployments(ns)
	newDeployment := func() *appsv1.Deployment {
		labels := map[string]string{"app": "web", types.LabelManagedBy: types.LabelManagedByValue}
		return &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: "web", Labels: labels},
			Spec: appsv1.DeploymentSpec{
				Replicas: ptr(int32(0)),
				Selector: &metav1.LabelSelector{MatchLabels: labels},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: labels},
					Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "web", Image: "busybox:1.36"}}},
				},
			},
		}
	}
	d, err := deployments.Create(ctx, newDeployment(), metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	a := NewWithClient(admin, ns)
	copyFile := func(a *KubernetesDockerAdapter, content string) error {
		return a.CopyToContainer(ctx, "web", "/", archive(t, file{name: "/secret", content: content, mode: 0o400}))
	}
	if err := copyFile(a, "first"); err != nil {
		t.Fatal(err)
	}
	current, err := deployments.Get(ctx, "web", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var previousName string
	for _, v := range current.Spec.Template.Spec.Volumes {
		if v.Name == copiedFilesVolume {
			previousName = v.Secret.SecretName
		}
	}
	secrets := admin.CoreV1().Secrets(ns)
	old, err := secrets.Get(ctx, previousName, metav1.GetOptions{})
	if err != nil || old.Immutable == nil || !*old.Immutable {
		t.Fatalf("first snapshot not immutable: %v", err)
	}
	key := (copiedFile{target: "/secret"}).key()
	modified := old.DeepCopy()
	modified.Data[key] = []byte("mutation")
	if _, err := secrets.Update(ctx, modified, metav1.UpdateOptions{}); !apierrors.IsInvalid(err) {
		t.Fatalf("API accepted immutable snapshot mutation: %v", err)
	}
	if err := copyFile(a, "second"); err != nil {
		t.Fatal(err)
	}
	first, err := secrets.Get(ctx, previousName, metav1.GetOptions{})
	if err != nil || string(first.Data[key]) != "first" {
		t.Fatalf("previous snapshot changed: %v", err)
	}
	var replacementErr error
	fencedCfg := rest.CopyConfig(cfg)
	fencedCfg.WrapTransport = func(rt http.RoundTripper) http.RoundTripper {
		return &archiveCommitTransport{
			RoundTripper: rt,
			path:         "/apis/apps/v1/namespaces/" + ns + "/deployments/web",
			before: func() {
				if err := deployments.Delete(ctx, "web", metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &d.UID}}); err != nil {
					replacementErr = err
					return
				}
				for ctx.Err() == nil {
					if _, err := deployments.Get(ctx, "web", metav1.GetOptions{}); apierrors.IsNotFound(err) {
						_, replacementErr = deployments.Create(ctx, newDeployment(), metav1.CreateOptions{})
						return
					}
					time.Sleep(100 * time.Millisecond)
				}
				replacementErr = ctx.Err()
			},
		}
	}
	client, err := kubernetes.NewForConfig(fencedCfg)
	if err != nil {
		t.Fatal(err)
	}
	err = copyFile(NewWithClient(client, ns), "stale request")
	if replacementErr != nil || !errdefs.IsConflict(err) {
		t.Fatalf("expected stale copy rejection: replacement=%v copy=%v", replacementErr, err)
	}
	successor, err := deployments.Get(ctx, "web", metav1.GetOptions{})
	if err != nil || successor.UID == d.UID || len(successor.Spec.Template.Spec.Volumes) != 0 {
		t.Fatalf("successor modified by stale copy: %v", err)
	}
	t.Log("real API preserved immutable snapshot and rejected stale archive commit after Deployment recreation")
}
