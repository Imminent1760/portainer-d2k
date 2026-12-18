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

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/portainer/d2k/internal/errdefs"
	"github.com/portainer/d2k/internal/types"
)

type pvcRevisionTransport struct {
	http.RoundTripper
	beforeDelete func()
	path         string
	once         sync.Once
}

func (t *pvcRevisionTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method == http.MethodDelete && req.URL.Path == t.path {
		t.once.Do(t.beforeDelete)
	}
	return t.RoundTripper.RoundTrip(req)
}

func TestLiveVolumeDeleteRejectsChangedRevision(t *testing.T) {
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
	ns := fmt.Sprintf("d2k-pvc-test-%d", time.Now().UnixNano())
	if _, err := admin.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, done := context.WithTimeout(context.Background(), 30*time.Second)
		defer done()
		_ = admin.CoreV1().Namespaces().Delete(cleanup, ns, metav1.DeleteOptions{})
	})
	pvcs := admin.CoreV1().PersistentVolumeClaims(ns)
	pvc, err := pvcs.Create(ctx, &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "data", Labels: map[string]string{types.LabelManagedBy: types.LabelManagedByValue}},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: ptr(""),
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Mi")}},
		},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var changeErr error
	fencedCfg := rest.CopyConfig(cfg)
	fencedCfg.WrapTransport = func(rt http.RoundTripper) http.RoundTripper {
		return &pvcRevisionTransport{
			RoundTripper: rt,
			path:         "/api/v1/namespaces/" + ns + "/persistentvolumeclaims/data",
			beforeDelete: func() {
				current, err := pvcs.Get(ctx, "data", metav1.GetOptions{})
				if err != nil {
					changeErr = err
					return
				}
				if current.Annotations == nil {
					current.Annotations = map[string]string{}
				}
				current.Annotations["d2k-test/revision"] = "successor"
				_, changeErr = pvcs.Update(ctx, current, metav1.UpdateOptions{})
			},
		}
	}
	client, err := kubernetes.NewForConfig(fencedCfg)
	if err != nil {
		t.Fatal(err)
	}
	err = NewWithClient(client, ns).RemoveVolume(ctx, "data")
	if changeErr != nil || !errdefs.IsConflict(err) {
		t.Fatalf("expected stale deletion conflict: change=%v delete=%v", changeErr, err)
	}
	current, err := pvcs.Get(ctx, "data", metav1.GetOptions{})
	if err != nil || current.UID != pvc.UID || current.Annotations["d2k-test/revision"] != "successor" || current.DeletionTimestamp != nil {
		t.Fatalf("changed claim was not protected: %v", err)
	}
	if err := NewWithClient(admin, ns).RemoveVolume(ctx, "data"); err != nil {
		t.Fatal(err)
	}
	until := time.Now().Add(30 * time.Second)
	for time.Now().Before(until) {
		if _, err := pvcs.Get(ctx, "data", metav1.GetOptions{}); apierrors.IsNotFound(err) {
			t.Log("real API rejected stale resourceVersion, accepted current claim removal")
			return
		}
		time.Sleep(250 * time.Millisecond)
	}
	t.Fatal("current claim did not finish removal")
}
