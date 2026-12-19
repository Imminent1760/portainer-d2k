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
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/util/retry"

	"github.com/portainer/d2k/internal/errdefs"
	"github.com/portainer/d2k/internal/types"
)

type revisionChangeTransport struct {
	http.RoundTripper
	beforeDelete func()
	path         string
	once         sync.Once
}

func (t *revisionChangeTransport) RoundTrip(req *http.Request) (*http.Response, error) {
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
		return &revisionChangeTransport{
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

func TestLiveDeploymentDeleteRetriesStatusOnly(t *testing.T) {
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
	ns := fmt.Sprintf("d2k-delete-test-%d", time.Now().UnixNano())
	if _, err := admin.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, done := context.WithTimeout(context.Background(), 30*time.Second)
		defer done()
		_ = admin.CoreV1().Namespaces().Delete(cleanup, ns, metav1.DeleteOptions{})
	})
	deployments := admin.AppsV1().Deployments(ns)
	for _, statusOnly := range []bool{true, false} {
		name := "changed-intent"
		if statusOnly {
			name = "status-only"
		}
		t.Run(name, func(t *testing.T) {
			labels := map[string]string{"app": name, types.LabelManagedBy: types.LabelManagedByValue}
			d, err := deployments.Create(ctx, &appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels},
				Spec: appsv1.DeploymentSpec{
					Replicas: ptr(int32(0)),
					Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": name}},
					Template: corev1.PodTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{Labels: labels},
						Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: name, Image: "busybox:1.37.0"}}},
					},
				},
			}, metav1.CreateOptions{})
			if err != nil {
				t.Fatal(err)
			}
			deadline := time.Now().Add(20 * time.Second)
			for d.Status.ObservedGeneration != d.Generation && time.Now().Before(deadline) {
				time.Sleep(250 * time.Millisecond)
				d, err = deployments.Get(ctx, name, metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
			}
			if d.Status.ObservedGeneration != d.Generation {
				t.Fatal("deployment controller did not observe the fixture")
			}
			var changeErr error
			injected := false
			fenced := rest.CopyConfig(cfg)
			fenced.WrapTransport = func(rt http.RoundTripper) http.RoundTripper {
				return &revisionChangeTransport{
					RoundTripper: rt,
					path:         "/apis/apps/v1/namespaces/" + ns + "/deployments/" + name,
					beforeDelete: func() {
						injected = true
						changeErr = retry.RetryOnConflict(retry.DefaultRetry, func() error {
							current, err := deployments.Get(ctx, name, metav1.GetOptions{})
							if err != nil {
								return err
							}
							if statusOnly {
								current.Status.CollisionCount = ptr(int32(123))
								_, err = deployments.UpdateStatus(ctx, current, metav1.UpdateOptions{})
							} else {
								if current.Annotations == nil {
									current.Annotations = map[string]string{}
								}
								current.Annotations["d2k-test/intent"] = "changed"
								_, err = deployments.Update(ctx, current, metav1.UpdateOptions{})
							}
							return err
						})
					},
				}
			}
			client, err := kubernetes.NewForConfig(fenced)
			if err != nil {
				t.Fatal(err)
			}
			err = NewWithClient(client, ns).deleteUnchangedDeployment(ctx, d)
			if !injected || changeErr != nil {
				t.Fatalf("fault not injected: %v, %v", injected, changeErr)
			}
			if statusOnly {
				if err != nil {
					t.Fatalf("status-only conflict did not converge: %v", err)
				}
				return
			}
			if !errdefs.IsConflict(err) {
				t.Fatalf("changed intent was not rejected: %v", err)
			}
			current, err := deployments.Get(ctx, name, metav1.GetOptions{})
			if err != nil || current.UID != d.UID || current.DeletionTimestamp != nil || current.Annotations["d2k-test/intent"] != "changed" {
				t.Fatalf("changed deployment was not preserved: %v", err)
			}
		})
	}
}
