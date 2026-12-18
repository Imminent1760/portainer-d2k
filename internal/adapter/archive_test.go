package adapter

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	k8stesting "k8s.io/client-go/testing"

	"github.com/portainer/d2k/internal/errdefs"
)

type file struct {
	name, content string
	mode          int64
	kind          byte
}

func archive(t *testing.T, files ...file) *bytes.Buffer {
	t.Helper()
	var b bytes.Buffer
	w := tar.NewWriter(&b)
	for _, f := range files {
		kind := f.kind
		if kind == 0 {
			kind = tar.TypeReg
		}
		if err := w.WriteHeader(&tar.Header{Name: f.name, Mode: f.mode, Size: int64(len(f.content)), Typeflag: kind}); err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write([]byte(f.content)); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return &b
}

// Compose writes secrets and configs from `environment` and `content` into
// the container before starting it, one archive per file.
func TestCopyToContainer(t *testing.T) {
	a, client := newTestAdapter(t)
	ctx := context.Background()
	id, _, err := a.CreateContainer(ctx, RunOptions{Name: "web", Image: "nginx"})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.CopyToContainer(ctx, id, "/", archive(t, file{name: "/run/secrets/pw", content: "s3cret", mode: 0o400})); err != nil {
		t.Fatal(err)
	}
	if err := a.CopyToContainer(ctx, "web", "/etc", archive(t, file{name: "app/app.conf", content: "a=1", mode: 0o444})); err != nil {
		t.Fatal(err)
	}
	// Compose uploads again before every start.
	if err := a.CopyToContainer(ctx, "web", "/", archive(t, file{name: "/run/secrets/pw", content: "changed", mode: 0o400})); err != nil {
		t.Fatal(err)
	}

	d, _ := client.AppsV1().Deployments(testNamespace).Get(ctx, "web", metav1.GetOptions{})
	pod := d.Spec.Template.Spec
	var source *corev1.SecretVolumeSource
	for _, v := range pod.Volumes {
		if v.Secret != nil {
			source = v.Secret
		}
	}
	if source == nil {
		t.Fatalf("volumes = %+v, want a Secret volume", pod.Volumes)
	}
	secret, err := client.CoreV1().Secrets(testNamespace).Get(ctx, source.SecretName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(secret.OwnerReferences) != 1 || secret.OwnerReferences[0].UID != d.UID {
		t.Errorf("owners = %+v, want the container's Deployment", secret.OwnerReferences)
	}

	files := map[string]string{}
	modes := map[string]int32{}
	for _, m := range pod.Containers[0].VolumeMounts {
		if !m.ReadOnly {
			t.Errorf("mount %s is writable", m.MountPath)
		}
		files[m.MountPath] = string(secret.Data[m.SubPath])
		for _, item := range source.Items {
			if item.Path == m.SubPath && item.Mode != nil {
				modes[m.MountPath] = *item.Mode
			}
		}
	}
	if len(files) != 2 || files["/run/secrets/pw"] != "changed" || files["/etc/app/app.conf"] != "a=1" {
		t.Errorf("files = %v", files)
	}
	if modes["/run/secrets/pw"] != 0o400 || modes["/etc/app/app.conf"] != 0o444 {
		t.Errorf("modes = %v", modes)
	}
}

func TestCopyToContainerRefuses(t *testing.T) {
	a, _ := newTestAdapter(t)
	ctx := context.Background()
	if _, _, err := a.CreateContainer(ctx, RunOptions{Name: "web", Image: "nginx"}); err != nil {
		t.Fatal(err)
	}
	for name, tt := range map[string]struct {
		files []file
		want  func(error) bool
	}{
		"a symlink":          {[]file{{name: "/link", kind: tar.TypeSymlink}}, errdefs.IsInvalidParameter},
		"more than a Secret": {[]file{{name: "/big", content: strings.Repeat("x", 1<<20+1)}}, errdefs.IsInvalidParameter},
	} {
		if err := a.CopyToContainer(ctx, "web", "/", archive(t, tt.files...)); !tt.want(err) {
			t.Errorf("copy of %s = %v", name, err)
		}
	}

	if err := a.CopyToContainer(ctx, "web", "/etc", archive(t, file{name: "../x", content: "x"})); !errdefs.IsInvalidParameter(err) {
		t.Errorf("copy of a path outside the destination = %v, want invalid parameter", err)
	}
	if err := a.CopyToContainer(ctx, "nope", "/", archive(t, file{name: "/x"})); !errdefs.IsNotFound(err) {
		t.Errorf("copy into a missing container = %v, want not found", err)
	}
	if err := a.StartContainer(ctx, "web"); err != nil {
		t.Fatal(err)
	}
	if err := a.CopyToContainer(ctx, "web", "/", archive(t, file{name: "/x", content: "x"})); !errdefs.IsNotImplemented(err) {
		t.Errorf("copy into a started container = %v, want not implemented", err)
	}
}

// The Secret of a container's copied files is the container's own: a
// foreign or stale Secret of the old name is never adopted or modified.
func TestCopyToContainerSecretIsTheContainers(t *testing.T) {
	foreign := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "web-files", Namespace: testNamespace},
		Data: map[string][]byte{"password": []byte("theirs")}}
	stale := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "api-files", Namespace: testNamespace,
		Labels:          map[string]string{"d2k.portainer.io/managed-by": "d2k"},
		OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "Deployment", Name: "api", UID: "removed-container"}}},
		Data: map[string][]byte{"file-old": []byte("old")}}
	a, client := newTestAdapter(t, foreign, stale)
	ctx := context.Background()

	mustCreate(t, a, RunOptions{Name: "web", Image: "nginx"})
	if err := a.CopyToContainer(ctx, "web", "/", archive(t, file{name: "/run/secrets/pw", content: "s3cret", mode: 0o400})); err != nil {
		t.Fatal(err)
	}
	if s, _ := client.CoreV1().Secrets(testNamespace).Get(ctx, "web-files", metav1.GetOptions{}); len(s.Data) != 1 || string(s.Data["password"]) != "theirs" {
		t.Errorf("Secret web-files = %v, want it unchanged", s.Data)
	}

	mustCreate(t, a, RunOptions{Name: "api", Image: "nginx"})
	if err := a.CopyToContainer(ctx, "api", "/", archive(t, file{name: "/run/secrets/pw", content: "s3cret", mode: 0o400})); err != nil {
		t.Fatal(err)
	}
	d, _ := client.AppsV1().Deployments(testNamespace).Get(ctx, "api", metav1.GetOptions{})
	old, _ := client.CoreV1().Secrets(testNamespace).Get(ctx, "api-files", metav1.GetOptions{})
	if old.OwnerReferences[0].UID != "removed-container" || string(old.Data["file-old"]) != "old" {
		t.Fatal("stale owner's secret was changed")
	}
	for _, v := range d.Spec.Template.Spec.Volumes {
		if v.Name != copiedFilesVolume {
			continue
		}
		s, err := client.CoreV1().Secrets(testNamespace).Get(ctx, v.Secret.SecretName, metav1.GetOptions{})
		if err != nil || len(s.OwnerReferences) != 1 || s.OwnerReferences[0].UID != d.UID || len(s.Data) != 1 || s.Immutable == nil || !*s.Immutable {
			t.Fatalf("new snapshot not isolated and immutable: %v", err)
		}
		return
	}
	t.Fatal("copied files volume missing")
}

func TestCopyToContainerLeavesSwarmSecrets(t *testing.T) {
	swarmSecret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "db-files", Namespace: testNamespace,
		Labels: map[string]string{"d2k.portainer.io/managed-by": "d2k", "d2k.portainer.io/swarm-managed-by": "d2k"}},
		Data: map[string][]byte{"db-files": []byte("swarm secret")}}
	a, client := newTestAdapter(t, swarmSecret)
	ctx := context.Background()

	mustCreate(t, a, RunOptions{Name: "db", Image: "postgres"})
	if err := a.CopyToContainer(ctx, "db", "/", archive(t, file{name: "/run/secrets/pw", content: "s3cret", mode: 0o400})); err != nil {
		t.Fatal(err)
	}
	s, _ := client.CoreV1().Secrets(testNamespace).Get(ctx, "db-files", metav1.GetOptions{})
	if len(s.OwnerReferences) != 0 || len(s.Data) != 1 || string(s.Data["db-files"]) != "swarm secret" {
		t.Errorf("Secret db-files = owners %+v, data %v, want it unchanged: removing the container would delete it", s.OwnerReferences, s.Data)
	}
}

// An archive's files are refused once they hold more than d2k can store in
// total, as they are read: a request can't make d2k hold an archive's whole
// content, however many entries it has.
func TestReadArchiveStopsAtTheTotalLimit(t *testing.T) {
	r, w := io.Pipe()
	written := make(chan int, 1)
	go func() {
		tw := tar.NewWriter(w)
		n := 0
		defer func() { written <- n }()
		for ; n < 64; n++ {
			content := bytes.Repeat([]byte("x"), 512<<10)
			if tw.WriteHeader(&tar.Header{Name: fmt.Sprintf("/f%d", n), Mode: 0o644, Size: int64(len(content)), Typeflag: tar.TypeReg}) != nil {
				return
			}
			if _, err := tw.Write(content); err != nil {
				return
			}
		}
		_ = tw.Close()
		_ = w.Close()
	}()

	_, err := readArchive("/", r)
	_ = r.CloseWithError(io.ErrClosedPipe)
	if !errdefs.IsInvalidParameter(err) {
		t.Fatalf("readArchive() error = %v, want invalid parameter", err)
	}
	if n := <-written; n > 4 {
		t.Errorf("read %d entries of 512 KiB before refusing, want it to stop past 1 MiB", n)
	}
}

func TestArchiveRejectsEntryAndPathLimits(t *testing.T) {
	entries := make([]file, maxArchiveEntries+1)
	for i := range entries {
		entries[i] = file{name: fmt.Sprintf("dir-%d/", i), kind: tar.TypeDir}
	}
	if _, err := readArchive("/", archive(t, entries...)); !errdefs.IsInvalidParameter(err) {
		t.Fatalf("unbounded directory entries accepted: %v", err)
	}
	if _, err := readArchive("/", archive(t, file{name: strings.Repeat("a", maxArchivePath+1)})); !errdefs.IsInvalidParameter(err) {
		t.Fatalf("oversized path accepted: %v", err)
	}
}

func TestArchiveRejectsExpandedMetadataLimit(t *testing.T) {
	var compressed bytes.Buffer
	gz := gzip.NewWriter(&compressed)
	tw := tar.NewWriter(gz)
	// PAX metadata does not count as file content or as a returned tar entry.
	for i := range 12 {
		h := &tar.Header{Name: fmt.Sprintf("dir-%d/", i), Typeflag: tar.TypeDir, Mode: 0o755, PAXRecords: map[string]string{"d2k.metadata": strings.Repeat("x", 512<<10)}}
		if err := tw.WriteHeader(h); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	if compressed.Len() > maxArchiveBytes {
		t.Fatal("fixture did not exercise compressed expansion")
	}
	if _, err := readArchive("/", &compressed); !errdefs.IsInvalidParameter(err) {
		t.Fatalf("expanded metadata limit not enforced: %v", err)
	}
}

func TestCopyDoesNotCommitToSuccessor(t *testing.T) {
	a, client := newTestAdapter(t)
	ctx := context.Background()
	mustCreate(t, a, RunOptions{Name: "web", Image: "nginx"})
	d, err := client.AppsV1().Deployments(testNamespace).Get(ctx, "web", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	gvr := schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}
	successor := d.DeepCopy()
	successor.UID = types.UID("successor")
	client.PrependReactor("update", "deployments", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if err := client.Tracker().Update(gvr, successor, testNamespace); err != nil {
			return true, nil, err
		}
		return true, nil, apierrors.NewConflict(appsv1.Resource("deployments"), d.Name, fmt.Errorf("recreated"))
	})
	err = a.CopyToContainer(ctx, "web", "/", archive(t, file{name: "/secret", content: "old", mode: 0o400}))
	if !errdefs.IsConflict(err) {
		t.Fatalf("copy to successor = %v, want conflict", err)
	}
	current, _ := client.AppsV1().Deployments(testNamespace).Get(ctx, "web", metav1.GetOptions{})
	if current.UID != successor.UID {
		t.Fatal("successor not preserved")
	}
	for _, v := range current.Spec.Template.Spec.Volumes {
		if v.Name == copiedFilesVolume {
			t.Fatal("stale copy mounted into successor")
		}
	}
}

func TestCopyPreservesOldSnapshotOnAmbiguousUpdate(t *testing.T) {
	a, client := newTestAdapter(t)
	ctx := context.Background()
	mustCreate(t, a, RunOptions{Name: "web", Image: "nginx"})
	if err := a.CopyToContainer(ctx, "web", "/", archive(t, file{name: "/secret", content: "first", mode: 0o400})); err != nil {
		t.Fatal(err)
	}
	d, _ := client.AppsV1().Deployments(testNamespace).Get(ctx, "web", metav1.GetOptions{})
	var name string
	for _, v := range d.Spec.Template.Spec.Volumes {
		if v.Name == copiedFilesVolume {
			name = v.Secret.SecretName
		}
	}
	client.PrependReactor("update", "deployments", func(action k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, fmt.Errorf("ambiguous update")
	})
	if err := a.CopyToContainer(ctx, "web", "/", archive(t, file{name: "/secret", content: "second", mode: 0o400})); err == nil {
		t.Fatal("ambiguous update reported success")
	}
	old, err := client.CoreV1().Secrets(testNamespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil || string(old.Data[(copiedFile{target: "/secret"}).key()]) != "first" {
		t.Fatal("existing snapshot changed on failed update")
	}
}
