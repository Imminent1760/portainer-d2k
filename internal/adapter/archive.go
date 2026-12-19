package adapter

import (
	"archive/tar"
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"path"
	"reflect"
	"slices"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/client-go/util/retry"

	"github.com/portainer/d2k/internal/errdefs"
	"github.com/portainer/d2k/internal/types"
)

// maxCopiedBytes is the most a container's copied files may hold in total:
// the size limit of the Kubernetes Secret that stores them.
const (
	maxCopiedBytes    = 1 << 20
	maxArchiveBytes   = 4 << 20
	maxArchiveEntries = 1024
	maxArchivePath    = 4096
)

var errArchiveTooLarge = errdefs.InvalidParameter(fmt.Errorf("archive exceeds d2k's 4 MiB stream, 1024 entry or 4096 byte path limit"))

var errCopiedTooLarge = errdefs.InvalidParameter(fmt.Errorf("files copied into a container are limited to 1 MiB in total by d2k (the size of a Kubernetes Secret)"))

// copiedFilesVolume is the pod volume of a container's copied files.
const copiedFilesVolume = "copied-files"

// CopyToContainer writes the regular files of a tar archive into a container
// that has not been started, at their paths under dir, as `docker cp` and
// compose (for secrets and configs) do. The files are kept in a Secret owned
// by the container's Deployment and mounted read-only at their paths, with
// their modes; their owners are not kept.
func (a *KubernetesDockerAdapter) CopyToContainer(ctx context.Context, nameOrID, dir string, archive io.Reader) error {
	name, err := a.resolveDeploymentName(ctx, nameOrID)
	if err != nil {
		return err
	}
	d, err := a.client.AppsV1().Deployments(a.namespace).Get(ctx, name, metav1GetOptions())
	if err != nil {
		return fmt.Errorf("unable to get deployment %q: %w", name, err)
	}
	// The name can be reused between resolution and the GET. A Docker ID
	// must still resolve to the same UID, never merely the same name.
	identity := strings.TrimPrefix(nameOrID, "/")
	if d.UID == "" || d.Labels[types.LabelManagedBy] != types.LabelManagedByValue ||
		(identity != dockerName(*d) && !strings.HasPrefix(containerID(d.UID), identity)) {
		return errdefs.Conflict(errors.New("container identity changed during copy"))
	}
	if err := a.checkCopyStopped(ctx, d); err != nil {
		return err
	}
	files, err := readArchive(dir, archive)
	if err != nil || len(files) == 0 {
		return err
	}

	a.directRunMu.Lock()
	defer a.directRunMu.Unlock()

	// Build each new immutable Secret from the currently committed template.
	// The Deployment's resourceVersion is the commit point. A failed or
	// ambiguous update cannot change the files of an existing Pod or of a
	// successor container. Retain snapshots until owner garbage collection:
	// a Pod or ReplicaSet may still be using an earlier template.
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		current, err := a.client.AppsV1().Deployments(a.namespace).Get(ctx, name, metav1GetOptions())
		if err != nil {
			return err
		}
		if current.UID != d.UID || current.Labels[types.LabelManagedBy] != types.LabelManagedByValue || current.DeletionTimestamp != nil {
			return errdefs.Conflict(errors.New("container identity changed during copy"))
		}
		if err := a.checkCopyStopped(ctx, current); err != nil {
			return err
		}
		return a.commitCopiedFiles(ctx, current, files)
	})
}

func (a *KubernetesDockerAdapter) checkCopyStopped(ctx context.Context, d *appsv1.Deployment) error {
	started := replicasOf(d) > 0
	if runsAsPod(*d) {
		target := workloadContainerName(d.Name, d.Spec.Template.Spec.Containers)
		if target == "" {
			return errdefs.Conflict(errors.New("application container identity is ambiguous"))
		}
		pods, err := a.lifecyclePods(ctx, d)
		if err != nil {
			return fmt.Errorf("unable to list the pods of %q: %w", d.Name, err)
		}
		started = slices.ContainsFunc(pods.Items, func(p corev1.Pod) bool { return p.DeletionTimestamp == nil && !podEnded(p, target) })
	}
	if started {
		return errdefs.NotImplemented(errors.New("copying files into a started container is not supported by d2k: copy them before starting it"))
	}
	return nil
}

// copiedFile is a file of an archive, at its path in the container.
type copiedFile struct {
	target  string
	mode    int32
	content []byte
}

// key is the file's key in the Secret, which allows only [-._a-zA-Z0-9].
func (f copiedFile) key() string {
	sum := sha256.Sum256([]byte(f.target))
	return "file-" + hex.EncodeToString(sum[:8])
}

// readArchive reads the regular files of a tar archive, which may be
// gzip-compressed, as the Engine API allows. Directories are implied by the
// files' paths; other entries cannot be stored in a Secret.
func readArchive(dir string, archive io.Reader) ([]copiedFile, error) {
	// Bound both wire bytes and expanded tar bytes, including hidden PAX metadata.
	wire := &io.LimitedReader{R: archive, N: maxArchiveBytes + 1}
	r := bufio.NewReader(wire)
	if magic, _ := r.Peek(2); len(magic) == 2 && magic[0] == 0x1f && magic[1] == 0x8b {
		gz, err := gzip.NewReader(r)
		if err != nil {
			return nil, errdefs.InvalidParameter(fmt.Errorf("invalid archive: %w", err))
		}
		defer func() { _ = gz.Close() }()
		archive = gz
	} else {
		archive = r
	}

	if len(dir) > maxArchivePath {
		return nil, errArchiveTooLarge
	}
	expanded := &io.LimitedReader{R: archive, N: maxArchiveBytes + 1}
	dir = path.Clean("/" + dir)
	var files []copiedFile
	// The files are held in memory until they are stored: they are refused
	// as soon as they hold more than d2k can store, as they are read.
	total := 0
	tr := tar.NewReader(expanded)
	for entries := 0; ; entries++ {
		h, err := tr.Next()
		if wire.N == 0 || expanded.N == 0 {
			return nil, errArchiveTooLarge
		}
		if errors.Is(err, io.EOF) {
			return files, nil
		}
		if err != nil {
			return nil, errdefs.InvalidParameter(fmt.Errorf("invalid archive: %w", err))
		}
		if entries >= maxArchiveEntries || len(h.Name) > maxArchivePath {
			return nil, errArchiveTooLarge
		}
		target := path.Join(dir, h.Name)
		if len(target) > maxArchivePath {
			return nil, errArchiveTooLarge
		}
		if !strings.HasPrefix(path.Join(dir, h.Name, "x"), strings.TrimSuffix(dir, "/")+"/") {
			return nil, errdefs.InvalidParameter(fmt.Errorf("invalid archive: %q is outside %s", h.Name, dir))
		}
		switch h.Typeflag {
		case tar.TypeDir:
			continue
		case tar.TypeReg:
		default:
			return nil, errdefs.InvalidParameter(fmt.Errorf("%q is not a regular file: d2k copies regular files only", h.Name))
		}
		content, err := io.ReadAll(io.LimitReader(tr, int64(maxCopiedBytes-total+1)))
		if err != nil {
			return nil, errdefs.InvalidParameter(fmt.Errorf("invalid archive: %w", err))
		}
		if wire.N == 0 || expanded.N == 0 {
			return nil, errArchiveTooLarge
		}
		if total += len(content); total > maxCopiedBytes {
			return nil, errCopiedTooLarge
		}
		files = append(files, copiedFile{target: target, mode: int32(h.Mode & 0o777), content: content})
	}
}

// commitCopiedFiles stages a new immutable snapshot and CAS-updates the
// stopped Deployment. Never adopt a Secret owned by a different UID, even
// when its Deployment name is identical.
func (a *KubernetesDockerAdapter) commitCopiedFiles(ctx context.Context, d *appsv1.Deployment, files []copiedFile) error {
	secrets := a.client.CoreV1().Secrets(a.namespace)
	owner := metav1.OwnerReference{APIVersion: "apps/v1", Kind: "Deployment", Name: d.Name, UID: d.UID}
	pod := &d.Spec.Template.Spec
	if len(pod.Containers) != 1 {
		return errdefs.NotImplemented(errors.New("copying files requires exactly one container in the deployment template"))
	}
	var previous *corev1.Secret
	data := map[string][]byte{}
	for _, v := range pod.Volumes {
		if v.Name != copiedFilesVolume {
			continue
		}
		if v.Secret == nil {
			return errdefs.Conflict(errors.New("copied files volume is not a secret volume"))
		}
		var err error
		previous, err = secrets.Get(ctx, v.Secret.SecretName, metav1GetOptions())
		if err != nil {
			return err
		}
		if previous.Labels[types.LabelManagedBy] != types.LabelManagedByValue ||
			len(previous.OwnerReferences) != 1 || previous.OwnerReferences[0].APIVersion != owner.APIVersion ||
			previous.OwnerReferences[0].Kind != owner.Kind || previous.OwnerReferences[0].Name != owner.Name ||
			previous.OwnerReferences[0].UID != owner.UID || previous.DeletionTimestamp != nil {
			return errdefs.Conflict(errors.New("copied files secret is not owned by this container"))
		}
		maps.Copy(data, previous.Data)
	}
	for _, f := range files {
		for _, m := range pod.Containers[0].VolumeMounts {
			if m.MountPath == f.target && (m.Name != copiedFilesVolume || m.SubPath != f.key()) {
				return errdefs.Conflict(fmt.Errorf("copy target %q is already mounted", f.target))
			}
		}
		data[f.key()] = f.content
	}
	if len(data) > maxArchiveEntries {
		return errArchiveTooLarge
	}
	size := 0
	for _, v := range data {
		size += len(v)
	}
	if size > maxCopiedBytes {
		return errCopiedTooLarge
	}

	// No new snapshot for an identical upload to an immutable generation.
	if previous != nil && previous.Immutable != nil && *previous.Immutable && maps.EqualFunc(data, previous.Data, bytes.Equal) {
		candidate := pod.DeepCopy()
		mountCopiedFiles(candidate, previous.Name, files)
		if reflect.DeepEqual(candidate, pod) {
			return nil
		}
	}
	// Names carry no hash of secret contents and are not reused by successors.
	name := truncate(d.Name, 40) + "-files-" + rand.String(12)
	secret, err := secrets.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: a.namespace,
			Labels:          map[string]string{types.LabelManagedBy: types.LabelManagedByValue},
			OwnerReferences: []metav1.OwnerReference{owner},
		},
		Immutable: ptr(true),
		Data:      data,
	}, metav1.CreateOptions{})
	if err != nil {
		return err
	}
	// Detect direct-Pod starts that occurred while the snapshot was staged.
	if err := a.checkCopyStopped(ctx, d); err != nil {
		return err
	}
	mountCopiedFiles(pod, secret.Name, files)
	_, err = a.client.AppsV1().Deployments(a.namespace).Update(ctx, d, metav1.UpdateOptions{})
	if apierrors.IsConflict(err) {
		// A definitive CAS conflict means this update did not publish the
		// unique snapshot. Never delete on ambiguous transport errors.
		_ = secrets.Delete(ctx, secret.Name, metav1.DeleteOptions{
			Preconditions: &metav1.Preconditions{UID: &secret.UID, ResourceVersion: &secret.ResourceVersion},
		})
	}
	return err
}

// mountCopiedFiles mounts each file of the Secret read-only at its path.
func mountCopiedFiles(pod *corev1.PodSpec, secret string, files []copiedFile) {
	i := slices.IndexFunc(pod.Volumes, func(v corev1.Volume) bool { return v.Name == copiedFilesVolume })
	if i < 0 {
		pod.Volumes = append(pod.Volumes, corev1.Volume{Name: copiedFilesVolume, VolumeSource: corev1.VolumeSource{
			Secret: &corev1.SecretVolumeSource{SecretName: secret},
		}})
		i = len(pod.Volumes) - 1
	}
	source := pod.Volumes[i].Secret
	source.SecretName = secret
	c := &pod.Containers[0]
	for _, f := range files {
		mode := f.mode
		item := corev1.KeyToPath{Key: f.key(), Path: f.key(), Mode: &mode}
		if j := slices.IndexFunc(source.Items, func(k corev1.KeyToPath) bool { return k.Key == item.Key }); j >= 0 {
			source.Items[j] = item
		} else {
			source.Items = append(source.Items, item)
		}
		if !slices.ContainsFunc(c.VolumeMounts, func(m corev1.VolumeMount) bool { return m.MountPath == f.target }) {
			c.VolumeMounts = append(c.VolumeMounts, corev1.VolumeMount{Name: copiedFilesVolume, MountPath: f.target, SubPath: f.key(), ReadOnly: true})
		}
	}
}
