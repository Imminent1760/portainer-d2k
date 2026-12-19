// swarm.go contains the Kubernetes adapter methods that back the Swarm API surface.
//
// Each method is stubbed to compile and return sensible empty responses.
// Implementation follows in subsequent commits once the wiring is confirmed working.
//
// Identity model:
//   - Swarm cluster ID, manager node ID, and join tokens are derived once from the
//     Kubernetes cluster UID and stored in a ConfigMap named d2k-identity in the
//     configured namespace. This makes the identity stable across d2k restarts.
//
// Label model:
//   - All resources created via the Swarm surface carry:
//     d2k.portainer.io/swarm-managed-by = d2k
//     d2k.portainer.io/swarm-stack      = <stack name>    (when part of a stack)
//     d2k.portainer.io/swarm-service    = <service name>
//   - Swarm-format IDs are stored as annotations so inspect responses return
//     stable IDs that round-trip correctly through Docker CLI / toolchains.
package adapter

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/rs/zerolog/log"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/portainer/d2k/internal/errdefs"
	"github.com/portainer/d2k/internal/filters"
	"github.com/portainer/d2k/internal/types"
	"github.com/portainer/d2k/pkg/httputils"
)

// serviceSwarmID returns the Swarm ID of the service a Deployment runs: the
// one recorded when the service was created, or else one derived from the
// Deployment's UID.
func serviceSwarmID(d appsv1.Deployment) string {
	if id := d.Annotations[types.AnnotationSwarmServiceID]; id != "" {
		return id
	}
	return swarmID(string(d.UID))
}

// swarmID converts a Kubernetes UID (UUID format) into a Swarm-style ID:
// 25 uppercase alphanumeric characters, matching the format Docker Swarm uses.
// The conversion is deterministic - the same UID always produces the same swarm ID.
func swarmID(uid string) string {
	// Strip hyphens from UUID, uppercase, truncate/pad to 25 chars.
	s := strings.ToUpper(strings.ReplaceAll(uid, "-", ""))
	if len(s) > 25 {
		s = s[:25]
	}
	for len(s) < 25 {
		s += "0"
	}
	return s
}

// SwarmIdentity returns the stable Swarm cluster identity, creating it from the
// cluster UID if it does not yet exist in the d2k-identity ConfigMap.
func (a *KubernetesDockerAdapter) SwarmIdentity(ctx context.Context) (map[string]any, error) {
	cm, err := a.client.CoreV1().ConfigMaps(a.namespace).Get(ctx, types.ConfigMapSwarmIdentity, metav1.GetOptions{})
	if err == nil {
		// ConfigMap exists - deserialise and return.
		var identity map[string]any
		if raw, ok := cm.Data["identity"]; ok {
			if jsonErr := json.Unmarshal([]byte(raw), &identity); jsonErr == nil {
				return identity, nil
			}
		}
	}

	// Derive identity from the d2k namespace UID, which is stable for the
	// lifetime of the namespace and requires no permissions outside our scope.
	ns, err := a.client.CoreV1().Namespaces().Get(ctx, a.namespace, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("unable to read namespace %q for cluster UID: %w", a.namespace, err)
	}

	clusterUID := string(ns.UID)
	swarmClusterID := swarmID(clusterUID)
	// Manager node ID is derived from cluster UID with a salt so it differs from
	// the cluster ID itself.
	managerNodeID := swarmID(strings.ToUpper(clusterUID) + "MGR")

	identity := map[string]any{
		"ID":        swarmClusterID,
		"NodeID":    managerNodeID,
		"Version":   map[string]any{"Index": uint64(1)},
		"CreatedAt": "2024-01-01T00:00:00.000000000Z",
		"UpdatedAt": "2024-01-01T00:00:00.000000000Z",
		"Spec": map[string]any{
			"Name":             "d2k",
			"Labels":           map[string]string{},
			"Orchestration":    map[string]any{"TaskHistoryRetentionLimit": 5},
			"Raft":             map[string]any{"SnapshotInterval": 10000, "HeartbeatTick": 1, "ElectionTick": 10},
			"Dispatcher":       map[string]any{"HeartbeatPeriod": 5000000000},
			"CAConfig":         map[string]any{},
			"TaskDefaults":     map[string]any{},
			"EncryptionConfig": map[string]any{"AutoLockManagers": false},
		},
		"TLSInfo": map[string]any{
			"TrustRoot":           "",
			"CertIssuerSubject":   "",
			"CertIssuerPublicKey": "",
		},
		"RootRotationInProgress": false,
		"DefaultAddrPool":        []string{"10.0.0.0/8"},
		"SubnetSize":             24,
		"DataPathPort":           4789,
		"JoinTokens": map[string]string{
			"Worker":  "SWMTKN-1-" + swarmClusterID + "-worker",
			"Manager": "SWMTKN-1-" + swarmClusterID + "-manager",
		},
	}

	// Persist to ConfigMap so identity is stable across restarts.
	raw, _ := json.Marshal(identity)
	newCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      types.ConfigMapSwarmIdentity,
			Namespace: a.namespace,
			Labels: map[string]string{
				types.LabelManagedBy:      types.LabelManagedByValue,
				types.LabelSwarmManagedBy: types.LabelSwarmManagedByValue,
			},
		},
		Data: map[string]string{"identity": string(raw)},
	}
	// Best-effort create - if it races with another instance, that's fine.
	_, _ = a.client.CoreV1().ConfigMaps(a.namespace).Create(ctx, newCM, metav1.CreateOptions{})

	return identity, nil
}

// SwarmListNodes lists Kubernetes nodes translated to the Swarm node shape.
func (a *KubernetesDockerAdapter) SwarmListNodes(ctx context.Context) ([]map[string]any, error) {
	nodeList, err := a.client.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("unable to list nodes: %w", err)
	}

	result := make([]map[string]any, 0, len(nodeList.Items))
	for _, n := range nodeList.Items {
		result = append(result, kubeNodeToSwarm(n, a.apiServerHost))
	}
	return result, nil
}

// SwarmInspectNode returns a single Kubernetes node as a Swarm node.
// id may be the Swarm-format ID (25-char uppercase, derived from UID) or
// the Kubernetes node name. We always list and check both - the Docker CLI
// passes the swarm ID from node ls back into node inspect, so a direct Get
// by name would fail for that case.
func (a *KubernetesDockerAdapter) SwarmInspectNode(ctx context.Context, id string) (map[string]any, error) {
	nodeList, err := a.client.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("unable to list nodes: %w", err)
	}
	for _, n := range nodeList.Items {
		if n.Name == id || swarmID(string(n.UID)) == id {
			return kubeNodeToSwarm(n, a.apiServerHost), nil
		}
	}
	return nil, errdefs.NotFound(fmt.Errorf("node %q not found", id))
}

// SwarmUpdateNode handles node availability changes (drain / active / pause).
func (a *KubernetesDockerAdapter) SwarmUpdateNode(ctx context.Context, id string, body io.Reader) error {
	var req struct {
		Availability string `json:"Availability"`
	}
	if err := httputils.DecodeJSON(body, &req); err != nil {
		return errdefs.InvalidParameter(fmt.Errorf("invalid node update request: %w", err))
	}

	// Resolve by name first, then by swarm ID derived from UID.
	node, err := a.client.CoreV1().Nodes().Get(ctx, id, metav1.GetOptions{})
	if err != nil {
		nodeList, listErr := a.client.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
		if listErr != nil {
			return errdefs.NotFound(fmt.Errorf("node %q not found", id))
		}
		for _, n := range nodeList.Items {
			if swarmID(string(n.UID)) == id {
				node = &n
				break
			}
		}
		if node == nil {
			return errdefs.NotFound(fmt.Errorf("node %q not found", id))
		}
	}

	switch strings.ToLower(req.Availability) {
	case "drain":
		node.Spec.Unschedulable = true
		// TODO: also evict existing pods (kubectl drain semantics)
	case "active":
		node.Spec.Unschedulable = false
	case "pause":
		node.Spec.Unschedulable = true
	}

	_, err = a.client.CoreV1().Nodes().Update(ctx, node, metav1.UpdateOptions{})
	return err
}

// swarmServiceSpec is the subset of the Docker Swarm ServiceSpec that d2k translates.
// Only fields that map cleanly to Kubernetes primitives are handled; the rest are
// silently ignored to maintain wire compatibility with existing toolchains.
type swarmNetworkAttachment struct {
	Target  string   `json:"Target"`
	Aliases []string `json:"Aliases"`
}

type swarmServiceSpec struct {
	Networks []swarmNetworkAttachment `json:"Networks"`
	Name     string                   `json:"Name"`
	Labels   map[string]string        `json:"Labels"`

	TaskTemplate struct {
		Networks      []swarmNetworkAttachment `json:"Networks"`
		ContainerSpec struct {
			Image   string   `json:"Image"`
			Command []string `json:"Command"`
			Args    []string `json:"Args"`
			Env     []string `json:"Env"`
			Dir     string   `json:"Dir"`
			User    string   `json:"User"`

			Healthcheck *container.HealthConfig `json:"Healthcheck"`
			// Secrets injected as volume mounts at /run/secrets/<target>
			Secrets []struct {
				File struct {
					Name string `json:"Name"`
					UID  string `json:"UID"`
					GID  string `json:"GID"`
					Mode int    `json:"Mode"`
				} `json:"File"`
				SecretID   string `json:"SecretID"`
				SecretName string `json:"SecretName"`
			} `json:"Secrets"`
			// Configs injected as volume mounts
			Configs []struct {
				File struct {
					Name string `json:"Name"`
					UID  string `json:"UID"`
					GID  string `json:"GID"`
					Mode int    `json:"Mode"`
				} `json:"File"`
				ConfigID   string `json:"ConfigID"`
				ConfigName string `json:"ConfigName"`
			} `json:"Configs"`
			// Mounts: volume, bind, and tmpfs mounts from the compose volumes: key.
			Mounts []struct {
				Type        string `json:"Type"`   // volume | bind | tmpfs
				Source      string `json:"Source"` // volume name or host path
				Target      string `json:"Target"` // container path
				ReadOnly    bool   `json:"ReadOnly"`
				BindOptions *struct {
					Propagation string `json:"Propagation"`
				} `json:"BindOptions"`
				VolumeOptions *struct {
					NoCopy bool              `json:"NoCopy"`
					Labels map[string]string `json:"Labels"`
				} `json:"VolumeOptions"`
			} `json:"Mounts"`
		} `json:"ContainerSpec"`
		Resources struct {
			Limits struct {
				NanoCPUs    int64 `json:"NanoCPUs"`
				MemoryBytes int64 `json:"MemoryBytes"`
			} `json:"Limits"`
			Reservations struct {
				NanoCPUs    int64 `json:"NanoCPUs"`
				MemoryBytes int64 `json:"MemoryBytes"`
			} `json:"Reservations"`
		} `json:"Resources"`
		RestartPolicy *struct {
			Condition   string `json:"Condition"` // none | on-failure | any
			Delay       *int64 `json:"Delay"`
			MaxAttempts int64  `json:"MaxAttempts"`
			Window      int64  `json:"Window"`
		} `json:"RestartPolicy"`
		Placement struct {
			Constraints []string `json:"Constraints"` // e.g. "node.role == worker"
		} `json:"Placement"`
	} `json:"TaskTemplate"`

	Mode struct {
		Replicated *struct {
			Replicas int64 `json:"Replicas"`
		} `json:"Replicated"`
		Global *struct{} `json:"Global"` // maps to DaemonSet - not supported, warn
	} `json:"Mode"`

	UpdateConfig struct {
		Parallelism int64  `json:"Parallelism"`
		Order       string `json:"Order"` // stop-first | start-first
	} `json:"UpdateConfig"`

	EndpointSpec struct {
		Mode  string `json:"Mode"` // vip | dnsrr
		Ports []struct {
			Protocol      string `json:"Protocol"`
			TargetPort    int    `json:"TargetPort"`
			PublishedPort int    `json:"PublishedPort"`
			PublishMode   string `json:"PublishMode"` // ingress | host
		} `json:"Ports"`
	} `json:"EndpointSpec"`
}

// SwarmCreateService translates a Swarm ServiceSpec into a Kubernetes Deployment
// plus a LoadBalancer Service if ports are published.
func (a *KubernetesDockerAdapter) SwarmCreateService(ctx context.Context, body io.Reader) (map[string]any, error) {
	var spec swarmServiceSpec
	if err := httputils.DecodeJSON(body, &spec); err != nil {
		return nil, errdefs.InvalidParameter(fmt.Errorf("invalid service spec: %w", err))
	}
	defer a.lockIsolation()()
	a.workloadMu.Lock()
	defer a.workloadMu.Unlock()
	if err := a.reconcileIsolationLocked(ctx); err != nil {
		return nil, err
	}

	name := sanitiseResourceName(spec.Name)
	if name == "" {
		return nil, errdefs.InvalidParameter(fmt.Errorf("service Name is required"))
	}
	// A renamed standalone container can reserve this Docker-visible name
	// without occupying the service's Kubernetes Deployment name.
	deployments, err := a.client.AppsV1().Deployments(a.namespace).List(ctx, metav1ListOptions())
	if err != nil {
		return nil, fmt.Errorf("unable to list deployments: %w", err)
	}
	for _, existing := range deployments.Items {
		if dockerName(existing) == name && (existing.Name != name || existing.Labels[types.LabelSwarmManagedBy] != types.LabelSwarmManagedByValue) {
			return nil, errdefs.Conflict(fmt.Errorf("name %q conflicts with an existing container", spec.Name))
		}
	}

	var warnings []string

	cs := spec.TaskTemplate.ContainerSpec
	if err := validateDockerHealthConfig(cs.Healthcheck); err != nil {
		return nil, err
	}
	if err := validateSwarmServiceSpec(spec); err != nil {
		return nil, err
	}
	probe, healthWarnings := healthProbe(cs.Healthcheck)
	warnings = append(warnings, healthWarnings...)

	// --- replicas ---
	replicas := int32(1)
	if spec.Mode.Global != nil {
		// Global mode = DaemonSet. We don't translate DaemonSets - warn and
		// treat as replicated with 1 replica so the service still comes up.
		warnings = append(warnings, "global mode is not supported; deploying as replicated with one replica")
	} else if spec.Mode.Replicated != nil {
		replicas = int32(spec.Mode.Replicated.Replicas)
	}

	// --- env ---
	var envVars []corev1.EnvVar
	for _, e := range cs.Env {
		parts := strings.SplitN(e, "=", 2)
		if len(parts) == 2 {
			envVars = append(envVars, corev1.EnvVar{Name: parts[0], Value: parts[1]})
		}
	}

	// --- resource limits/requests ---
	// Build from whatever the service spec provided first.
	resourceReqs := corev1.ResourceRequirements{}
	if spec.TaskTemplate.Resources.Limits.MemoryBytes > 0 || spec.TaskTemplate.Resources.Limits.NanoCPUs > 0 {
		limits := corev1.ResourceList{}
		if spec.TaskTemplate.Resources.Limits.MemoryBytes > 0 {
			limits[corev1.ResourceMemory] = *resource.NewQuantity(spec.TaskTemplate.Resources.Limits.MemoryBytes, resource.BinarySI)
		}
		if spec.TaskTemplate.Resources.Limits.NanoCPUs > 0 {
			limits[corev1.ResourceCPU] = *resource.NewMilliQuantity(spec.TaskTemplate.Resources.Limits.NanoCPUs/1e6, resource.DecimalSI)
		}
		resourceReqs.Limits = limits
	}
	if spec.TaskTemplate.Resources.Reservations.MemoryBytes > 0 || spec.TaskTemplate.Resources.Reservations.NanoCPUs > 0 {
		requests := corev1.ResourceList{}
		if spec.TaskTemplate.Resources.Reservations.MemoryBytes > 0 {
			requests[corev1.ResourceMemory] = *resource.NewQuantity(spec.TaskTemplate.Resources.Reservations.MemoryBytes, resource.BinarySI)
		}
		if spec.TaskTemplate.Resources.Reservations.NanoCPUs > 0 {
			requests[corev1.ResourceCPU] = *resource.NewMilliQuantity(spec.TaskTemplate.Resources.Reservations.NanoCPUs/1e6, resource.DecimalSI)
		}
		resourceReqs.Requests = requests
	}

	// --- quota-aware request injection ---
	// If the namespace has a ResourceQuota that requires requests.cpu or
	// requests.memory, any pod without those fields will be rejected 403 Forbidden.
	// Docker has no concept of ResourceQuotas so the caller has no way to know they
	// need --reserve-cpu / --reserve-memory. Inspect active quotas and inject the
	// minimum required values when the service spec didn't provide them.
	var quotaErr error
	resourceReqs, quotaErr = a.injectQuotaDefaults(ctx, resourceReqs)
	if quotaErr != nil {
		return nil, quotaErr
	}

	// --- restart policy ---
	// Kubernetes Deployments only support RestartPolicy "Always" on pod templates.
	// "OnFailure" and "Never" are only valid on Jobs/CronJobs. Map all Swarm
	// restart conditions to "Always" — for long-running services (including
	// Jenkins agents) this is the correct behaviour regardless of Swarm condition.
	restartPolicy := corev1.RestartPolicyAlways

	// --- placement constraints -> nodeSelector + nodeAffinity ---
	// Swarm constraint format: "node.role == worker", "node.hostname == mynode",
	// "node.labels.foo == bar". We translate each to the closest Kubernetes
	// equivalent. node.role==worker is special: worker nodes in Kubernetes have
	// no affirmative label, so we use a NotIn affinity on control-plane instead
	// of a nodeSelector that would silently match nothing.
	nodeSelector := map[string]string{}
	var workerAffinity bool
	for _, c := range spec.TaskTemplate.Placement.Constraints {
		c = strings.TrimSpace(c)
		parts := strings.SplitN(c, "==", 2)
		if len(parts) != 2 {
			continue
		}
		lhs := strings.TrimSpace(parts[0])
		rhs := strings.TrimSpace(parts[1])
		switch {
		case lhs == "node.role":
			switch rhs {
			case "worker":
				// Workers have no affirmative label in Kubernetes — use affinity
				// to exclude control-plane nodes instead.
				workerAffinity = true
			case "manager":
				nodeSelector["node-role.kubernetes.io/control-plane"] = ""
			}
		case lhs == "node.hostname":
			// Map directly to the well-known Kubernetes hostname label.
			nodeSelector["kubernetes.io/hostname"] = rhs
		case strings.HasPrefix(lhs, "node.labels."):
			// Pass user node labels through directly.
			key := strings.TrimPrefix(lhs, "node.labels.")
			nodeSelector[key] = rhs
		}
	}

	// Build NodeAffinity for worker constraint (NotIn control-plane).
	var nodeAffinity *corev1.NodeAffinity
	if workerAffinity {
		nodeAffinity = &corev1.NodeAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
				NodeSelectorTerms: []corev1.NodeSelectorTerm{
					{
						MatchExpressions: []corev1.NodeSelectorRequirement{
							{
								Key:      "node-role.kubernetes.io/control-plane",
								Operator: corev1.NodeSelectorOpDoesNotExist,
							},
						},
					},
				},
			},
		}
	}

	// --- secrets as volume mounts at /run/secrets/<name> ---
	var volumes []corev1.Volume
	var volumeMounts []corev1.VolumeMount
	for _, s := range cs.Secrets {
		// The secret was stored under the sanitised name (underscores → hyphens).
		// Use the same sanitisation here so the volume reference matches.
		k8sSecretName := sanitiseResourceName(s.SecretName)
		// Only Swarm secrets are mountable; any other Secret in the namespace
		// (e.g. d2k's own TLS key) must stay out of reach of the Docker API.
		existing, err := a.client.CoreV1().Secrets(a.namespace).Get(ctx, k8sSecretName, metav1.GetOptions{})
		if err != nil && !errors.IsNotFound(err) {
			return nil, fmt.Errorf("unable to get secret %q: %w", s.SecretName, err)
		}
		if err != nil || !swarmUserObject(existing.ObjectMeta) || swarmObjectName(existing.ObjectMeta) != s.SecretName || (s.SecretID != "" && s.SecretID != swarmID(string(existing.UID))) {
			return nil, errdefs.InvalidParameter(fmt.Errorf("secret not found: %s", s.SecretName))
		}
		targetName := s.File.Name
		if targetName == "" {
			targetName = s.SecretName // keep original as the mount filename
		}
		volumes = append(volumes, corev1.Volume{
			Name: "secret-" + k8sSecretName,
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{
					SecretName: k8sSecretName,
					Items: []corev1.KeyToPath{
						{Key: k8sSecretName, Path: targetName},
					},
				},
			},
		})
		volumeMounts = append(volumeMounts, corev1.VolumeMount{
			Name:      "secret-" + k8sSecretName,
			MountPath: "/run/secrets/" + targetName,
			SubPath:   targetName,
			ReadOnly:  true,
		})
	}

	// --- configs as volume mounts ---
	for _, c := range cs.Configs {
		k8sConfigName := sanitiseResourceName(c.ConfigName)
		existing, err := a.client.CoreV1().ConfigMaps(a.namespace).Get(ctx, k8sConfigName, metav1.GetOptions{})
		if err != nil && !errors.IsNotFound(err) {
			return nil, fmt.Errorf("unable to get config %q: %w", c.ConfigName, err)
		}
		if err != nil || !swarmUserObject(existing.ObjectMeta) || swarmObjectName(existing.ObjectMeta) != c.ConfigName || (c.ConfigID != "" && c.ConfigID != swarmID(string(existing.UID))) {
			return nil, errdefs.InvalidParameter(fmt.Errorf("config not found: %s", c.ConfigName))
		}
		targetName := c.File.Name
		if targetName == "" {
			targetName = c.ConfigName // keep original as the mount filename
		}
		volumes = append(volumes, corev1.Volume{
			Name: "config-" + k8sConfigName,
			VolumeSource: corev1.VolumeSource{
				ConfigMap: &corev1.ConfigMapVolumeSource{
					LocalObjectReference: corev1.LocalObjectReference{Name: k8sConfigName},
					Items: []corev1.KeyToPath{
						{Key: k8sConfigName, Path: targetName},
					},
				},
			},
		})
		// Ensure mount path is absolute without double-slash if targetName already has a leading slash.
		configMountPath := "/" + strings.TrimPrefix(targetName, "/")
		volumeMounts = append(volumeMounts, corev1.VolumeMount{
			Name:      "config-" + k8sConfigName,
			MountPath: configMountPath,
			SubPath:   targetName,
			ReadOnly:  true,
		})
	}

	// --- Mounts: volume, bind, tmpfs ---
	// Swarm sends compose volumes: entries as Mounts in the service spec.
	// We translate each type to the closest Kubernetes equivalent:
	//   volume  -> PVC (must already exist from the stack deploy volume create step)
	//   bind    -> hostPath
	//   tmpfs   -> emptyDir with medium=Memory
	for _, m := range cs.Mounts {
		mountName := sanitiseResourceName(m.Source)
		if mountName == "" {
			mountName = sanitiseResourceName(strings.TrimPrefix(m.Target, "/"))
		}
		// Ensure volume name is unique if source is empty (e.g. anonymous tmpfs).
		if mountName == "" {
			mountName = fmt.Sprintf("mount-%d", len(volumes))
		}

		switch strings.ToLower(m.Type) {
		case "volume", "":
			if m.Source == "" {
				volumes = append(volumes, corev1.Volume{
					Name:         mountName,
					VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
				})
			} else {
				pvcName := sanitiseResourceName(m.Source)
				// Create a fallback PVC if it doesn't exist yet.
				existing, pvcErr := a.client.CoreV1().PersistentVolumeClaims(a.namespace).Get(ctx, pvcName, metav1.GetOptions{})
				if pvcErr == nil {
					// Names that differ only by case, _ or - share a PVC
					// name: don't mount another volume's.
					if _, err := a.InspectVolume(ctx, m.Source); errdefs.IsNotFound(err) {
						return nil, volumeNameConflict(m.Source, *existing)
					}
				} else {
					if errors.IsNotFound(pvcErr) {
						qty := resource.MustParse("1Gi")
						pvcLabels := map[string]string{
							types.LabelManagedBy:      types.LabelManagedByValue,
							types.LabelSwarmManagedBy: types.LabelSwarmManagedByValue,
						}
						pvcSpec := corev1.PersistentVolumeClaimSpec{
							Resources: corev1.VolumeResourceRequirements{
								Requests: corev1.ResourceList{corev1.ResourceStorage: qty},
							},
						}
						// If an NFS StorageClass is available, use it with RWX access.
						// This handles docker stack deploy which never calls POST /volumes/create.
						if nfsSC, hasNFS := a.anyNFSStorageClass(); hasNFS {
							log.Info().Str("context", "KubernetesAdapter").Any("pvc", pvcName).Any("storage_class", nfsSC).Any("service", name).Msg("Creating NFS PVC for volume mount via stack deploy")
							pvcSpec.AccessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany}
							pvcSpec.StorageClassName = &nfsSC
						} else {
							log.Warn().Str("context", "KubernetesAdapter").Any("pvc", pvcName).Any("service", name).Msg("PVC not found for volume mount; creating fallback PVC")
							pvcSpec.AccessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}
						}
						fallbackPVC := &corev1.PersistentVolumeClaim{
							ObjectMeta: metav1.ObjectMeta{
								Name:        pvcName,
								Namespace:   a.namespace,
								Labels:      pvcLabels,
								Annotations: map[string]string{types.AnnotationDockerName: m.Source},
							},
							Spec: pvcSpec,
						}
						if _, createErr := a.client.CoreV1().PersistentVolumeClaims(a.namespace).Create(ctx, fallbackPVC, metav1.CreateOptions{}); createErr != nil && !errors.IsAlreadyExists(createErr) {
							warnings = append(warnings, fmt.Sprintf("d2k: unable to create PVC for volume %q: %s", pvcName, createErr))
						}
					}
				}
				volumes = append(volumes, corev1.Volume{
					Name: mountName,
					VolumeSource: corev1.VolumeSource{
						PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
							ClaimName: pvcName,
							ReadOnly:  m.ReadOnly,
						},
					},
				})
			}
		case "bind":
			volumes = append(volumes, corev1.Volume{
				Name: mountName,
				VolumeSource: corev1.VolumeSource{
					HostPath: &corev1.HostPathVolumeSource{Path: m.Source},
				},
			})
		case "tmpfs":
			volumes = append(volumes, corev1.Volume{
				Name:         mountName,
				VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory}},
			})
		default:
			// Unknown type — skip rather than fail the whole deploy.
			log.Warn().Str("context", "KubernetesAdapter").Any("type", m.Type).Any("source", m.Source).Any("target", m.Target).Msg("Unsupported mount type; skipping")
			continue
		}

		volumeMounts = append(volumeMounts, corev1.VolumeMount{
			Name:      mountName,
			MountPath: m.Target,
			ReadOnly:  m.ReadOnly,
		})
	}

	// --- update strategy ---
	updateStrategy := appsv1.DeploymentStrategy{
		Type: appsv1.RollingUpdateDeploymentStrategyType,
		RollingUpdate: &appsv1.RollingUpdateDeployment{
			MaxUnavailable: intstrPtr(intstr.FromInt(0)),
			MaxSurge:       intstrPtr(intstr.FromInt(1)),
		},
	}
	if spec.UpdateConfig.Order == "stop-first" {
		updateStrategy.RollingUpdate = &appsv1.RollingUpdateDeployment{
			MaxUnavailable: intstrPtr(intstr.FromInt(1)),
			MaxSurge:       intstrPtr(intstr.FromInt(0)),
		}
	}
	if spec.UpdateConfig.Parallelism > 0 {
		p := int(spec.UpdateConfig.Parallelism)
		updateStrategy.RollingUpdate.MaxSurge = intstrPtr(intstr.FromInt(p))
	}

	// --- labels ---
	baseLabels := map[string]string{
		types.LabelManagedBy:      types.LabelManagedByValue,
		types.LabelSwarmManagedBy: types.LabelSwarmManagedByValue,
		types.LabelSwarmService:   name,
		"app":                     name,
	}
	if stack, ok := spec.Labels["com.docker.stack.namespace"]; ok {
		baseLabels[types.LabelSwarmStack] = stack
	}
	addDockerLabels(baseLabels, spec.Labels)

	// --- detect dnsrr / host-port mode ---
	// Triggered by either:
	//   EndpointSpec.Mode == "dnsrr"
	//   Any port with PublishMode == "host"
	// In this mode pods expose ports directly on the node via hostPort, and
	// the service endpoint returns the individual node IPs rather than a VIP.
	// No LoadBalancer Service is created — an external LB targets node IPs directly.
	isDNSRR := spec.EndpointSpec.Mode == "dnsrr"
	if !isDNSRR {
		for _, p := range spec.EndpointSpec.Ports {
			if strings.ToLower(p.PublishMode) == "host" {
				isDNSRR = true
				break
			}
		}
	}

	// Build hostPort container ports for dnsrr/host-port mode.
	var hostPorts []corev1.ContainerPort
	if isDNSRR && len(spec.EndpointSpec.Ports) > 0 {
		for _, p := range spec.EndpointSpec.Ports {
			if p.PublishedPort == 0 {
				continue
			}
			proto := corev1.ProtocolTCP
			if strings.ToUpper(p.Protocol) == "UDP" {
				proto = corev1.ProtocolUDP
			}
			hostPorts = append(hostPorts, corev1.ContainerPort{
				ContainerPort: int32(p.TargetPort),
				HostPort:      int32(p.PublishedPort),
				Protocol:      proto,
			})
		}
	}

	// --- command / args ---
	// Swarm Command = entrypoint override, Args = cmd override.
	var cmd, args []string
	if len(cs.Command) > 0 {
		cmd = cs.Command
	}
	if len(cs.Args) > 0 {
		args = cs.Args
	}

	deploymentAnnotations := map[string]string{
		types.AnnotationImageRef:               cs.Image,
		"d2k.portainer.io/swarm-original-name": spec.Name,
	}
	if isDNSRR {
		deploymentAnnotations[types.AnnotationEndpointMode] = "dnsrr"
	}

	deployment := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Namespace:   a.namespace,
			Labels:      baseLabels,
			Annotations: deploymentAnnotations,
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{"app": name},
			},
			Strategy: updateStrategy,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{
						"app":                     name,
						types.LabelManagedBy:      types.LabelManagedByValue,
						types.LabelSwarmManagedBy: types.LabelSwarmManagedByValue,
						types.LabelSwarmService:   name,
					},
				},
				Spec: corev1.PodSpec{
					RestartPolicy:   restartPolicy,
					NodeSelector:    nodeSelector,
					SecurityContext: &corev1.PodSecurityContext{SeccompProfile: runtimeDefaultSeccomp()},
					Affinity: func() *corev1.Affinity {
						if nodeAffinity == nil {
							return nil
						}
						return &corev1.Affinity{NodeAffinity: nodeAffinity}
					}(),
					Volumes: volumes,
					Containers: []corev1.Container{
						{
							Name:            name,
							Image:           cs.Image,
							Command:         cmd,
							Args:            args,
							Env:             envVars,
							Resources:       resourceReqs,
							VolumeMounts:    volumeMounts,
							Ports:           hostPorts,
							ImagePullPolicy: corev1.PullAlways,
							ReadinessProbe:  probe,
						},
					},
				},
			},
		},
	}

	// Stack label on pod template too, if present.
	if stack, ok := baseLabels[types.LabelSwarmStack]; ok {
		deployment.Spec.Template.Labels[types.LabelSwarmStack] = stack
	}

	if err := storeDockerHealthConfig(deployment.Annotations, cs.Healthcheck); err != nil {
		return nil, err
	}
	if err := a.configureSwarmHealth(deployment, spec); err != nil {
		return nil, err
	}
	if a.isolation != nil {
		if isDNSRR {
			return nil, errdefs.InvalidParameter(fmt.Errorf("dnsrr and host publication cannot be isolated"))
		}
		ports, err := swarmIsolationPorts(spec)
		if err != nil {
			return nil, err
		}
		if err := a.prepareIsolationDeployment(ctx, deployment, swarmNetworkRefs(spec), true, ports); err != nil {
			return nil, err
		}
	}
	admissionWarnings, err := a.checkAdmission(ctx, name, deployment.Spec.Template)
	if err != nil {
		return nil, err
	}
	warnings = append(warnings, admissionWarnings...)

	if err := a.checkIsolationLease(ctx); err != nil {
		return nil, err
	}
	redeploy := false
	created, err := a.client.AppsV1().Deployments(a.namespace).Create(ctx, deployment, metav1.CreateOptions{})
	if err != nil {
		if errors.IsAlreadyExists(err) {
			// docker stack deploy is idempotent — if the deployment already exists,
			// update it in place rather than failing. This matches real Swarm
			// behaviour where re-deploying a stack updates existing services.
			existing, getErr := a.client.AppsV1().Deployments(a.namespace).Get(ctx, name, metav1.GetOptions{})
			if getErr != nil {
				return nil, fmt.Errorf("service %q already exists and could not be retrieved: %w", name, getErr)
			}
			// Only a Swarm service may be updated in place; never overwrite a
			// standalone container or a workload d2k does not manage.
			if existing.UID == "" || existing.DeletionTimestamp != nil || existing.Labels[types.LabelManagedBy] != types.LabelManagedByValue || existing.Labels[types.LabelSwarmManagedBy] != types.LabelSwarmManagedByValue {
				return nil, errdefs.Conflict(fmt.Errorf("name %q conflicts with an existing object", spec.Name))
			}
			if raw := existing.Annotations["d2k.portainer.io/swarm-original-name"]; raw != "" && raw != spec.Name {
				return nil, errdefs.Conflict(fmt.Errorf("service name collides with an existing service"))
			}
			if existing.Labels[types.LabelSwarmStack] != deployment.Labels[types.LabelSwarmStack] {
				return nil, errdefs.Conflict(fmt.Errorf("service belongs to a different stack"))
			}
			if (existing.Annotations[types.AnnotationEndpointMode] == "dnsrr") != isDNSRR {
				return nil, errdefs.Conflict(fmt.Errorf("changing endpoint mode requires service recreation"))
			}
			if a.isolation != nil {
				if existing.Labels[isolationMemberLabel] == "" {
					return nil, errdefs.Conflict(fmt.Errorf("existing service must be migrated before redeployment"))
				}
				if existing.Annotations[isolationPublishedAnnotation] != deployment.Annotations[isolationPublishedAnnotation] {
					return nil, errdefs.Conflict(fmt.Errorf("changing published ports requires service recreation in isolation mode"))
				}
				deployment.Labels[isolationMemberLabel] = existing.Labels[isolationMemberLabel]
				deployment.Spec.Template.Labels[isolationMemberLabel] = existing.Labels[isolationMemberLabel]
			}
			deployment.UID = existing.UID
			deployment.ResourceVersion = existing.ResourceVersion
			// Preserve the stable swarm service ID annotation from the existing deployment.
			if existing.Annotations[types.AnnotationSwarmServiceID] != "" {
				deployment.Annotations[types.AnnotationSwarmServiceID] = existing.Annotations[types.AnnotationSwarmServiceID]
			}
			if err := a.verifySwarmRedeployServices(ctx, existing, a.desiredSwarmServices(spec, deployment, isDNSRR)); err != nil {
				return nil, err
			}
			if a.isolation != nil {
				remaining, err := strictIsolationMembership(*deployment)
				if err != nil {
					return nil, err
				}
				if err := a.revokeIsolationMembership(ctx, *existing, remaining); err != nil {
					return nil, err
				}
			}
			if err := a.checkIsolationLease(ctx); err != nil {
				return nil, err
			}
			updated, updateErr := a.client.AppsV1().Deployments(a.namespace).Update(ctx, deployment, metav1.UpdateOptions{})
			if updateErr != nil {
				return nil, fmt.Errorf("unable to update existing service %q: %w", name, updateErr)
			}
			created = updated
			redeploy = true
		} else {
			if errors.IsForbidden(err) {
				// Surface quota / RBAC rejections directly so the Docker CLI sees the
				// reason rather than hanging in the "preparing" task loop indefinitely.
				return nil, fmt.Errorf("deployment rejected by Kubernetes: %w", err)
			}
			return nil, fmt.Errorf("unable to create deployment for service %q: %w", name, err)
		}
	}

	// Existing annotation IDs remain stable; new IDs derive from the UID.
	serviceID := serviceSwarmID(*created)

	if err := a.ensureSwarmServices(ctx, created, a.desiredSwarmServices(spec, created, isDNSRR), !redeploy); err != nil {
		if !redeploy {
			// Preserve the original create rollback contract. Never delete a
			// replacement or an independently updated Deployment.
			if cleanupErr := a.client.AppsV1().Deployments(a.namespace).Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &created.UID, ResourceVersion: &created.ResourceVersion}}); cleanupErr != nil && !errors.IsNotFound(cleanupErr) {
				return nil, fmt.Errorf("service endpoint creation failed: %w; rollback failed: %v", err, cleanupErr)
			}
		}
		return nil, err
	}

	if err := a.reconcileIsolationLocked(ctx); err != nil {
		return nil, err
	}
	return map[string]any{
		"ID":       serviceID,
		"Warnings": warnings,
	}, nil
}

// desiredSwarmServices translates the endpoint once for initial creation,
// compatibility checks and recovery of missing owned Services on redeploy.
func (a *KubernetesDockerAdapter) desiredSwarmServices(spec swarmServiceSpec, d *appsv1.Deployment, isDNSRR bool) []*corev1.Service {
	name := d.Name
	// --- Kubernetes Services ---
	// Always create a ClusterIP Service so the service name resolves via
	// Kubernetes DNS within the namespace. This is what makes Docker short-name
	// DNS (e.g. "redis", "postgres") work between containers in a stack —
	// Kubernetes DNS resolves <service-name> to the ClusterIP from any pod in
	// the same namespace without needing a FQDN.
	// If ports are also published, a LoadBalancer Service is created separately
	// for external access (using a -lb suffix to avoid name collision).
	// Build ClusterIP ports from whichever port spec is available.
	// If no ports are declared at all we still create a headless-style ClusterIP
	// with no ports — enough to register the DNS name.
	var clusterIPPorts []corev1.ServicePort
	for i, p := range spec.EndpointSpec.Ports {
		proto := corev1.ProtocolTCP
		if strings.ToUpper(p.Protocol) == "UDP" {
			proto = corev1.ProtocolUDP
		}
		port := int32(p.TargetPort)
		if port == 0 {
			continue
		}
		clusterIPPorts = append(clusterIPPorts, corev1.ServicePort{
			Name:       fmt.Sprintf("port-%d", i),
			Protocol:   proto,
			Port:       port,
			TargetPort: intstr.FromInt(p.TargetPort),
		})
	}

	// Use a headless Service (clusterIP: None) when there are no ports.
	// Kubernetes rejects ClusterIP Services with an empty ports list, but
	// headless Services are allowed without ports and still register the DNS
	// name so short-name resolution (e.g. "redis") works from other pods.
	clusterSvcSpec := corev1.ServiceSpec{
		Selector: a.swarmIsolationSelector(name, d.Labels[isolationMemberLabel]),
		Ports:    clusterIPPorts,
	}
	if len(clusterIPPorts) == 0 {
		clusterSvcSpec.ClusterIP = "None"
	} else {
		clusterSvcSpec.Type = corev1.ServiceTypeClusterIP
	}

	// Determine the DNS service name.
	// For stack services, Docker sends spec.Name as "<stack>_<service>" (e.g.
	// "example-app_redis"). We register DNS using just the bare service name
	// ("redis") so apps can connect using short names without stack prefixes.
	// For standalone services, the name is used as-is.
	dnsName := name
	if idx := strings.LastIndex(spec.Name, "_"); idx != -1 {
		if bare := sanitiseResourceName(spec.Name[idx+1:]); bare != "" {
			dnsName = bare
		}
	}

	clusterSvc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      dnsName,
			Namespace: a.namespace,
			Labels:    d.Labels,
			Annotations: map[string]string{
				"d2k.portainer.io/dns-service":    "true",
				"d2k.portainer.io/dns-for-deploy": name,
			},
		},
		Spec: clusterSvcSpec,
	}
	a.bindWorkloadService(clusterSvc, d)
	services := []*corev1.Service{clusterSvc}

	// Create a LoadBalancer Service for externally published ports — but only
	// in VIP mode. In dnsrr/host-port mode pods bind directly via hostPort and
	// an external LB targets node IPs; no LB Service is needed or appropriate.
	if !isDNSRR && len(spec.EndpointSpec.Ports) > 0 {
		var lbPorts []corev1.ServicePort
		for i, p := range spec.EndpointSpec.Ports {
			if p.PublishedPort == 0 {
				continue
			}
			proto := corev1.ProtocolTCP
			if strings.ToUpper(p.Protocol) == "UDP" {
				proto = corev1.ProtocolUDP
			}
			lbPorts = append(lbPorts, corev1.ServicePort{
				Name:       fmt.Sprintf("port-%d", i),
				Protocol:   proto,
				Port:       int32(p.PublishedPort),
				TargetPort: intstr.FromInt(p.TargetPort),
			})
		}
		if len(lbPorts) > 0 {
			lbSvc := &corev1.Service{
				ObjectMeta: metav1.ObjectMeta{
					Name:      serviceName(name) + "-lb",
					Namespace: a.namespace,
					Labels:    d.Labels,
				},
				Spec: corev1.ServiceSpec{
					Type:     corev1.ServiceTypeLoadBalancer,
					Selector: a.swarmIsolationSelector(name, d.Labels[isolationMemberLabel]),
					Ports:    lbPorts,
				},
			}
			a.bindWorkloadService(lbSvc, d)
			services = append(services, lbSvc)
		}
	}
	return services
}

func compatibleSwarmService(current, desired *corev1.Service, owner *appsv1.Deployment) bool {
	if !serviceBoundToDeployment(current, owner) || current.DeletionTimestamp != nil ||
		!maps.Equal(current.Spec.Selector, desired.Spec.Selector) ||
		current.Spec.ExternalName != "" || len(current.Spec.ExternalIPs) != 0 ||
		(current.Spec.ClusterIP == corev1.ClusterIPNone) != (desired.Spec.ClusterIP == corev1.ClusterIPNone) {
		return false
	}
	kind := func(s *corev1.Service) corev1.ServiceType {
		if s.Spec.Type == "" {
			return corev1.ServiceTypeClusterIP
		}
		return s.Spec.Type
	}
	return kind(current) == kind(desired) && slices.EqualFunc(current.Spec.Ports, desired.Spec.Ports, func(a, b corev1.ServicePort) bool {
		// The API server allocates node ports and may default Protocol.
		protocol := func(p corev1.Protocol) corev1.Protocol {
			if p == "" {
				return corev1.ProtocolTCP
			}
			return p
		}
		return a.Name == b.Name && a.Port == b.Port && a.TargetPort == b.TargetPort && protocol(a.Protocol) == protocol(b.Protocol)
	})
}

// Existing Services may be missing after a partial failure, but do not
// silently change an established endpoint or adopt another workload's Service.
func (a *KubernetesDockerAdapter) verifySwarmRedeployServices(ctx context.Context, d *appsv1.Deployment, desired []*corev1.Service) error {
	names := map[string]bool{}
	for _, svc := range desired {
		names[svc.Name] = true
		current, err := a.client.CoreV1().Services(a.namespace).Get(ctx, svc.Name, metav1.GetOptions{})
		if errors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return err
		}
		if !compatibleSwarmService(current, svc, d) {
			return errdefs.Conflict(fmt.Errorf("service endpoint %q is incompatible or not owned; recreate the service to change endpoints", svc.Name))
		}
	}
	list, err := a.client.CoreV1().Services(a.namespace).List(ctx, metav1.ListOptions{
		LabelSelector: fmt.Sprintf("%s=%s,%s=%s", types.LabelSwarmManagedBy, types.LabelSwarmManagedByValue, types.LabelSwarmService, d.Name),
	})
	if err != nil {
		return err
	}
	for _, svc := range list.Items {
		if serviceBoundToDeployment(&svc, d) && !names[svc.Name] {
			return errdefs.Conflict(fmt.Errorf("service endpoint %q would be removed; recreate the service to change endpoints", svc.Name))
		}
	}
	return nil
}

func (a *KubernetesDockerAdapter) ensureSwarmServices(ctx context.Context, d *appsv1.Deployment, desired []*corev1.Service, reclaimDNS bool) error {
	for _, svc := range desired {
		current, err := a.client.AppsV1().Deployments(a.namespace).Get(ctx, d.Name, metav1.GetOptions{})
		if err != nil {
			return err
		}
		if current.UID != d.UID || current.Generation != d.Generation || current.Labels[isolationMemberLabel] != d.Labels[isolationMemberLabel] || current.DeletionTimestamp != nil {
			return errdefs.Conflict(fmt.Errorf("service %q changed while reconciling endpoints", d.Name))
		}
		if err := a.checkIsolationLease(ctx); err != nil {
			return err
		}
		_, err = a.client.CoreV1().Services(a.namespace).Create(ctx, svc, metav1.CreateOptions{})
		if err == nil {
			continue
		}
		if !errors.IsAlreadyExists(err) {
			return err
		}
		existing, err := a.client.CoreV1().Services(a.namespace).Get(ctx, svc.Name, metav1.GetOptions{})
		if err != nil {
			return err
		}
		if compatibleSwarmService(existing, svc, d) {
			continue
		}
		if reclaimDNS && svc.Annotations["d2k.portainer.io/dns-service"] == "true" && !serviceBoundToDeployment(existing, d) {
			if err := a.claimDNSService(ctx, svc, d); err != nil {
				return err
			}
			reclaimed, err := a.client.CoreV1().Services(a.namespace).Get(ctx, svc.Name, metav1.GetOptions{})
			if err != nil {
				return err
			}
			if !compatibleSwarmService(reclaimed, svc, d) {
				return errdefs.Conflict(fmt.Errorf("DNS endpoint %q changed while reclaiming it", svc.Name))
			}
			continue
		}
		return errdefs.Conflict(fmt.Errorf("service endpoint %q is incompatible or not owned", svc.Name))
	}
	return nil
}

// claimDNSService reuses an existing bound Service, or reclaims a proven
// retired owner's Service by UID/RV. A legacy label-only name is ambiguous.
func (a *KubernetesDockerAdapter) claimDNSService(ctx context.Context, svc *corev1.Service, d *appsv1.Deployment) error {
	existing, err := a.client.CoreV1().Services(a.namespace).Get(ctx, svc.Name, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("unable to get DNS service %q: %w", svc.Name, err)
	}
	if serviceBoundToDeployment(existing, d) {
		return nil
	}
	if a.isolation != nil || existing.UID == "" || existing.Labels[types.LabelManagedBy] != types.LabelManagedByValue ||
		existing.Labels[types.LabelSwarmManagedBy] != types.LabelSwarmManagedByValue || len(existing.OwnerReferences) != 1 || existing.DeletionTimestamp != nil {
		return errdefs.Conflict(fmt.Errorf("DNS Service %q is not bound to this workload identity", svc.Name))
	}
	owner := existing.OwnerReferences[0]
	if owner.APIVersion != "apps/v1" || owner.Kind != "Deployment" || owner.UID == "" ||
		existing.Labels[types.LabelSwarmService] != owner.Name || existing.Spec.Selector["app"] != owner.Name {
		return errdefs.Conflict(fmt.Errorf("DNS Service %q has ambiguous ownership", svc.Name))
	}
	old, err := a.client.AppsV1().Deployments(a.namespace).Get(ctx, owner.Name, metav1.GetOptions{})
	if err == nil && old.UID == owner.UID {
		return errdefs.Conflict(fmt.Errorf("DNS name %q is already used by service %q", svc.Name, owner.Name))
	}
	if err != nil && !errors.IsNotFound(err) {
		return err
	}
	current, err := a.client.AppsV1().Deployments(a.namespace).Get(ctx, d.Name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if current.UID != d.UID || current.DeletionTimestamp != nil {
		return errdefs.Conflict(fmt.Errorf("service %q changed identity", d.Name))
	}
	if err := a.client.CoreV1().Services(a.namespace).Delete(ctx, svc.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &existing.UID, ResourceVersion: &existing.ResourceVersion}}); err != nil {
		return fmt.Errorf("unable to delete stale DNS service %q: %w", svc.Name, err)
	}
	if _, err := a.client.CoreV1().Services(a.namespace).Create(ctx, svc, metav1.CreateOptions{}); err != nil {
		return fmt.Errorf("unable to create DNS service %q: %w", svc.Name, err)
	}
	return nil
}

// SwarmListServices returns all d2k-managed Deployments as Swarm service objects.
func (a *KubernetesDockerAdapter) SwarmListServices(ctx context.Context) ([]map[string]any, error) {
	deps, err := a.client.AppsV1().Deployments(a.namespace).List(ctx, metav1.ListOptions{
		LabelSelector: types.LabelSwarmManagedBy + "=" + types.LabelSwarmManagedByValue,
	})
	if err != nil {
		return nil, fmt.Errorf("unable to list deployments: %w", err)
	}

	result := make([]map[string]any, 0, len(deps.Items))
	for _, d := range deps.Items {
		result = append(result, a.deploymentToSwarmService(ctx, d))
	}
	return result, nil
}

// SwarmInspectService returns a single Deployment as a Swarm service.
func (a *KubernetesDockerAdapter) SwarmInspectService(ctx context.Context, id string) (map[string]any, error) {
	d, err := a.resolveSwarmService(ctx, id)
	if err != nil {
		return nil, err
	}
	return a.deploymentToSwarmService(ctx, *d), nil
}

// SwarmUpdateService handles scale / image / env updates via a full service spec replace.
// Docker CLI sends the full ServiceSpec on every update (same as kubectl apply).
// When provided, the Docker version index must still identify the observed spec.
func (a *KubernetesDockerAdapter) SwarmUpdateService(ctx context.Context, id string, body io.Reader, version ...uint64) error {
	var spec swarmServiceSpec
	if err := httputils.DecodeJSON(body, &spec); err != nil {
		return errdefs.InvalidParameter(fmt.Errorf("invalid service update spec: %w", err))
	}
	defer a.lockIsolation()()
	a.workloadMu.Lock()
	defer a.workloadMu.Unlock()
	if err := a.checkIsolationLease(ctx); err != nil {
		return err
	}

	target, err := a.resolveSwarmService(ctx, id)
	if err != nil {
		return err
	}

	if err := validateSwarmServiceSpec(spec); err != nil {
		return err
	}
	if err := validateDockerHealthConfig(spec.TaskTemplate.ContainerSpec.Healthcheck); err != nil {
		return err
	}
	originalUID := target.UID
	for attempt := 0; attempt < 5; attempt++ {
		if target.UID != originalUID || target.DeletionTimestamp != nil || target.Labels[types.LabelManagedBy] != types.LabelManagedByValue || target.Labels[types.LabelSwarmManagedBy] != types.LabelSwarmManagedByValue {
			return errdefs.Conflict(fmt.Errorf("service %q changed identity during update", id))
		}
		if len(version) != 0 && version[0] != uint64(max(target.Generation, 1)) {
			return errdefs.Conflict(fmt.Errorf("service %q version is stale", id))
		}
		if err := a.verifySwarmServiceUpdate(ctx, target, spec); err != nil {
			return err
		}
		if err := applySwarmServiceUpdate(target, spec); err != nil {
			return err
		}
		if err := a.configureSwarmHealth(target, spec); err != nil {
			return err
		}
		if _, err := a.checkAdmission(ctx, target.Name, target.Spec.Template); err != nil {
			return err
		}
		if a.isolation != nil {
			if err := a.updateSwarmIsolation(ctx, target, spec); err != nil {
				return err
			}
		}
		if err := a.checkIsolationLease(ctx); err != nil {
			return err
		}
		_, err = a.client.AppsV1().Deployments(a.namespace).Update(ctx, target, metav1.UpdateOptions{})
		if err == nil {
			return a.reconcileIsolationLocked(ctx)
		}
		if !errors.IsConflict(err) {
			return fmt.Errorf("unable to update service %q: %w", id, err)
		}
		fresh, getErr := a.client.AppsV1().Deployments(a.namespace).Get(ctx, target.Name, metav1.GetOptions{})
		if getErr != nil {
			return getErr
		}
		target = fresh
	}
	return fmt.Errorf("unable to update service %q: too many conflicts", id)
}

// SwarmDeleteService removes the Deployment and any associated k8s Service.
func (a *KubernetesDockerAdapter) SwarmDeleteService(ctx context.Context, id string) error {
	defer a.lockIsolation()()
	a.workloadMu.Lock()
	defer a.workloadMu.Unlock()
	d, err := a.resolveSwarmService(ctx, id)
	if err != nil {
		return err
	}
	return a.deleteSwarmService(ctx, d)
}

func (a *KubernetesDockerAdapter) deleteSwarmService(ctx context.Context, d *appsv1.Deployment) error {
	if d.UID == "" || d.DeletionTimestamp != nil || d.Labels[types.LabelManagedBy] != types.LabelManagedByValue || d.Labels[types.LabelSwarmManagedBy] != types.LabelSwarmManagedByValue {
		return errdefs.Conflict(fmt.Errorf("service identity changed before removal"))
	}
	pods, err := a.lifecyclePods(ctx, d)
	if err != nil {
		return err
	}
	svcs, err := a.client.CoreV1().Services(a.namespace).List(ctx, metav1.ListOptions{
		LabelSelector: types.LabelSwarmManagedBy + "=" + types.LabelSwarmManagedByValue + "," +
			types.LabelSwarmService + "=" + d.Name,
	})
	if err != nil {
		return err
	}
	if err := a.revokeIsolationMembership(ctx, *d, nil); err != nil {
		return err
	}
	if err := a.checkIsolationLease(ctx); err != nil {
		return err
	}
	if err := a.client.AppsV1().Deployments(a.namespace).Delete(ctx, d.Name, metav1.DeleteOptions{PropagationPolicy: ptr(metav1.DeletePropagationForeground), Preconditions: &metav1.Preconditions{UID: &d.UID, ResourceVersion: &d.ResourceVersion}}); err != nil {
		return err
	}
	for _, s := range svcs.Items {
		if !serviceBoundToDeployment(&s, d) {
			continue
		}
		if err := a.checkIsolationLease(ctx); err != nil {
			return err
		}
		if err := a.client.CoreV1().Services(a.namespace).Delete(ctx, s.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &s.UID, ResourceVersion: &s.ResourceVersion}}); err != nil && !errors.IsNotFound(err) {
			return err
		}
	}
	if err := a.reconcileIsolationLocked(ctx); err != nil {
		return err
	}
	return a.killPods(ctx, d, pods.Items)
}

// SwarmServiceLogs fans out to all Pods for a service and multiplexes their log
// streams into a single response. Query params mirror docker service logs:
// follow, timestamps, tail.
func (a *KubernetesDockerAdapter) SwarmServiceLogs(ctx context.Context, w io.Writer, id string, query url.Values) error {
	d, err := a.resolveSwarmService(ctx, id)
	if err != nil {
		return err
	}
	follow := query.Get("follow") == "1" || query.Get("follow") == "true"
	timestamps := query.Get("timestamps") == "1" || query.Get("timestamps") == "true"
	var tailLines *int64
	if tail := query.Get("tail"); tail != "" && tail != "all" {
		n, err := strconv.ParseInt(tail, 10, 64)
		if err != nil || n < 0 {
			return errdefs.InvalidParameter(fmt.Errorf("invalid log tail %q", tail))
		}
		tailLines = &n
	}
	podsBySlot, lifecycle, err := a.swarmTaskSlots(ctx, *d)
	if err != nil {
		return err
	}
	nodeIDs, err := a.nodeNameToSwarmID(ctx)
	if err != nil {
		return err
	}
	desired := int32(1)
	if d.Spec.Replicas != nil {
		desired = *d.Spec.Replicas
	}
	if desired < 0 || desired > maxSwarmReplicas {
		return errdefs.Conflict(fmt.Errorf("service %q exceeds supported Swarm task capacity", d.Name))
	}
	type target struct {
		pod       corev1.Pod
		container string
		prefix    string
	}
	targets := []target{}
	for slot := int32(1); slot <= desired; slot++ {
		pod, ok := podsBySlot[slot]
		if !ok {
			continue
		}
		if err := a.verifyReadPod(ctx, d, &pod); err != nil {
			return err
		}
		container := workloadContainerName(d.Name, pod.Spec.Containers)
		if container == "" {
			return errdefs.Conflict(fmt.Errorf("service Pod %q has no application container", pod.Name))
		}
		taskID := swarmCurrentTaskID(pod, slot, lifecycle)
		pairs := []string{
			"com.docker.swarm.node.id=" + url.QueryEscape(nodeIDs[pod.Spec.NodeName]),
			"com.docker.swarm.service.id=" + url.QueryEscape(serviceSwarmID(*d)),
			"com.docker.swarm.task.id=" + url.QueryEscape(taskID),
			"com.docker.swarm.task.name=" + url.QueryEscape(fmt.Sprintf("%s.%d.%s", d.Name, slot, taskID)),
		}
		targets = append(targets, target{pod: pod, container: container, prefix: strings.Join(pairs, ",") + " "})
	}
	if len(targets) == 0 {
		return errdefs.NotFound(fmt.Errorf("no current task Pods for service %q", id))
	}
	// Each task uses a Kubernetes stream and goroutine. Bound fan-out rather
	// than silently truncating the set of requested task logs.
	const maxLogStreams = 128
	if len(targets) > maxLogStreams {
		return errdefs.InvalidParameter(fmt.Errorf("service logs supports at most %d concurrent task streams", maxLogStreams))
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var mu sync.Mutex
	var wg sync.WaitGroup
	failures := make(chan error, len(targets))
	fail := func(err error) {
		failures <- err
		cancel()
	}
	for _, t := range targets {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := a.verifyReadPod(ctx, d, &t.pod); err != nil {
				fail(err)
				return
			}
			stream, err := a.client.CoreV1().Pods(a.namespace).GetLogs(t.pod.Name, &corev1.PodLogOptions{
				Container: t.container, Follow: follow, Timestamps: timestamps, TailLines: tailLines,
			}).Stream(ctx)
			if err != nil {
				fail(err)
				return
			}
			defer func() { _ = stream.Close() }()
			stop := context.AfterFunc(ctx, func() { _ = stream.Close() })
			defer stop()
			reader := bufio.NewReaderSize(stream, 64<<10)
			for {
				line, err := reader.ReadSlice('\n')
				if err == bufio.ErrBufferFull {
					fail(fmt.Errorf("service log line exceeds 64 KiB"))
					return
				}
				if len(line) > 0 {
					mu.Lock()
					_, writeErr := io.WriteString(w, t.prefix+strings.TrimRight(string(line), "\n")+"\n")
					mu.Unlock()
					if writeErr != nil {
						fail(writeErr)
						return
					}
				}
				if err != nil {
					if err != io.EOF && ctx.Err() == nil {
						fail(err)
					}
					return
				}
			}
		}()
	}
	wg.Wait()
	select {
	case err := <-failures:
		return err
	default:
		return ctx.Err()
	}
}

// SwarmListTasks returns Swarm task objects for all d2k-managed services.
// Tasks are synthesised from Deployments + Pods: if a pod exists it is used
// directly; if not (e.g. pod still scheduling) a synthetic task is derived
// from the Deployment so the CLI sees progress immediately.
// serviceFilter, if non-empty, scopes results to a single service.
func (a *KubernetesDockerAdapter) SwarmListTasks(ctx context.Context, serviceFilter, stackFilter string) ([]map[string]any, error) {
	// Build a node-name -> swarm ID map so task NodeID values match what
	// GET /nodes returns. The CLI filters out tasks whose NodeID is not in
	// the active node list, so this must match exactly.
	nodeSwarmIDs, err := a.nodeNameToSwarmID(ctx)
	if err != nil {
		return nil, err
	}

	// Always work from Deployments as the source of truth for services.
	depSelector := types.LabelSwarmManagedBy + "=" + types.LabelSwarmManagedByValue
	deps, err := a.client.AppsV1().Deployments(a.namespace).List(ctx, metav1.ListOptions{LabelSelector: depSelector})
	if err != nil {
		return nil, fmt.Errorf("unable to list deployments: %w", err)
	}

	result := make([]map[string]any, 0)

	for _, dep := range deps.Items {
		if dep.UID == "" || dep.Labels[types.LabelManagedBy] != types.LabelManagedByValue || dep.DeletionTimestamp != nil {
			continue
		}
		// Resolve stable service ID.
		svcID := serviceSwarmID(dep)

		// Apply service filter if present - match by swarm ID or deployment name.
		if serviceFilter != "" && serviceFilter != svcID && serviceFilter != dep.Name {
			continue
		}

		// Apply stack filter if present - match by stack label.
		if stackFilter != "" && dep.Labels[types.LabelSwarmStack] != stackFilter {
			continue
		}

		// Refuse oversized native state before allocating synthetic tasks.
		desired := int32(1)
		if dep.Spec.Replicas != nil {
			desired = *dep.Spec.Replicas
		}
		if desired < 0 || desired > maxSwarmReplicas || len(result)+int(desired) > maxSwarmTasks {
			return nil, errdefs.Conflict(fmt.Errorf("service %q exceeds supported Swarm task capacity", dep.Name))
		}
		podsBySlot, lifecycle, err := a.swarmTaskSlots(ctx, dep)
		if err != nil {
			return nil, err
		}

		// Choose a deterministic real node ID for a not-yet-scheduled task.
		syntheticNodeID := ""
		for _, id := range nodeSwarmIDs {
			if syntheticNodeID == "" || id < syntheticNodeID {
				syntheticNodeID = id
			}
		}
		for slot := int32(1); slot <= desired; slot++ {
			if p, ok := podsBySlot[slot]; ok {
				nodeID := nodeSwarmIDs[p.Spec.NodeName]
				task := kubePodToSwarmTask(p, svcID, nodeID, int(slot), containerID(dep.UID))
				task["ID"] = swarmCurrentTaskID(p, slot, lifecycle)
				result = append(result, task)
			} else {
				// Hash the full UID and slot: swarmID alone truncates the slot suffix.
				taskID := swarmID(fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprintf("%s-task-%d", dep.UID, slot)))))
				createdAt := dep.CreationTimestamp.UTC().Format(time.RFC3339Nano)
				if lifecycle != nil {
					if saved := lifecycle.Slots[slotKey(int(slot))]; saved != nil && saved.Pending != nil && saved.Pending.ReplacementTaskID != "" {
						taskID = saved.Pending.ReplacementTaskID
						if saved.Pending.DeleteCommittedAt != 0 {
							createdAt = time.Unix(0, saved.Pending.DeleteCommittedAt).UTC().Format(time.RFC3339Nano)
						}
					}
				}
				result = append(result, map[string]any{
					"ID":        taskID,
					"Version":   map[string]any{"Index": uint64(1)},
					"CreatedAt": createdAt,
					"UpdatedAt": createdAt,
					"Spec": map[string]any{
						"ContainerSpec": map[string]any{
							"Image": dep.Annotations[types.AnnotationImageRef],
						},
					},
					"ServiceID": svcID,
					"Slot":      int(slot),
					"NodeID":    syntheticNodeID,
					"Status": map[string]any{
						"State":     "preparing",
						"Message":   "",
						"Timestamp": createdAt,
					},
					"DesiredState": "running",
				})
			}
		}
		if lifecycle != nil {
			// Return bounded history for every retained slot, including scaled-down
			// slots. The same task ID must never appear twice in a single result.
			var slots []int
			for _, saved := range lifecycle.Slots {
				if saved != nil {
					slots = append(slots, saved.Slot)
				}
			}
			sort.Ints(slots)
			for _, slot := range slots {
				for _, record := range lifecycle.Slots[slotKey(slot)].TaskHistory {
					if len(result) >= maxSwarmTasks {
						return nil, errdefs.Conflict(fmt.Errorf("swarm task history exceeds supported task capacity"))
					}
					if nodeID := nodeSwarmIDs[record.NodeName]; nodeID != "" {
						record.NodeID = nodeID
					}
					result = append(result, lifecycleTaskToSwarmTask(record))
				}
			}
		}
	}

	seen := map[string]bool{}
	for _, task := range result {
		id, ok := task["ID"].(string)
		if !ok || id == "" || seen[id] {
			return nil, fmt.Errorf("invalid or duplicate Swarm task identity %q", id)
		}
		seen[id] = true
	}
	return result, nil
}

// swarmTaskSlots is shared by list, inspect and log readback. Ordinary
// Deployments provide deterministic snapshot slots, not persistent Swarm
// slot allocation. Gated services use their durable lifecycle assignments.
func (a *KubernetesDockerAdapter) swarmTaskSlots(ctx context.Context, dep appsv1.Deployment) (map[int32]corev1.Pod, *swarmHealthLifecycleState, error) {
	pods, err := a.lifecyclePods(ctx, &dep)
	if err != nil {
		return nil, nil, err
	}
	if len(pods.Items) > maxSwarmTasks {
		return nil, nil, errdefs.Conflict(fmt.Errorf("service %q has too many Pods for Swarm task readback", dep.Name))
	}
	slots := map[int32]corev1.Pod{}
	if a.swarmHealthController && swarmHealthGateEnabled(dep.Spec.Template.Spec) {
		state, err := a.swarmLifecycleStateForDeployment(ctx, dep)
		if err != nil {
			return nil, nil, err
		}
		for _, p := range pods.Items {
			slot := state.slotForPodUID(string(p.UID))
			if slot != nil && p.DeletionTimestamp == nil {
				slots[int32(slot.Slot)] = p
			}
		}
		return slots, state, nil
	}
	sort.Slice(pods.Items, func(i, j int) bool {
		a, b := pods.Items[i], pods.Items[j]
		if a.CreationTimestamp.Equal(&b.CreationTimestamp) {
			return a.UID < b.UID
		}
		return a.CreationTimestamp.Before(&b.CreationTimestamp)
	})
	var slot int32
	for _, p := range pods.Items {
		if p.DeletionTimestamp == nil {
			slot++
			slots[slot] = p
		}
	}
	return slots, nil, nil
}

func swarmCurrentTaskID(p corev1.Pod, slot int32, state *swarmHealthLifecycleState) string {
	if state != nil {
		if saved := state.Slots[slotKey(int(slot))]; saved != nil && saved.CurrentTaskID != "" {
			return saved.CurrentTaskID
		}
	}
	return swarmID(string(p.UID))
}

// nodeNameToSwarmID returns a map of Kubernetes node name to swarm-format ID.
// Used to ensure task NodeID values match the IDs returned by GET /nodes.
func (a *KubernetesDockerAdapter) nodeNameToSwarmID(ctx context.Context) (map[string]string, error) {
	nodeList, err := a.client.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	m := make(map[string]string, len(nodeList.Items))
	for _, n := range nodeList.Items {
		m[n.Name] = swarmID(string(n.UID))
	}
	return m, nil
}

// SwarmInspectTask returns a single Pod as a Swarm task.
func (a *KubernetesDockerAdapter) SwarmInspectTask(ctx context.Context, id string) (map[string]any, error) {
	tasks, err := a.SwarmListTasks(ctx, "", "")
	if err != nil {
		return nil, err
	}
	for _, task := range tasks {
		if task["ID"] == id {
			return task, nil
		}
	}
	return nil, errdefs.NotFound(fmt.Errorf("task %q not found", id))
}

// SwarmCreateSecret creates a Kubernetes Secret tagged for d2k.
func (a *KubernetesDockerAdapter) SwarmCreateSecret(ctx context.Context, body io.Reader) (map[string]any, error) {
	var req struct {
		Name   string            `json:"Name"`
		Labels map[string]string `json:"Labels"`
		Data   string            `json:"Data"` // base64-encoded
	}
	if err := httputils.DecodeJSON(body, &req); err != nil {
		return nil, errdefs.InvalidParameter(fmt.Errorf("invalid secret request: %w", err))
	}
	a.workloadMu.Lock()
	defer a.workloadMu.Unlock()

	// Docker sends secret Data as a base64-encoded string — decode before storing
	// so the raw value is available when mounted into containers.
	decodedData, decErr := base64.StdEncoding.DecodeString(req.Data)
	if decErr != nil {
		// Fall back to raw bytes if decoding fails (e.g. already raw).
		decodedData = []byte(req.Data)
	}

	// Kubernetes secret names must be RFC 1123 subdomains: lowercase alphanumeric,
	// hyphens and dots only. Swarm allows underscores (e.g. "example-app_postgres_pw")
	// so sanitise before creating the resource.
	k8sName := sanitiseResourceName(req.Name)
	if k8sName == "" || reservedSwarmObjectName(k8sName) {
		return nil, errdefs.InvalidParameter(fmt.Errorf("secret Name %q is invalid or reserved", req.Name))
	}

	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      k8sName,
			Namespace: a.namespace,
			Labels:    swarmLabels(req.Labels),
		},
		Immutable: ptr(true),
		Data:      map[string][]byte{k8sName: decodedData},
	}

	// Store the original Swarm name as an annotation so list/inspect can
	// return the underscore form that the CLI and compose files expect.
	secret.Annotations = map[string]string{
		"d2k.portainer.io/swarm-name": req.Name,
	}

	created, err := a.client.CoreV1().Secrets(a.namespace).Create(ctx, secret, metav1.CreateOptions{})
	if err != nil {
		if errors.IsAlreadyExists(err) {
			// Be idempotent only for stack deploy, which re-creates secrets on
			// every deploy. Stack secrets always carry com.docker.stack.namespace.
			// A direct `docker secret create` should return an error as Swarm does.
			if _, isStackSecret := req.Labels["com.docker.stack.namespace"]; isStackSecret {
				existing, getErr := a.client.CoreV1().Secrets(a.namespace).Get(ctx, k8sName, metav1.GetOptions{})
				if getErr != nil || !swarmUserObject(existing.ObjectMeta) || swarmObjectName(existing.ObjectMeta) != req.Name ||
					existing.Labels["com.docker.stack.namespace"] != req.Labels["com.docker.stack.namespace"] || !(maps.EqualFunc(existing.Data, secret.Data, bytes.Equal)) {
					return nil, errdefs.Conflict(fmt.Errorf("secret %q already exists with different identity or content", k8sName))
				}
				return map[string]any{"ID": swarmID(string(existing.UID))}, nil
			}
			return nil, errdefs.Conflict(fmt.Errorf("secret %q already exists", req.Name))
		}
		return nil, fmt.Errorf("unable to create secret: %w", err)
	}
	return map[string]any{"ID": swarmID(string(created.UID))}, nil
}

// SwarmListSecrets returns the d2k-managed Secrets that match args.
func (a *KubernetesDockerAdapter) SwarmListSecrets(ctx context.Context, args filters.Args) ([]map[string]any, error) {
	secrets, err := a.client.CoreV1().Secrets(a.namespace).List(ctx, metav1.ListOptions{
		LabelSelector: types.LabelSwarmManagedBy + "=" + types.LabelSwarmManagedByValue,
	})
	if err != nil {
		return nil, fmt.Errorf("unable to list secrets: %w", err)
	}

	result := make([]map[string]any, 0, len(secrets.Items))
	for _, s := range secrets.Items {
		if !swarmUserObject(s.ObjectMeta) {
			continue
		}
		if !matchesSwarmListFilters(args, swarmID(string(s.UID)), swarmObjectName(s.ObjectMeta), s.Labels) {
			continue
		}
		result = append(result, kubeSecretToSwarm(s))
	}
	return result, nil
}

// SwarmInspectSecret returns a single Secret.
func (a *KubernetesDockerAdapter) SwarmInspectSecret(ctx context.Context, id string) (map[string]any, error) {
	secrets, err := a.client.CoreV1().Secrets(a.namespace).List(ctx, metav1.ListOptions{
		LabelSelector: types.LabelSwarmManagedBy + "=" + types.LabelSwarmManagedByValue,
	})
	if err != nil {
		return nil, fmt.Errorf("unable to list secrets: %w", err)
	}
	for _, s := range secrets.Items {
		if !swarmUserObject(s.ObjectMeta) {
			continue
		}
		if swarmID(string(s.UID)) == id || s.Name == id || swarmObjectName(s.ObjectMeta) == id {
			return kubeSecretToSwarm(s), nil
		}
	}
	return nil, errdefs.NotFound(fmt.Errorf("secret %q not found", id))
}

// SwarmDeleteSecret deletes a Secret.
func (a *KubernetesDockerAdapter) SwarmDeleteSecret(ctx context.Context, id string) error {
	a.workloadMu.Lock()
	defer a.workloadMu.Unlock()
	secrets, err := a.client.CoreV1().Secrets(a.namespace).List(ctx, metav1.ListOptions{
		LabelSelector: types.LabelSwarmManagedBy + "=" + types.LabelSwarmManagedByValue,
	})
	if err != nil {
		return fmt.Errorf("unable to list secrets: %w", err)
	}
	for _, s := range secrets.Items {
		if !swarmUserObject(s.ObjectMeta) {
			continue
		}
		if swarmID(string(s.UID)) == id || s.Name == id || swarmObjectName(s.ObjectMeta) == id {
			if err := a.ensureResourceUnused(ctx, "secret", s.Name); err != nil {
				return err
			}
			return a.client.CoreV1().Secrets(a.namespace).Delete(ctx, s.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &s.UID, ResourceVersion: &s.ResourceVersion}})
		}
	}
	return errdefs.NotFound(fmt.Errorf("secret %q not found", id))
}

// SwarmCreateConfig creates a Kubernetes ConfigMap tagged for d2k.
func (a *KubernetesDockerAdapter) SwarmCreateConfig(ctx context.Context, body io.Reader) (map[string]any, error) {
	var req struct {
		Name   string            `json:"Name"`
		Labels map[string]string `json:"Labels"`
		Data   string            `json:"Data"`
	}
	if err := httputils.DecodeJSON(body, &req); err != nil {
		return nil, errdefs.InvalidParameter(fmt.Errorf("invalid config request: %w", err))
	}
	a.workloadMu.Lock()
	defer a.workloadMu.Unlock()

	// Kubernetes ConfigMap names must be RFC 1123 subdomains. Sanitise for the
	// same reason as secrets — Swarm allows underscores, Kubernetes does not.
	k8sName := sanitiseResourceName(req.Name)
	if k8sName == "" || reservedSwarmObjectName(k8sName) {
		return nil, errdefs.InvalidParameter(fmt.Errorf("config Name %q is invalid or reserved", req.Name))
	}

	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      k8sName,
			Namespace: a.namespace,
			Labels:    swarmLabels(req.Labels),
		},
		Immutable: ptr(true),
		Data:      map[string]string{k8sName: req.Data},
	}

	cm.Annotations = map[string]string{
		"d2k.portainer.io/swarm-name": req.Name,
	}

	created, err := a.client.CoreV1().ConfigMaps(a.namespace).Create(ctx, cm, metav1.CreateOptions{})
	if err != nil {
		if errors.IsAlreadyExists(err) {
			if _, isStackConfig := req.Labels["com.docker.stack.namespace"]; isStackConfig {
				existing, getErr := a.client.CoreV1().ConfigMaps(a.namespace).Get(ctx, k8sName, metav1.GetOptions{})
				if getErr != nil || !swarmUserObject(existing.ObjectMeta) || swarmObjectName(existing.ObjectMeta) != req.Name ||
					existing.Labels["com.docker.stack.namespace"] != req.Labels["com.docker.stack.namespace"] || !maps.Equal(existing.Data, cm.Data) || len(existing.BinaryData) != 0 {
					return nil, errdefs.Conflict(fmt.Errorf("config %q already exists with different identity or content", k8sName))
				}
				return map[string]any{"ID": swarmID(string(existing.UID))}, nil
			}
			return nil, errdefs.Conflict(fmt.Errorf("config %q already exists", req.Name))
		}
		return nil, fmt.Errorf("unable to create config: %w", err)
	}
	return map[string]any{"ID": swarmID(string(created.UID))}, nil
}

// SwarmListConfigs returns all d2k-managed ConfigMaps.
func (a *KubernetesDockerAdapter) SwarmListConfigs(ctx context.Context, args filters.Args) ([]map[string]any, error) {
	cms, err := a.client.CoreV1().ConfigMaps(a.namespace).List(ctx, metav1.ListOptions{
		LabelSelector: types.LabelSwarmManagedBy + "=" + types.LabelSwarmManagedByValue,
	})
	if err != nil {
		return nil, fmt.Errorf("unable to list configs: %w", err)
	}

	result := make([]map[string]any, 0, len(cms.Items))
	for _, c := range cms.Items {
		if !swarmUserObject(c.ObjectMeta) {
			continue
		}
		if !matchesSwarmListFilters(args, swarmID(string(c.UID)), swarmObjectName(c.ObjectMeta), c.Labels) {
			continue
		}
		result = append(result, kubeConfigMapToSwarm(c))
	}
	return result, nil
}

// SwarmInspectConfig returns a single ConfigMap.
func (a *KubernetesDockerAdapter) SwarmInspectConfig(ctx context.Context, id string) (map[string]any, error) {
	cms, err := a.client.CoreV1().ConfigMaps(a.namespace).List(ctx, metav1.ListOptions{
		LabelSelector: types.LabelSwarmManagedBy + "=" + types.LabelSwarmManagedByValue,
	})
	if err != nil {
		return nil, fmt.Errorf("unable to list configs: %w", err)
	}
	for _, c := range cms.Items {
		if !swarmUserObject(c.ObjectMeta) {
			continue
		}
		if swarmID(string(c.UID)) == id || c.Name == id || swarmObjectName(c.ObjectMeta) == id {
			return kubeConfigMapToSwarm(c), nil
		}
	}
	return nil, errdefs.NotFound(fmt.Errorf("config %q not found", id))
}

// SwarmDeleteConfig deletes a ConfigMap.
func (a *KubernetesDockerAdapter) SwarmDeleteConfig(ctx context.Context, id string) error {
	a.workloadMu.Lock()
	defer a.workloadMu.Unlock()
	cms, err := a.client.CoreV1().ConfigMaps(a.namespace).List(ctx, metav1.ListOptions{
		LabelSelector: types.LabelSwarmManagedBy + "=" + types.LabelSwarmManagedByValue,
	})
	if err != nil {
		return fmt.Errorf("unable to list configs: %w", err)
	}
	for _, c := range cms.Items {
		if !swarmUserObject(c.ObjectMeta) {
			continue
		}
		if swarmID(string(c.UID)) == id || c.Name == id || swarmObjectName(c.ObjectMeta) == id {
			if err := a.ensureResourceUnused(ctx, "config", c.Name); err != nil {
				return err
			}
			return a.client.CoreV1().ConfigMaps(a.namespace).Delete(ctx, c.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &c.UID, ResourceVersion: &c.ResourceVersion}})
		}
	}
	return errdefs.NotFound(fmt.Errorf("config %q not found", id))
}

// SwarmListStacks returns all stacks derived from d2k-managed Deployments.
// A stack is a group of services sharing the same LabelSwarmStack value.
// docker stack ls synthesises this from service labels; Portainer may call
// it directly via a non-standard endpoint.
func (a *KubernetesDockerAdapter) SwarmListStacks(ctx context.Context) ([]map[string]any, error) {
	deps, err := a.client.AppsV1().Deployments(a.namespace).List(ctx, metav1.ListOptions{
		LabelSelector: types.LabelSwarmManagedBy + "=" + types.LabelSwarmManagedByValue,
	})
	if err != nil {
		return nil, fmt.Errorf("unable to list deployments: %w", err)
	}

	// Aggregate services by stack name.
	// Only include services that have a stack label - standalone services
	// without com.docker.stack.namespace are excluded to prevent
	// "cannot get label" errors in the CLI.
	stacks := map[string]int{}
	for _, d := range deps.Items {
		stack := d.Labels[types.LabelSwarmStack]
		if stack == "" {
			continue
		}
		stacks[stack]++
	}

	result := make([]map[string]any, 0, len(stacks))
	for name, count := range stacks {
		result = append(result, map[string]any{
			"Name":         name,
			"Services":     count,
			"Orchestrator": "Swarm",
		})
	}
	return result, nil
}

// SwarmDeleteStack removes all services (Deployments + k8s Services) belonging
// to a stack, plus any secrets and configs labelled with that stack name.
func (a *KubernetesDockerAdapter) SwarmDeleteStack(ctx context.Context, stackName string) error {
	if stackName == "" {
		return errdefs.InvalidParameter(fmt.Errorf("stack name is empty"))
	}
	if err := a.removeStackWorkloads(ctx, stackName); err != nil {
		return err
	}
	// Delete the networks belonging to this stack.
	// Stack networks follow the "<stack>_<network>" naming convention.
	// We match by the com.docker.compose.project label stored at create time.
	if a.isolation != nil {
		records, err := a.networkRecords(ctx)
		if err != nil {
			return err
		}
		for _, r := range records {
			if r.Labels["com.docker.compose.project"] == stackName {
				if err := a.RemoveNetwork(ctx, r.Name); err != nil {
					return err
				}
			}
		}
		return nil
	}
	return a.removeNetworks(ctx, func(r networkRecord) bool {
		return r.Labels["com.docker.compose.project"] == stackName
	})
}

func (a *KubernetesDockerAdapter) removeStackWorkloads(ctx context.Context, stackName string) error {
	defer a.lockIsolation()()
	a.workloadMu.Lock()
	defer a.workloadMu.Unlock()
	opts := metav1.ListOptions{LabelSelector: types.LabelSwarmManagedBy + "=" + types.LabelSwarmManagedByValue}
	deps, err := a.client.AppsV1().Deployments(a.namespace).List(ctx, opts)
	if err != nil {
		return err
	}
	for _, d := range deps.Items {
		if d.Labels[types.LabelManagedBy] != types.LabelManagedByValue || d.Labels[types.LabelSwarmStack] != stackName {
			continue
		}
		if err := a.deleteSwarmService(ctx, &d); err != nil {
			return err
		}
	}
	secrets, err := a.client.CoreV1().Secrets(a.namespace).List(ctx, opts)
	if err != nil {
		return err
	}
	for _, s := range secrets.Items {
		if !swarmUserObject(s.ObjectMeta) || s.Labels["com.docker.stack.namespace"] != stackName {
			continue
		}
		if err := a.ensureResourceUnused(ctx, "secret", s.Name); err != nil {
			return err
		}
		if err := a.checkIsolationLease(ctx); err != nil {
			return err
		}
		if err := a.client.CoreV1().Secrets(a.namespace).Delete(ctx, s.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &s.UID, ResourceVersion: &s.ResourceVersion}}); err != nil && !errors.IsNotFound(err) {
			return err
		}
	}
	configs, err := a.client.CoreV1().ConfigMaps(a.namespace).List(ctx, opts)
	if err != nil {
		return err
	}
	for _, c := range configs.Items {
		if !swarmUserObject(c.ObjectMeta) || c.Labels["com.docker.stack.namespace"] != stackName {
			continue
		}
		if err := a.ensureResourceUnused(ctx, "config", c.Name); err != nil {
			return err
		}
		if err := a.checkIsolationLease(ctx); err != nil {
			return err
		}
		if err := a.client.CoreV1().ConfigMaps(a.namespace).Delete(ctx, c.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &c.UID, ResourceVersion: &c.ResourceVersion}}); err != nil && !errors.IsNotFound(err) {
			return err
		}
	}
	return nil
}

func kubeNodeToSwarm(n corev1.Node, apiServerHost string) map[string]any {
	role := "worker"
	_, isControlPlane := n.Labels["node-role.kubernetes.io/control-plane"]
	_, isMaster := n.Labels["node-role.kubernetes.io/master"] // older clusters
	if isControlPlane || isMaster {
		role = "manager"
	}

	availability := "active"
	if n.Spec.Unschedulable {
		availability = "drain"
	}

	state := "ready"
	for _, c := range n.Status.Conditions {
		if c.Type == corev1.NodeReady && c.Status != corev1.ConditionTrue {
			state = "down"
		}
	}

	nodeID := swarmID(string(n.UID))

	return map[string]any{
		"ID":        nodeID,
		"Version":   map[string]any{"Index": uint64(1)},
		"CreatedAt": n.CreationTimestamp.UTC().Format("2006-01-02T15:04:05.000000000Z"),
		"UpdatedAt": n.CreationTimestamp.UTC().Format("2006-01-02T15:04:05.000000000Z"),
		"Spec": map[string]any{
			"Labels":       n.Labels,
			"Role":         role,
			"Availability": availability,
		},
		"Description": map[string]any{
			"Hostname": n.Name,
			"Platform": map[string]any{
				"Architecture": n.Status.NodeInfo.Architecture,
				"OS":           n.Status.NodeInfo.OperatingSystem,
			},
			"Resources": map[string]any{
				"NanoCPUs":    n.Status.Capacity.Cpu().MilliValue() * 1e6,
				"MemoryBytes": n.Status.Capacity.Memory().Value(),
			},
			"Engine": map[string]any{
				"EngineVersion": "d2k/" + n.Status.NodeInfo.KubeletVersion,
				// Plugins must be a flat array of {Type, Name} objects.
				// Portainer's NodeDetailsViewController calls transformPlugins()
				// which filters this array by Type — if missing, .filter() throws
				// "can't access property filter, t is undefined".
				"Plugins": []map[string]any{
					{"Type": "Network", "Name": "bridge"},
					{"Type": "Network", "Name": "host"},
					{"Type": "Network", "Name": "null"},
					{"Type": "Log", "Name": "json-file"},
				},
			},
		},
		"Status": map[string]any{
			"State": state,
			"Addr":  nodeAddress(n),
		},
		"ManagerStatus": managerStatus(n, role, apiServerHost),
	}
}

func nodeAddress(n corev1.Node) string {
	for _, addr := range n.Status.Addresses {
		if addr.Type == corev1.NodeInternalIP {
			return addr.Address
		}
	}
	return ""
}

func managerStatus(n corev1.Node, role, apiServerHost string) any {
	if role != "manager" {
		return nil
	}
	// A node is the leader if its internal IP (or external IP, as fallback)
	// matches the host d2k is using to reach the Kubernetes API server.
	// In a single control-plane cluster this is always true for the one manager.
	// In a multi-control-plane cluster only the node actually serving the API
	// gets Leader=true; the others are reachable managers but not leader.
	leader := false
	if apiServerHost != "" {
		for _, addr := range n.Status.Addresses {
			if (addr.Type == corev1.NodeInternalIP || addr.Type == corev1.NodeExternalIP) &&
				addr.Address == apiServerHost {
				leader = true
				break
			}
		}
		// Also match by hostname in case the API server URL uses a DNS name.
		if !leader && n.Name == apiServerHost {
			leader = true
		}
	}
	return map[string]any{
		"Leader":       leader,
		"Reachability": "reachable",
		"Addr":         nodeAddress(n),
	}
}

// serviceSpecLabels returns the Docker-facing labels for a service spec.
// It translates internal d2k label keys to Docker Swarm label keys so the
// CLI can find stack services by com.docker.stack.namespace.
func serviceSpecLabels(depLabels map[string]string) map[string]string {
	result := make(map[string]string, len(depLabels))
	for k, v := range depLabels {
		result[k] = v
	}
	// Expose stack identity under the Docker label key the CLI expects.
	if stack, ok := depLabels[types.LabelSwarmStack]; ok && stack != "" {
		result["com.docker.stack.namespace"] = stack
	}
	return result
}

// deploymentToSwarmService converts a Deployment to a Swarm service map,
// looking up the associated LoadBalancer Service to populate Endpoint.Ports
// with the external IP and published port mappings.
func (a *KubernetesDockerAdapter) deploymentToSwarmService(ctx context.Context, d appsv1.Deployment) map[string]any {
	serviceID := d.Annotations[types.AnnotationSwarmServiceID]
	if serviceID == "" {
		serviceID = swarmID(string(d.UID))
	}

	image := d.Annotations[types.AnnotationImageRef]
	var envSlice, command, args []string
	if c := workloadContainer(d.Name, d.Spec.Template.Spec.Containers); c != nil {
		command, args = c.Command, c.Args
		if image == "" {
			image = c.Image
		}
		for _, e := range c.Env {
			envSlice = append(envSlice, e.Name+"="+e.Value)
		}
	}

	replicas := int64(1)
	if d.Spec.Replicas != nil {
		replicas = int64(*d.Spec.Replicas)
	}
	// If a scale/update annotation is present, use it as the authoritative
	// replica count. This ensures ServiceInspect returns the correct value
	// immediately after an update, before Kubernetes propagates the change.
	// The annotation is only set by SwarmUpdateService so its presence always
	// represents an explicit user action — including scale-to-zero.
	if v := d.Annotations["d2k.portainer.io/desired-replicas"]; v != "" {
		var parsed int64
		if _, err := fmt.Sscan(v, &parsed); err == nil {
			replicas = parsed
		}
	}

	runningTasks := int64(d.Status.ReadyReplicas)

	// Use the last ready condition time as UpdatedAt so the CLI sees the
	// service as converged (UpdatedAt > CreatedAt).
	updatedAt := d.CreationTimestamp.UTC()
	for _, c := range d.Status.Conditions {
		if c.Type == "Available" && c.Status == "True" {
			if c.LastUpdateTime.After(updatedAt) {
				updatedAt = c.LastUpdateTime.UTC()
			}
		}
	}

	// UpdateStatus is only set during/after a service update (not on initial
	// creation). If present and "completed", the CLI progress loop exits
	// immediately on first poll - so we must not set it on new services.
	//
	// Rules:
	//   - update-in-progress annotation set -> "updating" (blocks CLI loop)
	//   - replicas not yet ready, no annotation -> nil (CLI polls tasks)
	//   - replicas ready AND annotation was previously set -> "completed"
	// UpdateStatus is only set when an explicit service update has been
	// requested (via SwarmUpdateService). New services always return nil
	// so the CLI drives convergence via task polling instead.
	// The "d2k.portainer.io/update-requested" annotation is set by
	// SwarmUpdateService and never by SwarmCreateService.
	var updateStatus map[string]any
	updateInProgress := d.Annotations["d2k.portainer.io/update-in-progress"] == "true"
	updateRequested := d.Annotations["d2k.portainer.io/update-requested"] == "true"
	allReady := d.Status.ReadyReplicas == d.Status.Replicas && d.Status.Replicas > 0

	if updateInProgress {
		updateStatus = map[string]any{
			"State":   "updating",
			"Message": "",
		}
	} else if updateRequested && allReady {
		// Update was explicitly requested and all replicas are ready.
		updateStatus = map[string]any{
			"State":       "completed",
			"CompletedAt": updatedAt.Format("2006-01-02T15:04:05.000000000Z"),
			"Message":     "",
		}
	}
	// else nil: new service or no update in flight - task polling drives convergence

	// Version.Index uses the deployment generation so it increments on each
	// update. The Docker CLI sends this back as a version check on updates.
	versionIndex := uint64(1)
	if d.Generation > 0 {
		versionIndex = uint64(d.Generation)
	}

	return map[string]any{
		"ID":        serviceID,
		"Version":   map[string]any{"Index": versionIndex},
		"CreatedAt": d.CreationTimestamp.UTC().Format("2006-01-02T15:04:05.000000000Z"),
		"UpdatedAt": updatedAt.Format("2006-01-02T15:04:05.000000000Z"),
		"Spec": map[string]any{
			"Name":   d.Labels[types.LabelSwarmService],
			"Labels": serviceSpecLabels(d.Labels),
			"TaskTemplate": map[string]any{
				"ContainerSpec": map[string]any{
					"Image":       image,
					"Command":     command,
					"Args":        args,
					"Env":         envSlice,
					"Healthcheck": deploymentHealthConfig(d),
				},
				// Networks: Portainer reads TaskTemplate.Networks to populate the
				// "Networks" panel in the service detail view.
				"Networks": a.swarmIsolationNetworkView(d),
			},
			"Mode": map[string]any{
				"Replicated": map[string]any{
					"Replicas": replicas,
				},
			},
			// Networks at the service spec level — also read by some Portainer versions.
			"Networks": a.swarmIsolationNetworkView(d),
			// EndpointSpec.Ports: Portainer service detail reads this to render
			// the "Published ports" panel. Populated from the LB Service if present.
			"EndpointSpec": a.swarmServiceEndpointSpec(ctx, d),
		},
		"ServiceStatus": map[string]any{
			"RunningTasks":   runningTasks,
			"DesiredTasks":   replicas,
			"CompletedTasks": 0,
		},
		"Endpoint": func() map[string]any {
			if d.Annotations[types.AnnotationEndpointMode] == "dnsrr" {
				return a.swarmServiceEndpointDNSRR(ctx, d)
			}
			return a.swarmServiceEndpoint(ctx, d)
		}(),
		"UpdateStatus": updateStatus, // nil on new services - CLI polls tasks instead
	}
}

// swarmServiceEndpoint looks up the LoadBalancer Service for a swarm service
// (named <service>-lb) and returns a Docker Endpoint map populated with the
// external IP and published port mappings. Falls back to empty arrays when no
// LB Service exists or the LB IP has not yet been assigned.
func (a *KubernetesDockerAdapter) swarmServiceEndpoint(ctx context.Context, d appsv1.Deployment) map[string]any {
	lbName := serviceName(d.Name) + "-lb"
	svc, err := a.client.CoreV1().Services(a.namespace).Get(ctx, lbName, metav1.GetOptions{})
	if err != nil || !serviceBoundToDeployment(svc, &d) {
		// No LB service — return empty endpoint.
		return map[string]any{
			"Spec":       map[string]any{},
			"Ports":      []any{},
			"VirtualIPs": []any{},
		}
	}

	// Extract the external IP assigned by the LB controller.
	externalIP := ""
	for _, ing := range svc.Status.LoadBalancer.Ingress {
		if ing.IP != "" {
			externalIP = ing.IP
			break
		}
		if ing.Hostname != "" {
			externalIP = ing.Hostname
			break
		}
	}

	// Build the Ports list in Docker Swarm wire format.
	var ports []any
	for _, p := range svc.Spec.Ports {
		proto := "tcp"
		if p.Protocol == corev1.ProtocolUDP {
			proto = "udp"
		}
		entry := map[string]any{
			"Protocol":      proto,
			"TargetPort":    int(p.TargetPort.IntVal),
			"PublishedPort": int(p.Port),
			"PublishMode":   "ingress",
		}
		ports = append(ports, entry)
	}
	if ports == nil {
		ports = []any{}
	}

	// VirtualIPs: Portainer reads Endpoint.VirtualIPs[].Addr to display the
	// service IP in the services list. Use the external LB IP if available.
	virtualIPs := []any{}
	if externalIP != "" {
		// Docker CLI parses VirtualIPs[].Addr with netip.ParsePrefix so it
		// must be CIDR notation. Use /32 for IPv4, /128 for IPv6.
		cidr := externalIP + "/32"
		if strings.Contains(externalIP, ":") {
			cidr = externalIP + "/128"
		}
		virtualIPs = []any{
			map[string]any{
				// NetworkID must match Spec.Networks[].Target so Portainer can
				// associate the IP with the namespace network name.
				// NetworkID matches Spec.Networks[].Target so Portainer associates the IP
				// with the service network in the detail panel.
				"NetworkID": networkIDForName(d.Name, a.namespace),
				"Addr":      cidr,
			},
		}
	}

	return map[string]any{
		// Spec.Ports: Portainer service detail panel reads EndpointSpec.Ports
		// to populate the "Published ports" section.
		"Spec": map[string]any{
			"Mode":  "vip",
			"Ports": ports,
		},
		"Ports":      ports,
		"VirtualIPs": virtualIPs,
	}
}

// swarmServiceEndpointDNSRR builds the Endpoint response for dnsrr/host-port
// services. Returns the individual node IPs where pods are running, with no
// VirtualIPs — matching Docker Swarm dnsrr behaviour where an external LB
// targets node IPs directly rather than a routing mesh VIP.
func (a *KubernetesDockerAdapter) swarmServiceEndpointDNSRR(ctx context.Context, d appsv1.Deployment) map[string]any {
	// Build published ports from hostPort entries on the container spec.
	var ports []any
	if c := workloadContainer(d.Name, d.Spec.Template.Spec.Containers); c != nil {
		for _, cp := range c.Ports {
			proto := "tcp"
			if cp.Protocol == corev1.ProtocolUDP {
				proto = "udp"
			}
			ports = append(ports, map[string]any{
				"Protocol":      proto,
				"TargetPort":    int(cp.ContainerPort),
				"PublishedPort": int(cp.HostPort),
				"PublishMode":   "host",
			})
		}
	}
	if ports == nil {
		ports = []any{}
	}

	// Look up pods to get the node IPs where this service is actually running.
	// These are the IPs an external LB should target.
	pods, err := a.client.CoreV1().Pods(a.namespace).List(ctx, metav1.ListOptions{
		LabelSelector: fmt.Sprintf("app=%s,%s=%s", d.Name, types.LabelSwarmManagedBy, types.LabelSwarmManagedByValue),
	})

	// Build per-node IP list — deduplicated since multiple pods may run on
	// the same node (though hostPort prevents that in practice).
	seen := map[string]bool{}
	var nodeIPs []any
	if err == nil {
		for _, p := range pods.Items {
			if p.Status.Phase != corev1.PodRunning {
				continue
			}
			nodeIP := p.Status.HostIP
			if nodeIP == "" || seen[nodeIP] {
				continue
			}
			seen[nodeIP] = true
			cidr := nodeIP + "/32"
			if strings.Contains(nodeIP, ":") {
				cidr = nodeIP + "/128"
			}
			// The README documents dnsrr endpoints as returning these node IPs, but
			// they are not returned; real Docker returns no VIPs for dnsrr. Left
			// for the Swarm phase to decide.
			nodeIPs = append(nodeIPs, map[string]any{ //nolint:staticcheck // see above
				"NetworkID": networkIDForName(d.Name, a.namespace),
				"Addr":      cidr,
			})
		}
	}
	return map[string]any{
		"Spec": map[string]any{
			"Mode":  "dnsrr",
			"Ports": ports,
		},
		"Ports":      ports,
		"VirtualIPs": []any{},
	}
}

// swarmServiceEndpointSpec returns the EndpointSpec block for the Spec field
// of a service inspect response. Portainer reads Spec.EndpointSpec.Ports to
// render the "Published ports" panel in the service detail view.
func (a *KubernetesDockerAdapter) swarmServiceEndpointSpec(ctx context.Context, d appsv1.Deployment) map[string]any {
	if d.Annotations[types.AnnotationEndpointMode] == "dnsrr" {
		ports := []any{}
		target := workloadContainerName(d.Name, d.Spec.Template.Spec.Containers)
		for _, c := range d.Spec.Template.Spec.Containers {
			if c.Name != target {
				continue
			}
			for _, cp := range c.Ports {
				proto := "tcp"
				if cp.Protocol == corev1.ProtocolUDP {
					proto = "udp"
				}
				ports = append(ports, map[string]any{
					"Protocol":      proto,
					"TargetPort":    int(cp.ContainerPort),
					"PublishedPort": int(cp.HostPort),
					"PublishMode":   "host",
				})
			}
		}
		return map[string]any{"Mode": "dnsrr", "Ports": ports}
	}

	lbName := serviceName(d.Name) + "-lb"
	svc, err := a.client.CoreV1().Services(a.namespace).Get(ctx, lbName, metav1.GetOptions{})
	if err != nil || !serviceBoundToDeployment(svc, &d) {
		return map[string]any{"Mode": "vip", "Ports": []any{}}
	}
	var ports []any
	for _, p := range svc.Spec.Ports {
		proto := "tcp"
		if p.Protocol == corev1.ProtocolUDP {
			proto = "udp"
		}
		ports = append(ports, map[string]any{
			"Protocol":      proto,
			"TargetPort":    int(p.TargetPort.IntVal),
			"PublishedPort": int(p.Port),
			"PublishMode":   "ingress",
		})
	}
	if ports == nil {
		ports = []any{}
	}
	return map[string]any{"Mode": "vip", "Ports": ports}
}

// kubePodToSwarmTask returns the Swarm task a pod runs. containerID is the
// Docker ID of the task's container: d2k lists a service's pods as one
// container, its Deployment's.
func kubePodToSwarmTask(p corev1.Pod, serviceID string, nodeSwarmID string, slot int, containerID string) map[string]any {
	// Only the task's container may establish task readiness. A healthy
	// injected sidecar is not evidence that the service itself is healthy.
	state := "preparing"
	target := p.Labels[types.LabelSwarmService]
	if target == "" {
		target = p.Labels["app"]
	}
	if target == "" && len(p.Spec.Containers) == 1 {
		target = p.Spec.Containers[0].Name
	}
	var taskStatus *corev1.ContainerStatus
	for i := range p.Status.ContainerStatuses {
		if p.Status.ContainerStatuses[i].Name == target {
			taskStatus = &p.Status.ContainerStatuses[i]
			break
		}
	}
	switch p.Status.Phase {
	case corev1.PodRunning:
		state = "starting"
		if taskStatus != nil && taskStatus.Ready && taskStatus.State.Running != nil && (!swarmHealthGateEnabled(p.Spec) || podHealthConditionReady(p)) {
			state = "running"
		}
	case corev1.PodFailed:
		state = "failed"
	case corev1.PodSucceeded:
		state = "complete"
	}
	desiredState := "running"
	if p.DeletionTimestamp != nil {
		state = "shutdown"
		desiredState = "shutdown"
	}

	// ContainerStatus for docker service ps error column.
	containerStatus := map[string]any{
		"ContainerID": containerID,
		"PID":         0,
		"ExitCode":    0,
	}
	statusErr := p.Status.Message
	if taskStatus != nil {
		cs := *taskStatus
		if cs.State.Terminated != nil {
			containerStatus["ExitCode"] = cs.State.Terminated.ExitCode
			statusErr = cs.State.Terminated.Message
		}
		if cs.State.Waiting != nil && cs.State.Waiting.Message != "" {
			statusErr = cs.State.Waiting.Message
		}
	}

	return map[string]any{
		"ID":        swarmID(string(p.UID)),
		"Version":   map[string]any{"Index": uint64(1)},
		"CreatedAt": p.CreationTimestamp.UTC().Format("2006-01-02T15:04:05.000000000Z"),
		"UpdatedAt": p.CreationTimestamp.UTC().Format("2006-01-02T15:04:05.000000000Z"),
		"Spec": map[string]any{
			"ContainerSpec": map[string]any{
				"Image": podImage(p),
			},
			"Placement": map[string]any{},
			"Networks":  []any{},
		},
		"ServiceID": serviceID,
		"Slot":      slot,
		"NodeID":    nodeSwarmID,
		"Status": map[string]any{
			"State":           state,
			"Message":         statusErr,
			"Err":             statusErr,
			"Timestamp":       p.CreationTimestamp.UTC().Format("2006-01-02T15:04:05.000000000Z"),
			"ContainerStatus": containerStatus,
			"PortStatus": func() map[string]any {
				var taskPorts []any
				for _, c := range p.Spec.Containers {
					if c.Name != target {
						continue
					}
					for _, cp := range c.Ports {
						if cp.HostPort == 0 {
							continue
						}
						proto := "tcp"
						if cp.Protocol == corev1.ProtocolUDP {
							proto = "udp"
						}
						taskPorts = append(taskPorts, map[string]any{
							"Protocol":      proto,
							"TargetPort":    int(cp.ContainerPort),
							"PublishedPort": int(cp.HostPort),
							"PublishMode":   "host",
						})
					}
				}
				if taskPorts == nil {
					taskPorts = []any{}
				}
				return map[string]any{"Ports": taskPorts}
			}(),
		},
		"DesiredState":        desiredState,
		"NetworksAttachments": []any{},
	}
}

func podImage(p corev1.Pod) string {
	if c := workloadContainer(swarmTargetContainerName(p), p.Spec.Containers); c != nil {
		return c.Image
	}
	return ""
}

// Internal state is not a Docker config or secret, even when it carries Swarm labels.
func reservedSwarmObjectName(name string) bool {
	return name == types.ConfigMapSwarmIdentity || name == TLSSecretName || name == ClientTLSSecretName || name == tlsBootstrapName ||
		strings.HasPrefix(name, "d2k-health-") || strings.HasPrefix(name, "d2k-network-")
}

func swarmUserObject(meta metav1.ObjectMeta) bool {
	name := meta.Annotations["d2k.portainer.io/swarm-name"]
	return meta.UID != "" && meta.DeletionTimestamp == nil && len(meta.OwnerReferences) == 0 &&
		!reservedSwarmObjectName(meta.Name) && meta.Labels[legacyNetworkStateLabel] != "true" &&
		meta.Labels[types.LabelManagedBy] == types.LabelManagedByValue && meta.Labels[types.LabelSwarmManagedBy] == types.LabelSwarmManagedByValue &&
		name != "" && sanitiseResourceName(name) == meta.Name
}

// swarmObjectName returns the Swarm name of a secret or config: the original
// name stored at create time, falling back to the Kubernetes name.
func swarmObjectName(meta metav1.ObjectMeta) string {
	if name := meta.Annotations["d2k.portainer.io/swarm-name"]; name != "" {
		return name
	}
	return meta.Name
}

// matchesSwarmListFilters applies secret/config list filters as swarmkit does:
// "name" and "id" match by prefix, "names" matches exactly, "label" by key[=value].
func matchesSwarmListFilters(args filters.Args, id, name string, labels map[string]string) bool {
	matchesPrefix := func(prefixes []string, s string) bool {
		return len(prefixes) == 0 || slices.ContainsFunc(prefixes, func(p string) bool { return strings.HasPrefix(s, p) })
	}
	names := args.Get("names")
	return matchesPrefix(args.Get("name"), name) &&
		matchesPrefix(args.Get("id"), id) &&
		(len(names) == 0 || slices.Contains(names, name)) &&
		args.MatchKVList("label", labels)
}

func kubeSecretToSwarm(s corev1.Secret) map[string]any {
	// Return the original Swarm name (which may contain underscores) so the
	// Docker CLI can match it against the name in the compose file.
	// We stored it in an annotation at create time; fall back to k8s name.
	name := s.Name
	if swarmName, ok := s.Annotations["d2k.portainer.io/swarm-name"]; ok && swarmName != "" {
		name = swarmName
	}
	return map[string]any{
		"ID":        swarmID(string(s.UID)),
		"Version":   map[string]any{"Index": uint64(1)},
		"CreatedAt": s.CreationTimestamp.UTC().Format("2006-01-02T15:04:05.000000000Z"),
		"UpdatedAt": s.CreationTimestamp.UTC().Format("2006-01-02T15:04:05.000000000Z"),
		"Spec": map[string]any{
			"Name":   name,
			"Labels": s.Labels,
		},
	}
}

func kubeConfigMapToSwarm(c corev1.ConfigMap) map[string]any {
	name := c.Name
	if swarmName, ok := c.Annotations["d2k.portainer.io/swarm-name"]; ok && swarmName != "" {
		name = swarmName
	}
	return map[string]any{
		"ID":        swarmID(string(c.UID)),
		"Version":   map[string]any{"Index": uint64(1)},
		"CreatedAt": c.CreationTimestamp.UTC().Format("2006-01-02T15:04:05.000000000Z"),
		"UpdatedAt": c.CreationTimestamp.UTC().Format("2006-01-02T15:04:05.000000000Z"),
		"Spec": map[string]any{
			"Name":   name,
			"Labels": c.Labels,
		},
	}
}

// swarmLabels merges caller-supplied labels with the d2k managed-by label.
// resolveSwarmService gives exact names and IDs precedence over unique ID
// prefixes. Ambiguous or invalid identities must never select a workload.
func (a *KubernetesDockerAdapter) resolveSwarmService(ctx context.Context, id string) (*appsv1.Deployment, error) {
	if id == "" {
		return nil, errdefs.InvalidParameter(fmt.Errorf("service reference is empty"))
	}
	deps, err := a.client.AppsV1().Deployments(a.namespace).List(ctx, metav1.ListOptions{
		LabelSelector: types.LabelSwarmManagedBy + "=" + types.LabelSwarmManagedByValue,
	})
	if err != nil {
		return nil, fmt.Errorf("unable to list deployments: %w", err)
	}
	var exact, prefix []*appsv1.Deployment
	for i := range deps.Items {
		d := &deps.Items[i]
		if d.UID == "" || d.DeletionTimestamp != nil || d.Labels[types.LabelManagedBy] != types.LabelManagedByValue {
			continue
		}
		serviceID, uidID := strings.ToUpper(serviceSwarmID(*d)), swarmID(string(d.UID))
		refID := strings.ToUpper(id)
		if id == d.Name || refID == serviceID || refID == uidID {
			exact = append(exact, d)
		} else if len(id) >= 4 && (strings.HasPrefix(serviceID, refID) || strings.HasPrefix(uidID, refID)) {
			prefix = append(prefix, d)
		}
	}
	if len(exact) == 0 {
		exact = prefix
	}
	switch len(exact) {
	case 0:
		return nil, errdefs.NotFound(fmt.Errorf("service %q not found", id))
	case 1:
		return exact[0], nil
	default:
		return nil, errdefs.Conflict(fmt.Errorf("service reference %q is ambiguous", id))
	}
}

func swarmLabels(extra map[string]string) map[string]string {
	labels := map[string]string{
		types.LabelManagedBy:      types.LabelManagedByValue,
		types.LabelSwarmManagedBy: types.LabelSwarmManagedByValue,
	}
	addDockerLabels(labels, extra)
	return labels
}

// sanitiseResourceName lowercases and sanitises a Swarm service name for use as
// a Kubernetes resource name: lowercase, underscores to hyphens, max 63 chars.
// injectQuotaDefaults inspects the namespace ResourceQuotas and ensures that
// requests.cpu and requests.memory are set on the ResourceRequirements when the
// quota enforces them. Without this, pods are rejected 403 Forbidden by the
// quota admission controller when the caller (Docker) did not specify resources.
//
// Strategy: inject small fixed defaults (10m CPU, 32Mi memory) when the quota
// requires the field to be present but the caller didn't set it. These values
// are intentionally minimal — the quota admission controller only requires the
// field to exist, not that it reflects actual consumption. The Kubernetes
// scheduler independently handles real placement based on node capacity.
// Already-set values from the caller are never overwritten.
func (a *KubernetesDockerAdapter) injectQuotaDefaults(ctx context.Context, reqs corev1.ResourceRequirements) (corev1.ResourceRequirements, error) {
	quotas, err := a.client.CoreV1().ResourceQuotas(a.namespace).List(ctx, metav1.ListOptions{})
	if err != nil || len(quotas.Items) == 0 {
		return reqs, nil
	}

	needsCPUReq, needsMemReq, needsCPULimit, needsMemLimit := false, false, false, false

	for _, q := range quotas.Items {
		if _, ok := q.Spec.Hard[corev1.ResourceRequestsCPU]; ok {
			needsCPUReq = true
		}
		if _, ok := q.Spec.Hard[corev1.ResourceRequestsMemory]; ok {
			needsMemReq = true
		}
		if _, ok := q.Spec.Hard[corev1.ResourceLimitsCPU]; ok {
			needsCPULimit = true
		}
		if _, ok := q.Spec.Hard[corev1.ResourceLimitsMemory]; ok {
			needsMemLimit = true
		}
	}

	// The API server sets a LimitRange's container defaults, which satisfy the
	// quota, on values that are unset only. Without the permission to read
	// them, d2k injects its own.
	if ranges, err := a.client.CoreV1().LimitRanges(a.namespace).List(ctx, metav1.ListOptions{}); err == nil {
		for _, lr := range ranges.Items {
			for _, item := range lr.Spec.Limits {
				if item.Type != corev1.LimitTypeContainer {
					continue
				}
				_, cpu := item.Default[corev1.ResourceCPU]
				_, mem := item.Default[corev1.ResourceMemory]
				_, cpuReq := item.DefaultRequest[corev1.ResourceCPU]
				_, memReq := item.DefaultRequest[corev1.ResourceMemory]
				needsCPULimit = needsCPULimit && !cpu
				needsMemLimit = needsMemLimit && !mem
				needsCPUReq = needsCPUReq && !cpuReq && !cpu
				needsMemReq = needsMemReq && !memReq && !mem
			}
		}
	}

	if !needsCPUReq && !needsMemReq && !needsCPULimit && !needsMemLimit {
		return reqs, nil
	}

	if needsCPUReq || needsMemReq {
		if reqs.Requests == nil {
			reqs.Requests = corev1.ResourceList{}
		}
	}

	if needsCPUReq {
		if _, alreadySet := reqs.Requests[corev1.ResourceCPU]; !alreadySet {
			value := resource.MustParse("10m")
			// Kubernetes itself would default the request down to a lower
			// caller-set limit; never inject a request above it.
			if limit, ok := reqs.Limits[corev1.ResourceCPU]; ok && limit.Cmp(value) < 0 {
				value = limit
			}
			reqs.Requests[corev1.ResourceCPU] = value
			log.Info().Str("context", "KubernetesAdapter").Any("namespace", a.namespace).Any("value", value.String()).Msg("Injected requests.cpu to satisfy namespace ResourceQuota")
		}
	}

	if needsMemReq {
		if _, alreadySet := reqs.Requests[corev1.ResourceMemory]; !alreadySet {
			value := resource.MustParse("32Mi")
			if limit, ok := reqs.Limits[corev1.ResourceMemory]; ok && limit.Cmp(value) < 0 {
				value = limit
			}
			reqs.Requests[corev1.ResourceMemory] = value
			log.Info().Str("context", "KubernetesAdapter").Any("namespace", a.namespace).Any("value", value.String()).Msg("Injected requests.memory to satisfy namespace ResourceQuota")
		}
	}

	// A quota enforcing limits.cpu/limits.memory is common on its own, to cap
	// usage without reserving it. The injected limit must be at least the
	// (possibly caller-set) request, or Kubernetes rejects the pod.
	if needsCPULimit || needsMemLimit {
		if reqs.Limits == nil {
			reqs.Limits = corev1.ResourceList{}
		}
	}

	if needsCPULimit {
		if _, alreadySet := reqs.Limits[corev1.ResourceCPU]; !alreadySet {
			limit := resource.MustParse("10m")
			if req, ok := reqs.Requests[corev1.ResourceCPU]; ok && req.Cmp(limit) > 0 {
				limit = req
			}
			reqs.Limits[corev1.ResourceCPU] = limit
			log.Info().Str("context", "KubernetesAdapter").Any("namespace", a.namespace).Any("value", limit.String()).Msg("Injected limits.cpu to satisfy namespace ResourceQuota")
		}
	}

	if needsMemLimit {
		if _, alreadySet := reqs.Limits[corev1.ResourceMemory]; !alreadySet {
			limit := resource.MustParse("32Mi")
			if req, ok := reqs.Requests[corev1.ResourceMemory]; ok && req.Cmp(limit) > 0 {
				limit = req
			}
			reqs.Limits[corev1.ResourceMemory] = limit
			log.Info().Str("context", "KubernetesAdapter").Any("namespace", a.namespace).Any("value", limit.String()).Msg("Injected limits.memory to satisfy namespace ResourceQuota")
		}
	}

	return reqs, nil
}

func sanitiseResourceName(name string) string {
	name = strings.ToLower(strings.ReplaceAll(name, "_", "-"))
	if len(name) > 63 {
		name = name[:63]
	}
	return strings.Trim(name, "-")
}

// intstrPtr returns a pointer to an IntOrString, needed for RollingUpdate fields.
func intstrPtr(v intstr.IntOrString) *intstr.IntOrString {
	return &v
}

// Bound synthetic task allocation even when a native writer bypasses API validation.
const (
	maxSwarmReplicas = 4096
	maxSwarmTasks    = 16384
)

func validateSwarmServiceSpec(spec swarmServiceSpec) error {
	if spec.Mode.Replicated != nil && (spec.Mode.Replicated.Replicas < 0 || spec.Mode.Replicated.Replicas > maxSwarmReplicas) {
		return errdefs.InvalidParameter(fmt.Errorf("replicas must be between 0 and %d", maxSwarmReplicas))
	}
	policy := spec.TaskTemplate.RestartPolicy
	if policy == nil {
		return nil
	}
	if (policy.Delay != nil && *policy.Delay < 0) || policy.MaxAttempts < 0 || policy.Window < 0 {
		return errdefs.InvalidParameter(fmt.Errorf("restart policy values cannot be negative"))
	}
	switch policy.Condition {
	case "", "any", "none", "on-failure":
		return nil
	default:
		return errdefs.InvalidParameter(fmt.Errorf("invalid restart condition %q", policy.Condition))
	}
}

// verifySwarmServiceUpdate refuses endpoint changes before mutating the
// Deployment. Omitted fields are unchanged; an explicit empty port list
// cannot silently remove an existing publication.
func (a *KubernetesDockerAdapter) verifySwarmServiceUpdate(ctx context.Context, d *appsv1.Deployment, spec swarmServiceSpec) error {
	cs := spec.TaskTemplate.ContainerSpec
	if spec.Mode.Global != nil {
		return errdefs.NotImplemented(fmt.Errorf("global service updates are not supported"))
	}
	if spec.Name != "" && spec.Name != d.Name && spec.Name != d.Annotations["d2k.portainer.io/swarm-original-name"] {
		return errdefs.NotImplemented(fmt.Errorf("service rename is not supported"))
	}
	if spec.Labels != nil && !maps.Equal(spec.Labels, serviceSpecLabels(d.Labels)) {
		return errdefs.NotImplemented(fmt.Errorf("service label updates require redeployment"))
	}
	if cs.Mounts != nil || cs.Secrets != nil || cs.Configs != nil || cs.User != "" ||
		cs.Dir != "" || len(spec.TaskTemplate.Placement.Constraints) != 0 ||
		spec.TaskTemplate.Resources.Limits.NanoCPUs != 0 || spec.TaskTemplate.Resources.Limits.MemoryBytes != 0 ||
		spec.TaskTemplate.Resources.Reservations.NanoCPUs != 0 || spec.TaskTemplate.Resources.Reservations.MemoryBytes != 0 ||
		spec.UpdateConfig.Parallelism != 0 || spec.UpdateConfig.Order != "" {
		return errdefs.NotImplemented(fmt.Errorf("mount, credential, user, directory, resource, placement and update-strategy changes require redeployment"))
	}

	currentMode := "vip"
	if d.Annotations[types.AnnotationEndpointMode] == "dnsrr" {
		currentMode = "dnsrr"
	}
	requestedMode := strings.ToLower(spec.EndpointSpec.Mode)
	if requestedMode != "" && requestedMode != "vip" && requestedMode != "dnsrr" {
		return errdefs.InvalidParameter(fmt.Errorf("unsupported endpoint mode %q", requestedMode))
	}
	for _, p := range spec.EndpointSpec.Ports {
		if strings.EqualFold(p.PublishMode, "host") {
			requestedMode = "dnsrr"
		}
	}
	if requestedMode != "" && requestedMode != currentMode {
		return errdefs.Conflict(fmt.Errorf("changing endpoint mode requires service recreation"))
	}
	if spec.EndpointSpec.Ports == nil {
		return nil
	}

	type portKey struct {
		protocol string
		target   int
		host     int
	}
	requested := map[portKey]int{}
	current := map[portKey]int{}
	for _, p := range spec.EndpointSpec.Ports {
		proto := strings.ToLower(p.Protocol)
		if proto == "" {
			proto = "tcp"
		}
		mode := strings.ToLower(p.PublishMode)
		if mode == "" {
			mode = "ingress"
		}
		if (proto != "tcp" && proto != "udp") || p.TargetPort < 1 || p.TargetPort > 65535 ||
			p.PublishedPort < 1 || p.PublishedPort > 65535 ||
			(currentMode == "dnsrr" && mode != "host") || (currentMode == "vip" && mode != "ingress") {
			return errdefs.InvalidParameter(fmt.Errorf("unsupported service update port mapping"))
		}
		requested[portKey{proto, p.TargetPort, p.PublishedPort}]++
	}
	if currentMode == "dnsrr" {
		c := workloadContainer(d.Name, d.Spec.Template.Spec.Containers)
		if c == nil {
			return errdefs.Conflict(fmt.Errorf("service has no unambiguous application container"))
		}
		for _, p := range c.Ports {
			if p.HostPort != 0 {
				proto := strings.ToLower(string(p.Protocol))
				if proto == "" {
					proto = "tcp"
				}
				current[portKey{proto, int(p.ContainerPort), int(p.HostPort)}]++
			}
		}
	} else {
		svc, err := a.client.CoreV1().Services(a.namespace).Get(ctx, serviceName(d.Name)+"-lb", metav1.GetOptions{})
		if err != nil && !errors.IsNotFound(err) {
			return err
		}
		if err == nil {
			if !serviceBoundToDeployment(svc, d) || svc.Spec.Type != corev1.ServiceTypeLoadBalancer || svc.DeletionTimestamp != nil {
				return errdefs.Conflict(fmt.Errorf("service publication is not owned or compatible"))
			}
			for _, p := range svc.Spec.Ports {
				if p.TargetPort.Type != intstr.Int {
					return errdefs.Conflict(fmt.Errorf("service publication target is not a numeric port"))
				}
				proto := strings.ToLower(string(p.Protocol))
				if proto == "" {
					proto = "tcp"
				}
				current[portKey{proto, int(p.TargetPort.IntVal), int(p.Port)}]++
			}
		}
	}
	if !maps.Equal(current, requested) {
		return errdefs.Conflict(fmt.Errorf("changing published ports requires service recreation"))
	}
	return nil
}

// applySwarmServiceUpdate is replayed against the latest resource version,
// never against a snapshot of an earlier service generation.
func applySwarmServiceUpdate(target *appsv1.Deployment, spec swarmServiceSpec) error {
	c, err := swarmServiceContainer(target)
	if err != nil {
		return err
	}
	if target.Annotations == nil {
		target.Annotations = map[string]string{}
	}
	cs := spec.TaskTemplate.ContainerSpec
	if cs.Command != nil {
		c.Command = cs.Command
	}
	if cs.Args != nil {
		c.Args = cs.Args
	}
	if cs.Image != "" {
		c.Image = cs.Image
		target.Annotations[types.AnnotationImageRef] = cs.Image
	}
	if cs.Env != nil {
		c.Env = nil
		for _, e := range cs.Env {
			if k, v, ok := strings.Cut(e, "="); ok {
				c.Env = append(c.Env, corev1.EnvVar{Name: k, Value: v})
			}
		}
	}
	if cs.Healthcheck != nil {
		if err := storeDockerHealthConfig(target.Annotations, cs.Healthcheck); err != nil {
			return err
		}
		c.ReadinessProbe, _ = healthProbe(cs.Healthcheck)
	}
	if spec.Mode.Replicated != nil {
		r := int32(spec.Mode.Replicated.Replicas)
		target.Spec.Replicas = &r
		target.Annotations["d2k.portainer.io/desired-replicas"] = fmt.Sprintf("%d", r)
	}
	delete(target.Annotations, "d2k.portainer.io/update-in-progress")
	delete(target.Annotations, "d2k.portainer.io/update-requested")
	return nil
}
