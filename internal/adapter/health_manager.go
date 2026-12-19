package adapter

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	dockcontainer "github.com/moby/moby/api/types/container"
	"github.com/rs/zerolog/log"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilexec "k8s.io/client-go/util/exec"

	"github.com/portainer/d2k/internal/types"
)

const (
	healthManagerReconcileInterval = time.Second
	dockerDefaultStartInterval     = 5 * time.Second
	dockerHealthMaxLogEntries      = 5
	dockerHealthMaxOutputBytes     = 4096
	dockerDefaultSwarmRestartDelay = 5 * time.Second
	dockerHealthExecSetupTimeout   = 30 * time.Second
)

type healthCommandExecFunc func(
	ctx context.Context,
	podName string,
	containerName string,
	command []string,
	stdout io.Writer,
	stderr io.Writer,
) error

type healthMonitorRegistration struct {
	cancel      context.CancelFunc
	token       uint64
	podUID      string
	containerID string
}

type healthMonitorOwner struct {
	key         string
	token       uint64
	containerID string
}

type dockerHealthState struct {
	Health       dockcontainer.Health
	StartedAt    time.Time
	UpdatedAt    time.Time
	MonitorKey   string
	MonitorToken uint64
	ContainerID  string
}

type dockerHealthMonitorSpec struct {
	Key                 string
	PodUID              string
	PodName             string
	ContainerName       string
	ContainerID         string
	DeploymentName      string
	StartedAt           time.Time
	Healthcheck         dockcontainer.HealthConfig
	Swarm               bool
	Slot                int
	ActivationNotBefore time.Time
	HealthConfigJSON    string
	RestartPolicyJSON   string
}

type swarmHealthRestartPolicy struct {
	Condition   string        `json:"condition"`
	Delay       time.Duration `json:"delay"`
	MaxAttempts int64         `json:"maxAttempts"`
	Window      time.Duration `json:"window"`
}

func defaultSwarmHealthRestartPolicy() swarmHealthRestartPolicy {
	return swarmHealthRestartPolicy{
		Condition: "any",
		Delay:     dockerDefaultSwarmRestartDelay,
	}
}

func decodeSwarmHealthRestartPolicyStrict(raw string) (swarmHealthRestartPolicy, error) {
	policy := defaultSwarmHealthRestartPolicy()
	if raw == "" {
		return policy, nil
	}
	if err := json.Unmarshal([]byte(raw), &policy); err != nil {
		return swarmHealthRestartPolicy{}, fmt.Errorf("%w: invalid Swarm restart policy: %v", errCorruptSwarmHealthState, err)
	}
	switch policy.Condition {
	case "", "any":
		policy.Condition = "any"
	case "on-failure", "none":
	default:
		return swarmHealthRestartPolicy{}, fmt.Errorf("%w: invalid Swarm restart condition %q", errCorruptSwarmHealthState, policy.Condition)
	}
	if policy.Delay < 0 || policy.MaxAttempts < 0 || policy.Window < 0 {
		return swarmHealthRestartPolicy{}, fmt.Errorf("%w: invalid negative Swarm restart-policy value", errCorruptSwarmHealthState)
	}
	return policy, nil
}

func decodeSwarmHealthRestartPolicy(raw string) swarmHealthRestartPolicy {
	policy, err := decodeSwarmHealthRestartPolicyStrict(raw)
	if err != nil {
		return swarmHealthRestartPolicy{Condition: "none"}
	}
	return policy
}

// StartHealthManager starts d2k's Docker-compatible health monitor. Health
// management is single-active per namespace; a Kubernetes Lease prevents
// multiple d2k processes from running duplicate probes/replacements.
func (a *KubernetesDockerAdapter) StartHealthManager(parent context.Context) error {
	a.healthLifecycleMu.Lock()
	defer a.healthLifecycleMu.Unlock()
	a.healthMu.Lock()
	if a.healthCancel != nil {
		a.healthMu.Unlock()
		return nil
	}
	a.healthMu.Unlock()

	// A new start gets a new fencing identity, even on the same adapter.
	a.healthLeaseID = newHealthManagerIdentity()
	leaseCtx, cancelLease := context.WithTimeout(parent, 5*time.Second)
	defer cancelLease()
	if err := a.acquireHealthManagerLease(leaseCtx); err != nil {
		return err
	}
	// Renew throughout startup: resetting many Pods may exceed one Lease period.
	ctx, cancel := context.WithCancel(parent)
	a.healthLeaseDone = make(chan struct{})
	go func() {
		defer close(a.healthLeaseDone)
		a.runHealthManagerLease(ctx, cancel)
	}()
	resetCtx, resetCancel := context.WithTimeout(ctx, 30*time.Second)
	err := a.resetSwarmHealthGates(resetCtx)
	if err == nil {
		err = resetCtx.Err()
	}
	resetCancel()
	if err != nil {
		cancel()
		<-a.healthLeaseDone
		releaseCtx, done := context.WithTimeout(context.Background(), 5*time.Second)
		defer done()
		a.releaseHealthManagerLease(releaseCtx)
		return err
	}

	a.healthMu.Lock()
	a.healthCancel = cancel
	if a.healthStates == nil {
		a.healthStates = map[string]*dockerHealthState{}
	}
	if a.healthMonitors == nil {
		a.healthMonitors = map[string]*healthMonitorRegistration{}
	}
	if a.healthCurrent == nil {
		a.healthCurrent = map[string]healthMonitorOwner{}
	}
	a.healthMu.Unlock()

	a.healthLoopDone = make(chan struct{})
	go func() {
		defer close(a.healthLoopDone)
		a.runHealthManager(ctx)
	}()
	return nil
}

func (a *KubernetesDockerAdapter) StopHealthManager() {
	a.healthLifecycleMu.Lock()
	defer a.healthLifecycleMu.Unlock()
	a.healthMu.Lock()
	cancel := a.healthCancel
	a.healthMu.Unlock()
	if cancel == nil {
		return
	}
	cancel()
	<-a.healthLoopDone
	<-a.healthLeaseDone
	a.healthWorkers.Wait()
	a.healthMu.Lock()
	a.healthCancel = nil
	a.healthStates = nil
	a.healthMonitors = nil
	a.healthCurrent = nil
	a.healthMu.Unlock()
	// No monitor may reopen a gate now. Withdraw readiness before releasing
	// a still-owned Lease; never clear a successor's health conditions.
	ctx, done := context.WithTimeout(context.Background(), 10*time.Second)
	if err := a.renewHealthManagerLease(ctx); err != nil {
		log.Warn().Err(err).Msg("Unable to renew health lease for shutdown readiness withdrawal")
	} else if err := a.resetSwarmHealthGates(ctx); err != nil {
		log.Warn().Err(err).Msg("Unable to withdraw all health readiness gates during shutdown")
	}
	done()
	releaseCtx, releaseDone := context.WithTimeout(context.Background(), 5*time.Second)
	defer releaseDone()
	a.releaseHealthManagerLease(releaseCtx)
}

func (a *KubernetesDockerAdapter) runHealthManager(ctx context.Context) {
	ticker := time.NewTicker(healthManagerReconcileInterval)
	defer ticker.Stop()

	for {
		if err := a.reconcileSwarmHealthLifecycle(ctx); err != nil {
			log.Warn().Err(err).Msg("Swarm health lifecycle reconciliation failed")
		}
		if err := a.reconcileHealthMonitors(ctx); err != nil {
			log.Warn().Err(err).Msg("health monitor reconciliation failed")
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (a *KubernetesDockerAdapter) reconcileHealthMonitors(ctx context.Context) error {
	deployments, err := a.client.AppsV1().Deployments(a.namespace).List(ctx, metav1.ListOptions{
		LabelSelector: types.LabelManagedBy + "=" + types.LabelManagedByValue,
	})
	if err != nil {
		return fmt.Errorf("unable to list healthchecked deployments: %w", err)
	}

	desiredMonitors := map[string]struct{}{}
	desiredPods := map[string]struct{}{}

	var firstErr error
	for _, deployment := range deployments.Items {
		if deployment.Labels[types.LabelSwarmManagedBy] != types.LabelSwarmManagedByValue {
			continue
		}
		pods, err := a.ownedSwarmPods(ctx, deployment)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		gated := swarmHealthGateEnabled(deployment.Spec.Template.Spec)
		for _, pod := range pods.Items {
			gated = gated || swarmHealthGateEnabled(pod.Spec)
		}
		if !gated {
			continue
		}
		// Invalid service metadata is not a disabled healthcheck. Withdraw
		// existing gates and cancel workers instead of silently leaving True.
		if swarmHealthGateEnabled(deployment.Spec.Template.Spec) {
			configErr := validateGatedDeploymentHealth(deployment)
			if configErr != nil {
				a.withdrawSwarmHealthGates(ctx, pods.Items, "HealthMetadataInvalid", configErr.Error())
				if firstErr == nil {
					firstErr = configErr
				}
				continue
			}
		}
		lifecycle, _, err := a.loadSwarmHealthLifecycleState(ctx, deployment)
		if err != nil {
			a.withdrawSwarmHealthGates(ctx, pods.Items, "HealthStateInvalid", err.Error())
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		for _, pod := range pods.Items {
			if !swarmHealthGateEnabled(pod.Spec) || pod.DeletionTimestamp != nil {
				continue
			}
			hc, configErr := decodeDockerHealthConfig(pod.Annotations, pod.Name)
			if configErr == nil && !healthcheckEnabled(hc) {
				configErr = fmt.Errorf("health-gated Pod has no revision-local executable healthcheck")
			}
			if configErr == nil {
				_, configErr = decodeSwarmHealthRestartPolicyStrict(pod.Annotations[types.AnnotationSwarmRestartPolicy])
			}
			if configErr != nil {
				a.withdrawSwarmHealthGates(ctx, []corev1.Pod{pod}, "HealthMetadataInvalid", configErr.Error())
				if firstErr == nil {
					firstErr = configErr
				}
				continue
			}
			status, ok := containerStatusByName(pod, deployment.Name)
			slot := lifecycle.slotForPodUID(string(pod.UID))
			if pod.Status.Phase != corev1.PodRunning || !ok || status.State.Running == nil || status.ContainerID == "" || slot == nil || slot.CurrentContainerID != status.ContainerID {
				a.withdrawSwarmHealthGates(ctx, []corev1.Pod{pod}, "HealthStarting", "task runtime is not yet assigned and running")
				continue
			}

			activationNotBefore := time.Time{}
			if slot.ActivationNotBefore > 0 {
				activationNotBefore = time.Unix(0, slot.ActivationNotBefore)
			}
			rawHealth := pod.Annotations[types.AnnotationHealthcheck]
			rawPolicy := pod.Annotations[types.AnnotationSwarmRestartPolicy]
			key := fmt.Sprintf("%s/%s/%x", pod.UID, status.ContainerID, sha256.Sum256([]byte(rawHealth+"\x00"+rawPolicy)))
			desiredMonitors[key] = struct{}{}
			desiredPods[string(pod.UID)] = struct{}{}

			hcCopy := *hc
			hcCopy.Test = append([]string{}, hc.Test...)
			spec := dockerHealthMonitorSpec{
				Key:                 key,
				PodUID:              string(pod.UID),
				PodName:             pod.Name,
				ContainerName:       deployment.Name,
				ContainerID:         status.ContainerID,
				DeploymentName:      deployment.Name,
				StartedAt:           status.State.Running.StartedAt.Time,
				Healthcheck:         hcCopy,
				Swarm:               true,
				Slot:                slot.Slot,
				ActivationNotBefore: activationNotBefore,
				HealthConfigJSON:    rawHealth,
				RestartPolicyJSON:   rawPolicy,
			}
			a.ensureHealthMonitor(ctx, spec)
		}
	}

	a.healthMu.Lock()
	for key, registration := range a.healthMonitors {
		if _, keep := desiredMonitors[key]; keep {
			continue
		}
		if registration != nil && registration.cancel != nil {
			registration.cancel()
		}
		// Ownership-aware deferred teardown removes the registration. Keeping it
		// here prevents a transient desired-set gap from launching an overlapping
		// monitor before the cancelled goroutine has actually exited.
	}
	for podUID := range a.healthStates {
		if _, keep := desiredPods[podUID]; keep {
			continue
		}
		if owner, ok := a.healthCurrent[podUID]; !ok || a.healthMonitors[owner.key] == nil {
			delete(a.healthStates, podUID)
			delete(a.healthCurrent, podUID)
		}
	}
	a.healthMu.Unlock()

	return firstErr
}

func (a *KubernetesDockerAdapter) ensureHealthMonitor(parent context.Context, spec dockerHealthMonitorSpec) {
	a.healthMu.Lock()
	if _, exists := a.healthMonitors[spec.Key]; exists {
		a.healthMu.Unlock()
		return
	}

	a.healthNextToken++
	token := a.healthNextToken
	if previous, ok := a.healthCurrent[spec.PodUID]; ok && previous.key != spec.Key {
		if registration := a.healthMonitors[previous.key]; registration != nil && registration.cancel != nil {
			registration.cancel()
		}
	}

	ctx, cancel := context.WithCancel(parent)
	a.healthMonitors[spec.Key] = &healthMonitorRegistration{
		cancel:      cancel,
		token:       token,
		podUID:      spec.PodUID,
		containerID: spec.ContainerID,
	}
	a.healthCurrent[spec.PodUID] = healthMonitorOwner{
		key:         spec.Key,
		token:       token,
		containerID: spec.ContainerID,
	}

	state := &dockerHealthState{
		Health: dockcontainer.Health{
			Status:        dockcontainer.Starting,
			FailingStreak: 0,
			Log:           []*dockcontainer.HealthcheckResult{},
		},
		StartedAt:    spec.StartedAt,
		UpdatedAt:    time.Now(),
		MonitorKey:   spec.Key,
		MonitorToken: token,
		ContainerID:  spec.ContainerID,
	}
	a.healthStates[spec.PodUID] = cloneDockerHealthState(state)
	a.healthMu.Unlock()

	a.healthWorkers.Add(1)
	go func() {
		defer a.healthWorkers.Done()
		defer a.releaseHealthMonitorRegistration(spec.Key, spec.PodUID, token)
		a.monitorDockerHealth(ctx, spec, token, state)
	}()
}

func (a *KubernetesDockerAdapter) releaseHealthMonitorRegistration(key, podUID string, token uint64) {
	a.healthMu.Lock()
	defer a.healthMu.Unlock()
	if current := a.healthMonitors[key]; current != nil && current.token == token {
		delete(a.healthMonitors, key)
	}
	if owner, ok := a.healthCurrent[podUID]; ok && owner.key == key && owner.token == token {
		delete(a.healthCurrent, podUID)
	}
}

func (a *KubernetesDockerAdapter) monitorOwns(spec dockerHealthMonitorSpec, token uint64) bool {
	a.healthMu.RLock()
	defer a.healthMu.RUnlock()
	registration := a.healthMonitors[spec.Key]
	owner, ok := a.healthCurrent[spec.PodUID]
	return registration != nil &&
		registration.token == token &&
		registration.containerID == spec.ContainerID &&
		ok &&
		owner.key == spec.Key &&
		owner.token == token &&
		owner.containerID == spec.ContainerID
}

func (a *KubernetesDockerAdapter) monitorDockerHealth(
	ctx context.Context,
	spec dockerHealthMonitorSpec,
	token uint64,
	state *dockerHealthState,
) {
	if spec.Swarm {
		_ = a.setPodHealthConditionForMonitor(ctx, spec, token, corev1.ConditionFalse, "HealthStarting", "Docker healthcheck is starting")
	}

	for {
		wait := nextDockerHealthInterval(&spec.Healthcheck, state.Health.Status, spec.StartedAt, time.Now())
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}

		if err := a.verifyHealthMonitorRuntime(ctx, spec, token); err != nil {
			return
		}
		result := a.runDockerHealthCommand(ctx, spec)
		if ctx.Err() != nil || !a.monitorOwns(spec, token) {
			return
		}

		applyDockerHealthResult(state, &spec.Healthcheck, result)
		if !a.storeDockerHealthState(spec, token, state) {
			return
		}

		if spec.Swarm {
			switch state.Health.Status {
			case dockcontainer.Healthy:
				if !spec.ActivationNotBefore.IsZero() && time.Now().Before(spec.ActivationNotBefore) {
					_ = a.setPodHealthConditionForMonitor(ctx, spec, token, corev1.ConditionFalse, "RestartDelay", "Swarm restart delay has not elapsed")
				} else {
					_ = a.setPodHealthConditionForMonitor(ctx, spec, token, corev1.ConditionTrue, "HealthHealthy", "Docker healthcheck is healthy")
				}
			case dockcontainer.Unhealthy:
				_ = a.setPodHealthConditionForMonitor(ctx, spec, token, corev1.ConditionFalse, "HealthUnhealthy", "Docker healthcheck is unhealthy")
				// Replacement is owned by the durable lifecycle reconciler. Stop
				// probing this failed task but keep its final health state until
				// the Pod disappears or this monitor is cancelled.
				<-ctx.Done()
				return
			default:
				_ = a.setPodHealthConditionForMonitor(ctx, spec, token, corev1.ConditionFalse, "HealthStarting", "Docker healthcheck is starting")
			}
		}
	}
}

func nextDockerHealthInterval(hc *dockcontainer.HealthConfig, status dockcontainer.HealthStatus, startedAt, now time.Time) time.Duration {
	interval := hc.Interval
	if interval == 0 {
		interval = defaultHealthInterval
	}
	startPeriod := hc.StartPeriod
	if startPeriod <= 0 || now.Sub(startedAt) >= startPeriod || status != dockcontainer.Starting {
		return interval
	}
	startInterval := hc.StartInterval
	if startInterval == 0 {
		startInterval = dockerDefaultStartInterval
	}
	// Moby chooses the start interval at the end of the preceding probe and
	// does not clamp the timer to the exact start-period boundary.
	return startInterval
}

func applyDockerHealthResult(state *dockerHealthState, hc *dockcontainer.HealthConfig, result *dockcontainer.HealthcheckResult) {
	if len(state.Health.Log) >= dockerHealthMaxLogEntries {
		copy(state.Health.Log, state.Health.Log[len(state.Health.Log)+1-dockerHealthMaxLogEntries:])
		state.Health.Log = state.Health.Log[:dockerHealthMaxLogEntries-1]
	}
	state.Health.Log = append(state.Health.Log, result)

	if result.ExitCode == 0 {
		state.Health.FailingStreak = 0
		state.Health.Status = dockcontainer.Healthy
		state.UpdatedAt = result.End
		return
	}

	increment := true
	if state.Health.Status == dockcontainer.Starting && hc.StartPeriod > 0 {
		if result.Start.Sub(state.StartedAt) < hc.StartPeriod {
			increment = false
		}
	}
	if increment {
		state.Health.FailingStreak++
		retries := hc.Retries
		if retries <= 0 {
			retries = defaultHealthRetries
		}
		if state.Health.FailingStreak >= retries {
			state.Health.Status = dockcontainer.Unhealthy
		}
	}
	state.UpdatedAt = result.End
}

func (a *KubernetesDockerAdapter) runDockerHealthCommand(ctx context.Context, spec dockerHealthMonitorSpec) *dockcontainer.HealthcheckResult {
	return a.runDockerHealthCommandWithSetupBudget(ctx, spec, dockerHealthExecSetupTimeout)
}

func (a *KubernetesDockerAdapter) runDockerHealthCommandWithSetupBudget(
	ctx context.Context,
	spec dockerHealthMonitorSpec,
	setupBudget time.Duration,
) *dockcontainer.HealthcheckResult {
	start := time.Now()
	result := &dockcontainer.HealthcheckResult{Start: start}

	command, disabled, _, err := dockerHealthCommand(spec.Healthcheck.Test)
	if err != nil || disabled || len(command) == 0 {
		result.End = time.Now()
		result.ExitCode = -1
		if err != nil {
			result.Output = err.Error()
		} else {
			result.Output = "healthcheck command is unavailable"
		}
		return result
	}

	probeTimeout := spec.Healthcheck.Timeout
	if probeTimeout == 0 {
		probeTimeout = defaultHealthTimeout
	}

	// Kubernetes remote exec does not expose Moby's process-start notification.
	// Give exec establishment its own 30s budget before the configured command
	// timeout. This avoids charging normal API/kubelet setup latency entirely
	// against Docker's probe timeout, while remaining bounded if setup wedges.
	totalBudget := setupBudget + probeTimeout
	probeCtx, cancel := context.WithTimeout(ctx, totalBudget)
	defer cancel()

	output := &healthOutputBuffer{limit: dockerHealthMaxOutputBytes}
	if a.healthExec != nil {
		err = a.healthExec(probeCtx, spec.PodName, spec.ContainerName, command, output, output)
	} else {
		err = a.execInPod(probeCtx, spec.PodName, spec.ContainerName, command, nil, output, output, false)
	}
	result.End = time.Now()
	result.Output = output.String()

	if err == nil {
		result.ExitCode = 0
		return result
	}

	if errors.Is(probeCtx.Err(), context.DeadlineExceeded) {
		result.ExitCode = -1
		if result.Output != "" {
			result.Output = fmt.Sprintf("Health check exceeded timeout (%v): %s", probeTimeout, result.Output)
		} else {
			result.Output = fmt.Sprintf("Health check exceeded timeout (%v)", probeTimeout)
		}
		return result
	}

	result.ExitCode = -1
	var exitErr utilexec.ExitError
	if errors.As(err, &exitErr) {
		result.ExitCode = exitErr.ExitStatus()
	}
	if result.Output == "" {
		result.Output = err.Error()
	}
	return result
}

type healthOutputBuffer struct {
	mu        sync.Mutex
	buf       bytes.Buffer
	limit     int
	truncated bool
}

func (b *healthOutputBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.limit > b.buf.Len() {
		remaining := b.limit - b.buf.Len()
		keep := len(p)
		if keep > remaining {
			keep = remaining
		}
		if keep > 0 {
			_, _ = b.buf.Write(p[:keep])
		}
		if keep < len(p) {
			b.truncated = true
		}
	} else if len(p) > 0 {
		b.truncated = true
	}
	return len(p), nil
}

func (b *healthOutputBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := b.buf.String()
	if b.truncated {
		out += "..."
	}
	return out
}

func (a *KubernetesDockerAdapter) storeDockerHealthState(
	spec dockerHealthMonitorSpec,
	token uint64,
	state *dockerHealthState,
) bool {
	a.healthMu.Lock()
	defer a.healthMu.Unlock()
	registration := a.healthMonitors[spec.Key]
	owner, ok := a.healthCurrent[spec.PodUID]
	if registration == nil || registration.token != token ||
		!ok || owner.key != spec.Key || owner.token != token || owner.containerID != spec.ContainerID {
		return false
	}
	if a.healthStates == nil {
		a.healthStates = map[string]*dockerHealthState{}
	}
	a.healthStates[spec.PodUID] = cloneDockerHealthState(state)
	return true
}

func (a *KubernetesDockerAdapter) healthStateForPod(pod corev1.Pod) *dockcontainer.Health {
	target := swarmTargetContainerName(pod)
	if target == "" {
		return nil
	}
	status, ok := containerStatusByName(pod, target)
	if !ok || status.ContainerID == "" || status.State.Running == nil {
		return nil
	}

	a.healthMu.RLock()
	state := a.healthStates[string(pod.UID)]
	cloned := cloneDockerHealthState(state)
	a.healthMu.RUnlock()
	if cloned == nil || cloned.ContainerID != status.ContainerID {
		return nil
	}
	return &cloned.Health
}

func cloneDockerHealthState(state *dockerHealthState) *dockerHealthState {
	if state == nil {
		return nil
	}
	copyState := *state
	copyState.Health.Log = make([]*dockcontainer.HealthcheckResult, 0, len(state.Health.Log))
	for _, entry := range state.Health.Log {
		if entry == nil {
			copyState.Health.Log = append(copyState.Health.Log, nil)
			continue
		}
		entryCopy := *entry
		copyState.Health.Log = append(copyState.Health.Log, &entryCopy)
	}
	return &copyState
}

func containerStatusByName(pod corev1.Pod, name string) (*corev1.ContainerStatus, bool) {
	for i := range pod.Status.ContainerStatuses {
		if pod.Status.ContainerStatuses[i].Name == name {
			return &pod.Status.ContainerStatuses[i], true
		}
	}
	return nil, false
}

func podHealthConditionReady(pod corev1.Pod) bool {
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodConditionType(types.HealthReadinessGate) {
			return condition.Status == corev1.ConditionTrue
		}
	}
	return false
}

func (a *KubernetesDockerAdapter) verifyHealthMonitorRuntime(ctx context.Context, spec dockerHealthMonitorSpec, token uint64) error {
	if err := a.checkHealthLease(ctx); err != nil {
		return err
	}
	pod, err := a.client.CoreV1().Pods(a.namespace).Get(ctx, spec.PodName, metav1.GetOptions{})
	if err != nil {
		return err
	}
	return a.validateHealthMonitorPod(pod, spec, token)
}

func (a *KubernetesDockerAdapter) validateHealthMonitorPod(pod *corev1.Pod, spec dockerHealthMonitorSpec, token uint64) error {
	if !a.monitorOwns(spec, token) || string(pod.UID) != spec.PodUID || pod.DeletionTimestamp != nil {
		return context.Canceled
	}
	if spec.Swarm && (!swarmHealthGateEnabled(pod.Spec) || pod.Annotations[types.AnnotationHealthcheck] != spec.HealthConfigJSON || pod.Annotations[types.AnnotationSwarmRestartPolicy] != spec.RestartPolicyJSON) {
		return context.Canceled
	}
	cs, ok := containerStatusByName(*pod, spec.ContainerName)
	if !ok || cs.ContainerID != spec.ContainerID || cs.State.Running == nil {
		return context.Canceled
	}
	return nil
}

func (a *KubernetesDockerAdapter) setPodHealthConditionForMonitor(
	ctx context.Context,
	spec dockerHealthMonitorSpec,
	token uint64,
	status corev1.ConditionStatus,
	reason string,
	message string,
) error {
	return a.updatePodHealthCondition(ctx, spec.PodName, spec.PodUID, status, reason, message, func(pod *corev1.Pod) error {
		return a.validateHealthMonitorPod(pod, spec, token)
	})
}

func (a *KubernetesDockerAdapter) setPodHealthCondition(
	ctx context.Context,
	podName string,
	status corev1.ConditionStatus,
	reason string,
	message string,
) error {
	return a.setPodHealthConditionForUID(ctx, podName, "", status, reason, message)
}

// setPodHealthConditionForUID fences Pod status mutation against name reuse.
// UpdateStatus carries the fetched ResourceVersion, so an intervening
// replacement returns a conflict; retries re-check the expected UID.
func (a *KubernetesDockerAdapter) setPodHealthConditionForUID(
	ctx context.Context,
	podName, expectedUID string,
	status corev1.ConditionStatus,
	reason string,
	message string,
) error {
	return a.updatePodHealthCondition(ctx, podName, expectedUID, status, reason, message, nil)
}

// updatePodHealthCondition repeats identity and leadership checks on every
// resourceVersion conflict. A prior successful GET is not a mutation fence.
func (a *KubernetesDockerAdapter) updatePodHealthCondition(
	ctx context.Context,
	podName, expectedUID string,
	status corev1.ConditionStatus,
	reason, message string,
	validate func(*corev1.Pod) error,
) error {
	for attempt := 0; attempt < 5; attempt++ {
		if err := a.checkHealthLease(ctx); err != nil {
			return err
		}
		pod, err := a.client.CoreV1().Pods(a.namespace).Get(ctx, podName, metav1.GetOptions{})
		if err != nil {
			return err
		}
		if expectedUID != "" && string(pod.UID) != expectedUID {
			return fmt.Errorf("health readiness update rejected for Pod %q: expected UID %q, got %q", podName, expectedUID, pod.UID)
		}

		if validate != nil {
			if err := validate(pod); err != nil {
				return err
			}
		}
		now := metav1.Now()
		found := false
		changed := false
		for i := range pod.Status.Conditions {
			condition := &pod.Status.Conditions[i]
			if condition.Type != corev1.PodConditionType(types.HealthReadinessGate) {
				continue
			}
			found = true
			if condition.Status != status || condition.Reason != reason || condition.Message != message {
				if condition.Status != status {
					condition.LastTransitionTime = now
				}
				condition.Status = status
				condition.Reason = reason
				condition.Message = message
				condition.LastProbeTime = now
				changed = true
			}
			break
		}
		if !found {
			pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
				Type:               corev1.PodConditionType(types.HealthReadinessGate),
				Status:             status,
				LastProbeTime:      now,
				LastTransitionTime: now,
				Reason:             reason,
				Message:            message,
			})
			changed = true
		}
		if !changed {
			return nil
		}

		if err := a.checkHealthLease(ctx); err != nil {
			return err
		}
		if validate != nil {
			if err := validate(pod); err != nil {
				return err
			}
		}
		if _, err := a.client.CoreV1().Pods(a.namespace).UpdateStatus(ctx, pod, metav1.UpdateOptions{}); err != nil {
			if apierrors.IsConflict(err) {
				continue
			}
			if ctx.Err() == nil {
				log.Warn().Err(err).Str("pod", pod.Name).Msg("Unable to update Swarm health readiness")
			}
			return err
		}
		return nil
	}
	return fmt.Errorf("unable to update health readiness condition for pod %q after conflicts", podName)
}

func deploymentHealthEnabled(deployment appsv1.Deployment) bool {
	hc, err := readDockerHealthConfig(&deployment)
	return err == nil && healthcheckEnabled(hc)
}

// HealthManagerDone closes when the controller loop exits, including lease loss.
func (a *KubernetesDockerAdapter) HealthManagerDone() <-chan struct{} {
	a.healthLifecycleMu.Lock()
	defer a.healthLifecycleMu.Unlock()
	return a.healthLoopDone
}

// setPodHealthConditionForRuntime is the reconciler counterpart to the monitor
// token check: a different target container in the same Pod is a new runtime.
func (a *KubernetesDockerAdapter) setPodHealthConditionForRuntime(ctx context.Context, pod corev1.Pod, containerName, expectedID string, status corev1.ConditionStatus, reason, message string) error {
	return a.updatePodHealthCondition(ctx, pod.Name, string(pod.UID), status, reason, message, func(current *corev1.Pod) error {
		cs, ok := containerStatusByName(*current, containerName)
		if current.DeletionTimestamp != nil || !ok || expectedID == "" || cs.ContainerID != expectedID || cs.State.Running == nil {
			return context.Canceled
		}
		return nil
	})
}

// withdrawSwarmHealthGates cancels current ownership before writing False.
func (a *KubernetesDockerAdapter) withdrawSwarmHealthGates(ctx context.Context, pods []corev1.Pod, reason, message string) {
	for _, pod := range pods {
		if !swarmHealthGateEnabled(pod.Spec) || pod.DeletionTimestamp != nil {
			continue
		}
		uid := string(pod.UID)
		a.healthMu.Lock()
		if owner, ok := a.healthCurrent[uid]; ok {
			if registration := a.healthMonitors[owner.key]; registration != nil && registration.cancel != nil {
				registration.cancel()
			}
			delete(a.healthCurrent, uid)
		}
		delete(a.healthStates, uid)
		a.healthMu.Unlock()
		if err := a.setPodHealthConditionForUID(ctx, pod.Name, uid, corev1.ConditionFalse, reason, message); err != nil {
			log.Warn().Err(err).Str("pod", pod.Name).Msg("Unable to withdraw stale Swarm health readiness")
		}
	}
}

func (a *KubernetesDockerAdapter) resetSwarmHealthGates(ctx context.Context) error {
	deps, err := a.client.AppsV1().Deployments(a.namespace).List(ctx, metav1.ListOptions{
		LabelSelector: types.LabelManagedBy + "=" + types.LabelManagedByValue,
	})
	if err != nil {
		return err
	}
	var failures []error
	for _, d := range deps.Items {
		if d.Labels[types.LabelManagedBy] != types.LabelManagedByValue || d.Labels[types.LabelSwarmManagedBy] != types.LabelSwarmManagedByValue {
			continue
		}
		pods, err := a.ownedSwarmPods(ctx, d)
		if err != nil {
			failures = append(failures, err)
			continue
		}
		for _, pod := range pods.Items {
			if swarmHealthGateEnabled(pod.Spec) && pod.DeletionTimestamp == nil {
				if err := a.setPodHealthConditionForUID(ctx, pod.Name, string(pod.UID), corev1.ConditionFalse, "HealthStarting", "waiting for new controller health result"); err != nil {
					failures = append(failures, err)
				}
			}
		}
	}
	return errors.Join(failures...)
}

// ValidateSwarmHealthMode prevents silent removal of a controller that still
// owns persistent Pod readiness gates. It does not mutate any workload.
func (a *KubernetesDockerAdapter) ValidateSwarmHealthMode(ctx context.Context) error {
	deps, err := a.client.AppsV1().Deployments(a.namespace).List(ctx, metav1ListOptions())
	if err != nil {
		return err
	}
	for _, d := range deps.Items {
		if d.Labels[types.LabelManagedBy] != types.LabelManagedByValue || d.Labels[types.LabelSwarmManagedBy] != types.LabelSwarmManagedByValue {
			continue
		}
		if swarmHealthGateEnabled(d.Spec.Template.Spec) {
			if !a.swarmHealthController {
				return fmt.Errorf("service %q uses precise Swarm health; migrate it before disabling the controller", d.Name)
			}
			if err := validateGatedDeploymentHealth(d); err != nil {
				return fmt.Errorf("service %q has missing or invalid revision-local health metadata; migrate it before activation", d.Name)
			}
		}
	}
	if !a.swarmHealthController {
		pods, err := a.client.CoreV1().Pods(a.namespace).List(ctx, metav1ListOptions())
		if err != nil {
			return err
		}
		for _, pod := range pods.Items {
			if pod.Labels[types.LabelManagedBy] == types.LabelManagedByValue && pod.Labels[types.LabelSwarmManagedBy] == types.LabelSwarmManagedByValue && swarmHealthGateEnabled(pod.Spec) && pod.DeletionTimestamp == nil {
				return fmt.Errorf("pod %q still has a precise Swarm health readiness gate", pod.Name)
			}
		}
	}
	return nil
}

// validateGatedDeploymentHealth requires both revision-local snapshots and
// authoritative metadata to agree before either monitor or lifecycle acts.
func validateGatedDeploymentHealth(d appsv1.Deployment) error {
	hc, err := readDockerHealthConfig(&d)
	if err != nil {
		return err
	}
	if !healthcheckEnabled(hc) {
		return fmt.Errorf("health-gated service has no executable healthcheck")
	}
	if d.Annotations[types.AnnotationHealthcheck] != d.Spec.Template.Annotations[types.AnnotationHealthcheck] {
		return fmt.Errorf("service and Pod-template health configuration differ")
	}
	raw := d.Annotations[types.AnnotationSwarmRestartPolicy]
	if raw == "" || raw != d.Spec.Template.Annotations[types.AnnotationSwarmRestartPolicy] {
		return fmt.Errorf("service and Pod-template restart policy differ or are missing")
	}
	_, err = decodeSwarmHealthRestartPolicyStrict(raw)
	return err
}
