// Package exec implements the Docker Engine exec endpoints:
//
//	POST /containers/{id}/exec -> create an exec instance
//	POST /exec/{id}/start      -> run it, streaming over the hijacked connection
//	POST /exec/{id}/resize     -> resize its TTY
//	GET  /exec/{id}/json       -> inspect it, including its exit code
package exec

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/rs/zerolog/log"

	"github.com/portainer/d2k/internal/adapter"
	"github.com/portainer/d2k/internal/errdefs"
	"github.com/portainer/d2k/internal/streams"
	"github.com/portainer/d2k/pkg/httputils"
)

// finishedRetention is how long a finished exec instance stays inspectable,
// and how long one created but never started is kept.
const finishedRetention = 10 * time.Minute

// startingTimeout bounds how long exec waits for a started container's pod
// to run.
const startingTimeout = 2 * time.Minute

// Bound retained command data and concurrent execution streams per daemon.
const (
	maxExecInstances = 1024
	maxRunningExecs  = 128
	maxExecBodyBytes = 64 << 10
	maxExecDuration  = 24 * time.Hour
)

// Handler holds the exec instances, which live in memory as in the daemon.
type Handler struct {
	adapter   *adapter.KubernetesDockerAdapter
	mu        sync.Mutex
	instances map[string]*instance
}

type instance struct {
	id          string
	containerID string
	opts        adapter.ExecOptions
	resize      *streams.SizeQueue
	created     time.Time

	mu       sync.Mutex
	started  bool
	running  bool
	exitCode *int
	finished time.Time
}

// NewHandler creates a Handler.
func NewHandler(a *adapter.KubernetesDockerAdapter) *Handler {
	return &Handler{adapter: a, instances: map[string]*instance{}}
}

// Create handles POST /containers/{id}/exec.
func (h *Handler) Create(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxExecBodyBytes)
	var req container.ExecCreateRequest
	if err := httputils.ParseJSON(r, &req); err != nil {
		httputils.WriteError(w, http.StatusBadRequest, fmt.Sprintf("invalid request body: %s", err))
		return
	}
	if len(req.Cmd) == 0 {
		httputils.WriteErrorFrom(w, errdefs.InvalidParameter(errors.New("no exec command specified")))
		return
	}
	// Kubernetes runs exec processes as the container's user, in its working
	// directory and environment: refuse rather than run them differently.
	var unsupported []string
	if req.User != "" {
		unsupported = append(unsupported, "user")
	}
	if req.WorkingDir != "" {
		unsupported = append(unsupported, "working directory")
	}
	if len(req.Env) > 0 {
		unsupported = append(unsupported, "environment variables")
	}
	if req.Privileged {
		unsupported = append(unsupported, "privileged mode")
	}
	if len(unsupported) > 0 {
		httputils.WriteErrorFrom(w, errdefs.InvalidParameter(fmt.Errorf("exec with a custom %s is not supported by d2k", strings.Join(unsupported, ", "))))
		return
	}

	name := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/containers/"), "/exec")
	ctr, err := h.runningContainer(r.Context(), name)
	if err != nil {
		httputils.WriteErrorFrom(w, err)
		return
	}
	if err := execable(ctr); err != nil {
		httputils.WriteErrorFrom(w, err)
		return
	}

	b := make([]byte, 32)
	_, _ = rand.Read(b)
	inst := &instance{
		id:          hex.EncodeToString(b),
		containerID: ctr.ID,
		opts: adapter.ExecOptions{
			Name:         ctr.ID,
			Cmd:          req.Cmd,
			AttachStdin:  req.AttachStdin,
			AttachStdout: req.AttachStdout,
			AttachStderr: req.AttachStderr,
			Tty:          req.Tty,
		},
		resize:  streams.NewSizeQueue(),
		created: time.Now(),
	}
	if req.ConsoleSize != nil {
		inst.resize.Push(req.ConsoleSize[0], req.ConsoleSize[1])
	}

	if !h.register(inst) {
		httputils.WriteError(w, http.StatusTooManyRequests, "exec instance limit reached")
		return
	}

	httputils.WriteJSON(w, http.StatusCreated, map[string]string{"Id": inst.id})
}

// runningContainer inspects the container, waiting while it is starting:
// Docker's start returns once the container runs, so clients exec right
// after it, while d2k's start returns before the pod runs.
func (h *Handler) runningContainer(ctx context.Context, name string) (*container.InspectResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, startingTimeout)
	defer cancel()
	for {
		ctr, err := h.adapter.InspectContainer(ctx, name)
		if err != nil || !adapter.IsStarting(ctr.State) {
			return ctr, err
		}
		select {
		case <-ctx.Done():
			return ctr, nil
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// execable refuses a container that cannot run an exec, as Docker does.
func execable(ctr *container.InspectResponse) error {
	if !ctr.State.Running {
		return errdefs.Conflict(fmt.Errorf("container %s is not running", ctr.ID))
	}
	if ctr.State.Restarting {
		return errdefs.Conflict(fmt.Errorf("container %s is restarting, wait until the container is running", ctr.ID))
	}
	return nil
}

// Start handles POST /exec/{id}/start.
func (h *Handler) Start(w http.ResponseWriter, r *http.Request) {
	inst, ok := h.lookup(w, r)
	if !ok {
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxExecBodyBytes)
	var req container.ExecStartRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil && !errors.Is(err, io.EOF) {
		httputils.WriteError(w, http.StatusBadRequest, fmt.Sprintf("invalid request body: %s", err))
		return
	}
	// The container may have stopped or gone since the exec was created:
	// refuse before the response is committed, as Docker does.
	ctr, err := h.adapter.InspectContainer(r.Context(), inst.containerID)
	if err != nil {
		httputils.WriteErrorFrom(w, err)
		return
	}
	if err := execable(ctr); err != nil {
		httputils.WriteErrorFrom(w, err)
		return
	}
	if status := h.startInstance(inst); status != http.StatusOK {
		httputils.WriteError(w, status, "exec instance expired, already started, or concurrent limit reached")
		return
	}
	if req.ConsoleSize != nil {
		inst.resize.Push(req.ConsoleSize[0], req.ConsoleSize[1])
	}

	if req.Detach {
		// run logs the error: a detached exec has no client to report it to.
		go func() {
			ctx, cancel := context.WithTimeout(streams.Lifetime(r.Context()), maxExecDuration)
			defer cancel()
			_ = h.run(ctx, inst, adapter.ExecStreams{Resize: inst.resize})
		}()
		w.WriteHeader(http.StatusOK)
		return
	}

	conn, in, err := streams.Hijack(w, r, inst.opts.Tty)
	if err != nil {
		inst.finish(126)
		inst.resize.Close()
		httputils.WriteErrorFrom(w, err)
		return
	}
	defer func() { _ = conn.Close() }()

	s := adapter.ExecStreams{Resize: inst.resize}
	if inst.opts.AttachStdin {
		s.Stdin = in
	}
	switch {
	case inst.opts.Tty:
		if inst.opts.AttachStdout || inst.opts.AttachStderr {
			s.Stdout = conn
		}
	default:
		if inst.opts.AttachStdout {
			s.Stdout = streams.Multiplexed(conn, streams.Stdout)
		}
		if inst.opts.AttachStderr {
			s.Stderr = streams.Multiplexed(conn, streams.Stderr)
		}
	}
	// After the hijack the request's context is cancelled when the client
	// closes its side, as `docker exec -i` does once stdin is sent; the
	// command still owes its output. The stream ends with the command.
	ctx, cancel := context.WithTimeout(streams.Lifetime(r.Context()), maxExecDuration)
	defer cancel()
	stopClose := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stopClose()
	if err := h.run(ctx, inst, s); err != nil {
		// The client has no other channel for the error: write it to the stream.
		msg := []byte(err.Error() + "\r\n")
		if !inst.opts.Tty {
			_, _ = streams.Multiplexed(conn, streams.Stderr).Write(msg)
		} else {
			_, _ = conn.Write(msg)
		}
	}
}

// run executes the instance and records its exit code.
func (h *Handler) run(ctx context.Context, inst *instance, s adapter.ExecStreams) error {
	code, err := h.adapter.ExecContainer(ctx, inst.opts, s)
	if err != nil {
		log.Warn().Str("context", "ExecAPI").Str("exec_id", inst.id).Err(err).Msg("Exec failed")
		code = startErrorExitCode(err)
	}
	inst.finish(code)
	inst.resize.Close()
	return err
}

// startErrorExitCode is the exit code of an exec whose command could not
// be run, read from the runtime's error as the Docker daemon does (moby
// daemon/errors.go, setExitCodeFromError): 127 for a command that does not
// exist, 126 for one that can't be invoked or any other failure.
func startErrorExitCode(err error) int {
	msg := strings.ToLower(err.Error())
	if strings.Contains(msg, "permission denied") || strings.Contains(msg, "is a directory") {
		return 126
	}
	for _, notFound := range []string{"executable file not found", "no such file or directory", "not a directory", "system cannot find the file specified"} {
		if strings.Contains(msg, notFound) {
			return 127
		}
	}
	return 126
}

// Resize handles POST /exec/{id}/resize.
func (h *Handler) Resize(w http.ResponseWriter, r *http.Request) {
	inst, ok := h.lookup(w, r)
	if !ok {
		return
	}
	height, errH := strconv.ParseUint(r.URL.Query().Get("h"), 10, 16)
	width, errW := strconv.ParseUint(r.URL.Query().Get("w"), 10, 16)
	if errH != nil || errW != nil {
		httputils.WriteErrorFrom(w, errdefs.InvalidParameter(errors.New("invalid terminal size: h and w must be numbers")))
		return
	}
	inst.resize.Push(uint(height), uint(width))
	w.WriteHeader(http.StatusOK)
}

// Inspect handles GET /exec/{id}/json.
func (h *Handler) Inspect(w http.ResponseWriter, r *http.Request) {
	inst, ok := h.lookup(w, r)
	if !ok {
		return
	}
	inst.mu.Lock()
	running, exitCode := inst.running, inst.exitCode
	inst.mu.Unlock()

	httputils.WriteJSON(w, http.StatusOK, container.ExecInspectResponse{
		ID:          inst.id,
		Running:     running,
		ExitCode:    exitCode,
		ContainerID: inst.containerID,
		OpenStdin:   inst.opts.AttachStdin,
		OpenStdout:  inst.opts.AttachStdout,
		OpenStderr:  inst.opts.AttachStderr,
		ProcessConfig: &container.ExecProcessConfig{
			Tty:        inst.opts.Tty,
			Entrypoint: inst.opts.Cmd[0],
			Arguments:  inst.opts.Cmd[1:],
		},
	})
}

func (h *Handler) lookup(w http.ResponseWriter, r *http.Request) (*instance, bool) {
	h.mu.Lock()
	h.pruneLocked(time.Now())
	inst, ok := h.instances[r.PathValue("id")]
	h.mu.Unlock()
	if !ok {
		httputils.WriteErrorFrom(w, errdefs.NotFound(fmt.Errorf("no such exec instance: %s", r.PathValue("id"))))
	}
	return inst, ok
}

func (h *Handler) pruneLocked(now time.Time) {
	for id, inst := range h.instances {
		if inst.isStaleBefore(now.Add(-finishedRetention)) {
			delete(h.instances, id)
			inst.resize.Close()
		}
	}
}

func (h *Handler) register(inst *instance) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.pruneLocked(time.Now())
	if len(h.instances) >= maxExecInstances {
		return false
	}
	h.instances[inst.id] = inst
	return true
}

// Start and expiration are coordinated under the same registry lock.
// An expired instance cannot become an untracked running command.
func (h *Handler) startInstance(inst *instance) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.pruneLocked(time.Now())
	if h.instances[inst.id] != inst {
		return http.StatusNotFound
	}
	if inst.hasStarted() {
		return http.StatusConflict
	}
	running := 0
	for _, other := range h.instances {
		other.mu.Lock()
		active := other.running
		other.mu.Unlock()
		if active {
			running++
		}
	}
	if running >= maxRunningExecs {
		return http.StatusTooManyRequests
	}
	if !inst.markStarted() {
		return http.StatusConflict
	}
	return http.StatusOK
}

func (i *instance) hasStarted() bool {
	i.mu.Lock()
	defer i.mu.Unlock()
	return i.started
}

func (i *instance) markStarted() bool {
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.started {
		return false
	}
	i.started, i.running = true, true
	return true
}

func (i *instance) finish(code int) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.running, i.exitCode, i.finished = false, &code, time.Now()
}

// isStaleBefore reports whether the instance finished before t, or was
// created before t and never started.
func (i *instance) isStaleBefore(t time.Time) bool {
	i.mu.Lock()
	defer i.mu.Unlock()
	if !i.started {
		return i.created.Before(t)
	}
	return i.exitCode != nil && i.finished.Before(t)
}
