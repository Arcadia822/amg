package plugin

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/arcadia/amg/internal/model"
)

const SupportedProtocolVersion = 1

// Manifest defines the on-disk plugin configuration (plugin.json).
type Manifest struct {
	ID              string            `json:"id"`
	Name            string            `json:"name"`
	Version         string            `json:"version"`
	ProtocolVersion int               `json:"protocol_version"`
	Command         string            `json:"command,omitempty"`
	Args            []string          `json:"args,omitempty"`
	Env             map[string]string `json:"env,omitempty"`
	Apps            []model.App       `json:"apps,omitempty"`
	Behaviors       []string          `json:"behaviors,omitempty"`
	// Runtimes declares the execution targets this plugin offers. AMG routes
	// new-session creation to them; it never runs a Harness itself.
	Runtimes []model.RuntimeSpec `json:"runtimes,omitempty"`
}

// JSONRPCRequest represents a standard JSON-RPC 2.0 request.
type JSONRPCRequest struct {
	JSONRPC string `json:"jsonrpc"`
	ID      int64  `json:"id"`
	Method  string `json:"method"`
	Params  any    `json:"params,omitempty"`
}

// JSONRPCResponse represents a standard JSON-RPC 2.0 response.
type JSONRPCResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      int64           `json:"id"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *JSONRPCError   `json:"error,omitempty"`
}

// JSONRPCError represents a standard JSON-RPC 2.0 error.
type JSONRPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}

func (e *JSONRPCError) Error() string {
	return fmt.Sprintf("rpc error %d: %s", e.Code, e.Message)
}

// hostState tracks subprocess lifecycle so start/stop races resolve deterministically.
type hostState int

const (
	hostStopped hostState = iota
	hostStarting
	hostRunning
	hostStopping
)

// ExternalPluginHost owns one stdio JSON-RPC plugin process.
// All calls are serialized per host (rpcSlot) and every reply is matched to the
// request id that awaits it, so two callers can never swap responses.
type ExternalPluginHost struct {
	manifest     Manifest
	baseDir      string
	manifestPath string
	enabled      bool
	mu           sync.Mutex
	cmd          *exec.Cmd
	stdin        io.WriteCloser
	stdout       *bufio.Reader
	state        hostState
	lastErr      string
	cachedApps   []model.App
	runtimes     []model.RuntimeSpec
	probes       map[string]runtimeProbe

	// The read pump of the current process generation, and the request ids this
	// generation's callers already abandoned. Both are created with the generation
	// and dropped with it, so neither can describe a process that is no longer live.
	frames  *frameStream
	retired map[int64]struct{}

	rpcSlot chan struct{} // one request/response round trip at a time
	reqID   int64
	gen     int64 // bumped on every successful spawn; identifies one handshake
}

// frameStream is the read side of one process generation: the pump that owns that
// generation's stdout, the teardown signal that releases every caller waiting on it,
// and the broadcast end of that stream once it happened. One reader per generation
// is what lets a caller whose deadline expired stop waiting without tearing down the
// plugin that every later call still shares, and a broadcast end is what stops every
// later caller from waiting for a reply that can never arrive.
type frameStream struct {
	lines  chan string
	done   chan struct{}
	ended  chan struct{}
	endErr error
}

// runtimeProbe is the last observed status of one runtime of this plugin. Online is
// only ever set by a successful status call; it is never inferred from, and never
// written into, session or trigger state.
type runtimeProbe struct {
	online        bool
	state         string
	detail        string
	probedAt      time.Time
	lastSuccessAt time.Time
}

// runtimeProbeTTL bounds how often one listing can re-probe a plugin, so a polling
// reader cannot turn a status display into an RPC storm.
const runtimeProbeTTL = 5 * time.Second

// runtimeStatusTimeout bounds one heartbeat probe, runtimeCreateTimeout one
// creation delivery, and handshakeTimeout the whole initialize exchange. None of
// them is retried, and none may block past its deadline on a stalled plugin. The
// handshake bound is deliberately generous: a real plugin may be compiled and
// started on first use, which a live catalog read must never wait for.
const (
	runtimeStatusTimeout = 3 * time.Second
	runtimeCreateTimeout = 60 * time.Second
	handshakeTimeout     = 30 * time.Second
)

// NewExternalPluginHost loads and validates a plugin manifest.
func NewExternalPluginHost(manifestPath string) (*ExternalPluginHost, error) {
	var absPath, baseDir string
	info, err := os.Stat(manifestPath)
	if err != nil {
		return nil, fmt.Errorf("stat plugin path: %w", err)
	}
	if info.IsDir() {
		baseDir = manifestPath
		absPath = filepath.Join(manifestPath, "plugin.json")
	} else {
		baseDir = filepath.Dir(manifestPath)
		absPath = manifestPath
	}

	raw, err := os.ReadFile(absPath)
	if err != nil {
		return nil, fmt.Errorf("read plugin manifest: %w", err)
	}

	var m Manifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, fmt.Errorf("parse plugin manifest: %w", err)
	}
	if m.ID == "" {
		return nil, errors.New("plugin manifest missing id")
	}
	if m.ProtocolVersion == 0 {
		m.ProtocolVersion = SupportedProtocolVersion
	}
	if m.ProtocolVersion != SupportedProtocolVersion {
		return nil, fmt.Errorf("unsupported protocol version %d, expected %d", m.ProtocolVersion, SupportedProtocolVersion)
	}
	for i := range m.Apps {
		m.Apps[i].PluginID = m.ID
		m.Apps[i].Enabled = true
	}
	for i := range m.Runtimes {
		if strings.TrimSpace(m.Runtimes[i].ID) == "" {
			return nil, fmt.Errorf("plugin %q declares a runtime without an id", m.ID)
		}
		m.Runtimes[i].PluginID = m.ID
		m.Runtimes[i].Enabled = true
	}

	return &ExternalPluginHost{
		manifestPath: absPath,
		manifest:     m,
		baseDir:      baseDir,
		enabled:      true,
		cachedApps:   m.Apps,
		runtimes:     m.Runtimes,
		probes:       map[string]runtimeProbe{},
		rpcSlot:      make(chan struct{}, 1),
	}, nil
}

// Info returns the model.PluginInfo status snapshot.
func (h *ExternalPluginHost) Info() model.PluginInfo {
	h.mu.Lock()
	defer h.mu.Unlock()

	apps := make([]model.App, len(h.cachedApps))
	for i, a := range h.cachedApps {
		a.Enabled = h.enabled
		apps[i] = a
	}

	return model.PluginInfo{
		ID:              h.manifest.ID,
		Name:            h.manifest.Name,
		Version:         h.manifest.Version,
		ProtocolVersion: h.manifest.ProtocolVersion,
		Enabled:         h.enabled,
		Apps:            apps,
		Behaviors:       h.manifest.Behaviors,
		Error:           h.lastErr,
	}
}

// CachedApps returns the in-memory cached apps without RPC overhead.
func (h *ExternalPluginHost) CachedApps() []model.App {
	h.mu.Lock()
	defer h.mu.Unlock()

	res := make([]model.App, len(h.cachedApps))
	for i, a := range h.cachedApps {
		a.Enabled = h.enabled
		res[i] = a
	}
	return res
}

// isEnabled reports the enabled flag without exposing the mutex.
// It never blocks on a slow handshake because Start holds no host lock while
// waiting for initialize.
func (h *ExternalPluginHost) isEnabled() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.enabled
}

// setEnabled toggles the plugin's enabled flag under its own lock.
func (h *ExternalPluginHost) setEnabled(v bool) {
	h.mu.Lock()
	h.enabled = v
	h.mu.Unlock()
}

// Start launches the subprocess and completes the initialize handshake.
// The handshake runs without holding h.mu, so Info() and catalog readers are
// never blocked by a slow plugin; the explicit state makes the concurrent
// Stop/Uninstall race observable instead of silently reporting success.
func (h *ExternalPluginHost) Start(ctx context.Context) error {
	h.mu.Lock()
	if !h.enabled {
		h.mu.Unlock()
		return nil
	}
	if h.manifest.Command == "" {
		h.state = hostRunning
		h.mu.Unlock()
		return nil
	}
	// A host in the middle of a stop is never replaced: its teardown still has to
	// detach the old process, and spawning meanwhile would let the pending stop
	// clear and kill the replacement.
	if h.state == hostStarting || h.state == hostRunning {
		h.mu.Unlock()
		return nil
	}
	if h.state == hostStopping {
		h.mu.Unlock()
		return fmt.Errorf("plugin %s is stopping", h.manifest.ID)
	}

	cmd, stdin, stdout, err := h.spawn()
	if err != nil {
		h.mu.Unlock()
		return err
	}
	h.cmd, h.stdin, h.stdout = cmd, stdin, stdout
	h.gen++
	myGen := h.gen
	h.state = hostStarting
	h.mu.Unlock()

	initErr := h.handshake(ctx, stdin, stdout, myGen)

	h.mu.Lock()
	// This handshake may only promote its own stream: a Stop (which resets to
	// hostStopped and clears the handles) or a replacement Start meanwhile must
	// never be reported as a running host with dead or nil handles.
	stale := h.state != hostStarting || h.gen != myGen || h.stdin != stdin
	if initErr != nil {
		h.lastErr = initErr.Error()
		h.mu.Unlock()
		if !stale {
			h.shutdownGeneration(myGen, true)
		}
		return fmt.Errorf("plugin %s initialization failed: %w", h.manifest.ID, initErr)
	}
	if stale {
		h.mu.Unlock()
		return fmt.Errorf("plugin %s was stopped or replaced during startup", h.manifest.ID)
	}
	h.state = hostRunning
	h.mu.Unlock()
	return nil
}

// pumpFrames owns the stdout read loop of one process generation and delivers every
// frame line to that generation's waiters. Reading here, once per generation, is what
// makes a caller's deadline a purely caller-side fact: the wait is abandoned by id,
// and a later call is never served by a reader that belongs to an earlier one.
// When the stream ends, the terminal failure is recorded and broadcast so no later
// caller can wait on a stream that can never answer again.
func pumpFrames(stdout *bufio.Reader, frames *frameStream) {
	for {
		line, err := stdout.ReadString('\n')
		if err != nil {
			if len(line) > 0 {
				select {
				case frames.lines <- line:
				case <-frames.done:
				}
			}
			frames.endErr = err
			close(frames.ended)
			return
		}
		select {
		case frames.lines <- line:
		case <-frames.done:
			return
		}
	}
}

// spawn builds and starts the child process. Caller holds h.mu.
func (h *ExternalPluginHost) spawn() (*exec.Cmd, io.WriteCloser, *bufio.Reader, error) {
	cmdPath := h.manifest.Command
	if !filepath.IsAbs(cmdPath) && h.baseDir != "" {
		potential := filepath.Join(h.baseDir, cmdPath)
		if _, err := os.Stat(potential); err == nil {
			cmdPath = potential
		}
	}

	cmd := exec.CommandContext(context.Background(), cmdPath, h.manifest.Args...)
	cmd.Dir = h.baseDir
	cmd.Env = os.Environ()
	for k, v := range h.manifest.Env {
		cmd.Env = append(cmd.Env, fmt.Sprintf("%s=%s", k, v))
	}

	stdin, err := cmd.StdinPipe()
	if err != nil {
		h.lastErr = err.Error()
		return nil, nil, nil, fmt.Errorf("plugin %s stdin pipe: %w", h.manifest.ID, err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		h.lastErr = err.Error()
		return nil, nil, nil, fmt.Errorf("plugin %s stdout pipe: %w", h.manifest.ID, err)
	}
	cmd.Stderr = os.Stderr

	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		h.lastErr = err.Error()
		return nil, nil, nil, fmt.Errorf("plugin %s start: %w", h.manifest.ID, err)
	}
	reader := bufio.NewReader(stdout)
	frames := &frameStream{lines: make(chan string, 8), done: make(chan struct{}), ended: make(chan struct{})}
	h.frames, h.retired = frames, map[int64]struct{}{}
	// The pump owns this generation's reads from the moment the generation exists, so
	// no call can find a live stream whose reader belongs to a different caller.
	go pumpFrames(reader, frames)
	h.lastErr = ""
	return cmd, stdin, reader, nil
}

// Stop terminates the process. It never blocks on h.mu while waiting on the child.
func (h *ExternalPluginHost) Stop() error {
	h.mu.Lock()
	if h.state == hostStopped || h.state == hostStopping {
		h.mu.Unlock()
		return nil
	}
	h.state = hostStopping
	gen := h.gen
	h.mu.Unlock()

	h.shutdownGeneration(gen, true)
	return nil
}

// shutdownGeneration detaches and reaps the stream of one process generation, then
// marks the host stopped. A non-zero generation that no longer matches is a no-op,
// so a timeout or initialization failure can never kill a replacement process. Any
// caller waiting on this stream is released by the generation's own teardown signal,
// so no waiter and no reader survives into a later start. No caller lock may be held.
func (h *ExternalPluginHost) shutdownGeneration(gen int64, graceful bool) {
	h.mu.Lock()
	if gen != 0 && h.gen != gen {
		h.mu.Unlock()
		return
	}
	stdin, cmd := h.stdin, h.cmd
	frames := h.frames
	h.stdin, h.stdout, h.cmd = nil, nil, nil
	h.frames, h.retired = nil, nil
	h.state = hostStopped
	h.mu.Unlock()

	// Closing stdin first releases a writer blocked on a full pipe, so neither a
	// blocked write nor the process itself can outlive this teardown.
	if stdin != nil {
		_ = stdin.Close()
	}
	if cmd != nil && cmd.Process != nil {
		if !graceful {
			_ = cmd.Process.Kill()
		}
		done := make(chan struct{})
		go func() { _ = cmd.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(1 * time.Second):
			_ = cmd.Process.Kill()
			<-done
		}
	}

	// Releasing this generation's waiters last keeps a reply the plugin already
	// produced readable by the caller waiting for it, while still returning every
	// waiter within the bound above instead of depending on the child dying.
	if frames != nil {
		close(frames.done)
	}
}

// handles copies the live stream handles with the process generation they belong
// to, so a caller cancelled later can only ever tear down its own stream.
func (h *ExternalPluginHost) handles() (io.WriteCloser, *bufio.Reader, int64, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if (h.state != hostRunning && h.state != hostStarting) || h.stdin == nil || h.stdout == nil {
		return nil, nil, 0, fmt.Errorf("plugin %s is not running", h.manifest.ID)
	}
	return h.stdin, h.stdout, h.gen, nil
}

// framesFor resolves the read pump of the generation the caller holds, verified the
// same way Start verifies its own stream: the generation number and the exact stdout
// handle must still be the live ones. A generation that was torn down or replaced
// yields nil, so a caller can never wait on a stream that is no longer its own.
func (h *ExternalPluginHost) framesFor(gen int64, stdout *bufio.Reader) *frameStream {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.gen != gen || h.stdout != stdout {
		return nil
	}
	return h.frames
}

// recordErr publishes the last diagnostic error of this host, which Info reports.
// The error text is host state, never stream state: a failure observed on one
// process generation stays visible after that generation is torn down.
func (h *ExternalPluginHost) recordErr(err error) {
	if err == nil {
		return
	}
	h.mu.Lock()
	h.lastErr = err.Error()
	h.mu.Unlock()
}

// retireRequest marks one request of a generation whose caller already gave up, so a
// reply that arrives after the fact is dropped instead of being mistaken for a later
// call's answer or reported as a protocol violation. The set is bounded by the
// abandoned requests of one generation and goes away with that generation's stream.
func (h *ExternalPluginHost) retireRequest(gen int64, id int64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.gen != gen || h.retired == nil {
		return
	}
	h.retired[id] = struct{}{}
}

// takeRetiredReply reports whether id belongs to a request whose caller already gave
// up, consuming that retirement so one late reply is dropped exactly once.
func (h *ExternalPluginHost) takeRetiredReply(id int64) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.retired == nil {
		return false
	}
	if _, ok := h.retired[id]; !ok {
		return false
	}
	delete(h.retired, id)
	return true
}

// answerFor folds one frame line into the reply the caller awaits. It reports whether
// the line was this call's answer (and the resulting error), or whether the line
// belonged to a request some caller already abandoned and this call must keep waiting.
func (h *ExternalPluginHost) answerFor(line string, reqID int64, result any) (bool, error) {
	var resp JSONRPCResponse
	if err := json.Unmarshal([]byte(strings.TrimSpace(line)), &resp); err != nil {
		return true, fmt.Errorf("unmarshal rpc response: %w", err)
	}
	if h.takeRetiredReply(resp.ID) {
		return false, nil
	}
	if resp.ID != reqID {
		return true, fmt.Errorf("plugin %s replied with id %d while %d was awaited", h.manifest.ID, resp.ID, reqID)
	}
	if resp.Error != nil {
		return true, resp.Error
	}
	if result != nil && len(resp.Result) > 0 {
		if err := json.Unmarshal(resp.Result, result); err != nil {
			return true, fmt.Errorf("unmarshal rpc result: %w", err)
		}
	}
	return true, nil
}

// exchangeSlot returns the single-exchange slot, creating it for a host that was
// built without NewExternalPluginHost. A nil slot would leave the select unable to
// acquire, so an RPC under a deadline-less context would block forever.
func (h *ExternalPluginHost) exchangeSlot() chan struct{} {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.rpcSlot == nil {
		h.rpcSlot = make(chan struct{}, 1)
	}
	return h.rpcSlot
}

func (h *ExternalPluginHost) handshake(ctx context.Context, stdin io.WriteCloser, stdout *bufio.Reader, gen int64) error {
	// Every handshake step is bounded: a plugin that answers the first call and
	// then stops reading or replying must fail startup instead of holding the
	// caller forever.
	ctx, cancel := context.WithTimeout(ctx, handshakeTimeout)
	defer cancel()
	var initResp struct {
		ProtocolVersion int `json:"protocol_version"`
	}
	if err := h.exchange(ctx, stdin, stdout, gen, "initialize", map[string]any{
		"protocol_version": h.manifest.ProtocolVersion,
		"plugin_id":        h.manifest.ID,
	}, &initResp); err != nil {
		return err
	}
	if initResp.ProtocolVersion != SupportedProtocolVersion {
		return fmt.Errorf("plugin returned protocol version %d, expected %d", initResp.ProtocolVersion, SupportedProtocolVersion)
	}

	var dynamicApps []model.App
	if err := h.exchange(ctx, stdin, stdout, gen, "apps", nil, &dynamicApps); err == nil && len(dynamicApps) > 0 {
		enabled := h.isEnabled()
		for i := range dynamicApps {
			dynamicApps[i].PluginID = h.manifest.ID
			dynamicApps[i].Enabled = enabled
		}
		h.mu.Lock()
		h.cachedApps = dynamicApps
		h.mu.Unlock()
	}

	// A declaration made at initialize replaces the manifest list exactly like apps
	// do, so a plugin can decide its execution targets at runtime. Entries without an
	// id are dropped rather than registered under an empty name a snapshot could
	// never name.
	var dynamicRuntimes []model.RuntimeSpec
	if err := h.exchange(ctx, stdin, stdout, gen, "runtimes", nil, &dynamicRuntimes); err == nil && len(dynamicRuntimes) > 0 {
		enabled := h.isEnabled()
		declared := make([]model.RuntimeSpec, 0, len(dynamicRuntimes))
		for _, spec := range dynamicRuntimes {
			if strings.TrimSpace(spec.ID) == "" {
				continue
			}
			spec.PluginID = h.manifest.ID
			spec.Enabled = enabled
			declared = append(declared, spec)
		}
		if len(declared) > 0 {
			h.mu.Lock()
			h.runtimes = declared
			h.probes = map[string]runtimeProbe{}
			h.mu.Unlock()
		}
	}
	return nil
}

// DeclaredRuntimes returns the execution targets this plugin offers, with the
// current enabled flag applied. It performs no I/O.
func (h *ExternalPluginHost) DeclaredRuntimes() []model.RuntimeSpec {
	h.mu.Lock()
	defer h.mu.Unlock()

	out := make([]model.RuntimeSpec, 0, len(h.runtimes))
	for _, spec := range h.runtimes {
		spec.PluginID = h.manifest.ID
		spec.Enabled = h.enabled
		out = append(out, spec)
	}
	return out
}

// CachedRuntimeStatus reports what the last status probe saw, without performing
// one. A runtime that was never probed stays offline with no heartbeat and no error.
func (h *ExternalPluginHost) CachedRuntimeStatus(spec model.RuntimeSpec) model.RuntimeSpec {
	h.mu.Lock()
	probe, known := h.probes[spec.ID]
	h.mu.Unlock()
	if !known {
		return spec
	}
	return applyRuntimeProbe(spec, probe)
}

// RuntimeStatus refreshes one runtime's status probe. Heartbeat is deliberately its
// own fact: a successful probe sets online and the heartbeat time, and nothing here
// is ever written into a trigger or a session row.
func (h *ExternalPluginHost) RuntimeStatus(ctx context.Context, spec model.RuntimeSpec) model.RuntimeSpec {
	h.mu.Lock()
	probe, known := h.probes[spec.ID]
	fresh := known && time.Since(probe.probedAt) < runtimeProbeTTL
	enabled, hasCmd := h.enabled, h.manifest.Command != ""
	h.mu.Unlock()

	if !enabled {
		return applyRuntimeProbe(spec, probe)
	}
	if fresh {
		return applyRuntimeProbe(spec, probe)
	}
	if !hasCmd {
		// A declaration-only plugin has no process to ask, so the absence of a
		// heartbeat is reported instead of being invented.
		return h.recordRuntimeProbe(spec, runtimeProbe{detail: "plugin declares runtimes without a runtime process"})
	}

	callCtx, cancel := context.WithTimeout(ctx, runtimeStatusTimeout)
	defer cancel()
	var resp struct {
		RuntimeID string `json:"runtime_id"`
		Online    bool   `json:"online"`
		State     string `json:"state"`
		Detail    string `json:"detail"`
	}
	if err := h.call(callCtx, "runtime.status", map[string]any{"runtime_id": spec.ID}, &resp); err != nil {
		return h.recordRuntimeProbe(spec, runtimeProbe{detail: err.Error()})
	}
	return h.recordRuntimeProbe(spec, runtimeProbe{online: resp.Online, state: resp.State, detail: resp.Detail})
}

// recordRuntimeProbe stores and applies one probe result.
// Only successful online reports update last heartbeat; failures keep last success and set offline.
func (h *ExternalPluginHost) recordRuntimeProbe(spec model.RuntimeSpec, probe runtimeProbe) model.RuntimeSpec {
	now := time.Now().UTC()
	probe.probedAt = now

	h.mu.Lock()
	if h.probes == nil {
		h.probes = map[string]runtimeProbe{}
	}
	prev := h.probes[spec.ID]
	if probe.online {
		probe.lastSuccessAt = now
	} else {
		probe.lastSuccessAt = prev.lastSuccessAt
	}
	h.probes[spec.ID] = probe
	h.mu.Unlock()
	return applyRuntimeProbe(spec, probe)
}

// applyRuntimeProbe folds one observable status into the public spec. Error is a
// failure field: a successful online report carries a status description (for
// example the Runtime's own version banner), which must never be published as a
// failure, while an offline or errored probe keeps its detail so the cause stays
// visible. Only a successful online report advances the last-success heartbeat.
func applyRuntimeProbe(spec model.RuntimeSpec, probe runtimeProbe) model.RuntimeSpec {
	if probe.probedAt.IsZero() {
		return spec
	}
	spec.Online = probe.online
	if !probe.lastSuccessAt.IsZero() {
		at := probe.lastSuccessAt
		spec.LastHeartbeatAt = &at
	} else {
		spec.LastHeartbeatAt = nil
	}
	spec.Error = ""
	if !probe.online {
		spec.Error = probe.detail
		if spec.Error == "" {
			spec.Error = "runtime reported it is unavailable"
		}
	}
	return spec
}

// CreateRuntimeSession performs exactly one delivery round trip for one creation
// request. There is no retry and no gateway-local fallback: a failure is returned so
// the caller records it once against the trigger, and a creation receipt is never
// treated as proof that a session started.
func (h *ExternalPluginHost) CreateRuntimeSession(ctx context.Context, req model.RuntimeCreateRequest) (model.RuntimeCreateResult, error) {
	declared := false
	for _, spec := range h.DeclaredRuntimes() {
		if spec.ID == req.Runtime {
			declared = true
			break
		}
	}
	if !declared {
		return model.RuntimeCreateResult{}, model.RuntimeDeliveryError{
			Dispatched: false,
			Err:        fmt.Errorf("runtime %q is not declared by plugin %q", req.Runtime, h.manifest.ID),
		}
	}
	if !h.isEnabled() {
		return model.RuntimeCreateResult{}, model.RuntimeDeliveryError{
			Dispatched: false,
			Err:        fmt.Errorf("plugin %q is disabled", h.manifest.ID),
		}
	}

	callCtx, cancel := context.WithTimeout(ctx, runtimeCreateTimeout)
	defer cancel()
	var result model.RuntimeCreateResult
	dispatched, err := h.callDispatched(callCtx, "runtime.create_session", req, &result)
	if err != nil {
		return model.RuntimeCreateResult{}, model.RuntimeDeliveryError{
			Dispatched: dispatched,
			Err:        fmt.Errorf("runtime %q create session error: %w", req.Runtime, err),
		}
	}

	switch result.Status {
	case model.RuntimeStatusCreated:
		if strings.TrimSpace(result.SessionRef) == "" {
			return result, model.RuntimeDeliveryError{
				Dispatched: true,
				Err:        fmt.Errorf("runtime %q reported a created session without a session reference", req.Runtime),
			}
		}
		if err := validateRuntimeEntry(result.Entry); err != nil {
			return result, model.RuntimeDeliveryError{
				Dispatched: true,
				Err:        fmt.Errorf("runtime %q returned invalid entry: %w", req.Runtime, err),
			}
		}
	case model.RuntimeStatusRejected:
		if strings.TrimSpace(result.Error) == "" {
			result.Error = fmt.Sprintf("runtime %q rejected the creation request", req.Runtime)
		}
	case model.RuntimeStatusUnknown:
	default:
		return model.RuntimeCreateResult{}, model.RuntimeDeliveryError{
			Dispatched: true,
			Err:        fmt.Errorf("runtime %q returned unknown creation status %q", req.Runtime, result.Status),
		}
	}
	return result, nil
}

// RuntimeRequestStatus queries the status of an existing creation request on the target runtime.
func (h *ExternalPluginHost) RuntimeRequestStatus(ctx context.Context, spec model.RuntimeSpec, requestID string) (model.RuntimeCreateResult, error) {
	declared := false
	for _, s := range h.DeclaredRuntimes() {
		if s.ID == spec.ID {
			declared = true
			break
		}
	}
	if !declared {
		return model.RuntimeCreateResult{}, model.RuntimeDeliveryError{
			Dispatched: false,
			Err:        fmt.Errorf("runtime %q is not declared by plugin %q", spec.ID, h.manifest.ID),
		}
	}
	if !h.isEnabled() {
		return model.RuntimeCreateResult{}, model.RuntimeDeliveryError{
			Dispatched: false,
			Err:        fmt.Errorf("plugin %q is disabled", h.manifest.ID),
		}
	}

	callCtx, cancel := context.WithTimeout(ctx, runtimeCreateTimeout)
	defer cancel()
	params := map[string]any{
		"runtime_id": spec.ID,
		"request_id": requestID,
	}
	var result model.RuntimeCreateResult
	dispatched, err := h.callDispatched(callCtx, "runtime.request_status", params, &result)
	if err != nil {
		return model.RuntimeCreateResult{}, model.RuntimeDeliveryError{
			Dispatched: dispatched,
			Err:        fmt.Errorf("runtime %q request status error: %w", spec.ID, err),
		}
	}

	switch result.Status {
	case model.RuntimeStatusCreated:
		if strings.TrimSpace(result.SessionRef) == "" {
			return result, model.RuntimeDeliveryError{
				Dispatched: true,
				Err:        fmt.Errorf("runtime %q reported a created session without a session reference", spec.ID),
			}
		}
		if err := validateRuntimeEntry(result.Entry); err != nil {
			return result, model.RuntimeDeliveryError{
				Dispatched: true,
				Err:        fmt.Errorf("runtime %q returned invalid entry: %w", spec.ID, err),
			}
		}
	case model.RuntimeStatusRejected:
		if strings.TrimSpace(result.Error) == "" {
			result.Error = fmt.Sprintf("runtime %q rejected the request", spec.ID)
		}
	case model.RuntimeStatusUnknown:
	default:
		return model.RuntimeCreateResult{}, model.RuntimeDeliveryError{
			Dispatched: true,
			Err:        fmt.Errorf("runtime %q returned unknown request status %q", spec.ID, result.Status),
		}
	}
	return result, nil
}

func validateRuntimeEntry(raw json.RawMessage) error {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return fmt.Errorf("runtime entry is required")
	}
	var entry model.RuntimeEntry
	if err := json.Unmarshal(trimmed, &entry); err != nil {
		return fmt.Errorf("unmarshal runtime entry: %w", err)
	}
	switch entry.Kind {
	case "url":
		u := strings.TrimSpace(entry.URL)
		if u == "" {
			return fmt.Errorf("url entry requires non-empty url")
		}
		parsed, err := url.Parse(u)
		if err != nil || parsed.Scheme == "" || parsed.Host == "" {
			return fmt.Errorf("url entry requires valid absolute URL, got %q", u)
		}
		return nil
	case "command":
		if len(entry.Command) == 0 {
			return fmt.Errorf("command entry requires non-empty command argv")
		}
		for i, arg := range entry.Command {
			if strings.TrimSpace(arg) == "" {
				return fmt.Errorf("command entry argv[%d] is empty", i)
			}
		}
		return nil
	default:
		return fmt.Errorf("invalid runtime entry kind %q, must be \"url\" or \"command\"", entry.Kind)
	}
}

// Recognize calls plugin recognize RPC if running.
func (h *ExternalPluginHost) Recognize(ctx context.Context, headers map[string]string, body json.RawMessage) (*model.Event, bool, error) {
	h.mu.Lock()
	enabled, hasCmd := h.enabled, h.manifest.Command != ""
	h.mu.Unlock()
	if !enabled || !hasCmd {
		return nil, false, nil
	}

	var resp struct {
		Recognized bool         `json:"recognized"`
		Event      *model.Event `json:"event,omitempty"`
	}
	if err := h.call(ctx, "recognize", map[string]any{"headers": headers, "body": body}, &resp); err != nil {
		return nil, false, err
	}
	return resp.Event, resp.Recognized, nil
}

// Normalize calls plugin normalize RPC if running.
func (h *ExternalPluginHost) Normalize(ctx context.Context, appID string, event model.Event) (model.Event, error) {
	h.mu.Lock()
	enabled, hasCmd := h.enabled, h.manifest.Command != ""
	h.mu.Unlock()
	if !enabled || !hasCmd {
		return event, nil
	}

	var resp struct {
		Event model.Event `json:"event"`
	}
	if err := h.call(ctx, "normalize", map[string]any{"app_id": appID, "event": event}, &resp); err != nil {
		return event, err
	}
	return resp.Event, nil
}

// Ask hands one question to this plugin's channel App. One round trip is the
// channel's send: a result is its receipt and carries the platform message id,
// while an error is its structured refusal. A transport failure reports whether
// the frame may have reached the plugin at all, so Core can tell a send that
// certainly did not happen from an outcome nobody knows and must never resend.
func (h *ExternalPluginHost) Ask(ctx context.Context, app, caller string, req model.AskRequest) (model.AskReceipt, error) {
	h.mu.Lock()
	enabled, hasCmd := h.enabled, h.manifest.Command != ""
	h.mu.Unlock()
	if !enabled || !hasCmd {
		return model.AskReceipt{}, &model.AskError{Code: "channel_unavailable", Message: fmt.Sprintf("plugin %s is not running", h.manifest.ID)}
	}

	var resp struct {
		Receipt model.AskReceipt `json:"receipt"`
	}
	dispatched, err := h.callDispatched(ctx, "ask", map[string]any{
		"app_id":  app,
		"caller":  caller,
		"request": req,
	}, &resp)
	if err != nil {
		return model.AskReceipt{}, askRPCError(err, dispatched)
	}
	if strings.TrimSpace(resp.Receipt.MessageID) == "" {
		// A success without a platform message id would claim a send nobody can
		// reconcile, so it is an unknown outcome rather than a receipt.
		return model.AskReceipt{}, &model.AskError{
			Code:       "invalid_receipt",
			Message:    fmt.Sprintf("plugin %s returned no message id for the question", h.manifest.ID),
			Dispatched: true,
		}
	}
	return resp.Receipt, nil
}

// askRPCError maps one failed exchange to the structured shape Core acts on. An
// error response is the plugin's own statement and is definitive unless it says
// it dispatched; a transport failure stays unknown exactly while the frame may
// have reached the plugin.
//
// The SDK wraps an App's *model.AskError as kind=ask with a detail object; the
// flat form is accepted too so a plugin that answers the raw method directly is
// read the same way. Anything else is an unknown outcome, never a resend.
func askRPCError(err error, dispatched bool) error {
	var rpcErr *JSONRPCError
	if !errors.As(err, &rpcErr) {
		return &model.AskError{Code: "transport", Message: err.Error(), Dispatched: dispatched}
	}
	askErr := &model.AskError{Code: "channel_error", Message: rpcErr.Message}
	data, ok := rpcErr.Data.(map[string]any)
	if !ok {
		return askErr
	}
	if detail, ok := data["detail"].(map[string]any); ok {
		data = detail
	}
	if code, ok := data["code"].(string); ok && strings.TrimSpace(code) != "" {
		askErr.Code = strings.TrimSpace(code)
	}
	if message, ok := data["message"].(string); ok && strings.TrimSpace(message) != "" {
		askErr.Message = strings.TrimSpace(message)
	}
	if flag, ok := data["dispatched"].(bool); ok {
		askErr.Dispatched = flag
	}
	return askErr
}

// Dispatch executes a downstream behavior within its execution boundary.
func (h *ExternalPluginHost) Dispatch(ctx context.Context, event model.BehaviorEvent) error {
	h.mu.Lock()
	enabled, hasCmd := h.enabled, h.manifest.Command != ""
	h.mu.Unlock()
	if !enabled || !hasCmd {
		return nil
	}

	callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	var resp map[string]any
	if err := h.call(callCtx, "dispatch", event, &resp); err != nil {
		h.recordErr(err)
		return fmt.Errorf("plugin %s dispatch failed: %w", h.manifest.ID, err)
	}
	return nil
}

// call resolves the live stream and performs one exchange.
func (h *ExternalPluginHost) call(ctx context.Context, method string, params any, result any) error {
	_, err := h.callDispatched(ctx, method, params, result)
	return err
}

func (h *ExternalPluginHost) callDispatched(ctx context.Context, method string, params any, result any) (bool, error) {
	stdin, stdout, gen, err := h.handles()
	if err != nil {
		return false, err
	}
	return h.exchangeDispatched(ctx, stdin, stdout, gen, method, params, result)
}

// exchange performs exactly one serialized request/response round trip.
// A deadline that expires ends only that one wait: the generation's own reader stays
// with the process, and the abandoned request id retires its late reply.
func (h *ExternalPluginHost) exchange(ctx context.Context, stdin io.WriteCloser, stdout *bufio.Reader, gen int64, method string, params any, result any) error {
	_, err := h.exchangeDispatched(ctx, stdin, stdout, gen, method, params, result)
	return err
}

func (h *ExternalPluginHost) exchangeDispatched(ctx context.Context, stdin io.WriteCloser, stdout *bufio.Reader, gen int64, method string, params any, result any) (bool, error) {
	// Waiting for the single exchange slot is cancellation-aware: a caller queued
	// behind a slow round trip can give up instead of holding up shutdown.
	slot := h.exchangeSlot()
	select {
	case slot <- struct{}{}:
		defer func() { <-slot }()
	case <-ctx.Done():
		return false, ctx.Err()
	}

	// A request that waited past its deadline must not start a round trip, or a
	// stale queue would otherwise be able to stop a healthy stream.
	if err := ctx.Err(); err != nil {
		return false, err
	}

	reqID := atomic.AddInt64(&h.reqID, 1)
	frame, err := json.Marshal(JSONRPCRequest{JSONRPC: "2.0", ID: reqID, Method: method, Params: params})
	if err != nil {
		return false, fmt.Errorf("marshal rpc request: %w", err)
	}
	frame = append(frame, '\n')

	sent, err := h.writeFrame(ctx, stdin, gen, frame)
	if err != nil {
		if sent {
			h.retireRequest(gen, reqID)
		}
		return sent, err
	}
	dispatched := true

	// The generation owns the read, not this call: its deadline expiring means only
	// that this caller ran out of patience. The request id is retired so a reply that
	// arrives later is dropped instead of being read as this call's or a later one's
	// answer, and the process is left running, because a plugin too slow to answer one
	// call is not a plugin whose lifecycle that call may end.
	stream := h.framesFor(gen, stdout)
	if stream == nil {
		return dispatched, fmt.Errorf("plugin %s was replaced before %d could be answered", h.manifest.ID, reqID)
	}
	for {
		select {
		case <-ctx.Done():
			h.retireRequest(gen, reqID)
			return dispatched, ctx.Err()
		case <-stream.done:
			return dispatched, fmt.Errorf("plugin %s stopped before %d was answered", h.manifest.ID, reqID)
		case <-stream.ended:
			for {
				select {
				case line := <-stream.lines:
					if done, err := h.answerFor(line, reqID, result); done {
						return dispatched, err
					}
					continue
				default:
				}
				break
			}
			h.recordErr(stream.endErr)
			return dispatched, fmt.Errorf("read rpc response: %w", stream.endErr)
		case line := <-stream.lines:
			if done, err := h.answerFor(line, reqID, result); done {
				return dispatched, err
			}
		}
	}
}

// writeFrame writes one request frame without blocking past the deadline, and
// reports whether the whole frame reached the pipe. A pipe the plugin stopped
// draining would otherwise hold the write forever and make the RPC timeout
// meaningless; cancelling tears down this exact generation, whose closed pipe
// releases the blocked write. An incomplete frame is no request at all, so the
// caller may treat "not sent" as a failure the Runtime never saw.
func (h *ExternalPluginHost) writeFrame(ctx context.Context, stdin io.WriteCloser, gen int64, frame []byte) (bool, error) {
	written := make(chan error, 1)
	go func() {
		_, err := stdin.Write(frame)
		written <- err
	}()
	select {
	case err := <-written:
		if err != nil {
			h.recordErr(err)
			return false, fmt.Errorf("write rpc request: %w", err)
		}
		return true, nil
	case <-ctx.Done():
		// A frame that already reached the pipe is delivered, so a deadline that
		// expires in the same instant it completed must never be read as "not sent":
		// the write result is preferred whenever it is already available, and only a
		// write that is still blocked is an incomplete frame that desynchronises the
		// stream and requires tearing this generation down.
		select {
		case err := <-written:
			if err != nil {
				h.recordErr(err)
				return false, fmt.Errorf("write rpc request: %w", err)
			}
			return true, ctx.Err()
		default:
		}
		h.shutdownGeneration(gen, false)
		if err := <-written; err != nil {
			return false, ctx.Err()
		}
		return true, ctx.Err()
	}
}
