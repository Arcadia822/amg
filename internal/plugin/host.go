package plugin

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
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

// ExternalPluginHost manages subprocess lifecycle, caching, and execution bounds.
type ExternalPluginHost struct {
	manifest Manifest
	baseDir  string
	enabled  bool

	mu         sync.Mutex
	cmd        *exec.Cmd
	stdin      io.WriteCloser
	stdout     *bufio.Scanner
	reqID      int64
	running    bool
	lastErr    string
	cachedApps []model.App // In-memory cached app declarations, refreshed on initialize
}

// NewExternalPluginHost loads and validates a plugin manifest.
func NewExternalPluginHost(manifestPath string) (*ExternalPluginHost, error) {
	var absPath string
	var baseDir string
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

	// Strict protocol version verification
	if m.ProtocolVersion == 0 {
		m.ProtocolVersion = SupportedProtocolVersion
	}
	if m.ProtocolVersion != SupportedProtocolVersion {
		return nil, fmt.Errorf("unsupported protocol version %d, expected %d", m.ProtocolVersion, SupportedProtocolVersion)
	}

	// Associate plugin_id with declared apps
	for i := range m.Apps {
		m.Apps[i].PluginID = m.ID
		m.Apps[i].Enabled = true
	}

	host := &ExternalPluginHost{
		manifest:   m,
		baseDir:    baseDir,
		enabled:    true,
		cachedApps: m.Apps,
	}

	return host, nil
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

// Start launches the external plugin subprocess if command is specified.
func (h *ExternalPluginHost) Start(ctx context.Context) error {
	h.mu.Lock()
	defer h.mu.Unlock()

	if !h.enabled {
		return nil
	}
	if h.manifest.Command == "" {
		h.running = true
		return nil
	}
	if h.running {
		return nil
	}

	cmdPath := h.manifest.Command
	if !filepath.IsAbs(cmdPath) && h.baseDir != "" {
		potential := filepath.Join(h.baseDir, cmdPath)
		if _, err := os.Stat(potential); err == nil {
			cmdPath = potential
		}
	}

	cmd := exec.CommandContext(context.Background(), cmdPath, h.manifest.Args...)
	cmd.Dir = h.baseDir

	// Propagate environment and merge manifest.Env
	cmd.Env = os.Environ()
	for k, v := range h.manifest.Env {
		cmd.Env = append(cmd.Env, fmt.Sprintf("%s=%s", k, v))
	}

	stdin, err := cmd.StdinPipe()
	if err != nil {
		h.lastErr = err.Error()
		return fmt.Errorf("plugin %s stdin pipe: %w", h.manifest.ID, err)
	}

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		h.lastErr = err.Error()
		return fmt.Errorf("plugin %s stdout pipe: %w", h.manifest.ID, err)
	}

	cmd.Stderr = os.Stderr

	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		h.lastErr = err.Error()
		return fmt.Errorf("plugin %s start: %w", h.manifest.ID, err)
	}

	h.cmd = cmd
	h.stdin = stdin
	h.stdout = bufio.NewScanner(stdout)
	h.running = true
	h.lastErr = ""

	h.mu.Unlock()
	initErr := h.initializeAndCacheApps(ctx)
	h.mu.Lock()

	if initErr != nil {
		h.lastErr = initErr.Error()
		_ = h.stopProcessLocked()
		return fmt.Errorf("plugin %s initialization failed: %w", h.manifest.ID, initErr)
	}

	return nil
}

// Stop cleanly terminates the external process.
func (h *ExternalPluginHost) Stop() error {
	h.mu.Lock()
	defer h.mu.Unlock()

	return h.stopProcessLocked()
}

func (h *ExternalPluginHost) stopProcessLocked() error {
	if !h.running || h.cmd == nil {
		h.running = false
		return nil
	}

	h.running = false
	if h.stdin != nil {
		_ = h.stdin.Close()
	}

	if h.cmd.Process != nil {
		done := make(chan error, 1)
		go func() {
			done <- h.cmd.Wait()
		}()

		select {
		case <-done:
		case <-time.After(1 * time.Second):
			_ = h.cmd.Process.Kill()
			<-done
		}
	}

	h.cmd = nil
	h.stdin = nil
	h.stdout = nil
	return nil
}

func (h *ExternalPluginHost) initializeAndCacheApps(ctx context.Context) error {
	params := map[string]any{
		"protocol_version": h.manifest.ProtocolVersion,
		"plugin_id":        h.manifest.ID,
	}

	var initResp struct {
		ProtocolVersion int `json:"protocol_version"`
	}
	if err := h.call(ctx, "initialize", params, &initResp); err != nil {
		return err
	}

	if initResp.ProtocolVersion != SupportedProtocolVersion {
		return fmt.Errorf("plugin returned protocol version %d, expected %d", initResp.ProtocolVersion, SupportedProtocolVersion)
	}

	// Fetch apps definition once during initialization and update in-memory cache
	var dynamicApps []model.App
	if err := h.call(ctx, "apps", nil, &dynamicApps); err == nil && len(dynamicApps) > 0 {
		for i := range dynamicApps {
			dynamicApps[i].PluginID = h.manifest.ID
			dynamicApps[i].Enabled = h.enabled
		}
		h.mu.Lock()
		h.cachedApps = dynamicApps
		h.mu.Unlock()
	}

	return nil
}

// Recognize calls plugin recognize RPC if running.
func (h *ExternalPluginHost) Recognize(ctx context.Context, headers map[string]string, body json.RawMessage) (*model.Event, bool, error) {
	h.mu.Lock()
	enabled := h.enabled
	hasCmd := h.manifest.Command != ""
	h.mu.Unlock()

	if !enabled || !hasCmd {
		return nil, false, nil
	}

	params := map[string]any{
		"headers": headers,
		"body":    body,
	}

	type recognizeResp struct {
		Recognized bool         `json:"recognized"`
		Event      *model.Event `json:"event,omitempty"`
	}

	var resp recognizeResp
	err := h.call(ctx, "recognize", params, &resp)
	if err != nil {
		return nil, false, err
	}

	return resp.Event, resp.Recognized, nil
}

// Normalize calls plugin normalize RPC if running.
func (h *ExternalPluginHost) Normalize(ctx context.Context, appID string, event model.Event) (model.Event, error) {
	h.mu.Lock()
	enabled := h.enabled
	hasCmd := h.manifest.Command != ""
	h.mu.Unlock()

	if !enabled || !hasCmd {
		return event, nil
	}

	params := map[string]any{
		"app_id": appID,
		"event":  event,
	}

	type normalizeResp struct {
		Event model.Event `json:"event"`
	}

	var resp normalizeResp
	err := h.call(ctx, "normalize", params, &resp)
	if err != nil {
		return event, err
	}

	return resp.Event, nil
}

// Dispatch executes downstream behavior within an execution boundary timeout (5s).
func (h *ExternalPluginHost) Dispatch(ctx context.Context, event model.BehaviorEvent) error {
	h.mu.Lock()
	enabled := h.enabled
	hasCmd := h.manifest.Command != ""
	h.mu.Unlock()

	if !enabled || !hasCmd {
		return nil
	}

	// 5-second execution boundary (not circuit breaker)
	callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	var resp map[string]any
	err := h.call(callCtx, "dispatch", event, &resp)
	if err != nil {
		h.mu.Lock()
		h.lastErr = fmt.Sprintf("dispatch error: %v", err)
		h.mu.Unlock()
		return fmt.Errorf("plugin %s dispatch failed: %w", h.manifest.ID, err)
	}

	return nil
}

// call issues a line-delimited JSON-RPC 2.0 request and reads the response.
func (h *ExternalPluginHost) call(ctx context.Context, method string, params any, result any) error {
	h.mu.Lock()
	if !h.running || h.stdin == nil || h.stdout == nil {
		h.mu.Unlock()
		return fmt.Errorf("plugin %s is not running", h.manifest.ID)
	}

	reqID := atomic.AddInt64(&h.reqID, 1)
	req := JSONRPCRequest{
		JSONRPC: "2.0",
		ID:      reqID,
		Method:  method,
		Params:  params,
	}

	data, err := json.Marshal(req)
	if err != nil {
		h.mu.Unlock()
		return fmt.Errorf("marshal rpc request: %w", err)
	}
	data = append(data, '\n')

	if _, err := h.stdin.Write(data); err != nil {
		h.lastErr = err.Error()
		h.mu.Unlock()
		return fmt.Errorf("write rpc request: %w", err)
	}

	type readRes struct {
		line []byte
		err  error
	}
	ch := make(chan readRes, 1)

	go func(scanner *bufio.Scanner) {
		if scanner.Scan() {
			ch <- readRes{line: scanner.Bytes(), err: nil}
		} else {
			err := scanner.Err()
			if err == nil {
				err = io.EOF
			}
			ch <- readRes{line: nil, err: err}
		}
	}(h.stdout)

	h.mu.Unlock()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case res := <-ch:
		if res.err != nil {
			h.mu.Lock()
			h.lastErr = res.err.Error()
			h.mu.Unlock()
			return fmt.Errorf("read rpc response: %w", res.err)
		}

		var rpcResp JSONRPCResponse
		if err := json.Unmarshal(res.line, &rpcResp); err != nil {
			return fmt.Errorf("unmarshal rpc response %q: %w", string(res.line), err)
		}

		if rpcResp.Error != nil {
			return rpcResp.Error
		}

		if result != nil && len(rpcResp.Result) > 0 {
			if err := json.Unmarshal(rpcResp.Result, result); err != nil {
				return fmt.Errorf("unmarshal rpc result: %w", err)
			}
		}

		return nil
	}
}
