package smokelib

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// ---------------------------------------------------------------------------
// environment
// ---------------------------------------------------------------------------

type env struct {
	cfg         config
	bin         string
	repo        string
	root        string
	dataDir     string
	webDir      string
	extPath     string
	workspace   string
	ompWS       string
	ompWS2      string
	sentryDir   string
	slackDir    string
	evidenceDir string
	sink        *captureSink
	sinkURL     string
	gw          *gateway
	runtime     runtimeTarget
	// retainedRuntimeSessions records Runtime-created sessions this run did not
	// end, so the operator can attach to them through their own Runtime entry.
	retainedRuntimeSessions []map[string]any
	// nativeRuntimeEnds records what happened to the sessions the Runtime created
	// when --end-runtime-sessions asked the run to end them, so an end that only
	// reached the gateway is distinguishable from one that also reached the
	// Runtime's own native session.
	nativeRuntimeEnds []map[string]any
}

// runtimeTarget is the registered plugin Runtime this run uses. wantID is the
// operator's --runtime-id choice, empty for automatic selection; id is empty
// until a runtime is discovered on the live gateway; harness is the harness the
// selected Runtime is asked to launch inside the new session.
type runtimeTarget struct {
	wantID        string
	id            string
	harness       string
	pluginDir     string
	evidenceDir   string
	declared      []string
	session       string
	sessionSource string
	manifestEnv   map[string]string
}

// providerEnv resolves the effective environment for the selected provider:
// manifest.env takes precedence over ambient environment variables, and explicit
// declarations (including empty strings) are preserved so smoke command
// derivations never diverge from the provider's running process.
func (e *env) providerEnv(key string) (string, bool) {
	if e != nil && e.runtime.manifestEnv != nil {
		if val, ok := e.runtime.manifestEnv[key]; ok {
			return strings.TrimSpace(val), true
		}
	}
	val, ok := os.LookupEnv(key)
	return strings.TrimSpace(val), ok
}

// fixture carries the identifiers produced by earlier checks.
type fixture struct {
	sessA string
	sessB string
	sessC string
	sessD string
	sessE string

	githubOpened   string
	githubOpenedAt time.Time
	linearKeep     string
	linearReplace  string
	sentryEvent    string
	templateID     string
	ompAgent       string
	ompRule        string
	ompEvent       string
	ompSession     string
}

// ---------------------------------------------------------------------------
// capture endpoint for the downstream forwarding plugin
// ---------------------------------------------------------------------------

type capturedRequest struct {
	Path        string         `json:"path"`
	UserAgent   string         `json:"user_agent"`
	ContentType string         `json:"content_type"`
	Body        map[string]any `json:"body"`
	Raw         string         `json:"raw"`
}

type captureSink struct {
	mu       sync.Mutex
	requests []capturedRequest
	fail     atomic.Bool
}

func (c *captureSink) handle(w http.ResponseWriter, r *http.Request) {
	raw, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if c.fail.Load() {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":"smoke induced downstream failure"}`))
		return
	}
	var body map[string]any
	_ = json.Unmarshal(raw, &body)
	c.mu.Lock()
	c.requests = append(c.requests, capturedRequest{
		Path:        r.URL.Path,
		UserAgent:   r.Header.Get("User-Agent"),
		ContentType: r.Header.Get("Content-Type"),
		Body:        body,
		Raw:         string(raw),
	})
	c.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(`{"ok":true}`))
}

func (c *captureSink) snapshot() []capturedRequest {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]capturedRequest, len(c.requests))
	copy(out, c.requests)
	return out
}

// ---------------------------------------------------------------------------
// gateway process
// ---------------------------------------------------------------------------

type gwParams struct {
	bin        string
	dir        string
	dataDir    string
	listen     string
	retention  time.Duration
	webDir     string
	configPath string
	env        []string
}

type gateway struct {
	url        string
	dataDir    string
	cmd        *exec.Cmd
	client     *http.Client
	listenCh   chan string
	done       chan struct{}
	waitErr    chan error
	announce   sync.Once
	mu         sync.Mutex
	lines      []string
	stopped    bool
	exitStatus error
}

func startGateway(r *runner, p gwParams) (*gateway, error) {
	// The gateway no longer owns a harness process, so it is not given an
	// extension to load: sessions are created by a registered Runtime.
	args := []string{"serve",
		"--data-dir", p.dataDir,
		"--listen", p.listen,
		"--retention", p.retention.String(),
		"--web-dir", p.webDir,
	}
	if p.configPath != "" {
		args = append(args, "--config", p.configPath)
	}
	cmd := exec.Command(p.bin, args...)
	cmd.Dir = p.dir
	cmd.Env = p.env
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	stderr, err := cmd.StderrPipe()
	if err != nil {
		return nil, fmt.Errorf("gateway stderr pipe: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("gateway stdout pipe: %w", err)
	}

	g := &gateway{
		dataDir:  p.dataDir,
		client:   &http.Client{},
		listenCh: make(chan string, 1),
		done:     make(chan struct{}),
		waitErr:  make(chan error, 1),
	}
	go g.consume(stdout)
	go g.consume(stderr)

	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start %s: %w", p.bin, err)
	}
	g.cmd = cmd
	go func() {
		werr := cmd.Wait()
		g.exitStatus = werr
		g.waitErr <- werr
		close(g.done)
	}()

	select {
	case url := <-g.listenCh:
		g.url = url
	case werr := <-g.waitErr:
		g.stop()
		return nil, fmt.Errorf("gateway exited before announcing its address (%v); log tail: %s", werr, g.logTail(8))
	case <-time.After(30 * time.Second):
		g.stop()
		return nil, fmt.Errorf("gateway did not announce its listen address within 30s; log tail: %s", g.logTail(8))
	}

	if err := g.health(30 * time.Second); err != nil {
		g.stop()
		return nil, err
	}
	r.logf("gateway up at %s (data dir %s)", g.url, p.dataDir)
	return g, nil
}

func (g *gateway) consume(rc io.Reader) {
	scanner := bufio.NewScanner(rc)
	scanner.Buffer(make([]byte, 0, 64*1024), 1<<20)
	for scanner.Scan() {
		line := scanner.Text()
		g.appendLog(line)
		if idx := strings.Index(line, "AMG listening "); idx >= 0 {
			url := strings.TrimSpace(line[idx+len("AMG listening "):])
			if url != "" {
				g.announce.Do(func() {
					select {
					case g.listenCh <- url:
					default:
					}
				})
			}
		}
	}
}

func (g *gateway) appendLog(line string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.lines = append(g.lines, line)
	if len(g.lines) > 500 {
		g.lines = g.lines[len(g.lines)-500:]
	}
}

func (g *gateway) logTail(n int) string {
	g.mu.Lock()
	defer g.mu.Unlock()
	start := len(g.lines) - n
	if start < 0 {
		start = 0
	}
	return strings.Join(g.lines[start:], " | ")
}

func (g *gateway) logAll() string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return strings.Join(g.lines, "\n")
}

func (g *gateway) health(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	var last error
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, g.url+"/health", nil)
		if err == nil {
			var resp *http.Response
			resp, err = g.client.Do(req)
			if err == nil {
				body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
				_ = resp.Body.Close()
				if resp.StatusCode == http.StatusOK && bytes.Contains(body, []byte(`"ok":true`)) {
					cancel()
					return nil
				}
				err = fmt.Errorf("health status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
			}
		}
		cancel()
		last = err
		time.Sleep(200 * time.Millisecond)
	}
	if last == nil {
		last = errors.New("health polling timed out")
	}
	return fmt.Errorf("gateway health check failed after %s: %w", timeout, last)
}

// stop terminates the gateway and every process it spawned (plugins, OMP).
func (g *gateway) stop() {
	g.mu.Lock()
	if g.stopped {
		g.mu.Unlock()
		return
	}
	g.stopped = true
	cmd := g.cmd
	g.mu.Unlock()

	if cmd == nil || cmd.Process == nil {
		return
	}
	select {
	case <-g.done:
		return
	default:
	}
	_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)
	select {
	case <-g.done:
		return
	case <-time.After(5 * time.Second):
	}
	_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	<-g.done
}

// ---------------------------------------------------------------------------
// HTTP helpers
// ---------------------------------------------------------------------------

func (e *env) do(method, path string, body []byte, headers map[string]string) (int, []byte, error) {
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, e.gw.url+path, reader)
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := e.gw.client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return resp.StatusCode, nil, err
	}
	return resp.StatusCode, raw, nil
}

func (e *env) postJSON(path string, value any, headers map[string]string) (int, []byte, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return 0, nil, err
	}
	return e.do(http.MethodPost, path, raw, headers)
}

func (e *env) getJSON(path string, headers map[string]string) (int, []byte, error) {
	return e.do(http.MethodGet, path, nil, headers)
}

type apiError struct {
	Error string `json:"error"`
}

func errorText(body []byte) string {
	var v apiError
	if json.Unmarshal(body, &v) == nil && v.Error != "" {
		return v.Error
	}
	return strings.TrimSpace(string(body))
}

// tool calls a gateway agent tool. An empty argument map is sent as "{}".
func (e *env) tool(session, name string, args any) (json.RawMessage, error) {
	if args == nil {
		args = map[string]any{}
	}
	raw, err := json.Marshal(args)
	if err != nil {
		return nil, err
	}
	status, body, err := e.do(http.MethodPost, "/api/v1/tools/"+name, raw, map[string]string{"X-AMG-Session-ID": session})
	if err != nil {
		return nil, err
	}
	if status >= 300 {
		return nil, fmt.Errorf("tool %s returned HTTP %d: %s", name, status, errorText(body))
	}
	return json.RawMessage(body), nil
}

func (e *env) toolValue(session, name string, args any) (any, error) {
	raw, err := e.tool(session, name, args)
	if err != nil {
		return nil, err
	}
	var value any
	if err := json.Unmarshal(raw, &value); err != nil {
		return nil, err
	}
	return value, nil
}

// toolError returns the tool error text, or "" when the call succeeded.
func (e *env) toolError(session, name string, args any) string {
	_, err := e.tool(session, name, args)
	if err == nil {
		return ""
	}
	return err.Error()
}

// toolErrorText returns only the gateway-side message, without the tool wrapper.
func (e *env) toolErrorText(session, name string, args any) string {
	if args == nil {
		args = map[string]any{}
	}
	raw, err := json.Marshal(args)
	if err != nil {
		return "marshal: " + err.Error()
	}
	status, body, err := e.do(http.MethodPost, "/api/v1/tools/"+name, raw, map[string]string{"X-AMG-Session-ID": session})
	if err != nil {
		return "transport: " + err.Error()
	}
	if status < 300 {
		return ""
	}
	return errorText(body)
}

func (e *env) cli(args ...string) ([]byte, error) {
	cmd := exec.Command(e.bin, args...)
	cmd.Dir = e.repo
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("amg %s failed: %v: %s", strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	return stdout.Bytes(), nil
}

func decodeInto(raw []byte, target any) error {
	return json.Unmarshal(raw, target)
}

func sameJSON(a, b any) bool {
	return reflect.DeepEqual(a, b)
}

func headerValue(headers map[string]string, key string) (string, bool) {
	for k, v := range headers {
		if strings.EqualFold(k, key) {
			return v, true
		}
	}
	return "", false
}
