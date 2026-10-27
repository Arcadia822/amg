// Command smoke is the AMG blackbox end-to-end verification program.
//
// It is run by `make smoke`:
//
//	go run ./scripts/smoke.go --gateway-bin ./bin/amg --repo .
//
// Everything it reports is observed from outside the gateway process: a real
// gateway binary started on a temporary data directory with a dynamic port,
// driven over HTTP, the CLI, stdio/remote MCP (official Go SDK), real external
// plugins installed from repository paths and a real OMP session launched by a
// persistent rule.
//
// It never invents success. A missing prerequisite is reported as an explicit
// failed check that names the prerequisite, and the process exits non-zero.
// It only removes temporary files and processes that it created itself.
package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/arcadia/amg/pkg/model"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/santhosh-tekuri/jsonschema/v6"
	_ "modernc.org/sqlite"
)

const (
	// requestTimeout bounds a single gateway HTTP request.
	requestTimeout = 90 * time.Second
	// MCPTimeout bounds an MCP initialize/tools-list/call round trip.
	mcpTimeout = 60 * time.Second
)

// canonicalTools is the tool set declared by the implementation contract.
// stdio and remote MCP must both expose exactly this set.
var canonicalTools = []string{
	"amg_app",
	"amg_apps",
	"amg_ask",
	"amg_send",
	"amg_subscribe",
	"amg_subscriptions",
	"amg_unsubscribe",
	"amg_validate",
	"amg_wait",
	"amg_catalog",
	"amg_inbox_create",
	"amg_task_create",
	"amg_task_update",
	"amg_clear",
	"amg_notifications",
	"amg_open",
	"amg_runtimes",
}

type check struct {
	Name         string         `json:"name"`
	Status       string         `json:"status"`
	Detail       string         `json:"detail,omitempty"`
	Prerequisite string         `json:"prerequisite,omitempty"`
	Evidence     map[string]any `json:"evidence,omitempty"`
}

type report struct {
	OK               bool     `json:"ok"`
	GatewayBin       string   `json:"gateway_bin"`
	Repo             string   `json:"repo"`
	GatewayURL       string   `json:"gateway_url,omitempty"`
	DurationSeconds  float64  `json:"duration_seconds"`
	Passed           int      `json:"passed"`
	Failed           int      `json:"failed"`
	Skipped          int      `json:"skipped"`
	MissingPrereqs   []string `json:"missing_prerequisites,omitempty"`
	EvidenceLocation string   `json:"evidence_location,omitempty"`
	Checks           []check  `json:"checks"`
}

type config struct {
	gatewayBin  string
	repo        string
	evidenceDir string
	keep        bool
	ompTimeout  time.Duration
	runtime     runtimeOptions
	scenario    string
	// endRuntimeSessions asks the run to end the sessions the Runtime created.
	// It is off by default: the Runtime owns those sessions, so the run keeps
	// them alive and records their native entry for the operator to attach to.
	endRuntimeSessions bool
}

// runtimeOptions configures the genuine plugin Runtime that every new-session
// launch uses. The Runtime is registered by a plugin and owns session creation;
// the smoke harness never executes a harness process itself.
type runtimeOptions struct {
	pluginDir   string
	id          string
	harness     string
	evidenceDir string
}

type runner struct {
	started  time.Time
	mu       sync.Mutex
	checks   []check
	blocked  string
	scenario string
}

func (r *runner) logf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "[smoke %6.1fs] %s\n", time.Since(r.started).Seconds(), fmt.Sprintf(format, args...))
}

func (r *runner) record(c check) {
	r.mu.Lock()
	r.checks = append(r.checks, c)
	r.mu.Unlock()
	switch c.Status {
	case "pass":
		r.logf("PASS %s: %s", c.Name, c.Detail)
	case "skip":
		r.logf("SKIP %s: %s", c.Name, c.Detail)
	default:
		r.logf("FAIL %s: %s", c.Name, c.Detail)
		if c.Prerequisite != "" {
			r.logf("     prerequisite: %s", c.Prerequisite)
		}
	}
}

func (r *runner) pass(name, detail string, evidence map[string]any) {
	r.record(check{Name: name, Status: "pass", Detail: detail, Evidence: evidence})
}

func (r *runner) fail(name, detail string, evidence map[string]any) {
	r.record(check{Name: name, Status: "fail", Detail: detail, Evidence: evidence})
}

func (r *runner) failPrereq(name, detail, prereq string, evidence map[string]any) {
	r.record(check{Name: name, Status: "fail", Detail: detail, Prerequisite: prereq, Evidence: evidence})
}

// unconfirmed records a failed check. An item that cannot be confirmed is a
// failure, never a silent skip, so the report and the exit code stay honest.
func (r *runner) unconfirmed(name, reason string) {
	r.record(check{Name: name, Status: "fail", Detail: "not confirmed: " + reason})
}

// group reports whether the named check group can run at all.
func (r *runner) group(name string) bool {
	if r.scenario != "" && !scenarioMatches(r.scenario, name) {
		return false
	}
	if r.blocked == "" {
		return true
	}
	r.unconfirmed(name, "blocked: "+r.blocked)
	return false
}

var knownScenarioGroups = []string{
	"env.inventory",
	"runtime.registered_target",
	"cli.transport",
	"session.register",
	"catalog.schema",
	"catalog.refresh",
	"subscription.setup",
	"webhook.ingest",
	"session.isolation",
	"detail.readonly",
	"filter.strictness",
	"notification.replacement",
	"clear.targets",
	"message.transport",
	"session.lifecycle",
	"dedup.stability",
	"stream.sse",
	"mcp.transport",
	"plugin.external",
	"inbox.protected_app",
	"inbox.default_addresses",
	"subscription.unified",
	"trigger.failure",
	"trigger.rules",
	"subscription.tool",
	"config.subscriptions",
	"retention.window",
	"channel.ask",
	"historical.archive",
}

func validateScenario(scenarioList string) error {
	if strings.TrimSpace(scenarioList) == "" {
		return nil
	}
	for _, raw := range strings.Split(scenarioList, ",") {
		s := strings.TrimSpace(raw)
		if s == "" {
			continue
		}
		matched := false
		for _, g := range knownScenarioGroups {
			if s == g || strings.HasPrefix(g, s) || strings.Contains(g, s) || (s == "transport" && strings.Contains(g, "transport")) {
				matched = true
				break
			}
		}
		if !matched {
			return fmt.Errorf("unknown scenario %q (must match at least one known smoke scenario group)", s)
		}
	}
	return nil
}

func scenarioDependenciesFor(s string) []string {
	if s == "message" || s == "message.transport" || strings.HasPrefix(s, "message") {
		return []string{"session.register", "subscription.setup"}
	}
	if s == "inbox" || s == "inbox.protected_app" || strings.HasPrefix(s, "inbox") {
		return nil
	}
	if s == "ask" || s == "channel.ask" {
		return nil
	}
	if s == "transport" {
		return []string{"session.register", "catalog.schema", "runtime.registered_target"}
	}
	if s == "cli" || s == "cli.transport" {
		return []string{"session.register", "runtime.registered_target"}
	}
	if s == "mcp" || s == "mcp.transport" {
		return []string{"session.register"}
	}
	if s == "catalog" || s == "catalog.schema" || s == "schema" {
		return []string{"session.register"}
	}
	if s == "catalog.refresh" || s == "refresh" {
		return []string{"session.register", "plugin.external"}
	}
	if strings.Contains(s, "transport") {
		return []string{"session.register", "catalog.schema", "runtime.registered_target"}
	}
	return nil
}

func scenarioMatches(scenarioList, name string) bool {
	for _, raw := range strings.Split(scenarioList, ",") {
		s := strings.TrimSpace(raw)
		if s == "" {
			continue
		}
		if s == name || strings.HasPrefix(name, s) || strings.Contains(name, s) {
			return true
		}
		for _, dep := range scenarioDependenciesFor(s) {
			if dep == name || strings.HasPrefix(name, dep) || strings.Contains(name, dep) {
				return true
			}
		}
	}
	return false
}

func (r *runner) snapshot() []check {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]check, len(r.checks))
	copy(out, r.checks)
	return out
}

func (r *runner) buildReport(cfg config, e *env) report {
	rep := report{
		GatewayBin:      cfg.gatewayBin,
		Repo:            cfg.repo,
		DurationSeconds: time.Since(r.started).Seconds(),
		Checks:          r.snapshot(),
	}
	if e != nil && e.gw != nil {
		rep.GatewayURL = e.gw.url
		rep.EvidenceLocation = e.evidenceDir
	}
	seen := map[string]bool{}
	for _, c := range rep.Checks {
		switch c.Status {
		case "pass":
			rep.Passed++
		case "skip":
			rep.Skipped++
		default:
			rep.Failed++
		}
		if c.Prerequisite != "" && !seen[c.Prerequisite] {
			seen[c.Prerequisite] = true
			rep.MissingPrereqs = append(rep.MissingPrereqs, c.Prerequisite)
		}
	}
	rep.OK = rep.Failed == 0 && rep.Skipped == 0 && len(rep.Checks) > 0
	return rep
}

func parseConfig(args []string) (config, error) {
	var cfg config
	fs := flag.NewFlagSet("smoke", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	fs.StringVar(&cfg.gatewayBin, "gateway-bin", "./bin/amg", "built gateway binary produced by `make build`")
	fs.StringVar(&cfg.repo, "repo", ".", "repository root that holds extensions/, web/ and examples/plugins/")
	fs.StringVar(&cfg.evidenceDir, "evidence-dir", "", "directory that keeps JSON evidence and logs (default <repo>/.amg/logs)")
	fs.BoolVar(&cfg.keep, "keep-temp", false, "keep the temporary data directory instead of deleting it")
	fs.DurationVar(&cfg.ompTimeout, "omp-timeout", 240*time.Second, "how long to wait for a real OMP session to register and read its event")
	fs.StringVar(&cfg.runtime.pluginDir, "runtime-plugin", "",
		"plugin directory that declares the Runtime used for new-session launches (default: the first runtime-declaring plugin under <repo>/examples/plugins)")
	fs.StringVar(&cfg.runtime.harness, "runtime-harness", "omp",
		"harness the selected Runtime launches inside the new session (the interactive entry the launch checks drive)")
	fs.StringVar(&cfg.runtime.id, "runtime-id", "",
		"registered Runtime target id this run drives (default: the selected plugin's local target)")
	fs.StringVar(&cfg.runtime.evidenceDir, "runtime-evidence-dir", "",
		"directory the selected Runtime writes harness evidence logs into, read in addition to <data-dir>/sessions")
	fs.BoolVar(&cfg.endRuntimeSessions, "end-runtime-sessions", false,
		"end the Runtime-created sessions - gateway and, when its entry names one, the Runtime's own native session - at the end of the launch checks (default: keep them for native interaction proof)")
	fs.StringVar(&cfg.scenario, "scenario", "",
		"comma-separated list of smoke scenario groups to run (default: run all groups without omission)")
	if err := fs.Parse(args); err != nil {
		return cfg, err
	}
	if fs.NArg() != 0 {
		return cfg, fmt.Errorf("unexpected arguments: %v", fs.Args())
	}
	if err := validateScenario(cfg.scenario); err != nil {
		return cfg, err
	}
	return cfg, nil
}

func main() {
	cfg, err := parseConfig(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, "smoke:", err)
		os.Exit(2)
	}
	r := &runner{started: time.Now(), scenario: cfg.scenario}
	rep, runErr := r.run(cfg)
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(rep); err != nil {
		fmt.Fprintln(os.Stderr, "smoke: encode report:", err)
	}
	if runErr != nil {
		fmt.Fprintln(os.Stderr, "smoke:", runErr)
	}
	fmt.Fprintf(os.Stderr, "[smoke] %d passed, %d failed, %d skipped\n", rep.Passed, rep.Failed, rep.Skipped)
	if !rep.OK || runErr != nil {
		os.Exit(1)
	}
}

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
	// signedWebhookSecret is this run's owned signing secret, stored in the gateway
	// vault before any scenario posts a GitHub or Linear webhook, so every signed
	// request this run sends is verified against material nobody else holds.
	signedWebhookSecret string
	gw                  *gateway
	runtime             runtimeTarget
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

// ---------------------------------------------------------------------------
// wire types (mirror of the public API, no internal imports)
// ---------------------------------------------------------------------------

type wireCondition struct {
	Path  string          `json:"path"`
	Op    string          `json:"op"`
	Value json.RawMessage `json:"value"`
}

type wireSummary struct {
	Title string `json:"title"`
	Body  string `json:"body"`
}

type wireSource struct {
	Platform string            `json:"platform"`
	Verified bool              `json:"verified"`
	Headers  map[string]string `json:"headers"`
}

type wireEvent struct {
	ID         string          `json:"id"`
	AppID      string          `json:"app_id"`
	Type       string          `json:"type"`
	Channel    string          `json:"channel"`
	DedupKey   string          `json:"dedup_key"`
	MergeKey   string          `json:"merge_key"`
	Summary    wireSummary     `json:"summary"`
	Data       json.RawMessage `json:"data"`
	Source     wireSource      `json:"source"`
	ReplyTo    string          `json:"reply_to"`
	ReceivedAt time.Time       `json:"received_at"`
}

type wireState struct {
	SubscriberID         string `json:"subscriber_id"`
	EventID              string `json:"event_id"`
	Seen                 bool   `json:"seen"`
	NotificationCleared  bool   `json:"notification_cleared"`
	NotificationReplaced bool   `json:"notification_replaced"`
	Notify               bool   `json:"notify"`
}

type wireEventRow struct {
	ID         string      `json:"id"`
	AppID      string      `json:"app_id"`
	Type       string      `json:"type"`
	Channel    string      `json:"channel"`
	Summary    wireSummary `json:"summary"`
	ReceivedAt time.Time   `json:"received_at"`
	State      wireState   `json:"state"`
}

type wireEventPage struct {
	Events     []wireEventRow `json:"events"`
	NextCursor string         `json:"next_cursor"`
}

type wireNotification struct {
	ID      string      `json:"id"`
	EventID string      `json:"event_id"`
	AppID   string      `json:"app_id"`
	Summary wireSummary `json:"summary"`
}

type wireTrigger struct {
	ID             string `json:"id"`
	EventID        string `json:"event_id"`
	SubscriptionID string `json:"subscription_id"`
	OwnerID        string `json:"owner_id"`
	AgentID        string `json:"agent_id"`
	Status         string `json:"status"`
	SessionID      string `json:"session_id"`
	Error          string `json:"error"`
	Instruction    string `json:"instruction"`
	// The delivery facts of the Runtime that created the session: which target
	// was asked, the stable delivery id, the Runtime-side reference and the
	// user-facing entry it returned.
	Runtime           string          `json:"runtime"`
	RuntimeRequestID  string          `json:"runtime_request_id"`
	RuntimeSessionRef string          `json:"runtime_session_ref"`
	Entry             json.RawMessage `json:"entry"`
}

type wireDetail struct {
	Event           wireEvent            `json:"event"`
	State           wireState            `json:"state"`
	Triggers        []wireTrigger        `json:"triggers"`
	BehaviorResults []wireBehaviorResult `json:"behavior_results"`
}

// wireBehaviorResult mirrors the read-only downstream behavior outcome that the
// gateway records per subscriber and event.
type wireBehaviorResult struct {
	ID             string `json:"id"`
	EventID        string `json:"event_id"`
	SubscriberID   string `json:"subscriber_id"`
	SubscriptionID string `json:"subscription_id"`
	BehaviorID     string `json:"behavior_id"`
	Point          string `json:"point"`
	Status         string `json:"status"`
	Error          string `json:"error"`
}

type wireAppBadge struct {
	App         wireApp `json:"app"`
	UnreadCount int     `json:"unread_count"`
}

type wireApp struct {
	ID         string          `json:"id"`
	Name       string          `json:"name"`
	PluginID   string          `json:"plugin_id"`
	Enabled    bool            `json:"enabled"`
	Schema     json.RawMessage `json:"schema"`
	EventTypes []string        `json:"event_types"`
	Fields     []wireField     `json:"fields"`
	Templates  []wireTemplate  `json:"templates"`
	Delivery   struct {
		Modes         []string `json:"modes"`
		DefaultMode   string   `json:"default_mode"`
		DefaultNotify bool     `json:"default_notify"`
	} `json:"delivery"`
}

type wireField struct {
	Path        string            `json:"path"`
	Type        string            `json:"type"`
	Description string            `json:"description"`
	Enum        []json.RawMessage `json:"enum"`
}

type wireTemplate struct {
	ID         string          `json:"id"`
	Title      string          `json:"title"`
	Parameters []wireField     `json:"parameters"`
	Conditions []wireCondition `json:"conditions"`
}

type wirePlugin struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	Version   string    `json:"version"`
	Enabled   bool      `json:"enabled"`
	Error     string    `json:"error"`
	Apps      []wireApp `json:"apps"`
	Behaviors []string  `json:"behaviors"`
}

type wireSubscriber struct {
	ID        string `json:"id"`
	Kind      string `json:"kind"`
	Title     string `json:"title"`
	Status    string `json:"status"`
	Connected bool   `json:"connected"`
	// OwnerID is the resolved stable identity when the gateway exposes it.
	OwnerID string `json:"owner_id"`
}

// wireSetup is the new-session launch snapshot: the selected Runtime that owns
// session creation plus the resolved harness/workspace/instruction, plus
// inherited args when the existing configuration supplied them (args are never
// a new model input field).
type wireSetup struct {
	Runtime     string   `json:"runtime"`
	Harness     string   `json:"harness"`
	Workspace   string   `json:"workspace"`
	Instruction string   `json:"instruction"`
	Args        []string `json:"args"`
}

// wireSubscription is the single unified subscription record for both modes.
// It replaces the legacy session subscription (session_id/app_id/conditions/
// notify) and the standalone persistent rule wire type.
type wireSubscription struct {
	ID                 string          `json:"id"`
	Mode               string          `json:"mode"`
	OwnerID            string          `json:"owner_id"`
	CreatedBySessionID string          `json:"created_by_session_id"`
	App                string          `json:"app"`
	Channel            string          `json:"channel"`
	Filters            []wireCondition `json:"filters"`
	EnableNotify       bool            `json:"enable-notify"`
	Once               bool            `json:"once"`
	Deadline           string          `json:"deadline"`
	NewSessionSetup    *wireSetup      `json:"new-session-setup"`
	Enabled            bool            `json:"enabled"`
	Behaviors          []string        `json:"behaviors"`
	CreatedAt          time.Time       `json:"created_at"`
	Status             string          `json:"status"`
	ExpiredAt          string          `json:"expired_at"`
	TerminatedAt       string          `json:"terminated_at"`
	TerminalEventID    string          `json:"terminal_event_id"`
}

type wireValidate struct {
	Valid      bool            `json:"valid"`
	Conditions []wireCondition `json:"conditions"`
}

type wireOpen struct {
	EventID    string    `json:"event_id"`
	State      wireState `json:"state"`
	Content    string    `json:"content"`
	Offset     int       `json:"offset"`
	TotalChars int       `json:"total_chars"`
	HasMore    bool      `json:"has_more"`
	NextOffset *int      `json:"next_offset"`
}

// wireSubscriptions is the existing UI read route body. It carries only the
// unified records: the legacy persistent_rules split is gone.
type wireSubscriptions struct {
	Subscriptions []wireSubscription `json:"subscriptions"`
}

// ---------------------------------------------------------------------------
// read-only HTTP surface (exactly what the human UI reads)
// ---------------------------------------------------------------------------

func (e *env) uiBadges(session string) ([]wireAppBadge, error) {
	status, body, err := e.getJSON("/api/v1/subscribers/"+session+"/apps", nil)
	if err != nil {
		return nil, err
	}
	if status >= 300 {
		return nil, fmt.Errorf("ui badges HTTP %d: %s", status, errorText(body))
	}
	var badges []wireAppBadge
	if err := json.Unmarshal(body, &badges); err != nil {
		return nil, fmt.Errorf("decode ui badges: %w (%s)", err, string(body))
	}
	return badges, nil
}

func (e *env) uiEvents(session, appID string, limit int) (wireEventPage, error) {
	path := fmt.Sprintf("/api/v1/subscribers/%s/apps/%s/events?limit=%d", session, appID, limit)
	status, body, err := e.getJSON(path, nil)
	if err != nil {
		return wireEventPage{}, err
	}
	if status >= 300 {
		return wireEventPage{}, fmt.Errorf("ui events HTTP %d: %s", status, errorText(body))
	}
	var page wireEventPage
	if err := json.Unmarshal(body, &page); err != nil {
		return wireEventPage{}, fmt.Errorf("decode ui events: %w (%s)", err, string(body))
	}
	return page, nil
}

// uiEventsAuthorized reads one subscriber's App events with the documented bearer
// credential, so a protected App's page is read only by a request that may read it.
func (e *env) uiEventsAuthorized(session, appID string, limit int, bearer string) (wireEventPage, error) {
	path := fmt.Sprintf("/api/v1/subscribers/%s/apps/%s/events?limit=%d", session, appID, limit)
	status, body, err := e.getJSON(path, bearerHeaders(bearer))
	if err != nil {
		return wireEventPage{}, err
	}
	if status >= 300 {
		return wireEventPage{}, fmt.Errorf("ui events HTTP %d: %s", status, errorText(body))
	}
	var page wireEventPage
	if err := json.Unmarshal(body, &page); err != nil {
		return wireEventPage{}, fmt.Errorf("decode ui events: %w (%s)", err, string(body))
	}
	return page, nil
}

// appEvents reads one App's delivered events as the calling session through the
// agent tool path, which is the read that resolves Inbox default addresses and
// the staging App (the UI route carries no session identity).
func (e *env) appEvents(session, appID, scope string) (wireEventPage, error) {
	args := map[string]any{"app_id": appID, "limit": 50}
	if scope != "" {
		args["scope"] = scope
	}
	raw, err := e.tool(session, "amg_app", args)
	if err != nil {
		return wireEventPage{}, err
	}
	var page wireEventPage
	if err := json.Unmarshal(raw, &page); err != nil {
		return wireEventPage{}, fmt.Errorf("decode app events: %w (%s)", err, string(raw))
	}
	return page, nil
}

// openEvent reads one event through the agent amg_open path and returns the
// event JSON it discloses, exactly as a model would see it.
func (e *env) openEvent(session, eventID string) (wireEvent, error) {
	raw, err := e.tool(session, "amg_open", map[string]any{"event_id": eventID})
	if err != nil {
		return wireEvent{}, err
	}
	var open wireOpen
	if err := json.Unmarshal(raw, &open); err != nil {
		return wireEvent{}, fmt.Errorf("decode amg_open: %w (%s)", err, string(raw))
	}
	var event wireEvent
	if err := json.Unmarshal([]byte(open.Content), &event); err != nil {
		return wireEvent{}, fmt.Errorf("decode opened event: %w (%s)", err, open.Content)
	}
	return event, nil
}

// appBadges reads the per-App unread counts as the calling session through the
// agent tool path, so Inbox default addresses are authorized by the caller's
// own registered rules instead of a UI-route credential.
func (e *env) appBadges(session string) ([]wireAppBadge, error) {
	raw, err := e.tool(session, "amg_apps", nil)
	if err != nil {
		return nil, err
	}
	var badges []wireAppBadge
	if err := json.Unmarshal(raw, &badges); err != nil {
		return nil, fmt.Errorf("decode app badges: %w (%s)", err, string(raw))
	}
	return badges, nil
}

// uiBadgesAuthorized reads the per-App unread counts one request may actually
// see: a protected App the request cannot read is absent from the list, never
// present with a zero count.
func (e *env) uiBadgesAuthorized(session, bearer string) ([]wireAppBadge, error) {
	status, body, err := e.getJSON("/api/v1/subscribers/"+session+"/apps", bearerHeaders(bearer))
	if err != nil {
		return nil, err
	}
	if status >= 300 {
		return nil, fmt.Errorf("ui badges HTTP %d: %s", status, errorText(body))
	}
	var badges []wireAppBadge
	if err := json.Unmarshal(body, &badges); err != nil {
		return nil, fmt.Errorf("decode ui badges: %w (%s)", err, string(body))
	}
	return badges, nil
}

// bearerHeaders renders one request's documented credential as its only
// transport: the Authorization header. An empty credential adds no header.
func bearerHeaders(bearer string) map[string]string {
	if strings.TrimSpace(bearer) == "" {
		return nil
	}
	return map[string]string{"Authorization": "Bearer " + bearer}
}

func (e *env) uiDetail(session, eventID string) (wireDetail, error) {
	status, body, err := e.getJSON("/api/v1/subscribers/"+session+"/events/"+eventID, nil)
	if err != nil {
		return wireDetail{}, err
	}
	if status >= 300 {
		return wireDetail{}, fmt.Errorf("ui detail HTTP %d: %s", status, errorText(body))
	}
	var detail wireDetail
	if err := json.Unmarshal(body, &detail); err != nil {
		return wireDetail{}, fmt.Errorf("decode ui detail: %w (%s)", err, string(body))
	}
	return detail, nil
}

func (e *env) uiNotifications(session string) ([]wireNotification, error) {
	status, body, err := e.getJSON("/api/v1/subscribers/"+session+"/notifications", nil)
	if err != nil {
		return nil, err
	}
	if status >= 300 {
		return nil, fmt.Errorf("ui notifications HTTP %d: %s", status, errorText(body))
	}
	var list []wireNotification
	if err := json.Unmarshal(body, &list); err != nil {
		return nil, fmt.Errorf("decode ui notifications: %w (%s)", err, string(body))
	}
	return list, nil
}

func (e *env) uiTriggers(session string) ([]wireTrigger, error) {
	status, body, err := e.getJSON("/api/v1/subscribers/"+session+"/triggers", nil)
	if err != nil {
		return nil, err
	}
	if status >= 300 {
		return nil, fmt.Errorf("ui triggers HTTP %d: %s", status, errorText(body))
	}
	var list []wireTrigger
	if err := json.Unmarshal(body, &list); err != nil {
		return nil, fmt.Errorf("decode ui triggers: %w (%s)", err, string(body))
	}
	return list, nil
}

func (e *env) uiSubscriptions(session string) ([]wireSubscription, error) {
	status, body, err := e.getJSON("/api/v1/subscribers/"+session+"/rules", nil)
	if err != nil {
		return nil, err
	}
	if status >= 300 {
		return nil, fmt.Errorf("ui subscriptions HTTP %d: %s", status, errorText(body))
	}
	var wrapper wireSubscriptions
	if err := json.Unmarshal(body, &wrapper); err != nil {
		return nil, fmt.Errorf("decode ui subscriptions: %w (%s)", err, string(body))
	}
	return wrapper.Subscriptions, nil
}

func (e *env) uiApps() ([]wireApp, error) {
	status, body, err := e.getJSON("/api/v1/apps", nil)
	if err != nil {
		return nil, err
	}
	if status >= 300 {
		return nil, fmt.Errorf("ui apps HTTP %d: %s", status, errorText(body))
	}
	var apps []wireApp
	if err := json.Unmarshal(body, &apps); err != nil {
		return nil, fmt.Errorf("decode ui apps: %w (%s)", err, string(body))
	}
	return apps, nil
}

func (e *env) uiPlugins() ([]wirePlugin, error) {
	status, body, err := e.getJSON("/api/v1/plugins", nil)
	if err != nil {
		return nil, err
	}
	if status >= 300 {
		return nil, fmt.Errorf("ui plugins HTTP %d: %s", status, errorText(body))
	}
	var plugins []wirePlugin
	if err := json.Unmarshal(body, &plugins); err != nil {
		return nil, fmt.Errorf("decode ui plugins: %w (%s)", err, string(body))
	}
	return plugins, nil
}

func (e *env) uiSubscribers() ([]wireSubscriber, error) {
	status, body, err := e.getJSON("/api/v1/subscribers", nil)
	if err != nil {
		return nil, err
	}
	if status >= 300 {
		return nil, fmt.Errorf("ui subscribers HTTP %d: %s", status, errorText(body))
	}
	var subs []wireSubscriber
	if err := json.Unmarshal(body, &subs); err != nil {
		return nil, fmt.Errorf("decode ui subscribers: %w (%s)", err, string(body))
	}
	return subs, nil
}

// ---------------------------------------------------------------------------
// convenience
// ---------------------------------------------------------------------------

func badgeFor(badges []wireAppBadge, appID string) (int, bool) {
	for _, b := range badges {
		if b.App.ID == appID {
			return b.UnreadCount, true
		}
	}
	return 0, false
}

func findEvent(page wireEventPage, eventID string) (wireEventRow, bool) {
	for _, row := range page.Events {
		if row.ID == eventID {
			return row, true
		}
	}
	return wireEventRow{}, false
}

func hasEvent(page wireEventPage, eventID string) bool {
	_, ok := findEvent(page, eventID)
	return ok
}

func notificationFor(list []wireNotification, eventID string) (wireNotification, bool) {
	for _, n := range list {
		if n.EventID == eventID {
			return n, true
		}
	}
	return wireNotification{}, false
}

func triggerFor(list []wireTrigger, eventID, subscriptionID string) (wireTrigger, bool) {
	for _, t := range list {
		if t.EventID != eventID {
			continue
		}
		if subscriptionID == "" || t.SubscriptionID == subscriptionID {
			return t, true
		}
	}
	return wireTrigger{}, false
}

// postWebhook posts one payload to the inbound boundary. A payload that identifies
// itself as GitHub or Linear is signed with this run's owned secret over the exact
// bytes sent, because the gateway verifies those declarations before ingestion.
func (e *env) postWebhook(body map[string]any, headers map[string]string) (wireEvent, int, []byte, error) {
	raw, err := json.Marshal(body)
	if err != nil {
		return wireEvent{}, 0, nil, err
	}
	headers = e.signWebhookHeaders(headers, raw)
	status, respBody, err := e.do(http.MethodPost, "/webhook", raw, headers)
	if err != nil {
		return wireEvent{}, status, respBody, err
	}
	if status >= 300 {
		return wireEvent{}, status, respBody, fmt.Errorf("webhook rejected with HTTP %d: %s", status, errorText(respBody))
	}
	var ev wireEvent
	if err := json.Unmarshal(respBody, &ev); err != nil {
		return wireEvent{}, status, respBody, fmt.Errorf("decode webhook response: %w (%s)", err, string(respBody))
	}
	return ev, status, respBody, nil
}

// signWebhookHeaders adds the signature a declared rule requires to a payload that
// claims a signed source. The signature is computed over the exact bytes posted, so
// a re-encoded body can never be credited with an earlier signature.
func (e *env) signWebhookHeaders(headers map[string]string, body []byte) map[string]string {
	signed := make(map[string]string, len(headers)+1)
	for k, v := range headers {
		signed[k] = v
	}
	if _, github := headerValue(signed, "X-GitHub-Event"); github {
		mac := hmac.New(sha256.New, []byte(e.signedWebhookSecret))
		mac.Write(body)
		signed["X-Hub-Signature-256"] = "sha256=" + hex.EncodeToString(mac.Sum(nil))
	}
	if _, linear := headerValue(signed, "Linear-Event"); linear {
		mac := hmac.New(sha256.New, []byte(e.signedWebhookSecret))
		mac.Write(body)
		signed["Linear-Signature"] = hex.EncodeToString(mac.Sum(nil))
	}
	return signed
}

// storeWebhookSecrets puts this run's owned signing secret into the gateway vault for
// the two built-in Apps that declare inbound signatures. It runs before any scenario
// posts a webhook and reports a gateway that cannot store it as a failed prerequisite,
// so a later signed post never fails for a reason that belongs here.
func (r *runner) storeWebhookSecrets(e *env) {
	secret := fmt.Sprintf("smoke-webhook-secret-%d", time.Now().UnixNano())
	e.signedWebhookSecret = secret
	evidence := map[string]any{"apps": []string{"github", "linear"}, "secret_source": "run-owned"}
	for _, app := range []string{"github", "linear"} {
		body, err := json.Marshal(map[string]any{"value": secret, "rev": 0})
		if err != nil {
			r.fail("webhook.signing_secret", "encode vault body: "+err.Error(), evidence)
			return
		}
		status, raw, err := e.do(http.MethodPut, "/api/v1/apps/"+app+"/vault/webhook_secret", body, nil)
		if err != nil || status != http.StatusOK {
			r.failPrereq("webhook.signing_secret", fmt.Sprintf("storing the %s webhook secret returned HTTP %d: %v %s", app, status, err, errorText(raw)),
				"a gateway whose App vault accepts a management write", evidence)
			return
		}
		if bytes.Contains(raw, []byte(secret)) {
			r.fail("webhook.signing_secret", "the vault write echoed the stored secret", evidence)
			return
		}
	}
	r.pass("webhook.signing_secret", "the run-owned signing secret is stored for the declared GitHub and Linear Apps", evidence)
}

// registration builds a session registration body. launch_settings carries the
// inherited harness/workspace/args; launch_bound marks a plugin-bound session
// whose registered context the gateway enforces; owner_id is the stable
// identity when the caller supplies one.
func (e *env) registration(id, title, owner, harness, workspace string, args []string, bound bool) map[string]any {
	if harness == "" {
		harness = "omp"
	}
	if workspace == "" {
		workspace = e.workspace
	}
	settings := map[string]any{"harness": harness, "workspace": workspace}
	if len(args) > 0 {
		settings["args"] = args
	}
	payload := map[string]any{
		"id":              id,
		"kind":            "session",
		"title":           title,
		"status":          "active",
		"connected":       true,
		"launch_settings": settings,
	}
	if owner != "" {
		payload["owner_id"] = owner
	}
	if bound {
		payload["launch_bound"] = true
	}
	return payload
}

// registrationWithSettings builds a registration body with an explicit
// launch_settings object (and optional owner), so a conflicting reconnect can
// be sent to the real route.
func (e *env) registrationWithSettings(id, title string, settings map[string]any, owner string) map[string]any {
	payload := map[string]any{
		"id":              id,
		"kind":            "session",
		"title":           title,
		"status":          "active",
		"connected":       true,
		"launch_settings": settings,
	}
	if owner != "" {
		payload["owner_id"] = owner
	}
	return payload
}

// registerSessionRaw sends the harness session registration and returns the
// raw status so refusals (for example an ended session id) can be asserted.
func (e *env) registerSessionRaw(id, title string) (int, []byte, error) {
	return e.postJSON("/api/v1/sessions", e.registration(id, title, "", "", "", nil, false), nil)
}

// registerSessionBody sends an explicit registration body, so launch_settings
// conflicts and owner replacement can be asserted against the real route.
func (e *env) registerSessionBody(payload map[string]any) (int, []byte, error) {
	return e.postJSON("/api/v1/sessions", payload, nil)
}

func (e *env) registerOwnedSession(id, title, owner, harness, workspace string, bound bool) (wireSubscriber, error) {
	status, body, err := e.postJSON("/api/v1/sessions", e.registration(id, title, owner, harness, workspace, nil, bound), nil)
	if err != nil {
		return wireSubscriber{}, err
	}
	if status >= 300 {
		return wireSubscriber{}, fmt.Errorf("register session HTTP %d: %s", status, errorText(body))
	}
	var sub wireSubscriber
	if err := json.Unmarshal(body, &sub); err != nil {
		return wireSubscriber{}, fmt.Errorf("decode session: %w (%s)", err, string(body))
	}
	return sub, nil
}

func (e *env) registerSession(id, title string) (wireSubscriber, error) {
	return e.registerOwnedSession(id, title, "", "", "", false)
}

func (e *env) endSession(id string) error {
	status, body, err := e.postJSON("/api/v1/sessions/"+id+"/end", map[string]any{}, nil)
	if err != nil {
		return err
	}
	if status >= 300 {
		return fmt.Errorf("end session HTTP %d: %s", status, errorText(body))
	}
	return nil
}

func (e *env) subscribe(session string, args map[string]any) (wireSubscription, error) {
	raw, err := e.tool(session, "amg_subscribe", args)
	if err != nil {
		return wireSubscription{}, err
	}
	var sub wireSubscription
	if err := json.Unmarshal(raw, &sub); err != nil {
		return wireSubscription{}, fmt.Errorf("decode subscription: %w (%s)", err, string(raw))
	}
	return sub, nil
}

// toolWithHeaders calls a tool with custom request headers (such as Idempotency-Key).
func (e *env) toolWithHeaders(session, name string, args any, extraHeaders map[string]string) (int, json.RawMessage, error) {
	if args == nil {
		args = map[string]any{}
	}
	headers := map[string]string{}
	if session != "" {
		headers["X-AMG-Session-ID"] = session
	}
	for k, v := range extraHeaders {
		headers[k] = v
	}
	status, body, err := e.postJSON("/api/v1/tools/"+name, args, headers)
	if err != nil {
		return 0, nil, err
	}
	if status >= 300 {
		return status, nil, fmt.Errorf("HTTP %d: %s", status, errorText(body))
	}
	return status, body, nil
}

// toolWithOp calls a tool with an Idempotency-Key header representing the transport operation identity.
func (e *env) toolWithOp(session, name string, args any, opID string) (json.RawMessage, error) {
	headers := map[string]string{}
	if opID != "" {
		headers["Idempotency-Key"] = opID
	}
	_, raw, err := e.toolWithHeaders(session, name, args, headers)
	return raw, err
}

// sendMessage publishes a direct or channel message through the real tool and
// returns the created event.
func (e *env) sendMessage(session string, args map[string]any) (wireEvent, error) {
	raw, err := e.tool(session, "amg_send", args)
	if err != nil {
		return wireEvent{}, err
	}
	var event wireEvent
	if err := json.Unmarshal(raw, &event); err != nil {
		return wireEvent{}, fmt.Errorf("decode sent message: %w (%s)", err, string(raw))
	}
	return event, nil
}

// sendMessageWithOp publishes a message with an Idempotency-Key transport header.
func (e *env) sendMessageWithOp(session string, args map[string]any, opID string) (wireEvent, error) {
	raw, err := e.toolWithOp(session, "amg_send", args, opID)
	if err != nil {
		return wireEvent{}, err
	}
	var event wireEvent
	if err := json.Unmarshal(raw, &event); err != nil {
		return wireEvent{}, fmt.Errorf("decode sent message: %w (%s)", err, string(raw))
	}
	return event, nil
}

// unsubscribe cancels one subscription through the real caller-scoped tool.
func (e *env) unsubscribe(session, id string) error {
	_, err := e.tool(session, "amg_unsubscribe", map[string]any{subscribeIDArg: id})
	return err
}

// toolSubscriptions reads the subscriptions the calling session can manage.
func (e *env) toolSubscriptions(session string) ([]wireSubscription, error) {
	raw, err := e.tool(session, "amg_subscriptions", nil)
	if err != nil {
		return nil, err
	}
	var list []wireSubscription
	if err := json.Unmarshal(raw, &list); err != nil {
		return nil, fmt.Errorf("decode amg_subscriptions: %w (%s)", err, string(raw))
	}
	return list, nil
}

// allSubscriptions reads the admin management route, optionally filtered by
// owner_id.
func (e *env) allSubscriptions(owner string) ([]wireSubscription, error) {
	path := "/api/v1/subscriptions"
	if owner != "" {
		path += "?owner_id=" + owner
	}
	status, body, err := e.getJSON(path, nil)
	if err != nil {
		return nil, err
	}
	if status >= 300 {
		return nil, fmt.Errorf("subscriptions HTTP %d: %s", status, errorText(body))
	}
	var list []wireSubscription
	if err := json.Unmarshal(body, &list); err != nil {
		return nil, fmt.Errorf("decode subscriptions: %w (%s)", err, string(body))
	}
	return list, nil
}

// subscriptionByID finds one record in the admin list.
func (e *env) subscriptionByID(id string) (wireSubscription, bool, error) {
	list, err := e.allSubscriptions("")
	if err != nil {
		return wireSubscription{}, false, err
	}
	for _, sub := range list {
		if sub.ID == id {
			return sub, true, nil
		}
	}
	return wireSubscription{}, false, nil
}

// toolSchema reads one /api/v1/tool-schemas entry and returns both the decoded
// entry and its raw JSON, so both structure and declared values can be checked.
func (e *env) toolSchema(name string) (map[string]any, string, error) {
	status, body, err := e.getJSON("/api/v1/tool-schemas", nil)
	if err != nil {
		return nil, "", err
	}
	if status >= 300 {
		return nil, "", fmt.Errorf("tool-schemas HTTP %d: %s", status, errorText(body))
	}
	var entries []map[string]any
	if err := json.Unmarshal(body, &entries); err != nil {
		return nil, "", fmt.Errorf("decode tool-schemas: %w (%s)", err, string(body))
	}
	for _, entry := range entries {
		if entry["name"] == name {
			raw, err := json.Marshal(entry)
			if err != nil {
				return nil, "", err
			}
			return entry, string(raw), nil
		}
	}
	return nil, "", fmt.Errorf("tool %q is not declared by /api/v1/tool-schemas", name)
}

func eqCondition(path string, value any) map[string]any {
	return map[string]any{"path": path, "op": "eq", "value": value}
}

// opCondition builds a filter with an explicit operator; the value is encoded as
// JSON exactly as given, so exists keeps a boolean and gte/lte keep a number.
func opCondition(path, op string, value any) map[string]any {
	return map[string]any{"path": path, "op": op, "value": value}
}

// conditionsToFilters rewrites declared or expanded conditions into the unified
// filter input shape, preserving path, operator and value exactly. It returns
// nil when any value cannot be re-encoded, so a partial rewrite is never sent.
func conditionsToFilters(conditions []wireCondition) []any {
	if len(conditions) == 0 {
		return nil
	}
	filters := make([]any, 0, len(conditions))
	for _, cond := range conditions {
		var value any
		if err := json.Unmarshal(cond.Value, &value); err != nil {
			return nil
		}
		filters = append(filters, map[string]any{"path": cond.Path, "op": cond.Op, "value": value})
	}
	return filters
}

// ---------------------------------------------------------------------------
// unified subscription request builders
//
// One place names the wire contract: app is required, mode defaults to
// in-session, filters are strict eq/in with AND semantics, enable-notify
// defaults to false, and new-session-setup is valid only for mode=new-session
// with a non-empty instruction and a resolvable harness/workspace.
// ---------------------------------------------------------------------------

const (
	subscribeAppArg        = "app"
	subscribeModeArg       = "mode"
	subscribeFiltersArg    = "filters"
	subscribeNotifyArg     = "enable-notify"
	subscribeSetupArg      = "new-session-setup"
	subscribeChannelArg    = "channel"
	subscribeBehaviorsArg  = "behaviors"
	subscribeIDArg         = "subscription_id"
	subscribeOwnerArg      = "owner_id"
	subscriptionEnabledArg = "enabled"

	modeInSession  = "in-session"
	modeNewSession = "new-session"
)

// legacySubscriptionKeys are the removed wire names. A unified record must not
// carry them.
var legacySubscriptionKeys = []string{"app_id", "conditions", "notify", "session_id", "agent_id", "rule_id", "instruction", "persistent_rules"}

// setupArg builds the resolved new-session launch snapshot input. The Runtime is
// the execution target and is a required field of every newly created snapshot.
func setupArg(runtimeID, harness, workspace, instruction string) map[string]any {
	return map[string]any{
		"runtime":     runtimeID,
		"harness":     harness,
		"workspace":   workspace,
		"instruction": instruction,
	}
}

// setupArgWithoutRuntime builds a snapshot that deliberately omits the required
// Runtime target, used only to prove the creation-time rejection.
func setupArgWithoutRuntime(harness, workspace, instruction string) map[string]any {
	return map[string]any{"harness": harness, "workspace": workspace, "instruction": instruction}
}

// inSessionArgs builds an in-session subscription request.
func inSessionArgs(app string, enableNotify bool, filters []any) map[string]any {
	args := map[string]any{subscribeAppArg: app, subscribeNotifyArg: enableNotify}
	if len(filters) > 0 {
		args[subscribeFiltersArg] = filters
	}
	return args
}

// newSessionArgs builds a new-session subscription request with an explicit
// resolved setup, including the Runtime that owns session creation.
func newSessionArgs(app string, filters []any, runtimeID, harness, workspace, instruction string, enableNotify bool) map[string]any {
	args := map[string]any{
		subscribeAppArg:    app,
		subscribeModeArg:   modeNewSession,
		subscribeNotifyArg: enableNotify,
		subscribeSetupArg:  setupArg(runtimeID, harness, workspace, instruction),
	}
	if len(filters) > 0 {
		args[subscribeFiltersArg] = filters
	}
	return args
}

// durableNewSessionBody builds a durable new-session row body, used by the
// config file and the admin/CLI management route.
func durableNewSessionBody(owner, app string, filters []any, enabled, enableNotify bool, runtimeID, harness, workspace, instruction string) map[string]any {
	body := map[string]any{
		subscribeOwnerArg:      owner,
		subscribeModeArg:       modeNewSession,
		subscribeAppArg:        app,
		subscriptionEnabledArg: enabled,
		subscribeNotifyArg:     enableNotify,
		subscribeSetupArg:      setupArg(runtimeID, harness, workspace, instruction),
	}
	if len(filters) > 0 {
		body[subscribeFiltersArg] = filters
	}
	return body
}

// subscriptionHas reports whether the list holds that subscription id.
func subscriptionHas(list []wireSubscription, id string) bool {
	for _, sub := range list {
		if sub.ID == id {
			return true
		}
	}
	return false
}

// subscriptionIDs returns the sorted ids of a managed subscription list.
func subscriptionIDs(list []wireSubscription) []string {
	ids := make([]string, 0, len(list))
	for _, sub := range list {
		ids = append(ids, sub.ID)
	}
	sort.Strings(ids)
	return ids
}

// ---------------------------------------------------------------------------
// forwarder endpoint env discovery
// ---------------------------------------------------------------------------

var (
	envCallRe   = regexp.MustCompile(`Getenv\("[A-Za-z0-9_]+"\)`)
	envNameRe   = regexp.MustCompile(`"([A-Za-z0-9_]+)"`)
	fallbackEnv = []string{"SLACK_WEBHOOK_URL", "WEBHOOK_URL", "AMG_FORWARD_URL", "AMG_WEBHOOK_URL", "FORWARD_URL", "SLACK_FORWARD_URL", "ENDPOINT_URL", "AMG_ENDPOINT_URL"}
)

// providerEnvNames finds every environment variable a plugin reads, plus any
// key its manifest declares. It is a best-effort discovery over repository
// files: no plugin source is imported. No provider-specific key is hardcoded as
// a requirement.
func providerEnvNames(dir string) []string {
	seen := map[string]bool{}
	var names []string
	add := func(name string) {
		if name == "" || seen[name] {
			return
		}
		seen[name] = true
		names = append(names, name)
	}

	entries, err := os.ReadDir(dir)
	if err == nil {
		for _, entry := range entries {
			if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") {
				continue
			}
			raw, err := os.ReadFile(filepath.Join(dir, entry.Name()))
			if err != nil {
				continue
			}
			for _, call := range envCallRe.FindAllString(string(raw), -1) {
				for _, match := range envNameRe.FindAllStringSubmatch(call, -1) {
					add(match[1])
				}
			}
		}
	}

	raw, err := os.ReadFile(filepath.Join(dir, "plugin.json"))
	if err == nil {
		var manifest struct {
			Env map[string]string `json:"env"`
		}
		if json.Unmarshal(raw, &manifest) == nil {
			keys := make([]string, 0, len(manifest.Env))
			for key := range manifest.Env {
				keys = append(keys, key)
			}
			sort.Strings(keys)
			for _, key := range keys {
				add(key)
			}
		}
	}

	sort.Strings(names)
	return names
}

// forwardEndpointEnvNames finds every environment variable the forwarding
// example reads, plus any endpoint key its manifest declares.
func forwardEndpointEnvNames(dir string) []string {
	seen := map[string]bool{}
	var names []string
	for _, name := range providerEnvNames(dir) {
		if !seen[name] {
			seen[name] = true
			names = append(names, name)
		}
	}
	for _, name := range fallbackEnv {
		if !seen[name] {
			seen[name] = true
			names = append(names, name)
		}
	}
	sort.Strings(names)
	return names
}

// providerSessionEnvNames lists the session-scope variables a provider reads, so
// a prerequisite or a scope report can name them without hardcoding one
// provider's spelling. Names come from the provider's own sources and manifest.
func providerSessionEnvNames(dir string) []string {
	names := []string{}
	for _, name := range providerEnvNames(dir) {
		if strings.Contains(name, "SESSION") {
			names = append(names, name)
		}
	}
	return names
}

// runtimeProviderEnv derives the per-run environment this run sets for the
// selected Runtime provider: a native session scope, an owned 0600 journal path
// and the repository OMP extension path. The variable names come from the
// provider's own sources, so nothing provider-specific is hardcoded. A variable
// the provider manifest declares, or that the ambient environment already
// carries, is authoritative and is never overridden here: an operator who ships
// a manifest naming its own session, journal or extension — or exports that
// scope before the run — keeps exactly those values. A run that targets another
// provider injects nothing and inherits the ambient environment.
func runtimeProviderEnv(dir, journalBase, extPath, session string, manifestEnv map[string]string) map[string]string {
	env := map[string]string{}
	if dir == "" {
		return env
	}
	for _, name := range providerEnvNames(dir) {
		if strings.TrimSpace(manifestEnv[name]) != "" || strings.TrimSpace(os.Getenv(name)) != "" {
			continue
		}
		switch {
		case strings.Contains(name, "SESSION"):
			env[name] = session
		case strings.Contains(name, "JOURNAL"):
			env[name] = filepath.Join(journalBase, session+".journal")
		case strings.Contains(name, "EXTENSION"):
			env[name] = extPath
		}
	}
	return env
}

// runtimeSessionName is the unique native session this run owns. It never
// reuses a user session name and is scoped to the run's own temporary root.
func runtimeSessionName(root string) string {
	sum := sha256.Sum256([]byte(root))
	return "amg-smoke-" + hex.EncodeToString(sum[:4])
}

// ---------------------------------------------------------------------------
// registered plugin Runtime (the only new-session execution target)
//
// AMG never executes a harness. Every new-session launch names a Runtime that a
// plugin registered, and that Runtime creates its own session and reports the
// user-facing entry. These helpers install the provider through the real plugin
// route, read the live runtime directory over both transports, and name the
// exact prerequisite when no genuine Runtime exists. A gateway-local harness
// process is never used as a substitute, and nothing here is stubbed.
// ---------------------------------------------------------------------------

// runtimePrereqReason is recorded by every check that cannot run without a
// registered Runtime.
const runtimePrereqReason = "no registered Runtime is available for new-session launches"

// pluginManifest is the slice of a plugin manifest this program reads: the plugin
// id and the execution targets the plugin declares.
type pluginManifest struct {
	ID       string            `json:"id"`
	Env      map[string]string `json:"env,omitempty"`
	Runtimes []struct {
		ID        string   `json:"id"`
		Name      string   `json:"name"`
		Harnesses []string `json:"harnesses"`
	} `json:"runtimes"`
}

// runtimeRecord is one entry of GET /api/v1/runtimes and of amg_runtimes.
type runtimeRecord struct {
	ID              string   `json:"id"`
	Name            string   `json:"name"`
	PluginID        string   `json:"plugin_id"`
	Harnesses       []string `json:"harnesses"`
	Description     string   `json:"description"`
	Enabled         bool     `json:"enabled"`
	Online          bool     `json:"online"`
	LastHeartbeatAt string   `json:"last_heartbeat_at"`
	Error           string   `json:"error"`
}

func containsString(list []string, want string) bool {
	for _, item := range list {
		if item == want {
			return true
		}
	}
	return false
}

func runtimeIDs(list []runtimeRecord) []string {
	ids := make([]string, 0, len(list))
	for _, record := range list {
		ids = append(ids, record.ID)
	}
	sort.Strings(ids)
	return ids
}

// onlineRuntimeIDs names the targets of one plugin that report online right now.
func onlineRuntimeIDs(list []runtimeRecord) []string {
	ids := make([]string, 0, len(list))
	for _, record := range list {
		if record.Online {
			ids = append(ids, record.ID)
		}
	}
	sort.Strings(ids)
	return ids
}

// nativeRuntimePrerequisite states the one operator-supplied fact a real native
// launch needs, or "" when a declared target already reports online. This program
// owns a native scope of its own so a run never adopts a user session, and it
// never starts a native server: a provider manifest - or the ambient environment -
// naming a live session is what makes the launch checks real.
func nativeRuntimePrerequisite(e *env, targets []runtimeRecord) string {
	if len(onlineRuntimeIDs(targets)) > 0 {
		return ""
	}
	lead := "the provider's own session variable"
	if names := providerSessionEnvNames(e.runtime.pluginDir); len(names) > 0 {
		lead = strings.Join(names, " / ")
	}
	return fmt.Sprintf("no declared Runtime target reports online and this run owns the generated native session %q (%s); "+
		"point the provider at a live session before running: supply %s through the provider's own manifest env block or the ambient environment, "+
		"or pass --runtime-plugin DIR whose manifest env block names one",
		e.runtime.session, e.runtime.sessionSource, lead)
}

// readPluginManifest reads <dir>/plugin.json. Discovery is contract-based: an
// enabled plugin declares its execution targets in its manifest and/or at
// initialize.
func readPluginManifest(dir string) (pluginManifest, error) {
	var manifest pluginManifest
	path := filepath.Join(dir, "plugin.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		return manifest, err
	}
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return manifest, fmt.Errorf("decode %s: %w", path, err)
	}
	return manifest, nil
}

// runtimeDeclaringPluginDirs lists the example plugin directories that declare a
// runtime id, in a stable order.
func runtimeDeclaringPluginDirs(repo string) []string {
	root := filepath.Join(repo, "examples", "plugins")
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil
	}
	found := []string{}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		dir := filepath.Join(root, entry.Name())
		manifest, err := readPluginManifest(dir)
		if err != nil {
			continue
		}
		for _, runtime := range manifest.Runtimes {
			if strings.TrimSpace(runtime.ID) != "" {
				found = append(found, dir)
				break
			}
		}
	}
	sort.Strings(found)
	return found
}

// preferredRuntimePluginDir resolves the plugin directory whose Runtime this run
// targets: the explicit --runtime-plugin path, else the example plugin that
// declares the wanted --runtime-id, else the first runtime-declaring example
// plugin in a stable order. No provider is privileged by name: the choice is the
// operator's flag, the wanted target id, or plain discovery.
func preferredRuntimePluginDir(repo, explicit, wantID string) string {
	if dir := strings.TrimSpace(explicit); dir != "" {
		return dir
	}
	candidates := runtimeDeclaringPluginDirs(repo)
	if len(candidates) == 0 {
		return ""
	}
	if want := strings.TrimSpace(wantID); want != "" {
		for _, candidate := range candidates {
			manifest, err := readPluginManifest(candidate)
			if err != nil {
				continue
			}
			for _, runtime := range manifest.Runtimes {
				if runtime.ID == want {
					return candidate
				}
			}
		}
	}
	return candidates[0]
}

// runtimeDirectory reads the live runtime directory over the HTTP route.
func (e *env) runtimeDirectory() ([]runtimeRecord, string, error) {
	status, body, err := e.getJSON("/api/v1/runtimes", nil)
	if err != nil {
		return nil, "", err
	}
	if status >= 300 {
		return nil, string(body), fmt.Errorf("runtimes route HTTP %d: %s", status, errorText(body))
	}
	var list []runtimeRecord
	if err := json.Unmarshal(body, &list); err != nil {
		return nil, string(body), fmt.Errorf("decode runtimes: %w (%s)", err, string(body))
	}
	return list, string(body), nil
}

// runtimeDirectoryByTool reads the same directory through the amg_runtimes tool.
func (e *env) runtimeDirectoryByTool(session string) ([]runtimeRecord, error) {
	raw, err := e.tool(session, "amg_runtimes", nil)
	if err != nil {
		return nil, err
	}
	var list []runtimeRecord
	if err := json.Unmarshal(raw, &list); err != nil {
		return nil, fmt.Errorf("decode amg_runtimes: %w (%s)", err, string(raw))
	}
	return list, nil
}

// resolveRuntimeHarness picks the harness the smoke scenario asks the Runtime to
// launch. The default is the --runtime-harness value; when the Runtime declares
// its harnesses, the choice stays inside that declaration instead of inventing one.
func resolveRuntimeHarness(want string, declared []string) (string, error) {
	if want == "" {
		want = "omp"
	}
	if len(declared) == 0 {
		return want, nil
	}
	if containsString(declared, want) {
		return want, nil
	}
	if len(declared) == 1 {
		return declared[0], nil
	}
	return "", fmt.Errorf("the Runtime declares harnesses %v, none of them %q; pass --runtime-harness with one of them",
		declared, want)
}

// selectRuntimeTarget resolves the one target this run drives out of the targets
// the installed plugin registered. An explicit want is authoritative and must
// exist; otherwise the run prefers the plugin's local target - an id that names
// the local machine, such as "local" or "tern-local" - and falls back to the
// first declared target. No target id is hardcoded to a provider.
func selectRuntimeTarget(targets []runtimeRecord, want string) (runtimeRecord, error) {
	if len(targets) == 0 {
		return runtimeRecord{}, errors.New("the plugin registered no runtime targets")
	}
	if want = strings.TrimSpace(want); want != "" {
		for _, target := range targets {
			if target.ID == want {
				return target, nil
			}
		}
		return runtimeRecord{}, fmt.Errorf("the plugin declared no target %q; it declares %v",
			want, runtimeIDs(targets))
	}
	for _, target := range targets {
		if isLocalRuntimeID(target.ID) {
			return target, nil
		}
	}
	return targets[0], nil
}

// isLocalRuntimeID reports whether a target id names the machine this run runs on.
// Providers name it "local" or prefix it with their own id, so the check is on the
// whole word rather than one provider's spelling.
func isLocalRuntimeID(id string) bool {
	value := strings.ToLower(strings.TrimSpace(id))
	return value == "local" || strings.HasSuffix(value, "-local") || strings.HasSuffix(value, "_local")
}

// checkRuntimeTarget resolves the registered plugin Runtime that every
// new-session launch in this run targets. The provider is installed through the
// real plugin route and discovered on the live gateway over both transports;
// when no genuine Runtime is available the check names the exact prerequisite,
// and every dependent check reports itself as not confirmed.
func (r *runner) checkRuntimeTarget(e *env) {
	const name = "runtime.registered_target"
	if !r.group(name) {
		return
	}
	candidates := []string{}
	if dir := strings.TrimSpace(e.runtime.pluginDir); dir != "" {
		candidates = append(candidates, dir)
	} else {
		candidates = runtimeDeclaringPluginDirs(e.repo)
	}
	dir := preferredRuntimePluginDir(e.repo, e.runtime.pluginDir, e.runtime.wantID)
	evidence := map[string]any{
		"flag":         e.runtime.pluginDir,
		"candidates":   candidates,
		"plugins_root": filepath.Join(e.repo, "examples", "plugins"),
	}
	if dir == "" {
		r.failPrereq(name,
			"no plugin that declares an execution target was found: AMG creates new-session sessions only through a Runtime registered by an enabled plugin, and no plugin under examples/plugins declares runtimes[]",
			"the Runtime provider owner must ship a plugin whose manifest declares runtimes[] (for example examples/plugins/<provider>/plugin.json with \"runtimes\":[{\"id\":\"rt_local\",\"harnesses\":[\"omp\"]}]), or pass --runtime-plugin DIR",
			evidence)
		return
	}
	evidence["plugin_dir"] = dir
	manifest, manifestErr := readPluginManifest(dir)
	if manifestErr != nil {
		r.failPrereq(name, "the candidate plugin manifest is unreadable: "+manifestErr.Error(),
			"the Runtime plugin directory must contain a readable plugin.json declaring runtimes[]", evidence)
		return
	}
	evidence["manifest"] = manifest
	if _, err := e.cli("plugin", "install", dir, "--url", e.gw.url); err != nil {
		r.failPrereq(name, "amg plugin install "+dir+" failed: "+err.Error(),
			"the Runtime plugin must start over the stdio JSON-RPC framework (its own toolchain must be present)", evidence)
		return
	}
	list, raw, listErr := e.runtimeDirectory()
	evidence["runtimes_route"] = raw
	evidence["runtimes_error"] = errText(listErr)
	if listErr != nil {
		r.fail(name, "the runtime directory could not be read: "+listErr.Error(), evidence)
		return
	}
	declared := []string{}
	for _, runtime := range manifest.Runtimes {
		declared = append(declared, runtime.ID)
	}
	targets := []runtimeRecord{}
	for _, record := range list {
		if record.PluginID != manifest.ID {
			continue
		}
		if len(declared) > 0 && !containsString(declared, record.ID) {
			continue
		}
		targets = append(targets, record)
	}
	evidence["installed_plugin_id"] = manifest.ID
	evidence["declared_runtime_ids"] = declared
	evidence["registered_for_plugin"] = len(targets)
	if len(targets) == 0 {
		r.fail(name, fmt.Sprintf("the installed plugin %q registered no execution targets in the runtime directory matching %v",
			manifest.ID, declared), evidence)
		return
	}
	target, targetErr := selectRuntimeTarget(targets, e.runtime.wantID)
	if targetErr != nil {
		r.failPrereq(name, targetErr.Error(),
			"pass --runtime-id with one of the target ids the selected plugin declares", evidence)
		return
	}
	harness, harnessErr := resolveRuntimeHarness(e.runtime.harness, target.Harnesses)
	if harnessErr != nil {
		r.fail(name, harnessErr.Error(), evidence)
		return
	}
	e.runtime.id = target.ID
	e.runtime.harness = harness
	e.runtime.declared = append([]string{}, target.Harnesses...)
	evidence["runtime"] = target
	evidence["harness"] = harness
	evidence["runtime_session"] = e.runtime.session
	evidence["runtime_session_source"] = e.runtime.sessionSource
	evidence["targets_online"] = onlineRuntimeIDs(targets)
	if note := nativeRuntimePrerequisite(e, targets); note != "" {
		evidence["native_prerequisite"] = note
	}
	r.pass(name, fmt.Sprintf("the plugin %q registered %d Runtime targets %v (declared %v) and this run targets %q with harness %q",
		manifest.ID, len(targets), runtimeIDs(targets), declared, target.ID, harness), evidence)

	// Both transports must publish the same directory.
	const toolCheck = "runtime.directory_matches_tool"
	probe := "smoke-sess-runtime-probe"
	if _, err := e.registerSession(probe, "Smoke runtime probe session"); err != nil {
		r.fail(toolCheck, "register the runtime probe session: "+err.Error(), evidence)
		return
	}
	toolList, toolErr := e.runtimeDirectoryByTool(probe)
	routeIDs, toolIDs := runtimeIDs(list), runtimeIDs(toolList)
	toolEvidence := map[string]any{
		"route_ids":  routeIDs,
		"tool_ids":   toolIDs,
		"tool_error": errText(toolErr),
		"runtime":    target.ID,
	}
	switch {
	case toolErr != nil:
		r.fail(toolCheck, "amg_runtimes failed: "+toolErr.Error(), toolEvidence)
	case !sameJSON(routeIDs, toolIDs):
		r.fail(toolCheck, fmt.Sprintf("GET /api/v1/runtimes %v and amg_runtimes %v disagree", routeIDs, toolIDs), toolEvidence)
	default:
		r.pass(toolCheck, fmt.Sprintf("both transports publish the same runtime directory %v", routeIDs), toolEvidence)
	}
}

// ---------------------------------------------------------------------------
// Inbox: app-owned instances, independent publish, protected receive
//
// The receiver token is a bearer credential. It travels only in the
// Authorization header, or through the CLI token file, and is never a tool
// argument, a URL part, a body field, a log line or an evidence value: every
// comparison here records a redacted fingerprint instead of the secret.
// ---------------------------------------------------------------------------

// wireAppResource is the public, secret-free resource record of an App: the
// shape amg_inbox_create returns under "inbox" and discovery reports.
type wireAppResource struct {
	ID        string          `json:"id"`
	Name      string          `json:"name"`
	Channel   string          `json:"channel"`
	OwnerID   string          `json:"owner_id"`
	Delivery  json.RawMessage `json:"delivery"`
	Status    string          `json:"status,omitempty"`
	CreatedAt time.Time       `json:"created_at,omitempty"`
}

// wireInboxCreate is the amg_inbox_create result: the created resource plus the
// receiver token, returned at top level on creation only.
type wireInboxCreate struct {
	Inbox wireAppResource `json:"inbox"`
	Token string          `json:"token"`
}

// inboxChecks are the caller-visible Inbox guarantees this program asserts.
var inboxChecks = []string{
	"inbox.create_returns_key",
	"inbox.discovery_secret_free",
	"inbox.subscribe_requires_bearer",
	"inbox.address_is_a_filter",
	"inbox.no_token_tool_parameter",
	"inbox.external_publish_delivered",
	"inbox.history_cursor_pages_with_key",
	"inbox.open_full_body",
	"inbox.multiple_receivers_and_token_denial",
	"inbox.management_credential_reveal",
	"inbox.duplicate_scoped_per_inbox",
	"inbox.ended_receiver_new_session",
	"inbox.token_never_logged",
}

// inboxContext carries the identities and records the Inbox checks share. Both
// receiver tokens live here for the duration of the checks only.
type inboxContext struct {
	creator      string
	second       string
	reader       string
	continuation string
	primary      wireInboxCreate
	other        wireInboxCreate
}

// tokenFingerprint redacts a credential for evidence: never the value itself.
func tokenFingerprint(secret string) string {
	if secret == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(secret))
	return fmt.Sprintf("sha256:%x", sum[:6])
}

// inboxSubscribeArgs builds the standard in-session receive of one Inbox
// resource. The approved contract locates the resource with a data.inbox_id eq
// filter; the credential travels in the Authorization header and is never part of
// these arguments.
func inboxSubscribeArgs(inbox wireAppResource, enableNotify bool) map[string]any {
	return inSessionArgs("inbox", enableNotify, []any{eqCondition("data.inbox_id", inbox.ID)})
}

// inboxSubscribeArgsWithChannel restates the authorized canonical channel on the
// top-level field, which the contract allows only while it agrees with the
// resource the filter authorizes.
func inboxSubscribeArgsWithChannel(inbox wireAppResource, channel string, enableNotify bool) map[string]any {
	args := inboxSubscribeArgs(inbox, enableNotify)
	if channel != "" {
		args[subscribeChannelArg] = channel
	}
	return args
}

// filterValue decodes one filter's literal value.
func filterValue(condition wireCondition) string {
	var value string
	if json.Unmarshal(condition.Value, &value) != nil {
		return ""
	}
	return value
}

// schemaProperty returns one declared input property of a tool-schemas entry.
func schemaProperty(entry map[string]any, key string) (any, bool) {
	input, ok := entry["inputSchema"].(map[string]any)
	if !ok {
		return nil, false
	}
	properties, ok := input["properties"].(map[string]any)
	if !ok {
		return nil, false
	}
	value, ok := properties[key]
	return value, ok
}

// toolAuthorized calls a session tool with the documented bearer credential and
// returns the raw status, so 401/403 behaviour can be asserted instead of being
// flattened into one error.
func (e *env) toolAuthorized(session, name string, args any, bearer string) (int, []byte, error) {
	if args == nil {
		args = map[string]any{}
	}
	raw, err := json.Marshal(args)
	if err != nil {
		return 0, nil, err
	}
	headers := map[string]string{"X-AMG-Session-ID": session}
	if bearer != "" {
		headers["Authorization"] = "Bearer " + bearer
	}
	return e.do(http.MethodPost, "/api/v1/tools/"+name, raw, headers)
}

// toolAuthorizedValue decodes one successful authorized tool call.
func (e *env) toolAuthorizedValue(session, name string, args any, bearer string) (json.RawMessage, error) {
	status, body, err := e.toolAuthorized(session, name, args, bearer)
	if err != nil {
		return nil, err
	}
	if status >= 300 {
		return nil, fmt.Errorf("tool %s returned HTTP %d: %s", name, status, errorText(body))
	}
	return json.RawMessage(body), nil
}

// postEvent delivers an independent, non-model envelope through the generic
// event route. No session and no receiving token are involved: an external sender
// does exactly this.
func (e *env) postEvent(envelope map[string]any) (wireEvent, int, []byte, error) {
	raw, err := json.Marshal(envelope)
	if err != nil {
		return wireEvent{}, 0, nil, err
	}
	status, body, err := e.do(http.MethodPost, "/api/v1/events", raw, nil)
	if err != nil {
		return wireEvent{}, status, body, err
	}
	if status >= 300 {
		return wireEvent{}, status, body, fmt.Errorf("event route rejected with HTTP %d: %s", status, errorText(body))
	}
	var event wireEvent
	if err := json.Unmarshal(body, &event); err != nil {
		return wireEvent{}, status, body, fmt.Errorf("decode event response: %w (%s)", err, string(body))
	}
	return event, status, body, nil
}

// inboxEnvelope builds the independent-sender body for one Inbox message, in the
// shape the instance's public delivery recipe declares under amg.message.v1.
func inboxEnvelope(inboxID, messageID, content, from string) map[string]any {
	msgData := map[string]any{
		"message_id": messageID,
	}
	if from != "" {
		msgData["from"] = from
	}
	return map[string]any{
		"app_id":    "inbox",
		"type":      "inbox.message",
		"dedup_key": inboxID + ":" + messageID,
		"data": map[string]any{
			"format":   "amg.message.v1",
			"inbox_id": inboxID,
			"message": map[string]any{
				"title":   "",
				"content": content,
				"data":    msgData,
			},
		},
	}
}

// writeTokenFile stores a receiver token in a private file outside the
// repository, so the documented CLI token-file path can be exercised without the
// secret ever becoming an argument.
func (e *env) writeTokenFile(name, token string) (string, error) {
	path := filepath.Join(e.root, name)
	if err := os.WriteFile(path, []byte(token), 0o600); err != nil {
		return "", err
	}
	return path, nil
}

// inboxSubtreeContains reports whether a secret appears inside the create
// response's public instance object.
func inboxSubtreeContains(raw []byte, secret string) bool {
	if secret == "" {
		return false
	}
	var wrapper map[string]any
	if json.Unmarshal(raw, &wrapper) != nil {
		return false
	}
	subtree, err := json.Marshal(wrapper["inbox"])
	if err != nil {
		return false
	}
	return strings.Contains(string(subtree), secret)
}

// openEnvelope decodes the event envelope that amg_open returns as content text.
func openEnvelope(content string) (map[string]any, error) {
	var envelope struct {
		Data map[string]any `json:"data"`
	}
	if err := json.Unmarshal([]byte(content), &envelope); err == nil && envelope.Data != nil {
		return envelope.Data, nil
	}
	var direct map[string]any
	if err := json.Unmarshal([]byte(content), &direct); err == nil {
		return direct, nil
	}
	return nil, errors.New("open content is not valid JSON data")
}

// awaitInboxEvent polls the receiving session's credentialed Inbox page until it
// holds the event and returns the delivered row, so the caller can assert the
// canonical envelope that receiver actually received.
func (r *runner) awaitInboxEvent(e *env, session, eventID, bearer string, timeout time.Duration) (bool, wireEventRow, string) {
	delivered, row := false, wireEventRow{}
	_, detail := pollUntil(time.Now().Add(timeout), 500*time.Millisecond, func() (bool, string) {
		page, err := e.uiEventsAuthorized(session, "inbox", 50, bearer)
		if err != nil {
			return false, "read inbox events: " + err.Error()
		}
		row, delivered = findEvent(page, eventID)
		if !delivered {
			return false, "the receiving session does not hold the event yet"
		}
		return true, "delivered"
	})
	return delivered, row, detail
}

// checkInbox proves the caller-visible Inbox contract on the real gateway: one
// dedicated create tool that returns the receiver token once, token-free
// discovery, independent non-model publish, bearer-protected receive and read,
// multiple receivers, continuation in a new session on the same address, and
// dedup scoped to inbox plus message id.
func (r *runner) checkInbox(e *env) {
	if !r.group("inbox.protected_app") {
		return
	}
	blocked := func(reason string) {
		r.unconfirmedAll(reason, inboxChecks...)
	}
	ctx := &inboxContext{
		creator:      "smoke-sess-inbox-creator",
		second:       "smoke-sess-inbox-second",
		reader:       "smoke-sess-inbox-reader",
		continuation: "smoke-sess-inbox-continuation",
	}
	for _, session := range []struct{ id, title string }{
		{ctx.creator, "Smoke Inbox creator receiver"},
		{ctx.second, "Smoke Inbox second receiver"},
		{ctx.reader, "Smoke Inbox history reader"},
	} {
		if _, err := e.registerSession(session.id, session.title); err != nil {
			blocked("register " + session.id + " failed: " + err.Error())
			return
		}
	}

	// ---- creation ----------------------------------------------------------
	const createCheck = "inbox.create_returns_key"
	primaryRaw, primaryErr := e.toolAuthorizedValue(ctx.creator, "amg_inbox_create",
		map[string]any{"name": "Smoke Inbox primary"}, "")
	otherRaw, otherErr := e.toolAuthorizedValue(ctx.second, "amg_inbox_create",
		map[string]any{"name": "Smoke Inbox secondary"}, "")
	createEvidence := map[string]any{
		"primary_error":   errText(primaryErr),
		"secondary_error": errText(otherErr),
	}
	if primaryErr != nil || otherErr != nil {
		r.fail(createCheck, "amg_inbox_create failed: "+errText(primaryErr)+errText(otherErr), createEvidence)
		blocked("no Inbox instance was created")
		return
	}
	if err := json.Unmarshal(primaryRaw, &ctx.primary); err != nil {
		r.fail(createCheck, "decode the create result: "+err.Error(), map[string]any{"body": string(primaryRaw)})
		blocked("the create result could not be decoded")
		return
	}
	if err := json.Unmarshal(otherRaw, &ctx.other); err != nil {
		r.fail(createCheck, "decode the second create result: "+err.Error(), map[string]any{"body": string(otherRaw)})
		blocked("the second create result could not be decoded")
		return
	}
	createEvidence["primary"] = map[string]any{
		"inbox":        ctx.primary.Inbox,
		"token":        tokenFingerprint(ctx.primary.Token),
		"token_length": len(ctx.primary.Token),
	}
	createEvidence["secondary"] = map[string]any{
		"inbox":        ctx.other.Inbox,
		"token":        tokenFingerprint(ctx.other.Token),
		"token_length": len(ctx.other.Token),
	}
	createEvidence["public_instance_holds_token"] = inboxSubtreeContains(primaryRaw, ctx.primary.Token)
	switch {
	case ctx.primary.Inbox.ID == "" || ctx.primary.Inbox.Channel == "" || len(ctx.primary.Inbox.Delivery) == 0:
		r.fail(createCheck, fmt.Sprintf("the created instance is incomplete (id=%q channel=%q delivery=%s)",
			ctx.primary.Inbox.ID, ctx.primary.Inbox.Channel, string(ctx.primary.Inbox.Delivery)), createEvidence)
		blocked("the created Inbox has no address")
		return
	case ctx.primary.Token == "" || ctx.other.Token == "":
		r.fail(createCheck, "amg_inbox_create did not return a receiver token", createEvidence)
		blocked("no receiver token was returned")
		return
	case ctx.primary.Token == ctx.other.Token:
		r.fail(createCheck, "two Inbox instances were created with the same receiver token", createEvidence)
		blocked("the receiver tokens are not instance-scoped")
		return
	case inboxSubtreeContains(primaryRaw, ctx.primary.Token):
		r.fail(createCheck, "the public instance object repeats the receiver token", createEvidence)
		blocked("the create result leaks the token inside the instance")
		return
	}
	r.pass(createCheck, fmt.Sprintf("amg_inbox_create returned instance %s with channel %s and a receiver token once, outside the public instance object",
		ctx.primary.Inbox.ID, ctx.primary.Inbox.Channel), createEvidence)

	// ---- discovery ---------------------------------------------------------
	const discoveryCheck = "inbox.discovery_secret_free"
	appsStatus, appsBody, appsErr := e.getJSON("/api/v1/apps", nil)
	catalogRaw, catalogErr := e.tool(ctx.reader, "amg_catalog", map[string]any{"app_id": "inbox"})
	discoveryEvidence := map[string]any{
		"apps_status":   appsStatus,
		"apps_error":    errText(appsErr),
		"catalog_error": errText(catalogErr),
		"instance_id":   ctx.primary.Inbox.ID,
		"channel":       ctx.primary.Inbox.Channel,
		"apps_bytes":    len(appsBody),
	}
	switch {
	case appsErr != nil || catalogErr != nil:
		r.fail(discoveryCheck, "reading discovery failed: "+errText(appsErr)+errText(catalogErr), discoveryEvidence)
	case appsStatus >= 300:
		r.fail(discoveryCheck, fmt.Sprintf("GET /api/v1/apps answered HTTP %d", appsStatus), discoveryEvidence)
	case !strings.Contains(string(appsBody), ctx.primary.Inbox.ID) || !strings.Contains(string(appsBody), ctx.primary.Inbox.Channel):
		r.fail(discoveryCheck, "the public catalog does not publish the Inbox instance id and channel", discoveryEvidence)
	case !strings.Contains(string(appsBody), ctx.primary.Inbox.Name):
		r.fail(discoveryCheck, "the public catalog does not publish the Inbox display name", discoveryEvidence)
	case !strings.Contains(string(appsBody), "delivery"):
		r.fail(discoveryCheck, "the public catalog does not publish the independent-delivery recipe", discoveryEvidence)
	case strings.Contains(string(appsBody), ctx.primary.Token) || strings.Contains(string(appsBody), ctx.other.Token):
		r.fail(discoveryCheck, "the public catalog leaks a receiver token", discoveryEvidence)
	case strings.Contains(string(catalogRaw), ctx.primary.Token) || strings.Contains(string(catalogRaw), ctx.other.Token):
		r.fail(discoveryCheck, "amg_catalog leaks a receiver token", discoveryEvidence)
	default:
		r.pass(discoveryCheck, "generic discovery publishes the Inbox instance id, name, channel and delivery recipe without any credential", discoveryEvidence)
	}

	// ---- protected receive -------------------------------------------------
	const bearerCheck = "inbox.subscribe_requires_bearer"
	beforeSubs, beforeErr := e.allSubscriptions("")
	primaryFilter := inboxSubscribeArgs(ctx.primary.Inbox, false)
	missingStatus, missingBody, missingErr := e.toolAuthorized(ctx.creator, "amg_subscribe", primaryFilter, "")
	wrongStatus, wrongBody, wrongErr := e.toolAuthorized(ctx.creator, "amg_subscribe", primaryFilter, "amg_inb_wrong")
	foreignStatus, foreignBody, foreignErr := e.toolAuthorized(ctx.creator, "amg_subscribe", primaryFilter, ctx.other.Token)
	grantedRaw, grantedErr := e.toolAuthorizedValue(ctx.creator, "amg_subscribe", primaryFilter, ctx.primary.Token)
	var granted wireSubscription
	grantedDecodeErr := error(nil)
	if grantedErr == nil {
		grantedDecodeErr = json.Unmarshal(grantedRaw, &granted)
	}
	afterSubs, afterErr := e.allSubscriptions("")
	bearerEvidence := map[string]any{
		"missing_status":    missingStatus,
		"missing_error":     errorText(missingBody),
		"wrong_status":      wrongStatus,
		"wrong_error":       errorText(wrongBody),
		"foreign_status":    foreignStatus,
		"foreign_error":     errorText(foreignBody),
		"grant_error":       errText(grantedErr) + errText(grantedDecodeErr),
		"granted":           granted,
		"inbox_id":          ctx.primary.Inbox.ID,
		"canonical_channel": ctx.primary.Inbox.Channel,
		"before":            len(beforeSubs),
		"after":             len(afterSubs),
		"probe_errors":      errText(beforeErr) + errText(missingErr) + errText(wrongErr) + errText(foreignErr) + errText(afterErr),
		"token":             tokenFingerprint(ctx.primary.Token),
		"foreign_token":     tokenFingerprint(ctx.other.Token),
	}
	switch {
	case bearerEvidence["probe_errors"].(string) != "":
		r.fail(bearerCheck, "a credential probe failed at the transport: "+bearerEvidence["probe_errors"].(string), bearerEvidence)
	case missingStatus != http.StatusUnauthorized:
		r.fail(bearerCheck, fmt.Sprintf("a receive without a token must be refused with 401, got %d %s",
			missingStatus, errorText(missingBody)), bearerEvidence)
	case wrongStatus != http.StatusForbidden:
		r.fail(bearerCheck, fmt.Sprintf("a wrong token must be refused with 403, got %d %s",
			wrongStatus, errorText(wrongBody)), bearerEvidence)
	case foreignStatus != http.StatusForbidden:
		r.fail(bearerCheck, fmt.Sprintf("another Inbox's token must be refused with 403, got %d %s",
			foreignStatus, errorText(foreignBody)), bearerEvidence)
	case grantedErr != nil || grantedDecodeErr != nil:
		r.fail(bearerCheck, "the creator's own token was refused: "+errText(grantedErr)+errText(grantedDecodeErr), bearerEvidence)
	case granted.App != "inbox" || granted.Mode != modeInSession:
		r.fail(bearerCheck, fmt.Sprintf("the granted record is app=%q mode=%q", granted.App, granted.Mode), bearerEvidence)
	case granted.Channel != ctx.primary.Inbox.Channel:
		r.fail(bearerCheck, fmt.Sprintf("the granted record stores channel %q instead of the authorized canonical channel %q",
			granted.Channel, ctx.primary.Inbox.Channel), bearerEvidence)
	case len(granted.Filters) != 1 || granted.Filters[0].Path != "data.inbox_id" || granted.Filters[0].Op != "eq" ||
		filterValue(granted.Filters[0]) != ctx.primary.Inbox.ID:
		r.fail(bearerCheck, fmt.Sprintf("the granted record does not filter data.inbox_id eq %s: %+v",
			ctx.primary.Inbox.ID, granted.Filters), bearerEvidence)
	case len(afterSubs) != len(beforeSubs)+1:
		r.fail(bearerCheck, fmt.Sprintf("the denied attempts changed the subscription count %d -> %d", len(beforeSubs), len(afterSubs)), bearerEvidence)
	default:
		r.pass(bearerCheck, "the creator is not exempt: receive needs the bearer token plus the data.inbox_id filter, a wrong or cross-Inbox token is refused with 403, and the refused attempts created nothing", bearerEvidence)
	}

	// ---- the address is the resource filter, not the channel field ---------
	// The approved contract locates an Inbox through a data.inbox_id eq filter. The
	// canonical channel may be restated on the top-level field, but only while it
	// agrees with the resource the filter authorizes: the channel field alone is
	// not an address and grants nothing.
	const addressCheck = "inbox.address_is_a_filter"
	channelOnly := inSessionArgs("inbox", false, nil)
	channelOnly[subscribeChannelArg] = ctx.primary.Inbox.Channel
	channelOnlyStatus, channelOnlyBody, channelOnlyErr := e.toolAuthorized(ctx.creator, "amg_subscribe", channelOnly, ctx.primary.Token)
	agreedStatus, agreedBody, agreedErr := e.toolAuthorized(ctx.creator, "amg_subscribe",
		inboxSubscribeArgsWithChannel(ctx.primary.Inbox, ctx.primary.Inbox.Channel, false), ctx.primary.Token)
	mismatchStatus, mismatchBody, mismatchErr := e.toolAuthorized(ctx.creator, "amg_subscribe",
		inboxSubscribeArgsWithChannel(ctx.primary.Inbox, ctx.other.Inbox.Channel, false), ctx.primary.Token)
	addressEvidence := map[string]any{
		"channel_only_status": channelOnlyStatus,
		"channel_only_error":  errorText(channelOnlyBody),
		"agreed_status":       agreedStatus,
		"agreed_error":        errorText(agreedBody),
		"mismatch_status":     mismatchStatus,
		"mismatch_error":      errorText(mismatchBody),
		"probe_errors":        errText(channelOnlyErr) + errText(agreedErr) + errText(mismatchErr),
		"canonical_channel":   ctx.primary.Inbox.Channel,
		"inbox_id":            ctx.primary.Inbox.ID,
	}
	switch {
	case addressEvidence["probe_errors"].(string) != "":
		r.fail(addressCheck, "an address probe failed at the transport: "+addressEvidence["probe_errors"].(string), addressEvidence)
	case channelOnlyStatus < 300:
		r.fail(addressCheck, "app=inbox accepted the top-level channel field as the address without a data.inbox_id filter", addressEvidence)
	case agreedStatus >= 300:
		r.fail(addressCheck, fmt.Sprintf("a data.inbox_id filter with the agreeing canonical channel was refused (HTTP %d): %s",
			agreedStatus, errorText(agreedBody)), addressEvidence)
	case mismatchStatus < 300:
		r.fail(addressCheck, "app=inbox accepted a supplied channel that disagrees with the authorized resource", addressEvidence)
	default:
		r.pass(addressCheck, "the address is the data.inbox_id filter: the channel field alone is refused, the agreeing canonical channel is accepted and a disagreeing channel is refused", addressEvidence)
	}

	// ---- no tool parameter can carry the token -----------------------------
	const parameterCheck = "inbox.no_token_tool_parameter"
	schemaStatus, _, schemaErr := e.getJSON("/api/v1/tool-schemas", nil)
	declaredSecrets := []string{}
	for _, name := range []string{"amg_inbox_create", "amg_subscribe", "amg_app", "amg_open", "amg_subscriptions"} {
		entry, _, entryErr := e.toolSchema(name)
		if entryErr != nil {
			declaredSecrets = append(declaredSecrets, name+": "+entryErr.Error())
			continue
		}
		for _, key := range []string{"token", "authorization", "bearer", "token_file", "credential"} {
			if _, ok := schemaProperty(entry, key); ok {
				declaredSecrets = append(declaredSecrets, name+"."+key)
			}
		}
	}
	argProbe := inboxSubscribeArgs(ctx.primary.Inbox, false)
	argProbe["token"] = ctx.primary.Token
	argStatus, argBody, argErr := e.toolAuthorized(ctx.creator, "amg_subscribe", argProbe, ctx.primary.Token)
	parameterEvidence := map[string]any{
		"schema_status":   schemaStatus,
		"schema_error":    errText(schemaErr),
		"declared":        declaredSecrets,
		"argument_status": argStatus,
		"argument_error":  errorText(argBody),
		"argument_probe":  errText(argErr),
	}
	switch {
	case schemaErr != nil || schemaStatus >= 300:
		r.fail(parameterCheck, "the published tool schemas could not be read: "+errText(schemaErr), parameterEvidence)
	case len(declaredSecrets) > 0:
		r.fail(parameterCheck, "a tool schema declares a credential parameter: "+strings.Join(declaredSecrets, ", "), parameterEvidence)
	case argErr != nil:
		r.fail(parameterCheck, "the argument probe failed at the transport: "+argErr.Error(), parameterEvidence)
	case argStatus < 300:
		r.fail(parameterCheck, "amg_subscribe accepted a token field in its arguments", parameterEvidence)
	default:
		r.pass(parameterCheck, fmt.Sprintf("no published tool schema declares a credential parameter and passing one is refused (HTTP %d)", argStatus), parameterEvidence)
	}

	// ---- independent publish and delivery ----------------------------------
	const publishCheck = "inbox.external_publish_delivered"
	firstContent := "smoke inbox external publish"
	firstMessage := "report-1"
	event, publishStatus, publishRaw, publishErr := e.postEvent(inboxEnvelope(ctx.primary.Inbox.ID, firstMessage, firstContent, "ci-worker"))
	// Publication is public by design and reading is not: a sender that presents no
	// readable credential receives the admission facts of the event it published
	// (its stable id, App, type, channel and dedup key) and never the summary or
	// Data of a protected App's stored event. The delivered envelope is read back
	// with the receiver's own credential.
	admission := map[string]any{}
	admissionDecodeErr := json.Unmarshal(publishRaw, &admission)
	delivered, deliveredRow, deliveryDetail := false, wireEventRow{}, "no event"
	if publishErr == nil {
		delivered, deliveredRow, deliveryDetail = r.awaitInboxEvent(e, ctx.creator, event.ID, ctx.primary.Token, 20*time.Second)
	}
	badges, badgeErr := e.uiBadgesAuthorized(ctx.creator, ctx.primary.Token)
	unread, _ := badgeFor(badges, "inbox")
	publishEvidence := map[string]any{
		"status":          publishStatus,
		"publish_error":   errText(publishErr),
		"admission":       admission,
		"admission_error": errText(admissionDecodeErr),
		"event":           event,
		"delivered":       delivered,
		"delivered_row":   deliveredRow,
		"delivery_probe":  deliveryDetail,
		"unread":          unread,
		"badge_error":     errText(badgeErr),
		"body":            tail(string(publishRaw), 400),
	}
	// External unauthenticated publishers must not supply a system 'from'
	spoofedFrom := map[string]any{
		"app_id":    "inbox",
		"type":      "inbox.message",
		"dedup_key": ctx.primary.Inbox.ID + ":spoofed-1",
		"data": map[string]any{
			"format":   "amg.message.v1",
			"inbox_id": ctx.primary.Inbox.ID,
			"from":     "spoofed-sender",
			"message": map[string]any{
				"content": "spoofed from text",
			},
		},
	}
	_, spoofedStatus, _, spoofedErr := e.postEvent(spoofedFrom)
	// Legacy flat format without amg.message.v1 message object must be rejected
	legacyFlat := map[string]any{
		"app_id":    "inbox",
		"type":      "inbox.message",
		"dedup_key": ctx.primary.Inbox.ID + ":legacy-1",
		"data": map[string]any{
			"inbox_id": ctx.primary.Inbox.ID,
			"content":  "legacy content",
		},
	}
	_, legacyStatus, _, legacyErr := e.postEvent(legacyFlat)
	publishEvidence["spoofed_from_status"] = spoofedStatus
	publishEvidence["legacy_flat_status"] = legacyStatus
	publishEvidence["spoofed_err"] = errText(spoofedErr)
	publishEvidence["legacy_err"] = errText(legacyErr)
	switch {
	case publishErr != nil:
		r.fail(publishCheck, "the independent publish failed: "+publishErr.Error(), publishEvidence)
	case admissionDecodeErr != nil || admission["admitted"] != true || admission["id"] != event.ID:
		r.fail(publishCheck, fmt.Sprintf("an unauthenticated publish of a protected Inbox must return the admission receipt for %s, got %s",
			event.ID, tail(string(publishRaw), 200)), publishEvidence)
	case event.AppID != "inbox" || event.Type != "inbox.message":
		r.fail(publishCheck, fmt.Sprintf("the published event is app_id=%q type=%q", event.AppID, event.Type), publishEvidence)
	case event.Channel != ctx.primary.Inbox.Channel:
		r.fail(publishCheck, fmt.Sprintf("the event channel %q is not the instance channel %q", event.Channel, ctx.primary.Inbox.Channel), publishEvidence)
	case event.DedupKey != ctx.primary.Inbox.ID+":"+firstMessage:
		r.fail(publishCheck, fmt.Sprintf("the dedup key %q is not scoped to inbox+message_id", event.DedupKey), publishEvidence)
	case spoofedStatus < 400:
		r.fail(publishCheck, fmt.Sprintf("external inbox publish with spoofed system from must be rejected (HTTP 400), got %d", spoofedStatus), publishEvidence)
	case legacyStatus < 400:
		r.fail(publishCheck, fmt.Sprintf("legacy flat inbox publish must be rejected (HTTP 400), got %d", legacyStatus), publishEvidence)
	case !delivered:
		r.fail(publishCheck, "the subscribed receiver never received the independently published message: "+deliveryDetail, publishEvidence)
	case deliveredRow.Summary.Body != firstContent:
		r.fail(publishCheck, "the delivered Inbox envelope does not carry the published content", publishEvidence)
	case unread != 1:
		r.fail(publishCheck, fmt.Sprintf("the subscribed receiver must hold exactly one unread event, got %d", unread), publishEvidence)
	default:
		r.pass(publishCheck, fmt.Sprintf("an external sender published %s through the generic event route under amg.message.v1 without a session or a receiving token, spoofed from and legacy flat writes were rejected, and the subscribed receiver read the message back once with its own credential", event.ID), publishEvidence)
	}

	// ---- retained history through the canonical cursor query ---------------
	//
	// The retained read is a cursor page over the app's authorized retained
	// events: it never injects a notification, never marks anything seen and is
	// walked forward through next_cursor. There is no unpaged legacy response.
	const historyCheck = "inbox.history_cursor_pages_with_key"
	retainedIDs, firstPage := []string{}, []string{}
	// The only event this named Inbox received before the walk is the externally
	// published message; the walk's own scope also covers the reader's default
	// addresses, so the id below is what must never leave this resource.
	namedInboxIDs := []string{event.ID}
	readerSeen, found, first := false, false, true
	pages, cursor, primaryCursor := 0, "", ""
	historyErr, historyDecodeErr := error(nil), error(nil)
	cliText, cliErr := "", error(nil)
	for range 6 {
		args := map[string]any{"app_id": "inbox", "scope": "retained", "limit": 2}
		if cursor != "" {
			args["cursor"] = cursor
		}
		raw, err := e.toolAuthorizedValue(ctx.reader, "amg_app", args, ctx.primary.Token)
		if err != nil {
			historyErr = err
			break
		}
		var page wireEventPage
		if err := json.Unmarshal(raw, &page); err != nil {
			historyDecodeErr = err
			break
		}
		pages++
		for _, row := range page.Events {
			retainedIDs = append(retainedIDs, row.ID)
			if first {
				firstPage = append(firstPage, row.ID)
			}
			if row.ID == event.ID {
				found, readerSeen = true, row.State.Seen
			}
		}
		first = false
		if primaryCursor == "" && page.NextCursor != "" {
			primaryCursor = page.NextCursor
		}
		cursor = page.NextCursor
		if cursor == "" {
			break
		}
	}
	// A retained read is authorized per request. The direct route without any
	// caller credential holds no scope at all and must be refused...
	noKeyStatus, noKeyBody, noKeyErr := e.getJSON("/api/v1/subscribers/"+ctx.reader+"/apps/inbox/events?scope=retained", nil)
	// ...while a registered session reads without a token only the implicit
	// addresses its own rules cover and its owner relation. That scope never
	// includes a named Inbox's events, which stay behind that Inbox's token.
	readerNoKeyStatus, readerNoKeyBody, readerNoKeyErr := e.toolAuthorized(ctx.reader, "amg_app",
		map[string]any{"app_id": "inbox", "scope": "retained", "limit": 100}, "")
	readerNoKeyPage := wireEventPage{}
	readerNoKeyDecodeErr := error(nil)
	if readerNoKeyErr == nil {
		readerNoKeyDecodeErr = json.Unmarshal(readerNoKeyBody, &readerNoKeyPage)
	}
	readerNoKeyLeak := []string{}
	for _, row := range readerNoKeyPage.Events {
		if containsString(namedInboxIDs, row.ID) {
			readerNoKeyLeak = append(readerNoKeyLeak, row.ID)
		}
	}
	// A retained read is authorized per request. Another Inbox's credential reads
	// its own resource's history, so its generic query cannot disclose this
	// resource's events, and continuing this walk's own cursor under it must be an
	// explicit refusal rather than a silently different stream.
	foreignStatus, foreignBody, foreignErr = e.toolAuthorized(ctx.reader, "amg_app",
		map[string]any{"app_id": "inbox", "scope": "retained", "limit": 100}, ctx.other.Token)
	foreignPage := wireEventPage{}
	foreignDecodeErr := error(nil)
	if foreignErr == nil {
		foreignDecodeErr = json.Unmarshal(foreignBody, &foreignPage)
	}
	foreignLeak := []string{}
	for _, row := range foreignPage.Events {
		if containsString(namedInboxIDs, row.ID) {
			foreignLeak = append(foreignLeak, row.ID)
		}
	}
	foreignCursorStatus, foreignCursorBody, foreignCursorErr := 0, []byte(nil), error(nil)
	if primaryCursor != "" {
		foreignCursorStatus, foreignCursorBody, foreignCursorErr = e.toolAuthorized(ctx.reader, "amg_app",
			map[string]any{"app_id": "inbox", "scope": "retained", "cursor": primaryCursor, "limit": 2}, ctx.other.Token)
	}
	tokenPath, tokenFileErr := e.writeTokenFile("inbox-primary.token", ctx.primary.Token)
	if tokenFileErr == nil {
		cliOut, err := e.cli("tool", "amg_app", "--session", ctx.reader, "--json", `{"app_id":"inbox","scope":"retained","limit":2}`,
			"--token-file", tokenPath, "--url", e.gw.url)
		cliText, cliErr = string(cliOut), err
	}
	cliIDs := []string{}
	cliDecodeErr := error(nil)
	if cliErr == nil {
		var cliPage wireEventPage
		if err := json.Unmarshal([]byte(cliText), &cliPage); err != nil {
			cliDecodeErr = err
		} else {
			for _, row := range cliPage.Events {
				cliIDs = append(cliIDs, row.ID)
			}
		}
	}
	sort.Strings(retainedIDs)
	sort.Strings(cliIDs)
	sort.Strings(firstPage)
	historyEvidence := map[string]any{
		"pages_walked":          pages,
		"retained_ids":          retainedIDs,
		"event_id":              event.ID,
		"reader_seen":           readerSeen,
		"no_key_status":         noKeyStatus,
		"no_key_error":          errorText(noKeyBody),
		"reader_no_key_status":  readerNoKeyStatus,
		"reader_no_key_rows":    len(readerNoKeyPage.Events),
		"reader_no_key_leak":    readerNoKeyLeak,
		"named_inbox_ids":       namedInboxIDs,
		"reader_no_key_error":   errorText(readerNoKeyBody),
		"foreign_status":        foreignStatus,
		"foreign_error":         errorText(foreignBody),
		"foreign_rows":          len(foreignPage.Events),
		"foreign_leak":          foreignLeak,
		"foreign_cursor_status": foreignCursorStatus,
		"foreign_cursor_error":  errorText(foreignCursorBody),
		"walk_issued_cursor":    primaryCursor != "",
		"cli_ids":               cliIDs,
		"token_file":            filepath.Base(tokenPath),
		"probe_errors": errText(historyErr) + errText(historyDecodeErr) + errText(noKeyErr) + errText(readerNoKeyErr) +
			errText(readerNoKeyDecodeErr) + errText(foreignErr) + errText(foreignDecodeErr) + errText(foreignCursorErr) +
			errText(tokenFileErr) + errText(cliErr) + errText(cliDecodeErr),
		"token": tokenFingerprint(ctx.primary.Token),
	}
	switch {
	case historyEvidence["probe_errors"].(string) != "":
		r.fail(historyCheck, "the retained read could not be confirmed: "+historyEvidence["probe_errors"].(string), historyEvidence)
	case pages == 0 || !found:
		r.fail(historyCheck, fmt.Sprintf("the retained cursor query does not list %s: %v", event.ID, retainedIDs), historyEvidence)
	case readerSeen:
		r.fail(historyCheck, "an unsubscribed reader was reported as having seen the message", historyEvidence)
	case noKeyStatus != http.StatusUnauthorized:
		r.fail(historyCheck, fmt.Sprintf("a retained read without any caller credential must be 401, got %d %s", noKeyStatus, errorText(noKeyBody)), historyEvidence)
	case readerNoKeyErr != nil || readerNoKeyDecodeErr != nil:
		r.fail(historyCheck, "the registered no-token retained read failed: "+errText(readerNoKeyErr)+errText(readerNoKeyDecodeErr), historyEvidence)
	case readerNoKeyStatus != http.StatusOK:
		r.fail(historyCheck, fmt.Sprintf("a registered session's no-token retained read must serve only its default-address scope (200), got %d %s",
			readerNoKeyStatus, errorText(readerNoKeyBody)), historyEvidence)
	case len(readerNoKeyLeak) > 0:
		r.fail(historyCheck, fmt.Sprintf("a registered session read this named Inbox's retained events without its token: %v", readerNoKeyLeak), historyEvidence)
	case foreignStatus != http.StatusOK:
		r.fail(historyCheck, fmt.Sprintf("another Inbox's credential must read its own resource's retained view (200), got %d %s",
			foreignStatus, errorText(foreignBody)), historyEvidence)
	case len(foreignLeak) > 0:
		r.fail(historyCheck, fmt.Sprintf("another Inbox's credential read this resource's retained events: %v", foreignLeak), historyEvidence)
	case primaryCursor != "" && foreignCursorStatus != http.StatusForbidden:
		r.fail(historyCheck, fmt.Sprintf("another Inbox's credential must not continue this resource's cursor (403), got %d %s",
			foreignCursorStatus, errorText(foreignCursorBody)), historyEvidence)
	case cliErr != nil || cliDecodeErr != nil:
		r.fail(historyCheck, "the CLI token-file read failed: "+errText(cliErr)+errText(cliDecodeErr), historyEvidence)
	case !reflect.DeepEqual(cliIDs, firstPage):
		r.fail(historyCheck, fmt.Sprintf("the CLI token-file read returned %v, the tool route's first page was %v", cliIDs, firstPage), historyEvidence)
	default:
		r.pass(historyCheck, fmt.Sprintf("the authenticated cursor query returned %d retained events over %d page(s) with the reader still unseen, another Inbox's credential saw none of them and could not continue the cursor, the CLI token-file path agreed, and a caller without any credential was refused while a registered session's no-token read served only default-address events and none of the named Inbox's %d events",
			len(retainedIDs), pages, len(namedInboxIDs)), historyEvidence)
	}

	// ---- full original body through amg_open -------------------------------
	const openCheck = "inbox.open_full_body"
	openRaw, openErr := e.toolAuthorizedValue(ctx.reader, "amg_open", map[string]any{"event_id": event.ID}, ctx.primary.Token)
	var open wireOpen
	openDecodeErr := error(nil)
	if openErr == nil {
		openDecodeErr = json.Unmarshal(openRaw, &open)
	}
	envelopeData, envelopeErr := openEnvelope(open.Content)
	var openBody, openFrom string
	if msg, ok := envelopeData["message"].(map[string]any); ok {
		openBody, _ = msg["content"].(string)
		if innerData, ok := msg["data"].(map[string]any); ok {
			openFrom, _ = innerData["from"].(string)
		}
		if openFrom == "" {
			openFrom, _ = envelopeData["from"].(string)
		}
	} else {
		openBody, _ = envelopeData["content"].(string)
		openFrom, _ = envelopeData["from"].(string)
	}
	openNoKeyStatus, openNoKeyBody, openNoKeyErr := e.toolAuthorized(ctx.reader, "amg_open", map[string]any{"event_id": event.ID}, "")
	openForeignStatus, _, openForeignErr := e.toolAuthorized(ctx.reader, "amg_open", map[string]any{"event_id": event.ID}, ctx.other.Token)
	openEvidence := map[string]any{
		"open_error":     errText(openErr) + errText(openDecodeErr),
		"envelope_error": errText(envelopeErr),
		"event_id":       open.EventID,
		"has_more":       open.HasMore,
		"total_chars":    open.TotalChars,
		"body":           openBody,
		"from":           openFrom,
		"no_key_status":  openNoKeyStatus,
		"no_key_error":   errorText(openNoKeyBody),
		"foreign_status": openForeignStatus,
		"probe_errors":   errText(openNoKeyErr) + errText(openForeignErr),
	}
	switch {
	case openErr != nil || openDecodeErr != nil:
		r.fail(openCheck, "amg_open failed with the Inbox token: "+errText(openErr)+errText(openDecodeErr), openEvidence)
	case openEvidence["probe_errors"].(string) != "":
		r.fail(openCheck, "an amg_open credential probe failed at the transport: "+openEvidence["probe_errors"].(string), openEvidence)
	case openNoKeyStatus != http.StatusUnauthorized || openForeignStatus != http.StatusForbidden:
		r.fail(openCheck, fmt.Sprintf("amg_open on an Inbox event must require that Inbox's token (no token=%d, other Inbox=%d)",
			openNoKeyStatus, openForeignStatus), openEvidence)
	case open.EventID != event.ID:
		r.fail(openCheck, fmt.Sprintf("amg_open returned event %q for %q", open.EventID, event.ID), openEvidence)
	case envelopeErr != nil:
		r.fail(openCheck, "the open content is not the event envelope JSON: "+envelopeErr.Error(), openEvidence)
	case openBody != firstContent || openFrom != "ci-worker":
		r.fail(openCheck, "the opened body is not the original message with its self-described sender", openEvidence)
	case open.HasMore:
		r.fail(openCheck, "a short body was reported as still paged", openEvidence)
	default:
		r.pass(openCheck, "amg_open returned the original message text and sender from the raw envelope, and the same Inbox token rule applies", openEvidence)
	}

	// ---- multiple receivers, and denial for those without the token ---------
	const receiversCheck = "inbox.multiple_receivers_and_token_denial"
	secondRaw, secondErr := e.toolAuthorizedValue(ctx.second, "amg_subscribe",
		inboxSubscribeArgs(ctx.primary.Inbox, false), ctx.primary.Token)
	var secondSub wireSubscription
	secondDecodeErr := error(nil)
	if secondErr == nil {
		secondDecodeErr = json.Unmarshal(secondRaw, &secondSub)
	}
	secondEvent, _, _, secondPublishErr := e.postEvent(inboxEnvelope(ctx.primary.Inbox.ID, "report-2", "smoke inbox second receiver", "ci-worker"))
	firstDelivered, firstDetail := false, "no event"
	secondDelivered, secondDetail := false, "no event"
	if secondPublishErr == nil {
		firstDelivered, _, firstDetail = r.awaitInboxEvent(e, ctx.creator, secondEvent.ID, ctx.primary.Token, 20*time.Second)
		secondDelivered, _, secondDetail = r.awaitInboxEvent(e, ctx.second, secondEvent.ID, ctx.primary.Token, 20*time.Second)
	}
	readerSubStatus, readerSubBody, readerSubErr := e.toolAuthorized(ctx.reader, "amg_subscribe",
		inboxSubscribeArgs(ctx.primary.Inbox, false), "")
	receiversEvidence := map[string]any{
		"second_error":     errText(secondErr) + errText(secondDecodeErr),
		"second":           secondSub,
		"first_delivered":  firstDelivered,
		"second_delivered": secondDelivered,
		"first_probe":      firstDetail,
		"second_probe":     secondDetail,
		"reader_status":    readerSubStatus,
		"reader_error":     errorText(readerSubBody),
		"publish_error":    errText(secondPublishErr),
		"probe_error":      errText(readerSubErr),
		"event_id":         secondEvent.ID,
	}
	switch {
	case secondErr != nil || secondDecodeErr != nil:
		r.fail(receiversCheck, "the second receiver could not subscribe with the same token: "+receiversEvidence["second_error"].(string), receiversEvidence)
	case secondSub.ID == "" || secondSub.Mode != modeInSession || secondSub.App != "inbox":
		r.fail(receiversCheck, fmt.Sprintf("the second receiver's record is id=%q mode=%q app=%q", secondSub.ID, secondSub.Mode, secondSub.App), receiversEvidence)
	case secondPublishErr != nil:
		r.fail(receiversCheck, "publishing to both receivers failed: "+secondPublishErr.Error(), receiversEvidence)
	case !firstDelivered || !secondDelivered:
		r.fail(receiversCheck, fmt.Sprintf("both receivers must get the message (first=%v second=%v)", firstDelivered, secondDelivered), receiversEvidence)
	case readerSubErr != nil:
		r.fail(receiversCheck, "the denial probe failed at the transport: "+readerSubErr.Error(), receiversEvidence)
	case readerSubStatus != http.StatusUnauthorized:
		r.fail(receiversCheck, fmt.Sprintf("a session without the token must be refused with 401, got %d %s", readerSubStatus, errorText(readerSubBody)), receiversEvidence)
	default:
		r.pass(receiversCheck, "multiple receivers subscribe with the same token and both receive, while a session without the token is refused", receiversEvidence)
	}

	// ---- the trusted-network management path reveals the token --------------
	const managementCheck = "inbox.management_credential_reveal"
	managementPath := "/api/v1/apps/inbox/resources/" + ctx.primary.Inbox.ID + "/credential"
	revealStatus, revealRaw, revealErr := e.getJSON(managementPath, nil)
	var reveal struct {
		InboxID string `json:"inbox_id"`
		ID      string `json:"id"`
		Token   string `json:"token"`
	}
	revealDecodeErr := error(nil)
	if revealErr == nil {
		revealDecodeErr = json.Unmarshal(revealRaw, &reveal)
	}
	resolvedInboxID := reveal.InboxID
	if resolvedInboxID == "" {
		resolvedInboxID = reveal.ID
	}
	managementEvidence := map[string]any{
		"status":          revealStatus,
		"error":           errText(revealErr) + errText(revealDecodeErr),
		"inbox_id":        resolvedInboxID,
		"token":           tokenFingerprint(reveal.Token),
		"matches_created": reveal.Token == ctx.primary.Token,
		"expected_token":  tokenFingerprint(ctx.primary.Token),
	}
	switch {
	case revealErr != nil || revealDecodeErr != nil:
		r.fail(managementCheck, "the credential route failed: "+errText(revealErr)+errText(revealDecodeErr), managementEvidence)
	case revealStatus != http.StatusOK || (resolvedInboxID != "" && resolvedInboxID != ctx.primary.Inbox.ID) || reveal.Token != ctx.primary.Token:
		r.fail(managementCheck, fmt.Sprintf("the credential reveal answered HTTP %d for the wrong Inbox or a different token", revealStatus), managementEvidence)
	default:
		r.pass(managementCheck, "the credential route on the trusted network reveals the receiver token, which matched the created one, with no global management key required", managementEvidence)
	}

	// ---- dedup is scoped to the Inbox --------------------------------------
	const dedupCheck = "inbox.duplicate_scoped_per_inbox"
	againEvent, _, _, againErr := e.postEvent(inboxEnvelope(ctx.primary.Inbox.ID, firstMessage, "changed body", "ci-worker"))
	otherEvent, _, _, otherInboxErr := e.postEvent(inboxEnvelope(ctx.other.Inbox.ID, firstMessage, "another inbox body", "ci-worker"))
	originalRaw, originalErr := e.toolAuthorizedValue(ctx.reader, "amg_open", map[string]any{"event_id": event.ID}, ctx.primary.Token)
	var originalOpen wireOpen
	originalDecodeErr := error(nil)
	if originalErr == nil {
		originalDecodeErr = json.Unmarshal(originalRaw, &originalOpen)
	}
	originalData, originalEnvelopeErr := openEnvelope(originalOpen.Content)
	var originalBody string
	if msg, ok := originalData["message"].(map[string]any); ok {
		originalBody, _ = msg["content"].(string)
	} else {
		originalBody, _ = originalData["content"].(string)
	}
	dedupEvidence := map[string]any{
		"redelivered_id": againEvent.ID,
		"other_inbox_id": otherEvent.ID,
		"original_id":    event.ID,
		"original_body":  originalBody,
		"expected_body":  firstContent,
		"errors":         errText(againErr) + errText(otherInboxErr) + errText(originalErr) + errText(originalDecodeErr) + errText(originalEnvelopeErr),
	}
	switch {
	case dedupEvidence["errors"].(string) != "":
		r.fail(dedupCheck, "the dedup probe failed: "+dedupEvidence["errors"].(string), dedupEvidence)
	case againEvent.ID != event.ID:
		r.fail(dedupCheck, fmt.Sprintf("the same inbox+message_id produced a second event %q instead of %q", againEvent.ID, event.ID), dedupEvidence)
	case otherEvent.ID == event.ID || otherEvent.ID == "":
		r.fail(dedupCheck, fmt.Sprintf("the same message_id in another Inbox did not produce its own event (%q)", otherEvent.ID), dedupEvidence)
	case originalBody != firstContent:
		r.fail(dedupCheck, "the retained original body changed after a duplicate delivery", dedupEvidence)
	default:
		r.pass(dedupCheck, "the same inbox+message_id is one retained event whose original body is preserved, and the same message_id in another Inbox is a different event", dedupEvidence)
	}

	// ---- an ended receiver, and a new session on the same address ----------
	const endedCheck = "inbox.ended_receiver_new_session"
	endErr := e.endSession(ctx.creator)
	creatorStatus := e.sessionStatus(ctx.creator)
	_, registerErr := e.registerSession(ctx.continuation, "Smoke Inbox continuation receiver")
	contRaw, contErr := e.toolAuthorizedValue(ctx.continuation, "amg_subscribe",
		inboxSubscribeArgs(ctx.primary.Inbox, false), ctx.primary.Token)
	var continuationSub wireSubscription
	continuationDecodeErr := error(nil)
	if contErr == nil {
		continuationDecodeErr = json.Unmarshal(contRaw, &continuationSub)
	}
	thirdEvent, _, _, thirdPublishErr := e.postEvent(inboxEnvelope(ctx.primary.Inbox.ID, "report-3", "smoke inbox continuation", "ci-worker"))
	continuationDelivered, continuationDetail := false, "no event"
	if thirdPublishErr == nil {
		continuationDelivered, _, continuationDetail = r.awaitInboxEvent(e, ctx.continuation, thirdEvent.ID, ctx.primary.Token, 20*time.Second)
	}
	creatorStatusAfter := e.sessionStatus(ctx.creator)
	endedEvidence := map[string]any{
		"end_error":            errText(endErr),
		"creator_status":       creatorStatus,
		"creator_status_after": creatorStatusAfter,
		"register_error":       errText(registerErr),
		"subscribe_error":      errText(contErr) + errText(continuationDecodeErr),
		"continuation":         continuationSub,
		"delivered":            continuationDelivered,
		"delivery_probe":       continuationDetail,
		"publish_error":        errText(thirdPublishErr),
		"event_id":             thirdEvent.ID,
	}
	switch {
	case endErr != nil || creatorStatus != "ended":
		r.fail(endedCheck, fmt.Sprintf("the receiver session did not end cleanly (status=%q error=%q)", creatorStatus, errText(endErr)), endedEvidence)
	case registerErr != nil:
		r.fail(endedCheck, "the continuation session could not be registered: "+registerErr.Error(), endedEvidence)
	case contErr != nil || continuationDecodeErr != nil:
		r.fail(endedCheck, "the same token and address were refused in a new session: "+errText(contErr)+errText(continuationDecodeErr), endedEvidence)
	case thirdPublishErr != nil:
		r.fail(endedCheck, "publishing to the continuation failed: "+thirdPublishErr.Error(), endedEvidence)
	case !continuationDelivered:
		r.fail(endedCheck, "the continuation session never received the message: "+continuationDetail, endedEvidence)
	case creatorStatusAfter != "ended":
		r.fail(endedCheck, fmt.Sprintf("the ended receiver was revived (status=%q)", creatorStatusAfter), endedEvidence)
	default:
		r.pass(endedCheck, "an ended receiver is not revived: a newly registered session subscribes to the same address with the same token and receives", endedEvidence)
	}

	// ---- the credential never reaches a log or the report -------------------
	const leakCheck = "inbox.token_never_logged"
	log := e.gw.logAll()
	reportJSON := string(mustJSON(r.buildReport(e.cfg, e)))
	leaks := []string{}
	if strings.Contains(log, ctx.primary.Token) {
		leaks = append(leaks, "gateway log")
	}
	if strings.Contains(log, ctx.other.Token) {
		leaks = append(leaks, "gateway log (secondary Inbox)")
	}
	if strings.Contains(reportJSON, ctx.primary.Token) || strings.Contains(reportJSON, ctx.other.Token) {
		leaks = append(leaks, "smoke report")
	}
	leakEvidence := map[string]any{
		"leaks":        leaks,
		"log_lines":    len(strings.Split(log, "\n")),
		"report_bytes": len(reportJSON),
		"token":        tokenFingerprint(ctx.primary.Token),
	}
	if len(leaks) > 0 {
		r.fail(leakCheck, "a receiver token appears in "+strings.Join(leaks, ", "), leakEvidence)
	} else {
		r.pass(leakCheck, "the receiver tokens appear neither in the gateway log nor anywhere in this report; evidence carries a fingerprint only", leakEvidence)
	}
}

// checkDefaultInboxAddresses proves the implicit Inbox identities one
// registration establishes against the isolated gateway: session.<id> and
// agent.<owner> need no token, a message addressed to session.<receiver> is
// admitted with the sender's own address as reply_to, the receiver reads the
// 64-bit integer back verbatim, and a reply to session.<sender> reaches the
// sender the same way. The rules behind those addresses are visible to the
// session and never become new-session rules.
func (r *runner) checkDefaultInboxAddresses(e *env) {
	if !r.group("inbox.default_addresses") {
		return
	}
	const replyCheck = "inbox.default_addresses_and_reply"
	const ruleCheck = "inbox.default_address_rejects_new_session"

	sender, receiver := "smoke-sess-default-sender", "smoke-sess-default-receiver"
	senderOwner, receiverOwner := "smoke-owner-default-sender", "smoke-owner-default-receiver"
	senderAddress, receiverAddress := "session."+sender, "session."+receiver
	receiverAgentAddress := "agent." + receiverOwner
	evidence := map[string]any{
		"sender":           sender,
		"receiver":         receiver,
		"sender_owner":     senderOwner,
		"receiver_owner":   receiverOwner,
		"sender_address":   senderAddress,
		"receiver_address": receiverAddress,
	}

	// ---- two registrations with distinct owners ----------------------------
	senderSub, senderErr := e.registerOwnedSession(sender, "Smoke default address sender", senderOwner, "", "", false)
	receiverSub, receiverErr := e.registerOwnedSession(receiver, "Smoke default address receiver", receiverOwner, "", "", false)
	evidence["sender_owner_id"] = senderSub.OwnerID
	evidence["receiver_owner_id"] = receiverSub.OwnerID
	evidence["register_errors"] = errText(senderErr) + errText(receiverErr)

	// ---- a message to the receiver's default address -----------------------
	//
	// The 64-bit integer travels inside data, so every hop has to keep it exact:
	// a float64 decode anywhere would answer 9007199254740992 instead.
	const bigOrder = int64(9007199254740993)
	bigOrderText := strconv.FormatInt(bigOrder, 10)
	sendRaw, sendErr := e.tool(sender, "amg_send", map[string]any{
		"format":  "amg.message.v1",
		"target":  receiverAddress,
		"title":   "Smoke default address ping",
		"content": "ping through the default address",
		"data":    map[string]any{"order_id": bigOrder},
	})
	var admission struct {
		ID      string `json:"id"`
		AppID   string `json:"app_id"`
		Channel string `json:"channel"`
		ReplyTo string `json:"reply_to"`
	}
	sendDecodeErr := error(nil)
	if sendErr == nil {
		sendDecodeErr = json.Unmarshal(sendRaw, &admission)
	}
	evidence["sent_admission"] = admission
	evidence["send_errors"] = errText(sendErr) + errText(sendDecodeErr)

	delivered, deliveryProbe := false, "no listing"
	if admission.ID != "" {
		delivered, deliveryProbe = pollUntil(time.Now().Add(20*time.Second), 200*time.Millisecond, func() (bool, string) {
			raw, err := e.tool(receiver, "amg_app", map[string]any{"app_id": "inbox"})
			if err != nil {
				return false, "amg_app: " + err.Error()
			}
			var page wireEventPage
			if err := json.Unmarshal(raw, &page); err != nil {
				return false, "decode amg_app: " + err.Error()
			}
			row, ok := findEvent(page, admission.ID)
			if !ok {
				return false, "the receiver's Inbox does not list the message yet"
			}
			return true, fmt.Sprintf("listed with seen=%v notify=%v", row.State.Seen, row.State.Notify)
		})
	}

	var opened wireOpen
	openErr := error(nil)
	if admission.ID != "" {
		openRaw, err := e.tool(receiver, "amg_open", map[string]any{"event_id": admission.ID})
		if err != nil {
			openErr = err
		} else if err := json.Unmarshal(openRaw, &opened); err != nil {
			openErr = err
		}
	}
	var openData map[string]any
	openDecodeErr := error(nil)
	if openErr == nil {
		decoder := json.NewDecoder(strings.NewReader(opened.Content))
		decoder.UseNumber()
		openDecodeErr = decoder.Decode(&openData)
	}
	// The reply address and channel are top-level envelope fields; the payload the
	// sender wrote travels under data.message.data.
	openReplyTo, _ := openData["reply_to"].(string)
	openChannel, _ := openData["channel"].(string)
	openOrder := ""
	if envelope, ok := openData["data"].(map[string]any); ok {
		if message, ok := envelope["message"].(map[string]any); ok {
			if inner, ok := message["data"].(map[string]any); ok {
				if number, ok := inner["order_id"].(json.Number); ok {
					openOrder = number.String()
				}
			}
		}
	}

	// ---- the receiver answers the sender's own address ---------------------
	replyRaw, replyErr := e.tool(receiver, "amg_send", map[string]any{
		"format":  "amg.message.v1",
		"target":  senderAddress,
		"title":   "Smoke default address pong",
		"content": "pong through the default address",
	})
	var replyAdmission struct {
		ID      string `json:"id"`
		Channel string `json:"channel"`
		ReplyTo string `json:"reply_to"`
	}
	replyDecodeErr := error(nil)
	if replyErr == nil {
		replyDecodeErr = json.Unmarshal(replyRaw, &replyAdmission)
	}
	replyDelivered, replyProbe := false, "no listing"
	if replyAdmission.ID != "" {
		replyDelivered, replyProbe = pollUntil(time.Now().Add(20*time.Second), 200*time.Millisecond, func() (bool, string) {
			raw, err := e.tool(sender, "amg_app", map[string]any{"app_id": "inbox"})
			if err != nil {
				return false, "amg_app: " + err.Error()
			}
			var page wireEventPage
			if err := json.Unmarshal(raw, &page); err != nil {
				return false, "decode amg_app: " + err.Error()
			}
			if _, ok := findEvent(page, replyAdmission.ID); !ok {
				return false, "the sender's Inbox does not list the reply yet"
			}
			return true, "listed"
		})
	}

	// ---- no model-supplied address or correlation is accepted --------------
	replyToStatus, replyToBody, replyToErr := e.toolAuthorized(sender, "amg_send", map[string]any{
		"format":   "amg.message.v1",
		"target":   receiverAddress,
		"content":  "must not be admitted",
		"reply_to": receiverAddress,
	}, "")
	correlationStatus, correlationBody, correlationErr := e.toolAuthorized(sender, "amg_send", map[string]any{
		"format":         "amg.message.v1",
		"target":         receiverAddress,
		"content":        "must not be admitted",
		"correlation_id": "smoke-correlation",
	}, "")

	evidence["delivered_to_receiver"] = delivered
	evidence["delivery_probe"] = deliveryProbe
	evidence["opened_event"] = opened.EventID
	evidence["opened_content"] = tail(opened.Content, 600)
	evidence["open_reply_to"] = openReplyTo
	evidence["open_channel"] = openChannel
	evidence["open_order_id"] = openOrder
	evidence["expected_order_id"] = bigOrderText
	evidence["open_errors"] = errText(openErr) + errText(openDecodeErr)
	evidence["reply_admission"] = replyAdmission
	evidence["reply_errors"] = errText(replyErr) + errText(replyDecodeErr)
	evidence["reply_delivered_to_sender"] = replyDelivered
	evidence["reply_probe"] = replyProbe
	evidence["reply_to_parameter_status"] = replyToStatus
	evidence["reply_to_parameter_error"] = errorText(replyToBody)
	evidence["correlation_id_parameter_status"] = correlationStatus
	evidence["correlation_id_parameter_error"] = errorText(correlationBody)
	evidence["parameter_probe_errors"] = errText(replyToErr) + errText(correlationErr)

	switch {
	case evidence["register_errors"].(string) != "":
		r.fail(replyCheck, "registering the sender and receiver failed: "+evidence["register_errors"].(string), evidence)
	case sendErr != nil || sendDecodeErr != nil || admission.ID == "":
		r.fail(replyCheck, "amg_send to the receiver's default address failed: "+evidence["send_errors"].(string), evidence)
	case admission.ReplyTo != senderAddress:
		r.fail(replyCheck, fmt.Sprintf("the admission carries reply_to=%q, not the sender's own address %q", admission.ReplyTo, senderAddress), evidence)
	case admission.Channel != receiverAddress:
		r.fail(replyCheck, fmt.Sprintf("the admission channel is %q, not the addressed default address %q", admission.Channel, receiverAddress), evidence)
	case !delivered:
		r.fail(replyCheck, "the receiver's Inbox never listed the message: "+deliveryProbe, evidence)
	case openErr != nil || openDecodeErr != nil:
		r.fail(replyCheck, "amg_open on the default-address message failed: "+evidence["open_errors"].(string), evidence)
	case openReplyTo != senderAddress || openChannel != receiverAddress:
		r.fail(replyCheck, fmt.Sprintf("amg_open returned reply_to=%q channel=%q, not %q / %q", openReplyTo, openChannel, senderAddress, receiverAddress), evidence)
	case openOrder != bigOrderText:
		r.fail(replyCheck, fmt.Sprintf("the opened 64-bit integer is %q, not %q", openOrder, bigOrderText), evidence)
	case replyErr != nil || replyDecodeErr != nil || replyAdmission.ID == "":
		r.fail(replyCheck, "the reply to the sender's default address failed: "+evidence["reply_errors"].(string), evidence)
	case replyAdmission.ReplyTo != receiverAddress || replyAdmission.Channel != senderAddress:
		r.fail(replyCheck, fmt.Sprintf("the reply admission is channel=%q reply_to=%q, not %q / %q",
			replyAdmission.Channel, replyAdmission.ReplyTo, senderAddress, receiverAddress), evidence)
	case !replyDelivered:
		r.fail(replyCheck, "the sender's Inbox never listed the reply: "+replyProbe, evidence)
	case evidence["parameter_probe_errors"].(string) != "":
		r.fail(replyCheck, "an address-parameter probe failed at the transport: "+evidence["parameter_probe_errors"].(string), evidence)
	case replyToStatus < 400:
		r.fail(replyCheck, fmt.Sprintf("amg_send accepted a reply_to argument (HTTP %d)", replyToStatus), evidence)
	case correlationStatus < 400:
		r.fail(replyCheck, fmt.Sprintf("amg_send accepted a correlation_id argument (HTTP %d)", correlationStatus), evidence)
	default:
		r.pass(replyCheck, fmt.Sprintf("session.%s and session.%s exchanged messages without a token: the admission stamped reply_to=%s, amg_open returned the same reply address and the exact 64-bit integer %s, and the reply reached the sender while reply_to/correlation_id arguments were refused",
			sender, receiver, senderAddress, bigOrderText), evidence)
	}

	// ---- the rules behind the addresses, and the refused lifecycle ---------
	subs, subsErr := e.toolSubscriptions(receiver)
	addresses := []string{}
	for _, sub := range subs {
		if sub.App == "inbox" && sub.Mode == modeInSession && sub.Enabled {
			addresses = append(addresses, sub.Channel)
		}
	}
	newSessionStatus, newSessionBody, newSessionErr := e.toolAuthorized(receiver, "amg_subscribe", map[string]any{
		subscribeAppArg:     "inbox",
		subscribeModeArg:    modeNewSession,
		subscribeFiltersArg: []any{eqCondition("data.inbox_id", receiverAddress)},
		subscribeNotifyArg:  false,
		subscribeSetupArg:   setupArg("smoke-default-address-runtime", "omp", e.workspace, "smoke default address probe"),
	}, "")
	ruleEvidence := map[string]any{
		"receiver":               receiver,
		"receiver_address":       receiverAddress,
		"receiver_agent_address": receiverAgentAddress,
		"addresses":              addresses,
		"subscriptions_error":    errText(subsErr),
		"new_session_status":     newSessionStatus,
		"new_session_error":      errorText(newSessionBody),
		"probe_error":            errText(newSessionErr),
	}
	switch {
	case subsErr != nil:
		r.fail(ruleCheck, "reading the receiver's subscriptions failed: "+subsErr.Error(), ruleEvidence)
	case !containsString(addresses, receiverAddress) || !containsString(addresses, receiverAgentAddress):
		r.fail(ruleCheck, fmt.Sprintf("registration did not create both default rules (%v)", addresses), ruleEvidence)
	case newSessionErr != nil:
		r.fail(ruleCheck, "the new-session probe failed at the transport: "+newSessionErr.Error(), ruleEvidence)
	case newSessionStatus < 400:
		r.fail(ruleCheck, fmt.Sprintf("amg_subscribe accepted a new-session rule on the default address (HTTP %d)", newSessionStatus), ruleEvidence)
	case !strings.Contains(errorText(newSessionBody), modeNewSession):
		r.fail(ruleCheck, "the new-session attempt was refused without naming the unsupported mode: "+errorText(newSessionBody), ruleEvidence)
	default:
		r.pass(ruleCheck, fmt.Sprintf("registration created the visible rules %s and %s, and a new-session rule on the default address was refused (HTTP %d)",
			receiverAddress, receiverAgentAddress, newSessionStatus), ruleEvidence)
	}
}

// smokeAskChannelSchema is the event schema of the local ask channel used by
// the ask scenario. The App declares ask capability on its own answer type, so
// the gateway compiles exactly one answer event shape for it.
const smokeAskChannelSchema = `{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "title": "AskChannelEvent",
  "type": "object",
  "properties": {
    "type": {"type": "string", "enum": ["askchannel.answer"]},
    "correlation_id": {"type": "string"},
    "data": {
      "type": "object",
      "properties": {
        "answer": {"type": "string"},
        "sequence": {"type": "integer"},
        "foreign": {"type": "boolean"}
      }
    }
  }
}`

// wireAskState mirrors the read-only question state amg_ask returns.
type wireAskState struct {
	ID             string     `json:"id"`
	CorrelationID  string     `json:"correlation_id"`
	App            string     `json:"app"`
	Target         string     `json:"target"`
	Question       string     `json:"question"`
	Status         string     `json:"status"`
	MessageID      string     `json:"message_id"`
	SentAt         *time.Time `json:"sent_at"`
	SubscriptionID string     `json:"subscription_id"`
	AnswerEventID  string     `json:"answer_event_id"`
	CreatedAt      time.Time  `json:"created_at"`
	ResolvedAt     *time.Time `json:"resolved_at"`
}

// askedFiles counts the questions the channel process recorded on disk, which
// is how this run proves a question was or was not sent again.
func (e *env) askedFiles(dir string) int {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0
	}
	count := 0
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasPrefix(name, "asked_") && strings.HasSuffix(name, ".json") {
			count++
		}
	}
	return count
}

// installAskChannel builds the local channel App, installs it, and returns the
// control directory its fake platform transport records into.
func (e *env) installAskChannel(r *runner) (string, error) {
	bin := filepath.Join(e.root, "askchannel")
	build := exec.Command("go", "build", "-o", bin, "./internal/plugin/testdata/askchannel")
	build.Dir = e.repo
	if out, err := build.CombinedOutput(); err != nil {
		return "", fmt.Errorf("build the ask channel: %w (%s)", err, strings.TrimSpace(string(out)))
	}
	ctl := filepath.Join(e.root, "ask-control")
	if err := os.MkdirAll(ctl, 0o755); err != nil {
		return "", fmt.Errorf("create the ask control dir: %w", err)
	}
	pluginDir := filepath.Join(e.root, "ask-plugin")
	if err := os.MkdirAll(pluginDir, 0o755); err != nil {
		return "", fmt.Errorf("create the ask plugin dir: %w", err)
	}
	manifest := fmt.Sprintf(`{
  "id": "askchannel",
  "name": "Ask Channel",
  "version": "1.0.0",
  "protocol_version": 1,
  "command": %q,
  "env": {"ASKCHANNEL_DIR": %q},
  "apps": [{
    "id": "askchannel",
    "name": "Ask Channel",
    "schema": %s,
    "delivery": {"modes": ["in-session"], "default_mode": "in-session"},
    "ask": {"answer_type": "askchannel.answer"}
  }]
}`, bin, ctl, smokeAskChannelSchema)
	if err := os.WriteFile(filepath.Join(pluginDir, "plugin.json"), []byte(manifest), 0o644); err != nil {
		return "", fmt.Errorf("write the ask plugin manifest: %w", err)
	}
	if err := e.pluginInstall(pluginDir); err != nil {
		return "", fmt.Errorf("install the ask channel plugin: %w", err)
	}
	return ctl, nil
}

// checkChannelAsk drives the channel App question path through the public
// gateway: a real child process receives the question, answers through its own
// event, and every refusal and unknown outcome is observed from outside.
func (r *runner) checkChannelAsk(e *env) {
	if !r.group("channel.ask") {
		return
	}
	const (
		chainCheck   = "ask.answer_chain_wait_open"
		replayCheck  = "ask.operation_replay_and_conflict"
		refusalCheck = "ask.refusal_cleans_up"
		expiredCheck = "ask.expired_readable_fact"
		unknownCheck = "ask.unknown_outcome_never_resent"
	)
	if _, err := exec.LookPath("go"); err != nil {
		for _, name := range []string{chainCheck, replayCheck, refusalCheck, expiredCheck, unknownCheck} {
			r.failPrereq(name, "the go toolchain is required to build the local ask channel", "go must be on PATH", nil)
		}
		return
	}
	ctl, err := e.installAskChannel(r)
	if err != nil {
		for _, name := range []string{chainCheck, replayCheck, refusalCheck, expiredCheck, unknownCheck} {
			r.failPrereq(name, err.Error(), "the repository must ship internal/plugin/testdata/askchannel", nil)
		}
		return
	}
	callerA, callerB, callerD, callerC := "smoke-sess-ask-a", "smoke-sess-ask-b", "smoke-sess-ask-d", "smoke-sess-ask-c"
	evidence := map[string]any{
		"channel":        "askchannel",
		"control_dir":    ctl,
		"caller_session": callerA,
	}
	for _, id := range []string{callerA, callerB, callerD, callerC} {
		if _, err := e.registerSession(id, "Smoke ask caller "+id); err != nil {
			for _, name := range []string{chainCheck, replayCheck, refusalCheck, expiredCheck, unknownCheck} {
				r.failPrereq(name, fmt.Sprintf("register %s: %v", id, err), "the gateway must accept session registrations", nil)
			}
			return
		}
	}

	ask := func(session, op string, args map[string]any) (wireAskState, int, string, error) {
		status, raw, err := e.toolWithHeaders(session, "amg_ask", args, opHeader(op))
		var state wireAskState
		if err == nil {
			if decErr := json.Unmarshal(raw, &state); decErr != nil {
				return state, status, "", fmt.Errorf("decode amg_ask result: %w (%s)", decErr, string(raw))
			}
		}
		return state, status, string(raw), err
	}

	// ---- the happy chain: ask, wait, open, read back -----------------------
	state, _, rawState, chainErr := ask(callerA, "", map[string]any{
		"app":      "askchannel",
		"target":   "answer",
		"question": "Smoke: should the release ship?",
		"options": []map[string]string{
			{"id": "yes", "label": "Yes"},
			{"id": "no", "label": "No"},
		},
	})
	evidence["ask_result"] = tail(rawState, 800)
	evidence["ask_state"] = state
	evidence["asked_after_link"] = e.askedFiles(ctl)

	waitCh := make(chan struct {
		notif wireNotification
		err   error
	}, 1)
	go func() {
		raw, err := e.tool(callerA, "amg_wait", map[string]any{"timeout_ms": 15000})
		var notif wireNotification
		if err == nil {
			err = json.Unmarshal(raw, &notif)
		}
		waitCh <- struct {
			notif wireNotification
			err   error
		}{notif: notif, err: err}
	}()
	time.Sleep(300 * time.Millisecond)
	answerSignal := filepath.Join(ctl, "go_1")
	signalErr := os.WriteFile(answerSignal, []byte("go"), 0o644)
	var waited wireNotification
	var waitErr error
	select {
	case out := <-waitCh:
		waited, waitErr = out.notif, out.err
	case <-time.After(25 * time.Second):
		waitErr = errors.New("amg_wait did not return within 25s")
	}
	var opened wireOpen
	var openErr error
	if waitErr == nil && waited.EventID != "" {
		if raw, err := e.tool(callerA, "amg_open", map[string]any{"event_id": waited.EventID}); err != nil {
			openErr = err
		} else if err := json.Unmarshal(raw, &opened); err != nil {
			openErr = fmt.Errorf("decode amg_open: %w", err)
		}
	}
	answered, _, rawAnswered, answeredErr := ask(callerA, "", map[string]any{"ask_id": state.ID})
	evidence["wait_notification"] = waited
	evidence["wait_error"] = errText(waitErr)
	evidence["answered_state"] = rawAnswered
	evidence["answered_status"] = answered.Status
	evidence["answered_event"] = answered.AnswerEventID
	evidence["answer_signal_error"] = errText(signalErr)
	evidence["open_error"] = errText(openErr)
	evidence["open_mentions_correlation"] = opened.Content != "" && strings.Contains(opened.Content, state.CorrelationID)

	switch {
	case chainErr != nil:
		r.fail(chainCheck, "amg_ask failed: "+chainErr.Error(), evidence)
	case state.Status != "sent" || state.MessageID == "":
		r.fail(chainCheck, fmt.Sprintf("expected a sent question with a platform message id, got status=%q message_id=%q", state.Status, state.MessageID), evidence)
	case state.CorrelationID == "" || state.SubscriptionID == "":
		r.fail(chainCheck, "the question is missing its correlation id or forced subscription", evidence)
	case e.askedFiles(ctl) != 1:
		r.fail(chainCheck, fmt.Sprintf("the channel process recorded %d questions, expected exactly 1", e.askedFiles(ctl)), evidence)
	case waitErr != nil:
		r.fail(chainCheck, "amg_wait never returned the answer notification: "+waitErr.Error(), evidence)
	case waited.AppID != "askchannel":
		r.fail(chainCheck, fmt.Sprintf("the notification belongs to %q, not the asking channel", waited.AppID), evidence)
	case openErr != nil:
		r.fail(chainCheck, "amg_open on the answer event failed: "+openErr.Error(), evidence)
	case !strings.Contains(opened.Content, state.CorrelationID):
		r.fail(chainCheck, "the opened answer event does not carry the question correlation id", evidence)
	case answeredErr != nil || answered.Status != "answered" || answered.AnswerEventID != waited.EventID:
		r.fail(chainCheck, fmt.Sprintf("the question did not settle as answered to the notification event: status=%q answer_event=%q (err %v)", answered.Status, answered.AnswerEventID, answeredErr), evidence)
	default:
		r.pass(chainCheck, fmt.Sprintf("the child channel process received the question, returned platform message %s, and its own answer event %s reached amg_wait and amg_open before the question settled to answered", state.MessageID, waited.EventID), evidence)
	}

	// ---- operation identity: replay returns the original, a different body conflicts
	const replayOp = "smoke-ask-replay"
	replayArgs := map[string]any{"app": "askchannel", "target": "silent", "question": "Smoke replay question"}
	first, _, rawFirst, firstErr := ask(callerA, replayOp, replayArgs)
	afterFirst := e.askedFiles(ctl)
	second, _, _, secondErr := ask(callerA, replayOp, replayArgs)
	afterReplay := e.askedFiles(ctl)
	conflictStatus, conflictRaw, conflictErr := e.toolWithHeaders(callerA, "amg_ask", map[string]any{
		"app": "askchannel", "target": "silent", "question": "A different question body",
	}, opHeader(replayOp))
	pendingStatus, pendingRaw, pendingErr := e.toolWithHeaders(callerA, "amg_ask", map[string]any{
		"app": "askchannel", "target": "silent", "question": "A second outstanding question",
	}, nil)
	replayEvidence := map[string]any{
		"first_state":        rawFirst,
		"first_error":        errText(firstErr),
		"second_state":       second,
		"second_error":       errText(secondErr),
		"asked_after_first":  afterFirst,
		"asked_after_replay": afterReplay,
		"conflict_status":    conflictStatus,
		"conflict_body":      string(conflictRaw),
		"conflict_error":     errText(conflictErr),
		"pending_status":     pendingStatus,
		"pending_body":       string(pendingRaw),
		"pending_error":      errText(pendingErr),
	}
	switch {
	case firstErr != nil:
		r.fail(replayCheck, "the first operation-identified ask failed: "+firstErr.Error(), replayEvidence)
	case secondErr != nil:
		r.fail(replayCheck, "the replay of the same operation failed: "+secondErr.Error(), replayEvidence)
	case second.ID != first.ID || second.CorrelationID != first.CorrelationID:
		r.fail(replayCheck, "the replay created a different question", replayEvidence)
	case afterFirst != 2 || afterReplay != 2:
		r.fail(replayCheck, fmt.Sprintf("the replay reached the channel again (%d then %d questions)", afterFirst, afterReplay), replayEvidence)
	case conflictErr == nil && conflictStatus < 400:
		r.fail(replayCheck, fmt.Sprintf("the same operation with a different question was accepted (HTTP %d)", conflictStatus), replayEvidence)
	case !strings.Contains(errText(conflictErr), "conflict"):
		r.fail(replayCheck, "the conflicting replay was refused without naming the conflict: "+errText(conflictErr), replayEvidence)
	case pendingErr == nil && pendingStatus < 400:
		r.fail(replayCheck, fmt.Sprintf("a second outstanding question was accepted (HTTP %d)", pendingStatus), replayEvidence)
	default:
		r.pass(replayCheck, fmt.Sprintf("the same operation returned the original question %s without a second send, a different body on that operation was refused as a conflict, and a second outstanding question was refused", first.ID), replayEvidence)
	}

	// ---- definitive refusal: the channel answered, nothing may be left behind
	refuseCountBefore := e.askedFiles(ctl)
	_, refuseStatus, refuseRaw, refuseErr := ask(callerB, "", map[string]any{
		"app": "askchannel", "target": "refuse", "question": "Smoke refuse question",
	})
	afterRefuse := e.askedFiles(ctl)
	cleanupState, cleanupStatus, cleanupRaw, cleanupErr := ask(callerB, "", map[string]any{
		"app": "askchannel", "target": "silent", "question": "Smoke cleanup probe",
	})
	refusalEvidence := map[string]any{
		"refusal_status":      refuseStatus,
		"refusal_body":        refuseRaw,
		"refusal_error":       errText(refuseErr),
		"asked_before":        refuseCountBefore,
		"asked_after_refusal": afterRefuse,
		"cleanup_state":       cleanupState,
		"cleanup_status":      cleanupStatus,
		"cleanup_body":        cleanupRaw,
		"cleanup_error":       errText(cleanupErr),
	}
	switch {
	case refuseErr == nil || refuseStatus < 400:
		r.fail(refusalCheck, "a definitive channel refusal was reported as success", refusalEvidence)
	case !strings.Contains(errText(refuseErr), "refused"):
		r.fail(refusalCheck, "the refusal did not carry the channel's own error text: "+errText(refuseErr), refusalEvidence)
	case afterRefuse != refuseCountBefore+1:
		r.fail(refusalCheck, fmt.Sprintf("the refused question was sent %d times", afterRefuse-refuseCountBefore), refusalEvidence)
	case cleanupErr != nil || cleanupState.Status != "sent":
		r.fail(refusalCheck, "a question after the refusal was blocked or failed: "+errText(cleanupErr), refusalEvidence)
	default:
		r.pass(refusalCheck, fmt.Sprintf("the channel's definitive refusal surfaced as HTTP %d with its own text and removed the question, its subscription and its schedule: the next question went out as %s", refuseStatus, cleanupState.ID), refusalEvidence)
	}

	// ---- deadline: the question expires into a readable fact ----------------
	deadline := time.Now().UTC().Add(3 * time.Second)
	expiring, _, rawExpiring, expiringErr := ask(callerD, "", map[string]any{
		"app":      "askchannel",
		"target":   "silent",
		"question": "Smoke deadline question",
		"deadline": deadline.Format(time.RFC3339Nano),
	})
	var expiredState wireAskState
	expiredProbe := "no read"
	if expiringErr == nil {
		pollUntilDeadline := time.Now().Add(25 * time.Second)
		for time.Now().Before(pollUntilDeadline) {
			raw, err := e.tool(callerD, "amg_ask", map[string]any{"ask_id": expiring.ID})
			if err != nil {
				expiredProbe = "read: " + err.Error()
				break
			}
			if err := json.Unmarshal(raw, &expiredState); err != nil {
				expiredProbe = "decode: " + err.Error()
				break
			}
			if expiredState.Status == "expired" {
				expiredProbe = "expired"
				break
			}
			time.Sleep(250 * time.Millisecond)
		}
	}
	expiredEvidence := map[string]any{
		"scheduled_state":  rawExpiring,
		"schedule_error":   errText(expiringErr),
		"scheduled_status": expiring.Status,
		"expired_state":    expiredState,
		"expired_probe":    expiredProbe,
	}
	switch {
	case expiringErr != nil:
		r.fail(expiredCheck, "amg_ask with a deadline failed: "+expiringErr.Error(), expiredEvidence)
	case expiring.Status != "sent":
		r.fail(expiredCheck, fmt.Sprintf("expected the question to be sent before its deadline, got %q", expiring.Status), expiredEvidence)
	case expiredState.Status != "expired":
		r.fail(expiredCheck, "the question never became readable as expired: "+expiredProbe, expiredEvidence)
	case expiredState.ResolvedAt == nil:
		r.fail(expiredCheck, "the expired question carries no resolved_at", expiredEvidence)
	default:
		r.pass(expiredCheck, fmt.Sprintf("the question sent at %s expired into a readable fact at its deadline (%s)", expiring.ID, expiredState.ResolvedAt.Format(time.RFC3339)), expiredEvidence)
	}

	// ---- unknown outcome: read-then-silent channel, never re-sent -----------
	unknownCountBefore := e.askedFiles(ctl)
	const dieOp = "smoke-ask-die"
	unknownState, unknownStatus, unknownRaw, unknownErr := ask(callerC, dieOp, map[string]any{
		"app": "askchannel", "target": "die", "question": "Smoke unknown question",
	})
	afterDie := e.askedFiles(ctl)
	replayUnknown, _, _, replayUnknownErr := ask(callerC, dieOp, map[string]any{
		"app": "askchannel", "target": "die", "question": "Smoke unknown question",
	})
	afterUnknownReplay := e.askedFiles(ctl)
	unknownEvidence := map[string]any{
		"status":             unknownStatus,
		"body":               unknownRaw,
		"error":              errText(unknownErr),
		"asked_before":       unknownCountBefore,
		"asked_after_die":    afterDie,
		"replay_state":       replayUnknown,
		"replay_error":       errText(replayUnknownErr),
		"asked_after_replay": afterUnknownReplay,
	}
	switch {
	case unknownErr != nil:
		r.fail(unknownCheck, "a channel that died mid-request did not produce a state: "+unknownErr.Error(), unknownEvidence)
	case unknownState.Status != "unknown":
		r.fail(unknownCheck, fmt.Sprintf("expected unknown after the channel died mid-send, got %q", unknownState.Status), unknownEvidence)
	case unknownState.MessageID != "":
		r.fail(unknownCheck, fmt.Sprintf("an unknown outcome claimed platform message id %q", unknownState.MessageID), unknownEvidence)
	case afterDie != unknownCountBefore+1:
		r.fail(unknownCheck, fmt.Sprintf("the unknown question was sent %d times", afterDie-unknownCountBefore), unknownEvidence)
	case replayUnknownErr != nil || replayUnknown.ID != unknownState.ID:
		r.fail(unknownCheck, "replaying the unknown operation did not return the original question: "+errText(replayUnknownErr), unknownEvidence)
	case afterUnknownReplay != afterDie:
		r.fail(unknownCheck, "the unknown question was re-sent on replay", unknownEvidence)
	default:
		r.pass(unknownCheck, fmt.Sprintf("a channel that died mid-send produced the durable unknown question %s with no message id, and the replay returned it without a second send", unknownState.ID), unknownEvidence)
	}
}

// opHeader spells the transport operation identity one tool call carries.
func opHeader(op string) map[string]string {
	if op == "" {
		return nil
	}
	return map[string]string{"Idempotency-Key": op}
}

// ---------------------------------------------------------------------------
// driver
// ---------------------------------------------------------------------------

func (r *runner) run(cfg config) (report, error) {
	if err := validateScenario(cfg.scenario); err != nil {
		return r.buildReport(cfg, nil), err
	}
	repo, err := filepath.Abs(cfg.repo)
	if err != nil {
		return report{}, err
	}
	bin, err := filepath.Abs(cfg.gatewayBin)
	if err != nil {
		return report{}, err
	}
	cfg.repo = repo
	cfg.gatewayBin = bin

	if _, statErr := os.Stat(bin); statErr != nil {
		r.failPrereq("serve.binary", fmt.Sprintf("gateway binary %s is not usable: %v", bin, statErr),
			"run `make build` (or `make check`) to produce bin/amg", nil)
		return r.buildReport(cfg, nil), errors.New("gateway binary missing")
	}

	e := &env{cfg: cfg, bin: bin, repo: repo}
	root, err := os.MkdirTemp("", "amg-smoke-")
	if err != nil {
		return report{}, fmt.Errorf("create temporary directory: %w", err)
	}
	e.root = root
	e.dataDir = filepath.Join(root, "data")
	e.workspace = filepath.Join(root, "workspace")
	e.ompWS = filepath.Join(root, "omp-workspace")
	e.ompWS2 = filepath.Join(root, "omp-workspace-tool")
	for _, dir := range []string{e.dataDir, e.workspace, e.ompWS, e.ompWS2} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			_ = os.RemoveAll(root)
			return report{}, err
		}
	}
	e.webDir = filepath.Join(repo, "web")
	e.extPath = filepath.Join(repo, "extensions", "omp", "index.ts")
	e.sentryDir = filepath.Join(repo, "examples", "plugins", "sentry_app")
	e.slackDir = filepath.Join(repo, "examples", "plugins", "slack_forwarder")
	e.evidenceDir = cfg.evidenceDir
	if e.evidenceDir == "" {
		e.evidenceDir = filepath.Join(repo, ".amg", "logs")
	}
	if err := os.MkdirAll(e.evidenceDir, 0o755); err != nil {
		r.logf("cannot create evidence dir %s: %v", e.evidenceDir, err)
		e.evidenceDir = ""
	}

	sink := &captureSink{}
	capture := httptest.NewServer(http.HandlerFunc(sink.handle))
	e.sink = sink
	e.sinkURL = capture.URL + "/slack/forward"

	defer func() {
		capture.Close()
		if e.gw != nil {
			e.gw.stop()
		}
		if cfg.keep {
			r.logf("kept temporary directory %s", root)
			return
		}
		if err := os.RemoveAll(root); err != nil {
			r.logf("temporary directory cleanup: %v", err)
		}
	}()

	serverEnv := append([]string{}, os.Environ()...)
	for _, name := range forwardEndpointEnvNames(e.slackDir) {
		serverEnv = append(serverEnv, name+"="+e.sinkURL)
	}

	// The selected Runtime provider is a plugin started by the gateway, so the
	// per-run session scope, journal path and repository OMP extension travel
	// through the gateway environment. Variables the provider manifest declares
	// stay authoritative: the run never overrides an operator-supplied session,
	// journal or extension, and it reports which values came from the manifest
	// instead of claiming its generated session name took effect. Nothing starts
	// or falls back to a native server here.
	runtimeDir := preferredRuntimePluginDir(repo, cfg.runtime.pluginDir, cfg.runtime.id)
	manifestEnv := map[string]string{}
	if manifest, err := readPluginManifest(runtimeDir); err == nil {
		manifestEnv = manifest.Env
	} else if runtimeDir != "" {
		r.logf("provider manifest is unreadable (%v); no manifest environment is honored", err)
	}
	runtimeSession := runtimeSessionName(root)
	sessionSource := "smoke-generated"
	// The provider names its own session variable; the run honors the first one
	// the provider's sources declare. A manifest value or an exported variable is
	// authoritative and is never overridden here.
	for _, name := range providerSessionEnvNames(runtimeDir) {
		if value := strings.TrimSpace(manifestEnv[name]); value != "" {
			runtimeSession, sessionSource = value, "provider-manifest"
			break
		}
		if value := strings.TrimSpace(os.Getenv(name)); value != "" {
			runtimeSession, sessionSource = value, "ambient-environment"
			break
		}
	}
	journalBase := e.evidenceDir
	if journalBase == "" {
		journalBase = root
	}
	providerEnv := runtimeProviderEnv(runtimeDir, journalBase, filepath.Join(repo, "extensions", "omp", "index.ts"), runtimeSession, manifestEnv)
	providerEnvKeys := make([]string, 0, len(providerEnv))
	for key := range providerEnv {
		providerEnvKeys = append(providerEnvKeys, key)
	}
	sort.Strings(providerEnvKeys)
	manifestEnvKeys := make([]string, 0, len(manifestEnv))
	for key := range manifestEnv {
		manifestEnvKeys = append(manifestEnvKeys, key)
	}
	sort.Strings(manifestEnvKeys)
	for _, key := range providerEnvKeys {
		serverEnv = append(serverEnv, key+"="+providerEnv[key])
	}

	gw, gwErr := startGateway(r, gwParams{
		bin:       bin,
		dir:       repo,
		dataDir:   e.dataDir,
		listen:    "127.0.0.1:0",
		retention: 30 * 24 * time.Hour,
		webDir:    e.webDir,
		env:       serverEnv,
	})
	if gwErr != nil {
		r.failPrereq("serve.startup", gwErr.Error(),
			"`amg serve` must start a temporary data dir on a dynamic port and answer /health", nil)
		rep := r.buildReport(cfg, e)
		r.writeEvidence(e, rep)
		return rep, errors.New("gateway did not start")
	}
	e.gw = gw
	r.pass("serve.startup", fmt.Sprintf("health ok at %s", gw.url), map[string]any{
		"url":                       gw.url,
		"data_dir":                  e.dataDir,
		"pid":                       gw.cmd.Process.Pid,
		"retention":                 "720h0m0s",
		"web_dir":                   e.webDir,
		"runtime":                   cfg.runtime.pluginDir,
		"runtime_plugin_dir":        runtimeDir,
		"runtime_session":           runtimeSession,
		"runtime_session_source":    sessionSource,
		"runtime_env_injected":      providerEnvKeys,
		"runtime_env_from_manifest": manifestEnvKeys,
		"capture_url":               e.sinkURL,
	})

	e.runtime = runtimeTarget{
		wantID:        cfg.runtime.id,
		pluginDir:     runtimeDir,
		harness:       cfg.runtime.harness,
		evidenceDir:   cfg.runtime.evidenceDir,
		session:       runtimeSession,
		sessionSource: sessionSource,
		manifestEnv:   manifestEnv,
	}
	r.checkEnvironment(e)
	r.checkRuntimeTarget(e)
	r.storeWebhookSecrets(e)

	f := &fixture{}
	r.checkCLI(e, f)
	r.checkSessions(e, f)
	r.checkCatalogAndSchema(e, f)
	r.checkSubscriptions(e, f)
	r.checkWebhookIngest(e, f)
	r.checkIsolation(e, f)
	r.checkDetailAndOpen(e, f)
	r.checkTemplateAndPrecision(e, f)
	r.checkNotificationReplacement(e, f)
	r.checkClearSeparation(e, f)
	r.checkMessaging(e, f)
	r.checkSessionLifecycle(e, f)
	r.checkDedup(e, f)
	r.checkSSE(e)
	r.checkMCP(e, f)
	r.checkPlugins(e, f)
	r.checkCatalogRefresh(e, f)
	r.checkInbox(e)
	r.checkDefaultInboxAddresses(e)
	r.checkChannelAsk(e)
	r.checkUnifiedSubscriptions(e, f)
	r.checkTriggerFailure(e, f)
	r.checkDurableNewSessionLaunch(e, f)
	r.checkToolNewSessionLifecycle(e, f)
	r.checkHistoricalArchive(e)
	r.checkConfigSubscriptions(e, f)
	r.checkRetention(e)

	rep := r.buildReport(cfg, e)
	r.writeEvidence(e, rep)
	return rep, nil
}

// checkEnvironment records the exact prerequisites that the later checks depend
// on. It never hides a missing prerequisite: the dependent check fails and
// names it.
func (r *runner) checkEnvironment(e *env) {
	if !r.group("env.inventory") {
		return
	}
	evidence := map[string]any{}
	ompPath, ompErr := exec.LookPath("omp")
	goPath, goErr := exec.LookPath("go")
	evidence["omp"] = ompPath
	evidence["go"] = goPath
	// The omp CLI is a prerequisite of the Runtime provider that hosts the
	// harness, not of the gateway: the gateway never starts a harness process.
	evidence["runtime_plugin"] = e.runtime.pluginDir
	evidence["runtime_candidates"] = runtimeDeclaringPluginDirs(e.repo)
	missing := []string{}
	if ompErr != nil {
		evidence["omp_missing"] = "no omp CLI on PATH; a Runtime provider that hosts OMP needs it"
		evidence["omp_error"] = ompErr.Error()
	}
	if goErr != nil {
		missing = append(missing, "go toolchain (example plugins run via `go run`)")
		evidence["go_error"] = goErr.Error()
	}
	for label, path := range map[string]string{
		"extension":     e.extPath,
		"web_dir":       e.webDir,
		"sentry_plugin": e.sentryDir,
		"slack_plugin":  e.slackDir,
	} {
		if _, err := os.Stat(path); err != nil {
			missing = append(missing, fmt.Sprintf("%s at %s", label, path))
			evidence[label+"_error"] = err.Error()
		}
	}
	sort.Strings(missing)
	evidence["gateway_version"] = ""
	if out, err := exec.Command(e.bin, "help").CombinedOutput(); err == nil {
		evidence["gateway_help"] = strings.TrimSpace(string(out))
	}
	if len(missing) > 0 {
		evidence["missing"] = missing
	}
	r.pass("env.inventory", "recorded the harness, toolchain and repository asset prerequisites", evidence)
}

// ---------------------------------------------------------------------------
// CLI surface
// ---------------------------------------------------------------------------

func (r *runner) checkCLI(e *env, f *fixture) {
	if !r.group("cli.transport") {
		return
	}
	evidence := map[string]any{}

	register := map[string]any{
		"id":        "smoke-cli-session",
		"kind":      "session",
		"title":     "Smoke CLI Session",
		"harness":   "omp",
		"workspace": e.workspace,
		"status":    "active",
		"connected": true,
	}
	raw, err := json.Marshal(register)
	if err != nil {
		r.fail("cli.session_register_end", "marshal session: "+err.Error(), nil)
		return
	}
	out, err := e.cli("session", "register", "--url", e.gw.url, "--json", string(raw))
	if err != nil {
		r.fail("cli.session_register_end", "cli session register: "+err.Error(), nil)
		return
	}
	evidence["register_output"] = strings.TrimSpace(string(out))
	if _, err := e.cli("session", "end", "smoke-cli-session", "--url", e.gw.url); err != nil {
		r.fail("cli.session_register_end", "cli session end: "+err.Error(), evidence)
		return
	}
	subs, err := e.uiSubscribers()
	if err != nil {
		r.fail("cli.session_register_end", "read subscribers: "+err.Error(), evidence)
		return
	}
	ended := false
	for _, sub := range subs {
		if sub.ID == "smoke-cli-session" && sub.Status == "ended" {
			ended = true
		}
	}
	if !ended {
		r.fail("cli.session_register_end", "session registered through the CLI is not ended after `amg session end`", evidence)
		return
	}
	r.pass("cli.session_register_end", "amg session register/end created and ended smoke-cli-session", evidence)

	agentSettings := map[string]any{
		"title":    "Smoke CLI Agent",
		"settings": map[string]any{"harness": "omp", "workspace": e.workspace, "args": []string{}},
	}
	raw, err = json.Marshal(agentSettings)
	if err != nil {
		r.fail("cli.agent_set", "marshal agent: "+err.Error(), nil)
		return
	}
	if _, err := e.cli("agent", "set", "smoke-cli-agent", "--url", e.gw.url, "--json", string(raw)); err != nil {
		r.fail("cli.agent_set", "cli agent set: "+err.Error(), nil)
		return
	}
	subs, err = e.uiSubscribers()
	if err != nil {
		r.fail("cli.agent_set", "read subscribers: "+err.Error(), nil)
		return
	}
	foundAgent := false
	for _, sub := range subs {
		if sub.ID == "smoke-cli-agent" && sub.Kind == "agent" {
			foundAgent = true
		}
	}
	if !foundAgent {
		r.fail("cli.agent_set", "amg agent set did not register an agent subscriber", nil)
		return
	}
	r.pass("cli.agent_set", "amg agent set registered smoke-cli-agent with harness/workspace/args", map[string]any{"subscribers": len(subs)})

	// The unified management route replaces `rule put/delete` with
	// `subscription put/delete` for the same durable rows, and every newly
	// created new-session snapshot names the Runtime target.
	if e.runtime.id == "" {
		r.unconfirmed("cli.subscription_put_delete", runtimePrereqReason)
		return
	}
	subscriptionBody := durableNewSessionBody("smoke-cli-agent", "github",
		[]any{eqCondition("type", "push")}, false, false, e.runtime.id, e.runtime.harness, e.ompWS, "cli subscription smoke check")
	raw, err = json.Marshal(subscriptionBody)
	if err != nil {
		r.fail("cli.subscription_put_delete", "marshal subscription: "+err.Error(), nil)
		return
	}
	if _, err := e.cli("subscription", "put", "smoke-cli-subscription", "--url", e.gw.url, "--json", string(raw)); err != nil {
		r.fail("cli.subscription_put_delete", "cli subscription put: "+err.Error(), nil)
		return
	}
	stored, found, err := e.subscriptionByID("smoke-cli-subscription")
	evidence = map[string]any{"stored": stored, "found": found}
	if err != nil {
		r.fail("cli.subscription_put_delete", "read subscriptions: "+err.Error(), evidence)
		return
	}
	switch {
	case !found:
		r.fail("cli.subscription_put_delete",
			"amg subscription put did not make the durable row visible on GET /api/v1/subscriptions", evidence)
		return
	case stored.Mode != modeNewSession || stored.App != "github" || stored.OwnerID != "smoke-cli-agent":
		r.fail("cli.subscription_put_delete",
			fmt.Sprintf("stored row is mode=%q app=%q owner=%q", stored.Mode, stored.App, stored.OwnerID), evidence)
		return
	case stored.Enabled:
		r.fail("cli.subscription_put_delete", "amg subscription put ignored enabled=false", evidence)
		return
	case stored.NewSessionSetup == nil || stored.NewSessionSetup.Harness != "omp" ||
		stored.NewSessionSetup.Workspace != e.ompWS || stored.NewSessionSetup.Instruction == "":
		r.fail("cli.subscription_put_delete", "the durable row did not keep its new-session setup snapshot", evidence)
		return
	}
	// The retired management route must be gone: the unified route is the only
	// one a local operator can drive.
	legacyStatus, _, legacyErr := e.getJSON("/api/v1/persistent-rules", nil)
	evidence["legacy_route_status"] = legacyStatus
	evidence["legacy_route_error"] = errText(legacyErr)
	if legacyErr != nil || legacyStatus != http.StatusNotFound {
		r.fail("cli.subscription_put_delete",
			fmt.Sprintf("the removed legacy management route must answer 404, got status=%d err=%v", legacyStatus, legacyErr), evidence)
		return
	}
	if _, err := e.cli("subscription", "delete", "smoke-cli-subscription", "--url", e.gw.url); err != nil {
		r.fail("cli.subscription_put_delete", "cli subscription delete: "+err.Error(), nil)
		return
	}
	if _, stillThere, err := e.subscriptionByID("smoke-cli-subscription"); err != nil {
		r.fail("cli.subscription_put_delete", "re-read subscriptions: "+err.Error(), evidence)
		return
	} else if stillThere {
		r.fail("cli.subscription_put_delete", "amg subscription delete left the durable row visible", evidence)
		return
	}
	r.pass("cli.subscription_put_delete",
		"amg subscription put/delete created and removed smoke-cli-subscription through the unified management route", evidence)
}

// ---------------------------------------------------------------------------
// sessions
// ---------------------------------------------------------------------------

func (r *runner) checkSessions(e *env, f *fixture) {
	if !r.group("session.register") {
		return
	}
	evidence := map[string]any{}
	type want struct {
		id    string
		title string
		dest  *string
	}
	targets := []want{
		{"smoke-sess-a", "Smoke Session A", &f.sessA},
		{"smoke-sess-b", "Smoke Session B", &f.sessB},
		{"smoke-sess-c", "Smoke Session C (number precision)", &f.sessC},
		{"smoke-sess-e", "Smoke Session E (number control)", &f.sessE},
		{"smoke-sess-d", "Smoke Session D (template exact match)", &f.sessD},
	}
	registered := []string{}
	for _, target := range targets {
		sub, err := e.registerSession(target.id, target.title)
		if err != nil {
			r.fail("session.register_independent_sessions", fmt.Sprintf("register %s: %v", target.id, err), evidence)
			return
		}
		if sub.Kind != "session" || sub.Status != "active" || !sub.Connected {
			r.fail("session.register_independent_sessions",
				fmt.Sprintf("session %s registered as kind=%q status=%q connected=%v", sub.ID, sub.Kind, sub.Status, sub.Connected), evidence)
			return
		}
		*target.dest = sub.ID
		registered = append(registered, sub.ID)
	}

	subs, err := e.uiSubscribers()
	if err != nil {
		r.fail("session.register_independent_sessions", "read subscribers: "+err.Error(), evidence)
		return
	}
	seen := map[string]bool{}
	for _, sub := range subs {
		for _, id := range registered {
			if sub.ID == id && sub.Kind == "session" && sub.Status == "active" {
				seen[id] = true
			}
		}
	}
	evidence["registered"] = registered
	evidence["subscribers"] = len(subs)
	if len(seen) != len(registered) {
		r.fail("session.register_independent_sessions", fmt.Sprintf("only %d of %d sessions are visible as active sessions", len(seen), len(registered)), evidence)
		return
	}
	for _, id := range registered {
		badges, err := e.uiBadges(id)
		if err != nil {
			r.fail("session.register_independent_sessions", fmt.Sprintf("read badges for %s: %v", id, err), evidence)
			return
		}
		for _, badge := range badges {
			if badge.UnreadCount != 0 {
				r.fail("session.register_independent_sessions",
					fmt.Sprintf("fresh session %s starts with %d unread in app %s", id, badge.UnreadCount, badge.App.ID), evidence)
				return
			}
		}
	}
	r.pass("session.register_independent_sessions",
		fmt.Sprintf("registered %d sessions (%s) and each starts with zero unread badges", len(registered), strings.Join(registered, ", ")), evidence)

	// Registration carries launch_settings and the stable owner. A reconnect
	// must not silently replace either, and the refusal must leave the first
	// registration exactly as it was.
	registrationEvidence := map[string]any{
		"base":                     e.registration(f.sessA, "Smoke Session A", "", "", "", nil, false),
		"launch_settings_conflict": e.registrationWithSettings(f.sessA, "Smoke Session A (conflicting launch settings)", map[string]any{"harness": "pi", "workspace": e.workspace}, ""),
		"owner_replacement":        e.registration(f.sessA, "Smoke Session A (other owner)", "smoke-owner-other", "", "", nil, false),
	}
	conflictStatus, conflictBody, conflictErr := e.registerSessionBody(registrationEvidence["launch_settings_conflict"].(map[string]any))
	ownerStatus, ownerBody, ownerErr := e.registerSessionBody(registrationEvidence["owner_replacement"].(map[string]any))
	registrationEvidence["launch_settings_status"] = conflictStatus
	registrationEvidence["launch_settings_error"] = errorText(conflictBody)
	registrationEvidence["owner_status"] = ownerStatus
	registrationEvidence["owner_error"] = errorText(ownerBody)
	// Repeating the original registration must still be accepted, which proves
	// the refused bodies changed nothing.
	againStatus, againBody, againErr := e.registerSessionBody(registrationEvidence["base"].(map[string]any))
	registrationEvidence["base_replay_status"] = againStatus
	registrationEvidence["base_replay_error"] = errText(againErr)
	registrationEvidence["base_replay_body"] = errorText(againBody)
	var replay wireSubscriber
	if againErr == nil && againStatus < 300 {
		_ = json.Unmarshal(againBody, &replay)
	}
	registrationEvidence["resolved_owner"] = replay.OwnerID
	switch {
	case conflictErr != nil || ownerErr != nil:
		r.fail("session.reregister_conflicts_rejected",
			fmt.Sprintf("a conflicting reconnect failed at the transport level (launch_settings=%v owner=%v)", conflictErr, ownerErr), registrationEvidence)
	case conflictStatus < 300:
		r.fail("session.reregister_conflicts_rejected",
			fmt.Sprintf("a reconnect with conflicting launch_settings was accepted (HTTP %d): %s", conflictStatus, errorText(conflictBody)), registrationEvidence)
	case ownerStatus < 300:
		r.fail("session.reregister_conflicts_rejected",
			fmt.Sprintf("a reconnect that replaces the persisted owner was accepted (HTTP %d): %s", ownerStatus, errorText(ownerBody)), registrationEvidence)
	case againErr != nil || againStatus >= 300 || replay.ID != f.sessA || replay.Status != "active":
		r.fail("session.reregister_conflicts_rejected",
			fmt.Sprintf("the original registration no longer replays cleanly (status=%d err=%v id=%q state=%q)", againStatus, againErr, replay.ID, replay.Status), registrationEvidence)
	default:
		r.pass("session.reregister_conflicts_rejected",
			"a reconnect with conflicting launch_settings or a replacement owner is refused and the persisted registration still replays unchanged", registrationEvidence)
	}
}

// ---------------------------------------------------------------------------
// catalog, schema and templates
// ---------------------------------------------------------------------------

func (r *runner) checkCatalogAndSchema(e *env, f *fixture) {
	if !r.group("catalog.schema") {
		return
	}
	evidence := map[string]any{}
	apps, err := e.uiApps()
	if err != nil {
		r.fail("catalog.declared_apps_and_schemas", "read apps: "+err.Error(), nil)
		return
	}
	byID := map[string]wireApp{}
	for _, app := range apps {
		byID[app.ID] = app
	}
	github, hasGitHub := byID["github"]
	linear, hasLinear := byID["linear"]
	_, hasInbox := byID["inbox"]
	unrecognized, hasUnrecognized := byID["unrecognized"]
	_, hasRetiredAgentMessage := byID["agent_message"]
	_, hasRetiredWebhook := byID["webhook"]
	evidence["apps"] = len(apps)
	if !hasGitHub || !hasLinear || !hasInbox || !hasUnrecognized {
		r.fail("catalog.declared_apps_and_schemas",
			fmt.Sprintf("catalog is missing declared apps: github=%v linear=%v inbox=%v unrecognized=%v", hasGitHub, hasLinear, hasInbox, hasUnrecognized), evidence)
		return
	}
	// The FAC-23 cutover removed the agent_message and webhook Apps: they must not
	// reappear as living catalog entries.
	if hasRetiredAgentMessage || hasRetiredWebhook {
		r.fail("catalog.declared_apps_and_schemas",
			fmt.Sprintf("retired Apps must not be declared: agent_message=%v webhook=%v", hasRetiredAgentMessage, hasRetiredWebhook), evidence)
		return
	}
	var schema map[string]any
	if err := json.Unmarshal(github.Schema, &schema); err != nil {
		r.fail("catalog.declared_apps_and_schemas", "github schema is not JSON: "+err.Error(), evidence)
		return
	}
	dialect, _ := schema["$schema"].(string)
	fieldPaths := []string{}
	for _, field := range github.Fields {
		fieldPaths = append(fieldPaths, field.Path)
	}
	evidence["github_event_types"] = github.EventTypes
	evidence["github_field_paths"] = fieldPaths
	evidence["schema_dialect"] = dialect
	evidence["linear_templates"] = len(linear.Templates)
	evidence["unrecognized_delivery"] = unrecognized.Delivery
	if !strings.Contains(dialect, "2020-12") {
		r.fail("catalog.declared_apps_and_schemas", "github schema does not declare JSON Schema 2020-12: "+dialect, evidence)
		return
	}
	if len(github.EventTypes) == 0 || len(github.Fields) == 0 || len(linear.Templates) == 0 {
		r.fail("catalog.declared_apps_and_schemas", "catalog views derived from the schema are empty", evidence)
		return
	}
	if len(unrecognized.Delivery.Modes) != 1 || unrecognized.Delivery.Modes[0] != "in-session" || unrecognized.Delivery.DefaultNotify {
		r.fail("catalog.declared_apps_and_schemas", fmt.Sprintf("the unrecognized App must declare in-session-only, silent delivery, got %+v", unrecognized.Delivery), evidence)
		return
	}
	r.pass("catalog.declared_apps_and_schemas",
		fmt.Sprintf("github/linear/inbox/unrecognized declare JSON Schema 2020-12 with %d github event types and %d fields; the retired Apps are gone", len(github.EventTypes), len(github.Fields)), evidence)

	// The gateway schema is the single tool-definition source. The subscribe
	// input must declare the unified parameters (including catalog-derived
	// filter values) and must no longer declare the removed legacy ones.
	schemaEntry, schemaText, schemaErr := e.toolSchema("amg_subscribe")
	schemaEvidence := map[string]any{"schema_error": errText(schemaErr), "schema": schemaText}
	properties := map[string]any{}
	required := []string{}
	schemaKey := ""
	if schemaErr == nil {
		// The declared input object may be nested under any of these container
		// keys; the assertion below is about the declared parameters, not the
		// wrapper name, so the first container carrying properties is used.
		for _, key := range []string{"inputSchema", "input_schema", "schema"} {
			schema, ok := schemaEntry[key].(map[string]any)
			if !ok {
				continue
			}
			props, ok := schema["properties"].(map[string]any)
			if !ok {
				continue
			}
			properties = props
			schemaKey = key
			if req, ok := schema["required"].([]any); ok {
				for _, item := range req {
					if name, ok := item.(string); ok {
						required = append(required, name)
					}
				}
			}
			break
		}
	}
	declared := []string{}
	undeclared := []string{}
	for _, name := range []string{subscribeAppArg, subscribeModeArg, subscribeFiltersArg, subscribeNotifyArg, subscribeSetupArg} {
		if _, ok := properties[name]; ok {
			declared = append(declared, name)
		} else {
			undeclared = append(undeclared, name)
		}
	}
	legacy := []string{}
	for _, name := range []string{"app_id", "conditions", "notify"} {
		if _, ok := properties[name]; ok {
			legacy = append(legacy, name)
		}
	}
	appRequired := false
	for _, name := range required {
		if name == subscribeAppArg {
			appRequired = true
		}
	}
	modeEnum := strings.Contains(schemaText, modeInSession) && strings.Contains(schemaText, modeNewSession)
	catalogLiteral := ""
	for _, field := range github.Fields {
		if len(field.Enum) == 0 {
			continue
		}
		var literal any
		if err := json.Unmarshal(field.Enum[0], &literal); err != nil {
			continue
		}
		text := fmt.Sprintf("%v", literal)
		if text == "" {
			continue
		}
		catalogLiteral = text
		if strings.Contains(schemaText, text) {
			break
		}
	}
	catalogEnum := catalogLiteral != "" && strings.Contains(schemaText, catalogLiteral)
	schemaEvidence["schema_container"] = schemaKey
	schemaEvidence["declared_parameters"] = declared
	schemaEvidence["undeclared_parameters"] = undeclared
	schemaEvidence["legacy_parameters"] = legacy
	schemaEvidence["required"] = required
	schemaEvidence["mode_enum_present"] = modeEnum
	schemaEvidence["catalog_literal"] = catalogLiteral
	switch {
	case schemaErr != nil:
		r.fail("schema.subscribe_input_contract", "amg_subscribe is not declared by /api/v1/tool-schemas: "+schemaErr.Error(), schemaEvidence)
	case schemaKey == "":
		r.fail("schema.subscribe_input_contract",
			"the subscribe tool entry declares no input object with properties", schemaEvidence)
	case len(undeclared) > 0:
		r.fail("schema.subscribe_input_contract",
			fmt.Sprintf("the subscribe schema does not declare %s", strings.Join(undeclared, ", ")), schemaEvidence)
	case len(legacy) > 0:
		r.fail("schema.subscribe_input_contract",
			fmt.Sprintf("the subscribe schema still declares the removed parameters %s", strings.Join(legacy, ", ")), schemaEvidence)
	case !appRequired:
		r.fail("schema.subscribe_input_contract", "app is not a required subscribe parameter", schemaEvidence)
	case !modeEnum:
		r.fail("schema.subscribe_input_contract",
			fmt.Sprintf("the subscribe schema does not declare both %s and %s", modeInSession, modeNewSession), schemaEvidence)
	case !catalogEnum:
		r.fail("schema.subscribe_input_contract",
			"the subscribe schema carries no catalog-derived filter value for the github app", schemaEvidence)
	default:
		r.pass("schema.subscribe_input_contract",
			fmt.Sprintf("the subscribe schema declares %s with a catalog-derived enum value and no legacy parameters", strings.Join(declared, ", ")), schemaEvidence)
	}
	// The published filter schema must keep up with the runtime operator
	// registry: a schema that lags the matcher makes a valid subscription
	// inexpressible for an Agent that follows the published contract.
	if schemaErr != nil {
		r.unconfirmed("schema.filter_operator_contract", "amg_subscribe is not served: "+errText(schemaErr))
	} else {
		r.checkSubscribeFilterOperators(schemaEntry, github.Fields)
	}
	// amg_send input schema contract
	sendEntry, sendText, sendErr := e.toolSchema("amg_send")
	sendEvidence := map[string]any{"schema_error": errText(sendErr), "schema": sendText}
	sendProps := map[string]any{}
	sendRequired := []string{}
	sendKey := ""
	if sendErr == nil {
		for _, key := range []string{"inputSchema", "input_schema", "schema"} {
			s, ok := sendEntry[key].(map[string]any)
			if !ok {
				continue
			}
			props, ok := s["properties"].(map[string]any)
			if !ok {
				continue
			}
			sendProps = props
			sendKey = key
			if req, ok := s["required"].([]any); ok {
				for _, item := range req {
					if name, ok := item.(string); ok {
						sendRequired = append(sendRequired, name)
					}
				}
			}
			break
		}
	}
	sendDeclared := []string{}
	sendUndeclared := []string{}
	for _, name := range []string{"format", "target", "title", "content", "data"} {
		if _, ok := sendProps[name]; ok {
			sendDeclared = append(sendDeclared, name)
		} else {
			sendUndeclared = append(sendUndeclared, name)
		}
	}
	sendLegacy := []string{}
	for _, name := range []string{"app", "channel", "dedup_key", "mentions", "from"} {
		if _, ok := sendProps[name]; ok {
			sendLegacy = append(sendLegacy, name)
		}
	}
	hasFormatReq, hasTargetReq, hasContentReq := false, false, false
	for _, name := range sendRequired {
		switch name {
		case "format":
			hasFormatReq = true
		case "target":
			hasTargetReq = true
		case "content":
			hasContentReq = true
		}
	}
	sendEvidence["schema_container"] = sendKey
	sendEvidence["declared"] = sendDeclared
	sendEvidence["undeclared"] = sendUndeclared
	sendEvidence["legacy"] = sendLegacy
	sendEvidence["required"] = sendRequired
	switch {
	case sendErr != nil:
		r.fail("schema.send_input_contract", "amg_send is not declared by /api/v1/tool-schemas: "+sendErr.Error(), sendEvidence)
	case sendKey == "":
		r.fail("schema.send_input_contract", "the send tool entry declares no input object with properties", sendEvidence)
	case len(sendUndeclared) > 0:
		r.fail("schema.send_input_contract", fmt.Sprintf("the send schema does not declare %s", strings.Join(sendUndeclared, ", ")), sendEvidence)
	case len(sendLegacy) > 0:
		r.fail("schema.send_input_contract", fmt.Sprintf("the send schema still declares removed parameters: %s", strings.Join(sendLegacy, ", ")), sendEvidence)
	case !hasFormatReq || !hasTargetReq || !hasContentReq:
		r.fail("schema.send_input_contract", fmt.Sprintf("format, target, and content must be required in amg_send (required: %v)", sendRequired), sendEvidence)
	default:
		r.pass("schema.send_input_contract", "amg_send schema declares exactly the five parameters (format, target, title, content, data) with no legacy parameters", sendEvidence)
	}

	if f.sessA == "" {
		r.unconfirmed("schema.accept_valid_enum", "session A was not registered")
		return
	}

	validArgs := map[string]any{"app_id": "github", "conditions": []any{eqCondition("type", "pull_request.opened")}}
	var validated wireValidate
	raw, err := e.tool(f.sessA, "amg_validate", validArgs)
	if err != nil {
		r.fail("schema.accept_valid_enum", "amg_validate rejected a declared enum value: "+err.Error(), nil)
	} else if err := json.Unmarshal(raw, &validated); err != nil {
		r.fail("schema.accept_valid_enum", "decode amg_validate: "+err.Error(), map[string]any{"raw": string(raw)})
	} else if !validated.Valid {
		r.fail("schema.accept_valid_enum", "amg_validate did not report valid", map[string]any{"raw": string(raw)})
	} else {
		r.pass("schema.accept_valid_enum", "declared enum value accepted by amg_validate", map[string]any{"raw": string(raw)})
	}

	rejects := []struct {
		name     string
		args     map[string]any
		contains string
	}{
		{"schema.reject_invalid_enum", map[string]any{"app_id": "github", "conditions": []any{eqCondition("type", "pull_request.exploded")}}, "violates schema"},
		{"schema.reject_type_mismatch", map[string]any{"app_id": "github", "conditions": []any{eqCondition("data.pull_request.number", "123")}}, "violates schema"},
		{"schema.reject_bool_for_string_field", map[string]any{"app_id": "github", "conditions": []any{eqCondition("data.action", true)}}, "violates schema"},
		{"schema.reject_unknown_field", map[string]any{"app_id": "github", "conditions": []any{eqCondition("data.pull_request.bogus", "x")}}, "unknown field path"},
		{"schema.reject_mixed_in_array", map[string]any{"app_id": "github", "conditions": []any{map[string]any{"path": "data.action", "op": "in", "value": []any{"opened", 5}}}}, "violates schema"},
		{"schema.reject_invalid_operator", map[string]any{"app_id": "github", "conditions": []any{map[string]any{"path": "data.action", "op": "gt", "value": "opened"}}}, "invalid operator"},
	}
	for _, tc := range rejects {
		text := e.toolErrorText(f.sessA, "amg_validate", tc.args)
		switch {
		case text == "":
			r.fail(tc.name, "amg_validate accepted a condition that the app schema must reject", map[string]any{"args": tc.args})
		case !strings.Contains(text, tc.contains):
			r.fail(tc.name, fmt.Sprintf("error does not mention %q: %s", tc.contains, text), nil)
		default:
			r.pass(tc.name, text, nil)
		}
	}

	if f.sessA != "" {
		before, _ := e.uiSubscriptions(f.sessA)
		text := e.toolErrorText(f.sessA, "amg_subscribe", map[string]any{
			subscribeAppArg:     "github",
			subscribeFiltersArg: []any{eqCondition("data.action", "not-a-real-action")},
		})
		after, _ := e.uiSubscriptions(f.sessA)
		if text == "" {
			r.fail("schema.subscribe_rejects_invalid_condition", "amg_subscribe accepted an out-of-enum filter value", nil)
		} else if len(after) != len(before) {
			r.fail("schema.subscribe_rejects_invalid_condition", "rejected subscription was persisted anyway", map[string]any{"before": len(before), "after": len(after)})
		} else {
			r.pass("schema.subscribe_rejects_invalid_condition", text, map[string]any{"subscriptions": len(after)})
		}
	}

	// Rule templates come from the declared catalog: no template id is hardcoded
	// here, and the parameter paths come from the declaration itself.
	app, catalogErr := e.catalogApp(f.sessA, "github")
	if catalogErr != nil {
		r.fail("catalog.template_expand_exact_match", "amg_catalog failed: "+catalogErr.Error(), nil)
		r.unconfirmed("catalog.template_missing_param_rejected", "no declared template was available")
		r.unconfirmed("catalog.validate_template_conditions_exclusive", "no declared template was available")
		return
	}
	declaredIDs := make([]string, 0, len(app.Templates))
	picked := -1
	for i, tmpl := range app.Templates {
		declaredIDs = append(declaredIDs, tmpl.ID)
		if picked < 0 && len(tmpl.Parameters) > 0 {
			picked = i
		}
	}
	if picked < 0 {
		r.fail("catalog.template_expand_exact_match",
			"the declared catalog exposes no parameterized rule template to expand",
			map[string]any{"declared_templates": declaredIDs, "templates": app.Templates})
		r.unconfirmed("catalog.template_missing_param_rejected", "no parameterized template was declared")
		r.unconfirmed("catalog.validate_template_conditions_exclusive", "no parameterized template was declared")
		return
	}
	tmpl := app.Templates[picked]
	params := templateParameters(tmpl)
	f.templateID = tmpl.ID

	raw, err = e.tool(f.sessA, "amg_validate", map[string]any{
		"app_id":      "github",
		"template_id": tmpl.ID,
		"parameters":  params,
	})
	expandEvidence := map[string]any{
		"declared_templates":  declaredIDs,
		"template_id":         tmpl.ID,
		"parameters":          params,
		"declared_conditions": tmpl.Conditions,
	}
	if err != nil {
		r.fail("catalog.template_expand_exact_match", "amg_validate with the declared template_id failed: "+err.Error(), expandEvidence)
	} else {
		var expanded wireValidate
		if err := json.Unmarshal(raw, &expanded); err != nil {
			r.fail("catalog.template_expand_exact_match", "decode expanded template: "+err.Error(), map[string]any{"raw": string(raw)})
		} else {
			expandEvidence["expanded_conditions"] = expanded.Conditions
			expandEvidence["matches_declaration"] = conditionsMatchDeclaration(tmpl.Conditions, expanded.Conditions)
			ok, detail := expansionVerdict(tmpl, expanded, params)
			if ok {
				r.pass("catalog.template_expand_exact_match",
					fmt.Sprintf("the declared template %s expanded to %d conditions with every declared parameter substituted", tmpl.ID, len(expanded.Conditions)), expandEvidence)
			} else {
				r.fail("catalog.template_expand_exact_match", detail, expandEvidence)
			}
		}
	}

	missing := templateParameters(tmpl)
	firstParam := tmpl.Parameters[0].Path
	delete(missing, firstParam)
	missingEvidence := map[string]any{"template_id": tmpl.ID, "dropped_parameter": firstParam, "parameters": missing}
	if text := e.toolErrorText(f.sessA, "amg_validate", map[string]any{
		"app_id":      "github",
		"template_id": tmpl.ID,
		"parameters":  missing,
	}); text == "" {
		r.fail("catalog.template_missing_param_rejected",
			"template expansion accepted a missing required parameter "+firstParam, missingEvidence)
	} else if !strings.Contains(text, "required parameter") && !strings.Contains(text, firstParam) {
		r.fail("catalog.template_missing_param_rejected", "error does not name the missing required parameter: "+text, missingEvidence)
	} else {
		r.pass("catalog.template_missing_param_rejected", text, missingEvidence)
	}

	if text := e.toolErrorText(f.sessA, "amg_validate", map[string]any{
		"app_id":      "github",
		"template_id": tmpl.ID,
		"parameters":  params,
		"conditions":  []any{eqCondition("type", "pull_request.opened")},
	}); text == "" {
		r.fail("catalog.validate_template_conditions_exclusive",
			"amg_validate accepted template_id and conditions together for "+tmpl.ID, nil)
	} else if !strings.Contains(text, "template") && !strings.Contains(text, "exclusive") && !strings.Contains(text, "conditions") {
		r.fail("catalog.validate_template_conditions_exclusive", "error does not explain the mutual exclusion: "+text, nil)
	} else {
		r.pass("catalog.validate_template_conditions_exclusive", text, nil)
	}
}

// ---------------------------------------------------------------------------
// subscriptions
// ---------------------------------------------------------------------------

func (r *runner) checkSubscriptions(e *env, f *fixture) {
	if !r.group("subscription.setup") {
		return
	}
	if f.sessA == "" || f.sessB == "" {
		r.unconfirmed("subscription.notify_versus_silent", "sessions were not registered")
		return
	}
	evidence := map[string]any{}
	filters := []any{eqCondition("data.action", "opened")}
	notifySub, err := e.subscribe(f.sessA, inSessionArgs("github", true, filters))
	if err != nil {
		r.fail("subscription.notify_versus_silent", "notify subscription failed: "+err.Error(), nil)
		return
	}
	silentSub, err := e.subscribe(f.sessB, inSessionArgs("github", false, filters))
	if err != nil {
		r.fail("subscription.notify_versus_silent", "silent subscription failed: "+err.Error(), nil)
		return
	}
	evidence["notify_subscription"] = notifySub
	evidence["silent_subscription"] = silentSub
	switch {
	case !notifySub.EnableNotify:
		r.fail("subscription.notify_versus_silent", "amg_subscribe enable-notify=true did not persist the notification flag", evidence)
		return
	case silentSub.EnableNotify:
		r.fail("subscription.notify_versus_silent", "amg_subscribe enable-notify=false persisted a notification flag", evidence)
		return
	case notifySub.Mode != modeInSession || silentSub.Mode != modeInSession:
		r.fail("subscription.notify_versus_silent",
			fmt.Sprintf("omitting mode must default to %s, got %q and %q", modeInSession, notifySub.Mode, silentSub.Mode), evidence)
		return
	case notifySub.OwnerID != f.sessA || silentSub.OwnerID != f.sessB:
		r.fail("subscription.notify_versus_silent",
			fmt.Sprintf("an in-session subscription must belong to its caller (owner=%q/%q callers=%q/%q)",
				notifySub.OwnerID, silentSub.OwnerID, f.sessA, f.sessB), evidence)
		return
	case notifySub.CreatedBySessionID != f.sessA || silentSub.CreatedBySessionID != f.sessB:
		r.fail("subscription.notify_versus_silent",
			fmt.Sprintf("created_by_session_id is %q/%q instead of %q/%q",
				notifySub.CreatedBySessionID, silentSub.CreatedBySessionID, f.sessA, f.sessB), evidence)
		return
	case notifySub.App != "github" || silentSub.App != "github" || len(notifySub.Filters) != 1 ||
		notifySub.Filters[0].Path != "data.action" || notifySub.Filters[0].Op != "eq":
		r.fail("subscription.notify_versus_silent",
			fmt.Sprintf("the unified record did not keep app=%q filters=%v", notifySub.App, notifySub.Filters), evidence)
		return
	}

	// Cross check: the linear notification subscription used by the replacement
	// and clear checks. The template-derived subscription is created later from
	// the declared catalog so that no template id is baked into this script.
	if _, err := e.subscribe(f.sessB, inSessionArgs("linear", true,
		[]any{map[string]any{"path": "data.action", "op": "in", "value": []any{"create", "update"}}})); err != nil {
		r.fail("subscription.notify_versus_silent", "linear subscription failed: "+err.Error(), evidence)
		return
	}
	r.pass("subscription.notify_versus_silent",
		fmt.Sprintf("enable-notify=%v on session A and enable-notify=%v on session B for the same github filters; both records are unified in-session rows owned by their caller",
			notifySub.EnableNotify, silentSub.EnableNotify), evidence)
}

// ---------------------------------------------------------------------------
// webhook ingest
// ---------------------------------------------------------------------------

func githubPullRequestPayload(action string, number int64, repo string, title string) map[string]any {
	return map[string]any{
		"action": action,
		"number": number,
		"repository": map[string]any{
			"full_name": repo,
			"name":      repo,
			"owner":     map[string]any{"login": "arcadia"},
		},
		"pull_request": map[string]any{
			"number": number,
			"title":  title,
			"state":  "open",
		},
		"sender": map[string]any{"login": "arcadia"},
	}
}

func githubIssuePayload(action string, number int64, repo string, title string) map[string]any {
	return map[string]any{
		"action": action,
		"issue": map[string]any{
			"number": number,
			"title":  title,
			"state":  "open",
		},
		"repository": map[string]any{"full_name": repo},
		"sender":     map[string]any{"login": "arcadia"},
	}
}

// githubHeaders names the source metadata of one GitHub delivery. The signature is
// added by postWebhook over the exact bytes it sends, so a header builder can never
// carry a signature that does not belong to the body.
func githubHeaders(event, delivery string) map[string]string {
	return map[string]string{
		"X-GitHub-Event":    event,
		"X-GitHub-Delivery": delivery,
		"X-GitHub-Hook-ID":  "4242",
	}
}

func linearPayload(action, resource, id, identifier, title, teamKey, stateType string) map[string]any {
	return map[string]any{
		"action": action,
		"type":   resource,
		"data": map[string]any{
			"id":         id,
			"identifier": identifier,
			"title":      title,
			"priority":   float64(3),
			"state":      map[string]any{"name": "In Progress", "type": stateType},
			"team":       map[string]any{"key": teamKey},
		},
	}
}

func linearHeaders(delivery string) map[string]string {
	return map[string]string{
		"Linear-Event":    "Issue",
		"Linear-Delivery": delivery,
	}
}

func (r *runner) checkWebhookIngest(e *env, f *fixture) {
	if !r.group("webhook.ingest") {
		return
	}
	payload := githubPullRequestPayload("opened", 7, "arcadia/amg", "Add blackbox smoke 黑盒分页校验")
	headers := githubHeaders("pull_request", "smoke-gh-opened")
	event, status, rawBody, err := e.postWebhook(payload, headers)
	if err != nil {
		r.fail("webhook.github_original_body_headers", fmt.Sprintf("github webhook rejected (HTTP %d): %v", status, err),
			map[string]any{"response": string(rawBody)})
	} else {
		evidence := map[string]any{
			"id":      event.ID,
			"app_id":  event.AppID,
			"type":    event.Type,
			"summary": event.Summary,
			"source":  event.Source,
		}
		var got map[string]any
		var want map[string]any
		_ = json.Unmarshal(event.Data, &got)
		wantRaw, _ := json.Marshal(payload)
		_ = json.Unmarshal(wantRaw, &want)
		eventHeader, hasEventHeader := headerValue(event.Source.Headers, "x-github-event")
		delivery, hasDelivery := headerValue(event.Source.Headers, "x-github-delivery")
		ok := true
		detail := ""
		switch {
		case event.AppID != "github":
			ok, detail = false, "event is not attributed to the github app: "+event.AppID
		case event.Type != "pull_request.opened":
			ok, detail = false, "normalized type is "+event.Type
		case !sameJSON(got, want):
			ok, detail = false, "data does not preserve the original body byte-for-byte semantics"
		case event.Source.Platform != "github":
			ok, detail = false, "source platform is "+event.Source.Platform
		case !event.Source.Verified:
			ok, detail = false, "a signature that matched the raw body must mark the source verified"
		case !hasEventHeader || eventHeader != "pull_request":
			ok, detail = false, fmt.Sprintf("x-github-event header not preserved (present=%v value=%q)", hasEventHeader, eventHeader)
		case !hasDelivery || delivery != "smoke-gh-opened":
			ok, detail = false, fmt.Sprintf("x-github-delivery header not preserved (present=%v value=%q)", hasDelivery, delivery)
		case event.Summary.Title == "" || event.Summary.Body == "":
			ok, detail = false, "summary was not derived from the payload/templates"
		}
		f.githubOpened = event.ID
		f.githubOpenedAt = event.ReceivedAt
		if ok {
			r.pass("webhook.github_original_body_headers", "github webhook normalized to pull_request.opened with original data and headers preserved", evidence)
		} else {
			r.fail("webhook.github_original_body_headers", detail, evidence)
		}
	}

	linear := linearPayload("create", "Issue", "lin-uuid-1", "TACO-1", "Linear smoke issue", "TACO", "started")
	headers = linearHeaders("smoke-lin-1")
	linearEvent, status, rawBody, err := e.postWebhook(linear, headers)
	if err != nil {
		r.fail("webhook.linear_original_body_headers", fmt.Sprintf("linear webhook rejected (HTTP %d): %v", status, err),
			map[string]any{"response": string(rawBody)})
	} else {
		var got map[string]any
		var want map[string]any
		_ = json.Unmarshal(linearEvent.Data, &got)
		wantRaw, _ := json.Marshal(linear)
		_ = json.Unmarshal(wantRaw, &want)
		evidence := map[string]any{"id": linearEvent.ID, "app_id": linearEvent.AppID, "type": linearEvent.Type, "merge_key": linearEvent.MergeKey}
		ok := linearEvent.AppID == "linear" && linearEvent.Type == "Issue.create" && sameJSON(got, want)
		detail := ""
		switch {
		case !ok:
			detail = fmt.Sprintf("app_id=%q type=%q data preserved=%v", linearEvent.AppID, linearEvent.Type, sameJSON(got, want))
		case !linearEvent.Source.Verified:
			ok, detail = false, "the Linear declaration must verify Linear-Signature"
		}
		if ok {
			f.linearKeep = linearEvent.ID
			r.pass("webhook.linear_original_body_headers", "linear webhook normalized to Issue.create with the original body preserved", evidence)
		} else {
			r.fail("webhook.linear_original_body_headers", detail, evidence)
		}
	}
	// The signature boundary itself. A request that claims GitHub without a valid
	// signature is refused with a readable class, never echoes the secret or the
	// body, and leaves nothing behind - a correctly signed redelivery of the same
	// delivery id therefore produces a fresh, verified event instead of deduplicating
	// onto a rejected one.
	rejectedPayload := githubPullRequestPayload("opened", 99, "arcadia/amg", "Rejected signature payload")
	rejectedRaw, _ := json.Marshal(rejectedPayload)
	badSignature := githubHeaders("pull_request", "smoke-gh-bad-signature")
	badSignature["X-Hub-Signature-256"] = "sha256=" + strings.Repeat("0", 64)
	status, rawBody, err = e.do(http.MethodPost, "/webhook", rejectedRaw, badSignature)
	signatureEvidence := map[string]any{"status": status, "response": string(rawBody)}
	switch {
	case err != nil:
		r.fail("webhook.signature_rejected", "request failed: "+err.Error(), signatureEvidence)
	case status != http.StatusUnauthorized:
		r.fail("webhook.signature_rejected", fmt.Sprintf("a mismatched digest answered HTTP %d, want 401", status), signatureEvidence)
	case !strings.Contains(string(rawBody), "bad signature"):
		r.fail("webhook.signature_rejected", "the rejection does not name the failure class: "+errorText(rawBody), signatureEvidence)
	case strings.Contains(string(rawBody), e.signedWebhookSecret):
		r.fail("webhook.signature_rejected", "the rejection echoed the signing secret", signatureEvidence)
	case strings.Contains(string(rawBody), "Rejected signature payload"):
		r.fail("webhook.signature_rejected", "the rejection echoed the request body", signatureEvidence)
	default:
		signedAgain, _, _, againErr := e.postWebhook(rejectedPayload, githubHeaders("pull_request", "smoke-gh-bad-signature"))
		switch {
		case againErr != nil:
			r.fail("webhook.signature_rejected", "the correctly signed redelivery failed: "+againErr.Error(), signatureEvidence)
		case !signedAgain.Source.Verified:
			r.fail("webhook.signature_rejected", "the signed redelivery was not verified", signatureEvidence)
		default:
			r.pass("webhook.signature_rejected", fmt.Sprintf("HTTP %d: %s; the signed redelivery is a fresh verified event", status, errorText(rawBody)), signatureEvidence)
		}
	}

	unsignedHeaders := githubHeaders("pull_request", "smoke-gh-unsigned")
	status, rawBody, err = e.do(http.MethodPost, "/webhook", rejectedRaw, unsignedHeaders)
	if err != nil {
		r.fail("webhook.signature_missing", "request failed: "+err.Error(), nil)
	} else if status != http.StatusUnauthorized || !strings.Contains(string(rawBody), "missing signature") {
		r.fail("webhook.signature_missing", fmt.Sprintf("HTTP %d: %s", status, errorText(rawBody)), map[string]any{"response": string(rawBody)})
	} else {
		r.pass("webhook.signature_missing", "a request that claims GitHub without its signature header is refused", map[string]any{"status": status})
	}

	swappedScheme := githubHeaders("pull_request", "smoke-gh-scheme")
	swappedScheme["X-Hub-Signature-256"] = "sha1=deadbeef"
	status, rawBody, err = e.do(http.MethodPost, "/webhook", rejectedRaw, swappedScheme)
	if err != nil {
		r.fail("webhook.signature_scheme", "request failed: "+err.Error(), nil)
	} else if status != http.StatusUnauthorized || !strings.Contains(string(rawBody), "unsupported scheme") {
		r.fail("webhook.signature_scheme", fmt.Sprintf("HTTP %d: %s", status, errorText(rawBody)), map[string]any{"response": string(rawBody)})
	} else {
		r.pass("webhook.signature_scheme", "a scheme outside the declaration is refused as unsupported", map[string]any{"status": status})
	}

	// The unclaimed payload is no longer delivered as a fallback webhook event:
	// it is staged under the Unrecognized App with its failure reason, its bytes
	// and an unverified source, and it wakes nothing.
	unmatched := map[string]any{"hello": "world", "count": 3}
	event, status, rawBody, err = e.postWebhook(unmatched, map[string]string{"X-Custom-Source": "smoke"})
	if err != nil {
		r.fail("unrecognized.staging_no_claim", fmt.Sprintf("unclaimed webhook rejected (HTTP %d): %v", status, err), map[string]any{"response": string(rawBody)})
	} else {
		evidence := map[string]any{"id": event.ID, "app_id": event.AppID, "type": event.Type, "source": event.Source, "data": string(event.Data)}
		var staged struct {
			Reason          string          `json:"reason"`
			ContentType     string          `json:"content_type"`
			PayloadEncoding string          `json:"payload_encoding"`
			Payload         json.RawMessage `json:"payload"`
		}
		decodeErr := json.Unmarshal(event.Data, &staged)
		switch {
		case staged.Reason != "no_plugin_claimed":
			r.fail("unrecognized.staging_no_claim", fmt.Sprintf("expected reason no_plugin_claimed, got %q (decode %v)", staged.Reason, decodeErr), evidence)
		case event.AppID != "unrecognized" || event.Source.Verified:
			r.fail("unrecognized.staging_no_claim", fmt.Sprintf("app_id=%q verified=%v", event.AppID, event.Source.Verified), evidence)
		case staged.PayloadEncoding != "json" || !bytes.Equal(staged.Payload, mustJSON(unmatched)):
			r.fail("unrecognized.staging_no_claim", fmt.Sprintf("expected the JSON payload preserved, got %q %s", staged.PayloadEncoding, staged.Payload), evidence)
		default:
			r.pass("unrecognized.staging_no_claim", "an unclaimed inbound request is staged under the Unrecognized App with its reason, bytes and an unverified source", evidence)
		}
	}

	// A non-JSON body is preserved for debugging instead of being rejected.
	status, rawBody, err = e.do(http.MethodPost, "/webhook", []byte("this is not json"), map[string]string{"Content-Type": "text/plain"})
	if err != nil {
		r.fail("unrecognized.staging_non_json", "request failed: "+err.Error(), nil)
	} else if status >= 300 {
		r.fail("unrecognized.staging_non_json", fmt.Sprintf("non-JSON webhook body rejected with HTTP %d", status), map[string]any{"response": string(rawBody)})
	} else {
		var stagedEvent wireEvent
		if decodeErr := json.Unmarshal(rawBody, &stagedEvent); decodeErr != nil {
			r.fail("unrecognized.staging_non_json", "decode staged event: "+decodeErr.Error(), nil)
		} else {
			var staged struct {
				Reason          string          `json:"reason"`
				PayloadEncoding string          `json:"payload_encoding"`
				Payload         json.RawMessage `json:"payload"`
			}
			decodeErr = json.Unmarshal(stagedEvent.Data, &staged)
			switch {
			case stagedEvent.AppID != "unrecognized" || stagedEvent.Source.Verified:
				r.fail("unrecognized.staging_non_json", fmt.Sprintf("app_id=%q verified=%v", stagedEvent.AppID, stagedEvent.Source.Verified), map[string]any{"event": stagedEvent})
			case staged.PayloadEncoding != "text" || string(staged.Payload) != `"this is not json"`:
				r.fail("unrecognized.staging_non_json", fmt.Sprintf("expected the text body preserved, got %q %s (decode %v)", staged.PayloadEncoding, staged.Payload, decodeErr), map[string]any{"encoding": staged.PayloadEncoding})
			default:
				r.pass("unrecognized.staging_non_json", "a non-JSON inbound body is staged losslessly as text instead of being rejected", map[string]any{"event_id": stagedEvent.ID, "encoding": staged.PayloadEncoding})
			}
		}
	}
}

// ---------------------------------------------------------------------------
// isolation, read-only detail vs agent open
// ---------------------------------------------------------------------------

func (r *runner) checkIsolation(e *env, f *fixture) {
	if !r.group("session.isolation") {
		return
	}
	if f.sessA == "" || f.sessB == "" || f.githubOpened == "" {
		r.unconfirmed("isolation.badges_independent", "prerequisite sessions or the github event are missing")
		r.unconfirmed("isolation.notifications_independent", "prerequisite sessions or the github event are missing")
		return
	}
	aBadges, err := e.uiBadges(f.sessA)
	if err != nil {
		r.fail("isolation.badges_independent", "read session A badges: "+err.Error(), nil)
		return
	}
	bBadges, err := e.uiBadges(f.sessB)
	if err != nil {
		r.fail("isolation.badges_independent", "read session B badges: "+err.Error(), nil)
		return
	}
	aUnread, _ := badgeFor(aBadges, "github")
	bUnread, _ := badgeFor(bBadges, "github")
	cUnread := 0
	if f.sessC != "" {
		if cBadges, err := e.uiBadges(f.sessC); err == nil {
			cUnread, _ = badgeFor(cBadges, "github")
		}
	}
	evidence := map[string]any{"session_a_unread": aUnread, "session_b_unread": bUnread, "session_c_unread": cUnread}
	if aUnread != 1 || bUnread != 1 || cUnread != 0 {
		r.fail("isolation.badges_independent",
			fmt.Sprintf("expected exactly one unread github badge on sessions A and B and none on C, got A=%d B=%d C=%d", aUnread, bUnread, cUnread), evidence)
	} else {
		r.pass("isolation.badges_independent", "the same github event produced independent badges on A and B and no badge on C", evidence)
	}

	aNotifs, err := e.uiNotifications(f.sessA)
	if err != nil {
		r.fail("isolation.notifications_independent", "read session A notifications: "+err.Error(), nil)
		return
	}
	bNotifs, err := e.uiNotifications(f.sessB)
	if err != nil {
		r.fail("isolation.notifications_independent", "read session B notifications: "+err.Error(), nil)
		return
	}
	_, aHas := notificationFor(aNotifs, f.githubOpened)
	_, bHas := notificationFor(bNotifs, f.githubOpened)
	evidence = map[string]any{"notify_subscription_count": len(aNotifs), "silent_subscription_count": len(bNotifs)}
	if !aHas || bHas {
		r.fail("isolation.notifications_independent",
			fmt.Sprintf("notify=true must raise a notification (got %v) and notify=false must stay silent (got %v)", aHas, bHas), evidence)
		return
	}
	// Clearing the badge of session A must not touch session B or its notification.
	if err := e.clear(f.sessA, map[string]any{"target": "badges"}); err != nil {
		r.fail("isolation.notifications_independent", "clear badges on A: "+err.Error(), nil)
		return
	}
	aBadges, _ = e.uiBadges(f.sessA)
	bBadges, _ = e.uiBadges(f.sessB)
	aUnread, _ = badgeFor(aBadges, "github")
	bUnread, _ = badgeFor(bBadges, "github")
	aNotifs, _ = e.uiNotifications(f.sessA)
	_, aStill := notificationFor(aNotifs, f.githubOpened)
	evidence["after_a_badge_clear"] = map[string]any{"session_a_unread": aUnread, "session_b_unread": bUnread, "session_a_notification_kept": aStill}
	if aUnread != 0 || bUnread != 1 || !aStill {
		r.fail("isolation.notifications_independent",
			fmt.Sprintf("clearing A badges gave A=%d B=%d and notification kept=%v", aUnread, bUnread, aStill), evidence)
		return
	}
	r.pass("isolation.notifications_independent",
		"notifications follow the subscription flag per session and clearing A badges left B and the A notification untouched", evidence)
}

func (e *env) clear(session string, args map[string]any) error {
	_, err := e.toolClear(session, args)
	return err
}

func (e *env) toolClear(session string, args map[string]any) (map[string]any, error) {
	raw, err := e.tool(session, "amg_clear", args)
	if err != nil {
		return nil, err
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("decode amg_clear: %w", err)
	}
	return out, nil
}

func (r *runner) checkDetailAndOpen(e *env, f *fixture) {
	if !r.group("detail.readonly") {
		return
	}
	if f.sessA == "" || f.sessB == "" {
		r.unconfirmed("detail.readonly_versus_amg_open", "prerequisite sessions are missing")
		r.unconfirmed("open.projection_and_character_paging", "prerequisite sessions are missing")
		return
	}
	// A dedicated event is ingested here. An earlier check clears the badges of
	// session A, and clearing badges marks the selected authorized events seen, so
	// an event delivered before that point legitimately carries seen=true before any
	// UI has read it: the read-only guarantee is only observable on an event no
	// other operation has already touched.
	probe, _, _, probeErr := e.postWebhook(
		githubPullRequestPayload("opened", 8, "arcadia/amg", "Read-only detail probe 黑盒分页校验"),
		githubHeaders("pull_request", "smoke-gh-readonly"))
	if probeErr != nil {
		r.fail("detail.readonly_versus_amg_open", "ingest the read-only probe event: "+probeErr.Error(), nil)
		r.fail("open.projection_and_character_paging", "ingest the read-only probe event: "+probeErr.Error(), nil)
		return
	}
	openEvent := probe.ID
	beforeBadges, err := e.uiBadges(f.sessA)
	if err != nil {
		r.fail("detail.readonly_versus_amg_open", "read badges: "+err.Error(), nil)
		return
	}
	beforeUnread, _ := badgeFor(beforeBadges, "github")

	// The human UI path is a plain read: it must not mark anything seen.
	detail, err := e.uiDetail(f.sessA, openEvent)
	if err != nil {
		r.fail("detail.readonly_versus_amg_open", "read-only detail: "+err.Error(), nil)
		return
	}
	if detail.State.Seen {
		r.fail("detail.readonly_versus_amg_open", "the read-only UI detail reported the fresh event as seen", nil)
		return
	}
	afterBadges, _ := e.uiBadges(f.sessA)
	afterUnread, _ := badgeFor(afterBadges, "github")
	if afterUnread != beforeUnread {
		r.fail("detail.readonly_versus_amg_open",
			fmt.Sprintf("the read-only UI detail changed the badge: %d -> %d", beforeUnread, afterUnread), nil)
		return
	}

	var opened wireOpen
	raw, err := e.tool(f.sessA, "amg_open", map[string]any{"event_id": openEvent})
	if err != nil {
		r.fail("detail.readonly_versus_amg_open", "amg_open failed: "+err.Error(), nil)
		return
	}
	if err := json.Unmarshal(raw, &opened); err != nil {
		r.fail("detail.readonly_versus_amg_open", "decode amg_open: "+err.Error(), map[string]any{"raw": string(raw)})
		return
	}
	detailAfter, err := e.uiDetail(f.sessA, openEvent)
	if err != nil {
		r.fail("detail.readonly_versus_amg_open", "re-read detail: "+err.Error(), nil)
		return
	}
	bDetail, err := e.uiDetail(f.sessB, openEvent)
	if err != nil {
		r.fail("detail.readonly_versus_amg_open", "read session B detail: "+err.Error(), nil)
		return
	}
	aNotifs, _ := e.uiNotifications(f.sessA)
	_, aStillNotified := notificationFor(aNotifs, openEvent)
	evidence := map[string]any{
		"event_id":               openEvent,
		"ui_state_before":        detail.State,
		"amg_open_state":         opened.State,
		"ui_state_after":         detailAfter.State,
		"session_b_state":        bDetail.State,
		"session_a_notification": aStillNotified,
	}
	switch {
	case !opened.State.Seen:
		r.fail("detail.readonly_versus_amg_open", "amg_open did not report the event it marks seen", evidence)
	case !detailAfter.State.Seen:
		r.fail("detail.readonly_versus_amg_open", "amg_open did not mark the event seen for the calling session", evidence)
	case bDetail.State.Seen:
		r.fail("detail.readonly_versus_amg_open", "amg_open leaked the seen flag to another session", evidence)
	case aStillNotified:
		r.fail("detail.readonly_versus_amg_open", "amg_open did not clear the raised notification", evidence)
	default:
		r.pass("detail.readonly_versus_amg_open",
			"UI detail stayed read-only (seen=false, badge unchanged) while amg_open marked the event seen and cleared its notification", evidence)
	}

	// Character paging is walkable: follow next_offset while has_more, then the
	// concatenation of every page must reproduce the full projected JSON, rune
	// by rune (the projected summary body carries non-ASCII text).
	projection := []string{"type", "data.action", "summary.body"}
	pageSize := 5
	full, err := e.tool(f.sessA, "amg_open", map[string]any{"event_id": openEvent, "fields": projection, "limit": 20000})
	if err != nil {
		r.fail("open.projection_and_character_paging", "full projected open failed: "+err.Error(), nil)
		return
	}
	var fullOpen wireOpen
	if err := json.Unmarshal(full, &fullOpen); err != nil {
		r.fail("open.projection_and_character_paging", "decode projected open: "+err.Error(), nil)
		return
	}
	// Each requested path must come back as a JSON key carrying the fixture
	// value, so the assertion tracks the request list instead of a stale one.
	var rawPayload map[string]any
	_ = json.Unmarshal(detail.Event.Data, &rawPayload)
	expectedProjection := map[string]string{
		"type":         detail.Event.Type,
		"data.action":  fmt.Sprintf("%v", rawPayload["action"]),
		"summary.body": detail.Event.Summary.Body,
	}
	for _, path := range projection {
		value, known := expectedProjection[path]
		if !known || value == "" {
			r.fail("open.projection_and_character_paging",
				fmt.Sprintf("the fixture cannot supply an expected value for the requested path %q", path), nil)
			return
		}
		if !strings.Contains(fullOpen.Content, fmt.Sprintf("%q", path)) {
			r.fail("open.projection_and_character_paging",
				fmt.Sprintf("projection did not return the requested path %q: %s", path, fullOpen.Content), nil)
			return
		}
		if !strings.Contains(fullOpen.Content, value) {
			r.fail("open.projection_and_character_paging",
				fmt.Sprintf("projection of %q does not carry the fixture value %q: %s", path, value, fullOpen.Content), nil)
			return
		}
	}
	fullRunes := []rune(fullOpen.Content)
	if fullOpen.TotalChars != len(fullRunes) {
		r.fail("open.projection_and_character_paging",
			fmt.Sprintf("total_chars=%d but the content holds %d runes", fullOpen.TotalChars, len(fullRunes)),
			map[string]any{"projected_full": fullOpen.Content})
		return
	}
	nonASCII := 0
	for _, r := range fullRunes {
		if r > 127 {
			nonASCII++
		}
	}

	offset := 0
	pages := []string{}
	hasMore := true
	for hasMore && len(pages) < 400 {
		rawPage, err := e.tool(f.sessA, "amg_open", map[string]any{
			"event_id": openEvent,
			"fields":   projection,
			"offset":   offset,
			"limit":    pageSize,
		})
		if err != nil {
			r.fail("open.projection_and_character_paging",
				fmt.Sprintf("page at offset %d failed: %v", offset, err),
				map[string]any{"pages": pages, "offset": offset})
			return
		}
		var page wireOpen
		if err := json.Unmarshal(rawPage, &page); err != nil {
			r.fail("open.projection_and_character_paging", "decode page: "+err.Error(), map[string]any{"raw": string(rawPage)})
			return
		}
		if page.Offset != offset {
			r.fail("open.projection_and_character_paging",
				fmt.Sprintf("page reported offset %d for a request at %d", page.Offset, offset), nil)
			return
		}
		if len([]rune(page.Content)) > pageSize {
			r.fail("open.projection_and_character_paging",
				fmt.Sprintf("page at offset %d returned %d runes for a limit of %d", offset, len([]rune(page.Content)), pageSize), nil)
			return
		}
		pages = append(pages, page.Content)
		hasMore = page.HasMore
		if !hasMore {
			break
		}
		if page.NextOffset == nil || *page.NextOffset <= offset {
			r.fail("open.projection_and_character_paging",
				fmt.Sprintf("page at offset %d reported has_more=%v with next_offset=%v", offset, page.HasMore, page.NextOffset),
				map[string]any{"pages": pages})
			return
		}
		offset = *page.NextOffset
	}
	joined := strings.Join(pages, "")
	pagedRunes := []rune(joined)

	badField := e.toolErrorText(f.sessA, "amg_open", map[string]any{"event_id": openEvent, "fields": []string{"data.nope"}})
	badOffset := e.toolErrorText(f.sessA, "amg_open", map[string]any{"event_id": openEvent, "offset": 100000, "limit": 5})
	wantPages := 0
	if fullOpen.TotalChars > 0 {
		wantPages = (fullOpen.TotalChars + pageSize - 1) / pageSize
	}
	evidence = map[string]any{
		"projection":         projection,
		"page_size":          pageSize,
		"total_chars":        fullOpen.TotalChars,
		"non_ascii_runes":    nonASCII,
		"pages_returned":     len(pages),
		"pages_expected":     wantPages,
		"paged_chars":        len(pagedRunes),
		"joined_equals_full": joined == fullOpen.Content,
		"last_page_has_more": hasMore,
		"projected_full":     fullOpen.Content,
		"pages":              pages,
		"unknown_field":      badField,
		"excess_offset":      badOffset,
	}
	switch {
	case nonASCII == 0:
		r.fail("open.projection_and_character_paging",
			"the projected content carries no non-ASCII rune, so Unicode paging was not exercised", evidence)
	case len(pages) != wantPages:
		r.fail("open.projection_and_character_paging",
			fmt.Sprintf("traversed %d pages, expected %d for %d chars at %d per page", len(pages), wantPages, fullOpen.TotalChars, pageSize), evidence)
	case hasMore:
		r.fail("open.projection_and_character_paging", "the last traversed page still reported has_more", evidence)
	case len(pagedRunes) != len(fullRunes) || joined != fullOpen.Content:
		r.fail("open.projection_and_character_paging",
			fmt.Sprintf("concatenating every page gave %d runes, the full projection has %d", len(pagedRunes), len(fullRunes)), evidence)
	case badField == "" || !strings.Contains(badField, "does not exist"):
		r.fail("open.projection_and_character_paging", "unknown projected field was not rejected: "+badField, evidence)
	case badOffset == "" || !strings.Contains(badOffset, "offset"):
		r.fail("open.projection_and_character_paging", "offset beyond the detail length was not rejected: "+badOffset, evidence)
	default:
		r.pass("open.projection_and_character_paging",
			fmt.Sprintf("character paging is lossless over %d chars (%d non-ASCII) in %d pages of %d runes", fullOpen.TotalChars, nonASCII, len(pages), pageSize), evidence)
	}
}

// ---------------------------------------------------------------------------
// template exact matching and strict number comparison
// ---------------------------------------------------------------------------

func (r *runner) checkTemplateAndPrecision(e *env, f *fixture) {
	if !r.group("filter.strictness") {
		return
	}
	// Exact matching uses whichever declared template actually discriminates two
	// repository payloads: no template id, field path or value is hardcoded, and
	// no fallback template is invented when none fits.
	if f.sessD == "" || f.sessA == "" {
		r.unconfirmed("filter.template_exact_matching", "session D or session A is missing")
	} else {
		app, err := e.catalogApp(f.sessA, "github")
		if err != nil {
			r.fail("filter.template_exact_matching", "amg_catalog failed: "+err.Error(), nil)
		} else {
			matching := githubPullRequestPayload("opened", 81, "arcadia/amg", "Template exact match 模板精确匹配")
			other := githubPullRequestPayload("opened", 82, "other/repo", "Template other repository")
			declared := []string{}
			candidates := []map[string]any{}
			bestIndex := -1
			var bestConditions []wireCondition
			for _, tmpl := range app.Templates {
				declared = append(declared, tmpl.ID)
				params := templateParameters(tmpl)
				raw, expandErr := e.tool(f.sessA, "amg_validate", map[string]any{
					"app_id":      "github",
					"template_id": tmpl.ID,
					"parameters":  params,
				})
				if expandErr != nil {
					candidates = append(candidates, map[string]any{"template_id": tmpl.ID, "error": expandErr.Error()})
					continue
				}
				var expanded wireValidate
				if err := json.Unmarshal(raw, &expanded); err != nil || !expanded.Valid {
					candidates = append(candidates, map[string]any{"template_id": tmpl.ID, "error": "expansion was not valid"})
					continue
				}
				matchesRepo := conditionsSatisfied(expanded.Conditions, "pull_request.opened", matching)
				matchesOther := conditionsSatisfied(expanded.Conditions, "pull_request.opened", other)
				candidates = append(candidates, map[string]any{
					"template_id":        tmpl.ID,
					"conditions":         expanded.Conditions,
					"matches_repo":       matchesRepo,
					"matches_other_repo": matchesOther,
				})
				if bestIndex < 0 && matchesRepo && !matchesOther {
					bestIndex = len(candidates) - 1
					bestConditions = expanded.Conditions
				}
			}
			evidence := map[string]any{"declared_templates": declared, "candidates": candidates}
			if bestIndex < 0 {
				r.unconfirmed("filter.template_exact_matching",
					"no declared github template discriminates the two repository payloads; the catalog is authoritative, so this is reported instead of substituting a template")
			} else if expandedFilters := conditionsToFilters(bestConditions); len(expandedFilters) == 0 {
				r.unconfirmed("filter.template_exact_matching", "the declared template expanded to no filter")
			} else if _, err := e.subscribe(f.sessD, inSessionArgs("github", false, expandedFilters)); err != nil {
				r.fail("filter.template_exact_matching", "subscribe with expanded template filters failed: "+err.Error(), evidence)
			} else {
				matchedEvent, _, _, matchErr := e.postWebhook(matching, githubHeaders("pull_request", "smoke-gh-template-match"))
				otherEvent, _, _, otherErr := e.postWebhook(other, githubHeaders("pull_request", "smoke-gh-template-other"))
				page, pageErr := e.uiEvents(f.sessD, "github", 100)
				evidence["expanded_conditions"] = bestConditions
				evidence["matched_event"] = errText(matchErr)
				evidence["other_event"] = errText(otherErr)
				evidence["page_error"] = errText(pageErr)
				switch {
				case matchErr != nil || otherErr != nil || pageErr != nil:
					r.fail("filter.template_exact_matching", "ingesting the discriminating events failed", evidence)
				case !hasEvent(page, matchedEvent.ID):
					r.fail("filter.template_exact_matching",
						"the expanded template subscription did not match its own repository payload", evidence)
				case hasEvent(page, otherEvent.ID):
					r.fail("filter.template_exact_matching",
						"the expanded template subscription also matched a payload from another repository", evidence)
				default:
					r.pass("filter.template_exact_matching",
						fmt.Sprintf("the declared template %s expanded into an exact subscription: same repository matched, other repository ignored", declared[bestIndex]), evidence)
				}
			}
		}
	}

	if f.sessC == "" || f.sessE == "" {
		r.unconfirmed("filter.number_precision_strict", "the precision sessions are missing")
		return
	}
	// 2^53+1 must never be treated as equal to 2^53.
	strict := inSessionArgs("github", false, []any{eqCondition("data.pull_request.number", int64(9007199254740993))})
	strictErr := e.toolErrorText(f.sessC, "amg_subscribe", strict)
	if strictErr != "" {
		// A strictness that rejects a valid number cannot confirm the comparison
		// semantics, so it is reported as a failure rather than assumed correct.
		r.fail("filter.number_precision_strict",
			"the declared number type rejects an integer above 2^53 at validation, so strict comparison could not be confirmed: "+strictErr,
			map[string]any{"rejected": strictErr, "condition": 9007199254740993})
		return
	}
	exact := inSessionArgs("github", false, []any{eqCondition("data.pull_request.number", int64(9007199254740992))})
	if text := e.toolErrorText(f.sessE, "amg_subscribe", exact); text != "" {
		r.fail("filter.number_precision_strict", "the exactly representable control condition was rejected: "+text, nil)
		return
	}
	big := githubPullRequestPayload("synchronize", 9007199254740992, "arcadia/amg", "Large pull request number")
	event, _, _, err := e.postWebhook(big, githubHeaders("pull_request", "smoke-gh-bignumber"))
	if err != nil {
		r.fail("filter.number_precision_strict", "ingest large-number event: "+err.Error(), nil)
		return
	}
	strictPage, err := e.uiEvents(f.sessC, "github", 50)
	if err != nil {
		r.fail("filter.number_precision_strict", "read session C events: "+err.Error(), nil)
		return
	}
	exactPage, err := e.uiEvents(f.sessE, "github", 50)
	if err != nil {
		r.fail("filter.number_precision_strict", "read session E events: "+err.Error(), nil)
		return
	}
	strictMatched := hasEvent(strictPage, event.ID)
	exactMatched := hasEvent(exactPage, event.ID)
	evidence := map[string]any{
		"event_id":                  event.ID,
		"event_number":              9007199254740992,
		"strict_condition":          9007199254740993,
		"control_condition":         9007199254740992,
		"strict_condition_matched":  strictMatched,
		"control_condition_matched": exactMatched,
	}
	if !strictMatched && exactMatched {
		r.pass("filter.number_precision_strict",
			"9007199254740993 does not match an event carrying 9007199254740992, while the exact value does", evidence)
	} else {
		r.fail("filter.number_precision_strict",
			fmt.Sprintf("number comparison collapsed: strict matched=%v control matched=%v", strictMatched, exactMatched), evidence)
	}
}

// ---------------------------------------------------------------------------
// notification replacement
// ---------------------------------------------------------------------------

func (r *runner) checkNotificationReplacement(e *env, f *fixture) {
	if !r.group("notification.replacement") {
		return
	}
	if f.sessB == "" || f.linearKeep == "" {
		r.unconfirmed("notification.replacement_retains_events", "session B or the first linear event is missing")
		return
	}
	update := linearPayload("update", "Issue", "lin-uuid-1", "TACO-1", "Linear smoke issue (updated)", "TACO", "started")
	event, _, _, err := e.postWebhook(update, linearHeaders("smoke-lin-2"))
	if err != nil {
		r.fail("notification.replacement_retains_events", "ingest linear update: "+err.Error(), nil)
		return
	}
	f.linearReplace = event.ID
	if event.MergeKey != "linear:issue:TACO-1" {
		r.fail("notification.replacement_retains_events", "linear merge key is "+event.MergeKey, nil)
		return
	}
	page, err := e.uiEvents(f.sessB, "linear", 50)
	if err != nil {
		r.fail("notification.replacement_retains_events", "read linear events: "+err.Error(), nil)
		return
	}
	kept, keptPresent := findEvent(page, f.linearKeep)
	_, replacedPresent := findEvent(page, event.ID)
	notifications, err := e.uiNotifications(f.sessB)
	if err != nil {
		r.fail("notification.replacement_retains_events", "read notifications: "+err.Error(), nil)
		return
	}
	_, oldNotified := notificationFor(notifications, f.linearKeep)
	_, newNotified := notificationFor(notifications, event.ID)
	evidence := map[string]any{
		"replaced_event":          f.linearKeep,
		"replacing_event":         event.ID,
		"replaced_still_readable": keptPresent,
		"replacing_readable":      replacedPresent,
		"replaced_state":          kept.State,
		"notification_count":      len(notifications),
		"old_notification":        oldNotified,
		"new_notification":        newNotified,
	}
	if !keptPresent || !replacedPresent || !kept.State.NotificationReplaced || oldNotified || !newNotified {
		r.fail("notification.replacement_retains_events",
			"a merge-key replacement must keep both events readable while only the newest notification is raised", evidence)
		return
	}
	r.pass("notification.replacement_retains_events",
		"the newer linear event replaced the notification and both events remain readable", evidence)
}

// ---------------------------------------------------------------------------
// clear targets
// ---------------------------------------------------------------------------

func (r *runner) checkClearSeparation(e *env, f *fixture) {
	if !r.group("clear.targets") {
		return
	}
	if f.sessA == "" {
		r.unconfirmed("clear.targets_separated", "session A is missing")
		return
	}
	payload := githubPullRequestPayload("opened", 21, "arcadia/amg", "Clear separation event")
	event, _, _, err := e.postWebhook(payload, githubHeaders("pull_request", "smoke-gh-clear"))
	if err != nil {
		r.fail("clear.targets_separated", "ingest event for the clear checks: "+err.Error(), nil)
		return
	}
	badges, _ := e.uiBadges(f.sessA)
	unreadBefore, _ := badgeFor(badges, "github")
	notifs, _ := e.uiNotifications(f.sessA)
	_, notifiedBefore := notificationFor(notifs, event.ID)
	if !notifiedBefore || unreadBefore == 0 {
		r.fail("clear.targets_separated",
			fmt.Sprintf("event did not raise both a badge (%d) and a notification (%v) on session A", unreadBefore, notifiedBefore), nil)
		return
	}

	if err := e.clear(f.sessA, map[string]any{"target": "badges"}); err != nil {
		r.fail("clear.targets_separated", "clear badges: "+err.Error(), nil)
		return
	}
	badges, _ = e.uiBadges(f.sessA)
	afterBadgeClear, _ := badgeFor(badges, "github")
	notifs, _ = e.uiNotifications(f.sessA)
	_, notifiedAfterBadgeClear := notificationFor(notifs, event.ID)
	detail, _ := e.uiDetail(f.sessA, event.ID)

	if err := e.clear(f.sessA, map[string]any{"target": "notifications"}); err != nil {
		r.fail("clear.targets_separated", "clear notifications: "+err.Error(), nil)
		return
	}
	badges, _ = e.uiBadges(f.sessA)
	afterNotifClear, _ := badgeFor(badges, "github")
	notifs, _ = e.uiNotifications(f.sessA)
	_, notifiedAfterNotifClear := notificationFor(notifs, event.ID)
	page, _ := e.uiEvents(f.sessA, "github", 50)
	_, eventKept := findEvent(page, event.ID)
	badTarget := e.toolErrorText(f.sessA, "amg_clear", map[string]any{"target": "everything"})

	evidence := map[string]any{
		"event_id":                        event.ID,
		"unread_before":                   unreadBefore,
		"notification_before":             notifiedBefore,
		"unread_after_badge_clear":        afterBadgeClear,
		"notification_after_badge_clear":  notifiedAfterBadgeClear,
		"unread_after_notification_clear": afterNotifClear,
		"notification_after_clear":        notifiedAfterNotifClear,
		"seen_after_badge_clear":          detail.State.Seen,
		"event_still_readable":            eventKept,
		"invalid_target_error":            badTarget,
	}
	switch {
	case afterBadgeClear != 0 || !notifiedAfterBadgeClear:
		r.fail("clear.targets_separated", "clearing badges must clear only badges, never notifications", evidence)
	case notifiedAfterNotifClear || !eventKept:
		r.fail("clear.targets_separated", "clearing notifications must not delete the event", evidence)
	case !detail.State.Seen:
		r.fail("clear.targets_separated", "clearing badges must mark the event seen", evidence)
	case badTarget == "":
		r.fail("clear.targets_separated", "an unknown clear target was accepted", evidence)
	default:
		r.pass("clear.targets_separated",
			"clear badges marks authorized events seen while keeping notifications; clear notifications removes notifications independently without deleting the event", evidence)
	}
}

// ---------------------------------------------------------------------------
// direct and channel messaging
// ---------------------------------------------------------------------------

func (r *runner) checkMessaging(e *env, f *fixture) {
	if !r.group("message.transport") {
		return
	}
	if f.sessA == "" || f.sessB == "" {
		r.unconfirmed("message.direct_cross_session", "sessions are missing")
		r.unconfirmed("message.removed_targets_refused", "sessions are missing")
		r.unconfirmed("message.schema_strict_refusal", "sessions are missing")
		r.unconfirmed("message.business_kv_and_large_int_lossless", "sessions are missing")
		r.unconfirmed("message.operation_id_dedup_and_repeat", "sessions are missing")
		r.unconfirmed("message.target_inbox_resolution", "sessions are missing")
		return
	}

	// 1. message.direct_cross_session: the five-parameter send reaches exactly the
	// receiver's default Inbox address, carrying the gateway-stamped sender
	// identity and reply address, and nothing is delivered to the sender.
	directReq := map[string]any{
		"format":  "amg.message.v1",
		"target":  "session." + f.sessB,
		"title":   "Direct ping",
		"content": "direct-ping",
		"data":    map[string]any{"note": "hello"},
	}
	raw, err := e.tool(f.sessA, "amg_send", directReq)
	if err != nil {
		r.fail("message.direct_cross_session", "amg_send direct failed: "+err.Error(), nil)
		return
	}
	var direct wireEvent
	if err := json.Unmarshal(raw, &direct); err != nil {
		r.fail("message.direct_cross_session", "decode sent message: "+err.Error(), nil)
		return
	}
	if direct.ID == "" {
		r.fail("message.direct_cross_session", "the send returned no event id: "+string(raw), nil)
		return
	}
	bPage, err := e.appEvents(f.sessB, "inbox", "")
	if err != nil {
		r.fail("message.direct_cross_session", "read session B events: "+err.Error(), nil)
		return
	}
	aPage, err := e.appEvents(f.sessA, "inbox", "")
	if err != nil {
		r.fail("message.direct_cross_session", "read session A events: "+err.Error(), nil)
		return
	}
	delivered := hasEvent(bPage, direct.ID)
	leaked := hasEvent(aPage, direct.ID)
	opened, openErr := e.openEvent(f.sessB, direct.ID)
	var directData struct {
		Format  string `json:"format"`
		InboxID string `json:"inbox_id"`
		From    string `json:"from"`
		Message struct {
			Title   string          `json:"title"`
			Content string          `json:"content"`
			Data    json.RawMessage `json:"data"`
		} `json:"message"`
	}
	dataErr := json.Unmarshal(opened.Data, &directData)
	evidence := map[string]any{
		"event_id":            direct.ID,
		"app_id":              opened.AppID,
		"channel":             opened.Channel,
		"reply_to":            opened.ReplyTo,
		"delivered_to_b":      delivered,
		"delivered_to_sender": leaked,
		"format":              directData.Format,
		"from":                directData.From,
		"inbox_id":            directData.InboxID,
		"content":             directData.Message.Content,
		"title":               directData.Message.Title,
		"open_error":          errText(openErr),
	}
	switch {
	case openErr != nil:
		r.fail("message.direct_cross_session", "amg_open the delivered event: "+openErr.Error(), evidence)
	case !delivered || leaked:
		r.fail("message.direct_cross_session", fmt.Sprintf("delivered=%v leaked_to_sender=%v", delivered, leaked), evidence)
	case dataErr != nil:
		r.fail("message.direct_cross_session", "decode event.data envelope: "+dataErr.Error(), evidence)
	case opened.AppID != "inbox" || opened.Channel != "session."+f.sessB:
		r.fail("message.direct_cross_session", fmt.Sprintf("event headers must name the default address, got app=%q channel=%q", opened.AppID, opened.Channel), evidence)
	case opened.ReplyTo != "session."+f.sessA:
		r.fail("message.direct_cross_session", fmt.Sprintf("reply_to must be the sender's default address, got %q", opened.ReplyTo), evidence)
	case directData.Format != "amg.message.v1":
		r.fail("message.direct_cross_session", fmt.Sprintf("event.data.format must be amg.message.v1, got %q", directData.Format), evidence)
	case directData.From != f.sessA:
		r.fail("message.direct_cross_session", fmt.Sprintf("event.data.from must be authenticated sender %q, got %q", f.sessA, directData.From), evidence)
	case directData.InboxID != "session."+f.sessB:
		r.fail("message.direct_cross_session", fmt.Sprintf("event.data.inbox_id must be %q, got %q", "session."+f.sessB, directData.InboxID), evidence)
	case directData.Message.Content != "direct-ping":
		r.fail("message.direct_cross_session", fmt.Sprintf("event.data.message.content mismatch: got %q", directData.Message.Content), evidence)
	default:
		r.pass("message.direct_cross_session", "a five-parameter send reached only the receiver's default Inbox address with an immutable system from and reply address", evidence)
	}

	// 2. message.removed_targets_refused: the channel broadcast and the bare
	// session id were removed with the agent_message App. Both are refused, and
	// the bare-id refusal names the address that replaces it.
	channelEvidence := map[string]any{}
	unrefusedChannel := []string{}
	for _, probe := range []struct{ tag, target string }{
		{"channel broadcast", "channel:smoke.team"},
		{"bare session id", f.sessB},
	} {
		if _, err := e.tool(f.sessB, "amg_send", map[string]any{"format": "amg.message.v1", "target": probe.target, "content": "channel-ping"}); err == nil {
			unrefusedChannel = append(unrefusedChannel, probe.tag)
			channelEvidence[probe.tag] = "unexpectedly succeeded"
		} else {
			channelEvidence[probe.tag] = err.Error()
		}
	}
	if msg, _ := channelEvidence["bare session id"].(string); !strings.Contains(msg, "session."+f.sessB) {
		unrefusedChannel = append(unrefusedChannel, "bare session id guidance")
	}
	if len(unrefusedChannel) > 0 {
		r.fail("message.removed_targets_refused", fmt.Sprintf("the removed agent_message targets were not refused as required: %s", strings.Join(unrefusedChannel, ", ")), channelEvidence)
	} else {
		r.pass("message.removed_targets_refused", "channel:<name> and a bare session id are refused, and the bare-id refusal names session.<id> instead", channelEvidence)
	}

	// 3. message.schema_strict_refusal: legacy parameters and invalid data are strictly refused
	refusalEvidence := map[string]any{}
	refusalProbes := []struct {
		tag  string
		args map[string]any
	}{
		{"legacy_mentions", map[string]any{"format": "amg.message.v1", "target": "session." + f.sessB, "content": "ping", "mentions": []string{f.sessA}}},
		{"legacy_app", map[string]any{"format": "amg.message.v1", "target": "session." + f.sessB, "content": "ping", "app": "agent_message"}},
		{"legacy_channel", map[string]any{"format": "amg.message.v1", "target": "session." + f.sessB, "content": "ping", "channel": "smoke.team"}},
		{"legacy_dedup_key", map[string]any{"format": "amg.message.v1", "target": "session." + f.sessB, "content": "ping", "dedup_key": "some-key"}},
		{"legacy_from", map[string]any{"format": "amg.message.v1", "target": "session." + f.sessB, "content": "ping", "from": f.sessA}},
		{"invalid_data_scalar", map[string]any{"format": "amg.message.v1", "target": "session." + f.sessB, "content": "ping", "data": 123}},
		{"invalid_data_string", map[string]any{"format": "amg.message.v1", "target": "session." + f.sessB, "content": "ping", "data": "not-an-object"}},
		{"invalid_data_array", map[string]any{"format": "amg.message.v1", "target": "session." + f.sessB, "content": "ping", "data": []any{1, 2}}},
		{"missing_format", map[string]any{"target": "session." + f.sessB, "content": "ping"}},
		{"bad_format", map[string]any{"format": "invalid.format.v2", "target": "session." + f.sessB, "content": "ping"}},
		{"missing_target", map[string]any{"format": "amg.message.v1", "content": "ping"}},
		{"missing_content", map[string]any{"format": "amg.message.v1", "target": "session." + f.sessB}},
	}
	unrefused := []string{}
	for _, p := range refusalProbes {
		_, err := e.tool(f.sessA, "amg_send", p.args)
		if err == nil {
			unrefused = append(unrefused, p.tag)
			refusalEvidence[p.tag] = "unexpectedly succeeded"
		} else {
			refusalEvidence[p.tag] = "refused: " + err.Error()
		}
	}
	if len(unrefused) > 0 {
		r.fail("message.schema_strict_refusal", fmt.Sprintf("amg_send failed to refuse invalid/legacy parameters: %s", strings.Join(unrefused, ", ")), refusalEvidence)
	} else {
		r.pass("message.schema_strict_refusal", "amg_send strictly refused all legacy parameters (app, channel, dedup_key, mentions, from), invalid data shapes, and invalid/missing format", refusalEvidence)
	}

	// 4. message.business_kv_and_large_int_lossless: business same-name keys and big int (>2^53) lossless
	const bigIntVal = 9007199254740993 // 2^53 + 1
	bizReq := map[string]any{
		"format":  "amg.message.v1",
		"target":  "session." + f.sessB,
		"title":   "Lossless KV",
		"content": "lossless-content",
		"data": map[string]any{
			"from":     "biz-from-custom",
			"target":   "biz-target-custom",
			"inbox_id": "biz-inbox-custom",
			"mentions": []string{"biz-mention-custom"},
			"big_int":  bigIntVal,
			"nested":   map[string]any{"ready": true, "score": 99.5},
		},
	}
	bizSendRaw, err := e.tool(f.sessA, "amg_send", bizReq)
	if err != nil {
		r.fail("message.business_kv_and_large_int_lossless", "amg_send with business KV and big int failed: "+err.Error(), nil)
		return
	}
	var bizEvent wireEvent
	if err := json.Unmarshal(bizSendRaw, &bizEvent); err != nil {
		r.fail("message.business_kv_and_large_int_lossless", "decode sent message: "+err.Error(), nil)
		return
	}
	bizOpened, bizOpenErr := e.openEvent(f.sessB, bizEvent.ID)
	var rawDataMap map[string]any
	_ = json.Unmarshal(bizOpened.Data, &rawDataMap)
	msgMap, _ := rawDataMap["message"].(map[string]any)
	msgDataMap, _ := msgMap["data"].(map[string]any)

	sysFrom, _ := rawDataMap["from"].(string)
	sysInboxID, _ := rawDataMap["inbox_id"].(string)
	bizFrom, _ := msgDataMap["from"].(string)
	bizTarget, _ := msgDataMap["target"].(string)
	bizInboxID, _ := msgDataMap["inbox_id"].(string)
	hasBigIntString := strings.Contains(string(bizOpened.Data), "9007199254740993")
	losslessEvidence := map[string]any{
		"event_id":           bizEvent.ID,
		"system_from":        sysFrom,
		"system_inbox_id":    sysInboxID,
		"biz_from":           bizFrom,
		"biz_target":         bizTarget,
		"biz_inbox_id":       bizInboxID,
		"raw_data":           string(bizOpened.Data),
		"has_big_int_string": hasBigIntString,
		"open_error":         errText(bizOpenErr),
	}
	switch {
	case bizOpenErr != nil:
		r.fail("message.business_kv_and_large_int_lossless", "amg_open the business event: "+bizOpenErr.Error(), losslessEvidence)
	case sysFrom != f.sessA:
		r.fail("message.business_kv_and_large_int_lossless", fmt.Sprintf("system from was overwritten by business data (got %q, want %q)", sysFrom, f.sessA), losslessEvidence)
	case sysInboxID != "session."+f.sessB:
		r.fail("message.business_kv_and_large_int_lossless", fmt.Sprintf("system inbox_id was overwritten by business data (got %q, want %q)", sysInboxID, "session."+f.sessB), losslessEvidence)
	case bizFrom != "biz-from-custom":
		r.fail("message.business_kv_and_large_int_lossless", fmt.Sprintf("business from was lost or mangled: got %q", bizFrom), losslessEvidence)
	case bizTarget != "biz-target-custom":
		r.fail("message.business_kv_and_large_int_lossless", fmt.Sprintf("business target was lost or mangled: got %q", bizTarget), losslessEvidence)
	case bizInboxID != "biz-inbox-custom":
		r.fail("message.business_kv_and_large_int_lossless", fmt.Sprintf("business inbox_id was lost or mangled: got %q", bizInboxID), losslessEvidence)
	case !hasBigIntString:
		r.fail("message.business_kv_and_large_int_lossless", "large integer (>2^53) was truncated or lost precision in JSON payload", losslessEvidence)
	default:
		r.pass("message.business_kv_and_large_int_lossless", "business same-name KV fields are preserved under message.data without overwriting system fields, and >2^53 integers remain lossless", losslessEvidence)
	}

	// 5. message.operation_id_dedup_and_repeat: same content with a different
	// operation ID creates distinct events; the same operation ID deduplicates.
	opContent := "op-dedup-probe-" + strconv.FormatInt(time.Now().UnixNano(), 10)
	opReq := map[string]any{
		"format":  "amg.message.v1",
		"target":  "session." + f.sessB,
		"content": opContent,
	}
	evOp1, errOp1 := e.sendMessageWithOp(f.sessA, opReq, "smoke-op-1")
	evOp2, errOp2 := e.sendMessageWithOp(f.sessA, opReq, "smoke-op-2")
	evOp1Dup, errOp1Dup := e.sendMessageWithOp(f.sessA, opReq, "smoke-op-1")

	// Also test CLI tool with --operation-id
	cliOut1, cliErr1 := e.cli("tool", "amg_send", "--session", f.sessA, "--operation-id", "smoke-cli-op-1", "--url", e.gw.url,
		"--json", string(mustJSON(opReq)))
	cliOut2, cliErr2 := e.cli("tool", "amg_send", "--session", f.sessA, "--operation-id", "smoke-cli-op-1", "--url", e.gw.url,
		"--json", string(mustJSON(opReq)))
	var cliEv1, cliEv2 wireEvent
	if cliErr1 == nil {
		_ = json.Unmarshal(cliOut1, &cliEv1)
	}
	if cliErr2 == nil {
		_ = json.Unmarshal(cliOut2, &cliEv2)
	}

	opEvidence := map[string]any{
		"op1_id":      evOp1.ID,
		"op2_id":      evOp2.ID,
		"op1_dup_id":  evOp1Dup.ID,
		"cli1_id":     cliEv1.ID,
		"cli2_id":     cliEv2.ID,
		"err_op1":     errText(errOp1),
		"err_op2":     errText(errOp2),
		"err_op1_dup": errText(errOp1Dup),
		"cli_err1":    errText(cliErr1),
		"cli_err2":    errText(cliErr2),
	}
	switch {
	case errOp1 != nil || errOp2 != nil || errOp1Dup != nil:
		r.fail("message.operation_id_dedup_and_repeat", "operation ID HTTP probes failed: "+errText(errOp1)+errText(errOp2)+errText(errOp1Dup), opEvidence)
	case evOp1.ID == evOp2.ID:
		r.fail("message.operation_id_dedup_and_repeat", fmt.Sprintf("same content with different operation IDs incorrectly deduplicated into same event %q", evOp1.ID), opEvidence)
	case evOp1Dup.ID != evOp1.ID:
		r.fail("message.operation_id_dedup_and_repeat", fmt.Sprintf("same operation ID produced a new event %q instead of original %q", evOp1Dup.ID, evOp1.ID), opEvidence)
	case cliErr1 != nil || cliErr2 != nil:
		r.fail("message.operation_id_dedup_and_repeat", "CLI --operation-id tool call failed: "+errText(cliErr1)+errText(cliErr2), opEvidence)
	case cliEv1.ID != cliEv2.ID || cliEv1.ID == "":
		r.fail("message.operation_id_dedup_and_repeat", fmt.Sprintf("CLI --operation-id repeated call did not return same event: cli1=%q cli2=%q", cliEv1.ID, cliEv2.ID), opEvidence)
	default:
		r.pass("message.operation_id_dedup_and_repeat", "identical content with different operation IDs creates distinct events; identical operation ID deduplicates stably via Idempotency-Key and CLI --operation-id", opEvidence)
	}

	// 6. message.target_inbox_resolution: target resolves inbox.<id> or bare resource ID
	inboxCreateRaw, inboxCreateErr := e.toolAuthorizedValue(f.sessA, "amg_inbox_create", map[string]any{"name": "Smoke Message Inbox Target"}, "")
	if inboxCreateErr != nil {
		r.fail("message.target_inbox_resolution", "amg_inbox_create failed: "+inboxCreateErr.Error(), nil)
		return
	}
	var targetInbox wireInboxCreate
	if err := json.Unmarshal(inboxCreateRaw, &targetInbox); err != nil {
		r.fail("message.target_inbox_resolution", "decode amg_inbox_create: "+err.Error(), nil)
		return
	}
	// Send to "inbox." + ID
	inboxSendRaw, inboxSendErr := e.tool(f.sessA, "amg_send", map[string]any{
		"format":  "amg.message.v1",
		"target":  "inbox." + targetInbox.Inbox.ID,
		"content": "inbox-target-msg-prefixed",
	})
	// Send to bare ID
	bareSendRaw, bareSendErr := e.tool(f.sessA, "amg_send", map[string]any{
		"format":  "amg.message.v1",
		"target":  targetInbox.Inbox.ID,
		"content": "inbox-target-msg-bare",
	})
	var inboxEv, bareEv wireEvent
	_ = json.Unmarshal(inboxSendRaw, &inboxEv)
	_ = json.Unmarshal(bareSendRaw, &bareEv)
	targetResolutionEvidence := map[string]any{
		"inbox_id":          targetInbox.Inbox.ID,
		"prefixed_send_err": errText(inboxSendErr),
		"bare_send_err":     errText(bareSendErr),
		"prefixed_app_id":   inboxEv.AppID,
		"bare_app_id":       bareEv.AppID,
		"prefixed_event_id": inboxEv.ID,
		"bare_event_id":     bareEv.ID,
	}
	switch {
	case inboxSendErr != nil || bareSendErr != nil:
		r.fail("message.target_inbox_resolution", "target resolution probe failed: "+errText(inboxSendErr)+errText(bareSendErr), targetResolutionEvidence)
	case inboxEv.AppID != "inbox" || bareEv.AppID != "inbox":
		r.fail("message.target_inbox_resolution", fmt.Sprintf("target did not resolve to inbox app (prefixed=%q bare=%q)", inboxEv.AppID, bareEv.AppID), targetResolutionEvidence)
	default:
		r.pass("message.target_inbox_resolution", "amg_send target successfully resolved both inbox.<id> and bare resource ID to the inbox application", targetResolutionEvidence)
	}
}

// ---------------------------------------------------------------------------
// session lifecycle
// ---------------------------------------------------------------------------

func (r *runner) checkSessionLifecycle(e *env, f *fixture) {
	if !r.group("session.lifecycle") {
		return
	}
	if f.sessA == "" || f.githubOpened == "" {
		r.unconfirmed("lifecycle.reconnect_retains_history", "session A is missing")
		r.unconfirmed("lifecycle.end_invalidates_subscriptions", "session A is missing")
		return
	}
	// Reconnect: the same ID reconnects as an active session and keeps history.
	if _, err := e.registerSession(f.sessA, "Smoke Session A (reconnected)"); err != nil {
		r.fail("lifecycle.reconnect_retains_history", "reconnect failed: "+err.Error(), nil)
		return
	}
	subs, _ := e.uiSubscribers()
	status := ""
	for _, sub := range subs {
		if sub.ID == f.sessA {
			status = sub.Status
		}
	}
	detail, err := e.uiDetail(f.sessA, f.githubOpened)
	if err != nil {
		r.fail("lifecycle.reconnect_retains_history", "read history after reconnect: "+err.Error(), nil)
		return
	}
	subscriptions, _ := e.uiSubscriptions(f.sessA)
	evidence := map[string]any{"status": status, "seen_preserved": detail.State.Seen, "subscriptions": len(subscriptions)}
	if status != "active" || !detail.State.Seen || len(subscriptions) == 0 {
		r.fail("lifecycle.reconnect_retains_history",
			fmt.Sprintf("reconnect must stay active and keep seen state and subscriptions (status=%q seen=%v subs=%d)", status, detail.State.Seen, len(subscriptions)), evidence)
	} else {
		r.pass("lifecycle.reconnect_retains_history",
			"reconnecting the same session ID kept it active with its seen state and subscriptions", evidence)
	}

	// Explicit end: temporary subscriptions become invalid and stop new intake.
	const ended = "smoke-sess-ended"
	if _, err := e.registerSession(ended, "Smoke Session (to be ended)"); err != nil {
		r.fail("lifecycle.end_invalidates_subscriptions", "register session to end: "+err.Error(), nil)
		return
	}
	if _, err := e.subscribe(ended, inSessionArgs("github", false, []any{eqCondition("data.action", "opened")})); err != nil {
		r.fail("lifecycle.end_invalidates_subscriptions", "subscribe session to end: "+err.Error(), nil)
		return
	}
	first, _, _, err := e.postWebhook(githubPullRequestPayload("opened", 31, "arcadia/amg", "Before end"),
		githubHeaders("pull_request", "smoke-gh-before-end"))
	if err != nil {
		r.fail("lifecycle.end_invalidates_subscriptions", "ingest before end: "+err.Error(), nil)
		return
	}
	badgesBefore, _ := e.uiBadges(ended)
	unreadBefore, _ := badgeFor(badgesBefore, "github")
	if err := e.endSession(ended); err != nil {
		r.fail("lifecycle.end_invalidates_subscriptions", "end session: "+err.Error(), nil)
		return
	}
	subscriptions, _ = e.uiSubscriptions(ended)
	afterEnd, _, _, err := e.postWebhook(githubPullRequestPayload("opened", 32, "arcadia/amg", "After end"),
		githubHeaders("pull_request", "smoke-gh-after-end"))
	if err != nil {
		r.fail("lifecycle.end_invalidates_subscriptions", "ingest after end: "+err.Error(), nil)
		return
	}
	page, _ := e.uiEvents(ended, "github", 50)
	badgesAfter, _ := e.uiBadges(ended)
	unreadAfter, _ := badgeFor(badgesAfter, "github")
	keptOld := hasEvent(page, first.ID)
	receivedNew := hasEvent(page, afterEnd.ID)

	// An ended session is never revived: re-registering the same id must be
	// refused, the state must stay ended with its history kept and its
	// temporary subscriptions still gone. New work uses a new id.
	refuseStatus, refuseBody, refuseErr := e.registerSessionRaw(ended, "Smoke Session (re-registered)")
	refuseText := errorText(refuseBody)
	stillEnded := false
	subsAfterRefusal, _ := e.uiSubscribers()
	for _, sub := range subsAfterRefusal {
		if sub.ID == ended {
			stillEnded = sub.Status == "ended"
		}
	}
	subscriptionsAfter, _ := e.uiSubscriptions(ended)
	historyAfter, _ := e.uiEvents(ended, "github", 50)
	historyKept := hasEvent(historyAfter, first.ID)
	fresh, freshErr := e.registerSession("smoke-sess-ended-next", "Smoke Session (new id)")
	evidence = map[string]any{
		"subscriptions_after_end":     len(subscriptions),
		"reregister_status":           refuseStatus,
		"reregister_error":            refuseText,
		"reregister_transport_error":  errText(refuseErr),
		"state_still_ended":           stillEnded,
		"subscriptions_after_refusal": len(subscriptionsAfter),
		"history_kept":                historyKept,
		"unread_before_end":           unreadBefore,
		"unread_after_end":            unreadAfter,
		"kept_history":                keptOld,
		"received_event_after_end":    receivedNew,
		"new_session_id":              fresh.ID,
		"new_session_status":          fresh.Status,
		"new_session_error":           errText(freshErr),
	}
	switch {
	case len(subscriptions) != 0 || !keptOld || receivedNew || unreadBefore != 1 || unreadAfter != 1:
		r.fail("lifecycle.end_invalidates_subscriptions",
			fmt.Sprintf("ending a session must drop its temporary subscriptions and stop new intake (subs=%d kept=%v newIntake=%v unread=%d->%d)",
				len(subscriptions), keptOld, receivedNew, unreadBefore, unreadAfter), evidence)
	case refuseErr != nil:
		r.fail("lifecycle.end_invalidates_subscriptions",
			"re-registering an ended session failed at the transport level: "+refuseErr.Error(), evidence)
	case refuseStatus != 400:
		r.fail("lifecycle.end_invalidates_subscriptions",
			fmt.Sprintf("re-registering an ended session must be refused with HTTP 400, got %d: %s", refuseStatus, refuseText), evidence)
	case !strings.Contains(strings.ToLower(refuseText), "ended"):
		r.fail("lifecycle.end_invalidates_subscriptions",
			"the refusal does not name the ended session state: "+refuseText, evidence)
	case !stillEnded:
		r.fail("lifecycle.end_invalidates_subscriptions", "the refused re-registration changed the session state away from ended", evidence)
	case len(subscriptionsAfter) != 0:
		r.fail("lifecycle.end_invalidates_subscriptions", "the refused re-registration restored temporary subscriptions", evidence)
	case !historyKept:
		r.fail("lifecycle.end_invalidates_subscriptions", "the ended session lost its history", evidence)
	case freshErr != nil || fresh.Status != "active" || fresh.ID == ended:
		r.fail("lifecycle.end_invalidates_subscriptions",
			fmt.Sprintf("new work must use a new session id (status=%q id=%q err=%v)", fresh.Status, fresh.ID, freshErr), evidence)
	default:
		r.pass("lifecycle.end_invalidates_subscriptions",
			"an explicit end dropped the temporary subscription, stopped new intake, kept history, refused to revive the ended id and accepted a new id", evidence)
	}
}

// ---------------------------------------------------------------------------
// dedup
// ---------------------------------------------------------------------------

func (r *runner) checkDedup(e *env, f *fixture) {
	if !r.group("dedup.stability") {
		return
	}
	if f.sessA == "" || f.githubOpened == "" {
		r.unconfirmed("dedup.repeat_delivery_stable", "session A or the github event is missing")
		return
	}
	before, _ := e.uiBadges(f.sessA)
	unreadBefore, _ := badgeFor(before, "github")
	pageBefore, err := e.uiEvents(f.sessA, "github", 100)
	if err != nil {
		r.fail("dedup.repeat_delivery_stable", "read events before re-delivery: "+err.Error(), nil)
		return
	}
	event, _, _, err := e.postWebhook(githubPullRequestPayload("opened", 7, "arcadia/amg", "Add blackbox smoke 黑盒分页校验"),
		githubHeaders("pull_request", "smoke-gh-opened"))
	if err != nil {
		r.fail("dedup.repeat_delivery_stable", "re-deliver webhook: "+err.Error(), nil)
		return
	}
	after, _ := e.uiBadges(f.sessA)
	unreadAfter, _ := badgeFor(after, "github")
	pageAfter, _ := e.uiEvents(f.sessA, "github", 100)
	evidence := map[string]any{
		"original_event":    f.githubOpened,
		"redelivered_event": event.ID,
		"received_at_equal": event.ReceivedAt.Equal(f.githubOpenedAt),
		"unread_before":     unreadBefore,
		"unread_after":      unreadAfter,
		"events_before":     len(pageBefore.Events),
		"events_after":      len(pageAfter.Events),
	}
	switch {
	case event.ID != f.githubOpened:
		r.fail("dedup.repeat_delivery_stable", "re-delivery created a second event instead of returning the original", evidence)
	case !event.ReceivedAt.Equal(f.githubOpenedAt):
		r.fail("dedup.repeat_delivery_stable", "re-delivery refreshed the receive timestamp", evidence)
	case unreadAfter != unreadBefore || len(pageAfter.Events) != len(pageBefore.Events):
		r.fail("dedup.repeat_delivery_stable", "re-delivery changed per-subscriber state", evidence)
	default:
		r.pass("dedup.repeat_delivery_stable",
			"a repeated delivery returns the original event with an unchanged receive time and unchanged state", evidence)
	}
}

// ---------------------------------------------------------------------------
// SSE
// ---------------------------------------------------------------------------

func (r *runner) checkSSE(e *env) {
	if !r.group("stream.sse") {
		return
	}
	frames, err := e.readSSE(8*time.Second, 6)
	evidence := map[string]any{"frames": frames, "error": ""}
	if err != nil {
		evidence["error"] = err.Error()
	}
	dataFrames := 0
	for _, line := range frames {
		if strings.HasPrefix(line, "data:") {
			dataFrames++
		}
	}
	if dataFrames == 0 {
		r.fail("sse.data_frames", fmt.Sprintf("no data frame observed on /api/v1/stream (err=%v)", err), evidence)
		return
	}
	r.pass("sse.data_frames", fmt.Sprintf("/api/v1/stream emitted %d data frames in the observed window", dataFrames), evidence)
}

func (e *env) readSSE(timeout time.Duration, maxLines int) ([]string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, e.gw.url+"/api/v1/stream", nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "text/event-stream")
	resp, err := e.gw.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("stream status %d", resp.StatusCode)
	}
	var lines []string
	scanner := bufio.NewScanner(resp.Body)
	for scanner.Scan() {
		lines = append(lines, scanner.Text())
		if len(lines) >= maxLines {
			return lines, nil
		}
	}
	if err := scanner.Err(); err != nil && len(lines) == 0 {
		return lines, err
	}
	return lines, nil
}

// ---------------------------------------------------------------------------
// MCP transports
// ---------------------------------------------------------------------------

type headerTransport struct {
	base    http.RoundTripper
	headers map[string]string
}

func (h *headerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	cloned := req.Clone(req.Context())
	for k, v := range h.headers {
		cloned.Header.Set(k, v)
	}
	return h.base.RoundTrip(cloned)
}

func connectRemoteMCP(ctx context.Context, endpoint, session string) (*mcp.ClientSession, error) {
	client := mcp.NewClient(&mcp.Implementation{Name: "amg-smoke", Version: "0.1.0"}, nil)
	transport := &mcp.StreamableClientTransport{
		Endpoint:             endpoint,
		HTTPClient:           &http.Client{Transport: &headerTransport{base: http.DefaultTransport, headers: map[string]string{"X-AMG-Session-ID": session}}},
		DisableStandaloneSSE: true,
		MaxRetries:           -1,
	}
	return client.Connect(ctx, transport, nil)
}

func connectStdioMCP(ctx context.Context, bin, gatewayURL, session string) (*mcp.ClientSession, error) {
	client := mcp.NewClient(&mcp.Implementation{Name: "amg-smoke", Version: "0.1.0"}, nil)
	transport := &mcp.CommandTransport{Command: exec.Command(bin, "mcp", "--url", gatewayURL, "--session", session)}
	return client.Connect(ctx, transport, nil)
}

func mcpToolNames(session *mcp.ClientSession) ([]string, error) {
	result, err := session.ListTools(context.Background(), &mcp.ListToolsParams{})
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(result.Tools))
	for _, tool := range result.Tools {
		names = append(names, tool.Name)
	}
	sort.Strings(names)
	return names, nil
}

func mcpText(result *mcp.CallToolResult) string {
	var b strings.Builder
	for _, content := range result.Content {
		if text, ok := content.(*mcp.TextContent); ok {
			b.WriteString(text.Text)
		}
	}
	return b.String()
}

func mcpToolValue(session *mcp.ClientSession, name string, args map[string]any) (any, error) {
	result, err := session.CallTool(context.Background(), &mcp.CallToolParams{Name: name, Arguments: args})
	if err != nil {
		return nil, err
	}
	if result.IsError {
		return nil, fmt.Errorf("mcp tool %s reported an error: %s", name, mcpText(result))
	}
	var value any
	if err := json.Unmarshal([]byte(mcpText(result)), &value); err != nil {
		return nil, fmt.Errorf("decode mcp tool %s result: %w", name, err)
	}
	return value, nil
}

func toolSetMatches(names []string) (bool, string) {
	want := append([]string{}, canonicalTools...)
	sort.Strings(want)
	if len(names) != len(want) {
		return false, fmt.Sprintf("exposed %d tools %v, expected %d %v", len(names), names, len(want), want)
	}
	for i := range want {
		if names[i] != want[i] {
			return false, fmt.Sprintf("tool set mismatch at %d: got %q want %q (all: %v)", i, names[i], want[i], names)
		}
	}
	return true, fmt.Sprintf("%d tools: %s", len(names), strings.Join(names, ","))
}

func (r *runner) checkMCP(e *env, f *fixture) {
	if !r.group("mcp.transport") {
		return
	}
	if f.sessA == "" {
		r.unconfirmed("mcp.remote_initialize_tools_list_call", "session A is missing")
		r.unconfirmed("mcp.stdio_initialize_tools_list_call", "session A is missing")
		r.unconfirmed("cli.tool_call_matches_other_transports", "session A is missing")
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), mcpTimeout)
	defer cancel()

	remote, err := connectRemoteMCP(ctx, e.gw.url+"/mcp", f.sessA)
	if err != nil {
		r.fail("mcp.remote_initialize_tools_list_call", "remote MCP initialize over /mcp failed: "+err.Error(), nil)
	} else {
		defer func() { _ = remote.Close() }()
		names, err := mcpToolNames(remote)
		if err != nil {
			r.fail("mcp.remote_initialize_tools_list_call", "remote MCP tools/list failed: "+err.Error(), nil)
		} else if ok, detail := toolSetMatches(names); !ok {
			r.fail("mcp.remote_initialize_tools_list_call", "remote MCP tools/list mismatch: "+detail, nil)
		} else {
			value, err := mcpToolValue(remote, "amg_apps", map[string]any{})
			if err != nil {
				r.fail("mcp.remote_initialize_tools_list_call", "remote MCP tools/call failed: "+err.Error(), nil)
			} else {
				r.pass("mcp.remote_initialize_tools_list_call",
					"remote streamable HTTP MCP initialized, listed "+detail+" and called amg_apps",
					map[string]any{"tool_count": len(names), "apps": value})
			}
		}
	}

	stdioCtx, stdioCancel := context.WithTimeout(context.Background(), mcpTimeout)
	defer stdioCancel()
	stdio, err := connectStdioMCP(stdioCtx, e.bin, e.gw.url, f.sessA)
	if err != nil {
		r.fail("mcp.stdio_initialize_tools_list_call", "stdio MCP (`amg mcp`) initialize failed: "+err.Error(), nil)
	} else {
		defer func() { _ = stdio.Close() }()
		names, err := mcpToolNames(stdio)
		if err != nil {
			r.fail("mcp.stdio_initialize_tools_list_call", "stdio MCP tools/list failed: "+err.Error(), nil)
		} else if ok, detail := toolSetMatches(names); !ok {
			r.fail("mcp.stdio_initialize_tools_list_call", "stdio MCP tools/list mismatch: "+detail, nil)
		} else {
			value, err := mcpToolValue(stdio, "amg_apps", map[string]any{})
			if err != nil {
				r.fail("mcp.stdio_initialize_tools_list_call", "stdio MCP tools/call failed: "+err.Error(), nil)
			} else {
				r.pass("mcp.stdio_initialize_tools_list_call",
					"stdio MCP initialized, listed "+detail+" and called amg_apps",
					map[string]any{"tool_count": len(names), "apps": value})
			}
		}
	}

	httpValue, httpErr := e.toolValue(f.sessA, "amg_apps", nil)
	cliOut, cliErr := e.cli("tool", "amg_apps", "--url", e.gw.url, "--session", f.sessA, "--json", "{}")
	var cliValue any
	if cliErr == nil {
		cliErr = json.Unmarshal(cliOut, &cliValue)
	}
	// A tool call without a session header must be refused.
	status, body, err := e.postJSON("/api/v1/tools/amg_apps", map[string]any{}, nil)
	noSession := ""
	if err == nil && status >= 300 {
		noSession = errorText(body)
	}
	evidence := map[string]any{
		"http_error":      errText(httpErr),
		"cli_error":       errText(cliErr),
		"http_equals_cli": httpErr == nil && cliErr == nil && sameJSON(httpValue, cliValue),
		"missing_header":  noSession,
	}
	switch {
	case httpErr != nil:
		r.fail("cli.tool_call_matches_other_transports", "gateway HTTP tool call failed: "+httpErr.Error(), evidence)
	case cliErr != nil:
		r.fail("cli.tool_call_matches_other_transports", "`amg tool` failed: "+cliErr.Error(), evidence)
	case !sameJSON(httpValue, cliValue):
		r.fail("cli.tool_call_matches_other_transports", "`amg tool amg_apps` disagrees with the HTTP tool result", evidence)
	case noSession == "":
		r.fail("cli.tool_call_matches_other_transports", "a tool call without X-AMG-Session-ID was accepted", evidence)
	default:
		r.pass("cli.tool_call_matches_other_transports",
			"the CLI, HTTP and both MCP transports share one tool implementation, and a missing session is refused", evidence)
	}
}

func errText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// ---------------------------------------------------------------------------
// external plugins
// ---------------------------------------------------------------------------

func (e *env) pluginByID(id string) (wirePlugin, error) {
	plugins, err := e.uiPlugins()
	if err != nil {
		return wirePlugin{}, err
	}
	for _, plugin := range plugins {
		if plugin.ID == id {
			return plugin, nil
		}
	}
	return wirePlugin{}, fmt.Errorf("plugin %q is not installed", id)
}

// sentryIssuePayload builds the documented Sentry issue webhook body
// (Sentry-Hook-Resource: issue): action, data.issue and installation, with the
// issue fields the app declares.
func sentryIssuePayload(issueID, action, substatus, lastSeen, title, level string, userCount int) map[string]any {
	status := "unresolved"
	if action == "resolved" {
		status = "resolved"
	}
	return map[string]any{
		"action": action,
		"data": map[string]any{
			"issue": map[string]any{
				"id":            issueID,
				"shortId":       "AMG-SMOKE-1",
				"title":         title,
				"culprit":       "?(smoke)",
				"level":         level,
				"status":        status,
				"substatus":     substatus,
				"url":           "https://sentry.io/api/0/organizations/amg-smoke/issues/" + issueID + "/",
				"web_url":       "https://amg-smoke.sentry.io/issues/" + issueID + "/",
				"project_url":   "https://amg-smoke.sentry.io/issues/?project=1",
				"platform":      "go",
				"type":          "error",
				"issueType":     "error",
				"issueCategory": "error",
				"count":         "3",
				"userCount":     userCount,
				"firstSeen":     "2026-10-25T09:00:00Z",
				"lastSeen":      lastSeen,
				"metadata":      map[string]any{"title": title, "type": "error", "value": title},
				"project":       map[string]any{"id": "1", "name": "amg-smoke", "slug": "amg-smoke", "platform": "go"},
			},
		},
		"installation": map[string]any{"uuid": "smoke-installation"},
	}
}

func sentryPayload(id, title, level string) map[string]any {
	return sentryIssuePayload(id, "created", "new", "2026-10-25T09:00:00Z", title, level, 3)
}

// sentryHeaders builds the documented generic webhook headers for one Sentry
// delivery. The delivery id is the identity the plugin deduplicates on: a retry
// of the same delivery repeats it, while a new state transition is a new
// delivery with its own id.
func sentryHeaders(delivery string) map[string]string {
	return map[string]string{
		"Sentry-Hook-Resource":  "issue",
		"Sentry-Hook-Timestamp": "1700000000",
		"Sentry-Delivery":       delivery,
		"Request-ID":            "request-" + delivery,
	}
}

func (r *runner) checkPlugins(e *env, f *fixture) {
	if !r.group("plugin.external") {
		return
	}

	// ---- sentry app plugin -------------------------------------------------
	sentryInstalled := false
	if _, err := os.Stat(e.sentryDir); err != nil {
		r.failPrereq("plugin.sentry_install_and_recognize",
			fmt.Sprintf("example plugin %s is missing: %v", e.sentryDir, err),
			"the repository must ship examples/plugins/sentry_app", nil)
	} else if _, err := e.cli("plugin", "install", e.sentryDir, "--url", e.gw.url); err != nil {
		r.failPrereq("plugin.sentry_install_and_recognize", "amg plugin install failed: "+err.Error(),
			"the plugin package must start over stdio JSON-RPC (`go run main.go` needs the go toolchain)", nil)
	} else {
		plugin, err := e.pluginByID("sentry")
		if err != nil {
			r.fail("plugin.sentry_install_and_recognize", err.Error(), nil)
		} else if !plugin.Enabled || len(plugin.Apps) == 0 {
			r.fail("plugin.sentry_install_and_recognize",
				fmt.Sprintf("installed plugin is enabled=%v with %d apps (error=%q)", plugin.Enabled, len(plugin.Apps), plugin.Error),
				map[string]any{"plugin": plugin})
		} else {
			sentryInstalled = true
			if _, err := e.subscribe(f.sessB, inSessionArgs("sentry", false, nil)); err != nil {
				r.fail("plugin.sentry_install_and_recognize", "subscribe session B to the sentry app: "+err.Error(), nil)
			} else {
				event, _, _, err := e.postWebhook(sentryPayload("sentry-issue-1", "Smoke: unhandled panic in checkout", "fatal"), sentryHeaders("smoke-sentry-created"))
				if err != nil {
					r.fail("plugin.sentry_install_and_recognize", "sentry webhook failed: "+err.Error(), nil)
				} else {
					f.sentryEvent = event.ID
					evidence := map[string]any{
						"plugin_id":         plugin.ID,
						"apps":              len(plugin.Apps),
						"event_id":          event.ID,
						"app_id":            event.AppID,
						"type":              event.Type,
						"summary":           event.Summary,
						"merge_key":         event.MergeKey,
						"source_verified":   event.Source.Verified,
						"source_platform":   event.Source.Platform,
						"source_request_id": event.Source.Headers["Request-ID"],
					}
					switch {
					case event.AppID != "sentry":
						r.fail("plugin.sentry_install_and_recognize",
							fmt.Sprintf("sentry webhook was not attributed to the plugin app: app_id=%q", event.AppID), evidence)
					case event.Type != "issue.created":
						r.fail("plugin.sentry_install_and_recognize",
							fmt.Sprintf("the documented created action mapped to %q, want issue.created", event.Type), evidence)
					case event.MergeKey != "sentry:issue:sentry-issue-1":
						r.fail("plugin.sentry_install_and_recognize",
							"the merge key is not anchored on the Sentry issue identity: "+event.MergeKey, evidence)
					case event.Source.Verified:
						r.fail("plugin.sentry_install_and_recognize",
							"the event claims source verification although no signature was verified (FAC-35 is not implemented)", evidence)
					case event.Summary.Title == "" || event.Summary.Body == "":
						r.fail("plugin.sentry_install_and_recognize", "the normalized summary is empty", evidence)
					default:
						r.pass("plugin.sentry_install_and_recognize",
							"the sentry plugin was installed through the CLI and translated a documented issue webhook through its declared app", evidence)
					}
				}
			}
		}
	}

	if sentryInstalled && f.sessB != "" {
		validate := func(conditions []any) string {
			return e.toolErrorText(f.sessB, "amg_validate", map[string]any{
				"app_id":     "sentry",
				"conditions": conditions,
			})
		}
		valid := validate([]any{eqCondition("data.data.issue.level", "fatal")})
		invalid := validate([]any{eqCondition("data.data.issue.level", "bogus")})
		unknown := validate([]any{eqCondition("data.data.issue.missing", "x")})
		existsValid := validate([]any{opCondition("data.data.issue.id", "exists", true)})
		existsInvalid := validate([]any{opCondition("data.data.issue.id", "exists", "yes")})
		gteValid := validate([]any{opCondition("data.data.issue.userCount", "gte", 2)})
		lteValid := validate([]any{opCondition("data.data.issue.userCount", "lte", 10)})
		gteStringBound := validate([]any{opCondition("data.data.issue.userCount", "gte", "2")})
		prefixValid := validate([]any{opCondition("data.data.issue.title", "prefix", "Smoke")})
		prefixNumber := validate([]any{opCondition("data.data.issue.title", "prefix", 5)})
		actorNumeric := validate([]any{opCondition("data.actor.id", "eq", 42)})
		actorString := validate([]any{opCondition("data.actor.id", "eq", "app-42")})
		actorBoolean := validate([]any{opCondition("data.actor.id", "eq", true)})
		evidence := map[string]any{
			"valid_error":         valid,
			"invalid_enum_error":  invalid,
			"unknown_field_error": unknown,
			"exists_error":        existsValid,
			"exists_type_error":   existsInvalid,
			"gte_error":           gteValid,
			"lte_error":           lteValid,
			"gte_type_error":      gteStringBound,
			"prefix_error":        prefixValid,
			"prefix_type_error":   prefixNumber,
			"actor_numeric_error": actorNumeric,
			"actor_string_error":  actorString,
			"actor_boolean_error": actorBoolean,
		}
		switch {
		case valid != "":
			r.fail("plugin.sentry_schema_governs_conditions", "a declared sentry enum value was rejected: "+valid, evidence)
		case invalid == "":
			r.fail("plugin.sentry_schema_governs_conditions", "an out-of-enum sentry condition was accepted", evidence)
		case unknown == "":
			r.fail("plugin.sentry_schema_governs_conditions", "an undeclared sentry field path was accepted", evidence)
		case existsValid != "":
			r.fail("plugin.sentry_schema_governs_conditions", "a boolean exists condition was rejected: "+existsValid, evidence)
		case existsInvalid == "":
			r.fail("plugin.sentry_schema_governs_conditions", "a non-boolean exists value was accepted", evidence)
		case gteValid != "":
			r.fail("plugin.sentry_schema_governs_conditions", "a numeric gte bound was rejected: "+gteValid, evidence)
		case lteValid != "":
			r.fail("plugin.sentry_schema_governs_conditions", "a numeric lte bound was rejected: "+lteValid, evidence)
		case gteStringBound == "":
			r.fail("plugin.sentry_schema_governs_conditions", "a string gte bound was accepted", evidence)
		case prefixValid != "":
			r.fail("plugin.sentry_schema_governs_conditions", "a string prefix condition was rejected: "+prefixValid, evidence)
		case prefixNumber == "":
			r.fail("plugin.sentry_schema_governs_conditions", "a numeric prefix was accepted", evidence)
		case actorNumeric != "":
			r.fail("plugin.sentry_schema_governs_conditions", "a numeric Sentry user actor id was rejected: "+actorNumeric, evidence)
		case actorString != "":
			r.fail("plugin.sentry_schema_governs_conditions", "a string Sentry application actor id was rejected: "+actorString, evidence)
		case actorBoolean == "":
			r.fail("plugin.sentry_schema_governs_conditions", "a boolean actor id was accepted by the string/integer union", evidence)
		default:
			r.pass("plugin.sentry_schema_governs_conditions",
				"external app declarations govern eq, exists, gte, lte and prefix validation exactly like built-in apps, and the actor id union accepts both the numeric user and string application identity", evidence)
		}
	} else {
		r.unconfirmed("plugin.sentry_schema_governs_conditions", "the sentry plugin is not available")
	}

	if sentryInstalled && f.sessB != "" {
		r.checkSentryIssueLifecycle(e, f)
		r.checkSentryActorFilter(e, f)
	} else {
		r.unconfirmed("plugin.sentry_issue_lifecycle", "the sentry plugin is not available")
		r.unconfirmed("plugin.sentry_actor_identity_filter", "the sentry plugin is not available")
	}

	// ---- downstream forwarder plugin ---------------------------------------
	if _, err := os.Stat(e.slackDir); err != nil {
		r.failPrereq("plugin.slack_forward_captures_summary",
			fmt.Sprintf("example plugin %s is missing: %v", e.slackDir, err),
			"the repository must ship examples/plugins/slack_forwarder", nil)
		r.unconfirmed("plugin.slack_failure_preserves_core_state", "the forwarder plugin is not available")
		r.unconfirmed("plugin.lifecycle_disable_history_preserved", "the forwarder plugin is not available")
		r.unconfirmed("plugin.lifecycle_uninstall_history_preserved", "the forwarder plugin is not available")
		return
	}
	if _, err := e.cli("plugin", "install", e.slackDir, "--url", e.gw.url); err != nil {
		r.failPrereq("plugin.slack_forward_captures_summary", "amg plugin install failed: "+err.Error(),
			"the forwarder example must start over stdio JSON-RPC", nil)
		r.unconfirmed("plugin.slack_failure_preserves_core_state", "the forwarder plugin is not installed")
		r.unconfirmed("plugin.lifecycle_disable_history_preserved", "the forwarder plugin is not installed")
		r.unconfirmed("plugin.lifecycle_uninstall_history_preserved", "the forwarder plugin is not installed")
		return
	}
	forwarder, err := e.pluginByID("slack_forwarder")
	if err != nil {
		r.fail("plugin.slack_forward_captures_summary", err.Error(), nil)
		return
	}
	behaviorSubscription := inSessionArgs("github", false, []any{eqCondition("data.action", "opened")})
	behaviorSubscription[subscribeBehaviorsArg] = []string{"slack_forward"}
	if _, err := e.subscribe(f.sessA, behaviorSubscription); err != nil {
		r.fail("plugin.slack_forward_captures_summary", "behavior subscription failed: "+err.Error(), nil)
		return
	}
	shared := githubPullRequestPayload("opened", 41, "arcadia/amg", "Forwarded pull request")
	event, _, _, err := e.postWebhook(shared, githubHeaders("pull_request", "smoke-gh-forward"))
	if err != nil {
		r.fail("plugin.slack_forward_captures_summary", "ingest forwarded event: "+err.Error(), nil)
		return
	}
	time.Sleep(300 * time.Millisecond)
	captured := e.sink.snapshot()
	evidence := map[string]any{
		"plugin_behaviors":   forwarder.Behaviors,
		"plugin_error":       forwarder.Error,
		"capture_url":        e.sinkURL,
		"captured_requests":  len(captured),
		"declared_env_names": forwardEndpointEnvNames(e.slackDir),
	}
	if len(captured) == 0 {
		r.fail("plugin.slack_forward_captures_summary",
			fmt.Sprintf("the forwarder plugin performed no real HTTP delivery (plugin error: %q)", forwarder.Error), evidence)
	} else {
		last := captured[len(captured)-1]
		evidence["captured"] = last
		title, _ := last.Body["text"].(string)
		eventID, _ := last.Body["event_id"].(string)
		ok := strings.Contains(title, event.Summary.Title) &&
			strings.Contains(title, event.Summary.Body) &&
			eventID == event.ID
		if ok {
			r.pass("plugin.slack_forward_captures_summary",
				"the downstream behavior plugin really POSTed the event summary to the configured endpoint", evidence)
		} else {
			r.fail("plugin.slack_forward_captures_summary",
				fmt.Sprintf("forwarded payload does not carry the event summary (text=%q event_id=%q)", title, eventID), evidence)
		}
	}

	// ---- downstream failure isolation --------------------------------------
	e.sink.fail.Store(true)
	badgesBefore, _ := e.uiBadges(f.sessA)
	unreadBefore, _ := badgeFor(badgesBefore, "github")
	failEvent, _, _, ingestErr := e.postWebhook(githubPullRequestPayload("opened", 42, "arcadia/amg", "Forwarder failure event"),
		githubHeaders("pull_request", "smoke-gh-forward-fail"))
	time.Sleep(300 * time.Millisecond)
	badgesAfter, _ := e.uiBadges(f.sessA)
	unreadAfter, _ := badgeFor(badgesAfter, "github")
	notifs, _ := e.uiNotifications(f.sessA)
	_, notified := notificationFor(notifs, failEvent.ID)
	capturedAfterFailure := len(e.sink.snapshot())
	pluginAfterFailure, _ := e.pluginByID("slack_forwarder")
	e.sink.fail.Store(false)
	evidence = map[string]any{
		"ingest_error":         errText(ingestErr),
		"event_id":             failEvent.ID,
		"unread_before":        unreadBefore,
		"unread_after":         unreadAfter,
		"notification_created": notified,
		"captured_before":      len(captured),
		"captured_after":       capturedAfterFailure,
		"plugin_error":         pluginAfterFailure.Error,
	}
	switch {
	case ingestErr != nil:
		r.fail("plugin.slack_failure_preserves_core_state",
			"a failing downstream behavior broke ingestion itself: "+ingestErr.Error(), evidence)
	case failEvent.ID == "":
		r.fail("plugin.slack_failure_preserves_core_state", "ingestion did not return the event", evidence)
	case unreadAfter != unreadBefore+1:
		r.fail("plugin.slack_failure_preserves_core_state",
			fmt.Sprintf("core state was not preserved: unread %d -> %d", unreadBefore, unreadAfter), evidence)
	case !notified:
		r.fail("plugin.slack_failure_preserves_core_state", "the notification was not preserved after the downstream failure", evidence)
	default:
		r.pass("plugin.slack_failure_preserves_core_state",
			"a failing downstream plugin left ingestion, badges and notifications intact", evidence)
	}

	// Consumer check for the recorded downstream behavior outcome: the failing
	// behavior must be visible on the event. Absence of results when nothing
	// failed is not asserted.
	behaviorDetail, behaviorErr := e.uiDetail(f.sessA, failEvent.ID)
	behaviorEvidence := map[string]any{
		"event_id":         failEvent.ID,
		"read_error":       errText(behaviorErr),
		"behavior_results": behaviorDetail.BehaviorResults,
	}
	visibleFailure := false
	for _, result := range behaviorDetail.BehaviorResults {
		if result.BehaviorID == "slack_forward" && (result.Error != "" || (result.Status != "" && result.Status != "ok" && result.Status != "success")) {
			visibleFailure = true
		}
	}
	if behaviorErr != nil {
		r.fail("plugin.slack_failure_visible_in_detail", "reading the event detail failed: "+behaviorErr.Error(), behaviorEvidence)
	} else if !visibleFailure {
		r.fail("plugin.slack_failure_visible_in_detail",
			"the failing downstream behavior is not visible on the event detail", behaviorEvidence)
	} else {
		r.pass("plugin.slack_failure_visible_in_detail",
			"the failing downstream behavior is visible on the event detail", behaviorEvidence)
	}
	// ---- lifecycle: disable ------------------------------------------------
	if err := e.pluginEnabled("slack_forwarder", false); err != nil {
		r.fail("plugin.lifecycle_disable_history_preserved", "disable the forwarder: "+err.Error(), nil)
	} else {
		disabled, _ := e.pluginByID("slack_forwarder")
		capturedBefore := len(e.sink.snapshot())
		if _, _, _, err := e.postWebhook(githubPullRequestPayload("opened", 43, "arcadia/amg", "Disabled forwarder event"),
			githubHeaders("pull_request", "smoke-gh-disabled")); err != nil {
			r.fail("plugin.lifecycle_disable_history_preserved", "ingest while disabled: "+err.Error(), nil)
		} else {
			time.Sleep(300 * time.Millisecond)
			capturedAfter := len(e.sink.snapshot())
			history, _ := e.uiEvents(f.sessA, "github", 100)
			evidence := map[string]any{
				"enabled":         disabled.Enabled,
				"captured_before": capturedBefore,
				"captured_after":  capturedAfter,
				"history_events":  len(history.Events),
			}
			if disabled.Enabled || capturedAfter != capturedBefore || len(history.Events) == 0 {
				r.fail("plugin.lifecycle_disable_history_preserved",
					fmt.Sprintf("disable must stop new dispatch only (enabled=%v captured %d->%d history=%d)",
						disabled.Enabled, capturedBefore, capturedAfter, len(history.Events)), evidence)
			} else {
				r.pass("plugin.lifecycle_disable_history_preserved",
					"disabling the plugin stopped new dispatch while existing events stayed readable", evidence)
			}
		}
	}
	if sentryInstalled {
		if err := e.pluginEnabled("sentry", false); err != nil {
			r.fail("plugin.lifecycle_disable_history_preserved", "disable the sentry plugin: "+err.Error(), nil)
		} else {
			fallback, _, _, err := e.postWebhook(sentryPayload("sentry-issue-2", "Disabled sentry plugin", "error"), sentryHeaders("smoke-sentry-disabled"))
			history, _ := e.uiEvents(f.sessB, "sentry", 100)
			evidence := map[string]any{
				"fallback_app_id":    fallback.AppID,
				"fallback_verified":  fallback.Source.Verified,
				"kept_sentry_events": len(history.Events),
			}
			if err != nil || fallback.AppID != "unrecognized" || len(history.Events) == 0 {
				r.fail("plugin.lifecycle_disable_history_preserved",
					fmt.Sprintf("a disabled app must stop recognitions and keep history (app=%q err=%v history=%d)", fallback.AppID, err, len(history.Events)), evidence)
			} else {
				r.pass("plugin.lifecycle_disable_history_preserved",
					"a disabled external app stopped recognizing events, kept its historical events, and its unclaimed delivery was staged as unrecognized", evidence)
			}
		}
	}

	// ---- lifecycle: uninstall and re-install (upgrade) ---------------------
	uninstallOK := true
	for _, id := range []string{"slack_forwarder", "sentry"} {
		if err := e.pluginUninstall(id); err != nil {
			uninstallOK = false
			r.fail("plugin.lifecycle_uninstall_history_preserved", "uninstall "+id+": "+err.Error(), nil)
			break
		}
	}
	if uninstallOK {
		plugins, _ := e.uiPlugins()
		gone := 0
		for _, plugin := range plugins {
			if plugin.ID == "slack_forwarder" || plugin.ID == "sentry" {
				gone++
			}
		}
		sentryHistory, _ := e.uiEvents(f.sessB, "sentry", 100)
		githubHistory, _ := e.uiEvents(f.sessA, "github", 100)
		reinstallErr := error(nil)
		if _, err := e.cli("plugin", "install", e.sentryDir, "--url", e.gw.url); err != nil {
			reinstallErr = err
		} else if _, err := e.cli("plugin", "install", e.slackDir, "--url", e.gw.url); err != nil {
			reinstallErr = err
		}
		evidence := map[string]any{
			"uninstalled_still_listed": gone,
			"kept_sentry_events":       len(sentryHistory.Events),
			"kept_github_events":       len(githubHistory.Events),
			"reinstall_error":          errText(reinstallErr),
		}
		if gone != 0 || len(sentryHistory.Events) == 0 || len(githubHistory.Events) == 0 || reinstallErr != nil {
			r.fail("plugin.lifecycle_uninstall_history_preserved",
				fmt.Sprintf("uninstall must remove the host, keep history and allow a re-install/upgrade (gone=%d sentry=%d github=%d reinstall=%s); an app id or plugin id collision after uninstall is owned by the plugin implementation and is not worked around here",
					gone, len(sentryHistory.Events), len(githubHistory.Events), errText(reinstallErr)), evidence)
		} else {
			r.pass("plugin.lifecycle_uninstall_history_preserved",
				"uninstall removed both external plugins while every historical event stayed readable, and a re-install (upgrade) succeeded", evidence)
		}
	}
}

// checkSentryIssueLifecycle drives one Sentry issue through its real lifecycle
// over the gateway. The subscription's exists/gte/prefix filters must gate
// delivery, a regression must be a distinct event under the same merge identity,
// a replayed delivery must dedup to the same event, and the resolution must
// replace the raised notification while both events stay readable.
func (r *runner) checkSentryIssueLifecycle(e *env, f *fixture) {
	const issueID = "sentry-issue-1"
	const mergeKey = "sentry:issue:" + issueID

	filters := []any{
		opCondition("type", "in", []string{"issue.created", "issue.regressed", "issue.resolved"}),
		opCondition("data.data.issue.title", "prefix", "Smoke"),
		opCondition("data.data.issue.userCount", "gte", 2),
	}
	if _, err := e.subscribe(f.sessB, inSessionArgs("sentry", true, filters)); err != nil {
		r.fail("plugin.sentry_issue_lifecycle", "subscribe with exists/gte/prefix filters: "+err.Error(), nil)
		return
	}

	filtered, _, _, err := e.postWebhook(
		sentryIssuePayload(issueID, "created", "new", "2026-10-25T13:00:00Z", "Smoke: excluded by userCount", "info", 1),
		sentryHeaders("smoke-sentry-filtered"))
	if err != nil {
		r.fail("plugin.sentry_issue_lifecycle", "ingest the filter-excluded sentry event: "+err.Error(), nil)
		return
	}
	regressionBody := sentryIssuePayload(issueID, "unresolved", "regressed", "2026-10-25T14:00:00Z", "Smoke: checkout panic regressed", "fatal", 4)
	regressed, _, _, err := e.postWebhook(regressionBody, sentryHeaders("smoke-sentry-regressed"))
	if err != nil {
		r.fail("plugin.sentry_issue_lifecycle", "ingest the sentry regression: "+err.Error(), nil)
		return
	}
	replay, _, _, err := e.postWebhook(regressionBody, sentryHeaders("smoke-sentry-regressed"))
	if err != nil {
		r.fail("plugin.sentry_issue_lifecycle", "replay the sentry regression: "+err.Error(), nil)
		return
	}
	resolved, _, _, err := e.postWebhook(
		sentryIssuePayload(issueID, "resolved", "ongoing", "2026-10-25T15:00:00Z", "Smoke: checkout panic resolved", "fatal", 4),
		sentryHeaders("smoke-sentry-resolved"))
	if err != nil {
		r.fail("plugin.sentry_issue_lifecycle", "ingest the sentry resolution: "+err.Error(), nil)
		return
	}

	// Reopen and resolve again with no new error: the second resolution repeats
	// the first resolution's payload exactly (same action, substatus and
	// lastSeen), so only the delivery identity separates them. A state-derived
	// dedup key would return the first resolution here and silently drop the
	// second one, leaving the reopened issue's notification unreplaced.
	reopened, _, _, err := e.postWebhook(
		sentryIssuePayload(issueID, "unresolved", "regressed", "2026-10-25T15:00:00Z", "Smoke: checkout panic regressed again", "fatal", 4),
		sentryHeaders("smoke-sentry-reopened"))
	if err != nil {
		r.fail("plugin.sentry_issue_lifecycle", "ingest the sentry reopen: "+err.Error(), nil)
		return
	}
	resolvedAgainBody := sentryIssuePayload(issueID, "resolved", "ongoing", "2026-10-25T15:00:00Z", "Smoke: checkout panic resolved", "fatal", 4)
	resolvedAgain, _, _, err := e.postWebhook(resolvedAgainBody, sentryHeaders("smoke-sentry-reopened-resolved"))
	if err != nil {
		r.fail("plugin.sentry_issue_lifecycle", "ingest the second sentry resolution: "+err.Error(), nil)
		return
	}
	resolvedAgainReplay, _, _, err := e.postWebhook(resolvedAgainBody, sentryHeaders("smoke-sentry-reopened-resolved"))
	if err != nil {
		r.fail("plugin.sentry_issue_lifecycle", "replay the second sentry resolution: "+err.Error(), nil)
		return
	}

	page, err := e.uiEvents(f.sessB, "sentry", 100)
	if err != nil {
		r.fail("plugin.sentry_issue_lifecycle", "read sentry events: "+err.Error(), nil)
		return
	}
	notifications, err := e.uiNotifications(f.sessB)
	if err != nil {
		r.fail("plugin.sentry_issue_lifecycle", "read notifications: "+err.Error(), nil)
		return
	}

	regressedRow, regressedListed := findEvent(page, regressed.ID)
	_, resolvedListed := findEvent(page, resolved.ID)
	_, reopenedListed := findEvent(page, reopened.ID)
	_, resolvedAgainListed := findEvent(page, resolvedAgain.ID)
	reopenedRow, _ := findEvent(page, reopened.ID)
	_, filteredNotified := notificationFor(notifications, filtered.ID)
	_, regressedNotified := notificationFor(notifications, regressed.ID)
	_, resolvedNotified := notificationFor(notifications, resolved.ID)
	_, reopenedNotified := notificationFor(notifications, reopened.ID)
	_, resolvedAgainNotified := notificationFor(notifications, resolvedAgain.ID)

	evidence := map[string]any{
		"filtered_event":             filtered.ID,
		"filtered_type":              filtered.Type,
		"regression_event":           regressed.ID,
		"regression_type":            regressed.Type,
		"replay_event":               replay.ID,
		"resolution_event":           resolved.ID,
		"resolution_type":            resolved.Type,
		"reopened_event":             reopened.ID,
		"reopened_type":              reopened.Type,
		"second_resolution_event":    resolvedAgain.ID,
		"second_resolution_type":     resolvedAgain.Type,
		"second_resolution_replay":   resolvedAgainReplay.ID,
		"merge_keys":                 []string{filtered.MergeKey, regressed.MergeKey, resolved.MergeKey, reopened.MergeKey, resolvedAgain.MergeKey},
		"expected_merge_key":         mergeKey,
		"filtered_notified":          filteredNotified,
		"regression_notified":        regressedNotified,
		"resolution_notified":        resolvedNotified,
		"reopened_notified":          reopenedNotified,
		"second_resolution_notified": resolvedAgainNotified,
		"regression_state_replaced":  regressedRow.State.NotificationReplaced,
		"reopened_state_replaced":    reopenedRow.State.NotificationReplaced,
		"events_readable":            []bool{regressedListed, resolvedListed, reopenedListed, resolvedAgainListed},
		"verified_flags":             []bool{filtered.Source.Verified, regressed.Source.Verified, resolved.Source.Verified},
	}

	switch {
	case filtered.Type != "issue.created" || regressed.Type != "issue.regressed" || resolved.Type != "issue.resolved" ||
		reopened.Type != "issue.regressed" || resolvedAgain.Type != "issue.resolved":
		r.fail("plugin.sentry_issue_lifecycle",
			fmt.Sprintf("actions mapped to %q/%q/%q/%q/%q, want issue.created/issue.regressed/issue.resolved/issue.regressed/issue.resolved",
				filtered.Type, regressed.Type, resolved.Type, reopened.Type, resolvedAgain.Type), evidence)
	case replay.ID != regressed.ID:
		r.fail("plugin.sentry_issue_lifecycle",
			fmt.Sprintf("a replayed delivery produced %s instead of the original %s", replay.ID, regressed.ID), evidence)
	case resolvedAgainReplay.ID != resolvedAgain.ID:
		r.fail("plugin.sentry_issue_lifecycle",
			fmt.Sprintf("replaying the second resolution's delivery produced %s instead of %s", resolvedAgainReplay.ID, resolvedAgain.ID), evidence)
	case resolvedAgain.ID == resolved.ID:
		r.fail("plugin.sentry_issue_lifecycle",
			"the second resolution returned the first resolution's event, so the transition was swallowed by dedup", evidence)
	case reopened.ID == resolved.ID || reopened.ID == resolvedAgain.ID:
		r.fail("plugin.sentry_issue_lifecycle", "the reopened issue shared an event with a resolution", evidence)
	case filtered.MergeKey != mergeKey || regressed.MergeKey != mergeKey || resolved.MergeKey != mergeKey ||
		reopened.MergeKey != mergeKey || resolvedAgain.MergeKey != mergeKey:
		r.fail("plugin.sentry_issue_lifecycle", "the issue lifecycle did not share one merge identity", evidence)
	case filtered.Source.Verified || regressed.Source.Verified || resolved.Source.Verified:
		r.fail("plugin.sentry_issue_lifecycle", "a sentry event claimed verification although no signature was verified (FAC-35)", evidence)
	case !regressedListed || !resolvedListed || !reopenedListed || !resolvedAgainListed:
		r.fail("plugin.sentry_issue_lifecycle", "not every sentry lifecycle event stayed readable", evidence)
	case filteredNotified:
		r.fail("plugin.sentry_issue_lifecycle", "a filter-excluded sentry event raised a notification", evidence)
	case regressedNotified || reopenedNotified || resolvedNotified:
		r.fail("plugin.sentry_issue_lifecycle", "a replaced sentry notification is still raised beside a newer transition", evidence)
	case !regressedRow.State.NotificationReplaced || !reopenedRow.State.NotificationReplaced:
		r.fail("plugin.sentry_issue_lifecycle", "a replaced transition is not marked notification_replaced", evidence)
	case !resolvedAgainNotified:
		r.fail("plugin.sentry_issue_lifecycle", "the second resolution did not raise the surviving notification", evidence)
	default:
		r.pass("plugin.sentry_issue_lifecycle",
			"filters gated delivery, a regression and a second resolution were distinct events under one issue identity, each replay deduplicated on its delivery identity, and every new transition replaced the previous notification", evidence)
	}
}

// checkSentryActorFilter proves the actor identity contract end to end over the
// gateway: the official payload carries a numeric id for a user actor and a
// string id for an application actor, so the app declares the union and a strict
// eq condition on the numeric id matches only the numeric event. Matching is
// observed through notifications, because the install check's unfiltered
// subscription still delivers every sentry event to the same session.
func (r *runner) checkSentryActorFilter(e *env, f *fixture) {
	const (
		check   = "plugin.sentry_actor_identity_filter"
		issueID = "sentry-actor-issue"
	)
	if _, err := e.subscribe(f.sessB, inSessionArgs("sentry", true, []any{opCondition("data.actor.id", "eq", 42)})); err != nil {
		r.fail(check, "subscribe with a numeric actor id filter: "+err.Error(), nil)
		return
	}
	numericBody := sentryIssuePayload(issueID, "created", "new", "2026-10-25T16:00:00Z", "Actor: numeric user", "error", 1)
	numericBody["actor"] = map[string]any{"type": "user", "id": 42, "name": "Smoke User"}
	stringBody := sentryIssuePayload(issueID, "created", "new", "2026-10-25T16:05:00Z", "Actor: string application", "error", 1)
	stringBody["actor"] = map[string]any{"type": "application", "id": "42", "name": "Smoke App"}
	numeric, _, _, err := e.postWebhook(numericBody, sentryHeaders("smoke-sentry-actor-numeric"))
	if err != nil {
		r.fail(check, "ingest the numeric actor webhook: "+err.Error(), nil)
		return
	}
	stringActor, _, _, err := e.postWebhook(stringBody, sentryHeaders("smoke-sentry-actor-string"))
	if err != nil {
		r.fail(check, "ingest the string actor webhook: "+err.Error(), nil)
		return
	}
	notifications, err := e.uiNotifications(f.sessB)
	if err != nil {
		r.fail(check, "read notifications: "+err.Error(), nil)
		return
	}
	_, numericNotified := notificationFor(notifications, numeric.ID)
	_, stringNotified := notificationFor(notifications, stringActor.ID)
	// The published schema must agree with the runtime on the value shape the
	// field still allows: a fractional gte bound is refused by both surfaces, and
	// an integral one is accepted by both. A schema that published the bare
	// number shape would accept 42.5 while the runtime rejects it.
	publishedAccepts := func(request string) bool {
		entry, _, err := e.toolSchema("amg_subscribe")
		if err != nil {
			return false
		}
		input, ok := toolInputSchema(entry)
		if !ok {
			return false
		}
		compiled, err := compileInputSchema(input)
		if err != nil {
			return false
		}
		arguments, err := jsonschema.UnmarshalJSON(strings.NewReader(request))
		if err != nil {
			return false
		}
		return compiled.Validate(arguments) == nil
	}
	runtimeError := func(value any) string {
		return e.toolErrorText(f.sessB, "amg_validate", map[string]any{
			"app_id":     "sentry",
			"conditions": []any{opCondition("data.actor.id", "gte", value)},
		})
	}
	publishedInteger := publishedAccepts(`{"app":"sentry","filters":[{"path":"data.actor.id","op":"gte","value":42}]}`)
	publishedFraction := publishedAccepts(`{"app":"sentry","filters":[{"path":"data.actor.id","op":"gte","value":42.5}]}`)
	runtimeInteger := runtimeError(42)
	runtimeFraction := runtimeError(42.5)
	evidence := map[string]any{
		"numeric_event":            numeric.ID,
		"string_event":             stringActor.ID,
		"numeric_notified":         numericNotified,
		"string_notified":          stringNotified,
		"numeric_dedup_key":        numeric.DedupKey,
		"string_dedup_key":         stringActor.DedupKey,
		"published_actor_gte_int":  publishedInteger,
		"published_actor_gte_frac": publishedFraction,
		"runtime_actor_gte_int":    runtimeInteger,
		"runtime_actor_gte_frac":   runtimeFraction,
	}
	switch {
	case !numericNotified:
		r.fail(check, "the numeric Sentry user actor id 42 did not reach the subscription that filters on it", evidence)
	case stringNotified:
		r.fail(check, "the string actor id \"42\" matched a numeric eq 42 condition", evidence)
	case numeric.DedupKey == stringActor.DedupKey:
		r.fail(check, "two different deliveries shared one dedup key", evidence)
	case !publishedInteger || runtimeInteger != "":
		r.fail(check, "an integral gte bound on the string|integer actor id is not accepted by both the published schema and the runtime", evidence)
	case publishedFraction || runtimeFraction == "":
		r.fail(check, "a fractional gte bound on the actor id is not refused by both the published schema and the runtime", evidence)
	default:
		r.pass(check, "a numeric Sentry user actor id is filterable and matches exact numeric eq while a string application actor id does not, different deliveries carry distinct dedup identities, and the published actor-id bound schema agrees with the runtime", evidence)
	}
}

func (e *env) pluginEnabled(id string, enabled bool) error {
	status, body, err := e.do(http.MethodPut, "/api/v1/plugins/"+id+"/enabled",
		mustJSON(map[string]any{"enabled": enabled}), nil)
	if err != nil {
		return err
	}
	if status >= 300 {
		return fmt.Errorf("HTTP %d: %s", status, errorText(body))
	}
	return nil
}

func (e *env) pluginUninstall(id string) error {
	status, body, err := e.do(http.MethodDelete, "/api/v1/plugins/"+id, nil, nil)
	if err != nil {
		return err
	}
	if status >= 300 {
		return fmt.Errorf("HTTP %d: %s", status, errorText(body))
	}
	return nil
}

func (e *env) pluginInstall(path string) error {
	if _, err := e.cli("plugin", "install", path, "--url", e.gw.url); err != nil {
		return err
	}
	return nil
}

// ---------------------------------------------------------------------------
// live MCP tool definitions follow the catalog
// ---------------------------------------------------------------------------

// checkCatalogRefresh proves the live MCP tool list follows catalog changes instead of
// keeping the definitions the gateway captured when it started. The app a plugin
// declares must be offered as a subscribe discriminator with its declared filter paths
// and values while the plugin is installed, must stop being offered once the plugin is
// uninstalled, and must come back after it is installed again. Every read uses a fresh
// MCP client, so each one observes what a host is served at that moment, and the
// uninstall plus install go through the public routes. The plugin is left installed, as
// the preceding lifecycle checks left it.
func (r *runner) checkCatalogRefresh(e *env, f *fixture) {
	if !r.group("catalog.schema") && !r.group("catalog.refresh") {
		return
	}
	const name = "schema.catalog_refresh_on_install"
	if f.sessB == "" {
		r.unconfirmed(name, "session B was not registered")
		return
	}
	if _, err := os.Stat(e.sentryDir); err != nil {
		r.failPrereq(name, fmt.Sprintf("example plugin %s is missing: %v", e.sentryDir, err),
			"the repository must ship examples/plugins/sentry_app", nil)
		return
	}
	if _, err := e.pluginByID("sentry"); err != nil {
		if err := e.pluginInstall(e.sentryDir); err != nil {
			r.failPrereq(name, "installing sentry plugin for catalog refresh failed: "+err.Error(),
				"the example plugin must start over stdio JSON-RPC (`go run main.go` needs the go toolchain)", nil)
			return
		}
	}

	// Read 1 observes the app of a real earlier install; read 2 observes it after this
	// check's uninstall; read 3 observes it again after this check's own install, so
	// both transitions are exercised and the install that follows is a real one.
	installedSchema, installedErr := mcpSubscribeSchema(e, f.sessB)
	installedApp, installedPaths, installedValues := subscribeAppBranch(installedSchema, "sentry")
	uninstallErr := e.pluginUninstall("sentry")
	removedSchema, removedErr := mcpSubscribeSchema(e, f.sessB)
	removedApp, removedPaths, removedValues := subscribeAppBranch(removedSchema, "sentry")
	reinstallErr := e.pluginInstall(e.sentryDir)
	reinstalledSchema, reinstalledErr := mcpSubscribeSchema(e, f.sessB)
	reinstalledApp, reinstalledPaths, _ := subscribeAppBranch(reinstalledSchema, "sentry")
	evidence := map[string]any{
		"installed_app":     installedApp,
		"installed_paths":   sortedStrings(installedPaths),
		"installed_values":  sortedStrings(installedValues),
		"installed_error":   errText(installedErr),
		"uninstall_error":   errText(uninstallErr),
		"removed_app":       removedApp,
		"removed_paths":     sortedStrings(removedPaths),
		"removed_values":    sortedStrings(removedValues),
		"removed_error":     errText(removedErr),
		"reinstall_error":   errText(reinstallErr),
		"reinstalled_app":   reinstalledApp,
		"reinstalled_paths": sortedStrings(reinstalledPaths),
		"reinstalled_error": errText(reinstalledErr),
	}
	switch {
	case installedErr != nil || removedErr != nil || reinstalledErr != nil:
		r.fail(name, "reading the live MCP subscribe schema failed: "+
			errText(installedErr)+errText(removedErr)+errText(reinstalledErr), evidence)
	case uninstallErr != nil:
		r.fail(name, "uninstalling the sentry plugin failed: "+uninstallErr.Error(), evidence)
	case !installedApp || !installedPaths["data.data.issue.level"]:
		r.fail(name, "the installed app's discriminator or declared filter path is missing from the live MCP subscribe schema", evidence)
	case !installedValues["fatal"] || !installedValues["error"]:
		r.fail(name, "the installed app's declared filter values are missing from the live MCP subscribe schema", evidence)
	case removedApp || len(removedPaths) != 0 || len(removedValues) != 0:
		r.fail(name, "the uninstalled app is still offered as a subscribe discriminator by the live MCP schema", evidence)
	case reinstallErr != nil:
		r.fail(name, "re-installing the sentry plugin failed: "+reinstallErr.Error(), evidence)
	case !reinstalledApp || !reinstalledPaths["data.data.issue.level"]:
		r.fail(name, "the freshly installed app was not published to the live MCP subscribe schema", evidence)
	default:
		r.pass(name,
			"the live MCP subscribe schema exposed the installed app's discriminator and filter enums, dropped it after uninstall and exposed it again after a real install", evidence)
	}
}

// mcpSubscribeSchema connects a fresh MCP client to the gateway and returns the
// amg_subscribe input schema the live server publishes right now.
func mcpSubscribeSchema(e *env, session string) (map[string]any, error) {
	ctx, cancel := context.WithTimeout(context.Background(), mcpTimeout)
	defer cancel()
	client, err := connectRemoteMCP(ctx, e.gw.url+"/mcp", session)
	if err != nil {
		return nil, fmt.Errorf("connect remote MCP: %w", err)
	}
	defer func() { _ = client.Close() }()
	listed, err := client.ListTools(ctx, &mcp.ListToolsParams{})
	if err != nil {
		return nil, fmt.Errorf("remote MCP tools/list: %w", err)
	}
	for _, tool := range listed.Tools {
		if tool.Name != "amg_subscribe" {
			continue
		}
		schema, ok := tool.InputSchema.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("the served amg_subscribe input schema decodes as %T", tool.InputSchema)
		}
		return schema, nil
	}
	return nil, errors.New("the remote MCP tool list does not offer amg_subscribe")
}

// subscribeAppBranch finds the discriminator branch the subscribe schema publishes for
// one app id and returns the filter paths and filter values that branch declares, so a
// check can assert the real published enum instead of the tool name alone.
func subscribeAppBranch(schema map[string]any, appID string) (bool, map[string]bool, map[string]bool) {
	paths := map[string]bool{}
	values := map[string]bool{}
	found := false
	for _, branch := range objectItems(schema["oneOf"]) {
		properties, _ := branch["properties"].(map[string]any)
		if !schemaEnumHas(properties["app"], appID) {
			continue
		}
		found = true
		filters, _ := properties["filters"].(map[string]any)
		items, _ := filters["items"].(map[string]any)
		for _, alternative := range objectItems(items["oneOf"]) {
			fields, _ := alternative["properties"].(map[string]any)
			for _, path := range schemaEnumValues(fields["path"]) {
				paths[path] = true
			}
			value, _ := fields["value"].(map[string]any)
			for _, declared := range schemaEnumValues(value) {
				values[declared] = true
			}
			if inItems, ok := value["items"].(map[string]any); ok {
				for _, declared := range schemaEnumValues(inItems) {
					values[declared] = true
				}
			}
			for _, scalar := range objectItems(value["anyOf"]) {
				for _, declared := range schemaEnumValues(scalar) {
					values[declared] = true
				}
			}
		}
	}
	return found, paths, values
}

// objectItems returns the object entries of a decoded JSON array.
func objectItems(value any) []map[string]any {
	entries, _ := value.([]any)
	objects := make([]map[string]any, 0, len(entries))
	for _, entry := range entries {
		if object, ok := entry.(map[string]any); ok {
			objects = append(objects, object)
		}
	}
	return objects
}

// schemaEnumValues returns the string values a decoded schema node declares in its enum.
func schemaEnumValues(node any) []string {
	object, _ := node.(map[string]any)
	entries, _ := object["enum"].([]any)
	values := make([]string, 0, len(entries))
	for _, entry := range entries {
		if text, ok := entry.(string); ok {
			values = append(values, text)
		}
	}
	return values
}

// schemaEnumHas reports whether a decoded schema node declares value in its enum.
func schemaEnumHas(node any, value string) bool {
	for _, declared := range schemaEnumValues(node) {
		if declared == value {
			return true
		}
	}
	return false
}

// sortedStrings returns the members of a set in a stable order for evidence.
func sortedStrings(set map[string]bool) []string {
	out := make([]string, 0, len(set))
	for member := range set {
		out = append(out, member)
	}
	sort.Strings(out)
	return out
}

func mustJSON(value any) []byte {
	raw, err := json.Marshal(value)
	if err != nil {
		return []byte("null")
	}
	return raw
}

// ---------------------------------------------------------------------------
// persistent rules and real harness launches
// ---------------------------------------------------------------------------

func pollUntil(deadline time.Time, interval time.Duration, probe func() (bool, string)) (bool, string) {
	last := "no probe result"
	for {
		ok, detail := probe()
		if ok {
			return true, detail
		}
		last = detail
		if !time.Now().Before(deadline) {
			return false, last
		}
		time.Sleep(interval)
	}
}

// tail keeps at most the last max bytes of s.
func tail(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[len(s)-max:]
}

// ompInstruction is the controlled instruction for the durable new-session
// launch. Like the tool-created fixture's instruction it begins with a bounded
// wait for the release file the runner owns, so the unread badge this launch
// raises is observed before that session's own read of the event clears it.
func ompInstruction(targetSession, gate string) string {
	return fmt.Sprintf("受控验证：不要修改任何文件、不要写入用户工作区，只做下面三步。"+
		"第一步先在 Bash 里运行这条有界等待命令，等验证方创建释放文件 %s 之后再继续（最多等 %d 秒，文件出现即继续；如果这条命令无法运行就直接进入第二步）：%s；"+
		"第二步必须真实调用 amg_open 工具，event_id 使用上文给出的 Event ID，并确认返回的 state.seen 为 true；"+
		"第三步调用 amg_send 工具，format 为 amg.message.v1，content 为 amg-omp-ack，target 为 %s；随后直接结束本轮并停止。",
		gate, int(notifyGateWait.Seconds()), notifyGateWaitCommand(gate), targetSession)
}

// ---------------------------------------------------------------------------
// unified subscriptions and real harness launches
// ---------------------------------------------------------------------------

// unconfirmedAll records every named check as not confirmed, so a broken
// prerequisite never silently drops the checks that depend on it.
func (r *runner) unconfirmedAll(reason string, names ...string) {
	for _, name := range names {
		r.unconfirmed(name, reason)
	}
}

// awaitTerminalTrigger polls until the trigger for one event and subscription
// reaches a terminal status and returns the last observed row.
func (r *runner) awaitTerminalTrigger(e *env, owner, eventID, subscriptionID string, timeout time.Duration) (wireTrigger, string) {
	var last wireTrigger
	_, detail := pollUntil(time.Now().Add(timeout), 500*time.Millisecond, func() (bool, string) {
		triggers, err := e.uiTriggers(owner)
		if err != nil {
			return false, "read triggers: " + err.Error()
		}
		trigger, found := triggerFor(triggers, eventID, subscriptionID)
		if !found {
			return false, "the matching subscription produced no trigger record for this event yet"
		}
		last = trigger
		if trigger.Status == "" || trigger.Status == "launching" || trigger.Status == "pending" {
			return false, "trigger still " + trigger.Status
		}
		return true, fmt.Sprintf("status=%s error=%s session=%s", trigger.Status, trigger.Error, trigger.SessionID)
	})
	return last, detail
}

// triggerReceiptPresent reports whether a trigger row carries the Runtime's own
// creation receipt: the runtime-side session reference and the interaction entry the
// Runtime returned for the session it created. The wire spells a receipt that has not
// been written yet as an empty or null entry, so both facts must be recorded on the
// row before this trigger's native handles can be derived from it.
func triggerReceiptPresent(trigger wireTrigger) bool {
	if strings.TrimSpace(trigger.RuntimeSessionRef) == "" {
		return false
	}
	entry := strings.TrimSpace(string(trigger.Entry))
	return entry != "" && entry != "null"
}

// awaitStartedTrigger polls until the trigger reports a started session with an
// authoritative session id AND the Runtime's own creation receipt, or reaches a
// terminal failure.
//
// The two facts are recorded by different authorities at different times. The Harness
// registration that establishes 'started' and the row's session id commits as soon as
// the launched session registers itself, while the creation receipt is written when
// the Runtime's create call returns - later, because the Runtime natively confirms
// the session before it answers. Core records both facts on the one row and never
// lets the late receipt downgrade the started state, so a started row without a
// receipt is a transient state, not a final one. A sample taken between the two facts
// would carry a session with no returned entry, and the returned entry is the only
// source of this session's native handles: the wait therefore continues until the
// receipt is on the row too. A receipt that never arrives is not waited out silently
// - the checks below report the missing entry from the incomplete row explicitly.
func (r *runner) awaitStartedTrigger(e *env, owner, eventID, subscriptionID string, timeout time.Duration) (wireTrigger, string) {
	var last wireTrigger
	_, detail := pollUntil(time.Now().Add(timeout), time.Second, func() (bool, string) {
		triggers, err := e.uiTriggers(owner)
		if err != nil {
			return false, "read triggers: " + err.Error()
		}
		trigger, found := triggerFor(triggers, eventID, subscriptionID)
		if !found {
			return false, "no trigger record for the matching subscription yet"
		}
		last = trigger
		if trigger.Status == "launching" || trigger.Status == "pending" {
			return false, "trigger still " + trigger.Status
		}
		if trigger.Status != "started" {
			return true, fmt.Sprintf("status=%s error=%s", trigger.Status, trigger.Error)
		}
		if trigger.SessionID == "" {
			return false, "started trigger has no authoritative session id yet"
		}
		if !triggerReceiptPresent(trigger) {
			return false, fmt.Sprintf("status=started session=%s still awaits the Runtime's creation receipt (entry bytes=%d)",
				trigger.SessionID, len(trigger.Entry))
		}
		return true, fmt.Sprintf("status=started session=%s entry bytes=%d runtime_session_ref=%s",
			trigger.SessionID, len(trigger.Entry), trigger.RuntimeSessionRef)
	})
	return last, detail
}

// sessionVisible reports whether the launched session is registered with the
// gateway as a session.
func (e *env) sessionVisible(id string) bool {
	if id == "" {
		return false
	}
	subs, err := e.uiSubscribers()
	if err != nil {
		return false
	}
	for _, sub := range subs {
		if sub.ID == id && sub.Kind == "session" {
			return true
		}
	}
	return false
}

// sessionStatus returns the recorded status of one session.
func (e *env) sessionStatus(id string) string {
	subs, err := e.uiSubscribers()
	if err != nil {
		return ""
	}
	for _, sub := range subs {
		if sub.ID == id {
			return sub.Status
		}
	}
	return ""
}

// nativeInputProof is what one Runtime-created session's own native transcript
// proves about the initial input that session received.
type nativeInputProof struct {
	Entry            string
	Missing          []string
	EventIDCount     int
	InstructionCount int
	ReadCommand      []string
	GetCommand       []string
	Agent            string
	Shape            string
	Transport        string
	Transcript       string
	CaptureError     string
}

// refMatchesAgent reports whether the Runtime's own session reference and the
// entry it returned describe the same native session. A provider that reports only
// one of the two is proven by the one it reports; two references that name
// different sessions are not something this program may paper over.
func refMatchesAgent(trigger wireTrigger, agent string) bool {
	ref := strings.TrimSpace(trigger.RuntimeSessionRef)
	return ref == "" || agent == "" || strings.Contains(ref, agent)
}

// containsFolded reports whether haystack carries needle once every run of
// whitespace is collapsed to one space. The native entry frames the input body, and
// framing may re-wrap or re-indent a line without changing the text the model read.
func containsFolded(haystack, needle string) bool {
	fold := func(value string) string { return strings.Join(strings.Fields(value), " ") }
	return strings.Contains(fold(haystack), fold(needle))
}

// nativeInputChecks proves one native initial user entry against the trigger: the
// entry must carry the event id, the event summary and the full configured
// instruction, and the instruction must appear in that entry exactly once, so a
// second injection is visible instead of averaged away.
func nativeInputChecks(entry string, summary wireSummary, eventID, instruction string) ([]string, int, int) {
	missing := []string{}
	idCount := strings.Count(entry, eventID)
	if idCount == 0 {
		missing = append(missing, "the event id "+eventID)
	}
	if summary.Title != "" && !containsFolded(entry, summary.Title) {
		missing = append(missing, "the event summary title")
	}
	if summary.Body != "" && !containsFolded(entry, summary.Body) {
		missing = append(missing, "the event summary body")
	}
	instructionCount := 0
	if instruction != "" {
		instructionCount = strings.Count(entry, instruction)
		if instructionCount == 0 {
			missing = append(missing, "the configured instruction")
		}
	}
	return missing, idCount, instructionCount
}

// awaitNativeInitialInput polls the Runtime-created session's own native transcript
// until its initial user entry carries the configured input, then proves the input
// from that entry alone. The transcript is resolved through this trigger's own
// returned entry and Runtime session reference - never through a shared workspace
// directory and never through the newest file in one - so another run's session
// can never be credited here. The input must arrive in the entry the native agent
// actually received: a file path, an argv element or a journal summary is a
// delivery instruction, not delivery, so a launch that hands the input over
// through none of those is reported as missing proof instead of passing. The
// caller has already awaited the Runtime's creation receipt on this trigger's own
// row, so the native handles come from the entry and reference the Runtime
// returned for this session, and the session is read only after that receipt,
// because the provider's own automatic native prompt lands after the session is
// created.
func (r *runner) awaitNativeInitialInput(e *env, trigger wireTrigger, summary wireSummary, eventID, instruction string, timeout time.Duration) (nativeInputProof, string) {
	proof := nativeInputProof{}
	readCmd, getCmd, agent, shape, transport, refErr := e.nativeSessionRefs(trigger)
	proof.ReadCommand, proof.GetCommand, proof.Agent, proof.Shape = readCmd, getCmd, agent, string(shape)
	proof.Transport = string(transport.Kind)
	if refErr != nil {
		proof.Missing = []string{"the entry the Runtime returned for the created session"}
		proof.CaptureError = refErr.Error()
		return proof, refErr.Error()
	}
	_, detail := pollUntil(time.Now().Add(timeout), 2*time.Second, func() (bool, string) {
		path, raw, err := nativeTranscript(getCmd, agent, shape, transport, 20*time.Second)
		if err != nil {
			return false, "resolve the native transcript of " + agent + ": " + err.Error()
		}
		proof.Transcript = path
		entry, err := nativeInitialInput(raw)
		if err != nil {
			return false, "read the native transcript of " + agent + ": " + err.Error()
		}
		if entry == "" {
			return false, "the native transcript of " + agent + " has no initial user entry yet"
		}
		proof.Entry = entry
		proof.Missing, proof.EventIDCount, proof.InstructionCount = nativeInputChecks(entry, summary, eventID, instruction)
		// The entry carries the whole input in one record, so the delivery is
		// unambiguous as soon as both the event id and the instruction are in it:
		// a wrong count or a missing summary is then reported at once instead of
		// being waited out.
		return proof.EventIDCount >= 1 && proof.InstructionCount >= 1,
			fmt.Sprintf("entry=%d bytes event_id=%d instruction=%d missing=%v", len(entry), proof.EventIDCount, proof.InstructionCount, proof.Missing)
	})
	if proof.Entry == "" && len(proof.Missing) == 0 {
		proof.Missing = []string{"the initial user entry of " + agent + "'s own native transcript (no entry was observed within " + timeout.String() + ")"}
	}
	return proof, detail
}

// launchedSessionState polls the launched session for its unread badge and its
// notification for one event. wantNotify also requires the notification to be
// present, which only a caller whose session is still gated by its own release
// file can assert: reading an event deletes its notification, so a caller that
// reads before releasing the gate knows the notification existed.
func (r *runner) launchedSessionState(e *env, session, app, eventID string, wantUnread int, wantNotify bool, timeout time.Duration) (int, bool, string) {
	unread := -1
	notified := false
	_, detail := pollUntil(time.Now().Add(timeout), 500*time.Millisecond, func() (bool, string) {
		badges, err := e.uiBadges(session)
		if err != nil {
			return false, "read badges: " + err.Error()
		}
		unread, _ = badgeFor(badges, app)
		notifications, err := e.uiNotifications(session)
		if err != nil {
			return false, "read notifications: " + err.Error()
		}
		_, notified = notificationFor(notifications, eventID)
		return unread == wantUnread && (!wantNotify || notified), fmt.Sprintf("unread=%d notified=%v", unread, notified)
	})
	return unread, notified, detail
}

// releaseNotifyGate releases the gate one launched fixture waits on, over the
// transport that session's own transcript is read through, and reports what it
// did. It is called once the state that session's first read destroys has been
// observed, and it is attempted whenever the trigger names a session, so no path
// after a launch leaves a fixture waiting on a gate nobody watches.
func (r *runner) releaseNotifyGate(e *env, trigger wireTrigger, gate string) string {
	if trigger.SessionID == "" {
		return "no launched session waits on the notify gate"
	}
	_, _, _, _, transport, transportErr := e.nativeSessionRefs(trigger)
	if transportErr != nil {
		return "the notify gate could not be released: " + transportErr.Error()
	}
	if err := transport.ReleaseFile(gate, 20*time.Second); err != nil {
		return "the notify gate could not be released: " + err.Error()
	}
	return "released " + gate + " over the " + string(transport.Kind) + " transport"
}

// awaitSeen polls until the launched session marked the event seen through a
// real amg_open call.
func (r *runner) awaitSeen(e *env, session, eventID string, timeout time.Duration) (bool, string) {
	seen := false
	_, detail := pollUntil(time.Now().Add(timeout), 2*time.Second, func() (bool, string) {
		read, err := e.uiDetail(session, eventID)
		if err != nil {
			return false, "read launched-session detail: " + err.Error()
		}
		seen = read.State.Seen
		if !seen {
			return false, "the launched session has not read the event through amg_open yet"
		}
		return true, "seen=true"
	})
	return seen, detail
}

// setupEqual compares two setup snapshots, including the inherited args.
func setupEqual(a, b *wireSetup) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Harness == b.Harness && a.Workspace == b.Workspace &&
		a.Instruction == b.Instruction && reflect.DeepEqual(a.Args, b.Args)
}

// unifiedChecks are the caller-visible subscription guarantees that need no
// model launch.
var unifiedChecks = []string{
	"subscription.defaults_in_session_silent",
	"subscription.invalid_setup_rejected",
	"subscription.plugin_binding_bounds_setup",
	"subscription.discovery_by_owner",
	"subscription.cancel_owner_checks",
	"subscription.ended_caller_cannot_manage",
	"subscription.unified_wire_shape",
}

// unifiedContext carries the identities and records that the unified
// subscription checks share.
type unifiedContext struct {
	ownerAgent   string
	otherAgent   string
	sessOne      string
	sessTwo      string
	sessOther    string
	boundSession string
	inSessionID  string
	newSessionID string
}

// checkUnifiedSubscriptions proves the caller-visible unified contract without
// starting any model: defaults, invalid setup rejection, plugin binding,
// discovery by stable identity, cancellation ownership and the wire shape.
func (r *runner) checkUnifiedSubscriptions(e *env, f *fixture) {
	if !r.group("subscription.unified") {
		return
	}
	ctx := &unifiedContext{
		ownerAgent:   "smoke-uni-agent",
		otherAgent:   "smoke-uni-other-agent",
		sessOne:      "smoke-uni-sess-1",
		sessTwo:      "smoke-uni-sess-2",
		sessOther:    "smoke-uni-sess-3",
		boundSession: "smoke-uni-sess-bound",
	}
	for _, agent := range []struct{ id, title string }{
		{ctx.ownerAgent, "Smoke unified owner agent"},
		{ctx.otherAgent, "Smoke unified other agent"},
	} {
		settings, err := json.Marshal(map[string]any{
			"title":    agent.title,
			"settings": map[string]any{"harness": "omp", "workspace": e.ompWS, "args": []string{}},
		})
		if err == nil {
			_, err = e.cli("agent", "set", agent.id, "--url", e.gw.url, "--json", string(settings))
		}
		if err != nil {
			r.unconfirmedAll("amg agent set "+agent.id+" failed: "+err.Error(), unifiedChecks...)
			return
		}
	}
	// Two sessions of the same stable identity, one foreign session, and one
	// plugin-bound session whose registered context the gateway enforces.
	for _, session := range []struct {
		id, title, owner, harness string
		bound                     bool
	}{
		{ctx.sessOne, "Unified session one", ctx.ownerAgent, "omp", false},
		{ctx.sessTwo, "Unified session two", ctx.ownerAgent, "omp", false},
		{ctx.sessOther, "Unified foreign session", ctx.otherAgent, "omp", false},
		{ctx.boundSession, "Unified bound session", ctx.ownerAgent, e.runtime.harness, true},
	} {
		if _, err := e.registerOwnedSession(session.id, session.title, session.owner, session.harness, e.workspace, session.bound); err != nil {
			r.unconfirmedAll("register "+session.id+" failed: "+err.Error(), unifiedChecks...)
			return
		}
	}
	r.checkUnifiedDefaults(e, ctx)
	r.checkUnifiedInvalidSetup(e, ctx)
	// Everything below creates a new-session snapshot, which names the Runtime
	// that owns session creation; without a registered Runtime those checks
	// cannot be verified and say so instead of guessing.
	if e.runtime.id == "" {
		r.unconfirmedAll(runtimePrereqReason,
			"subscription.plugin_binding_bounds_setup",
			"subscription.discovery_by_owner",
			"subscription.cancel_owner_checks",
			"subscription.unified_wire_shape")
		r.checkUnifiedEndedCaller(e, ctx)
		return
	}
	r.checkUnifiedBinding(e, ctx)
	r.checkUnifiedDiscovery(e, ctx)
	r.checkUnifiedCancel(e, ctx)
	r.checkUnifiedEndedCaller(e, ctx)
	r.checkUnifiedWireShape(e, ctx)
}

// checkUnifiedDefaults proves the documented defaults: app plus channel alone
// is a silent in-session subscription owned by the calling session. After the
// agent_message cutover the channel is the caller's Inbox default address, and
// the probe is a send from another session to that address.
func (r *runner) checkUnifiedDefaults(e *env, ctx *unifiedContext) {
	const name = "subscription.defaults_in_session_silent"
	address := "session." + ctx.sessOne
	sub, err := e.subscribe(ctx.sessOne, map[string]any{subscribeAppArg: "inbox", subscribeChannelArg: address})
	if err != nil {
		r.fail(name, "amg_subscribe with only app and channel failed: "+err.Error(), nil)
		return
	}
	ctx.inSessionID = sub.ID
	evidence := map[string]any{"subscription": sub}
	switch {
	case sub.Mode != modeInSession:
		r.fail(name, fmt.Sprintf("omitting mode must default to %s, got %q", modeInSession, sub.Mode), evidence)
		return
	case sub.EnableNotify:
		r.fail(name, "omitting enable-notify must default to false, the record reports a notification flag", evidence)
		return
	case sub.OwnerID != ctx.sessOne || sub.CreatedBySessionID != ctx.sessOne:
		r.fail(name, fmt.Sprintf("an in-session subscription must belong to the caller (owner=%q created_by=%q caller=%q)",
			sub.OwnerID, sub.CreatedBySessionID, ctx.sessOne), evidence)
		return
	case sub.App != "inbox" || sub.Channel != address:
		r.fail(name, fmt.Sprintf("the record did not keep app=%q channel=%q", sub.App, sub.Channel), evidence)
		return
	}
	event, err := e.sendMessage(ctx.sessOther, map[string]any{"format": "amg.message.v1", "target": address, "content": "unified default probe"})
	if err != nil {
		r.fail(name, "publish the default-address probe: "+err.Error(), evidence)
		return
	}
	page, err := e.appEvents(ctx.sessOne, "inbox", "")
	badges, badgeErr := e.appBadges(ctx.sessOne)
	unread, _ := badgeFor(badges, "inbox")
	notifications, notifErr := e.uiNotifications(ctx.sessOne)
	_, notified := notificationFor(notifications, event.ID)
	evidence["event_id"] = event.ID
	evidence["unread"] = unread
	evidence["notified"] = notified
	evidence["probe_errors"] = errText(err) + errText(badgeErr) + errText(notifErr)
	switch {
	case err != nil || badgeErr != nil || notifErr != nil:
		r.fail(name, "read the receiving session state: "+evidence["probe_errors"].(string), evidence)
	case !hasEvent(page, event.ID):
		r.fail(name, "the default in-session subscription did not receive the address event", evidence)
	case unread != 1:
		r.fail(name, fmt.Sprintf("a silent subscription must accumulate exactly one unread event, got %d", unread), evidence)
	case notified:
		r.fail(name, "the default silent subscription raised a notification", evidence)
	default:
		r.pass(name,
			"amg_subscribe with only app and channel defaulted to a silent in-session subscription owned by the caller: one unread badge and no notification", evidence)
	}
}

// checkUnifiedInvalidSetup proves the rejected mode/setup/field combinations
// and that a rejected request never persists a record.
func (r *runner) checkUnifiedInvalidSetup(e *env, ctx *unifiedContext) {
	const name = "subscription.invalid_setup_rejected"
	before, err := e.allSubscriptions("")
	if err != nil {
		r.fail(name, "read subscriptions: "+err.Error(), nil)
		return
	}
	validSetup := setupArg(e.runtime.id, e.runtime.harness, e.ompWS, "invalid combination probe")
	type setupCase struct {
		label string
		args  map[string]any
	}
	cases := []setupCase{
		{"in-session with new-session-setup", map[string]any{subscribeAppArg: "linear", subscribeSetupArg: validSetup}},
		{"new-session without setup", map[string]any{subscribeAppArg: "linear", subscribeModeArg: modeNewSession}},
		{"setup without instruction", map[string]any{
			subscribeAppArg: "linear", subscribeModeArg: modeNewSession,
			subscribeSetupArg: map[string]any{"runtime": e.runtime.id, "harness": e.runtime.harness, "workspace": e.ompWS},
		}},
		{"setup with empty instruction", map[string]any{
			subscribeAppArg: "linear", subscribeModeArg: modeNewSession,
			subscribeSetupArg: setupArg(e.runtime.id, e.runtime.harness, e.ompWS, ""),
		}},
		{"setup with args", map[string]any{
			subscribeAppArg: "linear", subscribeModeArg: modeNewSession,
			subscribeSetupArg: map[string]any{"runtime": e.runtime.id, "harness": e.runtime.harness, "workspace": e.ompWS, "instruction": "args are not a model input", "args": []string{"--flag"}},
		}},
		{"new-session with a channel", func() map[string]any {
			args := newSessionArgs("linear", nil, e.runtime.id, e.runtime.harness, e.ompWS, "channel is in-session only", false)
			args[subscribeChannelArg] = "uni.nope.>"
			return args
		}()},
		{"new-session with behaviors", func() map[string]any {
			args := newSessionArgs("linear", nil, e.runtime.id, e.runtime.harness, e.ompWS, "behaviors are in-session only", false)
			args[subscribeBehaviorsArg] = []string{"slack_forward"}
			return args
		}()},
		{"unknown mode", map[string]any{
			subscribeAppArg: "linear", subscribeModeArg: "side-session", subscribeSetupArg: validSetup,
		}},
		{"setup without runtime", map[string]any{
			subscribeAppArg: "linear", subscribeModeArg: modeNewSession,
			subscribeSetupArg: setupArgWithoutRuntime(e.runtime.harness, e.ompWS, "runtime is required"),
		}},
		{"unregistered runtime", map[string]any{
			subscribeAppArg: "linear", subscribeModeArg: modeNewSession,
			subscribeSetupArg: setupArg("smoke-rt-absent", e.runtime.harness, e.ompWS, "unregistered runtime"),
		}},
		{"unknown app", map[string]any{subscribeAppArg: "not-an-app", subscribeFiltersArg: []any{eqCondition("type", "x")}}},
	}
	// A harness outside the Runtime's own declaration is only checkable while the
	// Runtime declares harnesses; nothing is invented when it declares none.
	if len(e.runtime.declared) > 0 {
		cases = append(cases, setupCase{"harness the runtime does not declare", map[string]any{
			subscribeAppArg: "linear", subscribeModeArg: modeNewSession,
			subscribeSetupArg: setupArg(e.runtime.id, "smoke-harness-undeclared", e.ompWS, "undeclared harness"),
		}})
	}
	rejections := map[string]string{}
	for _, tc := range cases {
		rejections[tc.label] = e.toolErrorText(ctx.sessOne, "amg_subscribe", tc.args)
	}
	after, readErr := e.allSubscriptions("")
	accepted := []string{}
	for _, tc := range cases {
		if rejections[tc.label] == "" {
			accepted = append(accepted, tc.label)
		}
	}
	evidence := map[string]any{
		"rejections": rejections,
		"accepted":   accepted,
		"before":     len(before),
		"after":      len(after),
	}
	switch {
	case readErr != nil:
		r.fail(name, "re-read subscriptions: "+readErr.Error(), evidence)
	case len(accepted) > 0:
		r.fail(name, "invalid subscribe requests were accepted: "+strings.Join(accepted, ", "), evidence)
	case len(after) != len(before):
		r.fail(name, fmt.Sprintf("a rejected request changed the subscription count %d -> %d", len(before), len(after)), evidence)
	default:
		r.pass(name, fmt.Sprintf("all %d invalid mode/setup/field combinations were rejected without persisting a record", len(cases)), evidence)
	}
}

// checkUnifiedBinding proves that a plugin-bound session may only use its own
// registered harness/workspace for a new-session subscription.
func (r *runner) checkUnifiedBinding(e *env, ctx *unifiedContext) {
	const name = "subscription.plugin_binding_bounds_setup"
	filters := []any{eqCondition("data.action", "remove")}
	instruction := "smoke: plugin bound new-session setup"

	// The bound session owns its execution context: the setup must restate the
	// harness the Runtime that owns the launch actually declares, and an override of
	// it must be refused.
	overrideHarness := "pi"
	if overrideHarness == e.runtime.harness {
		overrideHarness = "codex"
	}
	before, err := e.allSubscriptions("")
	if err != nil {
		r.fail(name, "read subscriptions: "+err.Error(), nil)
		return
	}
	// The setup matches the registered context, so it is accepted and resolved to
	// that context; no event matches this filter during the run, so the probe never
	// starts a model.
	sub, err := e.subscribe(ctx.boundSession, newSessionArgs("linear", filters, e.runtime.id, e.runtime.harness, e.workspace, instruction, false))
	if err != nil {
		r.fail(name, "a setup matching the bound harness/workspace was rejected: "+err.Error(), nil)
		return
	}
	ctx.newSessionID = sub.ID
	harnessOverride := e.toolErrorText(ctx.boundSession, "amg_subscribe",
		newSessionArgs("linear", filters, e.runtime.id, overrideHarness, e.workspace, instruction, false))
	workspaceOverride := e.toolErrorText(ctx.boundSession, "amg_subscribe",
		newSessionArgs("linear", filters, e.runtime.id, e.runtime.harness, e.ompWS, instruction, false))
	after, readErr := e.allSubscriptions("")
	evidence := map[string]any{
		"subscription":       sub,
		"harness_override":   harnessOverride,
		"workspace_override": workspaceOverride,
		"before":             len(before),
		"after":              len(after),
	}
	switch {
	case readErr != nil:
		r.fail(name, "re-read subscriptions: "+readErr.Error(), evidence)
	case sub.Mode != modeNewSession || sub.OwnerID != ctx.ownerAgent:
		r.fail(name, fmt.Sprintf("the bound session's new-session subscription is mode=%q owner=%q", sub.Mode, sub.OwnerID), evidence)
	case !setupEqual(sub.NewSessionSetup, &wireSetup{Runtime: e.runtime.id, Harness: e.runtime.harness, Workspace: e.workspace, Instruction: instruction}):
		r.fail(name, fmt.Sprintf("the bound setup did not resolve to the registered context: %+v", sub.NewSessionSetup), evidence)
	case harnessOverride == "":
		r.fail(name, "a harness override of the bound context was accepted", evidence)
	case workspaceOverride == "":
		r.fail(name, "a workspace override of the bound context was accepted", evidence)
	case len(after) != len(before)+1:
		r.fail(name, fmt.Sprintf("the refused overrides changed the subscription count %d -> %d", len(before), len(after)), evidence)
	default:
		r.pass(name,
			"a plugin-bound session created a new-session subscription from its registered harness/workspace and both overrides were refused without persisting anything", evidence)
	}
}

// checkUnifiedDiscovery proves that a stable identity discovers its persistent
// subscriptions from any of its sessions while foreign callers see nothing.
func (r *runner) checkUnifiedDiscovery(e *env, ctx *unifiedContext) {
	const name = "subscription.discovery_by_owner"
	if ctx.inSessionID == "" || ctx.newSessionID == "" {
		r.unconfirmed(name, "the probe subscriptions were not created")
		return
	}
	creator, creatorErr := e.toolSubscriptions(ctx.sessOne)
	sameOwner, sameErr := e.toolSubscriptions(ctx.sessTwo)
	foreign, foreignErr := e.toolSubscriptions(ctx.sessOther)
	ownerList, ownerErr := e.allSubscriptions(ctx.ownerAgent)
	otherList, otherErr := e.allSubscriptions(ctx.otherAgent)
	evidence := map[string]any{
		"creator_visible":    subscriptionIDs(creator),
		"same_owner_visible": subscriptionIDs(sameOwner),
		"foreign_visible":    subscriptionIDs(foreign),
		"owner_filtered":     subscriptionIDs(ownerList),
		"other_filtered":     subscriptionIDs(otherList),
		"read_errors":        errText(creatorErr) + errText(sameErr) + errText(foreignErr) + errText(ownerErr) + errText(otherErr),
	}
	switch {
	case creatorErr != nil || sameErr != nil || foreignErr != nil || ownerErr != nil || otherErr != nil:
		r.fail(name, "reading subscriptions failed: "+evidence["read_errors"].(string), evidence)
	case !subscriptionHas(creator, ctx.inSessionID) || !subscriptionHas(creator, ctx.newSessionID):
		r.fail(name, "the creating session cannot manage both its in-session subscription and its identity's persistent subscription", evidence)
	case !subscriptionHas(sameOwner, ctx.newSessionID):
		r.fail(name, "a later session of the same stable identity cannot discover the persistent subscription", evidence)
	case subscriptionHas(sameOwner, ctx.inSessionID):
		r.fail(name, "a later session of the same identity is offered another session's in-session subscription", evidence)
	case subscriptionHas(foreign, ctx.newSessionID) || subscriptionHas(foreign, ctx.inSessionID):
		r.fail(name, "a foreign identity is offered another owner's subscriptions", evidence)
	case !subscriptionHas(ownerList, ctx.newSessionID) || subscriptionHas(otherList, ctx.newSessionID):
		r.fail(name, "the admin owner_id filter does not scope the management list by owner", evidence)
	default:
		r.pass(name,
			"the persistent subscription is discoverable by any session of its stable identity, invisible to a foreign identity, and the admin list scopes by owner_id", evidence)
	}
}

// checkUnifiedCancel proves the cancellation ownership rules for both modes and
// that a cancelled subscription performs no future action.
func (r *runner) checkUnifiedCancel(e *env, ctx *unifiedContext) {
	const name = "subscription.cancel_owner_checks"
	if ctx.inSessionID == "" || ctx.newSessionID == "" {
		r.unconfirmed(name, "the probe subscriptions were not created")
		return
	}
	unknownText := e.toolErrorText(ctx.sessTwo, "amg_unsubscribe", map[string]any{subscribeIDArg: "smoke-uni-missing"})
	foreignNewText := e.toolErrorText(ctx.sessOther, "amg_unsubscribe", map[string]any{subscribeIDArg: ctx.newSessionID})
	foreignInSessionText := e.toolErrorText(ctx.sessOther, "amg_unsubscribe", map[string]any{subscribeIDArg: ctx.inSessionID})
	otherSessionInSessionText := e.toolErrorText(ctx.sessTwo, "amg_unsubscribe", map[string]any{subscribeIDArg: ctx.inSessionID})
	// The same stable identity, in a later session, may cancel the persistent
	// row; only the creating session may cancel its own in-session row.
	ownerCancel := e.unsubscribe(ctx.sessTwo, ctx.newSessionID)
	creatorCancel := e.unsubscribe(ctx.sessOne, ctx.inSessionID)
	_, persistentFound, persistentGoneErr := e.subscriptionByID(ctx.newSessionID)
	_, inSessionFound, inSessionGoneErr := e.subscriptionByID(ctx.inSessionID)
	evidence := map[string]any{
		"unknown_id":               unknownText,
		"foreign_new_session":      foreignNewText,
		"foreign_in_session":       foreignInSessionText,
		"other_session_in_session": otherSessionInSessionText,
		"owner_cancel_error":       errText(ownerCancel),
		"creator_cancel_error":     errText(creatorCancel),
		"persistent_still_listed":  persistentFound,
		"in_session_still_listed":  inSessionFound,
		"read_errors":              errText(persistentGoneErr) + errText(inSessionGoneErr),
	}
	switch {
	case unknownText == "":
		r.fail(name, "an unknown subscription id was accepted", evidence)
		return
	case foreignNewText == "" || foreignInSessionText == "" || otherSessionInSessionText == "":
		r.fail(name, "a caller that is not the owner or creator cancelled a subscription", evidence)
		return
	case ownerCancel != nil:
		r.fail(name, "a later session of the same stable identity could not cancel the persistent subscription: "+ownerCancel.Error(), evidence)
		return
	case creatorCancel != nil:
		r.fail(name, "the creating session could not cancel its own in-session subscription: "+creatorCancel.Error(), evidence)
		return
	case persistentGoneErr != nil || inSessionGoneErr != nil:
		r.fail(name, "re-read the cancelled subscriptions: "+evidence["read_errors"].(string), evidence)
		return
	case persistentFound || inSessionFound:
		r.fail(name, "a cancelled subscription is still listed by the management route", evidence)
		return
	}
	// A cancelled persistent subscription must not launch. The in-session probe
	// watches the staging App: registration already auto-subscribes the session's
	// Inbox address, so only the staging App proves a cancelled rule stops
	// delivering, and a staged inbound request wakes nothing.
	probe, probeErr := e.subscribe(ctx.boundSession,
		newSessionArgs("linear", []any{eqCondition("data.action", "remove")}, e.runtime.id, e.runtime.harness, e.workspace, "smoke: cancelled probe", false))
	if probeErr != nil {
		r.fail(name, "create the cancellation probe subscription: "+probeErr.Error(), evidence)
		return
	}
	probeCancel := e.unsubscribe(ctx.sessTwo, probe.ID)
	stagingSub, stagingSubErr := e.subscribe(ctx.sessOne, map[string]any{subscribeAppArg: "unrecognized"})
	stagingCancel := e.unsubscribe(ctx.sessOne, stagingSub.ID)
	event, _, _, ingestErr := e.postWebhook(
		linearPayload("remove", "Issue", "lin-uuid-uni", "TACO-UNI", "Unified cancellation probe", "TACO", "started"),
		linearHeaders("smoke-lin-uni-cancel"))
	staged, _, _, stagedErr := e.postWebhook(map[string]any{"cancelled-probe": true}, nil)
	time.Sleep(2 * time.Second)
	triggers, triggersErr := e.uiTriggers(ctx.ownerAgent)
	_, launched := triggerFor(triggers, event.ID, ctx.newSessionID)
	_, probeLaunched := triggerFor(triggers, event.ID, probe.ID)
	page, pageErr := e.appEvents(ctx.sessOne, "unrecognized", "")
	delivered := hasEvent(page, staged.ID)
	evidence["probe_cancel_error"] = errText(probeCancel)
	evidence["staging_sub_error"] = errText(stagingSubErr)
	evidence["staging_cancel_error"] = errText(stagingCancel)
	evidence["event_id"] = event.ID
	evidence["cancelled_launch"] = launched
	evidence["probe_launch"] = probeLaunched
	evidence["staged_event"] = staged.ID
	evidence["staged_delivered"] = delivered
	evidence["probe_errors"] = errText(ingestErr) + errText(stagedErr) + errText(triggersErr) + errText(pageErr)
	switch {
	case probeCancel != nil:
		r.fail(name, "cancelling the probe subscription failed: "+probeCancel.Error(), evidence)
	case ingestErr != nil || stagedErr != nil || triggersErr != nil || pageErr != nil:
		r.fail(name, "the cancellation probes could not be read: "+evidence["probe_errors"].(string), evidence)
	case stagingSubErr != nil || stagingCancel != nil:
		r.fail(name, "the staging cancellation probe failed: "+errText(stagingSubErr)+errText(stagingCancel), evidence)
	case launched || probeLaunched:
		r.fail(name, "a cancelled new-session subscription still dispatched a trigger", evidence)
	case delivered:
		r.fail(name, "a cancelled in-session subscription still delivered an event", evidence)
	default:
		r.pass(name,
			"cancellation is refused for unknown ids, foreign owners and non-creator sessions, succeeds for both modes for the owner, and a cancelled subscription neither launches nor delivers", evidence)
	}
}

// checkUnifiedEndedCaller proves that an ended session keeps history readable
// but can neither create nor cancel a subscription.
func (r *runner) checkUnifiedEndedCaller(e *env, ctx *unifiedContext) {
	const name = "subscription.ended_caller_cannot_manage"
	const endedID = "smoke-uni-sess-ended"
	if _, err := e.registerOwnedSession(endedID, "Unified session to end", ctx.otherAgent, "omp", e.workspace, false); err != nil {
		r.fail(name, "register the session to end: "+err.Error(), nil)
		return
	}
	created, err := e.subscribe(endedID, map[string]any{subscribeAppArg: "inbox", subscribeChannelArg: "session." + endedID})
	if err != nil {
		r.fail(name, "subscribe before the end: "+err.Error(), nil)
		return
	}
	// A control subscription owned by an active sibling session proves that the
	// id used against the ended caller was valid and cancellable.
	control, controlErr := e.subscribe(ctx.sessTwo, map[string]any{subscribeAppArg: "inbox", subscribeChannelArg: "session." + ctx.sessTwo})
	if controlErr != nil {
		r.fail(name, "create the control subscription: "+controlErr.Error(), nil)
		return
	}
	if err := e.endSession(endedID); err != nil {
		r.fail(name, "end the session: "+err.Error(), nil)
		return
	}
	status := e.sessionStatus(endedID)
	createText := e.toolErrorText(endedID, "amg_subscribe", map[string]any{subscribeAppArg: "inbox", subscribeChannelArg: "session." + endedID})
	cancelText := e.toolErrorText(endedID, "amg_unsubscribe", map[string]any{subscribeIDArg: control.ID})
	_, readErr := e.tool(endedID, "amg_apps", nil)
	_, survivorFound, survivorErr := e.subscriptionByID(created.ID)
	controlErr = e.unsubscribe(ctx.sessTwo, control.ID)
	evidence := map[string]any{
		"status":               status,
		"create_error":         createText,
		"cancel_error":         cancelText,
		"target_subscription":  control,
		"history_read_error":   errText(readErr),
		"subscription_gone":    !survivorFound,
		"read_error":           errText(survivorErr),
		"control_cancel_error": errText(controlErr),
	}
	switch {
	case status != "ended":
		r.fail(name, fmt.Sprintf("the session did not reach the ended state: %q", status), evidence)
	case createText == "":
		r.fail(name, "an ended caller created a subscription", evidence)
	case cancelText == "":
		r.fail(name, "an ended caller cancelled an existing subscription", evidence)
	case readErr != nil:
		r.fail(name, "an ended caller could not read its history: "+readErr.Error(), evidence)
	case survivorErr != nil:
		r.fail(name, "re-read the ended caller's subscription: "+survivorErr.Error(), evidence)
	case survivorFound:
		r.fail(name, "the ended session's in-session subscription survived the explicit end", evidence)
	case controlErr != nil:
		r.fail(name, "the control subscription of an active session could not be cancelled: "+controlErr.Error(), evidence)
	default:
		r.pass(name,
			"an ended caller still reads history but can neither create nor cancel, its in-session subscription is gone, and an active session can still cancel the control subscription", evidence)
	}
}

// checkUnifiedWireShape proves the published record shape: the subscriber rules
// route carries only unified subscriptions, no record exposes the removed
// legacy keys, and the management list is an array filterable by owner.
func (r *runner) checkUnifiedWireShape(e *env, ctx *unifiedContext) {
	const name = "subscription.unified_wire_shape"
	// A fresh filtered subscription makes this shape assertion independent of
	// the order and cancellation of the other probes.
	probe, probeErr := e.subscribe(ctx.sessTwo, inSessionArgs("linear", false, []any{eqCondition("data.action", "remove")}))
	if probeErr != nil {
		r.fail(name, "create the shape probe subscription: "+probeErr.Error(), nil)
		return
	}
	defer func() { _ = e.unsubscribe(ctx.sessTwo, probe.ID) }()
	// A fresh new-session subscription proves the published snapshot carries the
	// Runtime target, independent of the other probes.
	runtimeProbe, runtimeProbeErr := e.subscribe(ctx.sessTwo,
		newSessionArgs("linear", []any{eqCondition("data.action", "remove")}, e.runtime.id, e.runtime.harness,
			e.workspace, "wire shape runtime snapshot", false))
	if runtimeProbeErr == nil {
		defer func() { _ = e.unsubscribe(ctx.sessTwo, runtimeProbe.ID) }()
	}
	status, body, err := e.getJSON("/api/v1/subscribers/"+ctx.sessTwo+"/rules", nil)
	if err != nil {
		r.fail(name, "read the subscriber rules route: "+err.Error(), nil)
		return
	}
	if status >= 300 {
		r.fail(name, fmt.Sprintf("the subscriber rules route answered HTTP %d: %s", status, errorText(body)), nil)
		return
	}
	var wrapper map[string]any
	if err := json.Unmarshal(body, &wrapper); err != nil {
		r.fail(name, "decode the subscriber rules route: "+err.Error(), map[string]any{"body": string(body)})
		return
	}
	keys := make([]string, 0, len(wrapper))
	for key := range wrapper {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	records := []map[string]any{}
	if raw, ok := wrapper["subscriptions"].([]any); ok {
		for _, item := range raw {
			if record, ok := item.(map[string]any); ok {
				records = append(records, record)
			}
		}
	}
	legacyKeys := []string{}
	missingKeys := []string{}
	withFilters := 0
	for _, record := range records {
		for _, key := range legacySubscriptionKeys {
			if _, ok := record[key]; ok {
				legacyKeys = append(legacyKeys, key)
			}
		}
		for _, key := range []string{"id", "mode", "owner_id", "app", "enabled"} {
			if _, ok := record[key]; !ok {
				missingKeys = append(missingKeys, key)
			}
		}
		if _, ok := record["filters"]; ok {
			withFilters++
		}
	}
	adminStatus, adminBody, adminErr := e.getJSON("/api/v1/subscriptions", nil)
	var adminList []map[string]any
	if adminErr == nil {
		if err := json.Unmarshal(adminBody, &adminList); err != nil {
			adminErr = fmt.Errorf("management route is not an array: %w (%s)", err, string(adminBody))
		}
	}
	sessionStatus, sessionBody, sessionErr := e.getJSON("/api/v1/subscriptions?owner_id="+ctx.sessTwo, nil)
	foreignStatus, foreignBody, foreignErr := e.getJSON("/api/v1/subscriptions?owner_id="+ctx.boundSession, nil)
	ownerScoped := true
	scopedHasProbe := false
	var sessionList []map[string]any
	if sessionErr == nil {
		if err := json.Unmarshal(sessionBody, &sessionList); err != nil {
			sessionErr = fmt.Errorf("owner-filtered route is not an array: %w (%s)", err, string(sessionBody))
		} else {
			for _, record := range sessionList {
				if record["owner_id"] != ctx.sessTwo {
					ownerScoped = false
				}
				if record["id"] == probe.ID {
					scopedHasProbe = true
				}
			}
		}
	}
	foreignHasProbe := false
	if foreignErr == nil {
		var foreignList []map[string]any
		if err := json.Unmarshal(foreignBody, &foreignList); err == nil {
			for _, record := range foreignList {
				if record["id"] == probe.ID {
					foreignHasProbe = true
				}
			}
		}
	}
	evidence := map[string]any{
		"probe":                      probe,
		"wrapper_keys":               keys,
		"records":                    len(records),
		"legacy_keys":                legacyKeys,
		"missing_keys":               missingKeys,
		"records_with_filters":       withFilters,
		"runtime_probe":              runtimeProbe,
		"runtime_probe_error":        errText(runtimeProbeErr),
		"management_status":          adminStatus,
		"management_records":         len(adminList),
		"owner_filtered_status":      sessionStatus,
		"owner_filtered":             len(sessionList),
		"owner_scoped":               ownerScoped,
		"owner_filtered_has_probe":   scopedHasProbe,
		"foreign_filtered_status":    foreignStatus,
		"foreign_filtered_has_probe": foreignHasProbe,
		"errors":                     errText(err) + errText(adminErr) + errText(sessionErr) + errText(foreignErr),
	}
	switch {
	case len(keys) != 1 || keys[0] != "subscriptions":
		r.fail(name, fmt.Sprintf("the subscriber rules route must carry only the unified subscriptions key, got %v", keys), evidence)
	case len(records) == 0:
		r.fail(name, "the subscriber rules route returned no unified record to inspect", evidence)
	case len(legacyKeys) > 0:
		r.fail(name, "a published record still exposes the removed keys: "+strings.Join(legacyKeys, ", "), evidence)
	case len(missingKeys) > 0:
		r.fail(name, "a published record is missing the required keys: "+strings.Join(missingKeys, ", "), evidence)
	case withFilters == 0:
		r.fail(name, "no published record exposes its filters", evidence)
	case runtimeProbeErr != nil:
		r.fail(name, "the runtime snapshot probe could not be created: "+runtimeProbeErr.Error(), evidence)
	case runtimeProbe.NewSessionSetup == nil || runtimeProbe.NewSessionSetup.Runtime != e.runtime.id ||
		runtimeProbe.NewSessionSetup.Harness != e.runtime.harness:
		r.fail(name, fmt.Sprintf("the published new-session snapshot is %+v, expected runtime %q with harness %q",
			runtimeProbe.NewSessionSetup, e.runtime.id, e.runtime.harness), evidence)
	case adminErr != nil:
		r.fail(name, "the management list could not be read: "+adminErr.Error(), evidence)
	case sessionErr != nil:
		r.fail(name, "the owner-filtered management list could not be read: "+sessionErr.Error(), evidence)
	case foreignErr != nil:
		r.fail(name, "the foreign-owner management list could not be read: "+foreignErr.Error(), evidence)
	case !ownerScoped || !scopedHasProbe:
		r.fail(name, "the owner_id filter neither scoped nor returned the probe subscription", evidence)
	case foreignHasProbe:
		r.fail(name, "another owner's filter returned this owner's subscription", evidence)
	default:
		r.pass(name,
			fmt.Sprintf("the rules route carries only subscriptions, %d unified records expose the required keys with no legacy names, and the management list scopes by owner_id", len(records)), evidence)
	}
}

// checkTriggerFailure covers the two failure boundaries of the settled design.
//
// A new-session subscription that names a Runtime which is not registered is
// refused at creation: no durable row is persisted and the error names the
// Runtime. A subscription that names a registered target which cannot create
// its session fails visibly on the matching event, keeps the triggering event
// readable and produces no gateway-local runner fallback.
func (r *runner) checkTriggerFailure(e *env, f *fixture) {
	if !r.group("trigger.failure") {
		return
	}
	// ---- creation-time rejection -------------------------------------------
	const creationName = "subscription.unregistered_runtime_rejected_at_creation"
	const owner = "smoke-agent-unavailable"
	const subscriptionID = "smoke-sub-unavailable"
	const absentRuntime = "smoke-rt-absent"
	settings, err := json.Marshal(map[string]any{
		"title":    "Smoke Agent (unregistered runtime)",
		"settings": map[string]any{"harness": "cursor", "workspace": e.workspace, "args": []string{}},
	})
	if err != nil {
		r.fail(creationName, "marshal agent settings: "+err.Error(), nil)
		return
	}
	if _, err := e.cli("agent", "set", owner, "--url", e.gw.url, "--json", string(settings)); err != nil {
		r.fail(creationName, "amg agent set failed: "+err.Error(), nil)
		return
	}
	body, err := json.Marshal(durableNewSessionBody(owner, "github",
		[]any{eqCondition("type", "issues.closed")}, true, false, absentRuntime, "cursor", e.workspace, "smoke: unregistered runtime"))
	if err != nil {
		r.fail(creationName, "marshal the durable subscription: "+err.Error(), nil)
		return
	}
	putErr := error(nil)
	if _, err := e.cli("subscription", "put", subscriptionID, "--url", e.gw.url, "--json", string(body)); err != nil {
		putErr = err
	}
	stored, found, readErr := e.subscriptionByID(subscriptionID)
	creationEvidence := map[string]any{
		"absent_runtime":     absentRuntime,
		"put_error":          errText(putErr),
		"subscription_id":    subscriptionID,
		"subscription":       stored,
		"subscription_found": found,
		"read_error":         errText(readErr),
		"registry":           runtimeIDsOf(e),
	}
	switch {
	case readErr != nil && stored.ID != "":
		r.fail(creationName, "the created row could not be read back: "+readErr.Error(), creationEvidence)
	case putErr == nil:
		r.fail(creationName,
			"a new-session subscription naming an unregistered Runtime was accepted; creation must reject an execution target that is not registered",
			creationEvidence)
	case !strings.Contains(putErr.Error(), absentRuntime):
		r.fail(creationName, "the refused creation does not name the Runtime: "+putErr.Error(), creationEvidence)
	case found:
		r.fail(creationName, "a refused creation still persisted a durable subscription", creationEvidence)
	default:
		r.pass(creationName,
			"a new-session subscription naming an unregistered Runtime is refused at creation, names it and persists no row: "+putErr.Error(),
			creationEvidence)
	}

	// ---- a registered target whose owning plugin is disabled ---------------
	//
	// The dispatch boundary is exercised deterministically: the durable row is
	// written while the selected registered Runtime is enabled, then its actual
	// owning plugin is disabled through the production lifecycle route, so the
	// matching event must fail visibly with no gateway-local fallback. The plugin
	// is re-enabled in deferred cleanup; native sessions the Runtime already owns
	// are unaffected by disabling the plugin.
	const dispatchName = "trigger.unavailable_runtime_explicit_failure"
	const dispatchOwner = "smoke-agent-unavailable-target"
	const dispatchSubscription = "smoke-sub-unavailable-target"
	list, _, listErr := e.runtimeDirectory()
	if listErr != nil {
		r.unconfirmed(dispatchName, "the runtime directory could not be read: "+listErr.Error())
		return
	}
	ownerPlugin := ""
	for _, record := range list {
		if record.ID == e.runtime.id {
			ownerPlugin = record.PluginID
			break
		}
	}
	if ownerPlugin == "" {
		r.unconfirmed(dispatchName,
			"the run's selected Runtime "+e.runtime.id+" is not published with an owning plugin, so no plugin could be disabled")
		return
	}
	dispatchSettings, err := json.Marshal(map[string]any{
		"title":    "Smoke Agent (disabled runtime plugin)",
		"settings": map[string]any{"harness": e.runtime.harness, "workspace": e.workspace, "args": []string{}},
	})
	if err != nil {
		r.fail(dispatchName, "marshal agent settings: "+err.Error(), nil)
		return
	}
	if _, err := e.cli("agent", "set", dispatchOwner, "--url", e.gw.url, "--json", string(dispatchSettings)); err != nil {
		r.fail(dispatchName, "amg agent set failed: "+err.Error(), nil)
		return
	}
	dispatchBody, err := json.Marshal(durableNewSessionBody(dispatchOwner, "github",
		[]any{eqCondition("type", "issues.closed")}, true, false, e.runtime.id, e.runtime.harness, e.workspace, "smoke: disabled runtime plugin"))
	if err != nil {
		r.fail(dispatchName, "marshal the durable subscription: "+err.Error(), nil)
		return
	}
	// The row is created while the Runtime is genuinely registered and enabled.
	if _, err := e.cli("subscription", "put", dispatchSubscription, "--url", e.gw.url, "--json", string(dispatchBody)); err != nil {
		r.fail(dispatchName, "a subscription naming the registered target "+e.runtime.id+" was refused at creation: "+err.Error(), nil)
		return
	}
	registeredBefore := containsString(runtimeIDsOf(e), e.runtime.id)
	disableErr := e.pluginEnabled(ownerPlugin, false)
	defer func() {
		if err := e.pluginEnabled(ownerPlugin, true); err != nil {
			r.logf("re-enabling the runtime plugin %s failed: %v", ownerPlugin, err)
			return
		}
		back := false
		pollUntil(time.Now().Add(30*time.Second), time.Second, func() (bool, string) {
			back = containsString(runtimeIDsOf(e), e.runtime.id)
			return back, "runtime directory"
		})
		r.logf("runtime plugin %s re-enabled; selected Runtime republished=%v", ownerPlugin, back)
	}()
	disabledIDs := runtimeIDsOf(e)
	event, _, _, err := e.postWebhook(githubIssuePayload("closed", 51, "arcadia/amg", "Disabled runtime plugin event"),
		githubHeaders("issues", "smoke-gh-unavailable"))
	if err != nil {
		r.fail(dispatchName, "ingest the matching event: "+err.Error(), nil)
		return
	}
	trigger, detail := r.awaitTerminalTrigger(e, dispatchOwner, event.ID, dispatchSubscription, 60*time.Second)
	ownerEvents, _ := e.uiEvents(dispatchOwner, "github", 50)
	preserved := hasEvent(ownerEvents, event.ID)
	evidence := map[string]any{
		"owning_plugin":          ownerPlugin,
		"target_id":              e.runtime.id,
		"registered_before":      registeredBefore,
		"disable_error":          errText(disableErr),
		"runtimes_after_disable": disabledIDs,
		"trigger":                trigger,
		"trigger_status":         trigger.Status,
		"trigger_error":          trigger.Error,
		"session_id":             trigger.SessionID,
		"session_registered":     e.sessionVisible(trigger.SessionID),
		"event_id":               event.ID,
		"event_preserved":        preserved,
		"probe":                  detail,
	}
	switch {
	case disableErr != nil:
		r.fail(dispatchName, "disabling the owning plugin "+ownerPlugin+" failed: "+disableErr.Error(), evidence)
	case !registeredBefore:
		r.fail(dispatchName, "the selected Runtime "+e.runtime.id+" was not registered before the fixture was built", evidence)
	case containsString(disabledIDs, e.runtime.id):
		r.fail(dispatchName, "the selected Runtime stayed published after its owning plugin was disabled", evidence)
	case trigger.ID == "":
		r.fail(dispatchName, "no trigger reached a terminal status: "+detail, evidence)
	case trigger.Runtime != "" && trigger.Runtime != e.runtime.id:
		r.fail(dispatchName, fmt.Sprintf("the dispatch reported Runtime %q instead of the named registered target %q, which would be a silent reroute", trigger.Runtime, e.runtime.id), evidence)
	case trigger.Runtime == "" && !strings.Contains(trigger.Error, e.runtime.id):
		r.fail(dispatchName, "the recorded failure neither names the targeted Runtime nor its runtime id: "+trigger.Error, evidence)
	case trigger.Status != "failed":
		r.fail(dispatchName, fmt.Sprintf("a matching event for a Runtime whose plugin is disabled must fail visibly, got status %q", trigger.Status), evidence)
	case strings.TrimSpace(trigger.Error) == "":
		r.fail(dispatchName, "the failed creation carries no visible reason", evidence)
	case trigger.SessionID != "" || evidence["session_registered"].(bool):
		r.fail(dispatchName, "a failed creation still produced a session", evidence)
	case !preserved:
		r.fail(dispatchName, "the triggering event was not preserved for the owner", evidence)
	default:
		r.pass(dispatchName,
			"with the owning plugin "+ownerPlugin+" disabled the named Runtime "+e.runtime.id+" failed visibly, registered no session and left the triggering event readable, with no gateway-local fallback",
			evidence)
	}
}

// runtimeIDsOf returns the runtime ids the live gateway publishes, for evidence.
func runtimeIDsOf(e *env) []string {
	list, _, err := e.runtimeDirectory()
	if err != nil {
		return nil
	}
	return runtimeIDs(list)
}

// checkDurableNewSessionLaunch proves that a durable new-session subscription
// from the management route starts a real OMP session, that the launch uses the
// creation-time setup snapshot instead of the owner's live Agent settings, that
// enable-notify=false keeps the trigger event silent, and that the same event
// never starts a second session.
func (r *runner) checkDurableNewSessionLaunch(e *env, f *fixture) {
	const launch = "trigger.runtime_real_session_launch"
	const promptCheck = "trigger.runtime_initial_prompt_evidence"
	const displayCheck = "trigger.runtime_entry_local_display"
	dependents := []string{
		promptCheck,
		displayCheck,
		"trigger.runtime_amg_open_receipt",
		"trigger.runtime_agent_reply",
		"trigger.runtime_no_repeat_same_event",
		"subscription.setup_snapshot_immutable",
		"subscription.new_session_notify_false_silent",
	}
	if !r.group("trigger.rules") {
		return
	}
	const owner = "smoke-omp-agent"
	const subscriptionID = "smoke-omp-durable-subscription"
	unavailableWorkspace := filepath.Join(e.root, "agent-workspace-unavailable")
	if e.runtime.id == "" {
		r.failPrereq(launch, "no session can be created because "+runtimePrereqReason,
			"ship a plugin whose manifest declares runtimes[] and let the subscription target it through new-session-setup.runtime; the smoke harness never starts a harness process itself",
			map[string]any{"runtime": e.runtime, "plugin_dir": e.runtime.pluginDir})
		r.unconfirmedAll(runtimePrereqReason, dependents...)
		return
	}
	// The release file this fixture's launched session waits for, in the very
	// workspace that session runs in.
	gate := notifyGatePath(e.ompWS)
	instruction := ompInstruction("session."+f.sessA, gate)
	settings, marshalErr := json.Marshal(map[string]any{
		"title":    "Smoke OMP Agent",
		"settings": map[string]any{"harness": e.runtime.harness, "workspace": e.ompWS, "args": []string{}},
	})
	if marshalErr != nil {
		r.fail(launch, "marshal agent settings: "+marshalErr.Error(), nil)
		r.unconfirmedAll("no real session was launched", dependents...)
		return
	}
	if _, err := e.cli("agent", "set", owner, "--url", e.gw.url, "--json", string(settings)); err != nil {
		r.fail(launch, "amg agent set (Runtime harness) failed: "+err.Error(), nil)
		r.unconfirmedAll("the durable owner could not be registered", dependents...)
		return
	}
	body, marshalErr := json.Marshal(durableNewSessionBody(owner, "github",
		[]any{eqCondition("type", "issues.opened")}, true, false, e.runtime.id, e.runtime.harness, e.ompWS, instruction))
	if marshalErr != nil {
		r.fail(launch, "marshal the durable subscription: "+marshalErr.Error(), nil)
		r.unconfirmedAll("the durable subscription could not be marshalled", dependents...)
		return
	}
	if _, err := e.cli("subscription", "put", subscriptionID, "--url", e.gw.url, "--json", string(body)); err != nil {
		r.fail(launch, "amg subscription put (omp) failed: "+err.Error(), nil)
		r.unconfirmedAll("the durable subscription could not be persisted", dependents...)
		return
	}
	f.ompAgent, f.ompRule = owner, subscriptionID

	// The setup snapshot is recorded at creation. Replacing the owner's live
	// settings must neither rewrite the stored snapshot nor change the launch.
	snapshotBefore, found, snapshotReadErr := e.subscriptionByID(subscriptionID)
	liveSettings, _ := json.Marshal(map[string]any{
		"title":    "Smoke OMP Agent (rewritten after subscription creation)",
		"settings": map[string]any{"harness": "cursor", "workspace": unavailableWorkspace, "args": []string{}},
	})
	var liveErr error
	if _, err := e.cli("agent", "set", owner, "--url", e.gw.url, "--json", string(liveSettings)); err != nil {
		liveErr = err
	}
	snapshotAfter, _, _ := e.subscriptionByID(subscriptionID)
	snapshotKept := snapshotAfter.NewSessionSetup != nil &&
		setupEqual(snapshotBefore.NewSessionSetup, snapshotAfter.NewSessionSetup) &&
		snapshotAfter.NewSessionSetup.Runtime == e.runtime.id &&
		snapshotAfter.NewSessionSetup.Harness == e.runtime.harness &&
		snapshotAfter.NewSessionSetup.Workspace == e.ompWS &&
		snapshotAfter.NewSessionSetup.Instruction == instruction
	snapshotEvidence := map[string]any{
		"subscription_id":     subscriptionID,
		"found":               found,
		"read_error":          errText(snapshotReadErr),
		"snapshot_before":     snapshotBefore,
		"snapshot_after":      snapshotAfter,
		"live_settings_after": map[string]any{"harness": "cursor", "workspace": unavailableWorkspace},
		"live_settings_error": errText(liveErr),
		"snapshot_kept":       snapshotKept,
	}

	event, _, _, err := e.postWebhook(githubIssuePayload("opened", 61, "arcadia/amg", "Smoke: durable new-session trigger"),
		githubHeaders("issues", "smoke-gh-omp"))
	if err != nil {
		r.fail(launch, "ingest the matching event: "+err.Error(), nil)
		r.unconfirmedAll("no matching event was ingested", dependents...)
		return
	}
	f.ompEvent = event.ID
	trigger, launchDetail := r.awaitStartedTrigger(e, owner, event.ID, subscriptionID, e.cfg.ompTimeout)
	f.ompSession = trigger.SessionID
	evidenceLog := e.sessionEvidence(trigger.SessionID)
	sessionVisible := e.sessionVisible(trigger.SessionID)
	runtimeMatched := trigger.Runtime == e.runtime.id
	entryPresent := triggerReceiptPresent(trigger)
	launched := trigger.Status == "started" && trigger.SessionID != "" && sessionVisible
	// enable-notify=false controls the notification, not the launch: the trigger
	// event is one unread badge and no notification in the new session. Reading an
	// event clears its unread badge, and the fixture's own second step reads it, so
	// the badge is read here while that session still waits on its release file and
	// the release follows at once.
	unread, notified, stateDetail := -1, false, "no launch"
	if launched {
		unread, notified, stateDetail = r.launchedSessionState(e, trigger.SessionID, "github", event.ID, 1, false, 20*time.Second)
	}
	gateDetail := r.releaseNotifyGate(e, trigger, gate)
	proof, promptDetail := r.awaitNativeInitialInput(e, trigger, event.Summary, event.ID, instruction, e.cfg.ompTimeout)
	evidence := map[string]any{
		"trigger":                          trigger,
		"trigger_status":                   trigger.Status,
		"trigger_error":                    trigger.Error,
		"session_id":                       trigger.SessionID,
		"session_registered_in_gateway":    sessionVisible,
		"runtime":                          e.runtime.id,
		"trigger_runtime":                  trigger.Runtime,
		"runtime_request_id":               trigger.RuntimeRequestID,
		"runtime_session_ref":              trigger.RuntimeSessionRef,
		"entry_present":                    entryPresent,
		"event_id":                         event.ID,
		"instruction":                      instruction,
		"initial_prompt_missing":           proof.Missing,
		"initial_prompt_id_count":          proof.EventIDCount,
		"initial_prompt_instruction_count": proof.InstructionCount,
		"initial_prompt_entry_bytes":       len(proof.Entry),
		"initial_prompt_excerpt":           tail(proof.Entry, 2000),
		"initial_prompt_probe":             promptDetail,
		"native_capture_error":             proof.CaptureError,
		"native_read_command":              proof.ReadCommand,
		"native_get_command":               proof.GetCommand,
		"native_agent":                     proof.Agent,
		"native_shape":                     proof.Shape,
		"native_transport":                 proof.Transport,
		"native_transcript":                proof.Transcript,
		"native_ref_matches_entry":         refMatchesAgent(trigger, proof.Agent),
		"evidence_log_bytes":               len(evidenceLog),
		"evidence_log_tail":                tail(evidenceLog, 4000),
	}
	snapshotEvidence["launch_status"] = trigger.Status
	snapshotEvidence["launch_error"] = trigger.Error
	snapshotEvidence["launched"] = launched
	switch {
	case snapshotReadErr != nil || !found:
		r.fail("subscription.setup_snapshot_immutable",
			"the durable subscription could not be read back: "+errText(snapshotReadErr), snapshotEvidence)
	case liveErr != nil:
		r.fail("subscription.setup_snapshot_immutable",
			"rewriting the owner's live Agent settings failed: "+liveErr.Error(), snapshotEvidence)
	case !snapshotKept:
		r.fail("subscription.setup_snapshot_immutable",
			"rewriting the owner's live Agent settings changed the stored setup snapshot", snapshotEvidence)
	case !launched:
		r.fail("subscription.setup_snapshot_immutable",
			fmt.Sprintf("the live settings now name an unavailable harness and workspace, and the matching event started no session from the snapshot (status=%q error=%q): %s",
				trigger.Status, trigger.Error, launchDetail), snapshotEvidence)
	default:
		r.pass("subscription.setup_snapshot_immutable",
			"the durable subscription kept its creation-time setup snapshot: after the owner's live settings were replaced with an unavailable harness and workspace, the matching event still started a real session", snapshotEvidence)
	}
	switch {
	case !launched:
		r.failPrereq(launch,
			fmt.Sprintf("no real session was registered for the durable subscription (status=%q session=%q visible=%v error=%q): %s",
				trigger.Status, trigger.SessionID, sessionVisible, trigger.Error, launchDetail),
			"the selected Runtime must create its own session and register it with POST /api/v1/sessions carrying the trigger id", evidence)
	case !runtimeMatched:
		r.fail(launch, fmt.Sprintf("the trigger was delivered to runtime %q, expected %q", trigger.Runtime, e.runtime.id), evidence)
	case !entryPresent:
		r.fail(launch, "the created session carries no user-facing entry for the user", evidence)
	default:
		r.pass(launch,
			fmt.Sprintf("the durable new-session subscription had Runtime %s create session %s for event %s, registered against the trigger id with a user-facing entry",
				trigger.Runtime, trigger.SessionID, event.ID), evidence)
	}
	switch {
	case !launched:
		r.unconfirmed(promptCheck, "no real session was launched")
	case len(proof.Missing) > 0:
		r.fail(promptCheck,
			fmt.Sprintf("the initial input of session %s is not proven by its own native transcript, missing: %s", trigger.SessionID, strings.Join(proof.Missing, ", ")), evidence)
	case !refMatchesAgent(trigger, proof.Agent):
		r.fail(promptCheck,
			fmt.Sprintf("the Runtime reported session reference %q while its own entry targets agent %q", trigger.RuntimeSessionRef, proof.Agent), evidence)
	case proof.InstructionCount != 1:
		r.fail(promptCheck, fmt.Sprintf("the configured instruction appears %d times in the session's own initial user entry, expected exactly one initial injection", proof.InstructionCount), evidence)
	default:
		r.pass(promptCheck,
			"the created session's own native transcript shows its initial user entry carrying the event id, the summary and the configured instruction exactly once", evidence)
	}

	// The entry must be the one an operator can actually open on this machine.
	// A Tern session is shown by this machine's own Tern, including a session that
	// lives on another host, so the entry has to name that program and the very
	// session the Runtime's own reference reports. An entry of another shape is
	// not claimed here.
	entryBinary, entrySession, entryProblem := nativeEntryDisplay(trigger)
	entryRef, entryRefOK := parseNativeRuntimeRef(trigger.RuntimeSessionRef)
	displayEvidence := map[string]any{
		"entry":                string(trigger.Entry),
		"native_entry":         entryBinary,
		"native_entry_session": entrySession,
		"runtime_session_ref":  trigger.RuntimeSessionRef,
		"ref_session":          entryRef.Name,
		"problem":              entryProblem,
	}
	switch {
	case !entryPresent:
		r.unconfirmed(displayCheck, "the created session carries no user-facing entry")
	case entrySession == "" && entryProblem == "":
		r.unconfirmed(displayCheck, "the entry is not a display command this check can open on this machine")
	case entryProblem != "":
		r.fail(displayCheck, "the created session's entry cannot be opened on this machine: "+entryProblem, displayEvidence)
	case entryRefOK && entrySession != entryRef.Name:
		r.fail(displayCheck,
			fmt.Sprintf("the entry shows native session %q while the Runtime reference names %q", entrySession, entryRef.Name), displayEvidence)
	default:
		r.pass(displayCheck,
			fmt.Sprintf("the created session's entry is this machine's own %s switching to native session %q, the very session the Runtime reference reports, and the program exists and is executable here; the entry is a Tern control command, so it displays the session when run from a Tern pane (it reports its own error otherwise)",
				entryBinary, entrySession), displayEvidence)
	}

	notifyEvidence := map[string]any{
		"session_id":                       trigger.SessionID,
		"event_id":                         event.ID,
		"unread":                           unread,
		"notified":                         notified,
		"initial_prompt_instruction_count": proof.InstructionCount,
		"probe":                            stateDetail,
		"notify_gate":                      gate,
		"notify_gate_release":              gateDetail,
	}
	switch {
	case !launched:
		r.unconfirmed("subscription.new_session_notify_false_silent", "no real session was launched")
	case unread != 1:
		r.fail("subscription.new_session_notify_false_silent",
			fmt.Sprintf("the new session must carry the trigger event as exactly one unread badge, got %d: %s", unread, stateDetail), notifyEvidence)
	case notified:
		r.fail("subscription.new_session_notify_false_silent",
			"enable-notify=false still raised a notification for the trigger event", notifyEvidence)
	case proof.InstructionCount != 1:
		r.fail("subscription.new_session_notify_false_silent",
			fmt.Sprintf("the session's own initial user entry carries the configured instruction %d times, expected exactly one initial injection", proof.InstructionCount), notifyEvidence)
	default:
		r.pass("subscription.new_session_notify_false_silent",
			"enable-notify=false launched the session silently: the trigger event is exactly one unread badge with no notification and the initial input was injected once", notifyEvidence)
	}

	// The model's own amg_open receipt is the required proof of a real session.
	seen, receiptDetail := false, "no launch"
	if launched {
		seen, receiptDetail = r.awaitSeen(e, trigger.SessionID, event.ID, e.cfg.ompTimeout)
	}
	receiptEvidence := map[string]any{
		"session_id":        trigger.SessionID,
		"event_id":          event.ID,
		"seen":              seen,
		"probe":             receiptDetail,
		"evidence_log_tail": tail(e.sessionEvidence(f.ompSession), 4000),
		"gateway_log_tail":  tail(e.gw.logTail(40), 2000),
	}
	if !seen {
		r.fail("trigger.runtime_amg_open_receipt",
			"the launched session never marked the event seen through a real amg_open call: "+receiptDetail, receiptEvidence)
	} else {
		r.pass("trigger.runtime_amg_open_receipt",
			"the session created by the registered Runtime used amg_open on the event (state.seen=true)", receiptEvidence)
	}

	// The acknowledgement is model-dependent, so it is given a bounded window
	// before the controlled end. The required evidence stays the amg_open
	// receipt asserted above.
	replied, replyDetail := false, "no launch"
	if launched {
		replied, replyDetail = pollUntil(time.Now().Add(30*time.Second), 2*time.Second, func() (bool, string) {
			messages, err := e.appEvents(f.sessA, "inbox", "")
			if err != nil {
				return false, "read acknowledgement messages: " + err.Error()
			}
			for _, row := range messages.Events {
				if row.AppID == "inbox" && strings.Contains(row.Summary.Body, "amg-omp-ack") {
					return true, "acknowledged by " + row.ID
				}
			}
			return false, "no amg-omp-ack message on the target session yet"
		})
	}
	if replied {
		r.pass("trigger.runtime_agent_reply",
			"the Runtime-hosted session also sent its controlled amg_send acknowledgement",
			map[string]any{"target": "session." + f.sessA, "probe": replyDetail})
	} else {
		r.unconfirmed("trigger.runtime_agent_reply",
			"observed no amg-omp-ack message in the bounded window; the required amg_open receipt is reported separately")
	}

	// The Runtime owns the session it created. Unless the operator asked for an
	// explicit end, this run leaves it running and records its native entry so
	// the session can be attached to and interacted with afterwards. An explicit
	// end ends both the gateway's session and, when the entry names one this
	// program can close, the Runtime's own native session - never another.
	hasReceipt := triggerReceiptPresent(trigger)
	if e.cfg.endRuntimeSessions {
		if trigger.SessionID != "" {
			if err := e.endSession(trigger.SessionID); err != nil {
				r.logf("ending the session %s failed: %v", trigger.SessionID, err)
			} else {
				status := ""
				pollUntil(time.Now().Add(20*time.Second), time.Second, func() (bool, string) {
					status = e.sessionStatus(trigger.SessionID)
					return status == "ended", "status=" + status
				})
				r.logf("session %s status after controlled end: %s", trigger.SessionID, status)
			}
		}
		if hasReceipt {
			e.endNativeRuntimeSession(r, trigger)
		}
	} else if launched || hasReceipt {
		e.retainRuntimeSession(trigger, event.ID, subscriptionID)
	}

	// A repeated delivery of the same event must not start a second session.
	before, _ := e.uiSubscribers()
	again, _, _, err := e.postWebhook(githubIssuePayload("opened", 61, "arcadia/amg", "Smoke: durable new-session trigger"),
		githubHeaders("issues", "smoke-gh-omp"))
	triggers, _ := e.uiTriggers(owner)
	after, _ := e.uiSubscribers()
	count := 0
	for _, trg := range triggers {
		if trg.EventID == event.ID && trg.SubscriptionID == subscriptionID {
			count++
		}
	}
	repeatEvidence := map[string]any{
		"subscription_id":    subscriptionID,
		"event_id":           event.ID,
		"redelivered_event":  errText(err),
		"trigger_count":      count,
		"subscribers_before": len(before),
		"subscribers_after":  len(after),
		"same_event":         again.ID == event.ID,
	}
	if count != 1 || len(after) != len(before) || again.ID != event.ID {
		r.fail("trigger.runtime_no_repeat_same_event",
			fmt.Sprintf("a repeated delivery must not start a second session (triggers=%d subscribers %d->%d)", count, len(before), len(after)), repeatEvidence)
	} else {
		r.pass("trigger.runtime_no_repeat_same_event",
			"the same event never starts a second session for the same subscription", repeatEvidence)
	}

	// Retire the durable row: every later event in this run must not be able to
	// start another session from it. The deletion itself is asserted by
	// cli.subscription_put_delete.
	if _, err := e.cli("subscription", "delete", subscriptionID, "--url", e.gw.url); err != nil {
		r.logf("deleting the durable subscription %s failed: %v", subscriptionID, err)
	}
}

// notifyGateWait bounds the fixture's own wait for its release file. The gate is a
// barrier, not a deadline: a launched session that is never released still
// proceeds after this bound and reports its own outcome, so a lost release fails
// the checks below with evidence instead of hanging the session.
const notifyGateWait = 60 * time.Second

// notifyGatePath is the release file one launched new-session fixture waits for
// before it reads the trigger event. It lives in that fixture's own workspace, so
// the file and the session that waits for it belong to the same run.
func notifyGatePath(workspace string) string {
	return filepath.Join(workspace, "amg-notify-gate")
}

// notifyGateWaitCommand is the bounded wait such a fixture runs first: it returns
// as soon as the runner released the gate, and gives up on its own bound.
func notifyGateWaitCommand(path string) string {
	steps := int(notifyGateWait / (200 * time.Millisecond))
	return fmt.Sprintf("i=0; while [ ! -e %s ] && [ \"$i\" -lt %d ]; do sleep 0.2; i=$((i+1)); done",
		nativeShellQuote(path), steps)
}

// toolNewSessionInstruction is the controlled instruction for the tool-created
// new-session launch. It is deliberately distinct from the durable scenario so
// the initial-prompt assertion proves which snapshot was used.
//
// Its first step is a bounded wait for the release file the runner owns: reading
// an event clears its unread badge and deletes its notification, so the runner
// must observe that state before the session's own model is allowed to read the
// event, and the wait is what keeps those two apart.
func toolNewSessionInstruction(targetSession, gate string) string {
	return fmt.Sprintf("受控 tool 新会话验证：不要修改任何文件、不要写入用户工作区，只做下面三步。"+
		"第一步先在 Bash 里运行这条有界等待命令，等验证方创建释放文件 %s 之后再继续（最多等 %d 秒，文件出现即继续；如果这条命令无法运行就直接进入第二步）：%s；"+
		"第二步必须真实调用 amg_open 工具，event_id 使用上文给出的 Event ID，并确认返回的 state.seen 为 true；"+
		"第三步调用 amg_send 工具，format 为 amg.message.v1，content 为 amg-tool-ack，target 为 %s；随后直接结束本轮并停止。",
		gate, int(notifyGateWait.Seconds()), notifyGateWaitCommand(gate), targetSession)
}

// checkToolNewSessionLifecycle proves that a new-session subscription created by
// a session tool belongs to the stable identity, survives its creator's end,
// still starts a fresh real session that reads the event through amg_open, that
// enable-notify=true raises that new session's notification for the trigger
// event exactly once, and that cancellation from the launched session neither
// stops the running session nor launches again.
func (r *runner) checkToolNewSessionLifecycle(e *env, f *fixture) {
	const survive = "subscription.tool_new_session_survives_creator_end"
	const notifiedCheck = "subscription.new_session_notify_true_notified"
	const cancelCheck = "subscription.cancel_does_not_stop_started_session"
	if !r.group("subscription.tool") {
		return
	}
	const owner = "smoke-tool-agent"
	const creator = "smoke-sess-tool-creator"
	if e.runtime.id == "" {
		r.failPrereq(survive, "no session can be created because "+runtimePrereqReason,
			"ship a plugin whose manifest declares runtimes[] and let the subscription target it through new-session-setup.runtime; the smoke harness never starts a harness process itself",
			map[string]any{"runtime": e.runtime, "plugin_dir": e.runtime.pluginDir})
		r.unconfirmedAll(runtimePrereqReason, notifiedCheck, cancelCheck)
		return
	}
	// The release file this fixture's launched session waits for, in the very
	// workspace that session runs in.
	gate := notifyGatePath(e.ompWS2)
	instruction := toolNewSessionInstruction("session."+f.sessA, gate)
	settings, marshalErr := json.Marshal(map[string]any{
		"title":    "Smoke tool-created new-session agent",
		"settings": map[string]any{"harness": e.runtime.harness, "workspace": e.ompWS2, "args": []string{}},
	})
	if marshalErr != nil {
		r.fail(survive, "marshal agent settings: "+marshalErr.Error(), nil)
		r.unconfirmedAll("the stable owner could not be registered", notifiedCheck, cancelCheck)
		return
	}
	if _, err := e.cli("agent", "set", owner, "--url", e.gw.url, "--json", string(settings)); err != nil {
		r.fail(survive, "amg agent set failed: "+err.Error(), nil)
		r.unconfirmedAll("the stable owner could not be registered", notifiedCheck, cancelCheck)
		return
	}
	if _, err := e.registerOwnedSession(creator, "Smoke tool-created session", owner, e.runtime.harness, e.ompWS2, false); err != nil {
		r.fail(survive, "register the creator session: "+err.Error(), nil)
		r.unconfirmedAll("the creator session could not be registered", notifiedCheck, cancelCheck)
		return
	}
	sub, err := e.subscribe(creator,
		newSessionArgs("github", []any{eqCondition("type", "issues.opened")}, e.runtime.id, e.runtime.harness, e.ompWS2, instruction, true))
	if err != nil {
		r.fail(survive, "amg_subscribe mode=new-session failed: "+err.Error(), nil)
		r.unconfirmedAll("the new-session subscription was not created", notifiedCheck, cancelCheck)
		return
	}
	recordEvidence := map[string]any{"subscription": sub}
	switch {
	case sub.Mode != modeNewSession || sub.OwnerID != owner || sub.CreatedBySessionID != creator:
		r.fail(survive, fmt.Sprintf("the tool-created record is mode=%q owner=%q created_by=%q", sub.Mode, sub.OwnerID, sub.CreatedBySessionID), recordEvidence)
		r.unconfirmedAll("the record did not match the request", notifiedCheck, cancelCheck)
		return
	case sub.App != "github" || !sub.EnableNotify || sub.Channel != "":
		r.fail(survive, fmt.Sprintf("the tool-created record has app=%q enable-notify=%v channel=%q", sub.App, sub.EnableNotify, sub.Channel), recordEvidence)
		r.unconfirmedAll("the record did not match the request", notifiedCheck, cancelCheck)
		return
	case !setupEqual(sub.NewSessionSetup, &wireSetup{Runtime: e.runtime.id, Harness: e.runtime.harness, Workspace: e.ompWS2, Instruction: instruction}):
		r.fail(survive, fmt.Sprintf("the recorded setup snapshot is %+v", sub.NewSessionSetup), recordEvidence)
		r.unconfirmedAll("the record did not keep the setup snapshot", notifiedCheck, cancelCheck)
		return
	}

	// The creator ends before the matching event arrives.
	if err := e.endSession(creator); err != nil {
		r.fail(survive, "end the creator session: "+err.Error(), recordEvidence)
		r.unconfirmedAll("the creator session could not be ended", notifiedCheck, cancelCheck)
		return
	}
	creatorStatus := e.sessionStatus(creator)
	survivor, survivorFound, surviveErr := e.subscriptionByID(sub.ID)
	recordEvidence["creator_status"] = creatorStatus
	recordEvidence["after_creator_end"] = survivor
	recordEvidence["read_error"] = errText(surviveErr)
	if creatorStatus != "ended" || surviveErr != nil || !survivorFound || survivor.ID != sub.ID {
		r.fail(survive, "the new-session subscription did not survive its creator's end", recordEvidence)
		r.unconfirmedAll("the subscription did not survive the creator end", notifiedCheck, cancelCheck)
		return
	}

	event, _, _, err := e.postWebhook(githubIssuePayload("opened", 62, "arcadia/amg", "Smoke: tool-created new-session"),
		githubHeaders("issues", "smoke-gh-tool-omp"))
	if err != nil {
		r.fail(survive, "ingest the matching event: "+err.Error(), recordEvidence)
		r.unconfirmedAll("no matching event was ingested", notifiedCheck, cancelCheck)
		return
	}
	trigger, launchDetail := r.awaitStartedTrigger(e, owner, event.ID, sub.ID, e.cfg.ompTimeout)
	evidenceLog := e.sessionEvidence(trigger.SessionID)
	sessionVisible := e.sessionVisible(trigger.SessionID)
	launched := trigger.Status == "started" && trigger.SessionID != "" && sessionVisible
	// enable-notify=true raises the new session's notification for the trigger
	// event, without a second harness injection.
	//
	// The launched session's own read is what destroys that evidence, so the state
	// is read first, while that session is still waiting on its release file, and
	// the release is written only afterwards. A release is attempted whenever the
	// session exists, so no path out of here leaves a fixture waiting on a gate
	// nobody watches.
	unread, notified, stateDetail := -1, false, "no launch"
	if launched {
		unread, notified, stateDetail = r.launchedSessionState(e, trigger.SessionID, "github", event.ID, 1, true, 20*time.Second)
	}
	gateDetail := r.releaseNotifyGate(e, trigger, gate)
	proof, promptDetail := r.awaitNativeInitialInput(e, trigger, event.Summary, event.ID, instruction, e.cfg.ompTimeout)
	notifyEvidence := map[string]any{
		"session_id":                       trigger.SessionID,
		"event_id":                         event.ID,
		"unread":                           unread,
		"notified":                         notified,
		"initial_prompt_instruction_count": proof.InstructionCount,
		"probe":                            stateDetail,
		"notify_gate":                      gate,
		"notify_gate_release":              gateDetail,
	}
	switch {
	case !launched:
		r.unconfirmed(notifiedCheck, "no real session was launched")
	case unread != 1:
		r.fail(notifiedCheck,
			fmt.Sprintf("the launched session must carry the trigger event as exactly one unread badge, got %d: %s", unread, stateDetail), notifyEvidence)
	case !notified:
		r.fail(notifiedCheck, "enable-notify=true did not raise a notification for the trigger event in the new session", notifyEvidence)
	case proof.InstructionCount != 1:
		r.fail(notifiedCheck, fmt.Sprintf("the session's own initial user entry carries the configured instruction %d times, expected exactly one initial injection", proof.InstructionCount), notifyEvidence)
	default:
		r.pass(notifiedCheck,
			"enable-notify=true raised the new session's notification for the trigger event, with the initial input injected exactly once", notifyEvidence)
	}
	seen, receiptDetail := false, "no launch"
	if launched {
		seen, receiptDetail = r.awaitSeen(e, trigger.SessionID, event.ID, e.cfg.ompTimeout)
	}
	evidence := map[string]any{
		"creator":                          creator,
		"creator_status":                   creatorStatus,
		"subscription":                     sub,
		"trigger":                          trigger,
		"trigger_status":                   trigger.Status,
		"trigger_error":                    trigger.Error,
		"session_id":                       trigger.SessionID,
		"session_registered_in_gateway":    sessionVisible,
		"event_id":                         event.ID,
		"instruction":                      instruction,
		"initial_prompt_missing":           proof.Missing,
		"initial_prompt_id_count":          proof.EventIDCount,
		"initial_prompt_instruction_count": proof.InstructionCount,
		"initial_prompt_entry_bytes":       len(proof.Entry),
		"initial_prompt_excerpt":           tail(proof.Entry, 2000),
		"initial_prompt_probe":             promptDetail,
		"native_capture_error":             proof.CaptureError,
		"native_read_command":              proof.ReadCommand,
		"native_get_command":               proof.GetCommand,
		"native_agent":                     proof.Agent,
		"native_shape":                     proof.Shape,
		"native_transport":                 proof.Transport,
		"native_transcript":                proof.Transcript,
		"native_ref_matches_entry":         refMatchesAgent(trigger, proof.Agent),
		"seen":                             seen,
		"receipt_probe":                    receiptDetail,
		"evidence_log_tail":                tail(evidenceLog, 4000),
		"probe":                            launchDetail,
	}
	switch {
	case !launched:
		r.failPrereq(survive,
			fmt.Sprintf("the tool-created subscription outlived its creator but started no real session (status=%q session=%q visible=%v error=%q): %s",
				trigger.Status, trigger.SessionID, sessionVisible, trigger.Error, launchDetail),
			"the selected Runtime must create its own session and register it with POST /api/v1/sessions carrying the trigger id", evidence)
	case len(proof.Missing) > 0:
		r.fail(survive, "the initial input is not proven by the session's own native transcript, missing: "+strings.Join(proof.Missing, ", "), evidence)
	case !refMatchesAgent(trigger, proof.Agent):
		r.fail(survive, fmt.Sprintf("the Runtime reported session reference %q while its own entry targets agent %q", trigger.RuntimeSessionRef, proof.Agent), evidence)
	case proof.InstructionCount != 1:
		r.fail(survive, fmt.Sprintf("the configured instruction appears %d times in the session's own initial user entry, expected exactly one initial injection", proof.InstructionCount), evidence)
	case !seen:
		r.fail(survive, "the launched session never marked the event seen through a real amg_open call: "+receiptDetail, evidence)
	default:
		r.pass(survive,
			fmt.Sprintf("a new-session subscription created by a session tool survived its creator's end and still started a fresh real session %s that read the event through amg_open", trigger.SessionID), evidence)
	}

	if !launched {
		r.unconfirmed(cancelCheck, "no real session was launched")
		return
	}
	// Optional side evidence: the launched session's own acknowledgement.
	replied, replyDetail := pollUntil(time.Now().Add(20*time.Second), 2*time.Second, func() (bool, string) {
		messages, err := e.appEvents(f.sessA, "inbox", "")
		if err != nil {
			return false, "read acknowledgement messages: " + err.Error()
		}
		for _, row := range messages.Events {
			if row.AppID == "inbox" && strings.Contains(row.Summary.Body, "amg-tool-ack") {
				return true, "acknowledged by " + row.ID
			}
		}
		return false, "no amg-tool-ack message on the target session yet"
	})
	evidence["model_ack"] = map[string]any{"replied": replied, "probe": replyDetail}

	// Cancelling from the launched session of the same stable identity must stop
	// future launches and must not terminate the running session.
	cancelErr := e.unsubscribe(trigger.SessionID, sub.ID)
	statusAfterCancel := e.sessionStatus(trigger.SessionID)
	_, goneFound, goneErr := e.subscriptionByID(sub.ID)
	again, _, _, againErr := e.postWebhook(githubIssuePayload("opened", 63, "arcadia/amg", "Smoke: tool-created new-session after cancel"),
		githubHeaders("issues", "smoke-gh-tool-omp-cancel"))
	time.Sleep(1500 * time.Millisecond)
	triggers, triggersErr := e.uiTriggers(owner)
	_, relaunched := triggerFor(triggers, again.ID, sub.ID)
	cancelEvidence := map[string]any{
		"cancel_error":             errText(cancelErr),
		"session_status":           statusAfterCancel,
		"session_still_active":     statusAfterCancel == "active",
		"subscription_still_there": goneFound,
		"read_error":               errText(goneErr),
		"after_cancel_event":       again.ID,
		"after_cancel_error":       errText(againErr),
		"relaunched":               relaunched,
		"trigger_read_error":       errText(triggersErr),
	}
	evidence["cancellation"] = cancelEvidence
	switch {
	case cancelErr != nil:
		r.fail(cancelCheck, "the launched session of the same stable identity could not cancel the subscription: "+cancelErr.Error(), cancelEvidence)
	case goneErr != nil:
		r.fail(cancelCheck, "re-read the cancelled subscription: "+goneErr.Error(), cancelEvidence)
	case goneFound:
		r.fail(cancelCheck, "the cancelled subscription is still listed by the management route", cancelEvidence)
	case statusAfterCancel != "active":
		r.fail(cancelCheck, fmt.Sprintf("cancelling the subscription changed the running session status to %q", statusAfterCancel), cancelEvidence)
	case triggersErr != nil:
		r.fail(cancelCheck, "read the triggers after cancellation: "+triggersErr.Error(), cancelEvidence)
	case relaunched:
		r.fail(cancelCheck, "a cancelled new-session subscription started another session", cancelEvidence)
	default:
		r.pass(cancelCheck,
			"the launched session cancelled the subscription: the running session stayed active and a later matching event started no new session", cancelEvidence)
	}
	hasReceipt := triggerReceiptPresent(trigger)
	if e.cfg.endRuntimeSessions {
		if trigger.SessionID != "" {
			if err := e.endSession(trigger.SessionID); err != nil {
				r.logf("ending the tool-created session %s failed: %v", trigger.SessionID, err)
			}
		}
		if hasReceipt {
			e.endNativeRuntimeSession(r, trigger)
		}
	} else if launched || hasReceipt {
		e.retainRuntimeSession(trigger, event.ID, sub.ID)
	}
}

// retainRuntimeSession records a Runtime-created session this run leaves alive.
// The Runtime owns the session lifecycle, so the run reports the native entry it
// observed instead of claiming it terminated the native session.
func (e *env) retainRuntimeSession(trigger wireTrigger, eventID, subscriptionID string) {
	if trigger.SessionID == "" && strings.TrimSpace(trigger.RuntimeSessionRef) == "" {
		return
	}
	e.retainedRuntimeSessions = append(e.retainedRuntimeSessions, map[string]any{
		"gateway_session_id":  trigger.SessionID,
		"runtime":             trigger.Runtime,
		"runtime_request_id":  trigger.RuntimeRequestID,
		"runtime_session_ref": trigger.RuntimeSessionRef,
		"event_id":            eventID,
		"subscription_id":     subscriptionID,
		"entry":               string(trigger.Entry),
		"status":              trigger.Status,
	})
}

// endNativeRuntimeSession ends the native session this run itself created, on the
// host that owns it, after the gateway-side end. The session is attributed
// through this trigger's own Runtime reference: the reference's pane is resolved
// to the session that owns it, that session must be the one the reference names,
// and only it is ended, so a user's session can never be touched. The run never
// starts a native server; it only reuses the transport the reference already
// pointed at. A provider whose entry names no session this program can close
// keeps its own lifecycle, and that is recorded rather than papered over.
func (e *env) endNativeRuntimeSession(r *runner, trigger wireTrigger) {
	_, getCmd, agent, shape, transport, refErr := e.nativeSessionRefs(trigger)
	record := map[string]any{
		"gateway_session_id":  trigger.SessionID,
		"runtime":             trigger.Runtime,
		"runtime_session_ref": trigger.RuntimeSessionRef,
		"native_agent":        agent,
		"native_shape":        string(shape),
		"native_transport":    string(transport.Kind),
	}
	defer func() { e.nativeRuntimeEnds = append(e.nativeRuntimeEnds, record) }()
	if refErr != nil {
		record["outcome"] = "unavailable"
		record["detail"] = refErr.Error()
		return
	}
	if shape != nativeShapeTern {
		// Only a session this program can attribute from the Runtime's own
		// reference is ended here; anything else stays the provider's lifecycle.
		record["outcome"] = "left-to-provider"
		return
	}
	ref, ok := parseNativeRuntimeRef(trigger.RuntimeSessionRef)
	if !ok {
		record["outcome"] = "unavailable"
		record["detail"] = "the Runtime reference names no native session"
		return
	}
	record["native_target"] = ref.Target
	record["native_session"] = ref.Name
	out, err := runNativeCapture(getCmd, 20*time.Second)
	raw, ok := nativeJSONValue(out)
	if !ok {
		record["outcome"] = "failed"
		record["detail"] = fmt.Sprintf("read the native record of pane %s: %v", agent, errText(err))
		return
	}
	owner, err := ternSessionForBlock(raw, agent)
	if err != nil {
		record["outcome"] = "failed"
		record["detail"] = err.Error()
		return
	}
	if owner != ref.Name {
		record["outcome"] = "refused"
		record["detail"] = fmt.Sprintf("the native record puts pane %s in session %q while the Runtime reference names %q; no session was ended", agent, owner, ref.Name)
		return
	}
	kill, err := transport.Command("kill", "session", ref.Name, "--json")
	if err != nil {
		record["outcome"] = "failed"
		record["detail"] = fmt.Sprintf("build native kill command: %v", err)
		return
	}
	record["native_end_command"] = kill
	out, err = runNativeCapture(kill, 20*time.Second)
	if err != nil {
		record["outcome"] = "failed"
		record["detail"] = err.Error()
		record["output"] = tail(out, 2000)
		r.logf("ending native session %s failed: %v", ref.Name, err)
		return
	}
	record["outcome"] = "ended"
	record["output"] = tail(out, 2000)
	r.logf("ended the native session %s (%s) created for trigger %s", ref.Name, ref.Target, trigger.ID)
}

// ternSessionForBlock names the Tern session that owns one pane, from Tern's own
// inspect record, so a native end is scoped to that session and nothing else.
func ternSessionForBlock(raw []byte, pane string) (string, error) {
	var record struct {
		Sessions []struct {
			Name string `json:"name"`
			Tabs []struct {
				Blocks []struct {
					ID json.Number `json:"id"`
				} `json:"blocks"`
			} `json:"tabs"`
		} `json:"sessions"`
	}
	if err := json.Unmarshal(raw, &record); err != nil {
		return "", err
	}
	for _, session := range record.Sessions {
		for _, tab := range session.Tabs {
			for _, block := range tab.Blocks {
				if sameNativeHandle(block.ID.String(), pane) && strings.TrimSpace(session.Name) != "" {
					return strings.TrimSpace(session.Name), nil
				}
			}
		}
	}
	return "", fmt.Errorf("no native session owns pane %s", pane)
}

// checkConfigSubscriptions proves that the canonical configuration fixture
// loads through the unified subscriptions key with its agent owner and the
// recorded new-session setup snapshot.
func (r *runner) checkConfigSubscriptions(e *env, f *fixture) {
	if !r.group("config.subscriptions") {
		return
	}
	const name = "config.subscriptions_loaded"
	configPath := filepath.Join(e.repo, "examples", "amg.json")
	if _, err := os.Stat(configPath); err != nil {
		r.failPrereq(name, fmt.Sprintf("the canonical configuration fixture %s is missing: %v", configPath, err),
			"the repository must ship examples/amg.json with agents[] and subscriptions[]", nil)
		return
	}
	gw, err := startGateway(r, gwParams{
		bin:        e.bin,
		dir:        e.repo,
		dataDir:    filepath.Join(e.root, "config-data"),
		listen:     "127.0.0.1:0",
		retention:  30 * 24 * time.Hour,
		webDir:     e.webDir,
		configPath: configPath,
		env:        append([]string{}, os.Environ()...),
	})
	if err != nil {
		r.fail(name, "the gateway did not start with --config "+configPath+": "+err.Error(), nil)
		return
	}
	defer gw.stop()
	original := e.gw
	e.gw = gw
	defer func() { e.gw = original }()

	subs, readErr := e.allSubscriptions("")
	subscribers, subscriberErr := e.uiSubscribers()
	records := map[string]wireSubscription{}
	for _, sub := range subs {
		records[sub.ID] = sub
	}
	agentPresent := false
	for _, subscriber := range subscribers {
		if subscriber.ID == "amg-ci" && subscriber.Kind == "agent" {
			agentPresent = true
		}
	}
	declared, found := records["github-ci-failure"]
	evidence := map[string]any{
		"config":           "examples/amg.json",
		"subscriptions":    subscriptionIDs(subs),
		"declared":         declared,
		"agent_present":    agentPresent,
		"subscriber_count": len(subscribers),
		"read_errors":      errText(readErr) + errText(subscriberErr),
	}
	switch {
	case readErr != nil || subscriberErr != nil:
		r.fail(name, "reading the loaded configuration failed: "+evidence["read_errors"].(string), evidence)
	case !found:
		r.fail(name, "the configured subscriptions[] rows were not loaded", evidence)
	case declared.Mode != modeNewSession || declared.OwnerID != "amg-ci" || declared.App != "github":
		r.fail(name, fmt.Sprintf("the loaded row is mode=%q owner=%q app=%q", declared.Mode, declared.OwnerID, declared.App), evidence)
	case declared.Enabled:
		r.fail(name, "the configured enabled=false row was loaded as enabled", evidence)
	case declared.EnableNotify:
		r.fail(name, "the configured enable-notify=false row was loaded with notifications on", evidence)
	case declared.NewSessionSetup == nil || declared.NewSessionSetup.Runtime == "":
		r.failPrereq(name, fmt.Sprintf("the loaded row keeps no Runtime target: %+v", declared.NewSessionSetup),
			"the canonical configuration fixture examples/amg.json must declare new-session-setup.runtime next to harness/workspace/instruction", evidence)
	case declared.NewSessionSetup.Harness != "omp" ||
		declared.NewSessionSetup.Instruction == "" || declared.NewSessionSetup.Workspace == "":
		r.fail(name, fmt.Sprintf("the loaded row did not keep its new-session setup: %+v", declared.NewSessionSetup), evidence)
	case len(declared.Filters) != 2:
		r.fail(name, fmt.Sprintf("the loaded row kept %d of the 2 declared filters", len(declared.Filters)), evidence)
	case !agentPresent:
		r.fail(name, "the configured agents[] owner subscriber is missing", evidence)
	default:
		r.pass(name,
			"examples/amg.json loaded agents[] and subscriptions[] through the unified management route, keeping the new-session setup snapshot and the disabled state", evidence)
	}
}

// readEvidenceLog returns the complete evidence log AMG itself keeps for one
// session. It is deliberately not windowed: an initial-input record is written
// near the head of the file, so a tail-only read could report a missing segment
// that is actually present.
func readEvidenceLog(dataDir, sessionID string) string {
	if sessionID == "" {
		return ""
	}
	raw, err := os.ReadFile(filepath.Join(dataDir, "sessions", sessionID+".evidence.log"))
	if err != nil {
		return ""
	}
	return string(raw)
}

// sessionEvidence returns any evidence log the selected Runtime provider itself
// wrote for one session: AMG's own copy under <data-dir>/sessions and the
// provider's own directory when --runtime-evidence-dir names one. It is a
// supplemental surface only; the authoritative initial-input proof is the
// native transcript read through the entry the Runtime returned.
func (e *env) sessionEvidence(sessionID string) string {
	if sessionID == "" {
		return ""
	}
	parts := []string{}
	if raw := readEvidenceLog(e.dataDir, sessionID); raw != "" {
		parts = append(parts, raw)
	}
	if e.runtime.evidenceDir != "" {
		path := filepath.Join(e.runtime.evidenceDir, sessionID+".evidence.log")
		if raw, err := os.ReadFile(path); err == nil {
			parts = append(parts, string(raw))
		}
	}
	return strings.Join(parts, "\n")
}

// runtimeEntry is the documented RuntimeEntry a Runtime returns for the session it
// created: a command an operator attaches to, a url, and the kind that says which.
type runtimeEntry struct {
	Kind    string   `json:"kind"`
	URL     string   `json:"url,omitempty"`
	Command []string `json:"command,omitempty"`
}

// decodeRuntimeEntry decodes the user-facing entry a Runtime returned for the
// session it created.
func decodeRuntimeEntry(raw json.RawMessage) (runtimeEntry, bool) {
	if len(raw) == 0 || string(raw) == "null" {
		return runtimeEntry{}, false
	}
	var entry runtimeEntry
	if err := json.Unmarshal(raw, &entry); err != nil {
		return runtimeEntry{}, false
	}
	return entry, true
}

// nativeShape names the native command family one Runtime entry belongs to, so
// the created session's transcript is resolved from the record that family
// actually prints instead of from a guessed layout.
type nativeShape string

const (
	// nativeShapeHerdr: the entry is "<prefix> herdr --session S agent attach A",
	// and the agent's own record - the one naming its transcript - is read with
	// "agent get A" over the same prefix.
	nativeShapeHerdr nativeShape = "herdr"
	// nativeShapeTern: the entry shows the created session in the local Tern -
	// "<tern> ctl session switch <name>" - and the pane's own record - the one
	// naming its OMP transcript - is read with "tern inspect --json" on the host
	// that owns the session, named by the Runtime's own session reference.
	nativeShapeTern nativeShape = "tern"
)

// dropFlag returns argv without the given flag.
func dropFlag(argv []string, flag string) []string {
	out := make([]string, 0, len(argv))
	for _, arg := range argv {
		if arg != flag {
			out = append(out, arg)
		}
	}
	return out
}

// joinArgv concatenates string and []string segments into one argv copy.
func joinArgv(parts ...any) []string {
	out := []string{}
	for _, part := range parts {
		switch value := part.(type) {
		case string:
			out = append(out, value)
		case []string:
			out = append(out, value...)
		}
	}
	return out
}

// nativeTransportKind classifies the transport a native session's files and commands travel through.
type nativeTransportKind string

const (
	nativeTransportLocal nativeTransportKind = "local"
	nativeTransportSSH   nativeTransportKind = "ssh"
)

// nativeTransport is the typed transport that reaches one created native session:
// whether it runs on this machine or over ssh, with its exact ssh prefix and native
// executable. The transport is resolved authoritatively from the Runtime's own
// reference and entry, never guessed from executable names, and an unknown transport
// is refused rather than falling back to local files.
type nativeTransport struct {
	Kind      nativeTransportKind
	Target    string
	SSHPrefix []string
	Binary    string
}

// Command builds an execution argv for this transport with the given native subcommand.
// Remote arguments and binary are safely quoted for the remote shell.
func (t nativeTransport) Command(subcmd ...string) ([]string, error) {
	switch t.Kind {
	case nativeTransportLocal:
		if strings.TrimSpace(t.Binary) == "" {
			return nil, errors.New("refuse to build native command: local transport has no executable configured")
		}
		return append([]string{t.Binary}, subcmd...), nil
	case nativeTransportSSH:
		if len(t.SSHPrefix) == 0 {
			return nil, errors.New("refuse to build native command: ssh transport has no ssh prefix configured")
		}
		if strings.TrimSpace(t.Binary) == "" {
			return nil, errors.New("refuse to build native command: ssh transport has no remote executable configured")
		}
		remoteArgs := []string{nativeShellQuote(t.Binary)}
		for _, s := range subcmd {
			remoteArgs = append(remoteArgs, nativeShellQuote(s))
		}
		return joinArgv(t.SSHPrefix, remoteArgs), nil
	default:
		return nil, fmt.Errorf("refuse to build native command: unknown native transport %q (target=%q)", t.Kind, t.Target)
	}
}

// ReadFile reads one file over this transport: locally when the transport is local,
// and via cat over ssh when the transport is ssh. An unknown or unconfigured
// transport is refused rather than falling back to local files.
func (t nativeTransport) ReadFile(path string, timeout time.Duration) ([]byte, error) {
	switch t.Kind {
	case nativeTransportLocal:
		return os.ReadFile(path)
	case nativeTransportSSH:
		if len(t.SSHPrefix) == 0 {
			return nil, errors.New("refuse to read remote native file: ssh transport has no ssh prefix configured")
		}
		remoteCmd := joinArgv(t.SSHPrefix, "cat", nativeShellQuote(path))
		out, err := runNativeCapture(remoteCmd, timeout)
		if err != nil {
			return []byte(out), err
		}
		return []byte(out), nil
	default:
		return nil, fmt.Errorf("refuse to read native file: unknown native transport %q (target=%q)", t.Kind, t.Target)
	}
}

// ReleaseFile creates one release file over this transport: locally when the
// transport is local, and through one bounded remote shell command when it is
// ssh. It is the writing counterpart of ReadFile and follows the same refusal
// rules, so a fixture can release a gate on the very host it reads that session's
// transcript from, and an unknown or unconfigured transport is refused instead of
// silently writing on this machine.
func (t nativeTransport) ReleaseFile(path string, timeout time.Duration) error {
	if strings.TrimSpace(path) == "" {
		return errors.New("refuse to release native gate: no path was given")
	}
	switch t.Kind {
	case nativeTransportLocal:
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return err
		}
		return os.WriteFile(path, []byte("released\n"), 0o644)
	case nativeTransportSSH:
		if len(t.SSHPrefix) == 0 {
			return errors.New("refuse to release remote native gate: ssh transport has no ssh prefix configured")
		}
		releaseCmd := "mkdir -p " + nativeShellQuote(filepath.Dir(path)) + " && : > " + nativeShellQuote(path)
		if _, err := runNativeCapture(joinArgv(t.SSHPrefix, releaseCmd), timeout); err != nil {
			return fmt.Errorf("release native gate %s on %q: %w", path, t.Target, err)
		}
		return nil
	default:
		return fmt.Errorf("refuse to release native gate: unknown native transport %q (target=%q)", t.Kind, t.Target)
	}
}

// nativeHerdrCommands derives the Herdr agent's own read-only commands and typed
// transport from the entry and reference the Runtime returned.
func nativeHerdrCommands(entry []string, rawRef string) (readCmd, getCmd []string, agent string, transport nativeTransport, ok bool) {
	argv := dropFlag(entry, "-t")
	for i := range len(argv) - 2 {
		if argv[i] == "agent" && argv[i+1] == "attach" {
			agent = argv[i+2]
			readCmd = joinArgv(argv[:i+1], "read", agent, argv[i+3:])
			getCmd = joinArgv(argv[:i+1], "get", agent, argv[i+3:])

			target := "local"
			if strings.HasPrefix(rawRef, "herdr://") {
				trimmed := strings.TrimPrefix(rawRef, "herdr://")
				parts := strings.Split(trimmed, "/")
				if len(parts) > 0 && parts[0] != "" {
					target = parts[0]
				}
			}

			if len(argv) > 0 && argv[0] == "ssh" {
				var prefix []string
				binary := "herdr"
				for j := range i {
					if argv[j] == "--session" && j > 0 {
						binary = argv[j-1]
						prefix = argv[:j-1]
						break
					}
				}
				if len(prefix) == 0 {
					if i > 1 {
						binary = argv[i-1]
						prefix = argv[:i-1]
					} else {
						prefix = []string{"ssh"}
					}
				}
				transport = nativeTransport{
					Kind:      nativeTransportSSH,
					Target:    target,
					SSHPrefix: prefix,
					Binary:    binary,
				}
			} else {
				binary := "herdr"
				for j := range i {
					if argv[j] == "--session" && j > 0 {
						binary = argv[j-1]
						break
					}
				}
				transport = nativeTransport{
					Kind:   nativeTransportLocal,
					Target: target,
					Binary: binary,
				}
			}
			return readCmd, getCmd, agent, transport, true
		}
	}
	return nil, nil, "", nativeTransport{}, false
}

// nativeTernSessionSwitch recognises the entry Tern returns for a created
// session - "<tern> ctl session switch <name>" - and returns the native session
// name it shows and the Tern CLI that runs it. The CLI is the one this machine
// runs, so the entry opens the session on the operator's screen even when the
// session itself lives on another host.
func nativeTernSessionSwitch(entry []string) (name, binary string, ok bool) {
	if len(entry) == 0 {
		return "", "", false
	}
	for i := 1; i+3 < len(entry); i++ {
		if entry[i] == "ctl" && entry[i+1] == "session" && entry[i+2] == "switch" {
			name = strings.TrimSpace(entry[i+3])
			if name == "" {
				return "", "", false
			}
			return name, entry[0], true
		}
	}
	return "", "", false
}

// nativeEntryDisplay resolves how this machine opens one created session: the
// local program the Runtime's entry runs and the native session it shows. A Tern
// entry - "<tern> ctl session switch <name>" - is that display command: this
// machine's own Tern shows the session in the operator's window, including a
// session whose pane lives on another host, which is why the entry is local for
// every target. The command keeps its real semantics: it reaches a window and
// reports its own error when none is available, so this resolves what the entry
// names and whether this machine can run it, never that a window opened. An entry
// of another shape, or one whose program this machine cannot run, is reported as
// such instead of being assumed openable.
func nativeEntryDisplay(trigger wireTrigger) (binary, name, problem string) {
	entry, ok := decodeRuntimeEntry(trigger.Entry)
	if !ok {
		return "", "", ""
	}
	if !strings.EqualFold(strings.TrimSpace(entry.Kind), "command") || len(entry.Command) == 0 {
		return "", "", ""
	}
	name, binary, ok = nativeTernSessionSwitch(entry.Command)
	if !ok {
		return "", "", ""
	}
	program := binary
	if !strings.ContainsRune(program, os.PathSeparator) {
		resolved, err := exec.LookPath(program)
		if err != nil {
			return binary, name, fmt.Sprintf("the entry program %q is not on this machine: %v", binary, err)
		}
		program = resolved
	}
	info, err := os.Stat(program)
	if err != nil {
		return binary, name, fmt.Sprintf("the entry program %q is not on this machine: %v", binary, err)
	}
	if info.IsDir() {
		return binary, name, fmt.Sprintf("the entry program %q is a directory", binary)
	}
	if info.Mode().Perm()&0o111 == 0 {
		return binary, name, fmt.Sprintf("the entry program %q is not executable", binary)
	}
	return binary, name, ""
}

// nativeRuntimeRef is one Runtime's own reference to the session it created, as
// the provider reports it: the Runtime target id, the native session name and the
// native pane, so every later read and end is scoped to exactly this session.
type nativeRuntimeRef struct {
	Target string
	Name   string
	Pane   string
}

// parseNativeRuntimeRef reads a Runtime session reference of the form
// "tern://<runtime id>/session/<native name>/block/<native pane>". The id is kept
// exactly as the Runtime declared it - it is the durable name of an execution
// target, not a host alias - and a reference of another shape is reported as
// missing instead of being guessed at.
func parseNativeRuntimeRef(raw string) (nativeRuntimeRef, bool) {
	const scheme = "tern://"
	text := strings.TrimSpace(raw)
	if !strings.HasPrefix(text, scheme) {
		return nativeRuntimeRef{}, false
	}
	fields := strings.Split(strings.Trim(strings.TrimPrefix(text, scheme), "/"), "/")
	if len(fields) != 5 || fields[1] != "session" || fields[3] != "block" {
		return nativeRuntimeRef{}, false
	}
	ref := nativeRuntimeRef{Target: fields[0], Name: fields[2], Pane: fields[4]}
	if ref.Target == "" || ref.Name == "" || ref.Pane == "" {
		return nativeRuntimeRef{}, false
	}
	return ref, true
}

// nativeTernReach is how this machine reaches one Runtime target's native session:
// the ssh alias that reaches the host, empty for this machine, and the native CLI
// to run there.
type nativeTernReach struct {
	SSH string
	CLI string
}

// nativeTernSSHOptions are the non-interactive options every remote native command
// travels with, so a read or an end never hangs or prompts on an unreachable host.
var nativeTernSSHOptions = []string{"-o", "BatchMode=yes", "-o", "ConnectTimeout=5"}

// nativeTernTargetConfig holds the exact configuration mapping for a remote target.
type nativeTernTargetConfig struct {
	NativeHost string
	SSHHostEnv string
	DefaultSSH string
	BinEnv     string
	DefaultBin string
}

// nativeTernDeclaredTargets maps the known Tern runtime target IDs and host names to their
// explicit provider environment variable names and baseline defaults.
var nativeTernDeclaredTargets = map[string]nativeTernTargetConfig{
	"tern-host-c1": {
		NativeHost: "host-c1",
		SSHHostEnv: "AMG_TERN_SSH_HOST_C1",
		DefaultSSH: "host-c1",
		BinEnv:     "AMG_TERN_BIN_HOST_C1",
		DefaultBin: "/root/.local/bin/tern",
	},
	"tern-box-c1": {
		NativeHost: "box-c1",
		SSHHostEnv: "AMG_TERN_SSH_HOST_BOX_C1",
		DefaultSSH: "box-c1",
		BinEnv:     "AMG_TERN_BIN_BOX_C1",
		DefaultBin: "/opt/homebrew/bin/tern",
	},
	"host-c1": {
		NativeHost: "host-c1",
		SSHHostEnv: "AMG_TERN_SSH_HOST_C1",
		DefaultSSH: "host-c1",
		BinEnv:     "AMG_TERN_BIN_HOST_C1",
		DefaultBin: "/root/.local/bin/tern",
	},
	"box-c1": {
		NativeHost: "box-c1",
		SSHHostEnv: "AMG_TERN_SSH_HOST_BOX_C1",
		DefaultSSH: "box-c1",
		BinEnv:     "AMG_TERN_BIN_BOX_C1",
		DefaultBin: "/opt/homebrew/bin/tern",
	},
}

// resolveEnv resolves an environment key, preferring the provider manifest env lookup
// before falling back to ambient os.LookupEnv. Explicit declarations in manifest
// (including empty values) take precedence over ambient environment values.
func resolveEnv(lookup func(string) (string, bool), key string) string {
	if lookup != nil {
		if val, ok := lookup(key); ok {
			return strings.TrimSpace(val)
		}
	}
	return strings.TrimSpace(os.Getenv(key))
}

// nativeTernRemoteHost resolves which known host one Runtime target id reaches,
// with that host's ssh alias and native CLI. The Runtime id is not rewritten into
// the reference - the id stays the authority there - it is only matched against the
// explicit mapping table, so a provider that declares tern-host-c1 or tern-box-c1
// resolves without guesswork.
func nativeTernRemoteHost(runtimeID string, envLookup func(string) (string, bool)) (nativeTernReach, error) {
	value := strings.ToLower(strings.TrimSpace(runtimeID))
	cfg, ok := nativeTernDeclaredTargets[value]
	if !ok {
		return nativeTernReach{}, fmt.Errorf("no native host mapping is declared for Runtime target %q", runtimeID)
	}
	alias := resolveEnv(envLookup, cfg.SSHHostEnv)
	if alias == "" {
		alias = cfg.DefaultSSH
	}
	cli := resolveEnv(envLookup, cfg.BinEnv)
	if cli == "" {
		cli = cfg.DefaultBin
	}
	return nativeTernReach{SSH: alias, CLI: cli}, nil
}

// nativeSessionRefs derives this created session's native handles: the read-only
// command a human or this program uses, the metadata command that resolves the
// session's own transcript, the native handle the record is keyed by, and the
// typed transport for reads and cleanup. A Tern session is attributed through the
// Runtime's own session reference, which names the target, the native session name
// and the pane, and the entry must show that very session, so a later read or end
// can never reach another session. Nothing here inspects a shared workspace
// directory and there is no newest-file fallback: an entry or reference of another
// shape is reported as missing proof, not guessed.
func nativeSessionRefs(trigger wireTrigger, envLookup func(string) (string, bool)) (readCmd, getCmd []string, agent string, shape nativeShape, transport nativeTransport, err error) {
	entry, ok := decodeRuntimeEntry(trigger.Entry)
	if !ok {
		return nil, nil, "", "", nativeTransport{}, errors.New("the Runtime returned no entry for the created session")
	}
	if !strings.EqualFold(strings.TrimSpace(entry.Kind), "command") || len(entry.Command) == 0 {
		return nil, nil, "", "", nativeTransport{}, fmt.Errorf("the returned entry is kind %q (%q) without an attachable command", entry.Kind, entry.URL)
	}
	if readCmd, getCmd, agent, herdrTransport, ok := nativeHerdrCommands(entry.Command, trigger.RuntimeSessionRef); ok {
		return readCmd, getCmd, agent, nativeShapeHerdr, herdrTransport, nil
	}
	name, binary, ok := nativeTernSessionSwitch(entry.Command)
	if !ok {
		return nil, nil, "", "", nativeTransport{}, fmt.Errorf("the returned entry %v is not a known interactive native command", entry.Command)
	}
	ref, ok := parseNativeRuntimeRef(trigger.RuntimeSessionRef)
	if !ok {
		return nil, nil, "", "", nativeTransport{}, fmt.Errorf("the Runtime reported session reference %q, which names no native target, session and pane", trigger.RuntimeSessionRef)
	}
	if name != ref.Name {
		return nil, nil, "", "", nativeTransport{}, fmt.Errorf("the entry shows native session %q while the Runtime reference names %q", name, ref.Name)
	}
	if isLocalRuntimeID(ref.Target) {
		localBin := binary
		if override := resolveEnv(envLookup, "AMG_TERN_BIN_LOCAL"); override != "" {
			localBin = override
		}
		transport = nativeTransport{
			Kind:   nativeTransportLocal,
			Target: ref.Target,
			Binary: localBin,
		}
	} else {
		reach, err := nativeTernRemoteHost(ref.Target, envLookup)
		if err != nil {
			return nil, nil, "", "", nativeTransport{}, fmt.Errorf("resolve remote native transport for %q: %w", ref.Target, err)
		}
		transport = nativeTransport{
			Kind:      nativeTransportSSH,
			Target:    ref.Target,
			SSHPrefix: joinArgv([]string{"ssh"}, nativeTernSSHOptions, "--", reach.SSH),
			Binary:    reach.CLI,
		}
	}
	inspect, err := transport.Command("inspect", "--json")
	if err != nil {
		return nil, nil, "", "", nativeTransport{}, fmt.Errorf("derive native inspect command: %w", err)
	}
	return inspect, inspect, ref.Pane, nativeShapeTern, transport, nil
}

func (e *env) nativeSessionRefs(trigger wireTrigger) ([]string, []string, string, nativeShape, nativeTransport, error) {
	var lookup func(string) (string, bool)
	if e != nil {
		lookup = e.providerEnv
	}
	return nativeSessionRefs(trigger, lookup)
}

// runNativeCapture runs one derived native command to completion in its own
// process group with bounded WaitDelay, so child processes holding pipes open
// can never hang the verification run indefinitely.
func runNativeCapture(argv []string, timeout time.Duration) (string, error) {
	if len(argv) == 0 {
		return "", errors.New("empty native command")
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
	cmd.Env = os.Environ()
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.WaitDelay = 2 * time.Second
	cmd.Cancel = func() error {
		if cmd.Process != nil && cmd.Process.Pid > 0 {
			return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		}
		return nil
	}
	out, err := cmd.CombinedOutput()
	if ctx.Err() == context.DeadlineExceeded {
		return string(out), fmt.Errorf("native read timed out after %s", timeout)
	}
	if err != nil {
		return string(out), err
	}
	return string(out), nil
}

// nativeInitialInput returns the initial user entry of one native transcript: the
// input the native agent actually received. The provider hands the body to the
// agent as a file, which the agent frames as <file name="..."> ... </file>, and the
// framed entry is the delivered input, so the framing is kept rather than stripped.
// A transcript with no user entry has nothing to prove.
func nativeInitialInput(raw []byte) (string, error) {
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var record struct {
			Type    string `json:"type"`
			Message struct {
				Role    string `json:"role"`
				Content []struct {
					Type string `json:"type"`
					Text string `json:"text"`
				} `json:"content"`
			} `json:"message"`
		}
		if json.Unmarshal([]byte(line), &record) != nil || record.Type != "message" || record.Message.Role != "user" {
			continue
		}
		parts := make([]string, 0, len(record.Message.Content))
		for _, part := range record.Message.Content {
			if part.Type == "text" && part.Text != "" {
				parts = append(parts, part.Text)
			}
		}
		if body := strings.TrimSpace(strings.Join(parts, "\n")); body != "" {
			return body, nil
		}
	}
	return "", nil
}

// nativeShellQuote wraps one argument so a remote shell passes it through
// unchanged: ssh joins the remote argv with spaces, so a path with a space or a
// shell metacharacter would otherwise be re-split or re-interpreted.
func nativeShellQuote(word string) string {
	if word != "" && !strings.ContainsAny(word, " \t\n'\"\\$`&|;<>()*?[]{}!#~") {
		return word
	}
	return "'" + strings.ReplaceAll(word, "'", `'\''`) + "'"
}

// readNativeFile reads one file the native record names through its typed
// transport: a local read when the transport is local, and cat over ssh when
// the transport is ssh. An unknown or unconfigured transport is refused rather
// than falling back to local files.
func readNativeFile(transport nativeTransport, path string, timeout time.Duration) ([]byte, error) {
	return transport.ReadFile(path, timeout)
}

// nativeTranscript resolves the transcript the created session itself writes and
// reads it over the transport its own entry points at. There is deliberately no
// fallback to "the newest transcript in a shared workspace": a later attempt can
// never be credited with an earlier attempt's session.
func nativeTranscript(getCmd []string, agent string, shape nativeShape, transport nativeTransport, timeout time.Duration) (string, []byte, error) {
	out, err := runNativeCapture(getCmd, timeout)
	raw, ok := nativeJSONValue(out)
	if !ok {
		if err != nil {
			return "", nil, err
		}
		return "", nil, errors.New("the native record is not a JSON object")
	}
	path, err := nativeTranscriptPath(raw, agent, shape)
	if err != nil {
		return "", nil, err
	}
	body, err := readNativeFile(transport, path, timeout)
	if err != nil {
		return path, nil, fmt.Errorf("read the native transcript %q: %w", path, err)
	}
	return path, body, nil
}

// nativeTranscriptPath extracts the transcript path one session's own native
// record names: Herdr reports it under result.agent.agent_session.value, Tern
// reports the omp_session_file of the very pane the entry names, so two sessions
// one Runtime created are never confused for each other.
func nativeTranscriptPath(raw []byte, agent string, shape nativeShape) (string, error) {
	switch shape {
	case nativeShapeTern:
		var record struct {
			Panes []struct {
				Pane           json.Number `json:"pane"`
				OMPSessionFile string      `json:"omp_session_file"`
			} `json:"panes"`
		}
		if err := json.Unmarshal(raw, &record); err != nil {
			return "", err
		}
		for _, pane := range record.Panes {
			if !sameNativeHandle(pane.Pane.String(), agent) || strings.TrimSpace(pane.OMPSessionFile) == "" {
				continue
			}
			return strings.TrimSpace(pane.OMPSessionFile), nil
		}
		return "", fmt.Errorf("the native record names no pane %s with an OMP transcript", agent)
	default:
		var record struct {
			Result struct {
				Agent struct {
					AgentSession struct {
						Value string `json:"value"`
					} `json:"agent_session"`
				} `json:"agent"`
			} `json:"result"`
		}
		if err := json.Unmarshal(raw, &record); err != nil {
			return "", err
		}
		value := strings.TrimSpace(record.Result.Agent.AgentSession.Value)
		if value == "" {
			return "", errors.New("the native agent record names no transcript")
		}
		return value, nil
	}
}

// sameNativeHandle reports whether two native identifiers name the same handle.
// A provider may print an id it also hands back as a string, so equal numeric
// values compare equal instead of depending on one spelling.
func sameNativeHandle(a, b string) bool {
	a, b = strings.TrimSpace(a), strings.TrimSpace(b)
	if a == b {
		return true
	}
	left, leftErr := strconv.ParseUint(a, 10, 64)
	right, rightErr := strconv.ParseUint(b, 10, 64)
	return leftErr == nil && rightErr == nil && left == right
}

// nativeJSONValue decodes the first complete JSON object in one native command's
// output. A native CLI may print a single line, pretty-print the record across
// many lines, or mix warnings into the same stream, so the object is located by
// decoding rather than assumed to be one line.
func nativeJSONValue(text string) ([]byte, bool) {
	for offset := 0; offset < len(text); {
		index := strings.IndexByte(text[offset:], '{')
		if index < 0 {
			return nil, false
		}
		start := offset + index
		decoder := json.NewDecoder(strings.NewReader(text[start:]))
		decoder.UseNumber()
		var value json.RawMessage
		if err := decoder.Decode(&value); err == nil {
			return value, true
		}
		offset = start + 1
	}
	return nil, false
}

// ---------------------------------------------------------------------------
// retention on a dedicated short-retention gateway
// ---------------------------------------------------------------------------

func (r *runner) checkRetention(e *env) {
	if !r.group("retention.window") {
		return
	}
	const retention = 8 * time.Second
	dataDir := filepath.Join(e.root, "retention-data")
	gw, err := startGateway(r, gwParams{
		bin:       e.bin,
		dir:       e.repo,
		dataDir:   dataDir,
		listen:    "127.0.0.1:0",
		retention: retention,
		webDir:    e.webDir,
		env:       append([]string{}, os.Environ()...),
	})
	if err != nil {
		r.fail("retention.exclusive_window", "short-retention gateway did not start: "+err.Error(), nil)
		r.unconfirmed("retention.read_does_not_extend", "short-retention gateway did not start")
		r.unconfirmed("retention.redelivery_does_not_retime", "short-retention gateway did not start")
		return
	}
	defer gw.stop()

	original := e.gw
	e.gw = gw
	defer func() { e.gw = original }()

	session, err := e.registerSession("smoke-sess-retention", "Smoke retention session")
	if err != nil {
		r.fail("retention.exclusive_window", "register retention session: "+err.Error(), nil)
		r.unconfirmed("retention.read_does_not_extend", "no retention session")
		r.unconfirmed("retention.redelivery_does_not_retime", "no retention session")
		return
	}
	if _, err := e.subscribe(session.ID, inSessionArgs("github", false, []any{eqCondition("data.action", "opened")})); err != nil {
		r.fail("retention.exclusive_window", "subscribe retention session: "+err.Error(), nil)
		r.unconfirmed("retention.read_does_not_extend", "no retention subscription")
		r.unconfirmed("retention.redelivery_does_not_retime", "no retention subscription")
		return
	}
	event, _, _, err := e.postWebhook(githubPullRequestPayload("opened", 71, "arcadia/amg", "Retention event"),
		githubHeaders("pull_request", "smoke-gh-retention"))
	if err != nil {
		r.fail("retention.exclusive_window", "ingest retention event: "+err.Error(), nil)
		r.unconfirmed("retention.read_does_not_extend", "no retention event")
		r.unconfirmed("retention.redelivery_does_not_retime", "no retention event")
		return
	}
	started := time.Now()
	badges, _ := e.uiBadges(session.ID)
	unreadInitial, _ := badgeFor(badges, "github")
	page, _ := e.uiEvents(session.ID, "github", 20)
	presentInitially := hasEvent(page, event.ID)

	// A read inside the window must not extend it.
	time.Sleep(time.Until(started.Add(1500 * time.Millisecond)))
	readDetail, readErr := e.uiDetail(session.ID, event.ID)

	// Re-delivering the same event must not restart its receive clock.
	time.Sleep(time.Until(started.Add(4 * time.Second)))
	redelivered, _, _, redeliverErr := e.postWebhook(githubPullRequestPayload("opened", 71, "arcadia/amg", "Retention event"),
		githubHeaders("pull_request", "smoke-gh-retention"))
	evidence := map[string]any{
		"retention":         retention.String(),
		"event_id":          event.ID,
		"present_initially": presentInitially,
		"unread_initially":  unreadInitial,
		"read_error":        errText(readErr),
		"redelivery_error":  errText(redeliverErr),
		"redelivered_event": redelivered.ID,
		"received_at_equal": redelivered.ReceivedAt.Equal(event.ReceivedAt),
	}
	if redeliverErr != nil || redelivered.ID != event.ID || !redelivered.ReceivedAt.Equal(event.ReceivedAt) {
		r.fail("retention.redelivery_does_not_retime",
			"re-delivery inside the window must return the original event with the original receive time", evidence)
	} else {
		r.pass("retention.redelivery_does_not_retime",
			"a repeated delivery kept the original event id and receive timestamp", evidence)
	}

	// Wait past the window; reads and re-delivery must not have extended it.
	time.Sleep(time.Until(started.Add(retention + 4*time.Second)))
	page, _ = e.uiEvents(session.ID, "github", 20)
	stillPresent := hasEvent(page, event.ID)
	badges, _ = e.uiBadges(session.ID)
	unreadFinal, _ := badgeFor(badges, "github")
	status, body, detailErr := e.getJSON("/api/v1/subscribers/"+session.ID+"/events/"+event.ID, nil)
	evidence["after_window"] = map[string]any{
		"event_present":      stillPresent,
		"unread":             unreadFinal,
		"detail_status":      status,
		"detail_error":       errText(detailErr),
		"detail_body":        tail(string(body), 400),
		"read_inside_window": !readErr2(readErr),
	}
	if stillPresent || unreadFinal != 0 || status < 300 {
		r.fail("retention.exclusive_window",
			fmt.Sprintf("the event is still readable after the retention window (present=%v unread=%d detail_status=%d)", stillPresent, unreadFinal, status), evidence)
	} else {
		r.pass("retention.exclusive_window",
			fmt.Sprintf("finite retention expired the event and its badge after %s", retention), evidence)
	}
	if readErr2(readErr) {
		r.fail("retention.read_does_not_extend", "reading the event inside the window failed: "+readErr.Error(), evidence)
	} else if readDetail.State.Seen {
		r.fail("retention.read_does_not_extend", "the read-only read inside the window marked the event seen", evidence)
	} else {
		r.pass("retention.read_does_not_extend",
			"reading (and re-delivering) inside the window did not extend retention or change seen state", evidence)
	}
}

// checkHistoricalArchive proves the FAC-23 fact move end to end on its own
// isolated gateway pair: the first run ingests one real Inbox message (so the
// stored row indexes a real stream message, exactly like a pre-cutover
// database), its row is then relabelled to the removed agent_message identity
// while the gateway is stopped, and the second run's startup migration has to
// move that fact into the read-only "historical" archive. The archive is then
// read by its ORIGINAL event id over HTTP (scope=retained and the detail route)
// and over the CLI, and a third run must move nothing again.
func (r *runner) checkHistoricalArchive(e *env) {
	if !r.group("historical.archive") {
		return
	}
	const httpCheck = "historical.archive_retained_reads"
	const envelopeCheck = "historical.archive_original_envelope"
	const cliCheck = "historical.archive_cli_retained"
	const restartCheck = "historical.archive_badge_and_restart"
	const session = "smoke-sess-archive"

	dataDir := filepath.Join(e.root, "archive-data")
	start := func() (*gateway, error) {
		return startGateway(r, gwParams{
			bin:       e.bin,
			dir:       e.repo,
			dataDir:   dataDir,
			listen:    "127.0.0.1:0",
			retention: 30 * 24 * time.Hour,
			webDir:    e.webDir,
			env:       append([]string{}, os.Environ()...),
		})
	}
	stop := func(gw *gateway) {
		if gw != nil {
			gw.stop()
		}
	}

	gw, err := start()
	if err != nil {
		r.fail(httpCheck, "the archive gateway did not start: "+err.Error(), nil)
		r.unconfirmed(envelopeCheck, "no archive gateway")
		r.unconfirmed(cliCheck, "no archive gateway")
		r.unconfirmed(restartCheck, "no archive gateway")
		return
	}
	original := e.gw
	e.gw = gw
	defer func() {
		stop(gw)
		e.gw = original
	}()

	if _, err := e.registerOwnedSession(session, "Smoke archive session", "", "", "", false); err != nil {
		r.fail(httpCheck, "register the archive session: "+err.Error(), nil)
		r.unconfirmed(envelopeCheck, "no archive session")
		r.unconfirmed(cliCheck, "no archive session")
		r.unconfirmed(restartCheck, "no archive session")
		return
	}
	// The event is a real Inbox admission: its row indexes the stream message the
	// gateway published, which is what the migration republishes.
	sendRaw, err := e.tool(session, "amg_send", map[string]any{
		"format":  "amg.message.v1",
		"target":  "session." + session,
		"title":   "Legacy archive proof",
		"content": "legacy-archive-payload",
		"data":    map[string]any{"order_id": int64(9007199254740993)},
	})
	if err != nil {
		r.fail(httpCheck, "ingest the event to archive: "+err.Error(), nil)
		r.unconfirmed(envelopeCheck, "no event to archive")
		r.unconfirmed(cliCheck, "no event to archive")
		r.unconfirmed(restartCheck, "no event to archive")
		return
	}
	var sent wireEvent
	if err := json.Unmarshal(sendRaw, &sent); err != nil {
		r.fail(httpCheck, "decode the ingested event: "+err.Error(), nil)
		r.unconfirmed(envelopeCheck, "no event to archive")
		r.unconfirmed(cliCheck, "no event to archive")
		r.unconfirmed(restartCheck, "no event to archive")
		return
	}
	stop(gw)

	// Relabel the stored row to the pre-cutover identity: the same row shape an
	// old database holds, with its original stream message still in place.
	relabelled := -1
	db, dbErr := sql.Open("sqlite", "file:"+filepath.Join(dataDir, "amg.db")+"?_pragma=busy_timeout(5000)")
	if dbErr == nil {
		res, execErr := db.Exec(`UPDATE events SET app_id = 'agent_message', type = 'direct', channel = 'direct' WHERE id = ?`, sent.ID)
		if execErr != nil {
			dbErr = execErr
		} else if n, rowsErr := res.RowsAffected(); rowsErr != nil {
			dbErr = rowsErr
		} else {
			relabelled = int(n)
		}
		_ = db.Close()
	}
	if dbErr != nil || relabelled != 1 {
		detail := fmt.Sprintf("relabel %d stored rows: err=%v", relabelled, dbErr)
		r.fail(httpCheck, "the pre-cutover row could not be prepared: "+detail, nil)
		r.unconfirmed(envelopeCheck, detail)
		r.unconfirmed(cliCheck, detail)
		r.unconfirmed(restartCheck, detail)
		return
	}

	// The second run migrates on startup.
	gw, err = start()
	if err != nil {
		detail := "the cutover gateway did not start: " + err.Error()
		r.fail(httpCheck, detail, nil)
		r.unconfirmed(envelopeCheck, detail)
		r.unconfirmed(cliCheck, detail)
		r.unconfirmed(restartCheck, detail)
		return
	}
	e.gw = gw
	migrationLine := ""
	for _, line := range strings.Split(gw.logAll(), "\n") {
		if strings.Contains(line, "FAC-23 migration:") {
			migrationLine = strings.TrimSpace(line)
		}
	}

	status, body, readErr := e.getJSON("/api/v1/subscribers/"+session+"/apps/historical/events?scope=retained&limit=10", nil)
	retained := wireEventPage{}
	decodeErr := error(nil)
	if readErr == nil && status < 300 {
		decodeErr = json.Unmarshal(body, &retained)
	}
	evidence := map[string]any{
		"event_id":       sent.ID,
		"relabelled":     relabelled,
		"migration_line": migrationLine,
		"http_status":    status,
		"retained_ids":   pageIDs(retained),
		"read_error":     errText(readErr) + errText(decodeErr),
	}
	if readErr != nil || status >= 300 || decodeErr != nil {
		r.fail(httpCheck, fmt.Sprintf("the HTTP retained read failed (status %d): %s", status, evidence["read_error"]), evidence)
		r.unconfirmed(envelopeCheck, "the archived event was not listed")
		r.unconfirmed(cliCheck, "the archived event was not listed")
		r.unconfirmed(restartCheck, "the archived event was not listed")
		return
	}
	if migrationLine == "" {
		r.fail(httpCheck, "the startup migration reported nothing; expected one archived event", evidence)
		r.unconfirmed(envelopeCheck, "no migration receipt")
		r.unconfirmed(cliCheck, "no migration receipt")
		r.unconfirmed(restartCheck, "no migration receipt")
		return
	}
	if !hasEvent(retained, sent.ID) {
		r.fail(httpCheck, fmt.Sprintf("the original event id %s is missing from the retained archive: %v", sent.ID, pageIDs(retained)), evidence)
		r.unconfirmed(envelopeCheck, "the archived event was not listed")
		r.unconfirmed(cliCheck, "the archived event was not listed")
		r.unconfirmed(restartCheck, "the archived event was not listed")
		return
	}
	r.pass(httpCheck, fmt.Sprintf("the startup migration archived the fact and the original id %s is readable through the HTTP retained read", sent.ID), evidence)

	// The detail route by the original event id discloses the archive envelope.
	detail, detailErr := e.uiDetail(session, sent.ID)
	evidence = map[string]any{"event_id": sent.ID, "detail_error": errText(detailErr)}
	if detailErr != nil {
		r.fail(envelopeCheck, "reading the archived event by its original id failed: "+detailErr.Error(), evidence)
	} else {
		var envelope struct {
			Format   string `json:"format"`
			Original struct {
				AppID   string `json:"app_id"`
				Type    string `json:"type"`
				Channel string `json:"channel"`
			} `json:"original"`
			Payload json.RawMessage `json:"payload"`
		}
		decoder := json.NewDecoder(bytes.NewReader(detail.Event.Data))
		decoder.UseNumber()
		var payloadErr error
		if err := json.Unmarshal(detail.Event.Data, &envelope); err != nil {
			payloadErr = err
		}
		var payload map[string]any
		if err := decoder.Decode(&payload); err != nil && payloadErr == nil {
			payloadErr = err
		}
		evidence["app_id"] = detail.Event.AppID
		evidence["format"] = envelope.Format
		evidence["original"] = envelope.Original
		evidence["payload_error"] = errText(payloadErr)
		content := ""
		order := ""
		if message, ok := payload["payload"].(map[string]any); ok {
			if body, ok := message["message"].(map[string]any); ok {
				content, _ = body["content"].(string)
				if data, ok := body["data"].(map[string]any); ok {
					if number, ok := data["order_id"].(json.Number); ok {
						order = number.String()
					}
				}
			}
		}
		evidence["payload_content"] = content
		evidence["payload_order_id"] = order
		switch {
		case payloadErr != nil:
			r.fail(envelopeCheck, "the archived envelope could not be decoded: "+payloadErr.Error(), evidence)
		case detail.Event.AppID != "historical":
			r.fail(envelopeCheck, fmt.Sprintf("the archived event reports app_id=%q, expected historical", detail.Event.AppID), evidence)
		case envelope.Format != "amg.historical.v1":
			r.fail(envelopeCheck, fmt.Sprintf("the archived envelope format is %q", envelope.Format), evidence)
		case envelope.Original.AppID != "agent_message" || envelope.Original.Type != "direct" || envelope.Original.Channel != "direct":
			r.fail(envelopeCheck, fmt.Sprintf("the archived envelope lost the original identity: %+v", envelope.Original), evidence)
		case content != "legacy-archive-payload" || order != "9007199254740993":
			r.fail(envelopeCheck, fmt.Sprintf("the original payload was not preserved verbatim: content=%q order=%q", content, order), evidence)
		default:
			r.pass(envelopeCheck, "the original event id now reads as the historical archive with its original identity and payload bytes preserved", evidence)
		}
	}

	// The CLI reaches the same archive with the original event id.
	cliOut, cliErr := e.cli("tool", "amg_app", "--session", session, "--json",
		`{"app_id":"historical","scope":"retained","limit":10}`, "--url", e.gw.url)
	cliPage := wireEventPage{}
	cliDecodeErr := error(nil)
	if cliErr == nil {
		cliDecodeErr = json.Unmarshal(cliOut, &cliPage)
	}
	evidence = map[string]any{
		"event_id":   sent.ID,
		"cli_ids":    pageIDs(cliPage),
		"cli_error":  errText(cliErr) + errText(cliDecodeErr),
		"cli_output": tail(string(cliOut), 300),
	}
	switch {
	case cliErr != nil || cliDecodeErr != nil:
		r.fail(cliCheck, "the CLI retained read failed: "+evidence["cli_error"].(string), evidence)
	case !hasEvent(cliPage, sent.ID):
		r.fail(cliCheck, fmt.Sprintf("the CLI retained read does not list the original event id %s", sent.ID), evidence)
	default:
		r.pass(cliCheck, "the CLI reads the archive by the original event id with scope=retained", evidence)
	}

	// The unread fact follows its event, no retired App badge survives, the
	// retired id no longer enumerates anything, and a third run moves nothing.
	badges, badgeErr := e.uiBadges(session)
	archiveUnread, archiveFound := badgeFor(badges, "historical")
	_, retiredBadge := badgeFor(badges, "agent_message")
	retiredStatus, retiredBody, retiredErr := e.getJSON("/api/v1/subscribers/"+session+"/apps/agent_message/events?scope=retained&limit=10", nil)
	retiredPage := wireEventPage{}
	if retiredErr == nil && retiredStatus < 300 {
		_ = json.Unmarshal(retiredBody, &retiredPage)
	}
	stop(gw)
	gw, err = start()
	restartIDs := []string{}
	restartErr := err
	if err == nil {
		e.gw = gw
		status, body, err := e.getJSON("/api/v1/subscribers/"+session+"/apps/historical/events?scope=retained&limit=10", nil)
		if err != nil || status >= 300 {
			restartErr = fmt.Errorf("HTTP %d: %v", status, err)
		} else {
			var page wireEventPage
			if err := json.Unmarshal(body, &page); err != nil {
				restartErr = err
			} else {
				restartIDs = pageIDs(page)
			}
		}
	}
	evidence = map[string]any{
		"event_id":       sent.ID,
		"archive_unread": archiveUnread,
		"retired_badge":  retiredBadge,
		"retired_status": retiredStatus,
		"retired_ids":    pageIDs(retiredPage),
		"restart_ids":    restartIDs,
		"restart_error":  errText(restartErr) + errText(badgeErr),
		"badge_error":    errText(badgeErr),
		"first_page_ids": pageIDs(retained),
	}
	switch {
	case restartErr != nil || badgeErr != nil:
		r.fail(restartCheck, "the post-migration reads failed: "+evidence["restart_error"].(string), evidence)
	case !archiveFound || archiveUnread != 1:
		r.fail(restartCheck, fmt.Sprintf("expected the pre-existing unread fact to follow its event (found=%v unread=%d)", archiveFound, archiveUnread), evidence)
	case retiredBadge:
		r.fail(restartCheck, "a retired App badge survived the move", evidence)
	case retiredErr != nil || retiredStatus >= 300 || len(retiredPage.Events) != 0:
		r.fail(restartCheck, fmt.Sprintf("the retired id must keep a read grant that enumerates nothing, got status %d with %d events (%v)",
			retiredStatus, len(retiredPage.Events), errText(retiredErr)), evidence)
	case strings.Join(restartIDs, ",") != strings.Join(pageIDs(retained), ","):
		r.fail(restartCheck, fmt.Sprintf("a third run changed the archive: %v -> %v", pageIDs(retained), restartIDs), evidence)
	default:
		r.pass(restartCheck, "the unread fact followed its event into the archive, no retired App badge or row survived, and a third run moved nothing", evidence)
	}
}

// pageIDs lists one event page's ids for evidence and comparison.
func pageIDs(page wireEventPage) []string {
	ids := make([]string, 0, len(page.Events))
	for _, row := range page.Events {
		ids = append(ids, row.ID)
	}
	return ids
}

func readErr2(err error) bool {
	return err != nil
}

// ---------------------------------------------------------------------------
// evidence
// ---------------------------------------------------------------------------

func (r *runner) writeEvidence(e *env, rep report) {
	if e == nil || e.evidenceDir == "" {
		return
	}
	if e.gw != nil {
		if err := os.WriteFile(filepath.Join(e.evidenceDir, "gateway.log"), []byte(e.gw.logAll()), 0o644); err != nil {
			r.logf("write gateway log: %v", err)
		}
	}
	// Session evidence produced by the selected Runtime provider, plus whatever
	// AMG itself recorded under its own data directory.
	for _, source := range []struct {
		dir  string
		name string
	}{
		{filepath.Join(e.dataDir, "sessions"), "sessions"},
		{e.runtime.evidenceDir, "runtime-sessions"},
	} {
		if source.dir == "" {
			continue
		}
		entries, err := os.ReadDir(source.dir)
		if err != nil {
			continue
		}
		dest := filepath.Join(e.evidenceDir, source.name)
		if err := os.MkdirAll(dest, 0o755); err != nil {
			continue
		}
		for _, entry := range entries {
			if entry.IsDir() {
				continue
			}
			raw, err := os.ReadFile(filepath.Join(source.dir, entry.Name()))
			if err != nil {
				continue
			}
			_ = os.WriteFile(filepath.Join(dest, entry.Name()), raw, 0o644)
		}
	}
	// Runtime-created sessions this run left alive, with their native entry, so
	// an operator can attach to and interact with the exact sessions the checks
	// observed instead of relying on the gateway registration alone.
	if len(e.retainedRuntimeSessions) > 0 {
		raw, err := json.MarshalIndent(e.retainedRuntimeSessions, "", "  ")
		if err == nil {
			if err := os.WriteFile(filepath.Join(e.evidenceDir, "retained-runtime-sessions.json"), raw, 0o644); err != nil {
				r.logf("write retained runtime sessions: %v", err)
			}
		}
	}
	// What happened to the native side of a session this run was asked to end:
	// an end that only reached the gateway is then distinguishable from one that
	// also reached the Runtime's own native session.
	if len(e.nativeRuntimeEnds) > 0 {
		raw, err := json.MarshalIndent(e.nativeRuntimeEnds, "", "  ")
		if err == nil {
			if err := os.WriteFile(filepath.Join(e.evidenceDir, "native-runtime-ends.json"), raw, 0o644); err != nil {
				r.logf("write native runtime ends: %v", err)
			}
		}
	}
	raw, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		r.logf("marshal report: %v", err)
		return
	}
	if err := os.WriteFile(filepath.Join(e.evidenceDir, "smoke-results.json"), raw, 0o644); err != nil {
		r.logf("write smoke results: %v", err)
	}
	r.logf("evidence written to %s", e.evidenceDir)
}

// ---------------------------------------------------------------------------
// declared-catalog template helpers
//
// Template ids, parameter paths and condition values are read from amg_catalog.
// Nothing here hardcodes a template id or invents a fallback template: when the
// declared catalog cannot express the check, the check is skipped with the
// declaration as evidence.
// ---------------------------------------------------------------------------

func (e *env) catalogApp(session, appID string) (wireApp, error) {
	raw, err := e.tool(session, "amg_catalog", map[string]any{"app_id": appID})
	if err != nil {
		return wireApp{}, err
	}
	var app wireApp
	if err := json.Unmarshal(raw, &app); err != nil {
		return wireApp{}, fmt.Errorf("decode catalog app %s: %w (%s)", appID, err, string(raw))
	}
	return app, nil
}

// templateParameters builds one value per declared parameter, chosen by the
// declared path suffix and declared type.
func templateParameters(tmpl wireTemplate) map[string]any {
	params := make(map[string]any, len(tmpl.Parameters))
	for _, field := range tmpl.Parameters {
		params[field.Path] = templateParamValue(field)
	}
	return params
}

func templateParamValue(field wireField) any {
	path := strings.ToLower(field.Path)
	switch {
	case strings.HasSuffix(path, "full_name"):
		return "arcadia/amg"
	case strings.HasSuffix(path, ".key"):
		return "TACO"
	case strings.HasSuffix(path, ".slug"):
		return "amg-smoke"
	case strings.HasSuffix(path, ".name"), strings.HasSuffix(path, ".title"):
		return "smoke"
	case field.Type == "number", field.Type == "integer":
		return 1
	case field.Type == "boolean":
		return true
	}
	return "smoke"
}

// conditionsMatchDeclaration checks that the expansion preserved every declared
// path/op and every literal value, substituting only placeholders.
func conditionsMatchDeclaration(declared, expanded []wireCondition) bool {
	if len(declared) != len(expanded) {
		return false
	}
	for i := range declared {
		if declared[i].Path != expanded[i].Path || declared[i].Op != expanded[i].Op {
			return false
		}
		if !strings.Contains(string(declared[i].Value), "{{") && string(declared[i].Value) != string(expanded[i].Value) {
			return false
		}
	}
	return true
}

// expansionVerdict validates one expansion against its declaration.
func expansionVerdict(tmpl wireTemplate, expanded wireValidate, params map[string]any) (bool, string) {
	if !expanded.Valid {
		return false, "template expansion did not report valid"
	}
	if len(expanded.Conditions) != len(tmpl.Conditions) {
		return false, fmt.Sprintf("template %s declares %d conditions but expansion returned %d",
			tmpl.ID, len(tmpl.Conditions), len(expanded.Conditions))
	}
	if !conditionsMatchDeclaration(tmpl.Conditions, expanded.Conditions) {
		return false, "expanded conditions do not match the declared paths, operators and literals"
	}
	for _, cond := range expanded.Conditions {
		if strings.Contains(string(cond.Value), "{{") {
			return false, fmt.Sprintf("condition %s kept an unsubstituted placeholder %s", cond.Path, string(cond.Value))
		}
	}
	for _, field := range tmpl.Parameters {
		used := false
		for _, cond := range tmpl.Conditions {
			if cond.Path == field.Path {
				used = true
			}
		}
		if !used {
			continue
		}
		wantRaw, err := json.Marshal(params[field.Path])
		if err != nil {
			return false, "marshal parameter " + field.Path + ": " + err.Error()
		}
		for _, cond := range expanded.Conditions {
			if cond.Path != field.Path {
				continue
			}
			var got, want any
			if err := json.Unmarshal(cond.Value, &got); err != nil {
				return false, fmt.Sprintf("condition %s holds invalid JSON %s", cond.Path, string(cond.Value))
			}
			if err := json.Unmarshal(wantRaw, &want); err != nil {
				return false, "decode parameter " + field.Path
			}
			if !sameJSON(got, want) {
				return false, fmt.Sprintf("parameter %s was substituted as %s instead of %s", field.Path, string(cond.Value), string(wantRaw))
			}
		}
	}
	return true, ""
}

// eventFieldValue resolves a declared field path against a candidate envelope
// type and payload, mirroring the documented path semantics (envelope fields by
// name, payload fields below data.).
func eventFieldValue(envelopeType string, payload map[string]any, path string) (any, bool) {
	switch path {
	case "type":
		return envelopeType, true
	case "app_id":
		return "github", true
	}
	parts := strings.Split(path, ".")
	if len(parts) < 2 || parts[0] != "data" {
		return nil, false
	}
	var current any = payload
	for _, part := range parts[1:] {
		object, ok := current.(map[string]any)
		if !ok {
			return nil, false
		}
		current, ok = object[part]
		if !ok {
			return nil, false
		}
	}
	return current, true
}

// conditionsSatisfied evaluates the documented condition operators locally, so
// the exact-match check only runs when the payload really satisfies the expanded
// declaration. It mirrors Core semantics: exists reports presence, gte/lte
// compare numbers exactly, and prefix is string-only.
func conditionsSatisfied(conditions []wireCondition, envelopeType string, payload map[string]any) bool {
	for _, cond := range conditions {
		actual, present := eventFieldValue(envelopeType, payload, cond.Path)

		dec := json.NewDecoder(bytes.NewReader(cond.Value))
		dec.UseNumber()
		var expected any
		if err := dec.Decode(&expected); err != nil {
			return false
		}

		if cond.Op == "exists" {
			want, ok := expected.(bool)
			if !ok || present != want {
				return false
			}
			continue
		}
		if !present {
			return false
		}

		switch cond.Op {
		case "eq":
			if !conditionValuesEqual(actual, expected) {
				return false
			}
		case "in":
			list, ok := expected.([]any)
			if !ok {
				return false
			}
			found := false
			for _, item := range list {
				if conditionValuesEqual(actual, item) {
					found = true
				}
			}
			if !found {
				return false
			}
		case "gte", "lte":
			actualNumber, actualOK := conditionNumber(actual)
			boundNumber, boundOK := conditionNumber(expected)
			if !actualOK || !boundOK {
				return false
			}
			cmp := actualNumber.Cmp(boundNumber)
			if (cond.Op == "gte" && cmp < 0) || (cond.Op == "lte" && cmp > 0) {
				return false
			}
		case "prefix":
			prefix, ok := expected.(string)
			if !ok {
				return false
			}
			text, ok := actual.(string)
			if !ok || !strings.HasPrefix(text, prefix) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// conditionValuesEqual compares two JSON values, treating numbers numerically and
// everything else structurally. Numbers go through exact rationals, so a large
// integer never compares equal to its float64 neighbour.
func conditionValuesEqual(actual, expected any) bool {
	actualNumber, actualOK := conditionNumber(actual)
	expectedNumber, expectedOK := conditionNumber(expected)
	if actualOK || expectedOK {
		return actualOK && expectedOK && actualNumber.Cmp(expectedNumber) == 0
	}
	return sameJSON(actual, expected)
}

// conditionNumber renders a decoded JSON number as an exact rational; other JSON
// types report false.
func conditionNumber(v any) (*big.Rat, bool) {
	switch n := v.(type) {
	case json.Number:
		r, ok := new(big.Rat).SetString(n.String())
		return r, ok
	case float64:
		r, ok := new(big.Rat).SetString(strconv.FormatFloat(n, 'g', -1, 64))
		return r, ok
	case int:
		return new(big.Rat).SetInt64(int64(n)), true
	}
	return nil, false
}

// checkSubscribeFilterOperators holds the served filter schema to the runtime
// operator registry: a schema-following Agent must be able to express every
// operator the matcher accepts, on exactly the fields whose declared type can
// satisfy it, with the value shape the validator requires.
func (r *runner) checkSubscribeFilterOperators(entry map[string]any, fields []wireField) {
	const check = "schema.filter_operator_contract"
	input, ok := toolInputSchema(entry)
	if !ok {
		r.fail(check, "the subscribe entry declares no input object with properties", nil)
		return
	}
	compiled, err := compileInputSchema(input)
	if err != nil {
		r.fail(check, "compile the served subscribe schema: "+err.Error(), nil)
		return
	}
	validate := func(request string) error {
		arguments, err := jsonschema.UnmarshalJSON(strings.NewReader(request))
		if err != nil {
			return err
		}
		return compiled.Validate(arguments)
	}

	// Pick one numeric and one string field from the live catalog, so the
	// per-type derivation is checked against the catalog the gateway serves.
	numericPath, stringPath := "", ""
	stringEnum := ""
	for _, field := range fields {
		hasNumber, hasString := false, false
		switch field.Type {
		case "number", "integer":
			hasNumber = true
		case "string":
			hasString = true
		}
		if numericPath == "" && hasNumber {
			numericPath = field.Path
		}
		// Prefer a string field whose value stays open; an enum field's eq value
		// must come from its own enum.
		if hasString && (stringPath == "" || (stringEnum != "" && len(field.Enum) == 0)) {
			stringPath = field.Path
			stringEnum = ""
			if len(field.Enum) > 0 {
				stringEnum = string(field.Enum[0])
			}
		}
	}
	evidence := map[string]any{"numeric_path": numericPath, "string_path": stringPath, "string_enum": stringEnum}
	if numericPath == "" || stringPath == "" {
		r.fail(check, fmt.Sprintf("the served github catalog declares no numeric/string filter field (numeric=%q string=%q)", numericPath, stringPath), evidence)
		return
	}
	stringEq, stringIn := `"x"`, `["x"]`
	if stringEnum != "" {
		stringEq, stringIn = stringEnum, "["+stringEnum+"]"
	}
	values := map[string]string{
		"eq":     `"x"`,
		"in":     `["x"]`,
		"exists": `true`,
		"gte":    `2`,
		"lte":    `10`,
		"prefix": `"x"`,
	}
	// A numeric field holds eq/in/exists/gte/lte; a string field holds
	// eq/in/exists/prefix. Every registry operator is exercised on both.
	for _, op := range model.ConditionOperatorNames() {
		numericValue := values[op]
		switch op {
		case "eq":
			numericValue = `2`
		case "in":
			numericValue = `[2]`
		}
		numericRequest := fmt.Sprintf(`{"app":"github","filters":[{"path":%q,"op":%q,"value":%s}]}`, numericPath, op, numericValue)
		expectNumeric := op != "prefix"
		if expectNumeric && validate(numericRequest) != nil {
			r.fail(check, fmt.Sprintf("the served schema does not accept %s on the numeric field %s", op, numericPath), evidence)
			return
		}
		if !expectNumeric && validate(numericRequest) == nil {
			r.fail(check, fmt.Sprintf("the served schema accepts prefix on the numeric field %s", numericPath), evidence)
			return
		}
		stringValue := values[op]
		switch op {
		case "eq":
			stringValue = stringEq
		case "in":
			stringValue = stringIn
		}
		stringRequest := fmt.Sprintf(`{"app":"github","filters":[{"path":%q,"op":%q,"value":%s}]}`, stringPath, op, stringValue)
		expectString := op != "gte" && op != "lte"
		if expectString && validate(stringRequest) != nil {
			r.fail(check, fmt.Sprintf("the served schema does not accept %s on the string field %s", op, stringPath), evidence)
			return
		}
		if !expectString && validate(stringRequest) == nil {
			r.fail(check, fmt.Sprintf("the served schema accepts %s on the string field %s", op, stringPath), evidence)
			return
		}
	}
	// The app-independent filters property is the base every app branch narrows,
	// so it must publish the whole registry with each operator's value shape.
	properties, _ := input["properties"].(map[string]any)
	genericFilters, ok := properties["filters"]
	if !ok {
		r.fail(check, "the served subscribe schema declares no app-independent filters property", evidence)
		return
	}
	genericRaw, err := json.Marshal(genericFilters)
	if err != nil {
		r.fail(check, "serialize the app-independent filters schema: "+err.Error(), evidence)
		return
	}
	genericDocument, err := jsonschema.UnmarshalJSON(bytes.NewReader(genericRaw))
	if err != nil {
		r.fail(check, "decode the app-independent filters schema: "+err.Error(), evidence)
		return
	}
	genericCompiler := jsonschema.NewCompiler()
	if err := genericCompiler.AddResource("filters.json", genericDocument); err != nil {
		r.fail(check, "load the app-independent filters schema: "+err.Error(), evidence)
		return
	}
	generic, err := genericCompiler.Compile("filters.json")
	if err != nil {
		r.fail(check, "compile the app-independent filters schema: "+err.Error(), evidence)
		return
	}
	validateFilters := func(filters string) error {
		value, err := jsonschema.UnmarshalJSON(strings.NewReader(filters))
		if err != nil {
			return err
		}
		return generic.Validate(value)
	}
	for _, op := range model.ConditionOperatorNames() {
		item := fmt.Sprintf(`[{"path":"data.anything","op":%q,"value":%s}]`, op, values[op])
		if err := validateFilters(item); err != nil {
			r.fail(check, fmt.Sprintf("the app-independent filter schema does not accept %s: %v", op, err), evidence)
			return
		}
	}
	badTypes := map[string]string{
		"gte with a string bound":  `[{"path":"data.anything","op":"gte","value":"2"}]`,
		"prefix with a number":     `[{"path":"data.anything","op":"prefix","value":2}]`,
		"exists with a string":     `[{"path":"data.anything","op":"exists","value":"yes"}]`,
		"an unregistered operator": `[{"path":"data.anything","op":"contains","value":1}]`,
	}
	for description, filters := range badTypes {
		if validateFilters(filters) == nil {
			r.fail(check, "the app-independent filter schema accepted "+description, evidence)
			return
		}
	}
	// A prefix value must also satisfy the field's own enum, exactly as the
	// runtime validator requires: the github event type is an enum, so a prefix
	// that is a declared type stays usable while a prefix outside the enum is
	// refused by both surfaces.
	if validate(`{"app":"github","filters":[{"path":"type","op":"prefix","value":"issues.opened"}]}`) != nil {
		r.fail(check, "the served schema rejects a prefix that is a declared event type", evidence)
		return
	}
	if validate(`{"app":"github","filters":[{"path":"type","op":"prefix","value":"issue."}]}`) == nil {
		r.fail(check, "the served schema accepts a prefix outside the declared event type enum, which the runtime refuses", evidence)
		return
	}
	r.pass(check, fmt.Sprintf("the served filter schema accepts every runtime operator on the fields that can satisfy it (gte/lte on %s, prefix on %s) and rejects the operators and value shapes the runtime refuses", numericPath, stringPath), evidence)
}

// toolInputSchema returns the input object of one served tool definition.
func toolInputSchema(entry map[string]any) (map[string]any, bool) {
	for _, key := range []string{"inputSchema", "input_schema", "schema"} {
		candidate, ok := entry[key].(map[string]any)
		if !ok {
			continue
		}
		if _, ok := candidate["properties"].(map[string]any); ok {
			return candidate, true
		}
	}
	return nil, false
}

// compileInputSchema compiles one served input schema with the real JSON Schema
// library a consumer host uses, so a check can validate request documents against
// the contract the gateway publishes.
func compileInputSchema(input map[string]any) (*jsonschema.Schema, error) {
	raw, err := json.Marshal(input)
	if err != nil {
		return nil, err
	}
	document, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	compiler := jsonschema.NewCompiler()
	if err := compiler.AddResource("tool.json", document); err != nil {
		return nil, err
	}
	return compiler.Compile("tool.json")
}
