package smokelib

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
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
	"amg_channels",
	"amg_send",
	"amg_session_facts",
	"amg_subscribe",
	"amg_subscriptions",
	"amg_unsubscribe",
	"amg_validate",
	"amg_wait",
	"amg_catalog",
	"amg_inbox_create",
	"amg_group_close",
	"amg_group_create",
	"amg_group_list",
	"amg_group_members",
	"amg_group_messages",
	"amg_group_post",
	"amg_group_stop",
	"amg_task_create",
	"amg_task_message",
	"amg_task_update",
	"amg_timer_set",
	"amg_timer_cancel",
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
	if s == "detail.readonly" || s == "clear.targets" || s == "session.isolation" || s == "filter.strictness" || s == "notification.replacement" {
		return []string{"session.register", "subscription.setup"}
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
	r.checkRuntimeTarget(e)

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
	r.checkInboxCutover(e)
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

// Main runs the smoke verification program with the given CLI arguments and
// returns the process exit code.
func Main(args []string) int {
	cfg, err := parseConfig(args)
	if err != nil {
		fmt.Fprintln(os.Stderr, "smoke:", err)
		return 2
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
		return 1
	}
	return 0
}
