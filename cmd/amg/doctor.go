package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/arcadia/amg/internal/api"
	"github.com/arcadia/amg/internal/clientconfig"
	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/harness"
	"github.com/arcadia/amg/internal/plugin"
	"github.com/arcadia/amg/pkg/model"
)

// DoctorReport is the stable machine document `amg doctor --json` prints. Checks
// are ordered by id, never by discovery, so a consumer can diff two runs.
type DoctorReport struct {
	Schema      string          `json:"schema"`
	GeneratedAt time.Time       `json:"generated_at"`
	Gateway     GatewaySnapshot `json:"gateway"`
	Summary     DoctorSummary   `json:"summary"`
	Checks      []DoctorCheck   `json:"checks"`
}

// DoctorSummary counts every check by its state. A run fails only when Fail > 0.
type DoctorSummary struct {
	OK            int `json:"ok"`
	Warn          int `json:"warn"`
	Fail          int `json:"fail"`
	NotConfigured int `json:"not_configured"`
	Unknown       int `json:"unknown"`
}

// DoctorCheck is one diagnosed fact. Detail states what was observed, Suggestion
// what to run or decide next. Facts carries the typed evidence a machine consumer
// needs; it is omitted when the check gathered none.
type DoctorCheck struct {
	ID         string `json:"id"`
	Status     string `json:"status"`
	Code       string `json:"code"`
	Detail     string `json:"detail"`
	Suggestion string `json:"suggestion"`
	Facts      any    `json:"facts,omitempty"`
}

// Check states. Only statusFail makes doctor exit non-zero: statusNotConfigured
// is an intentionally absent feature, and statusUnknown is a fact nobody could
// establish, which is never reported as zero or success.
const (
	statusOK            = "ok"
	statusWarn          = "warn"
	statusFail          = "fail"
	statusNotConfigured = "not_configured"
	statusUnknown       = "unknown"
)

const (
	doctorSchema = "amg.doctor.v1"
	// doctorExitFail separates "doctor ran and found a failure" from the CLI's
	// own exit 1, so a script can tell a diagnosis from a broken invocation.
	doctorExitFail = 2
	// triggerWindow bounds which trigger outcomes count as recent.
	triggerWindow = 24 * time.Hour
	// storageWarnBytes is the point where a local data directory is worth
	// reviewing against the configured retention window.
	storageWarnBytes = 1 << 30
)

// exitCodeError carries an exit code for main, without printing a second message
// next to the report the command already emitted.
type exitCodeError struct {
	Code int
}

func (e exitCodeError) Error() string {
	return fmt.Sprintf("exit %d", e.Code)
}

// GatewaySnapshot is what the hello probe established, including why it could not
// establish it. Error never carries credentials.
type GatewaySnapshot struct {
	URL               string `json:"url"`
	Reachable         bool   `json:"reachable"`
	Name              string `json:"name,omitempty"`
	Version           string `json:"version,omitempty"`
	Protocol          string `json:"protocol,omitempty"`
	SupportedProtocol string `json:"supported_protocol"`
	Mode              string `json:"mode,omitempty"`
	TrustedNetwork    string `json:"trusted_network,omitempty"`
	Error             string `json:"error,omitempty"`
}

type doctorOptions struct {
	URL     string
	Session string
	Harness string
	Config  string
	DataDir string
	// Token is the credential the caller supplied, already read from its file by
	// the CLI wrapper: a named but unreadable token file is an invocation error,
	// never a silent unauthenticated probe.
	Token     string
	TokenFile string
	Timeout   time.Duration
	// Detector is the read-only harness detector. Tests supply a fake; nil means
	// the real machine.
	Detector harness.Detector
}

func runDoctor(args []string) error {
	f := flag.NewFlagSet("doctor", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	jsonOut := f.Bool("json", false, "Emit the diagnosis as stable JSON on stdout")
	url := f.String("url", os.Getenv("AMG_URL"), "Gateway URL")
	session := f.String("session", os.Getenv("AMG_SESSION_ID"), "Harness Session ID used for the trigger and harness checks")
	harnessID := f.String("harness", os.Getenv("AMG_HARNESS"), "Harness ID to diagnose (defaults to the registered session's harness)")
	config := f.String("config", "", "Serve configuration file to validate read-only")
	dataDir := f.String("data-dir", "", "Local gateway data directory to measure; measured only when given")
	tokenFile := f.String("token-file", "", "Path to private bearer token file (default: AMG_TOKEN_FILE, or the binding for this gateway)")
	timeout := f.Duration("timeout", 5*time.Second, "Per-request and probe timeout")
	f.Usage = func() {
		fmt.Fprintln(f.Output(), "Usage: amg doctor --json [--url URL] [--session ID] [--harness ID] [--config FILE] [--data-dir PATH] [--token-file PATH] [--timeout 5s]")
		f.PrintDefaults()
		fmt.Fprintln(f.Output(), "\nExamples:\n  amg doctor --json\n  amg doctor --json --session <host-session-id> --harness omp")
	}
	if err := f.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			f.Usage()
			return nil
		}
		return err
	}
	if f.NArg() != 0 {
		return fmt.Errorf("unexpected arguments: %v", f.Args())
	}
	if !*jsonOut {
		return errors.New("only --json output is supported; add --json")
	}
	resolvedURL, resolvedToken, err := resolveGatewayCredential(*url, *tokenFile)
	if err != nil {
		// The persisted binding is unreadable, so there is nothing to inherit.
		// Doctor still has to answer: client.binding reports binding_invalid, and
		// the probe reports what the chosen address actually answered.
		resolvedURL = strings.TrimSpace(*url)
		resolvedToken = strings.TrimSpace(*tokenFile)
	}
	path := strings.TrimSpace(resolvedToken)
	token := ""
	if path != "" {
		b, err := os.ReadFile(path)
		if err != nil {
			return fmt.Errorf("failed to read token file %s: %w", path, err)
		}
		token = strings.TrimSpace(string(b))
	}
	opts := doctorOptions{
		URL:       strings.TrimSpace(resolvedURL),
		Session:   strings.TrimSpace(*session),
		Harness:   strings.TrimSpace(*harnessID),
		Config:    strings.TrimSpace(*config),
		DataDir:   strings.TrimSpace(*dataDir),
		Token:     token,
		TokenFile: path,
		Timeout:   *timeout,
	}
	report, code := doctor(context.Background(), opts)
	data, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to encode doctor report: %w", err)
	}
	fmt.Println(string(data))
	if code != 0 {
		return exitCodeError{Code: code}
	}
	return nil
}

func doctor(ctx context.Context, opts doctorOptions) (DoctorReport, int) {
	opts = withDoctorDefaults(opts)
	probe := newGatewayProbe(opts)
	hello, helloErr := probeHello(ctx, probe)

	subscribers, subscribersErr := probeSubscribers(ctx, probe)

	snapshot := gatewaySnapshot(opts.URL, hello, helloErr)
	report := DoctorReport{
		Schema:      doctorSchema,
		GeneratedAt: time.Now().UTC(),
		Gateway:     snapshot,
		Checks: []DoctorCheck{
			clientBindingCheck(),
			credentialCheck(opts),
			gatewayCheck(snapshot, helloErr),
			protocolCheck(hello, helloErr),
			modeCheck(hello, helloErr),
			configCheck(opts.Config),
			harnessCheck(ctx, opts, subscribers, subscribersErr),
			runtimeCheck(ctx, probe),
			triggerCheck(ctx, opts, probe),
			storageCheck(opts),
		},
	}
	report.Summary = summarize(report.Checks)
	if report.Summary.Fail > 0 {
		return report, doctorExitFail
	}
	return report, 0
}

func withDoctorDefaults(opts doctorOptions) doctorOptions {
	opts.URL = strings.TrimSpace(opts.URL)
	if opts.URL == "" {
		opts.URL = "http://127.0.0.1:17890"
	}
	if opts.Timeout <= 0 {
		opts.Timeout = 5 * time.Second
	}
	if opts.Detector == nil {
		opts.Detector = harness.SystemDetector{}
	}
	return opts
}

func summarize(checks []DoctorCheck) DoctorSummary {
	var s DoctorSummary
	for _, c := range checks {
		switch c.Status {
		case statusOK:
			s.OK++
		case statusWarn:
			s.Warn++
		case statusFail:
			s.Fail++
		case statusNotConfigured:
			s.NotConfigured++
		case statusUnknown:
			s.Unknown++
		}
	}
	return s
}

// probeError classifies why one gateway read did not produce a body. The class is
// part of the report, so an unreachable service, a timeout, a missing endpoint and
// a rejected credential are never collapsed into one "gateway error".
type probeError struct {
	kind   string
	status int
	err    error
}

const (
	probeUnreachable = "unreachable"
	probeTimeout     = "timeout"
	probePermission  = "permission"
	probeMissing     = "missing"
	probeHTTP        = "http"
	probeInvalid     = "invalid"
	probeTransport   = "transport"
)

func (e *probeError) Error() string {
	if e.status > 0 {
		return fmt.Sprintf("%s: HTTP %d: %v", e.kind, e.status, e.err)
	}
	return fmt.Sprintf("%s: %v", e.kind, e.err)
}

func (e *probeError) Unwrap() error { return e.err }

// gatewayProbe reads the gateway's existing GET surface. It never sends a write,
// and the credential it presents is the caller's, never a stored or inferred one.
type gatewayProbe struct {
	url     string
	session string
	token   string
	client  *http.Client
}

func newGatewayProbe(opts doctorOptions) *gatewayProbe {
	return &gatewayProbe{
		url:     opts.URL,
		session: opts.Session,
		token:   opts.Token,
		client:  &http.Client{Timeout: opts.Timeout},
	}
}

func (p *gatewayProbe) get(ctx context.Context, path string) ([]byte, *probeError) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(p.url, "/")+path, nil)
	if err != nil {
		// Parse errors can quote credential fragments outside the URL itself.
		return nil, &probeError{kind: probeUnreachable, err: errors.New("invalid gateway URL")}
	}
	if p.session != "" {
		req.Header.Set("X-AMG-Session-ID", p.session)
	}
	if p.token != "" {
		req.Header.Set("Authorization", "Bearer "+p.token)
	}
	resp, err := p.client.Do(req)
	if err != nil {
		classified := classifyTransportError(err)
		classified.err = errors.New(redactUserinfo(err.Error()))
		return nil, classified
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, &probeError{kind: probeTransport, err: err}
	}
	switch {
	case resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden:
		return nil, &probeError{kind: probePermission, status: resp.StatusCode, err: errors.New(summarizeBody(body))}
	case resp.StatusCode == http.StatusNotFound:
		return nil, &probeError{kind: probeMissing, status: resp.StatusCode, err: errors.New(summarizeBody(body))}
	case resp.StatusCode >= 300:
		return nil, &probeError{kind: probeHTTP, status: resp.StatusCode, err: errors.New(summarizeBody(body))}
	}
	return body, nil
}

func summarizeBody(body []byte) string {
	text := strings.TrimSpace(string(body))
	if len(text) > 200 {
		text = text[:200] + "…"
	}
	if text == "" {
		return "empty response body"
	}
	return text
}

func classifyTransportError(err error) *probeError {
	if errors.Is(err, context.DeadlineExceeded) {
		return &probeError{kind: probeTimeout, err: err}
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return &probeError{kind: probeTimeout, err: err}
	}
	return &probeError{kind: probeUnreachable, err: err}
}

func probeHello(ctx context.Context, probe *gatewayProbe) (api.HelloResponse, *probeError) {
	body, err := probe.get(ctx, "/api/v1/hello")
	if err != nil {
		return api.HelloResponse{}, err
	}
	var hello api.HelloResponse
	if err := json.Unmarshal(body, &hello); err != nil {
		return api.HelloResponse{}, &probeError{kind: probeInvalid, err: err}
	}
	return hello, nil
}

func probeSubscribers(ctx context.Context, probe *gatewayProbe) ([]model.Subscriber, *probeError) {
	body, err := probe.get(ctx, "/api/v1/subscribers")
	if err != nil {
		return nil, err
	}
	var subscribers []model.Subscriber
	if err := json.Unmarshal(body, &subscribers); err != nil {
		return nil, &probeError{kind: probeInvalid, err: err}
	}
	return subscribers, nil
}

func gatewaySnapshot(rawURL string, hello api.HelloResponse, err *probeError) GatewaySnapshot {
	snapshot := GatewaySnapshot{
		URL:               redactUserinfo(rawURL),
		SupportedProtocol: strconv.Itoa(plugin.SupportedProtocolVersion),
	}
	if err == nil {
		snapshot.Reachable = true
		snapshot.Name = hello.Name
		snapshot.Version = hello.Version
		snapshot.Protocol = hello.Protocol
		snapshot.Mode = hello.Mode
		snapshot.TrustedNetwork = hello.TrustedNetwork
		return snapshot
	}
	snapshot.Error = err.Error()
	// A rejected or missing endpoint still proves the service answered.
	snapshot.Reachable = err.kind != probeUnreachable && err.kind != probeTimeout
	return snapshot
}

func gatewayCheck(g GatewaySnapshot, err *probeError) DoctorCheck {
	switch {
	case err == nil && g.Name != "amg":
		return DoctorCheck{
			ID:     "gateway",
			Status: statusWarn,
			Code:   "gateway.identity_unexpected",
			Detail: fmt.Sprintf("GET /api/v1/hello answered as %q (version %q) instead of an AMG gateway", g.Name, g.Version),
			Suggestion: "verify --url points at the AMG gateway, or start one with " +
				"'amg serve --data-dir <path> --listen 127.0.0.1:17890'",
		}
	case err == nil:
		return DoctorCheck{
			ID:         "gateway",
			Status:     statusOK,
			Code:       "gateway.ok",
			Detail:     fmt.Sprintf("the AMG gateway at %s answered (version %q, protocol %q, mode %q)", g.URL, g.Version, g.Protocol, g.Mode),
			Suggestion: "",
		}
	case err.kind == probeUnreachable:
		return DoctorCheck{
			ID:         "gateway",
			Status:     statusFail,
			Code:       "gateway.unreachable",
			Detail:     fmt.Sprintf("no HTTP service answered at %s: %v", g.URL, err.err),
			Suggestion: "start the gateway with 'amg serve --data-dir <path> --listen 127.0.0.1:17890', or correct --url",
		}
	case err.kind == probeTimeout:
		return DoctorCheck{
			ID:         "gateway",
			Status:     statusFail,
			Code:       "gateway.timeout",
			Detail:     fmt.Sprintf("the gateway at %s did not answer within the probe deadline: %v", g.URL, err.err),
			Suggestion: "check gateway load, then retry with a larger --timeout",
		}
	case err.kind == probePermission:
		return DoctorCheck{
			ID:         "gateway",
			Status:     statusFail,
			Code:       "gateway.permission",
			Detail:     fmt.Sprintf("the gateway rejected the hello read: %s", err.Error()),
			Suggestion: "supply the credential the gateway expects with --token-file, or reach it over the trusted network boundary",
		}
	case err.kind == probeMissing:
		return DoctorCheck{
			ID:     "gateway",
			Status: statusFail,
			Code:   "gateway.hello_missing",
			Detail: fmt.Sprintf("GET /api/v1/hello returned HTTP 404 at %s: %v", g.URL, err.err),
			Suggestion: "the endpoint was added with the FAC-18 hello probe: upgrade the gateway binary, " +
				"or check that --url is not another HTTP service",
		}
	case err.kind == probeHTTP:
		return DoctorCheck{
			ID:         "gateway",
			Status:     statusFail,
			Code:       "gateway.http_error",
			Detail:     fmt.Sprintf("GET /api/v1/hello failed: %s", err.Error()),
			Suggestion: "read the gateway log for this request before retrying",
		}
	case err.kind == probeInvalid:
		return DoctorCheck{
			ID:         "gateway",
			Status:     statusFail,
			Code:       "gateway.invalid_response",
			Detail:     fmt.Sprintf("the hello response was not AMG hello JSON: %v", err.err),
			Suggestion: "verify --url points at an AMG gateway",
		}
	default:
		return DoctorCheck{
			ID:         "gateway",
			Status:     statusFail,
			Code:       "gateway.probe_failed",
			Detail:     err.Error(),
			Suggestion: "retry; if it persists, report the gateway log for this request",
		}
	}
}

func protocolCheck(hello api.HelloResponse, err *probeError) DoctorCheck {
	supported := strconv.Itoa(plugin.SupportedProtocolVersion)
	check := DoctorCheck{ID: "protocol"}
	if err != nil {
		check.Status = statusUnknown
		check.Code = "gateway.protocol_unverified"
		check.Detail = fmt.Sprintf("protocol not compared: the hello read failed (%s)", err.kind)
		return check
	}
	switch hello.Protocol {
	case supported:
		check.Status = statusOK
		check.Code = "gateway.protocol_ok"
		check.Detail = fmt.Sprintf("gateway and CLI both speak protocol %q", supported)
	case "":
		check.Status = statusFail
		check.Code = "gateway.protocol_missing"
		check.Detail = "gateway hello carries no protocol value"
		check.Suggestion = "run a gateway build that reports its protocol (see GET /api/v1/hello)"
	default:
		check.Status = statusFail
		check.Code = "gateway.protocol_unsupported"
		check.Detail = fmt.Sprintf("gateway speaks protocol %q, this CLI supports %q", hello.Protocol, supported)
		check.Suggestion = fmt.Sprintf("run gateway and CLI builds that both report protocol %q; this CLI reports %q", supported, supported)
	}
	return check
}

func modeCheck(hello api.HelloResponse, err *probeError) DoctorCheck {
	check := DoctorCheck{ID: "mode"}
	if err != nil {
		check.Status = statusUnknown
		check.Code = "gateway.mode_unverified"
		check.Detail = fmt.Sprintf("deployment mode not read: the hello read failed (%s)", err.kind)
		return check
	}
	switch hello.Mode {
	case "local", "hub":
		check.Status = statusOK
		check.Code = "gateway.mode_ok"
		check.Detail = fmt.Sprintf("gateway reports deployment mode %q", hello.Mode)
		check.Facts = map[string]string{"mode": hello.Mode}
	default:
		check.Status = statusWarn
		check.Code = "gateway.mode_unknown"
		check.Detail = fmt.Sprintf("gateway reports deployment mode %q, expected local or hub", hello.Mode)
		check.Suggestion = "start the gateway with --mode local or --mode hub (or set AMG_MODE)"
	}
	return check
}

type configFacts struct {
	Path          string `json:"path"`
	Plugins       int    `json:"plugins"`
	Agents        int    `json:"agents"`
	Subscriptions int    `json:"subscriptions"`
}

// configCheck validates the serve configuration read-only, with the same decoding
// rules loadConfig applies, so doctor never claims a config the gateway would
// reject and never rewrites the file it validates.
func configCheck(path string) DoctorCheck {
	check := DoctorCheck{ID: "config"}
	if path == "" {
		check.Status = statusNotConfigured
		check.Code = "config.not_specified"
		check.Detail = "no --config given, so no serve configuration was validated"
		check.Suggestion = "pass --config FILE to validate the configuration the gateway is started with"
		return check
	}
	b, err := os.ReadFile(path)
	if err != nil {
		check.Status = statusFail
		check.Code = "config.unreadable"
		check.Detail = fmt.Sprintf("cannot read %s: %v", path, err)
		check.Suggestion = "check the path and its permissions"
		return check
	}
	var cfg configuration
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if err := d.Decode(&cfg); err != nil {
		check.Status = statusFail
		check.Code = "config.invalid"
		check.Detail = fmt.Sprintf("%s is not a valid serve configuration: %v", path, err)
		check.Suggestion = "fix the reported JSON; doctor only reads this file and never rewrites it"
		return check
	}
	var extra any
	if err := d.Decode(&extra); err != io.EOF {
		check.Status = statusFail
		check.Code = "config.invalid"
		check.Detail = fmt.Sprintf("%s must contain exactly one JSON object", path)
		check.Suggestion = "remove the trailing content; doctor only reads this file and never rewrites it"
		return check
	}
	facts := configFacts{Path: path, Plugins: len(cfg.Plugins), Agents: len(cfg.Agents), Subscriptions: len(cfg.Subscriptions)}
	var missing []string
	for _, p := range cfg.Plugins {
		resolved := resolvePluginPath(path, p.Path)
		if _, err := os.Stat(resolved); err != nil {
			missing = append(missing, resolved)
		}
	}
	if len(missing) > 0 {
		sort.Strings(missing)
		check.Status = statusWarn
		check.Code = "config.plugin_missing"
		check.Detail = fmt.Sprintf("%s parses but names plugin paths that do not exist: %s", path, strings.Join(missing, ", "))
		check.Suggestion = "install each plugin at that path or correct the path in the configuration"
		check.Facts = facts
		return check
	}
	check.Status = statusOK
	check.Code = "config.valid"
	check.Detail = fmt.Sprintf("%s parses: %d plugin(s), %d agent(s), %d subscription(s)", path, facts.Plugins, facts.Agents, facts.Subscriptions)
	check.Facts = facts
	return check
}

type harnessFacts struct {
	ID             string            `json:"id"`
	AccessMode     string            `json:"access_mode,omitempty"`
	Capabilities   map[string]string `json:"capabilities,omitempty"`
	Installed      bool              `json:"installed"`
	BinaryPath     string            `json:"binary_path,omitempty"`
	Version        string            `json:"version,omitempty"`
	DetectedPaths  []string          `json:"detected_paths,omitempty"`
	Issues         []string          `json:"issues,omitempty"`
	ActiveSessions []string          `json:"active_sessions,omitempty"`
	EndedSessions  []string          `json:"ended_sessions,omitempty"`
}

// harnessCheck joins the two authorities doctor may cite for one harness: the
// registry's declared access mode, capabilities and detection facts, and what the
// gateway itself has registered. A binary on PATH is not a wired harness, and the
// check says so instead of reporting a false success.
func harnessCheck(ctx context.Context, opts doctorOptions, subscribers []model.Subscriber, subscribersErr *probeError) DoctorCheck {
	check := DoctorCheck{ID: "harness"}
	id := opts.Harness
	if id == "" && opts.Session != "" {
		for _, sub := range subscribers {
			if sub.ID == opts.Session && sub.Kind == "session" {
				id = strings.TrimSpace(sub.Harness)
				break
			}
		}
	}
	if id == "" {
		check.Status = statusNotConfigured
		check.Code = "harness.not_selected"
		check.Detail = "no harness selected, so no harness facts were inspected"
		check.Suggestion = "pass --harness ID or set AMG_HARNESS; 'amg integrations --json' lists the registered harnesses"
		return check
	}
	integration, ok := harness.Get(id)
	if !ok {
		reg := harness.List()
		ids := make([]string, 0, len(reg))
		for _, item := range reg {
			ids = append(ids, item.ID)
		}
		sort.Strings(ids)
		check.Status = statusWarn
		check.Code = "harness.unknown_id"
		check.Detail = fmt.Sprintf("the harness registry has no facts for %q (registered: %s)", id, strings.Join(ids, ", "))
		check.Suggestion = "use one of the registered harness ids, or 'amg integrations --json' for the full registry"
		return check
	}

	probeCtx, cancel := context.WithTimeout(ctx, opts.Timeout)
	defer cancel()
	detected := harness.Probe(probeCtx, integration, opts.Detector)

	facts := harnessFacts{
		ID:            integration.ID,
		AccessMode:    integration.AccessMode,
		Capabilities:  capabilityStatuses(integration.Capabilities),
		Installed:     detected.Installed,
		BinaryPath:    detected.BinaryPath,
		Version:       detected.Version,
		DetectedPaths: detected.DetectedPaths,
		Issues:        detected.Issues,
	}
	check.Facts = facts

	if subscribersErr != nil {
		if !detected.Installed {
			check.Status = statusFail
			check.Code = "harness.not_installed"
			check.Detail = fmt.Sprintf("harness %q is not installed here: %s", integration.ID, strings.Join(detected.Issues, "; "))
			check.Suggestion = installSuggestion(integration)
			return check
		}
		check.Status = statusUnknown
		check.Code = "harness.wiring_unverified"
		check.Detail = fmt.Sprintf("harness %q is installed at %s, but the gateway's sessions could not be read (%s), so wiring is unverified",
			integration.ID, detected.BinaryPath, subscribersErr.kind)
		check.Suggestion = "rerun doctor once the gateway is reachable"
		return check
	}

	for _, sub := range subscribers {
		if sub.Kind != "session" || !strings.EqualFold(sub.Harness, integration.ID) {
			continue
		}
		if sub.Status == "ended" {
			facts.EndedSessions = append(facts.EndedSessions, sub.ID)
			continue
		}
		facts.ActiveSessions = append(facts.ActiveSessions, sub.ID)
	}
	sort.Strings(facts.ActiveSessions)
	sort.Strings(facts.EndedSessions)
	check.Facts = facts

	switch {
	case !detected.Installed:
		check.Status = statusFail
		check.Code = "harness.not_installed"
		check.Detail = fmt.Sprintf("harness %q is not installed here: %s", integration.ID, strings.Join(detected.Issues, "; "))
		check.Suggestion = installSuggestion(integration)
	case len(facts.ActiveSessions) == 0:
		check.Status = statusWarn
		check.Code = "harness.not_wired"
		check.Detail = fmt.Sprintf("harness %q is installed at %s but no active gateway session is registered for it (%d config path(s) detected, %d ended session(s))",
			integration.ID, detected.BinaryPath, len(detected.DetectedPaths), len(facts.EndedSessions))
		check.Suggestion = fmt.Sprintf("wire it with 'amg setup %s' (writes the host's own AMG entry) or 'amg connect --harness %s --session <real-session-id> --workspace <workspace> --url %s --output <config-path>' for a standalone config",
			integration.ID, integration.ID, redactUserinfo(opts.URL))
	case len(detected.Issues) > 0:
		check.Status = statusWarn
		check.Code = "harness.issues"
		check.Detail = fmt.Sprintf("harness %q is installed and wired, but detection reported: %s", integration.ID, strings.Join(detected.Issues, "; "))
		check.Suggestion = "resolve the reported detection issue, then rerun doctor"
	default:
		check.Status = statusOK
		check.Code = "harness.wired"
		version := detected.Version
		if version == "" {
			version = "version unknown"
		}
		check.Detail = fmt.Sprintf("harness %q is installed at %s (%s) with %d active session(s)",
			integration.ID, detected.BinaryPath, version, len(facts.ActiveSessions))
	}
	return check
}

func capabilityStatuses(c harness.Capabilities) map[string]string {
	return map[string]string{
		"register":            string(c.Register.Status),
		"notification_inject": string(c.NotificationInject.Status),
		"badge_prompt":        string(c.BadgePrompt.Status),
		"runtime_new_session": string(c.RuntimeNewSession.Status),
		"session_end_report":  string(c.SessionEndReport.Status),
	}
}

func installSuggestion(integration harness.Integration) string {
	if integration.Install.Supported && strings.TrimSpace(integration.Install.InstallCommand) != "" {
		return "install it with '" + integration.Install.InstallCommand + "'"
	}
	return "no automated install is registered for this harness: " + integration.Install.Instructions
}

type runtimeFacts struct {
	Registered []string          `json:"registered"`
	Online     []string          `json:"online"`
	Disabled   []string          `json:"disabled"`
	Errors     map[string]string `json:"errors,omitempty"`
}

// runtimeCheck reads the execution targets the runtime directory declares. An
// empty directory is an explicit not_configured state, never a failure: nothing
// is offline when nothing was installed.
func runtimeCheck(ctx context.Context, probe *gatewayProbe) DoctorCheck {
	check := DoctorCheck{ID: "runtime"}
	body, err := probe.get(ctx, "/api/v1/runtimes")
	if err != nil {
		if err.kind == probeMissing {
			check.Status = statusFail
			check.Code = "runtime.endpoint_missing"
			check.Detail = fmt.Sprintf("GET /api/v1/runtimes returned HTTP 404: %v", err.err)
			check.Suggestion = "upgrade the gateway binary so it exposes the runtime directory"
			return check
		}
		check.Status = statusUnknown
		check.Code = "runtime.unverified"
		check.Detail = fmt.Sprintf("runtime directory not read (%s): %v", err.kind, err.err)
		return check
	}
	var specs []model.RuntimeSpec
	if err := json.Unmarshal(body, &specs); err != nil {
		check.Status = statusUnknown
		check.Code = "runtime.unverified"
		check.Detail = fmt.Sprintf("runtime directory response was not valid JSON: %v", err)
		return check
	}
	facts := runtimeFacts{Registered: []string{}, Online: []string{}, Disabled: []string{}}
	for _, spec := range specs {
		facts.Registered = append(facts.Registered, spec.ID)
		if !spec.Enabled {
			facts.Disabled = append(facts.Disabled, spec.ID)
			continue
		}
		if spec.Online {
			facts.Online = append(facts.Online, spec.ID)
			continue
		}
		if facts.Errors == nil {
			facts.Errors = map[string]string{}
		}
		failure := spec.Error
		if failure == "" {
			failure = "reported offline by its own status probe"
		}
		facts.Errors[spec.ID] = failure
	}
	sort.Strings(facts.Registered)
	sort.Strings(facts.Online)
	sort.Strings(facts.Disabled)
	check.Facts = facts

	switch {
	case len(specs) == 0:
		check.Status = statusNotConfigured
		check.Code = "runtime.not_configured"
		check.Detail = "the runtime directory declares no execution targets, so new-session subscriptions cannot launch anywhere"
		check.Suggestion = "install a runtime plugin with 'amg plugin install <path>' (the plugin SDK is documented in docs/development/plugin-sdk.md)"
	case len(facts.Online) > 0:
		check.Status = statusOK
		check.Code = "runtime.online"
		check.Detail = fmt.Sprintf("%d of %d registered runtime(s) online: %s", len(facts.Online), len(facts.Registered), strings.Join(facts.Online, ", "))
	case len(facts.Disabled) == len(facts.Registered):
		check.Status = statusWarn
		check.Code = "runtime.disabled"
		check.Detail = fmt.Sprintf("every registered runtime is disabled: %s", strings.Join(facts.Disabled, ", "))
		check.Suggestion = "enable one with 'amg plugin enable <plugin-id>'"
	default:
		names := make([]string, 0, len(facts.Errors))
		for id := range facts.Errors {
			names = append(names, id)
		}
		sort.Strings(names)
		details := make([]string, 0, len(names))
		for _, id := range names {
			details = append(details, fmt.Sprintf("%s (%s)", id, facts.Errors[id]))
		}
		check.Status = statusFail
		check.Code = "runtime.offline"
		check.Detail = fmt.Sprintf("no enabled runtime is online: %s", strings.Join(details, ", "))
		check.Suggestion = "start the runtime host, or read the reported error for that runtime before retrying"
	}
	return check
}

type triggerFacts struct {
	WindowHours int      `json:"window_hours"`
	Failed      int      `json:"failed"`
	Unknown     int      `json:"unknown"`
	IDs         []string `json:"ids,omitempty"`
}

// triggerCheck reports recent trigger outcomes for the caller's own session. It
// never guesses a session: without an identity the outcome is unknown, because no
// existing read API exposes a gateway-wide trigger list.
func triggerCheck(ctx context.Context, opts doctorOptions, probe *gatewayProbe) DoctorCheck {
	check := DoctorCheck{ID: "triggers"}
	hours := int(triggerWindow / time.Hour)
	if opts.Session == "" {
		check.Status = statusUnknown
		check.Code = "triggers.no_identity"
		check.Detail = "no session identity, so recent trigger outcomes were not read"
		check.Suggestion = "pass --session ID or set AMG_SESSION_ID to read this session's triggers"
		return check
	}
	body, err := probe.get(ctx, "/api/v1/subscribers/"+url.PathEscape(opts.Session)+"/triggers")
	if err != nil {
		check.Status = statusUnknown
		check.Code = "triggers.unverified"
		check.Detail = fmt.Sprintf("triggers for session %q not read (%s): %v", opts.Session, err.kind, err.err)
		return check
	}
	var triggers []model.Trigger
	if err := json.Unmarshal(body, &triggers); err != nil {
		check.Status = statusUnknown
		check.Code = "triggers.unverified"
		check.Detail = fmt.Sprintf("trigger list was not valid JSON: %v", err)
		return check
	}
	facts := triggerFacts{WindowHours: hours}
	cutoff := time.Now().Add(-triggerWindow)
	for _, trigger := range triggers {
		if trigger.CreatedAt.Before(cutoff) {
			continue
		}
		switch trigger.Status {
		case core.TriggerStatusFailed:
			facts.Failed++
			facts.IDs = append(facts.IDs, trigger.ID)
		case core.TriggerStatusUnknown:
			facts.Unknown++
			facts.IDs = append(facts.IDs, trigger.ID)
		}
	}
	sort.Strings(facts.IDs)
	switch {
	case facts.Failed > 0:
		check.Status = statusFail
		check.Code = "triggers.failed"
		check.Detail = fmt.Sprintf("%d trigger(s) failed within %dh: %s", facts.Failed, hours, strings.Join(facts.IDs, ", "))
		check.Suggestion = "read each failed trigger's error and its subscription's runtime, then resend the event if delivery is still required"
	case facts.Unknown > 0:
		check.Status = statusWarn
		check.Code = "triggers.unknown"
		check.Detail = fmt.Sprintf("%d trigger(s) have an outcome no runtime could state within %dh: %s", facts.Unknown, hours, strings.Join(facts.IDs, ", "))
		check.Suggestion = "query each original runtime_request_id through the runtime's request_status; the gateway never retries an unknown launch"
	default:
		check.Status = statusOK
		check.Code = "triggers.ok"
		check.Detail = fmt.Sprintf("no failed or unknown trigger within %dh for session %q", hours, opts.Session)
	}
	check.Facts = facts
	return check
}

type storageFacts struct {
	Path  string `json:"path"`
	Bytes int64  `json:"bytes"`
	Files int    `json:"files"`
}

// storageCheck measures a local data directory only when the caller named it and
// the gateway URL is loopback. A path on the doctor machine is never presented as
// a remote gateway's storage, and an unmeasurable directory is unknown, not 0.
func storageCheck(opts doctorOptions) DoctorCheck {
	check := DoctorCheck{ID: "storage"}
	if opts.DataDir == "" {
		check.Status = statusUnknown
		check.Code = "storage.not_specified"
		check.Detail = "no --data-dir given, so local storage usage was not measured"
		check.Suggestion = "pass --data-dir PATH (a local 'amg serve' defaults to .amg/data)"
		return check
	}
	if !isLoopbackURL(opts.URL) {
		check.Status = statusUnknown
		check.Code = "storage.remote_gateway"
		check.Detail = fmt.Sprintf("gateway %s is not loopback, so the local path %s is not necessarily its storage", redactUserinfo(opts.URL), opts.DataDir)
		check.Suggestion = "run doctor on the gateway host with its --data-dir, or measure that host's disk there"
		return check
	}
	info, err := os.Stat(opts.DataDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			check.Status = statusNotConfigured
			check.Code = "storage.absent"
			check.Detail = fmt.Sprintf("no data directory exists at %s", opts.DataDir)
			check.Suggestion = "start the gateway with this --data-dir, or correct the path"
			return check
		}
		check.Status = statusUnknown
		check.Code = "storage.unreadable"
		check.Detail = fmt.Sprintf("cannot stat %s: %v", opts.DataDir, err)
		check.Suggestion = "check the path and its permissions"
		return check
	}
	if !info.IsDir() {
		check.Status = statusFail
		check.Code = "storage.not_a_directory"
		check.Detail = fmt.Sprintf("%s is not a directory", opts.DataDir)
		check.Suggestion = "point --data-dir at the gateway's state directory"
		return check
	}
	var totalBytes int64
	var totalFiles int
	walkErr := filepath.WalkDir(opts.DataDir, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		totalFiles++
		totalBytes += info.Size()
		return nil
	})
	if walkErr != nil {
		check.Status = statusUnknown
		check.Code = "storage.unreadable"
		check.Detail = fmt.Sprintf("cannot measure %s: %v", opts.DataDir, walkErr)
		check.Suggestion = "check the directory's permissions"
		return check
	}
	facts := storageFacts{Path: opts.DataDir, Bytes: totalBytes, Files: totalFiles}
	check.Facts = facts
	if facts.Bytes >= storageWarnBytes {
		check.Status = statusWarn
		check.Code = "storage.large"
		check.Detail = fmt.Sprintf("%s holds %d file(s) totalling %d bytes, above the %d-byte review threshold", facts.Path, facts.Files, facts.Bytes, storageWarnBytes)
		check.Suggestion = "review the gateway's --retention window and prune expired state before the disk fills"
		return check
	}
	check.Status = statusOK
	check.Code = "storage.ok"
	check.Detail = fmt.Sprintf("%s holds %d file(s) totalling %d bytes", facts.Path, facts.Files, facts.Bytes)
	return check
}

// urlTextPattern finds each URL a report may quote, up to the whitespace or quote
// that ends it. The userinfo span inside a match is decided by url.Parse, not by
// the first '@', so a password that itself contains '@' cannot leave a tail behind.
var urlTextPattern = regexp.MustCompile(`[A-Za-z][A-Za-z0-9+.\-]*://[^\s"']+`)

// redactUserinfo removes the whole userinfo of every URL in text, including a
// malformed URL that url.Parse rejects. Transport errors and the configured --url
// both pass through it: neither may carry a credential into stdout.
func redactUserinfo(text string) string {
	return urlTextPattern.ReplaceAllStringFunc(text, redactURLUserinfo)
}

// redactURLUserinfo drops everything before the last '@' of the authority, which
// is the boundary url.Parse itself uses to split userinfo from host. A candidate
// that will not parse has no proven credential boundary, so it is masked whole
// instead of echoing its raw input.
func redactURLUserinfo(candidate string) string {
	parsed, err := url.Parse(candidate)
	if err != nil {
		return "[redacted-url]"
	}
	if parsed.User == nil {
		return candidate
	}
	schemeEnd := strings.Index(candidate, "://") + 3
	authority := candidate[schemeEnd:]
	if end := strings.IndexAny(authority, "/?#"); end >= 0 {
		authority = authority[:end]
	}
	at := strings.LastIndex(authority, "@")
	if at < 0 {
		return "[redacted-url]"
	}
	return candidate[:schemeEnd] + candidate[schemeEnd+at+1:]
}

func isLoopbackURL(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil {
		return false
	}
	host := u.Hostname()
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func clientBindingCheck() DoctorCheck {
	check := DoctorCheck{ID: "client.binding"}
	path := clientconfig.Path("")
	cfg, err := clientconfig.Load(path)
	if err != nil {
		check.Status = statusFail
		check.Code = "client.binding_invalid"
		check.Detail = err.Error()
		check.Suggestion = fmt.Sprintf("repair or remove %s, then run 'amg connect URL'", path)
		return check
	}
	if cfg == nil {
		check.Status = statusNotConfigured
		check.Code = "client.binding_missing"
		check.Detail = fmt.Sprintf("no client binding at %s; the loopback default or AMG_URL is in use", path)
		check.Suggestion = "run 'amg connect URL' to persist the gateway address"
		return check
	}
	check.Status = statusOK
	check.Code = "client.binding_present"
	check.Detail = fmt.Sprintf("client binding %s points at %s", path, cfg.GatewayURL)
	check.Facts = map[string]any{
		"path":        path,
		"url":         cfg.GatewayURL,
		"token_file":  cfg.TokenFile,
		"verified_at": cfg.VerifiedAt,
		"gateway":     cfg.Gateway,
	}
	return check
}

func credentialCheck(opts doctorOptions) DoctorCheck {
	check := DoctorCheck{ID: "client.credential"}
	if strings.TrimSpace(opts.TokenFile) == "" {
		if isLoopbackURL(opts.URL) {
			check.Status = statusNotConfigured
			check.Code = "client.credential_none"
			check.Detail = "no token file is configured for a loopback gateway"
			return check
		}
		check.Status = statusWarn
		check.Code = "client.credential_missing"
		check.Detail = "a non-loopback gateway has no configured token file"
		check.Suggestion = "use --token-file or 'amg connect URL --token-file PATH' if this gateway requires a bearer"
		return check
	}
	info, err := os.Stat(opts.TokenFile)
	if err != nil {
		check.Status = statusFail
		check.Code = "client.credential_unreadable"
		check.Detail = fmt.Sprintf("token file %s cannot be read: %v", opts.TokenFile, err)
		check.Suggestion = "verify the token file path and permissions"
		return check
	}
	if info.IsDir() {
		check.Status = statusFail
		check.Code = "client.credential_not_file"
		check.Detail = fmt.Sprintf("token path %s is a directory", opts.TokenFile)
		return check
	}
	if info.Mode().Perm()&0o077 != 0 {
		check.Status = statusWarn
		check.Code = "client.credential_permissions"
		check.Detail = fmt.Sprintf("token file %s is mode %04o; group or other permissions are set", opts.TokenFile, info.Mode().Perm())
		check.Suggestion = "chmod 600 the token file"
		return check
	}
	check.Status = statusOK
	check.Code = "client.credential_ready"
	check.Detail = fmt.Sprintf("token file %s is readable and private", opts.TokenFile)
	check.Facts = map[string]any{"token_file": opts.TokenFile, "mode": fmt.Sprintf("%04o", info.Mode().Perm())}
	return check
}
