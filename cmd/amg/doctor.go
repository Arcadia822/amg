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
	"github.com/arcadia/amg/internal/harness/setup"
	"github.com/arcadia/amg/internal/plugin"
	"github.com/arcadia/amg/pkg/model"
)

// DoctorReport is the stable machine document `amg doctor --json` prints. Checks
// are ordered by dependency layer and id, so a consumer can diff two runs.
type DoctorReport struct {
	Schema      string          `json:"schema"`
	GeneratedAt time.Time       `json:"generated_at"`
	Gateway     GatewaySnapshot `json:"gateway"`
	OnlyLayers  []string        `json:"only_layers,omitempty"`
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
// what to run or decide next. Layer, TargetResource, Summary, and NextAction
// support the 6-layer diagnosis view while keeping all legacy fields intact.
type DoctorCheck struct {
	ID             string `json:"id"`
	Layer          string `json:"layer"`
	Status         string `json:"status"`
	Code           string `json:"code"`
	TargetResource string `json:"target_resource,omitempty"`
	Summary        string `json:"summary"`
	Detail         string `json:"detail"`
	NextAction     string `json:"next_action,omitempty"`
	Suggestion     string `json:"suggestion"`
	Facts          any    `json:"facts,omitempty"`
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

// Dependency-ordered diagnosis layers.
const (
	layerConfig   = "config"
	layerStorage  = "storage"
	layerHarness  = "harness"
	layerRunners  = "runners"
	layerChannels = "channels"
	layerDelivery = "delivery"
)

var doctorLayerOrder = []string{
	layerConfig,
	layerStorage,
	layerHarness,
	layerRunners,
	layerChannels,
	layerDelivery,
}

var doctorLayerTitles = map[string]string{
	layerConfig:   "Config & Gateway",
	layerStorage:  "Core Storage & Vault",
	layerHarness:  "Harness & Wake",
	layerRunners:  "Runners & Launches",
	layerChannels: "Channels",
	layerDelivery: "Delivery & Task Health",
}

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
	// checkpointLagWarnSeqs flags significant JetStream projection lag.
	checkpointLagWarnSeqs = uint64(1000)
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

// diagnosticsSummary matches GET /api/v1/diagnostics/summary (Track 2B).
// Pointer sections ensure absent fields on older/partial responses are treated
// as unknown rather than fabricated zeros.
type diagnosticsSummary struct {
	Vault       *diagVault       `json:"vault,omitempty"`
	MailHolds   *diagMailHolds   `json:"mail_holds,omitempty"`
	Tasks       *diagTasks       `json:"tasks,omitempty"`
	Triggers24h *diagTriggers24h `json:"triggers_24h,omitempty"`
	Storage     *diagStorage     `json:"storage,omitempty"`
	Unread      *diagUnread      `json:"unread,omitempty"`
}

type diagVault struct {
	State string `json:"state"`
	Error string `json:"error,omitempty"`
}

type diagMailHolds struct {
	HeldTotal int            `json:"held_total"`
	ByOwner   map[string]int `json:"by_owner,omitempty"`
}

type diagTasks struct {
	Active         int `json:"active"`
	Preparing      int `json:"preparing"`
	Orphaned24h    int `json:"orphaned_24h"`
	PendingEffects int `json:"pending_effects"`
	UnknownEffects int `json:"unknown_effects"`
}

type diagTriggers24h struct {
	Failed  int      `json:"failed"`
	Unknown int      `json:"unknown"`
	IDs     []string `json:"ids,omitempty"`
}

type diagStorage struct {
	SQLiteOK      bool   `json:"sqlite_ok"`
	JetStreamOK   bool   `json:"jetstream_ok"`
	StreamMsgs    int64  `json:"stream_msgs"`
	StreamBytes   int64  `json:"stream_bytes"`
	CheckpointSeq uint64 `json:"checkpoint_seq"`
	LastSeq       uint64 `json:"last_seq"`
}

type diagUnread struct {
	Total int `json:"total"`
}

type doctorOptions struct {
	URL     string
	Session string
	Harness string
	Config   string
	DataDir  string
	StateDir string
	Only     []string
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

func parseOnlyLayers(raw string) ([]string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	valid := make(map[string]bool, len(doctorLayerOrder))
	for _, layer := range doctorLayerOrder {
		valid[layer] = true
	}
	seen := make(map[string]bool)
	var out []string
	for _, part := range strings.Split(raw, ",") {
		layer := strings.ToLower(strings.TrimSpace(part))
		if layer == "" || !valid[layer] {
			return nil, fmt.Errorf("unknown --only layer %q (valid: %s)", strings.TrimSpace(part), strings.Join(doctorLayerOrder, ", "))
		}
		if !seen[layer] {
			seen[layer] = true
			out = append(out, layer)
		}
	}
	return out, nil
}

func runDoctor(args []string) error {
	f := flag.NewFlagSet("doctor", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	jsonOut := f.Bool("json", false, "Emit the diagnosis as stable JSON on stdout")
	only := f.String("only", "", "Run only selected layer(s), comma-separated: config,storage,harness,runners,channels,delivery")
	url := f.String("url", os.Getenv("AMG_URL"), "Gateway URL")
	session := f.String("session", os.Getenv("AMG_SESSION_ID"), "Harness Session ID used for the trigger and harness checks")
	harnessID := f.String("harness", os.Getenv("AMG_HARNESS"), "Harness ID to diagnose (defaults to the registered session's harness)")
	config := f.String("config", "", "Serve configuration file to validate read-only")
	dataDir := f.String("data-dir", "", "Local gateway data directory to measure; measured only when given")
	tokenFile := f.String("token-file", "", "Path to private bearer token file (default: AMG_TOKEN_FILE, or the binding for this gateway)")
	timeout := f.Duration("timeout", 5*time.Second, "Per-request and probe timeout")
	f.Usage = func() {
		fmt.Fprintln(f.Output(), "Usage: amg doctor [--json] [--only LAYER[,LAYER...]] [--url URL] [--session ID] [--harness ID] [--config FILE] [--data-dir PATH] [--token-file PATH] [--timeout 5s]")
		f.PrintDefaults()
		fmt.Fprintln(f.Output(), "\nLayers:\n  config, storage, harness, runners, channels, delivery")
		fmt.Fprintln(f.Output(), "\nExamples:\n  amg doctor\n  amg doctor --only channels,delivery\n  amg doctor --json --session <host-session-id> --harness omp")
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
	onlyLayers, err := parseOnlyLayers(*only)
	if err != nil {
		return err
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
		Only:      onlyLayers,
		Token:     token,
		TokenFile: path,
		Timeout:   *timeout,
	}
	report, code := doctor(context.Background(), opts)
	if *jsonOut {
		data, err := json.MarshalIndent(report, "", "  ")
		if err != nil {
			return fmt.Errorf("failed to encode doctor report: %w", err)
		}
		fmt.Println(string(data))
	} else {
		fmt.Print(formatDoctorHuman(report))
	}
	if code != 0 {
		return exitCodeError{Code: code}
	}
	return nil
}

func doctor(ctx context.Context, opts doctorOptions) (DoctorReport, int) {
	opts = withDoctorDefaults(opts)
	selected := make(map[string]bool, len(doctorLayerOrder))
	if len(opts.Only) == 0 {
		for _, layer := range doctorLayerOrder {
			selected[layer] = true
		}
	} else {
		for _, layer := range opts.Only {
			selected[layer] = true
		}
	}

	probe := newGatewayProbe(opts)
	hello, helloErr := probeHello(ctx, probe)
	snapshot := gatewaySnapshot(opts.URL, hello, helloErr)

	var subscribers []model.Subscriber
	var subscribersErr *probeError
	if selected[layerHarness] {
		subscribers, subscribersErr = probeSubscribers(ctx, probe)
	}

	var diag diagnosticsSummary
	var diagErr *probeError
	needDiag := selected[layerStorage] || selected[layerRunners] || selected[layerDelivery]
	if needDiag {
		diag, diagErr = probeDiagnosticsSummary(ctx, probe)
	}

	var checks []DoctorCheck
	add := func(c DoctorCheck) {
		c = finalizeDoctorCheck(c)
		checks = append(checks, c)
	}

	if selected[layerConfig] {
		add(clientBindingCheck())
		add(credentialCheck(opts))
		add(gatewayCheck(snapshot, helloErr))
		add(protocolCheck(hello, helloErr))
		add(modeCheck(hello, helloErr))
		add(configCheck(opts.Config))
	}
	if selected[layerStorage] {
		add(storageCheckWithDiag(opts, diag, diagErr))
		add(vaultCheck(diag, diagErr))
	}
	if selected[layerHarness] {
		add(harnessCheck(ctx, opts, subscribers, subscribersErr))
		if pluginCheck, emit := harnessPluginsCheck(opts); emit {
			add(pluginCheck)
		}
	}
	if selected[layerRunners] {
		add(runtimeCheckWithDiag(ctx, probe, diag, diagErr))
	}
	if selected[layerChannels] {
		add(channelsCheck(ctx, probe))
	}
	if selected[layerDelivery] {
		add(triggerCheckWithDiag(ctx, opts, probe, diag, diagErr))
		add(mailHoldsCheck(diag, diagErr))
		add(tasksCheck(diag, diagErr))
	}

	var onlyOut []string
	if len(opts.Only) > 0 {
		for _, layer := range doctorLayerOrder {
			if selected[layer] {
				onlyOut = append(onlyOut, layer)
			}
		}
	}

	report := DoctorReport{
		Schema:      doctorSchema,
		GeneratedAt: time.Now().UTC(),
		Gateway:     snapshot,
		OnlyLayers:  onlyOut,
		Checks:      checks,
	}
	report.Summary = summarize(report.Checks)
	if report.Summary.Fail > 0 {
		return report, doctorExitFail
	}
	return report, 0
}

func finalizeDoctorCheck(c DoctorCheck) DoctorCheck {
	if c.Layer == "" {
		c.Layer = layerForCheckID(c.ID)
	}
	if c.Summary == "" {
		c.Summary = checkSummaryText(c)
	}
	if c.NextAction == "" && (c.Status == statusWarn || c.Status == statusFail) && c.Suggestion != "" {
		c.NextAction = c.Suggestion
	}
	return c
}

func layerForCheckID(id string) string {
	switch id {
	case "client.binding", "client.credential", "gateway", "protocol", "mode", "config":
		return layerConfig
	case "storage", "vault":
		return layerStorage
	case "harness", "harness.plugins":
		return layerHarness
	case "runtime":
		return layerRunners
	case "channels":
		return layerChannels
	case "triggers", "mail_holds", "tasks":
		return layerDelivery
	default:
		return layerConfig
	}
}

func checkSummaryText(c DoctorCheck) string {
	switch c.Code {
	case "client.binding_present":
		return "client binding valid"
	case "client.binding_missing":
		return "no persisted client binding"
	case "client.binding_invalid":
		return "client binding invalid"
	case "client.credential_ready":
		return "token file readable and private"
	case "client.credential_none":
		return "no token file (loopback)"
	case "client.credential_missing":
		return "no token file for non-loopback gateway"
	case "client.credential_unreadable":
		return "token file unreadable"
	case "client.credential_not_file":
		return "token path is a directory"
	case "client.credential_permissions":
		return "token file permissions too broad"
	case "gateway.ok":
		return "gateway reachable"
	case "gateway.identity_unexpected":
		return "unexpected service answered"
	case "gateway.unreachable":
		return "gateway unreachable"
	case "gateway.timeout":
		return "gateway probe timed out"
	case "gateway.permission":
		return "gateway rejected credentials"
	case "gateway.hello_missing":
		return "hello endpoint missing (HTTP 404)"
	case "gateway.http_error":
		return "gateway returned HTTP error"
	case "gateway.invalid_response":
		return "invalid hello response"
	case "gateway.probe_failed":
		return "gateway probe failed"
	case "gateway.protocol_ok":
		return "protocol version matches"
	case "gateway.protocol_missing":
		return "gateway protocol missing"
	case "gateway.protocol_unsupported":
		return "protocol version mismatch"
	case "gateway.protocol_unverified":
		return "protocol unverified"
	case "gateway.mode_ok":
		return "deployment mode valid"
	case "gateway.mode_unknown":
		return "unknown deployment mode"
	case "gateway.mode_unverified":
		return "deployment mode unverified"
	case "config.not_specified":
		return "no --config specified"
	case "config.valid":
		return "serve configuration valid"
	case "config.unreadable":
		return "serve configuration unreadable"
	case "config.invalid":
		return "serve configuration invalid"
	case "config.plugin_missing":
		return "plugin path missing in config"
	case "storage.ok":
		return "local data directory healthy"
	case "storage.gateway_ok":
		return "gateway storage healthy"
	case "storage.gateway_unhealthy":
		return "gateway storage unhealthy"
	case "storage.checkpoint_lag":
		return "JetStream checkpoint lagging"
	case "storage.large":
		return "local data directory exceeds threshold"
	case "storage.absent":
		return "local data directory absent"
	case "storage.not_a_directory":
		return "data-dir is not a directory"
	case "storage.unreadable":
		return "local data directory unreadable"
	case "storage.not_specified":
		return "no --data-dir specified"
	case "storage.remote_gateway":
		return "remote gateway (local path skipped)"
	case "vault.ready":
		return "vault ready"
	case "vault.sealed":
		return "vault sealed"
	case "vault.closed":
		return "vault closed"
	case "vault.unknown":
		return "vault state unknown"
	case "vault.unverified":
		return "vault status unverified"
	case "harness.not_selected":
		return "no harness selected"
	case "harness.unknown_id":
		return "unknown harness id"
	case "harness.not_installed":
		return "harness not installed"
	case "harness.not_wired":
		return "harness installed, no active session"
	case "harness.issues":
		return "harness detection reported issues"
	case "harness.wired":
		return "harness installed and wired"
	case "harness.wiring_unverified":
		return "harness wiring unverified"
	case "harness.plugins_ok":
		return "installed harness plugin(s) up to date"
	case "harness.plugin_drift":
		return "installed harness plugin(s) drifted"
	case "harness.plugins_unverified":
		return "harness plugin drift unverified"
	case "runtime.not_configured":
		return "no runtimes registered"
	case "runtime.online":
		return "runtime(s) online"
	case "runtime.unknown_launches":
		return "runtime online, unknown launch(es) in 24h"
	case "runtime.disabled":
		return "all runtimes disabled"
	case "runtime.offline":
		return "no enabled runtime online"
	case "runtime.unverified":
		return "runtime directory unverified"
	case "runtime.endpoint_missing":
		return "runtime endpoint missing (HTTP 404)"
	case "channels.not_configured":
		return "no bot channels declared"
	case "channels.no_resources":
		return "channel supported, no resources"
	case "channels.unbound":
		return "channel resources unbound"
	case "channels.partially_bound":
		return "some channel resources unbound"
	case "channels.bound_unverified":
		return "bound channel(s) unverified"
	case "channels.verified":
		return "channel(s) bound and verified"
	case "channels.endpoint_missing":
		return "channels endpoint missing (HTTP 404)"
	case "channels.unverified":
		return "channels status unverified"
	case "triggers.ok":
		return "no failed or unknown triggers in 24h"
	case "triggers.failed":
		return "failed trigger(s) in 24h"
	case "triggers.unknown":
		return "unknown trigger outcome(s) in 24h"
	case "triggers.no_identity":
		return "no session identity for triggers"
	case "triggers.unverified":
		return "triggers unverified"
	case "mail_holds.clear":
		return "no held mail"
	case "mail_holds.held":
		return "held mail awaiting owner session"
	case "mail_holds.unverified":
		return "mail holds unverified"
	case "tasks.ok":
		return "tasks healthy"
	case "tasks.attention":
		return "tasks need attention"
	case "tasks.unknown_effects":
		return "task(s) have unknown effects"
	case "tasks.unverified":
		return "tasks status unverified"
	default:
		if c.Detail != "" {
			return c.Detail
		}
		return c.Code
	}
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

func probeChannels(ctx context.Context, probe *gatewayProbe) ([]model.BotChannel, *probeError) {
	body, err := probe.get(ctx, "/api/v1/channels")
	if err != nil {
		return nil, err
	}
	var channels []model.BotChannel
	if err := json.Unmarshal(body, &channels); err != nil {
		return nil, &probeError{kind: probeInvalid, err: err}
	}
	return channels, nil
}

func probeDiagnosticsSummary(ctx context.Context, probe *gatewayProbe) (diagnosticsSummary, *probeError) {
	body, err := probe.get(ctx, "/api/v1/diagnostics/summary")
	if err != nil {
		return diagnosticsSummary{}, err
	}
	var summary diagnosticsSummary
	if err := json.Unmarshal(body, &summary); err != nil {
		return diagnosticsSummary{}, &probeError{kind: probeInvalid, err: err}
	}
	return summary, nil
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
			Layer:  layerConfig,
			Status: statusWarn,
			Code:   "gateway.identity_unexpected",
			Detail: fmt.Sprintf("GET /api/v1/hello answered as %q (version %q) instead of an AMG gateway", g.Name, g.Version),
			Suggestion: "verify --url points at the AMG gateway, or start one with " +
				"'amg serve --data-dir <path> --listen 127.0.0.1:17890'",
		}
	case err == nil:
		return DoctorCheck{
			ID:             "gateway",
			Layer:          layerConfig,
			Status:         statusOK,
			Code:           "gateway.ok",
			TargetResource: g.URL,
			Detail:         fmt.Sprintf("the AMG gateway at %s answered (version %q, protocol %q, mode %q)", g.URL, g.Version, g.Protocol, g.Mode),
			Suggestion:     "",
		}
	case err.kind == probeUnreachable:
		return DoctorCheck{
			ID:             "gateway",
			Layer:          layerConfig,
			Status:         statusFail,
			Code:           "gateway.unreachable",
			TargetResource: g.URL,
			Detail:         fmt.Sprintf("no HTTP service answered at %s: %v", g.URL, err.err),
			Suggestion:     "start the gateway with 'amg serve --data-dir <path> --listen 127.0.0.1:17890', or correct --url",
		}
	case err.kind == probeTimeout:
		return DoctorCheck{
			ID:             "gateway",
			Layer:          layerConfig,
			Status:         statusFail,
			Code:           "gateway.timeout",
			TargetResource: g.URL,
			Detail:         fmt.Sprintf("the gateway at %s did not answer within the probe deadline: %v", g.URL, err.err),
			Suggestion:     "check gateway load, then retry with a larger --timeout",
		}
	case err.kind == probePermission:
		return DoctorCheck{
			ID:             "gateway",
			Layer:          layerConfig,
			Status:         statusFail,
			Code:           "gateway.permission",
			TargetResource: g.URL,
			Detail:         fmt.Sprintf("the gateway rejected the hello read: %s", err.Error()),
			Suggestion:     "supply the credential the gateway expects with --token-file, or reach it over the trusted network boundary",
		}
	case err.kind == probeMissing:
		return DoctorCheck{
			ID:             "gateway",
			Layer:          layerConfig,
			Status:         statusFail,
			Code:           "gateway.hello_missing",
			TargetResource: g.URL,
			Detail:         fmt.Sprintf("GET /api/v1/hello returned HTTP 404 at %s: %v", g.URL, err.err),
			Suggestion: "the endpoint was added with the FAC-18 hello probe: upgrade the gateway binary, " +
				"or check that --url is not another HTTP service",
		}
	case err.kind == probeHTTP:
		return DoctorCheck{
			ID:             "gateway",
			Layer:          layerConfig,
			Status:         statusFail,
			Code:           "gateway.http_error",
			TargetResource: g.URL,
			Detail:         fmt.Sprintf("GET /api/v1/hello failed: %s", err.Error()),
			Suggestion:     "read the gateway log for this request before retrying",
		}
	case err.kind == probeInvalid:
		return DoctorCheck{
			ID:             "gateway",
			Layer:          layerConfig,
			Status:         statusFail,
			Code:           "gateway.invalid_response",
			TargetResource: g.URL,
			Detail:         fmt.Sprintf("the hello response was not AMG hello JSON: %v", err.err),
			Suggestion:     "verify --url points at an AMG gateway",
		}
	default:
		return DoctorCheck{
			ID:             "gateway",
			Layer:          layerConfig,
			Status:         statusFail,
			Code:           "gateway.probe_failed",
			TargetResource: g.URL,
			Detail:         err.Error(),
			Suggestion:     "retry; if it persists, report the gateway log for this request",
		}
	}
}

func protocolCheck(hello api.HelloResponse, err *probeError) DoctorCheck {
	supported := strconv.Itoa(plugin.SupportedProtocolVersion)
	check := DoctorCheck{ID: "protocol", Layer: layerConfig}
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
	check := DoctorCheck{ID: "mode", Layer: layerConfig}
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
	check := DoctorCheck{ID: "config", Layer: layerConfig, TargetResource: path}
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
	ID                string            `json:"id"`
	AccessMode        string            `json:"access_mode,omitempty"`
	Capabilities      map[string]string `json:"capabilities,omitempty"`
	Installed         bool              `json:"installed"`
	BinaryPath        string            `json:"binary_path,omitempty"`
	Version           string            `json:"version,omitempty"`
	DetectedPaths     []string          `json:"detected_paths,omitempty"`
	Issues            []string          `json:"issues,omitempty"`
	ActiveSessions    []string          `json:"active_sessions,omitempty"`
	EndedSessions     []string          `json:"ended_sessions,omitempty"`
	SessionStatus     string            `json:"session_status,omitempty"`
	EndpointConnected *bool             `json:"endpoint_connected,omitempty"`
	WakeReady         *bool             `json:"wake_ready,omitempty"`
}

// harnessCheck joins the two authorities doctor may cite for one harness: the
// registry's declared access mode, capabilities and detection facts, and what the
// gateway itself has registered. A binary on PATH is not a wired harness, and the
// check says so instead of reporting a false success.
func harnessCheck(ctx context.Context, opts doctorOptions, subscribers []model.Subscriber, subscribersErr *probeError) DoctorCheck {
	check := DoctorCheck{ID: "harness", Layer: layerHarness}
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
	check.TargetResource = id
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
		if opts.Session != "" && sub.ID == opts.Session && sub.Kind == "session" {
			connected := sub.Connected
			wakeReady := sub.Connected && sub.Status != "ended"
			facts.SessionStatus = sub.Status
			facts.EndpointConnected = &connected
			facts.WakeReady = &wakeReady
		}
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
		endpointNote := ""
		if facts.EndpointConnected != nil {
			if *facts.EndpointConnected {
				endpointNote = fmt.Sprintf("; session %s endpoint live", opts.Session)
			} else {
				endpointNote = fmt.Sprintf("; session %s endpoint offline", opts.Session)
			}
		}
		check.Detail = fmt.Sprintf("harness %q is installed at %s (%s) with %d active session(s)%s",
			integration.ID, detected.BinaryPath, version, len(facts.ActiveSessions), endpointNote)
	}
	return check
}

type harnessPluginDriftFact struct {
	Harness          string `json:"harness"`
	InstalledVersion string `json:"installed_version,omitempty"`
	CurrentVersion   string `json:"current_version"`
	NeedsUpgrade     bool   `json:"needs_upgrade"`
	Reason           string `json:"reason,omitempty"`
}

func harnessPluginsCheck(opts doctorOptions) (DoctorCheck, bool) {
	stateDir := setupStateDir(opts.StateDir)
	installed, err := setup.ListInstalledRecords(stateDir)
	if err != nil {
		return DoctorCheck{
			ID:     "harness.plugins",
			Layer:  layerHarness,
			Status: statusUnknown,
			Code:   "harness.plugins_unverified",
			Detail: fmt.Sprintf("could not inspect setup records in %s: %v", stateDir, err),
		}, true
	}
	if len(installed) == 0 {
		return DoctorCheck{}, false
	}

	var drifted []string
	var reasons []string
	facts := make([]harnessPluginDriftFact, 0, len(installed))
	for _, id := range installed {
		integ, ok := harness.Get(id)
		if !ok {
			continue
		}
		drift, derr := setup.InspectDrift(integ, setup.Options{
			StateDir:   stateDir,
			GatewayURL: opts.URL,
		})
		if derr != nil {
			return DoctorCheck{
				ID:             "harness.plugins",
				Layer:          layerHarness,
				Status:         statusUnknown,
				Code:           "harness.plugins_unverified",
				TargetResource: id,
				Detail:         fmt.Sprintf("could not inspect drift for %s: %v", id, derr),
			}, true
		}
		facts = append(facts, harnessPluginDriftFact{
			Harness:          id,
			InstalledVersion: drift.InstalledVersion,
			CurrentVersion:   drift.CurrentVersion,
			NeedsUpgrade:     drift.NeedsUpgrade,
			Reason:           drift.Reason,
		})
		if drift.NeedsUpgrade {
			drifted = append(drifted, id)
			reasons = append(reasons, fmt.Sprintf("%s (%s)", id, drift.Reason))
		}
	}
	if len(facts) == 0 {
		return DoctorCheck{}, false
	}
	if len(drifted) > 0 {
		next := fmt.Sprintf("amg setup %s --upgrade", drifted[0])
		target := drifted[0]
		if len(drifted) > 1 {
			next = "amg setup --all --upgrade"
			target = strings.Join(drifted, ",")
		}
		return DoctorCheck{
			ID:             "harness.plugins",
			Layer:          layerHarness,
			Status:         statusWarn,
			Code:           "harness.plugin_drift",
			TargetResource: target,
			Detail:         fmt.Sprintf("%d/%d installed harness plugin(s) have drift: %s", len(drifted), len(facts), strings.Join(reasons, ", ")),
			NextAction:     next,
			Suggestion:     next,
			Facts:          facts,
		}, true
	}
	return DoctorCheck{
		ID:     "harness.plugins",
		Layer:  layerHarness,
		Status: statusOK,
		Code:   "harness.plugins_ok",
		Detail: fmt.Sprintf("all %d installed harness plugin(s) match the current version and artifact digest", len(facts)),
		Facts:  facts,
	}, true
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
	Registered            []string          `json:"registered"`
	Online                []string          `json:"online"`
	Disabled              []string          `json:"disabled"`
	Errors                map[string]string `json:"errors,omitempty"`
	RecentUnknownLaunches *int              `json:"recent_unknown_launches,omitempty"`
}

// runtimeCheck reads the execution targets the runtime directory declares. An
// empty directory is an explicit not_configured state, never a failure: nothing
// is offline when nothing was installed.
func runtimeCheck(ctx context.Context, probe *gatewayProbe) DoctorCheck {
	return runtimeCheckWithDiag(ctx, probe, diagnosticsSummary{}, &probeError{kind: probeMissing})
}

func runtimeCheckWithDiag(ctx context.Context, probe *gatewayProbe, diag diagnosticsSummary, diagErr *probeError) DoctorCheck {
	check := DoctorCheck{ID: "runtime", Layer: layerRunners}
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

	unknownLaunches := 0
	if diagErr == nil && diag.Triggers24h != nil {
		u := diag.Triggers24h.Unknown
		facts.RecentUnknownLaunches = &u
		unknownLaunches = u
	}
	check.Facts = facts

	switch {
	case len(specs) == 0:
		check.Status = statusNotConfigured
		check.Code = "runtime.not_configured"
		check.Detail = "the runtime directory declares no execution targets, so new-session subscriptions cannot launch anywhere"
		check.Suggestion = "install a runtime plugin with 'amg plugin install <path>' (the plugin SDK is documented in docs/development/plugin-sdk.md)"
	case len(facts.Online) > 0:
		if unknownLaunches > 0 {
			check.Status = statusWarn
			check.Code = "runtime.unknown_launches"
			check.TargetResource = strings.Join(facts.Online, ",")
			check.Detail = fmt.Sprintf("%d of %d registered runtime(s) online (%s), but %d launch request(s) had unknown outcomes within 24h",
				len(facts.Online), len(facts.Registered), strings.Join(facts.Online, ", "), unknownLaunches)
			check.Suggestion = "inspect unknown launch trigger IDs with 'amg trace <id>' and check the runtime's request_status; the gateway never retries an unknown launch"
			return check
		}
		check.Status = statusOK
		check.Code = "runtime.online"
		check.TargetResource = strings.Join(facts.Online, ",")
		check.Detail = fmt.Sprintf("%d of %d registered runtime(s) online: %s", len(facts.Online), len(facts.Registered), strings.Join(facts.Online, ", "))
	case len(facts.Disabled) == len(facts.Registered):
		check.Status = statusWarn
		check.Code = "runtime.disabled"
		check.TargetResource = strings.Join(facts.Disabled, ",")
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
		check.TargetResource = strings.Join(names, ",")
		check.Detail = fmt.Sprintf("no enabled runtime is online: %s", strings.Join(details, ", "))
		check.Suggestion = "start the runtime with 'amg runner --config <file>', or read the reported error for that runtime before retrying"
	}
	return check
}

type channelsFacts struct {
	AppsSupported   int      `json:"apps_supported"`
	Resources       int      `json:"resources"`
	Bound           int      `json:"bound"`
	Verified        int      `json:"verified"`
	Unbound         []string `json:"unbound,omitempty"`
	BoundUnverified []string `json:"bound_unverified,omitempty"`
}

func channelsCheck(ctx context.Context, probe *gatewayProbe) DoctorCheck {
	check := DoctorCheck{ID: "channels", Layer: layerChannels}
	channels, err := probeChannels(ctx, probe)
	if err != nil {
		if err.kind == probeMissing {
			check.Status = statusUnknown
			check.Code = "channels.endpoint_missing"
			check.Detail = fmt.Sprintf("GET /api/v1/channels returned HTTP 404: %v", err.err)
			check.Suggestion = "upgrade the gateway binary so it exposes GET /api/v1/channels"
			return check
		}
		check.Status = statusUnknown
		check.Code = "channels.unverified"
		check.Detail = fmt.Sprintf("channels could not be read (%s): %v", err.kind, err.err)
		return check
	}
	var facts channelsFacts
	var firstUnboundApp, firstUnboundRes string
	for _, ch := range channels {
		if !ch.Supported {
			continue
		}
		facts.AppsSupported++
		for _, res := range ch.Resources {
			facts.Resources++
			label := ch.AppID + ":" + res.ResourceID
			if res.Bound {
				facts.Bound++
				if res.Verified {
					facts.Verified++
				} else {
					facts.BoundUnverified = append(facts.BoundUnverified, label)
				}
			} else {
				facts.Unbound = append(facts.Unbound, label)
				if firstUnboundApp == "" {
					firstUnboundApp = ch.AppID
					firstUnboundRes = res.ResourceID
				}
			}
		}
	}
	sort.Strings(facts.Unbound)
	sort.Strings(facts.BoundUnverified)
	check.Facts = facts

	switch {
	case facts.AppsSupported == 0:
		check.Status = statusNotConfigured
		check.Code = "channels.not_configured"
		check.Detail = "no app declares bot-channel support"
	case facts.Resources == 0:
		check.Status = statusWarn
		check.Code = "channels.no_resources"
		check.Detail = fmt.Sprintf("%d app(s) support bot channels, but no channel resources are registered", facts.AppsSupported)
		check.Suggestion = "configure a channel resource for the app, then bind its owner with 'amg resource bind <app> <resource-id> --owner <owner-id>'"
	case len(facts.BoundUnverified) > 0:
		check.Status = statusWarn
		check.Code = "channels.bound_unverified"
		check.TargetResource = facts.BoundUnverified[0]
		check.Detail = fmt.Sprintf("%d/%d bound channel resource(s) are not yet verified by a two-way reply: %s",
			len(facts.BoundUnverified), facts.Bound, strings.Join(facts.BoundUnverified, ", "))
		check.Suggestion = "send an inbound message on the bound channel and reply once from its owning session to record verification"
	case facts.Bound == 0:
		check.Status = statusWarn
		check.Code = "channels.unbound"
		check.TargetResource = firstUnboundApp + ":" + firstUnboundRes
		check.Detail = fmt.Sprintf("%d channel resource(s) discovered but none are bound to an owner: %s",
			facts.Resources, strings.Join(facts.Unbound, ", "))
		check.Suggestion = fmt.Sprintf("bind an owner with 'amg resource bind %s %s --owner <owner-id>'", firstUnboundApp, firstUnboundRes)
	case len(facts.Unbound) > 0:
		check.Status = statusWarn
		check.Code = "channels.partially_bound"
		check.TargetResource = firstUnboundApp + ":" + firstUnboundRes
		check.Detail = fmt.Sprintf("%d/%d channel resource(s) bound and verified, %d unbound: %s",
			facts.Verified, facts.Resources, len(facts.Unbound), strings.Join(facts.Unbound, ", "))
		check.Suggestion = fmt.Sprintf("bind remaining resource with 'amg resource bind %s %s --owner <owner-id>'", firstUnboundApp, firstUnboundRes)
	default:
		check.Status = statusOK
		check.Code = "channels.verified"
		check.Detail = fmt.Sprintf("%d/%d channel resource(s) bound and verified across %d app(s)",
			facts.Verified, facts.Resources, facts.AppsSupported)
	}
	return check
}

type triggerFacts struct {
	WindowHours int      `json:"window_hours"`
	Failed      int      `json:"failed"`
	Unknown     int      `json:"unknown"`
	IDs         []string `json:"ids,omitempty"`
}

// triggerCheck reports recent trigger outcomes for the caller's own session.
func triggerCheck(ctx context.Context, opts doctorOptions, probe *gatewayProbe) DoctorCheck {
	return triggerCheckWithDiag(ctx, opts, probe, diagnosticsSummary{}, &probeError{kind: probeMissing})
}

func triggerCheckWithDiag(ctx context.Context, opts doctorOptions, probe *gatewayProbe, diag diagnosticsSummary, diagErr *probeError) DoctorCheck {
	check := DoctorCheck{ID: "triggers", Layer: layerDelivery}
	hours := int(triggerWindow / time.Hour)
	if opts.Session == "" {
		if diagErr == nil && diag.Triggers24h != nil {
			ids := append([]string(nil), diag.Triggers24h.IDs...)
			sort.Strings(ids)
			facts := triggerFacts{
				WindowHours: hours,
				Failed:      diag.Triggers24h.Failed,
				Unknown:     diag.Triggers24h.Unknown,
				IDs:         ids,
			}
			check.Facts = facts
			switch {
			case facts.Failed > 0:
				check.Status = statusFail
				check.Code = "triggers.failed"
				if len(ids) > 0 {
					check.TargetResource = ids[0]
				}
				check.Detail = fmt.Sprintf("%d trigger(s) failed within %dh: %s", facts.Failed, hours, strings.Join(ids, ", "))
				check.Suggestion = "inspect each failed trigger with 'amg trace <trigger-id>' and check its subscription's runtime"
			case facts.Unknown > 0:
				check.Status = statusWarn
				check.Code = "triggers.unknown"
				if len(ids) > 0 {
					check.TargetResource = ids[0]
				}
				check.Detail = fmt.Sprintf("%d trigger(s) have an outcome no runtime could state within %dh: %s", facts.Unknown, hours, strings.Join(ids, ", "))
				check.Suggestion = "inspect each trigger with 'amg trace <trigger-id>' and query its runtime_request_id; the gateway never retries an unknown launch"
			default:
				check.Status = statusOK
				check.Code = "triggers.ok"
				check.Detail = fmt.Sprintf("no failed or unknown trigger within %dh (gateway-wide)", hours)
			}
			return check
		}
		check.Status = statusUnknown
		check.Code = "triggers.no_identity"
		check.Detail = "no session identity, so recent trigger outcomes were not read"
		check.Suggestion = "pass --session ID or set AMG_SESSION_ID to read this session's triggers"
		return check
	}
	check.TargetResource = opts.Session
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
	Path          string  `json:"path,omitempty"`
	Bytes         int64   `json:"bytes,omitempty"`
	Files         int     `json:"files,omitempty"`
	SQLiteOK      *bool   `json:"sqlite_ok,omitempty"`
	JetStreamOK   *bool   `json:"jetstream_ok,omitempty"`
	StreamMsgs    *int64  `json:"stream_msgs,omitempty"`
	StreamBytes   *int64  `json:"stream_bytes,omitempty"`
	CheckpointSeq *uint64 `json:"checkpoint_seq,omitempty"`
	LastSeq       *uint64 `json:"last_seq,omitempty"`
	CheckpointLag *uint64 `json:"checkpoint_lag,omitempty"`
}

// storageCheck measures a local data directory only when the caller named it and
// the gateway URL is loopback. A path on the doctor machine is never presented as
// a remote gateway's storage, and an unmeasurable directory is unknown, not 0.
func storageCheck(opts doctorOptions) DoctorCheck {
	check := DoctorCheck{ID: "storage", Layer: layerStorage, TargetResource: opts.DataDir}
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

func storageCheckWithDiag(opts doctorOptions, diag diagnosticsSummary, diagErr *probeError) DoctorCheck {
	check := storageCheck(opts)
	if diagErr != nil || diag.Storage == nil {
		return check
	}
	ds := diag.Storage
	var facts storageFacts
	if existing, ok := check.Facts.(storageFacts); ok {
		facts = existing
	}
	sqliteOK := ds.SQLiteOK
	jsOK := ds.JetStreamOK
	msgs := ds.StreamMsgs
	sbytes := ds.StreamBytes
	cp := ds.CheckpointSeq
	last := ds.LastSeq
	var lag uint64
	if last > cp {
		lag = last - cp
	}
	facts.SQLiteOK = &sqliteOK
	facts.JetStreamOK = &jsOK
	facts.StreamMsgs = &msgs
	facts.StreamBytes = &sbytes
	facts.CheckpointSeq = &cp
	facts.LastSeq = &last
	facts.CheckpointLag = &lag
	check.Facts = facts

	gwSummary := fmt.Sprintf("sqlite_ok=%t jetstream_ok=%t stream_msgs=%d stream_bytes=%d checkpoint=%d/%d (lag %d)",
		ds.SQLiteOK, ds.JetStreamOK, ds.StreamMsgs, ds.StreamBytes, ds.CheckpointSeq, ds.LastSeq, lag)

	switch {
	case !ds.SQLiteOK || !ds.JetStreamOK:
		check.Status = statusFail
		check.Code = "storage.gateway_unhealthy"
		check.Detail = fmt.Sprintf("gateway reported unhealthy storage: %s", gwSummary)
		check.Suggestion = "inspect the gateway logs for SQLite or JetStream errors before continuing"
	case lag >= checkpointLagWarnSeqs:
		check.Status = statusWarn
		check.Code = "storage.checkpoint_lag"
		check.Detail = fmt.Sprintf("gateway JetStream checkpoint is lagging: %s", gwSummary)
		check.Suggestion = "check gateway load and confirm checkpoint projection is advancing"
	case check.Status == statusUnknown && (check.Code == "storage.not_specified" || check.Code == "storage.remote_gateway"):
		check.Status = statusOK
		check.Code = "storage.gateway_ok"
		check.Detail = fmt.Sprintf("gateway storage healthy: %s", gwSummary)
		check.Suggestion = ""
	case check.Status == statusOK:
		check.Detail = check.Detail + "; " + gwSummary
	}
	return check
}

func vaultCheck(diag diagnosticsSummary, diagErr *probeError) DoctorCheck {
	check := DoctorCheck{ID: "vault", Layer: layerStorage}
	if diagErr != nil {
		check.Status = statusUnknown
		check.Code = "vault.unverified"
		if diagErr.kind == probeMissing {
			check.Detail = "vault status unavailable: gateway does not expose GET /api/v1/diagnostics/summary (HTTP 404)"
		} else {
			check.Detail = fmt.Sprintf("vault status not read (%s): %v", diagErr.kind, diagErr.err)
		}
		return check
	}
	if diag.Vault == nil || strings.TrimSpace(diag.Vault.State) == "" {
		check.Status = statusUnknown
		check.Code = "vault.unverified"
		check.Detail = "diagnostics summary did not include vault state"
		return check
	}
	check.Facts = map[string]string{"state": diag.Vault.State, "error": diag.Vault.Error}
	switch diag.Vault.State {
	case "ready":
		check.Status = statusOK
		check.Code = "vault.ready"
		check.Detail = "vault is unlocked and ready"
	case "sealed":
		check.Status = statusFail
		check.Code = "vault.sealed"
		check.Detail = detailWithOptionalErr("vault is sealed; encrypted credentials cannot be read", diag.Vault.Error)
		check.Suggestion = "restore or supply the vault master key and restart/unlock the gateway (see 'amg vault --help')"
	case "unknown":
		check.Status = statusFail
		check.Code = "vault.unknown"
		check.Detail = detailWithOptionalErr("vault state is unknown or corrupted", diag.Vault.Error)
		check.Suggestion = "restore the vault master key or recover from a cold backup (see 'amg vault --help')"
	case "closed":
		check.Status = statusWarn
		check.Code = "vault.closed"
		check.Detail = detailWithOptionalErr("vault is closed", diag.Vault.Error)
		check.Suggestion = "restart the gateway to reopen the vault if encrypted credentials are required"
	default:
		check.Status = statusUnknown
		check.Code = "vault.unverified"
		check.Detail = fmt.Sprintf("unrecognized vault state %q", diag.Vault.State)
	}
	return check
}

func detailWithOptionalErr(base, extra string) string {
	extra = strings.TrimSpace(extra)
	if extra == "" {
		return base
	}
	return base + ": " + extra
}

func mailHoldsCheck(diag diagnosticsSummary, diagErr *probeError) DoctorCheck {
	check := DoctorCheck{ID: "mail_holds", Layer: layerDelivery}
	if diagErr != nil {
		check.Status = statusUnknown
		check.Code = "mail_holds.unverified"
		if diagErr.kind == probeMissing {
			check.Detail = "mail hold counts unavailable: gateway does not expose GET /api/v1/diagnostics/summary (HTTP 404)"
		} else {
			check.Detail = fmt.Sprintf("mail holds not read (%s): %v", diagErr.kind, diagErr.err)
		}
		return check
	}
	if diag.MailHolds == nil {
		check.Status = statusUnknown
		check.Code = "mail_holds.unverified"
		check.Detail = "diagnostics summary did not include mail_holds"
		return check
	}
	check.Facts = diag.MailHolds
	if diag.MailHolds.HeldTotal == 0 {
		check.Status = statusOK
		check.Code = "mail_holds.clear"
		check.Detail = "no mail is currently held"
		return check
	}
	var owners []string
	for owner := range diag.MailHolds.ByOwner {
		owners = append(owners, owner)
	}
	sort.Strings(owners)
	parts := make([]string, 0, len(owners))
	for _, owner := range owners {
		parts = append(parts, fmt.Sprintf("%s=%d", owner, diag.MailHolds.ByOwner[owner]))
	}
	if len(owners) > 0 {
		check.TargetResource = owners[0]
	}
	check.Status = statusWarn
	check.Code = "mail_holds.held"
	if len(parts) > 0 {
		check.Detail = fmt.Sprintf("%d held message(s) waiting for owner session(s): %s", diag.MailHolds.HeldTotal, strings.Join(parts, ", "))
	} else {
		check.Detail = fmt.Sprintf("%d held message(s) waiting for owner session(s)", diag.MailHolds.HeldTotal)
	}
	check.Suggestion = "reconnect or attach the owning session and drain held mail (POST /api/v1/sessions/<id>/mail-holds/drain)"
	return check
}

func tasksCheck(diag diagnosticsSummary, diagErr *probeError) DoctorCheck {
	check := DoctorCheck{ID: "tasks", Layer: layerDelivery}
	if diagErr != nil {
		check.Status = statusUnknown
		check.Code = "tasks.unverified"
		if diagErr.kind == probeMissing {
			check.Detail = "task health unavailable: gateway does not expose GET /api/v1/diagnostics/summary (HTTP 404)"
		} else {
			check.Detail = fmt.Sprintf("task health not read (%s): %v", diagErr.kind, diagErr.err)
		}
		return check
	}
	if diag.Tasks == nil {
		check.Status = statusUnknown
		check.Code = "tasks.unverified"
		check.Detail = "diagnostics summary did not include tasks"
		return check
	}
	t := diag.Tasks
	check.Facts = t
	switch {
	case t.UnknownEffects > 0:
		check.Status = statusFail
		check.Code = "tasks.unknown_effects"
		check.Detail = fmt.Sprintf("%d task effect(s) have unknown outcomes (active=%d, preparing=%d, pending_effects=%d, orphaned_24h=%d)",
			t.UnknownEffects, t.Active, t.Preparing, t.PendingEffects, t.Orphaned24h)
		check.Suggestion = "inspect affected task effects with 'amg trace <task-id>' before retrying"
	case t.PendingEffects > 0 || t.Orphaned24h > 0:
		check.Status = statusWarn
		check.Code = "tasks.attention"
		check.Detail = fmt.Sprintf("tasks need attention: pending_effects=%d, orphaned_24h=%d (active=%d, preparing=%d)",
			t.PendingEffects, t.Orphaned24h, t.Active, t.Preparing)
		check.Suggestion = "inspect pending or orphaned tasks with 'amg trace <task-id>'"
	default:
		check.Status = statusOK
		check.Code = "tasks.ok"
		check.Detail = fmt.Sprintf("no stuck or orphaned tasks (active=%d, preparing=%d)", t.Active, t.Preparing)
	}
	return check
}

func formatDoctorHuman(report DoctorReport) string {
	var b strings.Builder
	gwState := "unreachable"
	if report.Gateway.Reachable {
		gwState = fmt.Sprintf("reachable (%s %s, protocol %s, mode %s)", report.Gateway.Name, report.Gateway.Version, report.Gateway.Protocol, report.Gateway.Mode)
	}
	fmt.Fprintf(&b, "AMG Doctor — %s  [%s]\n", redactUserinfo(report.Gateway.URL), gwState)
	if len(report.OnlyLayers) > 0 {
		fmt.Fprintf(&b, "Layers: %s\n", strings.Join(report.OnlyLayers, ", "))
	}

	byLayer := make(map[string][]DoctorCheck, len(doctorLayerOrder))
	for _, c := range report.Checks {
		byLayer[c.Layer] = append(byLayer[c.Layer], c)
	}

	layerIdx := 0
	var actions []DoctorCheck
	for _, layer := range doctorLayerOrder {
		checks := byLayer[layer]
		if len(checks) == 0 {
			continue
		}
		layerIdx++
		fmt.Fprintf(&b, "\n[%d] %s (%s)\n", layerIdx, doctorLayerTitles[layer], layer)
		for _, c := range checks {
			sym := "-"
			switch c.Status {
			case statusOK:
				sym = "✓"
			case statusWarn:
				sym = "!"
			case statusFail:
				sym = "✗"
			}
			line := fmt.Sprintf("  %s %-18s %s", sym, c.ID, c.Summary)
			if c.TargetResource != "" {
				line += fmt.Sprintf("  (%s)", redactUserinfo(c.TargetResource))
			}
			b.WriteString(line + "\n")
			if (c.Status == statusWarn || c.Status == statusFail) && c.Detail != "" && c.Detail != c.Summary {
				fmt.Fprintf(&b, "      %s\n", redactUserinfo(c.Detail))
			}
			if (c.Status == statusWarn || c.Status == statusFail) && (c.NextAction != "" || c.Suggestion != "") {
				actions = append(actions, c)
			}
		}
	}

	skipped := report.Summary.NotConfigured + report.Summary.Unknown
	fmt.Fprintf(&b, "\nSummary: %d ok, %d warn, %d fail, %d skipped (%d not_configured, %d unknown)\n",
		report.Summary.OK, report.Summary.Warn, report.Summary.Fail, skipped, report.Summary.NotConfigured, report.Summary.Unknown)

	if len(actions) > 0 {
		b.WriteString("\nNext actions:\n")
		for _, c := range actions {
			action := c.NextAction
			if action == "" {
				action = c.Suggestion
			}
			fmt.Fprintf(&b, "  - [%s] %s: %s\n", c.Status, c.ID, redactUserinfo(action))
		}
	}
	return b.String()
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
	check := DoctorCheck{ID: "client.binding", Layer: layerConfig}
	path := clientconfig.Path("")
	check.TargetResource = path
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
	check := DoctorCheck{ID: "client.credential", Layer: layerConfig, TargetResource: opts.TokenFile}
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
