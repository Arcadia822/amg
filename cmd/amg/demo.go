package main

// `amg demo` is the install-completion roundtrip demonstration: one independent
// program sends a nonce into the Inbox of the Harness session that is being
// installed, the session reads it through the App surface (which marks it seen),
// and replies to the sender's own Inbox. The background program then verifies the
// reply carries the nonce of this run and nothing weaker: an empty list, an RPC
// echo, or a fixed sleep cannot report success.
//
// The run owns every resource it creates (two Inbox instances, one in-session
// subscription, its receiver token files and this run's state file) and nothing
// else: the tested session's other subscriptions, events and badges are never
// cleared or deleted, and the session itself is never ended. There is no history
// delete API, so cleanup closes the owned Inbox instances and archives the run
// state; the events stay bounded by the gateway's retention window.
//
// The machine-readable states are exactly:
//
//	configurationready  preconditions observed and the run-owned resources exist
//	awaitinghostread    the nonce message was delivered; the session has not replied
//	replied             the session's reply carries this run's nonce
//	failed              a precondition or a verification failed; never a success
//	timeout             the deadline passed before a verified reply arrived
//
// Read is never guessed: awaitRoundtrip polls the delivered event's own seen state
// for this session and the reply Inbox's own messages, so `replied` requires an
// observed read and an observed reply with the exact nonce.

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/arcadia/amg/internal/api"
)

const (
	demoStateConfigurationReady = "configurationready"
	demoStateAwaitingHostRead   = "awaitinghostread"
	demoStateReplied            = "replied"
	demoStateFailed             = "failed"
	demoStateTimeout            = "timeout"

	// demoRunFileName is this run's owned state file. It carries no secret: each
	// receiver token lives in its own 0600 file next to it.
	demoRunFileName = "run.json"
	// demoTokenFile names the private receiver-token files the host's bridge reads
	// through --token-file. The value is never written into run.json.
	demoDeliveryTokenFile = "delivery.token"
	demoReceiptTokenFile  = "receipt.token"
	// demoArchiveFileName is the owned state archive cleanup leaves behind. It
	// records what was closed and why no physical history delete happened.
	demoArchiveFileName = "archive.json"
)

// demoInbox is one run-owned Inbox instance as the run state and the machine JSON
// report it. TokenFile names where the receiver token lives; the token itself is
// never part of a report or of run.json.
type demoInbox struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	Channel   string `json:"channel"`
	TokenFile string `json:"token_file,omitempty"`
	Status    string `json:"status,omitempty"`
}

// demoCheck is one observed precondition. A failed check is reported, never
// skipped: the run state depends on every one of them.
type demoCheck struct {
	Name   string `json:"name"`
	OK     bool   `json:"ok"`
	Detail string `json:"detail,omitempty"`
}

// demoCleanup records what cleanup actually did. Complete is only true when every
// owned resource reached its terminal state.
type demoCleanup struct {
	Complete              bool     `json:"complete"`
	ClosedInboxes         []string `json:"closed_inboxes"`
	EndedSession          string   `json:"ended_session,omitempty"`
	CancelledSubscription string   `json:"cancelled_subscription,omitempty"`
	RemovedTokenFiles     []string `json:"removed_token_files"`
	Archive               string   `json:"archive,omitempty"`
	HistoryDelete         string   `json:"history_delete"`
	Detail                string   `json:"detail,omitempty"`
}

// demoCreatorSessionID names the run-owned session a run without a pre-known host
// session registers so it can create its Inboxes. It is ended by cleanup: the
// demo owns it, so ending it is allowed, unlike the host session under test.
func demoCreatorSessionID(runID string) string { return "demo-run-" + runID }

// demoRun is the persisted run state. It is the single source for the expected
// nonce, so a status read and a resumed run both see the same value.
type demoRun struct {
	RunID           string       `json:"run_id"`
	Nonce           string       `json:"expected_nonce"`
	Session         string       `json:"session"`
	Harness         string       `json:"harness,omitempty"`
	URL             string       `json:"url"`
	StateDir        string       `json:"state_dir"`
	RunSession      string       `json:"run_session,omitempty"`
	State           string       `json:"state"`
	Detail          string       `json:"detail,omitempty"`
	StartedAt       time.Time    `json:"started_at"`
	UpdatedAt       time.Time    `json:"updated_at"`
	Deadline        time.Time    `json:"deadline"`
	Delivery        demoInbox    `json:"delivery"`
	Receipt         demoInbox    `json:"receipt"`
	SubscriptionID  string       `json:"subscription_id,omitempty"`
	DeliveryEventID string       `json:"delivery_event_id,omitempty"`
	HostRead        bool         `json:"host_read"`
	HostReadAt      *time.Time   `json:"host_read_at,omitempty"`
	ReplyEventID    string       `json:"reply_event_id,omitempty"`
	ReplyFrom       string       `json:"reply_from,omitempty"`
	VerifiedNonce   string       `json:"verified_nonce,omitempty"`
	Checks          []demoCheck  `json:"checks"`
	Cleanup         *demoCleanup `json:"cleanup,omitempty"`
}

// demoReport is the machine JSON the CLI prints. It mirrors the run state and
// never includes a token.
type demoReport struct {
	Command         string       `json:"command"`
	RunID           string       `json:"run_id"`
	State           string       `json:"state"`
	Detail          string       `json:"detail,omitempty"`
	Session         string       `json:"session"`
	URL             string       `json:"url"`
	RunSession      string       `json:"run_session,omitempty"`
	StateDir        string       `json:"state_dir"`
	ExpectedNonce   string       `json:"expected_nonce"`
	VerifiedNonce   string       `json:"verified_nonce,omitempty"`
	HostRead        bool         `json:"host_read"`
	DeliveryEventID string       `json:"delivery_event_id,omitempty"`
	ReplyEventID    string       `json:"reply_event_id,omitempty"`
	ReplyFrom       string       `json:"reply_from,omitempty"`
	Delivery        demoInbox    `json:"delivery"`
	Receipt         demoInbox    `json:"receipt"`
	SubscriptionID  string       `json:"subscription_id,omitempty"`
	Checks          []demoCheck  `json:"checks"`
	Cleanup         *demoCleanup `json:"cleanup,omitempty"`
	StartedAt       time.Time    `json:"started_at"`
	UpdatedAt       time.Time    `json:"updated_at"`
	Deadline        time.Time    `json:"deadline"`
	ElapsedMillis   int64        `json:"elapsed_ms"`
}

// demoDriver owns one run's HTTP conversation with the gateway.
type demoDriver struct {
	url         string
	session     string
	harness     string
	workspace   string
	stateDir    string
	sessionFile string
	dataDir     string
	keyFile     string
	timeout     time.Duration
	poll        time.Duration
	notify      bool
	client      *http.Client
	run         *demoRun
}

// runDemo implements `amg demo <run|status|cleanup> [flags]`.
func runDemo(args []string) error {
	if len(args) == 0 || args[0] == "help" || args[0] == "--help" {
		fmt.Println("AMG install roundtrip demo\n\nCommands:\n  run      --session ID | --session-file FILE --state-dir DIR [--json] [--timeout DURATION]\n  status   --state-dir DIR [--json]\n  cleanup  --state-dir DIR [--json]")
		return nil
	}
	switch args[0] {
	case "run":
		return runDemoRun(args[1:])
	case "status":
		return runDemoStatus(args[1:])
	case "cleanup":
		return runDemoCleanup(args[1:])
	default:
		return fmt.Errorf("unknown demo command %q", args[0])
	}
}

// demoDefaults returns the environment-derived defaults the whole CLI already
// uses, so the demo needs no site-specific configuration.
func demoDefaults() (url, session, harness, workspace string) {
	url = os.Getenv("AMG_URL")
	if url == "" {
		url = "http://127.0.0.1:17890"
	}
	session = os.Getenv("AMG_SESSION_ID")
	harness = os.Getenv("AMG_HARNESS")
	workspace = os.Getenv("AMG_WORKSPACE")
	return url, session, harness, workspace
}

// demoStateDir resolves the run's state directory. Every artifact of the demo is
// inside it.
func demoStateDir(flagValue string) (string, error) {
	if dir := strings.TrimSpace(flagValue); dir != "" {
		return filepath.Abs(dir)
	}
	if dir := strings.TrimSpace(os.Getenv("AMG_DEMO_STATE_DIR")); dir != "" {
		return filepath.Abs(dir)
	}
	return "", errors.New("--state-dir (or AMG_DEMO_STATE_DIR) is required: the run keeps its state, token files and archive there")
}

func runDemoRun(args []string) error {
	url, session, harness, workspace := demoDefaults()
	f := flag.NewFlagSet("demo run", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	f.StringVar(&url, "url", url, "Gateway URL")
	f.StringVar(&session, "session", session, "Harness Session ID the demo demonstrates the roundtrip on")
	sessionFile := f.String("session-file", "", "File the host's authoritative session ID is written to once the host starts; used instead of --session when the ID is only known at host start")
	f.StringVar(&harness, "harness", harness, "Harness name used only when the session is not registered yet")
	f.StringVar(&workspace, "workspace", workspace, "Workspace registered with a session this run creates")
	stateDirFlag := f.String("state-dir", "", "Directory holding this run's state, token files and archive")
	dataDir := f.String("data-dir", "", "Gateway data directory holding management.key (needed to close the owned Inboxes)")
	keyFile := f.String("management-key-file", "", "Management key file, instead of --data-dir")
	timeout := f.Duration("timeout", 180*time.Second, "Deadline for the verified roundtrip")
	poll := f.Duration("poll", time.Second, "Interval between observed state reads (never a fixed sleep guess)")
	notify := f.Bool("notify", true, "Raise a notification for the delivered message (a batch host may need a silent delivery it polls itself)")
	jsonOut := f.Bool("json", false, "Emit the machine JSON report on stdout")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return errors.New("demo run accepts only flags")
	}
	dir, err := demoStateDir(*stateDirFlag)
	if err != nil {
		return err
	}
	if strings.TrimSpace(session) == "" && strings.TrimSpace(*sessionFile) == "" {
		return errors.New("--session (or AMG_SESSION_ID) or --session-file is required: the demo must target the real session under test")
	}
	d := &demoDriver{
		url:         strings.TrimRight(strings.TrimSpace(url), "/"),
		session:     strings.TrimSpace(session),
		sessionFile: strings.TrimSpace(*sessionFile),
		harness:     strings.TrimSpace(harness),
		workspace:   strings.TrimSpace(workspace),
		stateDir:    dir,
		dataDir:     strings.TrimSpace(*dataDir),
		keyFile:     strings.TrimSpace(*keyFile),
		timeout:     *timeout,
		poll:        *poll,
		notify:      *notify,
		client:      &http.Client{Timeout: 30 * time.Second},
	}
	if d.poll <= 0 {
		d.poll = time.Second
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create demo state directory: %w", err)
	}
	return d.execute(*jsonOut)
}

func runDemoStatus(args []string) error {
	f := flag.NewFlagSet("demo status", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	stateDirFlag := f.String("state-dir", "", "Directory holding this run's state")
	jsonOut := f.Bool("json", true, "Emit the machine JSON report on stdout")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return errors.New("demo status accepts only flags")
	}
	dir, err := demoStateDir(*stateDirFlag)
	if err != nil {
		return err
	}
	run, err := loadDemoRun(dir)
	if err != nil {
		return err
	}
	report := run.report("status")
	emitDemoReport(report, *jsonOut)
	return nil
}

func runDemoCleanup(args []string) error {
	f := flag.NewFlagSet("demo cleanup", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	stateDirFlag := f.String("state-dir", "", "Directory holding this run's state")
	dataDir := f.String("data-dir", "", "Gateway data directory holding management.key")
	keyFile := f.String("management-key-file", "", "Management key file, instead of --data-dir")
	jsonOut := f.Bool("json", true, "Emit the machine JSON report on stdout")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return errors.New("demo cleanup accepts only flags")
	}
	dir, err := demoStateDir(*stateDirFlag)
	if err != nil {
		return err
	}
	run, err := loadDemoRun(dir)
	if err != nil {
		return err
	}
	d := &demoDriver{
		url:      run.URL,
		session:  run.Session,
		stateDir: dir,
		dataDir:  strings.TrimSpace(*dataDir),
		keyFile:  strings.TrimSpace(*keyFile),
		client:   &http.Client{Timeout: 30 * time.Second},
	}
	if run.URL == "" {
		url, _, _, _ := demoDefaults()
		d.url = strings.TrimRight(url, "/")
	}
	cleanup := d.cleanup(run)
	if cleanup.Detail != "" {
		fmt.Fprintln(os.Stderr, cleanup.Detail)
	}
	report := run.report("cleanup")
	emitDemoReport(report, *jsonOut)
	if !cleanup.Complete {
		return errors.New("cleanup incomplete: " + cleanup.Detail)
	}
	return nil
}

// execute runs the demonstration and prints its final machine report.
func (d *demoDriver) execute(jsonOut bool) error {
	started := time.Now()
	run, resumed := d.loadOrStartRun(started)
	d.run = run

	if !resumed {
		if !d.checkGateway() {
			d.finish(demoStateFailed, "configuration is not ready: see the failed checks")
			return d.reportOutcome(jsonOut, nil)
		}
		if err := d.prepareRunResources(); err != nil {
			d.finish(demoStateFailed, err.Error())
			return d.reportOutcome(jsonOut, err)
		}
		if err := d.resolveTargetSession(); err != nil {
			d.finish(demoStateFailed, err.Error())
			return d.reportOutcome(jsonOut, err)
		}
		if err := d.subscribeDelivery(); err != nil {
			d.finish(demoStateFailed, "bind the session to the delivery Inbox: "+err.Error())
			return d.reportOutcome(jsonOut, err)
		}
		if err := d.publishNonce(); err != nil {
			d.finish(demoStateFailed, err.Error())
			return d.reportOutcome(jsonOut, err)
		}
	}
	if run.State == demoStateConfigurationReady {
		d.finish(demoStateAwaitingHostRead, "nonce delivered; waiting for the session to read and reply")
	}

	outcome := d.awaitRoundtrip()
	cleanupErr := d.cleanupWithKeys(d.run)
	if outcome == nil {
		outcome = cleanupErr
	}
	return d.reportOutcome(jsonOut, outcome)
}

// reportOutcome prints the machine report and maps the outcome onto the exit
// contract: 0 verified and cleaned, 3 timeout, 4 verified but cleanup incomplete,
// 1 failed.
func (d *demoDriver) reportOutcome(jsonOut bool, outcome error) error {
	report := d.run.report("run")
	emitDemoReport(report, jsonOut)
	if report.State != demoStateReplied {
		if outcome != nil {
			return outcome
		}
		return fmt.Errorf("demo ended in state %q", report.State)
	}
	if report.Cleanup == nil || !report.Cleanup.Complete {
		return exitError{code: 4, err: fmt.Errorf("roundtrip verified but cleanup is incomplete: %s", d.cleanupDetail())}
	}
	return outcome
}

func (d *demoDriver) cleanupDetail() string {
	if d.run.Cleanup != nil && d.run.Cleanup.Detail != "" {
		return d.run.Cleanup.Detail
	}
	return "cleanup did not record a complete result"
}

// loadOrStartRun resumes an unfinished run in the same state directory instead of
// overwriting its expected nonce, and starts a new one otherwise. A run that has
// already replied is never resumed: recording a fresh nonce is the only way to
// demonstrate a new roundtrip.
func (d *demoDriver) loadOrStartRun(now time.Time) (*demoRun, bool) {
	existing, err := loadDemoRun(d.stateDir)
	if err == nil && existing.Session == d.session && existing.URL == d.url {
		terminal := existing.State == demoStateReplied || existing.State == demoStateFailed || existing.State == demoStateTimeout
		resumable := existing.RunID != "" && !terminal && existing.Nonce != "" && existing.DeliveryEventID != ""
		if resumable {
			existing.State = demoStateAwaitingHostRead
			existing.Harness = d.harness
			return existing, true
		}
	}
	run := &demoRun{
		RunID:     "demo_" + randomHex(6),
		Nonce:     randomHex(16),
		Session:   d.session,
		Harness:   d.harness,
		URL:       d.url,
		StateDir:  d.stateDir,
		State:     demoStateConfigurationReady,
		StartedAt: now,
		UpdatedAt: now,
		Deadline:  now.Add(d.timeout),
		Checks:    []demoCheck{},
	}
	_ = os.Remove(filepath.Join(d.stateDir, demoArchiveFileName))
	return run, false
}

// addCheck records one named observation and reports whether every check so far
// passed.
func (d *demoDriver) addCheck(name string, pass bool, detail string) bool {
	d.run.Checks = append(d.run.Checks, demoCheck{Name: name, OK: pass, Detail: detail})
	for _, check := range d.run.Checks {
		if !check.OK {
			return false
		}
	}
	return true
}

// checkGateway records the gateway-side preconditions the install Skill has
// already established (setup wrote the host entry, doctor passed, the gateway
// runs). "Configuration ready" is only this layer: the host loading its entry and
// a real message passing are proven separately, by the host's own actions.
func (d *demoDriver) checkGateway() bool {
	ok := true
	status, body, err := d.do(http.MethodGet, "/health", nil, nil)
	if !d.addCheck("gateway.health", err == nil && status == http.StatusOK, fmt.Sprintf("GET /health -> %d %s", status, truncateText(string(body), 160))) {
		ok = false
	}
	status, body, err = d.do(http.MethodGet, "/api/v1/apps", nil, nil)
	inboxEnabled := false
	if err == nil && status == http.StatusOK {
		var apps []struct {
			ID      string `json:"id"`
			Enabled bool   `json:"enabled"`
		}
		if json.Unmarshal(body, &apps) == nil {
			for _, app := range apps {
				if app.ID == "inbox" {
					inboxEnabled = true
				}
			}
		}
	}
	if !d.addCheck("inbox.app", inboxEnabled, fmt.Sprintf("GET /api/v1/apps declares the inbox app (enabled=%v)", inboxEnabled)) {
		ok = false
	}
	d.persist()
	return ok
}

// checkSession verifies that the target session is a registered, active session.
// A session the caller named may be registered here when its harness is known; a
// session discovered from a host's own registration is never invented or re-bound.
func (d *demoDriver) checkSession() bool {
	status, body, err := d.do(http.MethodGet, "/api/v1/subscribers", nil, nil)
	var subscribers []struct {
		ID        string `json:"id"`
		Kind      string `json:"kind"`
		Status    string `json:"status"`
		Harness   string `json:"harness"`
		Workspace string `json:"workspace"`
	}
	decodeErr := error(nil)
	if err == nil && status == http.StatusOK {
		decodeErr = json.Unmarshal(body, &subscribers)
	}
	registered, active := false, false
	harnessMismatch := ""
	for _, sub := range subscribers {
		if sub.ID != d.session {
			continue
		}
		registered = sub.Kind == "session"
		active = sub.Kind == "session" && sub.Status != "ended"
		if d.harness != "" && strings.TrimSpace(sub.Harness) != "" && !strings.EqualFold(sub.Harness, d.harness) {
			harnessMismatch = fmt.Sprintf("session %q is registered with harness %q, this run expected %q", d.session, sub.Harness, d.harness)
		}
	}
	ok := true
	if harnessMismatch != "" {
		ok = d.addCheck("session.harness", false, harnessMismatch) && ok
	}
	switch {
	case err != nil || status != http.StatusOK:
		ok = d.addCheck("session.registered", false, fmt.Sprintf("GET /api/v1/subscribers -> %d decode=%v", status, decodeErr)) && ok
	case !registered && d.harness != "":
		regErr := d.registerSession()
		ok = d.addCheck("session.registered", regErr == nil, "registered session "+d.session+": "+errText(regErr)) && ok
		registered, active = regErr == nil, regErr == nil
	case !registered:
		ok = d.addCheck("session.registered", false, fmt.Sprintf("subscriber %q is not a registered session", d.session)) && ok
	}
	ok = d.addCheck("session.active", active, fmt.Sprintf("session %q is registered and not ended", d.session)) && ok
	d.persist()
	return ok
}

// resolveTargetSession binds the run to the session under test. When the caller
// named it, it is verified directly. When the host's authoritative id is only
// known after the host starts (an extension registers its own session id), the run
// waits for the session-file the install script writes and verifies the id it
// finds there instead of inventing one.
func (d *demoDriver) resolveTargetSession() error {
	if d.session != "" {
		if !d.checkSession() {
			return fmt.Errorf("the session under test is not ready: see the failed checks")
		}
		return nil
	}
	if d.sessionFile == "" {
		return errors.New("neither --session nor --session-file was given")
	}
	for time.Now().Before(d.run.Deadline) {
		data, err := os.ReadFile(d.sessionFile)
		if err == nil {
			id := strings.TrimSpace(string(data))
			if id != "" {
				if id == d.run.RunSession {
					return errors.New("the session file names the run's own creator session, not the host session under test")
				}
				d.session = id
				d.run.Session = id
				d.persist()
				if !d.checkSession() {
					return fmt.Errorf("the host session %q is not a registered active session", id)
				}
				if !d.addCheck("session.resolved", true, "host session id read from "+d.sessionFile) {
					return errors.New("the resolved host session failed a check")
				}
				return nil
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("the host session did not appear in %s before the deadline", d.sessionFile)
}

// registerSession registers the session this run targets when the caller names its
// harness, using the same registration shape the bridge itself uses.
func (d *demoDriver) registerSession() error {
	return d.registerSessionAs(d.session, d.harness)
}

// registerSessionAs registers one session identity on the gateway. Only identities
// this run owns are registered here: a host's own id is read from the host, never
// invented.
func (d *demoDriver) registerSessionAs(id, harness string) error {
	workspace := d.workspace
	if workspace == "" {
		workspace, _ = os.Getwd()
	}
	abs, err := filepath.Abs(workspace)
	if err != nil {
		abs = workspace
	}
	body, err := json.Marshal(map[string]any{
		"id":        id,
		"kind":      "session",
		"title":     fmt.Sprintf("%s session", harness),
		"harness":   harness,
		"workspace": abs,
		"launch_settings": map[string]any{
			"harness":   harness,
			"workspace": abs,
		},
	})
	if err != nil {
		return err
	}
	status, resp, err := d.do(http.MethodPost, "/api/v1/sessions", body, nil)
	if err != nil {
		return err
	}
	if status >= 300 && !strings.Contains(string(resp), "exists") {
		return fmt.Errorf("POST /api/v1/sessions -> %d %s", status, strings.TrimSpace(string(resp)))
	}
	return nil
}

// prepareRunResources creates the two run-owned Inboxes. The in-session
// subscription is created only after the session under test is resolved, because
// the subscription belongs to that session. Nothing outside the run is touched.
func (d *demoDriver) prepareRunResources() error {
	creator, err := d.creatorIdentity()
	if err != nil {
		return err
	}
	delivery, err := d.createInbox(creator, "AMG install demo delivery", demoDeliveryTokenFile)
	if delivery.ID != "" {
		// Record the instance before anything else can fail: a creation that
		// reached the gateway is owned by this run and must be closed by cleanup,
		// even when writing its token file failed.
		d.run.Delivery = delivery
		d.persist()
	}
	if err != nil {
		return fmt.Errorf("create the delivery Inbox: %w", err)
	}
	receipt, err := d.createInbox(creator, "AMG install demo receipt", demoReceiptTokenFile)
	if receipt.ID != "" {
		d.run.Receipt = receipt
		d.persist()
	}
	if err != nil {
		return fmt.Errorf("create the receipt Inbox: %w", err)
	}
	d.run.State = demoStateConfigurationReady
	d.persist()
	return nil
}

// creatorIdentity returns the identity the run creates its resources under. A
// caller-named session is used directly. When the host's id is only known after the
// host starts, the run registers its own session (which it owns and will end) so
// Inbox creation is authorized without inventing the host's identity.
func (d *demoDriver) creatorIdentity() (string, error) {
	if d.session != "" {
		return d.session, nil
	}
	if d.run.RunSession == "" {
		d.run.RunSession = demoCreatorSessionID(d.run.RunID)
		d.persist()
	}
	if err := d.registerSessionAs(d.run.RunSession, "amg-demo"); err != nil {
		return "", fmt.Errorf("register the run-owned session: %w", err)
	}
	return d.run.RunSession, nil
}

// createInbox creates one run-owned Inbox through the App tool, and writes its
// receiver token to a private file the host bridge reads by path. The instance is
// returned even when writing the token file fails: the caller records it so cleanup
// closes the Inbox the gateway already created instead of leaking it.
func (d *demoDriver) createInbox(creator, name, tokenFile string) (demoInbox, error) {
	body, _ := json.Marshal(map[string]string{"name": name})
	status, resp, err := d.do(http.MethodPost, "/api/v1/tools/amg_inbox_create", body, map[string]string{"X-AMG-Session-ID": creator})
	if err != nil {
		// A transport failure leaves the outcome unknown: the gateway may have
		// created the Inbox before the connection broke. Reconcile against the
		// catalog so such an instance is recorded and closed by cleanup instead of
		// leaking.
		if found, ok := d.reconcileCreatedInbox(name); ok {
			return found, err
		}
		return demoInbox{}, err
	}
	if status >= 300 {
		return demoInbox{}, fmt.Errorf("amg_inbox_create -> %d %s", status, strings.TrimSpace(string(resp)))
	}
	var created struct {
		Inbox struct {
			ID      string `json:"id"`
			Name    string `json:"name"`
			Channel string `json:"channel"`
			Status  string `json:"status"`
		} `json:"inbox"`
		Token string `json:"token"`
	}
	if err := json.Unmarshal(resp, &created); err != nil {
		return demoInbox{}, fmt.Errorf("decode amg_inbox_create result: %w", err)
	}
	instance := demoInbox{
		ID:      created.Inbox.ID,
		Name:    created.Inbox.Name,
		Channel: created.Inbox.Channel,
		Status:  created.Inbox.Status,
	}
	if created.Inbox.ID == "" || created.Inbox.Channel == "" {
		return instance, errors.New("amg_inbox_create returned no instance address")
	}
	if created.Token == "" {
		return instance, errors.New("amg_inbox_create returned no receiver token")
	}
	path := filepath.Join(d.stateDir, tokenFile)
	if err := os.WriteFile(path, []byte(created.Token), 0o600); err != nil {
		return instance, fmt.Errorf("write receiver token file: %w", err)
	}
	instance.TokenFile = path
	return instance, nil
}

// reconcileCreatedInbox finds an Inbox this run created but never received a
// response for. Only an active instance with the exact run name, created no earlier
// than this run started, and not already recorded is adopted: a stale demo Inbox
// from another run is never claimed.
func (d *demoDriver) reconcileCreatedInbox(name string) (demoInbox, bool) {
	status, body, err := d.do(http.MethodGet, "/api/v1/apps", nil, nil)
	if err != nil || status >= 300 {
		return demoInbox{}, false
	}
	var apps []struct {
		ID        string `json:"id"`
		Resources []struct {
			ID        string    `json:"id"`
			Name      string    `json:"name"`
			Channel   string    `json:"channel"`
			Status    string    `json:"status"`
			CreatedAt time.Time `json:"created_at"`
		} `json:"resources"`
	}
	if json.Unmarshal(body, &apps) != nil {
		return demoInbox{}, false
	}
	recorded := map[string]bool{d.run.Delivery.ID: true, d.run.Receipt.ID: true}
	for _, app := range apps {
		if app.ID != "inbox" {
			continue
		}
		for _, res := range app.Resources {
			if res.Name != name || res.Status == "closed" || recorded[res.ID] {
				continue
			}
			if res.CreatedAt.Before(d.run.StartedAt.Add(-5 * time.Second)) {
				continue
			}
			return demoInbox{ID: res.ID, Name: res.Name, Channel: res.Channel, Status: res.Status}, true
		}
	}
	return demoInbox{}, false
}

// subscribeDelivery creates the run-owned in-session subscription with
// notifications enabled. The delivery Inbox's own receiver token authorizes it, and
// only the data.inbox_id filter addresses the instance.
func (d *demoDriver) subscribeDelivery() error {
	token, err := d.deliveryToken()
	if err != nil {
		return err
	}
	body, _ := json.Marshal(map[string]any{
		"mode":                  "in-session",
		"app":                   "inbox",
		"filters":               []map[string]any{{"path": "data.inbox_id", "op": "eq", "value": d.run.Delivery.ID}},
		"enable-notify":         d.notify,
		"created_by_session_id": d.session,
		"owner_id":              d.session,
	})
	status, resp, err := d.do(http.MethodPost, "/api/v1/subscriptions", body, map[string]string{
		"Authorization":    "Bearer " + token,
		"X-AMG-Session-ID": d.session,
	})
	if err != nil {
		return err
	}
	if status >= 300 {
		return fmt.Errorf("POST /api/v1/subscriptions -> %d %s", status, strings.TrimSpace(string(resp)))
	}
	var sub struct {
		ID      string `json:"id"`
		Channel string `json:"channel"`
		App     string `json:"app"`
	}
	if err := json.Unmarshal(resp, &sub); err != nil {
		return fmt.Errorf("decode subscription: %w", err)
	}
	if sub.ID == "" || sub.App != "inbox" || sub.Channel != d.run.Delivery.Channel {
		return fmt.Errorf("subscription record is not the run's Inbox binding: %+v", sub)
	}
	d.run.SubscriptionID = sub.ID
	return nil
}

// publishNonce delivers the message this run expects to be read and answered. The
// body names the run, the nonce and the reply address, so the host needs no other
// channel to know what to do.
func (d *demoDriver) publishNonce() error {
	content := fmt.Sprintf("AMG install demo %s. Read this message, then reply with amg_send to %s and put the nonce %s in the reply content and data.",
		d.run.RunID, d.run.Receipt.Channel, d.run.Nonce)
	envelope := map[string]any{
		"app_id":    "inbox",
		"type":      "inbox.message",
		"dedup_key": d.run.RunID,
		"data": map[string]any{
			"format":   "amg.message.v1",
			"inbox_id": d.run.Delivery.ID,
			"message": map[string]any{
				"title":   "AMG install roundtrip",
				"content": content,
				"data": map[string]any{
					"demo_run": d.run.RunID,
					"nonce":    d.run.Nonce,
					"reply_to": d.run.Receipt.Channel,
				},
			},
		},
	}
	body, err := json.Marshal(envelope)
	if err != nil {
		return err
	}
	status, resp, err := d.do(http.MethodPost, "/api/v1/events", body, nil)
	if err != nil {
		return err
	}
	if status >= 300 {
		return fmt.Errorf("POST /api/v1/events -> %d %s", status, strings.TrimSpace(string(resp)))
	}
	var event struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(resp, &event); err != nil {
		return fmt.Errorf("decode published event: %w", err)
	}
	if event.ID == "" {
		return errors.New("the gateway admitted the nonce message without an event id")
	}
	d.run.DeliveryEventID = event.ID
	d.run.State = demoStateAwaitingHostRead
	d.persist()
	return nil
}

// awaitRoundtrip waits for an observed read and an observed reply carrying this
// run's nonce. It polls the gateway's own state; it never sleeps a fixed interval
// and then assumes a read happened.
func (d *demoDriver) awaitRoundtrip() error {
	deadline := d.run.Deadline
	var pendingReply *demoReply
	for {
		if time.Now().After(deadline) {
			if pendingReply != nil {
				// A reply with the right nonce arrived, but the delivered message was
				// never marked seen: the red-dot condition of the demonstration failed,
				// so this is a failure, not a timeout and never a pass.
				d.finish(demoStateFailed, fmt.Sprintf("reply %s carries the run nonce but the delivered message was never marked seen", pendingReply.EventID))
				return errors.New("the delivered message was never marked seen: " + d.run.Detail)
			}
			d.finish(demoStateTimeout, fmt.Sprintf("no verified reply within %s (host_read=%v)", d.timeout, d.run.HostRead))
			return exitError{code: 3, err: errors.New("demo timed out: " + d.run.Detail)}
		}
		if !d.run.HostRead {
			seen, err := d.deliverySeen()
			if err != nil {
				d.finish(demoStateFailed, "read the delivery event state: "+err.Error())
				return err
			}
			if seen {
				now := time.Now().UTC()
				d.run.HostRead = true
				d.run.HostReadAt = &now
				d.persist()
			}
		}
		reply, err := d.findVerifiedReply()
		if err != nil {
			d.finish(demoStateFailed, "read the receipt Inbox: "+err.Error())
			return err
		}
		if reply != nil {
			if !d.run.HostRead {
				// A reply can only be produced after reading the message, but the
				// demonstration also proves the red dot cleared. Keep observing the
				// seen state until the deadline instead of accepting the reply alone.
				pendingReply = reply
				d.run.Detail = "reply observed but the delivered message is not marked seen yet"
				d.persist()
			} else {
				d.run.ReplyEventID = reply.EventID
				d.run.ReplyFrom = reply.From
				d.run.VerifiedNonce = reply.Nonce
				d.finish(demoStateReplied, fmt.Sprintf("verified reply %s from %s carries nonce %s", reply.EventID, reply.From, reply.Nonce))
				return nil
			}
		}
		time.Sleep(d.poll)
	}
}

// deliverySeen reports the tested session's own seen state for the delivered
// nonce message. The delivery Inbox's token authorizes exactly that channel.
func (d *demoDriver) deliverySeen() (bool, error) {
	if d.run.DeliveryEventID == "" {
		return false, errors.New("no delivery event to observe")
	}
	token, err := d.deliveryToken()
	if err != nil {
		return false, err
	}
	path := fmt.Sprintf("/api/v1/subscribers/%s/events/%s", d.session, d.run.DeliveryEventID)
	status, body, err := d.do(http.MethodGet, path, nil, map[string]string{"Authorization": "Bearer " + token})
	if err != nil {
		return false, err
	}
	if status >= 300 {
		return false, fmt.Errorf("GET %s -> %d %s", path, status, strings.TrimSpace(string(body)))
	}
	var detail struct {
		State struct {
			Seen bool `json:"seen"`
		} `json:"state"`
	}
	if err := json.Unmarshal(body, &detail); err != nil {
		return false, err
	}
	return detail.State.Seen, nil
}

// demoReply is one message found in the receipt Inbox.
type demoReply struct {
	EventID string
	From    string
	Nonce   string
	Content string
}

// findVerifiedReply searches the receipt Inbox for a message from the tested
// session whose nonce equals this run's nonce exactly. Nothing weaker - a
// non-empty list, a different nonce, or another sender - is a reply.
func (d *demoDriver) findVerifiedReply() (*demoReply, error) {
	if d.run.Receipt.ID == "" {
		return nil, errors.New("no receipt Inbox")
	}
	token, err := d.receiptToken()
	if err != nil {
		return nil, err
	}
	// The receipt Inbox is read through its retained scope: the reply is not
	// delivered to a subscription (the run owns exactly one subscription, on the
	// delivery address), and this token's scope already restricts the page to the
	// receipt channel, so no row of another Inbox can appear here.
	path := fmt.Sprintf("/api/v1/subscribers/%s/apps/inbox/events?scope=retained&limit=100", d.session)
	status, body, err := d.do(http.MethodGet, path, nil, map[string]string{"Authorization": "Bearer " + token})
	if err != nil {
		return nil, err
	}
	if status >= 300 {
		return nil, fmt.Errorf("GET %s -> %d %s", path, status, strings.TrimSpace(string(body)))
	}
	var page struct {
		Events []struct {
			ID string `json:"id"`
		} `json:"events"`
	}
	if err := json.Unmarshal(body, &page); err != nil {
		return nil, err
	}
	for _, row := range page.Events {
		detailPath := fmt.Sprintf("/api/v1/subscribers/%s/events/%s", d.session, row.ID)
		status, detailBody, err := d.do(http.MethodGet, detailPath, nil, map[string]string{"Authorization": "Bearer " + token})
		if err != nil {
			return nil, err
		}
		if status >= 300 {
			return nil, fmt.Errorf("GET %s -> %d", detailPath, status)
		}
		var detail struct {
			Event struct {
				ID   string `json:"id"`
				Data struct {
					From    string `json:"from"`
					Message struct {
						Content string         `json:"content"`
						Data    map[string]any `json:"data"`
					} `json:"message"`
				} `json:"data"`
			} `json:"event"`
		}
		if err := json.Unmarshal(detailBody, &detail); err != nil {
			return nil, err
		}
		from := strings.TrimSpace(detail.Event.Data.From)
		content := detail.Event.Data.Message.Content
		nonce, _ := detail.Event.Data.Message.Data["nonce"].(string)
		if nonce == "" {
			// The reply is only accepted when its structured payload carries the
			// nonce; the content alone is not a machine-verifiable receipt.
			continue
		}
		if from != d.session {
			continue
		}
		if !strings.Contains(content, d.run.Nonce) {
			continue
		}
		if nonce != d.run.Nonce {
			// A reply whose structured nonce disagrees with this run is a
			// verification failure, not a candidate: report it instead of waiting
			// for the deadline.
			return nil, fmt.Errorf("receipt %s carries nonce %q, expected %q", row.ID, nonce, d.run.Nonce)
		}
		return &demoReply{EventID: row.ID, From: from, Nonce: nonce, Content: content}, nil
	}
	return nil, nil
}

// cleanupWithKeys closes the run-owned resources. It is called in every terminal
// state so a timeout never leaves an open demo Inbox behind.
func (d *demoDriver) cleanupWithKeys(run *demoRun) error {
	cleanup := d.cleanup(run)
	if cleanup.Complete {
		return nil
	}
	return errors.New("cleanup incomplete: " + cleanup.Detail)
}

// cleanup cancels the run-owned subscription, closes the run-owned Inboxes through
// the management surface, removes the token files and writes the owned state
// archive. It never deletes events: there is no history delete API, and adding one
// to tidy a demo is not allowed. The events stay bounded by retention.
func (d *demoDriver) cleanup(run *demoRun) *demoCleanup {
	cleanup := &demoCleanup{
		ClosedInboxes:     []string{},
		RemovedTokenFiles: []string{},
		HistoryDelete:     "unavailable: AMG has no history delete API; demo events stay inside the gateway retention window",
	}
	if run.URL == "" {
		cleanup.Detail = "run state has no gateway URL"
		run.Cleanup = cleanup
		return cleanup
	}
	failures := []string{}
	if run.SubscriptionID != "" {
		status, body, err := d.do(http.MethodDelete, "/api/v1/subscriptions/"+run.SubscriptionID, nil, nil)
		switch {
		case err != nil:
			failures = append(failures, "cancel subscription: "+err.Error())
		case status >= 300 && strings.Contains(string(body), "not found"):
			// A second cleanup after a successful one finds the subscription gone:
			// the operation is idempotent, and "already cancelled" is the outcome,
			// not a failure.
			cleanup.CancelledSubscription = run.SubscriptionID
		case status >= 300:
			failures = append(failures, fmt.Sprintf("cancel subscription -> %d %s", status, strings.TrimSpace(string(body))))
		default:
			cleanup.CancelledSubscription = run.SubscriptionID
		}
	}
	key, keyErr := d.managementKey()
	if keyErr != nil {
		failures = append(failures, "read management key: "+keyErr.Error())
	} else {
		for _, inbox := range []demoInbox{run.Delivery, run.Receipt} {
			if inbox.ID == "" {
				continue
			}
			path := fmt.Sprintf("/api/v1/apps/inbox/resources/%s/close", inbox.ID)
			status, body, err := d.do(http.MethodPost, path, []byte("{}"), map[string]string{"Authorization": "Bearer " + key})
			switch {
			case err != nil:
				failures = append(failures, fmt.Sprintf("close Inbox %s: %v", inbox.ID, err))
			case status >= 300:
				failures = append(failures, fmt.Sprintf("close Inbox %s -> %d %s", inbox.ID, status, strings.TrimSpace(string(body))))
			default:
				// Only a response that carries the closed state counts. A 200 that
				// did not close the resource is not a cleanup.
				var closed struct {
					Resource struct {
						ID     string `json:"id"`
						Status string `json:"status"`
					} `json:"resource"`
				}
				if json.Unmarshal(body, &closed) == nil && closed.Resource.Status == "closed" {
					cleanup.ClosedInboxes = append(cleanup.ClosedInboxes, inbox.ID)
				} else {
					failures = append(failures, fmt.Sprintf("close Inbox %s reported status %q", inbox.ID, closed.Resource.Status))
				}
			}
		}
	}
	// Every recorded Inbox must be confirmed closed, whatever else succeeded: an
	// active demo Inbox left behind is not a complete cleanup.
	closedSet := map[string]bool{}
	for _, id := range cleanup.ClosedInboxes {
		closedSet[id] = true
	}
	for _, inbox := range []demoInbox{run.Delivery, run.Receipt} {
		if inbox.ID != "" && !closedSet[inbox.ID] {
			failures = append(failures, fmt.Sprintf("Inbox %s is still not confirmed closed", inbox.ID))
		}
	}
	if run.RunSession != "" {
		// The run registered this session itself, so ending it is allowed. The
		// session under test is never touched here.
		status, body, err := d.do(http.MethodPost, "/api/v1/sessions/"+run.RunSession+"/end", []byte("{}"), nil)
		switch {
		case err != nil:
			failures = append(failures, "end the run-owned session: "+err.Error())
		case status >= 300 && !strings.Contains(string(body), "not found"):
			failures = append(failures, fmt.Sprintf("end the run-owned session -> %d %s", status, strings.TrimSpace(string(body))))
		default:
			cleanup.EndedSession = run.RunSession
		}
	}
	for _, tokenFile := range []string{run.Delivery.TokenFile, run.Receipt.TokenFile} {
		if tokenFile == "" {
			continue
		}
		if err := os.Remove(tokenFile); err == nil {
			cleanup.RemovedTokenFiles = append(cleanup.RemovedTokenFiles, tokenFile)
		} else if !os.IsNotExist(err) {
			failures = append(failures, "remove token file "+tokenFile+": "+err.Error())
		}
	}
	cleanup.Complete = len(failures) == 0
	if len(failures) > 0 {
		cleanup.Detail = strings.Join(failures, "; ")
	}
	archivePath := filepath.Join(d.stateDir, demoArchiveFileName)
	cleanup.Archive = archivePath
	archive := map[string]any{
		"run_id":            run.RunID,
		"session":           run.Session,
		"run_session":       run.RunSession,
		"state":             run.State,
		"expected_nonce":    run.Nonce,
		"delivery_inbox":    run.Delivery.ID,
		"delivery_channel":  run.Delivery.Channel,
		"receipt_inbox":     run.Receipt.ID,
		"receipt_channel":   run.Receipt.Channel,
		"subscription_id":   run.SubscriptionID,
		"delivery_event_id": run.DeliveryEventID,
		"reply_event_id":    run.ReplyEventID,
		"host_read":         run.HostRead,
		"cleanup":           cleanup,
		"archived_at":       time.Now().UTC(),
		"note":              "The demo Inboxes are closed and their receiver tokens removed. AMG has no history delete API, so the two demo events remain inside the gateway retention window; no user session, subscription other than the run's own, badge or event was cleared or deleted.",
	}
	if data, err := json.MarshalIndent(archive, "", "  "); err == nil {
		if err := os.WriteFile(archivePath, append(data, '\n'), 0o600); err != nil {
			cleanup.Archive = ""
			cleanup.Complete = false
			cleanup.Detail = strings.TrimSpace(cleanup.Detail + "; write archive: " + err.Error())
		}
	}
	run.Cleanup = cleanup
	run.UpdatedAt = time.Now().UTC()
	d.persistRun(run)
	return cleanup
}

// managementKey resolves the operator credential that the close action requires.
// The run never prints it.
func (d *demoDriver) managementKey() (string, error) {
	if d.keyFile != "" {
		data, err := os.ReadFile(d.keyFile)
		if err != nil {
			return "", err
		}
		key := strings.TrimSpace(string(data))
		if key == "" {
			return "", errors.New("management key file is empty")
		}
		return key, nil
	}
	dataDir := d.dataDir
	if dataDir == "" {
		if env := strings.TrimSpace(os.Getenv("AMG_DATA_DIR")); env != "" {
			dataDir = env
		} else if home, err := os.UserHomeDir(); err == nil {
			candidate := filepath.Join(home, ".amg", "data")
			if _, statErr := os.Stat(filepath.Join(candidate, api.ManagementKeyFileName)); statErr == nil {
				dataDir = candidate
			}
		}
	}
	if dataDir == "" {
		return "", errors.New("--data-dir (or AMG_DATA_DIR) is required to close the run-owned Inboxes")
	}
	return api.LoadManagementKey(dataDir)
}

// deliveryToken and receiptToken read the private token files this run wrote.
func (d *demoDriver) deliveryToken() (string, error) { return d.readToken(d.run.Delivery.TokenFile) }
func (d *demoDriver) receiptToken() (string, error)  { return d.readToken(d.run.Receipt.TokenFile) }

func (d *demoDriver) readToken(path string) (string, error) {
	if path == "" {
		return "", errors.New("receiver token file is not recorded")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("read receiver token file: %w", err)
	}
	token := strings.TrimSpace(string(data))
	if token == "" {
		return "", errors.New("receiver token file is empty")
	}
	return token, nil
}

// do performs one gateway request and returns its status and body.
func (d *demoDriver) do(method, path string, body []byte, headers map[string]string) (int, []byte, error) {
	req, err := http.NewRequest(method, d.url+path, bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	for name, value := range headers {
		if value != "" {
			req.Header.Set(name, value)
		}
	}
	resp, err := d.client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	payload, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, nil, err
	}
	return resp.StatusCode, payload, nil
}

// finish records one terminal (or awaiting) state and persists it.
func (d *demoDriver) finish(state, detail string) {
	d.run.State = state
	d.run.Detail = detail
	d.run.UpdatedAt = time.Now().UTC()
	d.persist()
}

func (d *demoDriver) persist() {
	if d.run != nil {
		d.persistRun(d.run)
	}
}

// persistRun writes the run state atomically so a status read never sees a
// half-written file.
func (d *demoDriver) persistRun(run *demoRun) {
	run.UpdatedAt = time.Now().UTC()
	data, err := json.MarshalIndent(run, "", "  ")
	if err != nil {
		return
	}
	path := filepath.Join(d.stateDir, demoRunFileName)
	f, err := os.CreateTemp(d.stateDir, demoRunFileName+".tmp-*")
	if err != nil {
		return
	}
	if _, err := f.Write(append(data, '\n')); err != nil {
		_ = f.Close()
		_ = os.Remove(f.Name())
		return
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(f.Name())
		return
	}
	_ = os.Chmod(f.Name(), 0o600)
	_ = os.Rename(f.Name(), path)
}

// loadDemoRun reads one run's persisted state.
func loadDemoRun(dir string) (*demoRun, error) {
	data, err := os.ReadFile(filepath.Join(dir, demoRunFileName))
	if err != nil {
		return nil, fmt.Errorf("read run state: %w", err)
	}
	var run demoRun
	if err := json.Unmarshal(data, &run); err != nil {
		return nil, fmt.Errorf("decode run state: %w", err)
	}
	if run.RunID == "" || run.Nonce == "" {
		return nil, errors.New("run state is incomplete: no run id or expected nonce")
	}
	return &run, nil
}

// report renders the machine JSON report of one run state.
func (run *demoRun) report(command string) demoReport {
	report := demoReport{
		Command:         "amg demo " + command,
		RunID:           run.RunID,
		State:           run.State,
		Detail:          run.Detail,
		Session:         run.Session,
		URL:             run.URL,
		RunSession:      run.RunSession,
		StateDir:        run.StateDir,
		ExpectedNonce:   run.Nonce,
		VerifiedNonce:   run.VerifiedNonce,
		HostRead:        run.HostRead,
		DeliveryEventID: run.DeliveryEventID,
		ReplyEventID:    run.ReplyEventID,
		ReplyFrom:       run.ReplyFrom,
		Delivery:        run.Delivery,
		Receipt:         run.Receipt,
		SubscriptionID:  run.SubscriptionID,
		Checks:          run.Checks,
		Cleanup:         run.Cleanup,
		StartedAt:       run.StartedAt,
		UpdatedAt:       run.UpdatedAt,
		Deadline:        run.Deadline,
	}
	if !run.StartedAt.IsZero() {
		end := time.Now().UTC()
		if !run.UpdatedAt.IsZero() {
			end = run.UpdatedAt
		}
		if end.Before(run.StartedAt) {
			end = run.StartedAt
		}
		report.ElapsedMillis = end.Sub(run.StartedAt).Milliseconds()
	}
	return report
}

func emitDemoReport(report demoReport, asJSON bool) {
	if asJSON {
		data, err := json.MarshalIndent(report, "", "  ")
		if err != nil {
			fmt.Fprintf(os.Stderr, "failed to encode demo report: %v\n", err)
			return
		}
		fmt.Println(string(data))
		return
	}
	fmt.Printf("demo %s: %s\n", report.RunID, report.State)
	if report.Detail != "" {
		fmt.Printf("  %s\n", report.Detail)
	}
	fmt.Printf("  session: %s\n  expected nonce: %s\n  host read: %v\n  reply: %s\n", report.Session, report.ExpectedNonce, report.HostRead, report.ReplyEventID)
	if report.Cleanup != nil {
		fmt.Printf("  cleanup complete: %v (closed %d Inbox instances, archive %s)\n", report.Cleanup.Complete, len(report.Cleanup.ClosedInboxes), report.Cleanup.Archive)
	}
}

// randomHex returns n random bytes as lowercase hex.
func randomHex(n int) string {
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		// A nonce that cannot be generated is never silently replaced with a
		// predictable value; the process has no safe continuation.
		panic("crypto/rand unavailable: " + err.Error())
	}
	return hex.EncodeToString(buf)
}

func truncateText(s string, n int) string {
	runes := []rune(strings.TrimSpace(s))
	if len(runes) <= n {
		return string(runes)
	}
	return string(runes[:n]) + "…"
}

func errText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
