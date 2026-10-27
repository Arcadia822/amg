package channels_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/arcadia/amg/examples/plugins/channels/internal/fakelark"
	"github.com/arcadia/amg/internal/api"
	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/plugin"
	"github.com/arcadia/amg/pkg/model"
)

// The acceptance suite drives the real gateway composition - the plugin registry,
// Core, the App scope and the tool boundary - with the real plugin process and the
// fake Feishu platform. Nothing in the channel is simulated: only the platform
// behind it is.
const (
	channelAppID     = "lark"
	channelSecret    = "acceptance-app-secret-do-not-log"
	runtimeID        = "rt_fake"
	channelHarness   = "omp"
	channelWorkspace = "/tmp/lark-channel-acceptance"
	// gatewayURL is what Core tells a Runtime to register a created session back to.
	gatewayURL = "http://127.0.0.1:18080"

	botOpenID      = "ou_bot_amg"
	otherBotOpenID = "ou_other_bot"

	// waitBudget bounds every observation in this suite. Every step is a real
	// process round trip, so the bound is generous but finite: a hang fails the test
	// instead of the suite.
	waitBudget = 20 * time.Second
)

// ---- module and binaries ----

// moduleRoot is this nested module's root: the directory holding its go.mod.
func moduleRoot(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("cannot locate the test source")
	}
	dir := filepath.Dir(file)
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("go.mod not found above the acceptance test")
		}
		dir = parent
	}
}

type channelBinaries struct {
	lark string
	tap  string
}

var (
	buildOnce sync.Once
	builtBins channelBinaries
	buildErr  error
)

// binariesFor builds the real plugin binary and the stream tap once per test run.
// Both are built from this module, so the process the gateway spawns is the one a
// user installs, not a test double.
func binariesFor(t *testing.T) channelBinaries {
	t.Helper()
	buildOnce.Do(func() {
		dir, err := os.MkdirTemp("", "amg-lark-acceptance-*")
		if err != nil {
			buildErr = fmt.Errorf("create binary dir: %w", err)
			return
		}
		root := moduleRoot(t)
		builtBins.lark = filepath.Join(dir, "lark")
		builtBins.tap = filepath.Join(dir, "plugintap")
		if out, err := runGo(root, "build", "-o", builtBins.lark, "./lark"); err != nil {
			buildErr = fmt.Errorf("build the lark plugin: %w\n%s", err, out)
			return
		}
		if out, err := runGo(root, "build", "-o", builtBins.tap, "./internal/plugintap"); err != nil {
			buildErr = fmt.Errorf("build plugintap: %w\n%s", err, out)
			return
		}
	})
	if buildErr != nil {
		t.Fatalf("%v", buildErr)
	}
	return builtBins
}

func runGo(dir string, args ...string) (string, error) {
	cmd := exec.Command("go", args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// writePluginManifest installs the App's own plugin.json with two edits: the
// command is the built binary (the shipped manifest runs `go run .`, which is not
// what a test should measure), and that binary is wrapped in plugintap so the
// protocol stream can be inspected afterwards. Everything else - schema, delivery,
// ask capability, credential and setting declarations - is the shipped document.
func writePluginManifest(t *testing.T, bins channelBinaries, stdoutLog, stderrLog string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(moduleRoot(t), "lark", "plugin.json"))
	if err != nil {
		t.Fatalf("read the shipped manifest: %v", err)
	}
	var manifest map[string]any
	if err := json.Unmarshal(raw, &manifest); err != nil {
		t.Fatalf("decode the shipped manifest: %v", err)
	}
	manifest["command"] = bins.tap
	manifest["args"] = []any{stdoutLog, stderrLog, bins.lark}
	encoded, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("encode the test manifest: %v", err)
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "plugin.json"), encoded, 0o644); err != nil {
		t.Fatalf("write the test manifest: %v", err)
	}
	return dir
}

// ---- vault ----

// testVault is the credential store Core and the registry share. The App secret
// exists only here and in the child environment the registry builds from it.
type testVault struct {
	mu     sync.Mutex
	values map[string]string
	kinds  map[string]string
}

func newTestVault() *testVault {
	return &testVault{values: map[string]string{}, kinds: map[string]string{}}
}

func (v *testVault) key(app, name string) string { return app + "\x00" + name }

// put stores one declared value. A missing value is what an operator who never ran
// `amg vault put` has.
func (v *testVault) put(app, name, kind, value string) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.values[v.key(app, name)] = value
	v.kinds[v.key(app, name)] = kind
}

func (v *testVault) Entries(_ context.Context, appID string) ([]model.VaultEntry, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	var out []model.VaultEntry
	for key := range v.values {
		app, name, _ := strings.Cut(key, "\x00")
		if app != appID {
			continue
		}
		out = append(out, model.VaultEntry{
			App: appID, Name: name, Kind: v.kinds[key], Rev: 1, UpdatedAt: time.Now().UTC(),
		})
	}
	return out, nil
}

func (v *testVault) Put(_ context.Context, appID, name, kind, value string, expectedRev uint64) (model.VaultEntry, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	actual := uint64(0)
	if _, ok := v.values[v.key(appID, name)]; ok {
		actual = 1
	}
	if actual != expectedRev {
		return model.VaultEntry{}, &model.VaultConflictError{App: appID, Name: name, Expected: expectedRev, Actual: actual}
	}
	v.values[v.key(appID, name)] = value
	v.kinds[v.key(appID, name)] = kind
	return model.VaultEntry{App: appID, Name: name, Kind: kind, Rev: actual + 1, UpdatedAt: time.Now().UTC()}, nil
}

func (v *testVault) Remove(_ context.Context, appID, name string, expectedRev uint64) (model.VaultEntry, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if _, ok := v.values[v.key(appID, name)]; !ok {
		return model.VaultEntry{}, model.ErrVaultUnknown
	}
	if expectedRev != 1 {
		return model.VaultEntry{}, &model.VaultConflictError{App: appID, Name: name, Expected: expectedRev, Actual: 1}
	}
	delete(v.values, v.key(appID, name))
	delete(v.kinds, v.key(appID, name))
	return model.VaultEntry{App: appID, Name: name, Rev: 2, UpdatedAt: time.Now().UTC()}, nil
}

func (v *testVault) Value(_ context.Context, appID, name string) (string, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	value, ok := v.values[v.key(appID, name)]
	if !ok {
		return "", model.ErrVaultUnknown
	}
	return value, nil
}

func (v *testVault) ResolveSpawnValues(_ context.Context, refs []model.VaultRef) (map[string]string, []model.VaultRef, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	values := make(map[string]string, len(refs))
	var absent []model.VaultRef
	for _, ref := range refs {
		value, ok := v.values[v.key(ref.App, ref.Name)]
		if !ok {
			absent = append(absent, ref)
			continue
		}
		values[ref.Env] = value
	}
	return values, absent, nil
}

// ---- runtime double ----

// fakeRuntime is the Runtime boundary the launch path talks to. It is the one
// non-real piece of the gateway side: starting a coding Harness on a machine is out
// of scope for a platform acceptance, so this records the creation request and then
// registers the session the way a Harness would. Registration against the trigger is
// what makes the AMG session authoritative, and the suite asserts exactly that.
type fakeRuntime struct {
	mu       sync.Mutex
	svc      *core.Service
	requests []model.RuntimeCreateRequest
	sessions map[string]string
	register bool
}

func (r *fakeRuntime) bind(svc *core.Service) {
	r.mu.Lock()
	r.svc = svc
	r.mu.Unlock()
}

func (r *fakeRuntime) Runtime(id string) (model.RuntimeSpec, bool) {
	if id != runtimeID {
		return model.RuntimeSpec{}, false
	}
	return model.RuntimeSpec{
		ID: id, Name: "Fake Runtime", Harnesses: []string{channelHarness}, Enabled: true, Online: true,
	}, true
}

func (r *fakeRuntime) Runtimes() []model.RuntimeSpec {
	spec, _ := r.Runtime(runtimeID)
	return []model.RuntimeSpec{spec}
}

func (r *fakeRuntime) CreateRuntimeSession(_ context.Context, req model.RuntimeCreateRequest) (model.RuntimeCreateResult, error) {
	r.mu.Lock()
	r.requests = append(r.requests, req)
	svc, register := r.svc, r.register
	r.mu.Unlock()

	if !register || svc == nil {
		return model.RuntimeCreateResult{
			Status:     model.RuntimeStatusCreated,
			SessionRef: "rt-" + req.RequestID,
			Entry:      json.RawMessage(`{"kind":"url","url":"https://runtime.example/session/1"}`),
		}, nil
	}
	sessionID := "sess_launched_" + req.RequestID
	if _, err := svc.RegisterSession(context.Background(), model.Subscriber{
		ID: sessionID, Title: "Launched by the fake runtime",
		Harness: req.Harness, Workspace: req.Workspace, TriggerID: req.TriggerID,
	}); err != nil {
		return model.RuntimeCreateResult{}, err
	}
	r.mu.Lock()
	if r.sessions == nil {
		r.sessions = map[string]string{}
	}
	r.sessions[req.RequestID] = sessionID
	r.mu.Unlock()
	return model.RuntimeCreateResult{
		Status:     model.RuntimeStatusCreated,
		SessionRef: "rt-" + req.RequestID,
		Entry:      json.RawMessage(`{"kind":"url","url":"https://runtime.example/session/1"}`),
	}, nil
}

func (r *fakeRuntime) RuntimeRequestStatus(_ context.Context, runtimeIDArg, requestID string) (model.RuntimeCreateResult, error) {
	return model.RuntimeCreateResult{Status: model.RuntimeStatusUnknown}, nil
}

func (r *fakeRuntime) creationRequests() []model.RuntimeCreateRequest {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]model.RuntimeCreateRequest(nil), r.requests...)
}

func (r *fakeRuntime) sessionFor(requestID string) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.sessions[requestID]
}

// ---- environment ----

// env is one live gateway with the channel App installed and connected.
type env struct {
	t         *testing.T
	fake      *fakelark.Server
	vault     *testVault
	svc       *core.Service
	registry  *plugin.Registry
	runtimes  *fakeRuntime
	tools     *api.Tools
	stdoutLog string
	stderrLog string

	closeOnce sync.Once
}

func newEnv(t *testing.T) *env {
	t.Helper()
	bins := binariesFor(t)
	fake := fakelark.New(t)
	// The fake platform reports the bot this App runs as; a declared
	// lark/bot_open_id is deliberately absent so the platform lookup is exercised.
	fake.SetBotOpenID(botOpenID)

	dataDir := t.TempDir()
	vault := newTestVault()
	vault.put(channelAppID, "app_id", model.VaultKindSetting, "cli_acceptance")
	vault.put(channelAppID, "app_secret", model.VaultKindCredential, channelSecret)
	vault.put(channelAppID, "domain", model.VaultKindSetting, fake.URL())

	stdoutLog := filepath.Join(t.TempDir(), "plugin-stdout.log")
	stderrLog := filepath.Join(t.TempDir(), "plugin-stderr.log")
	manifestDir := writePluginManifest(t, bins, stdoutLog, stderrLog)

	ctx := context.Background()
	registry, err := plugin.New(ctx, plugin.Options{DataDir: dataDir, Vault: vault})
	if err != nil {
		t.Fatalf("create the plugin registry: %v", err)
	}
	t.Cleanup(func() { _ = registry.Close() })
	if err := registry.Install(ctx, manifestDir); err != nil {
		t.Fatalf("install the lark plugin: %v", err)
	}

	runtimes := &fakeRuntime{register: true}
	svc, err := core.New(ctx, core.Options{
		DataDir:         dataDir,
		Catalog:         registry,
		AppAuthorizer:   registry,
		MessageComposer: registry,
		Asker:           registry,
		Runtimes:        runtimes,
		Vault:           vault,
		GatewayURL:      gatewayURL,
	})
	if err != nil {
		t.Fatalf("create Core: %v", err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	runtimes.bind(svc)
	registry.Activate(svc)

	if err := fake.WaitForConnection(waitBudget); err != nil {
		t.Fatalf("the plugin never opened its long connection: %v", err)
	}
	e := &env{
		t: t, fake: fake, vault: vault, svc: svc, registry: registry, runtimes: runtimes,
		tools:     &api.Tools{Core: svc, Catalog: registry},
		stdoutLog: stdoutLog, stderrLog: stderrLog,
	}
	t.Cleanup(e.close)
	return e
}

// close stops the plugin process first (the registry owns it), then the gateway.
// Reading the tapped streams is only meaningful after the process has exited.
func (e *env) close() {
	e.closeOnce.Do(func() {
		if e.registry != nil {
			if err := e.registry.Close(); err != nil {
				e.t.Logf("close the plugin registry: %v", err)
			}
		}
		if e.svc != nil {
			if err := e.svc.Close(); err != nil {
				e.t.Logf("close Core: %v", err)
			}
		}
	})
}

// ---- gateway-facing helpers ----

func (e *env) session(t *testing.T, id string) string {
	t.Helper()
	if _, err := e.svc.RegisterSession(context.Background(), model.Subscriber{
		ID: id, Title: id, Harness: channelHarness, Workspace: channelWorkspace,
	}); err != nil {
		t.Fatalf("register session %s: %v", id, err)
	}
	return id
}

// listener registers a session that follows every channel event without being
// notified: the silent-audience case. Its badge is the red dot.
func (e *env) listener(t *testing.T) string {
	t.Helper()
	const id = "sess_lark_listener"
	e.session(t, id)
	if _, err := e.svc.CreateSubscription(context.Background(), model.Subscription{
		App: channelAppID, Mode: model.SubscriptionModeInSession,
		CreatedBySessionID: id, Enabled: true,
	}); err != nil {
		t.Fatalf("subscribe the listener: %v", err)
	}
	return id
}

// waker registers the stable Agent that owns the new-session subscription: one
// session per event whose type is message.mention, which is only produced when this
// App's own bot is addressed.
func (e *env) waker(t *testing.T) string {
	t.Helper()
	const agentID = "agent_lark_waker"
	ctx := context.Background()
	if err := e.svc.PutAgent(ctx, model.Subscriber{ID: agentID, Title: "Lark Waker"}, model.AgentSettings{
		Runtime: runtimeID, Harness: channelHarness, Workspace: channelWorkspace,
	}); err != nil {
		t.Fatalf("register the waker agent: %v", err)
	}
	if _, err := e.svc.CreateSubscription(ctx, model.Subscription{
		App: channelAppID, Mode: model.SubscriptionModeNewSession, OwnerID: agentID,
		Filters: typeCondition("message.mention"), Enabled: true,
		NewSessionSetup: &model.NewSessionSetup{
			Runtime:     runtimeID,
			Instruction: "answer the feishu mention",
		},
	}); err != nil {
		t.Fatalf("create the new-session subscription: %v", err)
	}
	return agentID
}

func typeCondition(eventType string) []model.Condition {
	raw, err := json.Marshal(eventType)
	if err != nil {
		panic(err)
	}
	return []model.Condition{{Path: "type", Op: "eq", Value: raw}}
}

func (e *env) accessContext(sessionID string) context.Context {
	return model.WithAccessContext(context.Background(), model.AccessContext{SessionID: sessionID})
}

func (e *env) events(t *testing.T, sessionID string) []model.EventRow {
	t.Helper()
	page, err := e.svc.Events(e.accessContext(sessionID), sessionID, channelAppID, "", 100)
	if err != nil {
		t.Fatalf("read the channel events: %v", err)
	}
	return page.Events
}

func (e *env) detail(t *testing.T, sessionID, eventID string) model.EventDetail {
	t.Helper()
	detail, err := e.svc.Detail(e.accessContext(sessionID), sessionID, eventID, false)
	if err != nil {
		t.Fatalf("read event %s: %v", eventID, err)
	}
	return detail
}

// larkData is the data.* payload this App publishes, reduced to what the suite
// asserts on.
type larkData struct {
	ChatID      string `json:"chat_id"`
	ChatType    string `json:"chat_type"`
	ThreadID    string `json:"thread_id"`
	Sender      string `json:"sender"`
	MentionsBot bool   `json:"mentions_bot"`
	MessageID   string `json:"message_id"`
	RootID      string `json:"root_id"`
	Text        string `json:"text"`
	Answer      *struct {
		OptionID  string `json:"option_id"`
		Text      string `json:"text"`
		Responder string `json:"responder"`
		Via       string `json:"via"`
	} `json:"answer"`
}

func decodeData(t *testing.T, detail model.EventDetail) larkData {
	t.Helper()
	var data larkData
	if err := json.Unmarshal(detail.Event.Data, &data); err != nil {
		t.Fatalf("decode the event data: %v", err)
	}
	return data
}

// eventForMessage finds the event one platform message produced, by its own id.
func (e *env) eventForMessage(t *testing.T, sessionID, messageID string) (model.EventDetail, bool) {
	t.Helper()
	for _, row := range e.events(t, sessionID) {
		detail := e.detail(t, sessionID, row.ID)
		if decodeData(t, detail).MessageID == messageID {
			return detail, true
		}
	}
	return model.EventDetail{}, false
}

func (e *env) waitEventForMessage(t *testing.T, sessionID, messageID string) model.EventDetail {
	t.Helper()
	var found model.EventDetail
	waitFor(t, "the event of platform message "+messageID, func() bool {
		detail, ok := e.eventForMessage(t, sessionID, messageID)
		if ok {
			found = detail
		}
		return ok
	})
	return found
}

func (e *env) countEvents(t *testing.T, sessionID string, match func(model.EventRow) bool) int {
	t.Helper()
	count := 0
	for _, row := range e.events(t, sessionID) {
		if match(row) {
			count++
		}
	}
	return count
}

func (e *env) unread(t *testing.T, sessionID string) int {
	t.Helper()
	badges, err := e.svc.Apps(e.accessContext(sessionID), sessionID)
	if err != nil {
		t.Fatalf("read the App badges: %v", err)
	}
	for _, badge := range badges {
		if badge.App.ID == channelAppID {
			return badge.UnreadCount
		}
	}
	return 0
}

func (e *env) notifications(t *testing.T, sessionID string) []model.Notification {
	t.Helper()
	list, err := e.svc.Notifications(e.accessContext(sessionID), sessionID)
	if err != nil {
		t.Fatalf("read notifications: %v", err)
	}
	return list
}

func (e *env) triggers(t *testing.T, agentID string) []model.Trigger {
	t.Helper()
	list, err := e.svc.Triggers(context.Background(), agentID)
	if err != nil {
		t.Fatalf("read triggers: %v", err)
	}
	return list
}

func (e *env) waitTrigger(t *testing.T, agentID string, match func(model.Trigger) bool) model.Trigger {
	t.Helper()
	var found model.Trigger
	waitFor(t, "the launch trigger", func() bool {
		for _, trigger := range e.triggers(t, agentID) {
			if match(trigger) {
				found = trigger
				return true
			}
		}
		return false
	})
	return found
}

// ---- question helpers ----

// callAsk drives the real amg_ask tool with one argument object and returns the
// question state it answered with.
func (e *env) callAsk(t *testing.T, sessionID string, args map[string]any) (model.AskState, error) {
	t.Helper()
	raw, err := json.Marshal(args)
	if err != nil {
		t.Fatalf("marshal amg_ask arguments: %v", err)
	}
	result, err := e.tools.Call(context.Background(), sessionID, "amg_ask", raw)
	if err != nil {
		return model.AskState{}, err
	}
	state, ok := result.(model.AskState)
	if !ok {
		t.Fatalf("amg_ask returned %T, want model.AskState", result)
	}
	return state, nil
}

// askState reads one question through amg_ask's read form, which is the same
// durable state the asking agent sees.
func (e *env) askState(t *testing.T, sessionID, ref string) model.AskState {
	t.Helper()
	state, err := e.callAsk(t, sessionID, map[string]any{"correlation_id": ref})
	if err != nil {
		t.Fatalf("read question %s: %v", ref, err)
	}
	return state
}

func (e *env) waitAskStatus(t *testing.T, sessionID, ref, want string) model.AskState {
	t.Helper()
	var found model.AskState
	waitFor(t, "question "+ref+" to become "+want, func() bool {
		state, err := e.callAsk(t, sessionID, map[string]any{"correlation_id": ref})
		if err != nil {
			return false
		}
		if state.Status == want {
			found = state
			return true
		}
		return false
	})
	return found
}

// ask asks one question the way an agent does: through amg_ask.
func (e *env) ask(t *testing.T, sessionID, target, question string, options ...model.AskOption) model.AskState {
	t.Helper()
	args := map[string]any{
		"app": channelAppID, "target": target, "question": question,
	}
	if len(options) > 0 {
		args["options"] = options
	}
	state, err := e.callAsk(t, sessionID, args)
	if err != nil {
		t.Fatalf("ask through amg_ask: %v", err)
	}
	return state
}

// cardValue is what a button click carries back: the question correlation and the
// option id, and nothing else.
func cardValue(correlation, optionID string) map[string]any {
	return map[string]any{"amg_cor": correlation, "opt": optionID}
}

func (e *env) pushCard(t *testing.T, messageID, chatID, operator string, value map[string]any) {
	t.Helper()
	if err := e.fake.PushCardAction(fakelark.CardAction{
		MessageID: messageID, ChatID: chatID, Operator: operator, Value: value,
	}); err != nil {
		t.Fatalf("push a card action: %v", err)
	}
}

func (e *env) pushMessage(t *testing.T, msg fakelark.Message) {
	t.Helper()
	if err := e.fake.PushMessage(msg); err != nil {
		t.Fatalf("push platform message %s: %v", msg.MessageID, err)
	}
}

// awaitAck waits for the plugin to acknowledge one more frame, which is the proof
// that the platform's frame was handled instead of merely written to the socket.
func (e *env) awaitAck(t *testing.T, before int) {
	t.Helper()
	waitFor(t, "the plugin to acknowledge the pushed frame", func() bool {
		return len(e.fake.Acks()) > before
	})
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(waitBudget)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out after %s waiting for %s", waitBudget, what)
}

func mustRead(t *testing.T, path string) string {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return string(raw)
}
