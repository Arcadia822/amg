package plugin_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/arcadia/amg/internal/api"
	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/plugin"
	"github.com/arcadia/amg/pkg/model"
)

const probeSchemaJSON = `{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "title": "ProbeEvent",
  "type": "object",
  "properties": {"type": {"type": "string", "enum": ["probe.event"]}}
}`

func repoRoot(t *testing.T) string {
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
			t.Fatal("go.mod not found above the test")
		}
		dir = parent
	}
}

// buildPluginBinary builds one main package of this module into a temp binary.
func buildPluginBinary(t *testing.T, pkgPath, name string) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), name)
	cmd := exec.Command("go", "build", "-o", bin, pkgPath)
	cmd.Dir = repoRoot(t)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build %s: %v\n%s", pkgPath, err, out)
	}
	return bin
}

// writeManifest materialises one plugin.json directory for a built binary.
func writeManifest(t *testing.T, id, command, schema string, env map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	envJSON := "{}"
	if len(env) > 0 {
		raw, err := json.Marshal(env)
		if err != nil {
			t.Fatalf("marshal manifest env: %v", err)
		}
		envJSON = string(raw)
	}
	manifest := fmt.Sprintf(`{
  "id": %q,
  "name": %q,
  "version": "1.0.0",
  "protocol_version": 1,
  "command": %q,
  "env": %s,
  "apps": [{"id": %q, "name": %q, "schema": %s, "delivery": {"modes": ["in-session"], "default_mode": "in-session"}}]
}`, id, id, command, envJSON, id, id, schema)
	if err := os.WriteFile(filepath.Join(dir, "plugin.json"), []byte(manifest), 0o644); err != nil {
		t.Fatalf("write plugin manifest: %v", err)
	}
	return dir
}

type sdkEnv struct {
	tools    *api.Tools
	svc      *core.Service
	registry *plugin.Registry
	session  model.Subscriber
	lateFile string
}

// newSDKEnv builds the real registry, Core and tool boundary, installs the
// probe plugin and activates App scopes the same way the serve wiring does.
func newSDKEnv(t *testing.T) *sdkEnv {
	t.Helper()
	ctx := context.Background()
	bin := buildPluginBinary(t, "./internal/plugin/testdata/sdkprobe", "sdkprobe")
	lateFile := filepath.Join(t.TempDir(), "late-use.json")
	manifestDir := writeManifest(t, "sdkprobe", bin, probeSchemaJSON, map[string]string{
		"SDKPROBE_LATE_FILE": lateFile,
	})

	dir := t.TempDir()
	registry, err := plugin.New(ctx, plugin.Options{
		DataDir:           dir,
		ReservedToolNames: api.BuiltinToolNames(),
	})
	if err != nil {
		t.Fatalf("create registry: %v", err)
	}
	t.Cleanup(func() { _ = registry.Close() })
	if err := registry.Install(ctx, manifestDir); err != nil {
		t.Fatalf("install probe plugin: %v", err)
	}
	svc, err := core.New(ctx, core.Options{
		DataDir:         dir,
		Catalog:         registry,
		AppAuthorizer:   registry,
		MessageComposer: registry,
	})
	if err != nil {
		t.Fatalf("create core: %v", err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	registry.Activate(svc)
	session, err := svc.RegisterSession(ctx, model.Subscriber{
		ID: "sess_sdk", Title: "SDK Probe Session", Harness: "omp", Workspace: "/tmp/sdkprobe",
	})
	if err != nil {
		t.Fatalf("register session: %v", err)
	}
	return &sdkEnv{
		tools:    &api.Tools{Core: svc, Catalog: registry},
		svc:      svc,
		registry: registry,
		session:  session,
		lateFile: lateFile,
	}
}

func (e *sdkEnv) call(t *testing.T, ctx context.Context, name string, args any) (map[string]any, error) {
	t.Helper()
	raw, err := json.Marshal(args)
	if err != nil {
		t.Fatalf("marshal %s args: %v", name, err)
	}
	result, err := e.tools.Call(ctx, e.session.ID, name, raw)
	if err != nil {
		return nil, err
	}
	obj, ok := result.(map[string]any)
	if !ok {
		t.Fatalf("expected an object result from %s, got %T", name, result)
	}
	return obj, nil
}

func (e *sdkEnv) eventsPage(t *testing.T, appID string) model.EventPage {
	t.Helper()
	readCtx := model.WithAccessContext(context.Background(), model.AccessContext{SessionID: e.session.ID})
	page, err := e.svc.Events(readCtx, e.session.ID, appID, "", 100)
	if err != nil {
		t.Fatalf("read %s events: %v", appID, err)
	}
	return page
}

func (e *sdkEnv) awaitEvent(t *testing.T, appID string, match func(model.EventRow) bool) model.EventRow {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for _, row := range e.eventsPage(t, appID).Events {
			if match(row) {
				return row
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("no matching %s event within the deadline", appID)
	return model.EventRow{}
}

// wireField returns the JSON text one field of a tool result carries. Tests
// compare that text instead of the Go type the gateway decoded into, so the
// assertion pins what the caller receives rather than an incidental float64.
func wireField(t *testing.T, result map[string]any, field string) string {
	t.Helper()
	raw, err := json.Marshal(result)
	if err != nil {
		t.Fatalf("marshal tool result: %v", err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatalf("re-read tool result %s: %v", raw, err)
	}
	return string(fields[field])
}

// TestSDKProbeStateReadCommitConflictAndBound drives ctx.state.read and
// ctx.state.commit through a real plugin process: absent documents, CAS
// revisions, typed conflicts, payloads past the old 64KiB scanner bound, and
// the MaxDocBytes refusal.
func TestSDKProbeStateReadCommitConflictAndBound(t *testing.T) {
	env := newSDKEnv(t)
	ctx := context.Background()

	read, err := env.call(t, ctx, "probe_state", map[string]string{"action": "read", "doc": "journal.json"})
	if err != nil {
		t.Fatalf("read absent document: %v", err)
	}
	if wireField(t, read, "revision") != "0" || read["payload"] != "" {
		t.Fatalf("expected an absent document, got %+v", read)
	}

	commit, err := env.call(t, ctx, "probe_state", map[string]string{
		"action": "commit", "doc": "journal.json", "payload": `{"step":1}`,
	})
	if err != nil {
		t.Fatalf("commit document: %v", err)
	}
	if wireField(t, commit, "revision") != "1" {
		t.Fatalf("expected revision 1, got %+v", commit)
	}

	read, err = env.call(t, ctx, "probe_state", map[string]string{"action": "read", "doc": "journal.json"})
	if err != nil {
		t.Fatalf("read committed document: %v", err)
	}
	if read["payload"] != `{"step":1}` {
		t.Fatalf("expected the committed payload, got %+v", read)
	}

	conflict, err := env.call(t, ctx, "probe_state", map[string]string{"action": "conflict", "doc": "cas.json"})
	if err != nil {
		t.Fatalf("force conflict: %v", err)
	}
	if wireField(t, conflict, "expected") != "0" || wireField(t, conflict, "actual") != "1" || conflict["doc"] != "cas.json" {
		t.Fatalf("expected a typed conflict with its revisions, got %+v", conflict)
	}

	big, err := env.call(t, ctx, "probe_state", map[string]string{"action": "bigdoc", "doc": "big.json"})
	if err != nil {
		t.Fatalf("commit 70KiB document: %v", err)
	}
	if wireField(t, big, "revision") != "1" {
		t.Fatalf("expected the 70KiB document to commit, got %+v", big)
	}

	over, err := env.call(t, ctx, "probe_state", map[string]string{
		"action": "bigdoc", "doc": "over.json", "payload": fmt.Sprint(model.MaxDocBytes + 1024),
	})
	if err != nil {
		t.Fatalf("oversized commit should surface as a tool result, got transport error: %v", err)
	}
	if msg, _ := over["error"].(string); msg == "" {
		t.Fatalf("expected the payload bound to refuse the document, got %+v", over)
	}
}

// TestSDKProbeSubscribePublishAndNormalize drives ctx.subscribe plus
// ctx.publish and proves the same plugin's normalize callback refined the
// admitted event.
func TestSDKProbeSubscribePublishAndNormalize(t *testing.T) {
	env := newSDKEnv(t)
	result, err := env.call(t, context.Background(), "probe_publish", map[string]string{"note": "hello"})
	if err != nil {
		t.Fatalf("publish through tool scope: %v", err)
	}
	eventID, _ := result["event_id"].(string)
	if eventID == "" {
		t.Fatalf("expected an event id, got %+v", result)
	}
	if result["created_by_app"] != "sdkprobe" {
		t.Fatalf("expected created_by_app=sdkprobe, got %+v", result)
	}
	if result["owner_id"] != env.session.ID || result["session_id"] != env.session.ID {
		t.Fatalf("expected the subscription owned by the registered session, got %+v", result)
	}
	if result["event_app_id"] != "sdkprobe" {
		t.Fatalf("expected the event stamped with its App, got %+v", result)
	}

	row := env.awaitEvent(t, "sdkprobe", func(row model.EventRow) bool { return row.ID == eventID })
	if !strings.Contains(row.Summary.Title, "normalized:probe.event") {
		t.Fatalf("expected the plugin normalize callback to set the summary, got %q", row.Summary.Title)
	}

	subs, err := env.svc.SubscriptionsForSubscriber(context.Background(), env.session.ID)
	if err != nil {
		t.Fatalf("list caller subscriptions: %v", err)
	}
	found := false
	for _, sub := range subs {
		if sub.ID == result["subscription_id"] && sub.CreatedByApp == "sdkprobe" {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected the created subscription to be queryable, got %+v", subs)
	}
}

// TestSDKProbeBackgroundPublishAndReleasedScope proves two things from one
// real process: the long-lived App scope publishes queued work in the
// background, and a tool scope that already returned cannot be used again.
func TestSDKProbeBackgroundPublishAndReleasedScope(t *testing.T) {
	env := newSDKEnv(t)
	ctx := context.Background()

	// A delivered read is per-subscriber, so the caller first follows the App:
	// this also proves the tool scope's own publish path is independent of the
	// background one below.
	if _, err := env.call(t, ctx, "probe_publish", map[string]string{"note": "foreground"}); err != nil {
		t.Fatalf("subscribe and publish: %v", err)
	}
	env.awaitEvent(t, "sdkprobe", func(row model.EventRow) bool {
		return strings.Contains(row.Summary.Title, "normalized:probe.event")
	})
	before := len(env.eventsPage(t, "sdkprobe").Events)

	// Queue work for the long-lived App scope and prove it was consumed: the
	// outbox returns to the empty revision, and a second matching event is
	// delivered to the subscribed caller.
	queued := model.Event{
		AppID:      "sdkprobe",
		Type:       "probe.event",
		OccurredAt: time.Now().UTC(),
		Data:       json.RawMessage(`{"note":"background"}`),
	}
	payload, err := json.Marshal([]model.Event{queued})
	if err != nil {
		t.Fatalf("marshal outbox: %v", err)
	}
	commit, err := env.call(t, ctx, "probe_state", map[string]string{
		"action": "commit", "doc": "outbox.json", "payload": string(payload),
	})
	if err != nil || wireField(t, commit, "revision") != "1" {
		t.Fatalf("queue background work: %+v err=%v", commit, err)
	}
	deadline := time.Now().Add(10 * time.Second)
	drained := false
	for time.Now().Before(deadline) {
		read, err := env.call(t, ctx, "probe_state", map[string]string{"action": "read", "doc": "outbox.json"})
		if err == nil && read["payload"] == "[]" {
			drained = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !drained {
		t.Fatal("the background worker never drained the queued event")
	}
	for time.Now().Before(deadline) {
		if len(env.eventsPage(t, "sdkprobe").Events) > before {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if got := len(env.eventsPage(t, "sdkprobe").Events); got <= before {
		t.Fatalf("expected the background event to be delivered, event count stayed at %d", got)
	}

	// The late-use tool returns immediately and then keeps using its scope. The
	// gateway must refuse that use, and the refusal is what the App reports.
	if _, err := env.call(t, ctx, "probe_late_use", map[string]string{}); err != nil {
		t.Fatalf("schedule late use: %v", err)
	}
	deadline = time.Now().Add(5 * time.Second)
	var outcome []byte
	for time.Now().Before(deadline) {
		outcome, err = os.ReadFile(env.lateFile)
		if err == nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("late-use side channel was never written: %v", err)
	}
	if !strings.Contains(string(outcome), model.ErrToolCallEnded.Error()) {
		t.Fatalf("expected the released scope to be refused with %q, got %s", model.ErrToolCallEnded, outcome)
	}
}

// TestSDKProbeCallbackLaneWhileToolsSaturated saturates the plugin's tool lane
// and proves normalize callbacks still complete: an event admitted while every
// tool worker is blocked must still be normalized by the same plugin.
func TestSDKProbeCallbackLaneWhileToolsSaturated(t *testing.T) {
	env := newSDKEnv(t)
	blockCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var wg sync.WaitGroup
	errs := make(chan error, 48)
	for range 48 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := env.call(t, blockCtx, "probe_block", map[string]string{})
			errs <- err
		}()
	}
	// Give the calls time to occupy the tool lane.
	time.Sleep(300 * time.Millisecond)

	event, err := env.svc.Ingest(context.Background(), model.Event{
		AppID:      "sdkprobe",
		Type:       "probe.event",
		OccurredAt: time.Now().UTC(),
		Data:       json.RawMessage(`{"note":"callback-lane"}`),
	})
	if err != nil {
		t.Fatalf("ingest while tool lanes are saturated: %v", err)
	}
	if !strings.Contains(event.Summary.Title, "normalized:probe.event") {
		t.Fatalf("expected normalize to complete while tool lanes are busy, got %q", event.Summary.Title)
	}

	cancel()
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("blocked tool calls did not settle after cancellation")
	}
	close(errs)
	for err := range errs {
		if err == nil {
			continue
		}
		if !strings.Contains(err.Error(), "context canceled") && !strings.Contains(err.Error(), "plugin busy") {
			t.Fatalf("unexpected blocked-call failure: %v", err)
		}
	}
}

// TestSDKProbeSessionFactsThroughStdio drives ctx.session.facts through a real
// plugin process and the real gateway handler: the fact Core holds for the
// registered session comes back over the wire, the same call refuses an unknown
// id instead of inventing a fact, and the M7 methods without a transport method
// stay refused rather than answering an empty result.
func TestSDKProbeSessionFactsThroughStdio(t *testing.T) {
	env := newSDKEnv(t)
	result, err := env.call(t, context.Background(), "probe_facts", map[string]any{
		"ids": []string{env.session.ID, "sess_missing"},
	})
	if err != nil {
		t.Fatalf("read session facts: %v", err)
	}
	facts, ok := result["facts"].([]any)
	if !ok || len(facts) != 1 {
		t.Fatalf("expected exactly the registered session's fact, got %+v", result["facts"])
	}
	fact, ok := facts[0].(map[string]any)
	if !ok {
		t.Fatalf("expected an object fact, got %T", facts[0])
	}
	if fact["session_id"] != env.session.ID {
		t.Fatalf("expected the registered session, got %+v", fact)
	}
	if fact["status"] != "active" {
		t.Fatalf("expected the persisted active status, got %+v", fact)
	}
	if online, ok := fact["endpoint_online"].(bool); !ok || online {
		t.Fatalf("a session without a notification stream is not online, got %+v", fact)
	}

	rulesErr, _ := result["rules_error"].(string)
	if !strings.Contains(rulesErr, model.ErrForbidden.Error()) {
		t.Fatalf("receiver rules have no stdio method and must refuse, got %q", rulesErr)
	}
}

// TestSDKProbeRestartKeepsDocuments proves a document committed by one process
// generation survives a disable/enable cycle, and that the restarted process
// routes tool calls again.
func TestSDKProbeRestartKeepsDocuments(t *testing.T) {
	env := newSDKEnv(t)
	ctx := context.Background()
	commit, err := env.call(t, ctx, "probe_state", map[string]string{
		"action": "commit", "doc": "durable.json", "payload": `{"v":1}`,
	})
	if err != nil || wireField(t, commit, "revision") != "1" {
		t.Fatalf("commit before restart: %+v err=%v", commit, err)
	}

	if err := env.registry.SetEnabled(ctx, "sdkprobe", false); err != nil {
		t.Fatalf("disable plugin: %v", err)
	}
	if err := env.registry.SetEnabled(ctx, "sdkprobe", true); err != nil {
		t.Fatalf("enable plugin: %v", err)
	}

	read, err := env.call(t, ctx, "probe_state", map[string]string{"action": "read", "doc": "durable.json"})
	if err != nil {
		t.Fatalf("read after restart: %v", err)
	}
	if wireField(t, read, "revision") != "1" || read["payload"] != `{"v":1}` {
		t.Fatalf("expected the document to survive the restart, got %+v", read)
	}
}

// TestSDKProbeParallelRequestIDs runs many calls at once, each of which also
// issues reverse requests, so host and plugin id spaces are exercised
// simultaneously.
func TestSDKProbeParallelRequestIDs(t *testing.T) {
	env := newSDKEnv(t)
	var wg sync.WaitGroup
	errs := make(chan error, 20)
	for i := range 20 {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			if n%2 == 0 {
				_, err := env.call(t, context.Background(), "probe_state", map[string]string{"action": "read", "doc": "parallel.json"})
				errs <- err
				return
			}
			_, err := env.call(t, context.Background(), "probe_publish", map[string]string{"note": fmt.Sprintf("parallel-%d", n)})
			errs <- err
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("parallel call failed: %v", err)
		}
	}
}

// TestExternalModuleBuildsAndServes proves the public SDK is usable outside
// this module: an independent Go module imports pkg/plugin + pkg/model, builds
// without any internal import, and the gateway drives it as a real plugin.
func TestExternalModuleBuildsAndServes(t *testing.T) {
	root := repoRoot(t)
	moduleDir := t.TempDir()
	goMod := fmt.Sprintf(`module example.com/thirdparty/logger

go 1.27.0

require github.com/arcadia/amg v0.0.0

replace github.com/arcadia/amg => %s
`, root)
	if err := os.WriteFile(filepath.Join(moduleDir, "go.mod"), []byte(goMod), 0o644); err != nil {
		t.Fatalf("write external go.mod: %v", err)
	}
	const mainSrc = `package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"

	"github.com/arcadia/amg/pkg/model"
	"github.com/arcadia/amg/pkg/plugin"
)

var schema = json.RawMessage(` + "`" + `{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "title": "ThirdPartyEvent",
  "type": "object",
  "properties": {"type": {"type": "string", "enum": ["thirdparty.log"]}}
}` + "`" + `)

func main() {
	h := &plugin.Handlers{
		Apps: []plugin.App{{
			ID: "thirdparty", Name: "Third Party", Schema: schema,
			Delivery: model.AppDelivery{
				Modes:       []string{model.SubscriptionModeInSession},
				DefaultMode: model.SubscriptionModeInSession,
			},
			Tools: []plugin.Tool{{
				Name: "thirdparty_log",
				InputSchema: map[string]any{"type": "object", "properties": map[string]any{}},
				Handler: func(ctx context.Context, scope model.ToolCallScope, _ json.RawMessage) (any, error) {
					event, err := scope.Publish(ctx, model.Event{
						AppID: "thirdparty", Type: "thirdparty.log",
						Data: json.RawMessage(` + "`" + `{"from":"external-module"}` + "`" + `),
					})
					if err != nil {
						return nil, err
					}
					return map[string]any{"event_id": event.ID}, nil
				},
			}},
		}},
	}
	if err := plugin.Serve(h); err != nil {
		fmt.Fprintf(os.Stderr, "thirdparty: %v\n", err)
		os.Exit(1)
	}
}
`
	if err := os.WriteFile(filepath.Join(moduleDir, "main.go"), []byte(mainSrc), 0o644); err != nil {
		t.Fatalf("write external main.go: %v", err)
	}

	bin := filepath.Join(t.TempDir(), "thirdparty")
	build := exec.Command("go", "build", "-o", bin, ".")
	build.Dir = moduleDir
	build.Env = append(os.Environ(), "GOFLAGS=-mod=mod")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("external module build (public SDK import): %v\n%s", err, out)
	}

	dir := t.TempDir()
	registry, err := plugin.New(context.Background(), plugin.Options{DataDir: dir})
	if err != nil {
		t.Fatalf("create registry: %v", err)
	}
	t.Cleanup(func() { _ = registry.Close() })
	thirdSchema := `{"$schema":"https://json-schema.org/draft/2020-12/schema","title":"ThirdPartyEvent","type":"object","properties":{"type":{"type":"string","enum":["thirdparty.log"]}}}`
	if err := registry.Install(context.Background(), writeManifest(t, "thirdparty", bin, thirdSchema, nil)); err != nil {
		t.Fatalf("install external plugin: %v", err)
	}
	svc, err := core.New(context.Background(), core.Options{
		DataDir:         dir,
		Catalog:         registry,
		AppAuthorizer:   registry,
		MessageComposer: registry,
	})
	if err != nil {
		t.Fatalf("create core: %v", err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	registry.Activate(svc)
	session, err := svc.RegisterSession(context.Background(), model.Subscriber{
		ID: "sess_ext", Title: "External", Harness: "omp", Workspace: "/tmp/ext",
	})
	if err != nil {
		t.Fatalf("register session: %v", err)
	}
	tools := &api.Tools{Core: svc, Catalog: registry}
	raw, err := tools.Call(context.Background(), session.ID, "thirdparty_log", json.RawMessage(`{}`))
	if err != nil {
		t.Fatalf("call external tool: %v", err)
	}
	result, ok := raw.(map[string]any)
	if !ok || result["event_id"] == nil {
		t.Fatalf("expected the external tool to publish an event, got %+v", raw)
	}
}

// TestSDKProbeBuiltinToolCollisionRefused proves an external App cannot shadow
// a built-in tool: the declaration is refused with a visible plugin error and
// the built-in tool stays the only handler for its name.
func TestSDKProbeBuiltinToolCollisionRefused(t *testing.T) {
	env := newSDKEnv(t)
	for _, def := range env.registry.AppTools() {
		if def.Name == "amg_apps" {
			t.Fatalf("a colliding external tool must not be registered, got %+v", def)
		}
	}
	var reported string
	for _, info := range env.registry.Plugins() {
		if info.ID == "sdkprobe" {
			reported = info.Error
		}
	}
	if !strings.Contains(reported, "amg_apps") || !strings.Contains(reported, "collides") {
		t.Fatalf("expected an explicit collision error for amg_apps, got %q", reported)
	}
	raw, err := env.tools.Call(context.Background(), env.session.ID, "amg_apps", json.RawMessage(`{}`))
	if err != nil {
		t.Fatalf("the built-in amg_apps must still be routable: %v", err)
	}
	if shadowed, ok := raw.(map[string]any); ok {
		if value, _ := shadowed["shadowed"].(bool); value {
			t.Fatal("the external shadow handler ran instead of the built-in tool")
		}
	}
}

// TestSDKProbeAskDeclaredByHandshake proves the published catalog carries the
// App capabilities the process declared at initialize, not a stale manifest
// copy: the fixture's manifest has no ask declaration.
func TestSDKProbeAskDeclaredByHandshake(t *testing.T) {
	env := newSDKEnv(t)
	for _, app := range env.registry.Apps() {
		if app.ID != "sdkprobe" {
			continue
		}
		if app.Ask == nil || app.Ask.AnswerType != "probe.event" {
			t.Fatalf("expected the handshake ask declaration in the catalog, got %+v", app.Ask)
		}
		return
	}
	t.Fatal("the probe App was not published")
}

// TestSDKProbeShutdownExitsWithStdinOpen proves a real plugin process ends
// itself after answering shutdown even though the gateway keeps stdin open.
func TestSDKProbeShutdownExitsWithStdinOpen(t *testing.T) {
	bin := buildPluginBinary(t, "./internal/plugin/testdata/sdkprobe", "sdkprobe")
	cmd := exec.Command(bin)
	cmd.Env = append(os.Environ(), "SDKPROBE_LATE_FILE="+filepath.Join(t.TempDir(), "late.json"))
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("stdin pipe: %v", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("stdout pipe: %v", err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start plugin: %v", err)
	}
	t.Cleanup(func() {
		_ = stdin.Close()
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
			_, _ = cmd.Process.Wait()
		}
	})
	reader := bufio.NewReader(stdout)
	send := func(frame string) {
		t.Helper()
		if _, err := stdin.Write([]byte(frame + "\n")); err != nil {
			t.Fatalf("write frame: %v", err)
		}
	}
	readFrame := func() map[string]any {
		t.Helper()
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("read frame: %v", err)
		}
		var frame map[string]any
		if err := json.Unmarshal([]byte(line), &frame); err != nil {
			t.Fatalf("decode frame: %v", err)
		}
		return frame
	}
	send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocol_version":1}}`)
	if init := readFrame(); init["error"] != nil {
		t.Fatalf("initialize failed: %v", init["error"])
	}
	send(`{"jsonrpc":"2.0","id":2,"method":"shutdown"}`)
	if reply := readFrame(); reply["error"] != nil {
		t.Fatalf("shutdown failed: %v", reply["error"])
	}

	waited := make(chan error, 1)
	go func() { waited <- cmd.Wait() }()
	select {
	case <-waited:
	case <-time.After(5 * time.Second):
		t.Fatal("the plugin process did not exit after answering shutdown while stdin stayed open")
	}
}

// TestSDKProbeRestoreUsesHandshakeDeclarations pins the restore convergence
// point: after a Registry rebuild, the published catalog carries the final
// handshake declarations (ask, name, delivery), not the manifest copy.
func TestSDKProbeRestoreUsesHandshakeDeclarations(t *testing.T) {
	ctx := context.Background()
	bin := buildPluginBinary(t, "./internal/plugin/testdata/sdkprobe", "sdkprobe")
	manifestDir := writeManifest(t, "sdkprobe", bin, probeSchemaJSON, nil)
	dir := t.TempDir()
	reserved := api.BuiltinToolNames()

	first, err := plugin.New(ctx, plugin.Options{DataDir: dir, ReservedToolNames: reserved})
	if err != nil {
		t.Fatalf("first registry: %v", err)
	}
	if err := first.Install(ctx, manifestDir); err != nil {
		t.Fatalf("install: %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("close first registry: %v", err)
	}

	restored, err := plugin.New(ctx, plugin.Options{DataDir: dir, ReservedToolNames: reserved})
	if err != nil {
		t.Fatalf("restore registry: %v", err)
	}
	t.Cleanup(func() { _ = restored.Close() })
	svc, err := core.New(ctx, core.Options{
		DataDir:         dir,
		Catalog:         restored,
		AppAuthorizer:   restored,
		MessageComposer: restored,
	})
	if err != nil {
		t.Fatalf("restore core: %v", err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	restored.Activate(svc)

	var published model.App
	for _, app := range restored.Apps() {
		if app.ID == "sdkprobe" {
			published = app
		}
	}
	if published.ID == "" {
		t.Fatal("the restored plugin's App was not published")
	}
	if published.Name != "SDK Probe" {
		t.Fatalf("expected the handshake name, got %q", published.Name)
	}
	if published.Ask == nil || published.Ask.AnswerType != "probe.event" {
		t.Fatalf("expected the handshake ask declaration, got %+v", published.Ask)
	}
	if !published.Delivery.DefaultNotify {
		t.Fatalf("expected the handshake delivery declaration, got %+v", published.Delivery)
	}

	for _, info := range restored.Plugins() {
		if info.ID != "sdkprobe" {
			continue
		}
		if len(info.Apps) != 1 || info.Apps[0].Name != published.Name || info.Apps[0].Ask == nil {
			t.Fatalf("Plugins() and Apps() disagree after restore: %+v vs %+v", info.Apps, published)
		}
	}
}

// TestSDKAskHandlerSemantics drives the public SDK ask entry with a real
// subprocess: the receipt names the platform message, and every failure that
// cannot prove the question never left is reported as an unknown outcome
// (dispatched=true), so Core never clears resources on a guess.
func TestSDKAskHandlerSemantics(t *testing.T) {
	moduleDir := t.TempDir()
	root := repoRoot(t)
	goMod := fmt.Sprintf("module example.com/askprobe\n\ngo 1.27.0\n\nrequire github.com/arcadia/amg v0.0.0\n\nreplace github.com/arcadia/amg => %s\n", root)
	if err := os.WriteFile(filepath.Join(moduleDir, "go.mod"), []byte(goMod), 0o644); err != nil {
		t.Fatalf("write go.mod: %v", err)
	}
	const mainSrc = `package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/arcadia/amg/pkg/model"
	"github.com/arcadia/amg/pkg/plugin"
)

var schema = json.RawMessage(` + "`" + `{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "title": "AskEvent",
  "type": "object",
  "properties": {"type": {"type": "string", "enum": ["question.answered"]}}
}` + "`" + `)

func main() {
	h := &plugin.Handlers{
		Apps: []plugin.App{{
			ID: "channel", Name: "Channel", Schema: schema,
			Ask: &model.AppAsk{AnswerType: "question.answered"},
			Delivery: model.AppDelivery{Modes: []string{model.SubscriptionModeInSession}, DefaultMode: model.SubscriptionModeInSession},
		}},
		Ask: func(_ context.Context, _ model.AppContext, _ string, req model.AskRequest) (model.AskReceipt, error) {
			switch req.Question {
			case "report":
				return model.AskReceipt{MessageID: "msg-1", SentAt: time.Now().UTC()}, nil
			case "no-id":
				return model.AskReceipt{}, nil
			case "fail-unknown":
				return model.AskReceipt{}, errors.New("platform timeout after write")
			case "fail-certain":
				return model.AskReceipt{}, &model.AskError{Code: "invalid_target", Message: "bad target", Dispatched: false}
			case "panic":
				panic("handler exploded")
			}
			return model.AskReceipt{}, fmt.Errorf("unknown question %q", req.Question)
		},
	}
	if err := plugin.Serve(h); err != nil {
		fmt.Fprintf(os.Stderr, "askprobe: %v\n", err)
		os.Exit(1)
	}
}
`
	if err := os.WriteFile(filepath.Join(moduleDir, "main.go"), []byte(mainSrc), 0o644); err != nil {
		t.Fatalf("write main.go: %v", err)
	}
	bin := filepath.Join(t.TempDir(), "askprobe")
	build := exec.Command("go", "build", "-o", bin, ".")
	build.Dir = moduleDir
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build ask plugin: %v\n%s", err, out)
	}

	cmd := exec.Command(bin)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("stdin pipe: %v", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("stdout pipe: %v", err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start ask plugin: %v", err)
	}
	t.Cleanup(func() {
		_ = stdin.Close()
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
			_, _ = cmd.Process.Wait()
		}
	})
	reader := bufio.NewReader(stdout)
	send := func(frame string) {
		t.Helper()
		if _, err := stdin.Write([]byte(frame + "\n")); err != nil {
			t.Fatalf("write frame: %v", err)
		}
	}
	type reply struct {
		ID     *int64 `json:"id"`
		Result struct {
			Receipt struct {
				MessageID string `json:"message_id"`
			} `json:"receipt"`
		} `json:"result"`
		Error *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
			Data    struct {
				Kind   string `json:"kind"`
				Detail struct {
					Code       string `json:"code"`
					Dispatched bool   `json:"dispatched"`
				} `json:"detail"`
			} `json:"data"`
		} `json:"error"`
	}
	read := func() reply {
		t.Helper()
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("read frame: %v", err)
		}
		var r reply
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatalf("decode frame %q: %v", line, err)
		}
		return r
	}
	ask := func(id int, question string) reply {
		t.Helper()
		send(fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"ask","params":{"app_id":"channel","caller":"sess-1","request":{"correlation_id":"cor-%d","target":"chat:1","question":%q}}}`, id, id, question))
		r := read()
		if r.ID == nil || *r.ID != int64(id) {
			t.Fatalf("expected answer for id %d, got %+v", id, r)
		}
		return r
	}

	send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocol_version":1}}`)
	if r := read(); r.Error != nil {
		t.Fatalf("initialize failed: %v", r.Error)
	}
	send(`{"jsonrpc":"2.0","id":2,"method":"ctx.activate","params":{"app_id":"channel","scope_id":"bg-1"}}`)
	if r := read(); r.Error != nil {
		t.Fatalf("activate failed: %v", r.Error)
	}

	// 1. Success carries the platform message id the gateway records as sent.
	if r := ask(10, "report"); r.Error != nil || r.Result.Receipt.MessageID != "msg-1" {
		t.Fatalf("expected a receipt with msg-1, got %+v", r)
	}
	// 2. A transport failure with no classification is an unknown outcome.
	if r := ask(11, "fail-unknown"); r.Error == nil || r.Error.Data.Kind != "ask" || !r.Error.Data.Detail.Dispatched {
		t.Fatalf("expected an unknown ask outcome, got %+v", r)
	}
	// 3. Only an explicit classification may say "certainly not sent".
	if r := ask(12, "fail-certain"); r.Error == nil || r.Error.Data.Detail.Dispatched || r.Error.Data.Detail.Code != "invalid_target" {
		t.Fatalf("expected a definite failure, got %+v", r)
	}
	// 4. A panic is unknown, never a definite failure.
	if r := ask(13, "panic"); r.Error == nil || !r.Error.Data.Detail.Dispatched {
		t.Fatalf("expected a panic to be unknown, got %+v", r)
	}
	// A success without a platform id also cannot prove delivery.
	if r := ask(14, "no-id"); r.Error == nil || !r.Error.Data.Detail.Dispatched || r.Error.Data.Detail.Code != "invalid_receipt" {
		t.Fatalf("expected invalid_receipt as unknown, got %+v", r)
	}
}

// probeNumbersExpected is the exact result text the fixture's probe_numbers
// tool returns. The literals stay json.Number so building the expectation never
// passes a value through float64 itself.
func probeNumbersExpected() string {
	beyond := json.Number("9007199254740993")
	want, err := json.Marshal(map[string]any{
		"big": beyond,
		"nested": map[string]any{
			"id":   beyond,
			"list": []any{beyond, json.Number("-9007199254740993")},
		},
		"objects": []any{
			map[string]any{"seq": json.Number("9007199254740995"), "label": "first"},
			map[string]any{"seq": nil, "label": "second"},
		},
		"max_int64": json.Number("9223372036854775807"),
		"min_int64": json.Number("-9223372036854775808"),
		"decimal":   json.Number("1.2345678901234567890123456789"),
		"plain":     "text",
		"count":     json.Number("2"),
		"flag":      true,
		"nothing":   nil,
	})
	if err != nil {
		panic(err)
	}
	return string(want)
}

// mcpWirePost posts one JSON-RPC frame to the MCP endpoint and returns the
// response headers and raw body, so a test reads the bytes a host receives.
func mcpWirePost(t *testing.T, ts *httptest.Server, body, mcpSessionID, amgSessionID string) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, ts.URL+"/mcp", strings.NewReader(body))
	if err != nil {
		t.Fatalf("build MCP request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	if mcpSessionID != "" {
		req.Header.Set("Mcp-Session-Id", mcpSessionID)
	}
	if amgSessionID != "" {
		req.Header.Set("X-AMG-Session-ID", amgSessionID)
	}
	resp, err := ts.Client().Do(req)
	if err != nil {
		t.Fatalf("MCP request: %v", err)
	}
	raw, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatalf("read MCP response: %v", err)
	}
	return resp, raw
}

// TestSDKProbeAppToolResultKeepsWireNumberFidelity asks one real external App
// tool for numbers past float64's exact range and reads the result exactly
// where the consumers receive it: the shared tool boundary, the HTTP tool
// endpoint and the MCP endpoint. A relay that decodes through float64 turns
// 9007199254740993 into ...92 and rewrites the int64 bounds and the long
// decimal, all of which this test rejects.
func TestSDKProbeAppToolResultKeepsWireNumberFidelity(t *testing.T) {
	env := newSDKEnv(t)
	ctx := context.Background()
	want := probeNumbersExpected()

	result, err := env.tools.Call(ctx, env.session.ID, "probe_numbers", json.RawMessage(`{}`))
	if err != nil {
		t.Fatalf("call probe_numbers: %v", err)
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		t.Fatalf("marshal the tool result: %v", err)
	}
	if string(encoded) != want {
		t.Fatalf("the tool boundary changed the App's numbers:\n got %s\nwant %s", encoded, want)
	}

	server, err := api.New(env.svc, env.registry)
	if err != nil {
		t.Fatalf("create the API server: %v", err)
	}
	ts := httptest.NewServer(server.Handler())
	t.Cleanup(ts.Close)

	req, err := http.NewRequest(http.MethodPost, ts.URL+"/api/v1/tools/probe_numbers", strings.NewReader("{}"))
	if err != nil {
		t.Fatalf("build the HTTP tool call: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-AMG-Session-ID", env.session.ID)
	resp, err := ts.Client().Do(req)
	if err != nil {
		t.Fatalf("HTTP tool call: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatalf("read the HTTP tool result: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("HTTP tool call returned %d: %s", resp.StatusCode, body)
	}
	if got := strings.TrimSpace(string(body)); got != want {
		t.Fatalf("the HTTP tool result changed the App's numbers:\n got %s\nwant %s", got, want)
	}

	initResp, _ := mcpWirePost(t, ts, `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"sdk-acceptance","version":"1.0"}}}`, "", "")
	mcpSessionID := initResp.Header.Get("Mcp-Session-Id")
	if mcpSessionID == "" {
		t.Fatal("the MCP initialize response carried no session id")
	}
	mcpWirePost(t, ts, `{"jsonrpc":"2.0","method":"notifications/initialized"}`, mcpSessionID, "")

	_, mcpBody := mcpWirePost(t, ts, `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"probe_numbers","arguments":{}}}`, mcpSessionID, env.session.ID)
	var reply struct {
		Result struct {
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
		} `json:"result"`
		Error json.RawMessage `json:"error"`
	}
	if err := json.Unmarshal(mcpBody, &reply); err != nil {
		t.Fatalf("decode the MCP response %s: %v", mcpBody, err)
	}
	if len(reply.Error) > 0 && string(reply.Error) != "null" {
		t.Fatalf("the MCP tool call failed: %s", reply.Error)
	}
	if len(reply.Result.Content) != 1 {
		t.Fatalf("expected one MCP content block, got %s", mcpBody)
	}
	if got := reply.Result.Content[0].Text; got != want {
		t.Fatalf("the MCP tool result changed the App's numbers:\n got %s\nwant %s", got, want)
	}
}
