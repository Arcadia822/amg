package api

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/plugin"
	"github.com/arcadia/amg/internal/timerapp"
	"github.com/arcadia/amg/pkg/model"
)

type timerEnv struct {
	tools    *Tools
	svc      *core.Service
	registry *plugin.Registry
	session  model.Subscriber
	app      model.BackgroundApp
	handler  model.ScheduleHandler
}

// newTimerEnv builds the real Core, the real registry and the real Timer App,
// binds the App exactly as serve does, and registers one session. Every timer
// below therefore runs through the production wire, including Core's persistent
// scheduler.
func newTimerEnv(t *testing.T) *timerEnv {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	registry, err := plugin.New(ctx, plugin.Options{DataDir: dir})
	if err != nil {
		t.Fatalf("failed to create the plugin registry: %v", err)
	}
	t.Cleanup(func() { registry.Close() })
	svc, err := core.New(ctx, core.Options{
		DataDir:         dir,
		Catalog:         registry,
		AppAuthorizer:   registry,
		MessageComposer: registry,
	})
	if err != nil {
		t.Fatalf("failed to create core: %v", err)
	}
	t.Cleanup(func() { svc.Close() })

	var timerApp model.BackgroundApp
	for _, app := range registry.BackgroundApps() {
		if app.AppID() == timerapp.AppID {
			timerApp = app
		}
	}
	if timerApp == nil {
		t.Fatalf("the registry must compile the timer app")
	}
	env := &timerEnv{tools: &Tools{Core: svc, Catalog: registry}, svc: svc, registry: registry, app: timerApp}
	handler, err := env.app.Attach(ctx, svc)
	if err != nil {
		t.Fatalf("failed to attach the timer app: %v", err)
	}
	if err := svc.SetScheduleHandler(core.WithAppScope(ctx, env.app.AppID()), core.ModelScheduleHandler(handler)); err != nil {
		t.Fatalf("failed to bind the timer handler: %v", err)
	}
	if err := env.app.Recover(ctx); err != nil {
		t.Fatalf("failed to recover the timer app: %v", err)
	}
	env.handler = handler
	session, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_timer", Title: "Timer Session", Harness: "omp", Workspace: "/tmp/timer-ws"})
	if err != nil {
		t.Fatalf("failed to register the session: %v", err)
	}
	env.session = session
	return env
}

// call runs one timer tool through the ordinary tool boundary with a real
// transport operation identity, exactly as an HTTP or MCP caller supplies one.
func (e *timerEnv) call(t *testing.T, operationID, name, args string) (map[string]any, error) {
	t.Helper()
	raw, err := e.callRaw(t, e.session.ID, operationID, name, args)
	if err != nil {
		return nil, err
	}
	var result map[string]any
	if err := json.Unmarshal(raw, &result); err != nil {
		t.Fatalf("decode tool result: %v", err)
	}
	return result, nil
}

// callRaw runs one tool call for the named session and returns the encoded
// result, so a replay can be compared byte for byte.
func (e *timerEnv) callRaw(t *testing.T, sessionID, operationID, name, args string) (json.RawMessage, error) {
	t.Helper()
	callCtx := model.WithAccessContext(context.Background(), model.AccessContext{SessionID: sessionID, OperationID: operationID})
	raw, err := e.tools.Call(callCtx, "", name, json.RawMessage(args))
	if err != nil {
		return nil, err
	}
	encoded, err := json.Marshal(raw)
	if err != nil {
		t.Fatalf("encode tool result: %v", err)
	}
	return encoded, nil
}

func (e *timerEnv) events(t *testing.T) []model.EventRow {
	t.Helper()
	page, err := e.svc.Events(context.Background(), e.session.ID, timerapp.AppID, "", 100)
	if err != nil {
		t.Fatalf("failed to read the timer events: %v", err)
	}
	return page.Events
}

func (e *timerEnv) waitForEvents(t *testing.T, want int) []model.EventRow {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	for {
		events := e.events(t)
		if len(events) >= want {
			return events
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected %d timer events, got %d", want, len(events))
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (e *timerEnv) open(t *testing.T, eventID string) model.Event {
	t.Helper()
	var content strings.Builder
	offset := 0
	for {
		raw, err := e.tools.Call(context.Background(), e.session.ID, "amg_open", json.RawMessage(
			`{"event_id":"`+eventID+`","offset":`+strconv.Itoa(offset)+`,"limit":20000}`))
		if err != nil {
			t.Fatalf("amg_open: %v", err)
		}
		encoded, err := json.Marshal(raw)
		if err != nil {
			t.Fatalf("encode detail: %v", err)
		}
		var page struct {
			Content    string `json:"content"`
			HasMore    bool   `json:"has_more"`
			NextOffset int    `json:"next_offset"`
		}
		if err := json.Unmarshal(encoded, &page); err != nil {
			t.Fatalf("decode detail page: %v", err)
		}
		content.WriteString(page.Content)
		if !page.HasMore {
			break
		}
		offset = page.NextOffset
	}
	var event model.Event
	if err := json.Unmarshal([]byte(content.String()), &event); err != nil {
		t.Fatalf("decode event: %v", err)
	}
	return event
}

func TestTimerFiresIntoTheCallingSessionWithTheExactPayload(t *testing.T) {
	env := newTimerEnv(t)
	created, err := env.call(t, "op_at", "amg_timer_set", `{"in":"1s","note":"ping","data":{"big":12345678901234567890}}`)
	if err != nil {
		t.Fatalf("amg_timer_set: %v", err)
	}
	if created["status"] != timerapp.StatusArmed || created["prepare_step"] != "armed" {
		t.Fatalf("expected an armed timer, got %v", created)
	}
	timerID, _ := created["timer_id"].(string)
	if timerID == "" || created["subscription_id"] != "timer.sub."+timerID {
		t.Fatalf("expected the fixed subscription identity, got %v", created)
	}
	if created["next_fire_at"] == nil {
		t.Fatalf("expected the receipt's next occurrence, got %v", created)
	}

	events := env.waitForEvents(t, 1)
	if len(events) != 1 {
		t.Fatalf("expected exactly one fired event, got %d", len(events))
	}
	event := env.open(t, events[0].ID)
	if event.Type != timerapp.EventType || event.AppID != timerapp.AppID {
		t.Fatalf("unexpected event identity: %+v", event)
	}
	if !strings.HasPrefix(event.DedupKey, "timer.fired:"+timerID+":") {
		t.Fatalf("expected the occurrence identity in the dedup key, got %q", event.DedupKey)
	}
	if !strings.Contains(string(event.Data), "12345678901234567890") {
		t.Fatalf("the payload lost its exact bytes: %s", event.Data)
	}
	if event.Summary.Title != "ping" {
		t.Fatalf("expected the note as the summary, got %q", event.Summary.Title)
	}

	// The tool catalog exposes the App and its two tools to every host.
	apps, err := env.svc.Apps(context.Background(), env.session.ID)
	if err != nil {
		t.Fatalf("apps: %v", err)
	}
	foundApp := false
	for _, app := range apps {
		if app.App.ID == timerapp.AppID {
			foundApp = true
			if !app.App.Delivery.SupportsMode(model.SubscriptionModeNewSession, "") {
				t.Fatalf("the timer app must declare the new-session lifecycle")
			}
		}
	}
	if !foundApp {
		t.Fatalf("the timer app is missing from discovery")
	}
	names := map[string]bool{}
	for _, definition := range env.registry.AppTools() {
		names[definition.Name] = true
	}
	if !names["amg_timer_set"] || !names["amg_timer_cancel"] || !names["amg_timer_list"] {
		t.Fatalf("the timer tools are missing from discovery: %v", names)
	}
}

func TestTimerCancelStopsFutureOccurrences(t *testing.T) {
	env := newTimerEnv(t)
	created, err := env.call(t, "op_repeat", "amg_timer_set", `{"every":"1s","note":"tick"}`)
	if err != nil {
		t.Fatalf("amg_timer_set: %v", err)
	}
	env.waitForEvents(t, 1)
	firstCount := len(env.events(t))

	cancelled, err := env.call(t, "op_cancel", "amg_timer_cancel", `{"id":"`+created["timer_id"].(string)+`"}`)
	if err != nil {
		t.Fatalf("amg_timer_cancel: %v", err)
	}
	if cancelled["status"] != timerapp.StatusCancelled || cancelled["terminal_at"] == nil {
		t.Fatalf("expected a cancelled timer, got %v", cancelled)
	}
	time.Sleep(2500 * time.Millisecond)
	if after := len(env.events(t)); after != firstCount {
		t.Fatalf("a cancelled timer kept firing: %d -> %d", firstCount, after)
	}
	// A repeated cancel converges instead of failing.
	again, err := env.call(t, "op_cancel_2", "amg_timer_cancel", `{"id":"`+created["timer_id"].(string)+`"}`)
	if err != nil {
		t.Fatalf("repeated cancel: %v", err)
	}
	if again["status"] != timerapp.StatusCancelled {
		t.Fatalf("expected the cancelled timer, got %v", again)
	}
}

// TestTimerRecoverPublishesWhatTheClaimConsumed models the crash the scheduler
// cannot cover: the occurrence is claimed and the schedule advances, but the App
// dies before committing its own fact, so no redelivery will ever come.
func TestTimerRecoverPublishesWhatTheClaimConsumed(t *testing.T) {
	env := newTimerEnv(t)
	created, err := env.call(t, "op_recover", "amg_timer_set", `{"every":"1s","note":"tick"}`)
	if err != nil {
		t.Fatalf("amg_timer_set: %v", err)
	}
	env.waitForEvents(t, 1)
	before := len(env.events(t))
	planned := env.timerDue(t, created["timer_id"].(string))

	// A handler that never commits models a crash inside the callback: Core has
	// already claimed the occurrence and will not call again.
	bound := core.WithAppScope(context.Background(), timerapp.AppID)
	if err := env.svc.SetScheduleHandler(bound, func(context.Context, core.ScheduleFire) {}); err != nil {
		t.Fatalf("bind the no-op handler: %v", err)
	}
	time.Sleep(2500 * time.Millisecond)

	if err := env.app.Recover(context.Background()); err != nil {
		t.Fatalf("recover: %v", err)
	}
	events := env.events(t)
	if len(events) != before+1 {
		t.Fatalf("expected exactly one recovered occurrence, got %d new events", len(events)-before)
	}
	// The event page is newest first: the recovered occurrence is the head.
	recovered := env.open(t, events[0].ID)
	if !strings.Contains(string(recovered.Data), `"scheduled_due":"`+planned.UTC().Format(time.RFC3339Nano)+`"`) {
		t.Fatalf("expected the occurrence %s to be recovered, got %s", planned, recovered.Data)
	}
	if state := env.timerStatus(t, created["timer_id"].(string)); state != timerapp.StatusArmed {
		t.Fatalf("the repeat timer must stay armed, got %q", state)
	}

	// Rebinding the real handler must not republish the same occurrence.
	if err := env.svc.SetScheduleHandler(bound, core.ModelScheduleHandler(env.handler)); err != nil {
		t.Fatalf("rebind the handler: %v", err)
	}
	time.Sleep(1500 * time.Millisecond)
	seen := map[string]bool{}
	for _, row := range env.events(t) {
		opened := env.open(t, row.ID)
		if seen[opened.DedupKey] {
			t.Fatalf("a duplicate event was published for %s", opened.DedupKey)
		}
		seen[opened.DedupKey] = true
	}
}

// timerDue reads the Timer's own record through the App store, which is the same
// snapshot the timer consults.
func (e *timerEnv) timerDue(t *testing.T, timerID string) time.Time {
	t.Helper()
	scope, err := e.svc.AppContext(timerapp.AppID)
	if err != nil {
		t.Fatalf("app scope: %v", err)
	}
	_, raw, err := scope.Store().Read(context.Background(), model.DocName("timers"))
	if err != nil {
		t.Fatalf("read timer store: %v", err)
	}
	var doc struct {
		Timers map[string]struct {
			DueAt time.Time `json:"due_at"`
		} `json:"timers"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("decode timer store: %v", err)
	}
	return doc.Timers[timerID].DueAt
}

func (e *timerEnv) timerStatus(t *testing.T, timerID string) string {
	t.Helper()
	scope, err := e.svc.AppContext(timerapp.AppID)
	if err != nil {
		t.Fatalf("app scope: %v", err)
	}
	_, raw, err := scope.Store().Read(context.Background(), model.DocName("timers"))
	if err != nil {
		t.Fatalf("read timer store: %v", err)
	}
	var doc struct {
		Timers map[string]struct {
			Status string `json:"status"`
		} `json:"timers"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("decode timer store: %v", err)
	}
	return doc.Timers[timerID].Status
}

func TestTimerSetRejectsOverridesAndForeignScopes(t *testing.T) {
	env := newTimerEnv(t)
	// Tool arguments can never name the caller.
	if _, err := env.call(t, "op_override", "amg_timer_set", `{"in":"1s","session_id":"sess_other"}`); err == nil || !strings.Contains(err.Error(), "unknown argument") {
		t.Fatalf("expected a caller override to be rejected, got %v", err)
	}
	if _, err := env.call(t, "op_bad_target", "amg_timer_set", `{"in":"1s","target":"elsewhere"}`); err == nil {
		t.Fatalf("expected an unknown delivery target to be rejected")
	}
	if _, err := env.call(t, "op_short", "amg_timer_set", `{"every":"500ms"}`); err == nil || !strings.Contains(err.Error(), "invalid_timer_schedule") {
		t.Fatalf("expected a sub-second interval to be rejected, got %v", err)
	}
	// A scope bound to another App cannot dispatch a timer tool.
	accessCtx := model.WithAccessContext(context.Background(), model.AccessContext{SessionID: env.session.ID})
	inboxScope, err := env.svc.ToolCall(accessCtx, plugin.InboxAppID)
	if err != nil {
		t.Fatalf("inbox scope: %v", err)
	}
	defer inboxScope.Release()
	if _, err := env.registry.CallAppTool(accessCtx, model.AppToolCall{Name: "amg_timer_set", App: timerapp.AppID, Scope: inboxScope}, json.RawMessage(`{"in":"1s"}`)); err == nil {
		t.Fatalf("expected a foreign App scope to be refused")
	}
	// A caller that is not a registered session learns nothing.
	if _, err := env.tools.Call(context.Background(), "sess_missing", "amg_timer_set", json.RawMessage(`{"in":"1s"}`)); err == nil {
		t.Fatalf("expected an unknown session to be refused")
	}
}

func TestTimerSetReplayDoesNotArmASecondSchedule(t *testing.T) {
	env := newTimerEnv(t)
	first, err := env.callRaw(t, env.session.ID, "op_replay", "amg_timer_set", `{"every":"1h","note":"daily"}`)
	if err != nil {
		t.Fatalf("amg_timer_set: %v", err)
	}
	var created map[string]any
	if err := json.Unmarshal(first, &created); err != nil {
		t.Fatalf("decode tool result: %v", err)
	}
	second, err := env.callRaw(t, env.session.ID, "op_replay", "amg_timer_set", `{"note":"daily","every":"1h"}`)
	if err != nil {
		t.Fatalf("replayed amg_timer_set: %v", err)
	}
	if string(second) != string(first) {
		t.Fatalf("a replay returned a different result:\nfirst: %s\nreplay: %s", first, second)
	}
	if _, err := env.call(t, "op_replay", "amg_timer_set", `{"every":"2h","note":"daily"}`); err == nil || !strings.Contains(err.Error(), "timer_conflict") {
		t.Fatalf("expected a changed request to conflict, got %v", err)
	}
	if status := env.timerStatus(t, created["timer_id"].(string)); status != timerapp.StatusArmed {
		t.Fatalf("the replayed timer is not the armed one: %q", status)
	}
}

// TestTimerCancelChecksTheStableOwner runs the ownership rule through the real
// gateway identity: a session of the same stable owner may cancel, another owner
// cannot even learn the timer exists.
func TestTimerCancelChecksTheStableOwner(t *testing.T) {
	env := newTimerEnv(t)
	created, err := env.call(t, "op_owner", "amg_timer_set", `{"every":"1h","note":"owned"}`)
	if err != nil {
		t.Fatalf("amg_timer_set: %v", err)
	}
	peer, err := env.svc.RegisterSession(context.Background(), model.Subscriber{
		ID: "sess_timer_peer", Title: "Timer Peer", Harness: "omp", Workspace: "/tmp/timer-ws", OwnerID: env.session.OwnerID,
	})
	if err != nil {
		t.Fatalf("register the peer session: %v", err)
	}
	if peer.OwnerID != env.session.OwnerID {
		t.Fatalf("the peer session did not keep the stable owner: %q", peer.OwnerID)
	}
	cancelled, err := env.callRaw(t, peer.ID, "op_owner_cancel", "amg_timer_cancel", `{"id":"`+created["timer_id"].(string)+`"}`)
	if err != nil {
		t.Fatalf("the same stable owner could not cancel: %v", err)
	}
	if !strings.Contains(string(cancelled), `"subscription_retained":true`) {
		t.Fatalf("expected the retained subscription limit in the result, got %s", cancelled)
	}

	second, err := env.call(t, "op_owner_2", "amg_timer_set", `{"every":"1h","note":"owned"}`)
	if err != nil {
		t.Fatalf("second amg_timer_set: %v", err)
	}
	stranger, err := env.svc.RegisterSession(context.Background(), model.Subscriber{
		ID: "sess_timer_stranger", Title: "Timer Stranger", Harness: "codex", Workspace: "/tmp/other-ws",
	})
	if err != nil {
		t.Fatalf("register the stranger session: %v", err)
	}
	if _, err := env.callRaw(t, stranger.ID, "op_stranger", "amg_timer_cancel", `{"id":"`+second["timer_id"].(string)+`"}`); err == nil || !strings.Contains(err.Error(), "timer_not_found") {
		t.Fatalf("expected a foreign owner to learn nothing, got %v", err)
	}
	if status := env.timerStatus(t, second["timer_id"].(string)); status != timerapp.StatusArmed {
		t.Fatalf("a refused cancel changed the timer: %q", status)
	}
}

// TestTimerAbsoluteReplayAfterTheDeadline replays a committed absolute timer
// through the ordinary boundary after its occurrence was delivered. The request
// bytes are unchanged, so the receipt must come back instead of the future-time
// validation the first call applied.
func TestTimerAbsoluteReplayAfterTheDeadline(t *testing.T) {
	env := newTimerEnv(t)
	at := time.Now().UTC().Add(3 * time.Second).Truncate(time.Second).Format(time.RFC3339)
	args := `{"at":"` + at + `","note":"absolute"}`
	first, err := env.callRaw(t, env.session.ID, "op_absolute", "amg_timer_set", args)
	if err != nil {
		t.Fatalf("amg_timer_set: %v", err)
	}
	env.waitForEvents(t, 1)
	replayed, err := env.callRaw(t, env.session.ID, "op_absolute", "amg_timer_set", args)
	if err != nil {
		t.Fatalf("a retry after the absolute deadline failed: %v", err)
	}
	if string(replayed) != string(first) {
		t.Fatalf("the retry did not return the original receipt:\nfirst: %s\nretry: %s", first, replayed)
	}
}

// TestTimerSetReportsStoreFullForOversizedPayloads pins the documented code for
// the per-timer payload bounds: they are capacity limits of the store, not an
// invalid schedule.
func TestTimerSetReportsStoreFullForOversizedPayloads(t *testing.T) {
	env := newTimerEnv(t)
	note := strings.Repeat("x", 4097)
	if _, err := env.call(t, "op_note", "amg_timer_set", `{"in":"1h","note":"`+note+`"}`); err == nil || !strings.Contains(err.Error(), "timer_store_full") {
		t.Fatalf("expected timer_store_full for an oversized note, got %v", err)
	}
	data := strings.Repeat("y", 65537)
	if _, err := env.call(t, "op_data", "amg_timer_set", `{"in":"1h","data":"`+data+`"}`); err == nil || !strings.Contains(err.Error(), "timer_store_full") {
		t.Fatalf("expected timer_store_full for an oversized payload, got %v", err)
	}
}
