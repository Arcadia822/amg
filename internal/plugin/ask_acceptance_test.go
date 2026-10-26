package plugin_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/arcadia/amg/internal/api"
	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/plugin"
	"github.com/arcadia/amg/pkg/model"
)

const askChannelSchemaJSON = `{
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

type askEnv struct {
	tools       *api.Tools
	svc         *core.Service
	registry    *plugin.Registry
	session     model.Subscriber
	controlDir  string
	manifestDir string
}

func writeAskManifest(t *testing.T, id, command, schema, controlDir string) string {
	t.Helper()
	dir := t.TempDir()
	envJSON, _ := json.Marshal(map[string]string{"ASKCHANNEL_DIR": controlDir})
	manifest := fmt.Sprintf(`{
  "id": %q,
  "name": %q,
  "version": "1.0.0",
  "protocol_version": 1,
  "command": %q,
  "env": %s,
  "apps": [{
    "id": %q,
    "name": %q,
    "schema": %s,
    "delivery": {"modes": ["in-session"], "default_mode": "in-session"},
    "ask": {"answer_type": "askchannel.answer"}
  }]
}`, id, id, command, string(envJSON), id, id, schema)
	if err := os.WriteFile(filepath.Join(dir, "plugin.json"), []byte(manifest), 0o644); err != nil {
		t.Fatalf("write ask plugin manifest: %v", err)
	}
	return dir
}

func newAskEnv(t *testing.T) *askEnv {
	t.Helper()
	ctx := context.Background()
	bin := buildPluginBinary(t, "./internal/plugin/testdata/askchannel", "askchannel")
	ctlDir := filepath.Join(t.TempDir(), "ask-control")
	if err := os.MkdirAll(ctlDir, 0o755); err != nil {
		t.Fatalf("create control dir: %v", err)
	}
	manifestDir := writeAskManifest(t, "askchannel", bin, askChannelSchemaJSON, ctlDir)

	dataDir := t.TempDir()
	registry, err := plugin.New(ctx, plugin.Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("create registry: %v", err)
	}
	t.Cleanup(func() { _ = registry.Close() })
	if err := registry.Install(ctx, manifestDir); err != nil {
		t.Fatalf("install askchannel plugin: %v", err)
	}
	svc, err := core.New(ctx, core.Options{
		DataDir:         dataDir,
		Catalog:         registry,
		AppAuthorizer:   registry,
		MessageComposer: registry,
		Runtimes:        registry,
		Asker:           registry,
	})
	if err != nil {
		t.Fatalf("create core: %v", err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	registry.Activate(svc)

	session, err := svc.RegisterSession(ctx, model.Subscriber{
		ID:        "sess_ask_caller",
		Title:     "Ask Caller Session",
		Harness:   "omp",
		Workspace: "/tmp/askcaller",
	})
	if err != nil {
		t.Fatalf("register caller session: %v", err)
	}
	return &askEnv{
		tools:       &api.Tools{Core: svc, Catalog: registry},
		svc:         svc,
		registry:    registry,
		session:     session,
		controlDir:  ctlDir,
		manifestDir: manifestDir,
	}
}

func (e *askEnv) signalAnswer(t *testing.T, n int) {
	t.Helper()
	flag := filepath.Join(e.controlDir, fmt.Sprintf("go_%d", n))
	if err := os.WriteFile(flag, []byte("go"), 0o644); err != nil {
		t.Fatalf("signal answer %d: %v", n, err)
	}
}

// awaitAnswerLog waits for the channel's own record of a completed publish and
// returns it, reporting the recorded error when the publish failed.
func (e *askEnv) awaitAnswerLog(t *testing.T, n int) []byte {
	t.Helper()
	okPath := filepath.Join(e.controlDir, fmt.Sprintf("answer_%d.json", n))
	errPath := filepath.Join(e.controlDir, fmt.Sprintf("answer_%d_error.json", n))
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if raw, err := os.ReadFile(okPath); err == nil {
			return raw
		}
		if raw, err := os.ReadFile(errPath); err == nil {
			t.Fatalf("channel publish of answer %d failed: %s", n, raw)
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("channel never recorded a publish for answer %d", n)
	return nil
}

// awaitAskStatus polls the durable question state until it reaches want.
func (e *askEnv) awaitAskStatus(t *testing.T, ctx context.Context, ref, want string) model.AskState {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	var last model.AskState
	var lastErr error
	for time.Now().Before(deadline) {
		state, err := e.svc.AskState(ctx, e.session.ID, ref)
		if err == nil {
			last = state
			if state.Status == want {
				return state
			}
		} else {
			lastErr = err
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("question %s never reached status %q (last %+v, err %v)", ref, want, last, lastErr)
	return last
}

func (e *askEnv) askTool(t *testing.T, ctx context.Context, sessionID string, args any) (model.AskState, error) {
	t.Helper()
	raw, err := json.Marshal(args)
	if err != nil {
		t.Fatalf("marshal amg_ask args: %v", err)
	}
	result, err := e.tools.Call(ctx, sessionID, "amg_ask", raw)
	if err != nil {
		return model.AskState{}, err
	}
	state, ok := result.(model.AskState)
	if !ok {
		t.Fatalf("expected model.AskState from amg_ask, got %T", result)
	}
	return state, nil
}

func (e *askEnv) askToolWithOp(t *testing.T, ctx context.Context, sessionID, opID string, args any) (model.AskState, error) {
	t.Helper()
	callCtx := model.WithOperationID(ctx, opID)
	return e.askTool(t, callCtx, sessionID, args)
}

func (e *askEnv) waitNotification(t *testing.T, ctx context.Context, sessionID string, timeout time.Duration) (*model.Notification, error) {
	t.Helper()
	raw, err := json.Marshal(map[string]int{"timeout_ms": int(timeout / time.Millisecond)})
	if err != nil {
		t.Fatalf("marshal amg_wait args: %v", err)
	}
	res, err := e.tools.Call(ctx, sessionID, "amg_wait", raw)
	if err != nil {
		return nil, err
	}
	if res == nil {
		return nil, nil
	}
	notif, ok := res.(*model.Notification)
	if !ok {
		t.Fatalf("expected *model.Notification from amg_wait, got %T", res)
	}
	return notif, nil
}

func (e *askEnv) openEvent(t *testing.T, ctx context.Context, sessionID, eventID string) string {
	t.Helper()
	raw, err := json.Marshal(map[string]any{"event_id": eventID})
	if err != nil {
		t.Fatalf("marshal amg_open args: %v", err)
	}
	res, err := e.tools.Call(ctx, sessionID, "amg_open", raw)
	if err != nil {
		t.Fatalf("amg_open: %v", err)
	}
	type openResult struct {
		EventID string `json:"event_id"`
		Content string `json:"content"`
	}
	b, err := json.Marshal(res)
	if err != nil {
		t.Fatalf("marshal open result: %v", err)
	}
	var out openResult
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatalf("unmarshal open result: %v", err)
	}
	return out.Content
}

// TestAskFullLifecycleAnswerWaitAndOpen drives the complete happy path:
//  1. amg_ask creates the durable question and the forced in-session subscription;
//  2. The external channel receives the request with correlation id and options;
//  3. Channel returns the platform message id and state moves to "sent";
//  4. amg_wait is blocked on the forced subscription until the answer is released;
//  5. Channel emits the answer event via its bound background scope;
//  6. amg_wait returns the answer notification; amg_open reads the raw event;
//  7. Read by ask_id or correlation_id reports status="answered", answer_event_id and message_id.
func TestAskFullLifecycleAnswerWaitAndOpen(t *testing.T) {
	env := newAskEnv(t)
	ctx := context.Background()

	state, err := env.askTool(t, ctx, env.session.ID, map[string]any{
		"app":      "askchannel",
		"target":   "answer",
		"question": "Should we ship the release?",
		"options": []map[string]string{
			{"id": "yes", "label": "Yes"},
			{"id": "no", "label": "No"},
		},
	})
	if err != nil {
		t.Fatalf("amg_ask: %v", err)
	}
	if state.Status != model.AskStatusSent {
		t.Fatalf("expected sent status, got %+v", state)
	}
	if state.MessageID != "pm_1" {
		t.Fatalf("expected platform message id pm_1, got %q", state.MessageID)
	}
	if state.CorrelationID == "" || state.ID == "" {
		t.Fatalf("expected non-empty ids, got %+v", state)
	}
	if state.SubscriptionID == "" {
		t.Fatalf("expected forced subscription id, got %+v", state)
	}

	// Verify the external process actually received the question on its stdin pipe.
	askedPath := filepath.Join(env.controlDir, "asked_1.json")
	rawAsked, err := os.ReadFile(askedPath)
	if err != nil {
		t.Fatalf("read channel asked record: %v", err)
	}
	var askedRecord struct {
		Sequence int    `json:"sequence"`
		Mode     string `json:"mode"`
		Ask      struct {
			AppID   string `json:"app_id"`
			Caller  string `json:"caller"`
			Request struct {
				CorrelationID string            `json:"correlation_id"`
				Target        string            `json:"target"`
				Question      string            `json:"question"`
				Options       []model.AskOption `json:"options"`
			} `json:"request"`
		} `json:"ask"`
	}
	if err := json.Unmarshal(rawAsked, &askedRecord); err != nil {
		t.Fatalf("decode asked record: %v", err)
	}
	if askedRecord.Ask.Request.CorrelationID != state.CorrelationID {
		t.Fatalf("channel received correlation %q, expected %q", askedRecord.Ask.Request.CorrelationID, state.CorrelationID)
	}
	if askedRecord.Ask.Caller != env.session.ID {
		t.Fatalf("expected caller %q, got %q", env.session.ID, askedRecord.Ask.Caller)
	}

	// Wait asynchronously while the channel has not answered yet; release on signal.
	type waitResult struct {
		notif *model.Notification
		err   error
	}
	waitCh := make(chan waitResult, 1)
	go func() {
		n, err := env.waitNotification(t, context.Background(), env.session.ID, 10*time.Second)
		waitCh <- waitResult{notif: n, err: err}
	}()

	time.Sleep(50 * time.Millisecond)
	env.signalAnswer(t, 1)

	select {
	case res := <-waitCh:
		if res.err != nil {
			t.Fatalf("wait notification: %v", res.err)
		}
		if res.notif == nil {
			t.Fatal("wait timed out before notification arrived")
		}
		if res.notif.AppID != "askchannel" {
			t.Fatalf("expected notif for askchannel, got %+v", res.notif)
		}
		// Read raw event via amg_open.
		content := env.openEvent(t, ctx, env.session.ID, res.notif.EventID)
		if !strings.Contains(content, state.CorrelationID) {
			t.Fatalf("opened content does not mention correlation id: %s", content)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the answer notification")
	}

	// The durable question state settles to answered once the answer event is
	// admitted; poll it instead of assuming publish and resolve are instantaneous.
	answered := env.awaitAskStatus(t, ctx, state.ID, model.AskStatusAnswered)
	if answered.AnswerEventID == "" || answered.ResolvedAt == nil {
		t.Fatalf("expected resolved state, got %+v", answered)
	}

	// Read state by correlation_id.
	byCor, err := env.askTool(t, ctx, env.session.ID, map[string]string{"correlation_id": state.CorrelationID})
	if err != nil {
		t.Fatalf("read by correlation_id: %v", err)
	}
	if byCor.Status != model.AskStatusAnswered || byCor.ID != state.ID {
		t.Fatalf("expected the same answered state, got %+v", byCor)
	}
}

// TestAskDeadlineProducesExpiredFact proves that an unanswered question reaches
// the durable expired status, whether by scheduler fire or on read reconciliation.
func TestAskDeadlineProducesExpiredFact(t *testing.T) {
	env := newAskEnv(t)
	ctx := context.Background()

	// Scheduler lead floors at 1s. Schedule for 1200ms out.
	deadline := time.Now().UTC().Add(1200 * time.Millisecond)
	state, err := env.askTool(t, ctx, env.session.ID, map[string]any{
		"app":      "askchannel",
		"target":   "silent",
		"question": "Will you answer in time?",
		"deadline": deadline.Format(time.RFC3339Nano),
	})
	if err != nil {
		t.Fatalf("amg_ask: %v", err)
	}
	if state.Status != model.AskStatusSent {
		t.Fatalf("expected sent, got %+v", state)
	}

	// Wait for the deadline to pass.
	time.Sleep(1400 * time.Millisecond)

	read, err := env.askTool(t, ctx, env.session.ID, map[string]string{"ask_id": state.ID})
	if err != nil {
		t.Fatalf("read after deadline: %v", err)
	}
	if read.Status != model.AskStatusExpired {
		t.Fatalf("expected expired status, got %+v", read)
	}
	if read.ResolvedAt == nil {
		t.Fatalf("expected resolved_at on expiry, got %+v", read)
	}
}

// TestAskCallerEndedAnswersPreservedWithoutNewSession proves that when the
// asking session ends before the human answers:
//  1. The question status moves to "ended";
//  2. The answer still lands in the channel's stored events;
//  3. The answer does NOT create a new session or trigger a new turn;
//  4. The already-ended question is not rewritten to answered.
func TestAskCallerEndedAnswersPreservedWithoutNewSession(t *testing.T) {
	env := newAskEnv(t)
	ctx := context.Background()

	observer, err := env.svc.RegisterSession(ctx, model.Subscriber{
		ID:        "sess_ask_observer",
		Title:     "Ask Answer Observer",
		Harness:   "omp",
		Workspace: "/tmp/askobserver",
	})
	if err != nil {
		t.Fatalf("register observer session: %v", err)
	}
	// The observer subscribes to the channel's answer type, so the late channel
	// event has an ordinary in-session receiver that can read it back.
	subRaw, err := json.Marshal(map[string]any{
		"app":     "askchannel",
		"filters": []map[string]any{{"path": "type", "op": "eq", "value": "askchannel.answer"}},
	})
	if err != nil {
		t.Fatalf("marshal amg_subscribe args: %v", err)
	}
	if _, err := env.tools.Call(ctx, observer.ID, "amg_subscribe", subRaw); err != nil {
		t.Fatalf("observer subscribe: %v", err)
	}

	state, err := env.askTool(t, ctx, env.session.ID, map[string]any{
		"app":      "askchannel",
		"target":   "answer",
		"question": "Question for a session that is about to end",
	})
	if err != nil {
		t.Fatalf("amg_ask: %v", err)
	}

	// End the asking session explicitly.
	if err := env.svc.EndSession(ctx, env.session.ID); err != nil {
		t.Fatalf("end session: %v", err)
	}

	// Confirm question moved to ended.
	read, err := env.svc.AskState(ctx, env.session.ID, state.ID)
	if err != nil {
		t.Fatalf("read ask state after session end: %v", err)
	}
	if read.Status != model.AskStatusEnded {
		t.Fatalf("expected ended status, got %+v", read)
	}

	// Now release the answer from the channel.
	env.signalAnswer(t, 1)

	raw := env.awaitAnswerLog(t, 1)
	var published struct {
		Event struct {
			ID string `json:"id"`
		} `json:"event"`
	}
	_ = json.Unmarshal(raw, &published)
	if published.Event.ID == "" {
		t.Fatalf("answer event was not admitted: %s", raw)
	}

	// Verify the question status remained ended (not overwritten by the late answer).
	finalState, err := env.svc.AskState(ctx, env.session.ID, state.ID)
	if err != nil {
		t.Fatalf("read final ask state: %v", err)
	}
	if finalState.Status != model.AskStatusEnded {
		t.Fatalf("expected status to stay ended, got %q", finalState.Status)
	}
	if finalState.AnswerEventID != "" {
		t.Fatalf("ended question must not record an answer event, got %q", finalState.AnswerEventID)
	}

	// The late answer is an ordinary stored channel event: the observer session's
	// in-session subscription lists it, while nothing starts a new session or turn.
	pageRaw, err := json.Marshal(map[string]any{"app_id": "askchannel"})
	if err != nil {
		t.Fatalf("marshal amg_app args: %v", err)
	}
	listed := false
	deadline := time.Now().Add(10 * time.Second)
	for !listed && time.Now().Before(deadline) {
		res, err := env.tools.Call(ctx, observer.ID, "amg_app", pageRaw)
		if err != nil {
			t.Fatalf("observer amg_app: %v", err)
		}
		encoded, err := json.Marshal(res)
		if err != nil {
			t.Fatalf("marshal amg_app result: %v", err)
		}
		var page model.EventPage
		if err := json.Unmarshal(encoded, &page); err != nil {
			t.Fatalf("decode amg_app result: %v", err)
		}
		for _, row := range page.Events {
			if row.ID == published.Event.ID {
				listed = true
			}
		}
		if !listed {
			time.Sleep(20 * time.Millisecond)
		}
	}
	if !listed {
		t.Fatalf("the observer never listed the stored answer event %s", published.Event.ID)
	}

	// Verify no new session was created by the late answer.
	subscribers, err := env.svc.Subscribers(ctx)
	if err != nil {
		t.Fatalf("list subscribers: %v", err)
	}
	for _, sub := range subscribers {
		if sub.Kind == "session" && sub.ID != env.session.ID && sub.ID != observer.ID {
			t.Fatalf("unexpected session spawned: %+v", sub)
		}
	}
}

// TestAskIdempotencySameOperationDoesNotResend proves that repeating amg_ask
// with the same operation id returns the original state without a second send,
// while repeating the operation id with a different question is a conflict.
func TestAskIdempotencySameOperationDoesNotResend(t *testing.T) {
	env := newAskEnv(t)
	ctx := context.Background()

	const opID = "op_smoke_ask_idempotent"
	state1, err := env.askToolWithOp(t, ctx, env.session.ID, opID, map[string]any{
		"app":      "askchannel",
		"target":   "answer",
		"question": "Idempotent question",
	})
	if err != nil {
		t.Fatalf("amg_ask 1: %v", err)
	}

	// Repeat exact question with the same operation id.
	state2, err := env.askToolWithOp(t, ctx, env.session.ID, opID, map[string]any{
		"app":      "askchannel",
		"target":   "answer",
		"question": "Idempotent question",
	})
	if err != nil {
		t.Fatalf("amg_ask replay: %v", err)
	}
	if state2.ID != state1.ID || state2.CorrelationID != state1.CorrelationID {
		t.Fatalf("replay returned a different question: %+v vs %+v", state1, state2)
	}

	// Only one send reached the channel process.
	matches, _ := filepath.Glob(filepath.Join(env.controlDir, "asked_*.json"))
	if len(matches) != 1 {
		t.Fatalf("expected exactly 1 channel send, found %d: %v", len(matches), matches)
	}

	// Same operation id with a different question must fail as a conflict.
	_, conflictErr := env.askToolWithOp(t, ctx, env.session.ID, opID, map[string]any{
		"app":      "askchannel",
		"target":   "answer",
		"question": "Different question body",
	})
	if conflictErr == nil {
		t.Fatal("expected conflict for different question with same operation id, got success")
	}
	if !strings.Contains(conflictErr.Error(), "conflict") {
		t.Fatalf("expected conflict in error message, got: %v", conflictErr)
	}
}

// TestAskRefusalBranchesProveDispatchedVsUnknown proves that Dispatched=false
// cleans up everything (abandon) and returns the error, while an in-flight
// failure (Dispatched=true, crash, or no message_id) leaves the question in
// durable "unknown" status without retrying.
func TestAskRefusalBranchesProveDispatchedVsUnknown(t *testing.T) {
	env := newAskEnv(t)
	ctx := context.Background()

	// 1. Dispatched=false branch: definitive refusal cleans up the ask row and subscription.
	_, err := env.askTool(t, ctx, env.session.ID, map[string]any{
		"app":      "askchannel",
		"target":   "refuse",
		"question": "Definitive refusal probe",
	})
	var askErr *model.AskError
	if !errors.As(err, &askErr) {
		t.Fatalf("expected *model.AskError from refusal, got %T: %v", err, err)
	}
	if askErr.Code != "refused" || askErr.Dispatched {
		t.Fatalf("expected a coded non-dispatched refusal, got %+v", askErr)
	}
	// Verify no pending question was left behind for this session.
	// A new ask immediately succeeds because abandon cleaned up.
	subs, err := env.svc.SubscriptionsForSubscriber(ctx, env.session.ID)
	if err != nil {
		t.Fatalf("list subs: %v", err)
	}
	for _, sub := range subs {
		if sub.App == "askchannel" {
			t.Fatalf("expected abandon to delete subscription, found: %+v", sub)
		}
	}

	// 2. Dispatched=true branch: refuse-sent records unknown status.
	stateDispatched, err := env.askTool(t, ctx, env.session.ID, map[string]any{
		"app":      "askchannel",
		"target":   "refuse-sent",
		"question": "Dispatched refusal probe",
	})
	if err != nil {
		t.Fatalf("expected question saved as unknown, got error: %v", err)
	}
	if stateDispatched.Status != model.AskStatusUnknown {
		t.Fatalf("expected unknown status for dispatched error, got %+v", stateDispatched)
	}

	// An unknown outcome may still be answered: the channel reported a lost send,
	// so a late human answer is exactly what settles the question.
	env.signalAnswer(t, 2)
	env.awaitAnswerLog(t, 2)
	env.awaitAskStatus(t, ctx, stateDispatched.ID, model.AskStatusAnswered)

	// 3. Invalid receipt (missing message_id): treated as unknown.
	stateNoID, err := env.askTool(t, ctx, env.session.ID, map[string]any{
		"app":      "askchannel",
		"target":   "no-id",
		"question": "No-id receipt probe",
	})
	if err != nil {
		t.Fatalf("expected saved unknown, got error: %v", err)
	}
	if stateNoID.Status != model.AskStatusUnknown {
		t.Fatalf("expected unknown status for no-id receipt, got %+v", stateNoID)
	}
}

// TestAskValidationRejectsUndeclaredAppInvalidOptionsAndForeignCorrelation
// proves authority and shape validation:
//  1. Asking an App that did not declare ask capability is rejected.
//  2. Duplicate option ids or missing fields are rejected.
//  3. An answer event carrying a foreign correlation id does not move the question.
func TestAskValidationRejectsUndeclaredAppInvalidOptionsAndForeignCorrelation(t *testing.T) {
	env := newAskEnv(t)
	ctx := context.Background()

	// 1. Asking an App without ask capability (e.g. built-in inbox).
	_, err := env.askTool(t, ctx, env.session.ID, map[string]any{
		"app":      "inbox",
		"target":   "user",
		"question": "Can inbox ask?",
	})
	if err == nil {
		t.Fatal("expected failure asking an App without ask capability")
	}
	if !strings.Contains(err.Error(), "does not accept questions") {
		t.Fatalf("expected 'does not accept questions' error, got: %v", err)
	}

	// Unknown App is refused before anything is stored.
	_, err = env.askTool(t, ctx, env.session.ID, map[string]any{
		"app":      "ghost_app",
		"target":   "user",
		"question": "Can a ghost App ask?",
	})
	if err == nil || !strings.Contains(err.Error(), "unknown app") {
		t.Fatalf("expected 'unknown app' refusal, got: %v", err)
	}

	// Reading a question by a correlation id that never existed is not found.
	_, err = env.askTool(t, ctx, env.session.ID, map[string]string{"correlation_id": "cor_never_issued"})
	if err == nil || !strings.Contains(err.Error(), "not found") {
		t.Fatalf("expected 'not found' for a foreign correlation id, got: %v", err)
	}

	// A question with no body never reaches the channel.
	_, err = env.askTool(t, ctx, env.session.ID, map[string]any{
		"app":    "askchannel",
		"target": "answer",
	})
	if err == nil || !strings.Contains(err.Error(), "question is required") {
		t.Fatalf("expected 'question is required' refusal, got: %v", err)
	}

	// 2. Duplicate option IDs.
	_, err = env.askTool(t, ctx, env.session.ID, map[string]any{
		"app":      "askchannel",
		"target":   "answer",
		"question": "Duplicate options probe",
		"options": []map[string]string{
			{"id": "opt1", "label": "First"},
			{"id": "opt1", "label": "Second with same id"},
		},
	})
	if err == nil {
		t.Fatal("expected failure on duplicate option ids")
	}
	if !strings.Contains(err.Error(), "duplicate option id") {
		t.Fatalf("expected 'duplicate option id' error, got: %v", err)
	}

	// 3. Answer with foreign correlation id does not resolve the question.
	state, err := env.askTool(t, ctx, env.session.ID, map[string]any{
		"app":      "askchannel",
		"target":   "answer-wrong",
		"question": "Foreign correlation probe",
	})
	if err != nil {
		t.Fatalf("amg_ask: %v", err)
	}
	// The foreign answer is the first send to the channel in this test; wait for
	// its publish to complete, then prove the question was not moved by it.
	env.signalAnswer(t, 1)
	env.awaitAnswerLog(t, 1)

	current, err := env.svc.AskState(ctx, env.session.ID, state.ID)
	if err != nil {
		t.Fatalf("read ask state: %v", err)
	}
	if current.Status != model.AskStatusSent {
		t.Fatalf("expected question to remain sent despite foreign answer, got %+v", current)
	}
}

// TestAskProtocolTimeoutUnknownNeverResent covers the write-then-lost path a
// crash cannot: the channel reads the question frame and simply never answers.
// Core's own send timeout must decide an unknown outcome, keep the question
// readable, and never put the question on the wire a second time.
func TestAskProtocolTimeoutUnknownNeverResent(t *testing.T) {
	env := newAskEnv(t)
	ctx := context.Background()

	const opID = "op_ask_protocol_timeout"
	started := time.Now()
	state, err := env.askToolWithOp(t, ctx, env.session.ID, opID, map[string]any{
		"app":      "askchannel",
		"target":   "hang",
		"question": "The platform never answers the send",
	})
	if err != nil {
		t.Fatalf("amg_ask over a hung channel: %v", err)
	}
	if state.Status != model.AskStatusUnknown {
		t.Fatalf("expected unknown after the send timeout, got %+v", state)
	}
	if elapsed := time.Since(started); elapsed < 14*time.Second {
		t.Fatalf("expected Core's 15s send timeout to bound the call, returned after %v", elapsed)
	}

	asked := func() int {
		matches, _ := filepath.Glob(filepath.Join(env.controlDir, "asked_*.json"))
		return len(matches)
	}
	if got := asked(); got != 1 {
		t.Fatalf("expected exactly 1 channel send, found %d", got)
	}

	// Replaying the operation returns the stored unknown state; nothing is sent again.
	replay, err := env.askToolWithOp(t, ctx, env.session.ID, opID, map[string]any{
		"app":      "askchannel",
		"target":   "hang",
		"question": "The platform never answers the send",
	})
	if err != nil {
		t.Fatalf("replay of the timed-out operation: %v", err)
	}
	if replay.ID != state.ID || replay.Status != model.AskStatusUnknown {
		t.Fatalf("expected the stored unknown state on replay, got %+v", replay)
	}
	if got := asked(); got != 1 {
		t.Fatalf("replay re-sent the question: %d sends", got)
	}

	// The unknown question stays readable as its own fact.
	read, err := env.askTool(t, ctx, env.session.ID, map[string]string{"ask_id": state.ID})
	if err != nil {
		t.Fatalf("read the unknown question: %v", err)
	}
	if read.Status != model.AskStatusUnknown || read.MessageID != "" {
		t.Fatalf("expected a readable unknown question without a message id, got %+v", read)
	}
}
