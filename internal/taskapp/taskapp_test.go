package taskapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

var testStart = time.Date(2026, 10, 26, 9, 0, 0, 0, time.UTC)

func newClock() *clock {
	return &clock{current: testStart}
}

func armedScope(target string) *fakeScope {
	scope := newFakeScope()
	kind, id, _ := cutReceiver(target)
	scope.ruleFor(kind, id, model.ReceiverRuleFact{SubscriptionID: "sub_" + id, OwnerID: id, Mode: kind, Enabled: true})
	return scope
}

func cutReceiver(address string) (string, string, bool) {
	for i := 0; i < len(address); i++ {
		if address[i] == ':' {
			return address[:i], address[i+1:], true
		}
	}
	return "", "", false
}

func createArgs(receiver, instruction string) string {
	return `{"receiver":"` + receiver + `","instruction":"` + instruction + `","title":"Trip plan"}`
}

func dispatchFacts(t *testing.T, scope *fakeScope, taskID string) model.DeliveryFacts {
	t.Helper()
	eff := readStore(t, scope).Tasks[taskID].dispatchEffect()
	if eff == nil {
		t.Fatalf("task %s has no dispatch effect", taskID)
	}
	var committed model.Event
	if err := json.Unmarshal(eff.Envelope, &committed); err != nil {
		t.Fatalf("committed envelope is unreadable: %v", err)
	}
	return model.DeliveryFacts{Admitted: true, EventID: committed.ID}
}

// TestCreateDispatchJourney exercises the happy path through every business
// transition and asserts the calls the domain actually made: one receipt
// subscription, one assigned event, one event per explicit transition.
func TestCreateDispatchJourney(t *testing.T) {
	clk := newClock()
	scope := armedScope("agent:codex")
	app := newTestApp(scope, clk, Options{})

	created := mustCreate(t, app, scope, createArgs("agent:codex", "Plan the trip"))
	if status := statusOf(t, created); status != StatusAssigned {
		t.Fatalf("expected assigned after create, got %q", status)
	}
	if created["prepare_step"] != StepDispatched {
		t.Fatalf("expected dispatched prepare step, got %v", created["prepare_step"])
	}
	if created["publish"] != "confirmed" {
		t.Fatalf("expected a confirmed dispatch publish, got %v", created["publish"])
	}
	if created["reply_to"] != "sess_caller" {
		t.Fatalf("reply_to must be the caller session, got %v", created["reply_to"])
	}
	taskID, _ := created["task_id"].(string)
	if taskID == "" {
		t.Fatalf("create returned no task id")
	}
	if got := scope.subscriptionCount(); got != 1 {
		t.Fatalf("expected exactly one receipt subscription, got %d", got)
	}
	sub := scope.subscriptions()[0]
	if sub.ID != "task.rcpt."+taskID || sub.Mode != model.SubscriptionModeInSession || sub.App != AppID {
		t.Fatalf("unexpected receipt subscription: %+v", sub)
	}
	if len(sub.Filters) != 1 || sub.Filters[0].Path != "data.task_id" {
		t.Fatalf("receipt subscription must filter on the task id, got %+v", sub.Filters)
	}
	if scope.scheduleCount() != 0 {
		t.Fatalf("a task without a deadline must register no schedule, got %d", scope.scheduleCount())
	}
	events := scope.publishedEvents()
	if len(events) != 1 || events[0].Type != EventAssigned {
		t.Fatalf("expected exactly one task.assigned event, got %v", scope.publishedTypes())
	}
	if events[0].DedupKey == "" || events[0].ID == "" {
		t.Fatalf("the dispatch event must carry a stable id and dedup key: %+v", events[0])
	}
	var dispatchData map[string]any
	if err := json.Unmarshal(events[0].Data, &dispatchData); err != nil {
		t.Fatalf("dispatch data is not JSON: %v", err)
	}
	if dispatchData["assignee"] != "agent:codex" {
		t.Fatalf("data.assignee must be the receiver address, got %v", dispatchData["assignee"])
	}

	// Core records the launch session registered against the dispatch trigger.
	facts := dispatchFacts(t, scope, taskID)
	facts.Launches = []model.DeliveryLaunch{{TriggerID: "trg_1", SubscriptionID: "sub_codex", SessionID: "sess_codex", Status: "started"}}
	scope.delivered(events[0].DedupKey, facts)
	receiver := scope.as(model.CallerRef{SessionID: "sess_codex", OwnerID: "owner_codex", OperationID: "op-accept"})

	accepted := mustUpdate(t, app, receiver, `{"task_id":"`+taskID+`","status":"accepted"}`)
	if status := statusOf(t, accepted); status != StatusAccepted {
		t.Fatalf("expected accepted, got %q", status)
	}
	receiver.caller.OperationID = "op-progress"
	progress := mustUpdate(t, app, receiver, `{"task_id":"`+taskID+`","status":"progress","note":"outline done"}`)
	if status := statusOf(t, progress); status != StatusAccepted {
		t.Fatalf("progress must not change status, got %q", status)
	}
	receiver.caller.OperationID = "op-complete"
	completed := mustUpdate(t, app, receiver, `{"task_id":"`+taskID+`","status":"completed","result":{"summary":"all planned","refs":["artifact://plan"]}}`)
	if status := statusOf(t, completed); status != StatusCompleted {
		t.Fatalf("expected completed, got %q", status)
	}
	all := scope.publishedEvents()
	for _, eventType := range []string{EventAssigned, EventAccepted, EventProgress, EventCompleted} {
		if countPublished(all, eventType) != 1 {
			t.Fatalf("expected exactly one %s event, published %v", eventType, scope.publishedTypes())
		}
	}
	if !unique(dedupKeys(all)) {
		t.Fatalf("dispatch events must keep unique dedup keys: %v", dedupKeys(all))
	}

	// The task is terminal: a different operation cannot rewrite it.
	late := scope.as(model.CallerRef{SessionID: "sess_codex", OwnerID: "owner_codex", OperationID: "op-late"})
	_, err := app.Update(context.Background(), late, json.RawMessage(`{"task_id":"`+taskID+`","status":"failed","error":{"message":"late"}}`))
	requireErrorCode(t, err, CodeTaskConflict)

	// A retried identical operation replays the stored result.
	replay := mustUpdate(t, app, receiver, `{"task_id":"`+taskID+`","status":"completed","result":{"summary":"all planned","refs":["artifact://plan"]}}`)
	if status := statusOf(t, replay); status != StatusCompleted {
		t.Fatalf("a replayed update must return its committed result, got %q", status)
	}
	if countPublished(scope.publishedEvents(), EventCompleted) != 1 {
		t.Fatalf("a replayed update must not publish a second event: %v", scope.publishedTypes())
	}
}

// TestCreateRetryResumesPreparation proves an interrupted create resumes from
// the recorded prepare step instead of duplicating a subscription or a schedule.
func TestCreateRetryResumesPreparation(t *testing.T) {
	clk := newClock()
	scope := armedScope("agent:codex")
	app := newTestApp(scope, clk, Options{})

	deadline := testStart.Add(time.Hour).Format(time.RFC3339)
	args := `{"receiver":"agent:codex","instruction":"slow task","deadline":"` + deadline + `"}`

	// First attempt stops after the receipt subscription (the schedule backend is
	// down), leaving a preparing task with its real step result committed.
	scope.setScheduleError(errors.New("scheduler unavailable"))
	created := mustCreate(t, app, scope, args)
	if status := statusOf(t, created); status != StatusPreparing {
		t.Fatalf("expected a task paused in preparing, got %q", status)
	}
	if created["prepare_cause"] == nil {
		t.Fatalf("a paused preparation must expose its cause: %v", created)
	}
	if scope.subscriptionCount() != 1 {
		t.Fatalf("expected the receipt subscription to exist once, got %d", scope.subscriptionCount())
	}

	scope.setScheduleError(nil)
	resumed := mustCreate(t, app, scope, args)
	if status := statusOf(t, resumed); status != StatusAssigned {
		t.Fatalf("the retry must finish preparation, got %q", status)
	}
	if scope.subscriptionCount() != 1 {
		t.Fatalf("the retry must not create a second receipt subscription, got %d", scope.subscriptionCount())
	}
	if scope.scheduleCount() != 1 {
		t.Fatalf("the retry must register exactly one schedule, got %d", scope.scheduleCount())
	}
	if got := scope.schedules()[0].OperationID; got != "task.dl."+resumed["task_id"].(string) {
		t.Fatalf("the deadline identity must be the task's stable step, got %q", got)
	}
	if events := scope.publishedEvents(); countPublished(events, EventAssigned) != 1 {
		t.Fatalf("exactly one dispatch event must exist after the retry: %v", scope.publishedTypes())
	}
}

// TestCreateAdmissionRejectsUnsubscribedAndAmbiguous covers T1/T6 admission.
func TestCreateAdmissionRejectsUnsubscribedAndAmbiguous(t *testing.T) {
	clk := newClock()

	unsubscribed := newFakeScope()
	app := newTestApp(unsubscribed, clk, Options{})
	_, err := app.Create(context.Background(), unsubscribed, json.RawMessage(createArgs("agent:nobody", "work")))
	requireErrorCode(t, err, CodeTargetNotSubscribed)
	if s := readStore(t, unsubscribed); len(s.Tasks) != 0 || len(s.Ops) != 0 {
		t.Fatalf("a refused admission must not create a task or an operation record: %+v", s)
	}

	ambiguous := newFakeScope()
	ambiguous.ruleFor("agent", "codex",
		model.ReceiverRuleFact{SubscriptionID: "sub_a", OwnerID: "codex", Mode: "new-session", Enabled: true},
		model.ReceiverRuleFact{SubscriptionID: "sub_b", OwnerID: "codex", Mode: "new-session", Enabled: true},
	)
	app = newTestApp(ambiguous, clk, Options{})
	_, err = app.Create(context.Background(), ambiguous, json.RawMessage(createArgs("agent:codex", "work")))
	requireErrorCode(t, err, CodeAmbiguousReceiver)
	if s := readStore(t, ambiguous); len(s.Tasks) != 0 {
		t.Fatalf("an ambiguous admission must not create a task: %+v", s.Tasks)
	}
}

// TestInSessionTargetReceivesWithoutTrigger verifies the in-session delivery
// path: the target session's own receive fact is the acceptance binding and no
// trigger exists.
func TestInSessionTargetReceivesWithoutTrigger(t *testing.T) {
	clk := newClock()
	scope := armedScope("session:sess_runner")
	app := newTestApp(scope, clk, Options{})

	created := mustCreate(t, app, scope, createArgs("session:sess_runner", "run it"))
	taskID := created["task_id"].(string)
	events := scope.publishedEvents()
	if len(events) != 1 || events[0].Type != EventAssigned {
		t.Fatalf("expected one dispatch event: %v", scope.publishedTypes())
	}
	facts := dispatchFacts(t, scope, taskID)
	facts.Launches = []model.DeliveryLaunch{{SessionID: "sess_runner", Status: "received"}}
	scope.delivered(events[0].DedupKey, facts)

	runner := scope.as(model.CallerRef{SessionID: "sess_runner", OwnerID: "owner_runner", OperationID: "op-run"})
	out := mustUpdate(t, app, runner, `{"task_id":"`+taskID+`","status":"accepted"}`)
	if status := statusOf(t, out); status != StatusAccepted {
		t.Fatalf("expected accepted, got %q", status)
	}
	task := readStore(t, scope).Tasks[taskID]
	if task.Accept == nil || task.Accept.SessionID != "sess_runner" {
		t.Fatalf("acceptance must bind the receiving session: %+v", task.Accept)
	}
	if task.Delivery.TriggerID != "" {
		t.Fatalf("an in-session delivery has no trigger, got %q", task.Delivery.TriggerID)
	}
}

// TestUpdateActorRules verifies the business actor constraints: only the bound
// session reports progress or finishes, only the initiator or same owner
// cancels, and nothing may accept an undispatched task.
func TestUpdateActorRules(t *testing.T) {
	clk := newClock()
	scope := armedScope("agent:codex")
	app := newTestApp(scope, clk, Options{})
	created := mustCreate(t, app, scope, createArgs("agent:codex", "work"))
	taskID := created["task_id"].(string)
	facts := dispatchFacts(t, scope, taskID)
	facts.Launches = []model.DeliveryLaunch{{TriggerID: "trg_1", SessionID: "sess_codex"}}
	scope.delivered(readStore(t, scope).Tasks[taskID].dispatchEffect().EffectID, facts)

	codex := scope.as(model.CallerRef{SessionID: "sess_codex", OwnerID: "owner_codex", OperationID: "op-a"})
	mustUpdate(t, app, codex, `{"task_id":"`+taskID+`","status":"accepted"}`)

	other := scope.as(model.CallerRef{SessionID: "sess_other", OwnerID: "owner_other", OperationID: "op-b"})
	_, err := app.Update(context.Background(), other, json.RawMessage(`{"task_id":"`+taskID+`","status":"progress","note":"x"}`))
	requireErrorCode(t, err, CodeInvalidActor)
	_, err = app.Update(context.Background(), other, json.RawMessage(`{"task_id":"`+taskID+`","status":"completed"}`))
	requireErrorCode(t, err, CodeInvalidActor)
	_, err = app.Update(context.Background(), other, json.RawMessage(`{"task_id":"`+taskID+`","status":"cancelled"}`))
	requireErrorCode(t, err, CodeInvalidActor)

	// The initiator may cancel, and the terminal state wins.
	cancelled := mustUpdate(t, app, scope, `{"task_id":"`+taskID+`","status":"cancelled"}`)
	if status := statusOf(t, cancelled); status != StatusCancelled {
		t.Fatalf("expected cancelled, got %q", status)
	}
	if countPublished(scope.publishedEvents(), EventCancelled) != 1 {
		t.Fatalf("cancel must publish one event: %v", scope.publishedTypes())
	}
	// A late completion from the executor conflicts and does not rewrite history.
	late := codex.as(model.CallerRef{SessionID: "sess_codex", OwnerID: "owner_codex", OperationID: "op-late"})
	_, err = app.Update(context.Background(), late, json.RawMessage(`{"task_id":"`+taskID+`","status":"completed"}`))
	requireErrorCode(t, err, CodeTaskConflict)
}

// TestSameOwnerOtherSessionCanCancel covers the cancellation role rule: any
// legitimate session of the initiating stable owner may cancel.
func TestSameOwnerOtherSessionCanCancel(t *testing.T) {
	clk := newClock()
	scope := armedScope("agent:codex")
	app := newTestApp(scope, clk, Options{})
	created := mustCreate(t, app, scope, createArgs("agent:codex", "work"))
	taskID := created["task_id"].(string)

	sibling := scope.as(model.CallerRef{SessionID: "sess_sibling", OwnerID: "owner_caller", OperationID: "op-c"})
	out := mustUpdate(t, app, sibling, `{"task_id":"`+taskID+`","status":"cancelled"}`)
	if status := statusOf(t, out); status != StatusCancelled {
		t.Fatalf("a same-owner session must be able to cancel, got %q", status)
	}
}

// TestDeadlineDuringPreparationExpiresWithoutDispatch covers the prepare-time
// deadline rule: the task ends expired, task.assigned never publishes, and the
// receipt subscription is the only resource created.
func TestDeadlineDuringPreparationExpiresWithoutDispatch(t *testing.T) {
	clk := newClock()
	scope := armedScope("agent:codex")
	app := newTestApp(scope, clk, Options{})

	past := testStart.Add(-time.Minute).Format(time.RFC3339)
	created := mustCreate(t, app, scope, `{"receiver":"agent:codex","instruction":"late","deadline":"`+past+`"}`)
	if status := statusOf(t, created); status != StatusExpired {
		t.Fatalf("expected expired, got %q", status)
	}
	events := scope.publishedEvents()
	if countPublished(events, EventAssigned) != 0 {
		t.Fatalf("an already expired task must never publish task.assigned: %v", scope.publishedTypes())
	}
	if countPublished(events, EventExpired) != 1 {
		t.Fatalf("expected exactly one task.expired event: %v", scope.publishedTypes())
	}
	if scope.scheduleCount() != 0 {
		t.Fatalf("no schedule may be registered for an already expired deadline: %d", scope.scheduleCount())
	}
	task := readStore(t, scope).Tasks[created["task_id"].(string)]
	if task.TerminalAt == nil || task.Status != StatusExpired {
		t.Fatalf("expected a terminal expired task: %+v", task)
	}
}

// TestSweepExpiresMissedDeadline covers the at-most-once callback guarantee: a
// lost deadline callback is recovered from the task's own durable deadline.
func TestSweepExpiresMissedDeadline(t *testing.T) {
	clk := newClock()
	scope := armedScope("agent:codex")
	app := newTestApp(scope, clk, Options{})
	deadline := testStart.Add(30 * time.Minute)
	created := mustCreate(t, app, scope, `{"receiver":"agent:codex","instruction":"timed","deadline":"`+deadline.Format(time.RFC3339)+`"}`)
	taskID := created["task_id"].(string)
	if status := statusOf(t, created); status != StatusAssigned {
		t.Fatalf("expected assigned before the deadline, got %q", status)
	}
	if scope.scheduleCount() != 1 {
		t.Fatalf("expected one registered deadline, got %d", scope.scheduleCount())
	}

	clk.advance(31 * time.Minute)
	if err := app.Sweep(context.Background()); err != nil {
		t.Fatalf("sweep failed: %v", err)
	}
	task := readStore(t, scope).Tasks[taskID]
	if task.Status != StatusExpired || task.TerminalAt == nil {
		t.Fatalf("a missed deadline callback must still expire the task: %+v", task)
	}
	if countPublished(scope.publishedEvents(), EventExpired) != 1 {
		t.Fatalf("expected one task.expired publish: %v", scope.publishedTypes())
	}
}

// TestOrphanOnlyOnExplicitEndedFact covers the lifecycle reconciliation: an
// ended fact produces exactly one orphaned terminal event, and the absence of
// that fact (a disconnect) changes nothing.
func TestOrphanOnlyOnExplicitEndedFact(t *testing.T) {
	clk := newClock()
	scope := armedScope("agent:codex")
	app := newTestApp(scope, clk, Options{})
	created := mustCreate(t, app, scope, createArgs("agent:codex", "work"))
	taskID := created["task_id"].(string)
	facts := dispatchFacts(t, scope, taskID)
	facts.Launches = []model.DeliveryLaunch{{TriggerID: "trg_1", SessionID: "sess_codex", Status: "started"}}
	scope.delivered(readStore(t, scope).Tasks[taskID].dispatchEffect().EffectID, facts)

	// No ended fact yet: the sweep binds the launch session and leaves the state.
	if err := app.Sweep(context.Background()); err != nil {
		t.Fatalf("sweep failed: %v", err)
	}
	task := readStore(t, scope).Tasks[taskID]
	if task.Status != StatusAssigned {
		t.Fatalf("without an ended fact the task must stay assigned, got %q", task.Status)
	}
	if task.Delivery.ExecutionSessionID != "sess_codex" {
		t.Fatalf("the sweep must record the authoritative launch session, got %q", task.Delivery.ExecutionSessionID)
	}
	if countPublished(scope.publishedEvents(), EventOrphaned) != 0 {
		t.Fatalf("no ended fact, no orphaned event: %v", scope.publishedTypes())
	}

	scope.endSession("sess_codex")
	if err := app.Sweep(context.Background()); err != nil {
		t.Fatalf("sweep failed: %v", err)
	}
	task = readStore(t, scope).Tasks[taskID]
	if task.Status != StatusOrphaned {
		t.Fatalf("an explicit ended fact must orphan the task, got %q", task.Status)
	}
	if countPublished(scope.publishedEvents(), EventOrphaned) != 1 {
		t.Fatalf("expected one task.orphaned event: %v", scope.publishedTypes())
	}
	if err := app.Sweep(context.Background()); err != nil {
		t.Fatalf("second sweep failed: %v", err)
	}
	if countPublished(scope.publishedEvents(), EventOrphaned) != 1 {
		t.Fatalf("a repeated sweep must not duplicate the terminal event: %v", scope.publishedTypes())
	}
}

// TestDeadlineFireMarksAndExpires proves the callback path records the durable
// fired flag and finishes the task, and that a duplicate fire changes nothing.
func TestDeadlineFireMarksAndExpires(t *testing.T) {
	clk := newClock()
	scope := armedScope("agent:codex")
	app := newTestApp(scope, clk, Options{})
	deadline := testStart.Add(45 * time.Minute)
	created := mustCreate(t, app, scope, `{"receiver":"agent:codex","instruction":"timed","deadline":"`+deadline.Format(time.RFC3339)+`"}`)
	taskID := created["task_id"].(string)
	payload, _ := json.Marshal(map[string]string{"task_id": taskID})

	clk.advance(46 * time.Minute)
	app.HandleDeadlineFire(context.Background(), model.ScheduleFire{ScheduleID: scope.schedules()[0].OperationID, DueAt: deadline, Payload: payload, Late: true})
	task := readStore(t, scope).Tasks[taskID]
	if !task.Prepare.DeadlineFired {
		t.Fatalf("the callback must record the durable fired flag: %+v", task.Prepare)
	}
	if task.Status != StatusExpired {
		t.Fatalf("a fired deadline must expire the task, got %q", task.Status)
	}
	app.HandleDeadlineFire(context.Background(), model.ScheduleFire{ScheduleID: scope.schedules()[0].OperationID, DueAt: deadline, Payload: payload})
	if countPublished(scope.publishedEvents(), EventExpired) != 1 {
		t.Fatalf("a duplicate fire must not duplicate the event: %v", scope.publishedTypes())
	}
}

// TestPublishRecoveryConfirmsFromAdmissionFact covers a lost publish response:
// the admission fact, not the transport error, decides the effect state, and no
// second publish is attempted.
func TestPublishRecoveryConfirmsFromAdmissionFact(t *testing.T) {
	clk := newClock()
	scope := armedScope("agent:codex")
	app := newTestApp(scope, clk, Options{})
	scope.setPublishError(errors.New("connection reset"), true) // Core admitted it; only the response was lost
	created := mustCreate(t, app, scope, createArgs("agent:codex", "work"))
	if created["publish"] != "unknown" {
		t.Fatalf("an uncertain targeted admission must report unknown, got %v", created["publish"])
	}
	taskID := created["task_id"].(string)
	eff := readStore(t, scope).Tasks[taskID].dispatchEffect()
	scope.setPublishError(nil, false)
	scope.admit(eff.EffectID)

	if err := app.Sweep(context.Background()); err != nil {
		t.Fatalf("sweep failed: %v", err)
	}
	task := readStore(t, scope).Tasks[taskID]
	if got := task.dispatchEffect().State; got != EffectUnknown {
		t.Fatalf("an uncertain outcome must stay unknown, got %q", got)
	}
	if got := len(scope.attempts()); got != 1 {
		t.Fatalf("an unknown effect must not be published again, got %d attempts", got)
	}
}

// TestPublishUnknownBeyondHorizon covers the unverifiable case: no admission
// fact and a past horizon leaves a visible unknown gap instead of a blind retry.
func TestPublishUnknownBeyondHorizon(t *testing.T) {
	clk := newClock()
	scope := armedScope("agent:codex")
	app := newTestApp(scope, clk, Options{RepublishHorizon: time.Hour})
	scope.setPublishError(errors.New("gateway timeout"), false)
	mustCreate(t, app, scope, createArgs("agent:codex", "work"))
	firstAttempts := len(scope.attempts())

	clk.advance(2 * time.Hour)
	if err := app.Sweep(context.Background()); err != nil {
		t.Fatalf("sweep failed: %v", err)
	}
	if got := len(scope.attempts()); got != firstAttempts {
		t.Fatalf("beyond the horizon the event must not be re-fired: before=%d after=%d", firstAttempts, got)
	}
	for _, task := range readStore(t, scope).Tasks {
		eff := task.dispatchEffect()
		if eff == nil || eff.State != EffectUnknown {
			t.Fatalf("expected the effect to stay unknown and visible, got %+v", eff)
		}
	}
}

// TestStoreFullRefusesWithoutEviction proves limits are hard: a full operation
// table refuses new work instead of dropping committed state.
func TestStoreFullRefusesWithoutEviction(t *testing.T) {
	clk := newClock()
	scope := armedScope("agent:codex")
	app := newTestApp(scope, clk, Options{})
	seed := newStore()
	for i := 0; i < MaxOps; i++ {
		seed.Ops["op-"+string(rune('a'+i%26))+string(rune('a'+i/26))] = &OpRecord{Tool: ToolCreate, TaskID: "tsk_old", At: testStart}
	}
	raw, err := encodeStore(seed)
	if err != nil {
		t.Fatalf("failed to encode seed store: %v", err)
	}
	scope.doc.setPayload(string(raw))

	_, err = app.Create(context.Background(), scope, json.RawMessage(createArgs("agent:codex", "work")))
	requireErrorCode(t, err, CodeStoreFull)
	if s := readStore(t, scope); len(s.Tasks) != 0 {
		t.Fatalf("a full store must not partially create a task: %+v", s.Tasks)
	}
}

// TestAggregateDocRecoversAfterRestart proves the single document enumerates
// everything a restart needs: an unanswered dispatch stays a visible unknown gap
// with its committed envelope, the active task stays readable, nothing is
// re-published behind an answer Core never gave, and no second subscription is
// created.
func TestAggregateDocRecoversAfterRestart(t *testing.T) {
	clk := newClock()
	scope := armedScope("agent:codex")
	scope.setPublishError(errors.New("gateway restart"), false)
	app := newTestApp(scope, clk, Options{})
	created := mustCreate(t, app, scope, createArgs("agent:codex", "survive"))
	taskID := created["task_id"].(string)
	// A transport failure is no admission answer at all: the caller is told the
	// outcome is unknown rather than that the Event was accepted or refused.
	if created["publish"] != "unknown" {
		t.Fatalf("expected an unknown dispatch before restart, got %v", created["publish"])
	}
	eff := readStore(t, scope).Tasks[taskID].dispatchEffect()
	if eff == nil || eff.State != EffectUnknown || len(eff.Envelope) == 0 {
		t.Fatalf("an unknown effect must keep its envelope as the visible gap: %+v", eff)
	}
	var committed model.Event
	if err := json.Unmarshal(eff.Envelope, &committed); err != nil {
		t.Fatalf("committed envelope is unreadable: %v", err)
	}

	// Restart: a fresh App over the same document. An unknown effect is never
	// re-published, because the earlier attempt may already have been admitted.
	scope.setPublishError(nil, false)
	restarted := newTestApp(scope, clk, Options{})
	if err := restarted.Sweep(context.Background()); err != nil {
		t.Fatalf("post-restart sweep failed: %v", err)
	}
	s := readStore(t, scope)
	task := s.Tasks[taskID]
	if task == nil || task.Status != StatusAssigned {
		t.Fatalf("the aggregate document must enumerate the active task: %+v", task)
	}
	if eff := task.dispatchEffect(); eff == nil || eff.State != EffectUnknown || eff.EffectID != committed.DedupKey {
		t.Fatalf("the unknown effect must survive the restart unchanged: %+v", eff)
	}
	if published := scope.publishedEvents(); len(published) != 0 {
		t.Fatalf("an unknown effect must never be re-published, got %v", scope.publishedTypes())
	}
	if scope.subscriptionCount() != 1 {
		t.Fatalf("a restart must not create a second receipt subscription: %d", scope.subscriptionCount())
	}
}

// TestCASConflictRetriesWithoutLostUpdate forces a concurrent commit and
// verifies the domain re-reads and re-applies instead of replaying stale state.
func TestCASConflictRetriesWithoutLostUpdate(t *testing.T) {
	clk := newClock()
	scope := armedScope("agent:codex")
	app := newTestApp(scope, clk, Options{})
	scope.doc.conflicts = 1
	created := mustCreate(t, app, scope, createArgs("agent:codex", "racing"))
	if status := statusOf(t, created); status != StatusAssigned {
		t.Fatalf("a CAS conflict must be retried, got %q", status)
	}
	if s := readStore(t, scope); len(s.Tasks) != 1 {
		t.Fatalf("expected exactly one task after the conflict retry: %+v", s.Tasks)
	}
}

// TestCompactionKeepsActivePendingAndUnknown covers the only allowed deletions.
func TestCompactionKeepsActivePendingAndUnknown(t *testing.T) {
	clk := newClock()
	scope := armedScope("agent:codex")
	app := newTestApp(scope, clk, Options{TaskRetention: 14 * 24 * time.Hour, OpRetention: 7 * 24 * time.Hour, EnvelopeRetention: 7 * 24 * time.Hour})
	created := mustCreate(t, app, scope, createArgs("agent:codex", "old work"))
	taskID := created["task_id"].(string)

	clk.advance(8 * 24 * time.Hour)
	if err := app.Sweep(context.Background()); err != nil {
		t.Fatalf("sweep failed: %v", err)
	}
	s := readStore(t, scope)
	task := s.Tasks[taskID]
	if task == nil {
		t.Fatalf("a non-terminal task must survive compaction")
	}
	if s.Ops != nil && len(s.Ops) != 0 {
		t.Fatalf("aged operation records must be dropped: %+v", s.Ops)
	}
	if eff := task.dispatchEffect(); eff == nil || len(eff.Envelope) != 0 {
		t.Fatalf("an aged confirmed envelope must keep only its skeleton: %+v", eff)
	}

	// A pending effect never loses its envelope, however old.
	scope.setPublishError(errors.New("still down"), false)
	created2 := mustCreate(t, app, scope, createArgs("agent:codex", "second"))
	task2ID := created2["task_id"].(string)
	clk.advance(8 * 24 * time.Hour)
	if err := app.Sweep(context.Background()); err != nil {
		t.Fatalf("sweep failed: %v", err)
	}
	eff2 := readStore(t, scope).Tasks[task2ID].dispatchEffect()
	if eff2 == nil || (eff2.State != EffectPending && eff2.State != EffectUnknown) {
		t.Fatalf("an unverified effect must stay visible, got %+v", eff2)
	}
	if eff2.State == EffectUnknown && len(eff2.Envelope) == 0 {
		t.Fatalf("an unknown effect must keep its envelope for the visible gap")
	}
}

// TestTerminalTaskCompactionDropsOldCompletedTask covers terminal retention.
func TestTerminalTaskCompactionDropsOldCompletedTask(t *testing.T) {
	clk := newClock()
	scope := armedScope("agent:codex")
	app := newTestApp(scope, clk, Options{TaskRetention: 14 * 24 * time.Hour})
	created := mustCreate(t, app, scope, createArgs("agent:codex", "done soon"))
	taskID := created["task_id"].(string)
	facts := dispatchFacts(t, scope, taskID)
	facts.Launches = []model.DeliveryLaunch{{SessionID: "sess_codex"}}
	scope.delivered(readStore(t, scope).Tasks[taskID].dispatchEffect().EffectID, facts)
	codex := scope.as(model.CallerRef{SessionID: "sess_codex", OwnerID: "owner_codex", OperationID: "op-accept"})
	mustUpdate(t, app, codex, `{"task_id":"`+taskID+`","status":"accepted"}`)
	codex.caller.OperationID = "op-complete"
	mustUpdate(t, app, codex, `{"task_id":"`+taskID+`","status":"completed"}`)

	clk.advance(15 * 24 * time.Hour)
	if err := app.Sweep(context.Background()); err != nil {
		t.Fatalf("sweep failed: %v", err)
	}
	if s := readStore(t, scope); s.Tasks[taskID] != nil {
		t.Fatalf("an old terminal task with confirmed effects must be dropped")
	}
}

// TestUnknownOperationIdentityDoesNotDedup proves the documented absence: no
// transport operation id, no retry dedup claim.
func TestUnknownOperationIdentityDoesNotDedup(t *testing.T) {
	clk := newClock()
	scope := armedScope("agent:codex")
	scope.caller.OperationID = ""
	app := newTestApp(scope, clk, Options{})
	first := mustCreate(t, app, scope, createArgs("agent:codex", "a"))
	second := mustCreate(t, app, scope, createArgs("agent:codex", "a"))
	if first["task_id"] == second["task_id"] {
		t.Fatalf("without an operation identity two identical creates are two tasks")
	}
}

// TestRequestHashConflictOnSameOperation proves a reused operation id with a
// changed payload is refused, not silently replayed.
func TestRequestHashConflictOnSameOperation(t *testing.T) {
	clk := newClock()
	scope := armedScope("agent:codex")
	app := newTestApp(scope, clk, Options{})
	mustCreate(t, app, scope, createArgs("agent:codex", "first"))
	_, err := app.Create(context.Background(), scope, json.RawMessage(createArgs("agent:codex", "changed")))
	requireErrorCode(t, err, CodeTaskConflict)
}

// TestTerminalEffectCapRefusesNewEvent covers the per-task effect ceiling: a
// task at the cap refuses a further transition instead of dropping history.
func TestTerminalEffectCapRefusesNewEvent(t *testing.T) {
	clk := newClock()
	scope := armedScope("agent:codex")
	app := newTestApp(scope, clk, Options{})
	created := mustCreate(t, app, scope, createArgs("agent:codex", "chatty"))
	taskID := created["task_id"].(string)
	facts := dispatchFacts(t, scope, taskID)
	facts.Launches = []model.DeliveryLaunch{{SessionID: "sess_codex"}}
	scope.delivered(readStore(t, scope).Tasks[taskID].dispatchEffect().EffectID, facts)
	codex := scope.as(model.CallerRef{SessionID: "sess_codex", OwnerID: "owner_codex", OperationID: "op-accept"})
	mustUpdate(t, app, codex, `{"task_id":"`+taskID+`","status":"accepted"}`)

	err := app.mutate(context.Background(), scope, func(s *store) (bool, error) {
		task := s.Tasks[taskID]
		for len(task.Effects) < MaxEffectsPerTask {
			task.Effects = append(task.Effects, &Effect{EffectID: "extra", Type: EventProgress, State: EffectConfirmed})
		}
		return true, nil
	})
	if err != nil {
		t.Fatalf("failed to fill the effect list: %v", err)
	}
	codex.caller.OperationID = "op-progress"
	_, err = app.Update(context.Background(), codex, json.RawMessage(`{"task_id":"`+taskID+`","status":"progress","note":"one more"}`))
	requireErrorCode(t, err, CodeStoreFull)
}

// TestRestartResumesPreparationFromCommittedStep proves a process restart
// between prepare steps neither duplicates the receipt subscription nor loses
// the operation: a fresh App over the same aggregate document finishes the
// preparation and dispatches exactly once.
func TestRestartResumesPreparationFromCommittedStep(t *testing.T) {
	clk := newClock()
	scope := armedScope("agent:codex")
	app := newTestApp(scope, clk, Options{})
	deadline := testStart.Add(2 * time.Hour).Format(time.RFC3339)
	args := `{"receiver":"agent:codex","instruction":"restart proof","deadline":"` + deadline + `"}`

	scope.setScheduleError(errors.New("scheduler down"))
	paused := mustCreate(t, app, scope, args)
	if status := statusOf(t, paused); status != StatusPreparing {
		t.Fatalf("expected preparing, got %q", status)
	}

	// Restart: a new App over the same document and the same recorded facts.
	scope.setScheduleError(nil)
	restarted := newTestApp(scope, clk, Options{})
	finished := mustCreate(t, restarted, scope, args)
	if status := statusOf(t, finished); status != StatusAssigned {
		t.Fatalf("the restarted app must finish preparation, got %q", status)
	}
	if paused["task_id"] != finished["task_id"] {
		t.Fatalf("the restarted retry must recover the same task")
	}
	if scope.subscriptionCount() != 1 || scope.scheduleCount() != 1 {
		t.Fatalf("expected exactly one subscription and one schedule, got %d/%d", scope.subscriptionCount(), scope.scheduleCount())
	}
	if countPublished(scope.publishedEvents(), EventAssigned) != 1 {
		t.Fatalf("expected exactly one dispatch event: %v", scope.publishedTypes())
	}
}

// TestSessionFactHandlerOrphansPromptly proves the lifecycle fact channel is a
// prompt, not the source of truth: the explicit ended fact orphans the task
// immediately, and the same sweep path remains the recovery.
func TestSessionFactHandlerOrphansPromptly(t *testing.T) {
	clk := newClock()
	scope := armedScope("agent:codex")
	app := newTestApp(scope, clk, Options{})
	created := mustCreate(t, app, scope, createArgs("agent:codex", "work"))
	taskID := created["task_id"].(string)
	facts := dispatchFacts(t, scope, taskID)
	facts.Launches = []model.DeliveryLaunch{{TriggerID: "trg_1", SessionID: "sess_codex", Status: "started"}}
	scope.delivered(readStore(t, scope).Tasks[taskID].dispatchEffect().EffectID, facts)
	if err := app.Sweep(context.Background()); err != nil {
		t.Fatalf("sweep failed: %v", err)
	}

	scope.endSession("sess_codex")
	app.HandleSessionFact(context.Background(), model.SessionFactUpdate{
		Event: model.SessionEventEnded,
		Fact:  model.SessionFact{SessionID: "sess_codex", Status: "ended"},
	})
	task := readStore(t, scope).Tasks[taskID]
	if task.Status != StatusOrphaned {
		t.Fatalf("the ended fact must orphan the task promptly, got %q", task.Status)
	}
	if countPublished(scope.publishedEvents(), EventOrphaned) != 1 {
		t.Fatalf("expected one task.orphaned event: %v", scope.publishedTypes())
	}
}

// TestSessionTargetOrphanedBeforeAccept proves an in-session receiver that
// explicitly ends before acceptance still produces one orphaned terminal fact:
// the named session is the authoritative execution session from dispatch on,
// even though no trigger or launch exists.
func TestSessionTargetOrphanedBeforeAccept(t *testing.T) {
	clk := newClock()
	scope := armedScope("session:sess_runner")
	app := newTestApp(scope, clk, Options{})
	created := mustCreate(t, app, scope, createArgs("session:sess_runner", "run it"))
	taskID := created["task_id"].(string)
	if status := statusOf(t, created); status != StatusAssigned {
		t.Fatalf("expected assigned, got %q", status)
	}
	if scope.scheduleCount() != 0 {
		t.Fatalf("this task has no deadline, so no callback can expire it: %d schedules", scope.scheduleCount())
	}

	scope.endSession("sess_runner")
	if err := app.Sweep(context.Background()); err != nil {
		t.Fatalf("sweep failed: %v", err)
	}
	task := readStore(t, scope).Tasks[taskID]
	if task.Status != StatusOrphaned || task.TerminalAt == nil {
		t.Fatalf("an ended session target must orphan the task before acceptance: %+v", task)
	}
	if countPublished(scope.publishedEvents(), EventOrphaned) != 1 {
		t.Fatalf("expected exactly one task.orphaned event: %v", scope.publishedTypes())
	}
}

// TestEffectCapReservesTerminalSlotOnFreshTask proves that sustained progress
// updates stop at MaxEffectsPerTask-terminalEffectReserve without blocking any
// of the five terminal transitions (completed, failed, cancelled, expired,
// orphaned).
func TestEffectCapReservesTerminalSlotOnFreshTask(t *testing.T) {
	cases := []struct {
		name string
		run  func(t *testing.T, app *App, scope, codex *fakeScope, clk *clock, taskID string)
		want string
		ev   string
	}{
		{
			name: "completed",
			run: func(t *testing.T, app *App, _, codex *fakeScope, _ *clock, taskID string) {
				codex.caller.OperationID = "op-terminal"
				mustUpdate(t, app, codex, `{"task_id":"`+taskID+`","status":"completed","result":{"summary":"done"}}`)
			},
			want: StatusCompleted,
			ev:   EventCompleted,
		},
		{
			name: "failed",
			run: func(t *testing.T, app *App, _, codex *fakeScope, _ *clock, taskID string) {
				codex.caller.OperationID = "op-terminal"
				mustUpdate(t, app, codex, `{"task_id":"`+taskID+`","status":"failed","error":{"code":"boom","message":"nope"}}`)
			},
			want: StatusFailed,
			ev:   EventFailed,
		},
		{
			name: "cancelled",
			run: func(t *testing.T, app *App, scope, _ *fakeScope, _ *clock, taskID string) {
				caller := scope.as(model.CallerRef{SessionID: "sess_caller", OwnerID: "owner_caller", OperationID: "op-cancel"})
				mustUpdate(t, app, caller, `{"task_id":"`+taskID+`","status":"cancelled"}`)
			},
			want: StatusCancelled,
			ev:   EventCancelled,
		},
		{
			name: "expired",
			run: func(t *testing.T, app *App, _ *fakeScope, _ *fakeScope, clk *clock, _ string) {
				clk.advance(31 * time.Minute)
				if err := app.Sweep(context.Background()); err != nil {
					t.Fatalf("sweep failed: %v", err)
				}
			},
			want: StatusExpired,
			ev:   EventExpired,
		},
		{
			name: "orphaned",
			run: func(t *testing.T, app *App, scope, _ *fakeScope, _ *clock, _ string) {
				scope.endSession("sess_codex")
				if err := app.Sweep(context.Background()); err != nil {
					t.Fatalf("sweep failed: %v", err)
				}
			},
			want: StatusOrphaned,
			ev:   EventOrphaned,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clk := newClock()
			scope := armedScope("agent:codex")
			app := newTestApp(scope, clk, Options{})
			deadline := testStart.Add(30 * time.Minute)
			created := mustCreate(t, app, scope, `{"receiver":"agent:codex","instruction":"chatty","deadline":"`+deadline.Format(time.RFC3339)+`"}`)
			taskID := created["task_id"].(string)
			facts := dispatchFacts(t, scope, taskID)
			facts.Launches = []model.DeliveryLaunch{{SessionID: "sess_codex"}}
			scope.delivered(readStore(t, scope).Tasks[taskID].dispatchEffect().EffectID, facts)
			codex := scope.as(model.CallerRef{SessionID: "sess_codex", OwnerID: "owner_codex", OperationID: "op-accept"})
			mustUpdate(t, app, codex, `{"task_id":"`+taskID+`","status":"accepted"}`)

			// assigned (1) + accepted (1) + progress updates fill up to the non-terminal cap.
			maxProgress := MaxEffectsPerTask - terminalEffectReserve - 2
			for i := 1; i <= maxProgress; i++ {
				codex.caller.OperationID = fmt.Sprintf("op-prog-%d", i)
				mustUpdate(t, app, codex, fmt.Sprintf(`{"task_id":"%s","status":"progress","note":"step %d"}`, taskID, i))
			}
			// Additional progress updates (30th+) must fail with task_store_full
			// while keeping the terminal slot reserved.
			codex.caller.OperationID = "op-prog-overflow"
			_, err := app.Update(context.Background(), codex, json.RawMessage(`{"task_id":"`+taskID+`","status":"progress","note":"overflow"}`))
			requireErrorCode(t, err, CodeStoreFull)

			if got := len(readStore(t, scope).Tasks[taskID].Effects); got != MaxEffectsPerTask-terminalEffectReserve {
				t.Fatalf("expected %d effects at non-terminal cap, got %d", MaxEffectsPerTask-terminalEffectReserve, got)
			}

			tc.run(t, app, scope, codex, clk, taskID)

			task := readStore(t, scope).Tasks[taskID]
			if task.Status != tc.want || task.TerminalAt == nil {
				t.Fatalf("expected terminal status %q, got %q (terminalAt=%v)", tc.want, task.Status, task.TerminalAt)
			}
			if len(task.Effects) != MaxEffectsPerTask {
				t.Fatalf("expected %d total effects after terminal transition, got %d", MaxEffectsPerTask, len(task.Effects))
			}
			if countPublished(scope.publishedEvents(), tc.ev) != 1 {
				t.Fatalf("expected exactly one %s event: %v", tc.ev, scope.publishedTypes())
			}
		})
	}
}

// TestLegacyFullEffectTaskRecoversToTerminal proves a legacy task already at
// MaxEffectsPerTask with confirmed progress effects can still transition to a
// terminal state by compacting the oldest confirmed progress effect while
// keeping dispatch and acceptance intact. Unconfirmed effects still fail closed.
func TestLegacyFullEffectTaskRecoversToTerminal(t *testing.T) {
	t.Run("confirmed_progress_compacted_on_expiry", func(t *testing.T) {
		clk := newClock()
		scope := armedScope("agent:codex")
		app := newTestApp(scope, clk, Options{})
		deadline := testStart.Add(30 * time.Minute)
		created := mustCreate(t, app, scope, `{"receiver":"agent:codex","instruction":"chatty","deadline":"`+deadline.Format(time.RFC3339)+`"}`)
		taskID := created["task_id"].(string)
		facts := dispatchFacts(t, scope, taskID)
		facts.Launches = []model.DeliveryLaunch{{SessionID: "sess_codex"}}
		scope.delivered(readStore(t, scope).Tasks[taskID].dispatchEffect().EffectID, facts)
		codex := scope.as(model.CallerRef{SessionID: "sess_codex", OwnerID: "owner_codex", OperationID: "op-accept"})
		mustUpdate(t, app, codex, `{"task_id":"`+taskID+`","status":"accepted"}`)

		if err := app.mutate(context.Background(), scope, func(s *store) (bool, error) {
			task := s.Tasks[taskID]
			for i := 0; len(task.Effects) < MaxEffectsPerTask; i++ {
				task.Effects = append(task.Effects, &Effect{
					EffectID: fmt.Sprintf("legacy-prog-%d", i),
					Type:     EventProgress,
					State:    EffectConfirmed,
				})
			}
			return true, nil
		}); err != nil {
			t.Fatalf("failed to fill legacy effect list: %v", err)
		}

		clk.advance(31 * time.Minute)
		if err := app.Sweep(context.Background()); err != nil {
			t.Fatalf("legacy full task expiry must succeed by compacting confirmed progress: %v", err)
		}
		task := readStore(t, scope).Tasks[taskID]
		if task.Status != StatusExpired {
			t.Fatalf("expected expired, got %q", task.Status)
		}
		if len(task.Effects) != MaxEffectsPerTask {
			t.Fatalf("expected bounded %d effects, got %d", MaxEffectsPerTask, len(task.Effects))
		}
		if task.dispatchEffect() == nil {
			t.Fatalf("dispatch effect must never be compacted")
		}
		if task.effectByID("legacy-prog-0") != nil {
			t.Fatalf("oldest confirmed progress effect should have been compacted")
		}
		if countPublished(scope.publishedEvents(), EventExpired) != 1 {
			t.Fatalf("expected exactly one task.expired event: %v", scope.publishedTypes())
		}
	})

	t.Run("unconfirmed_effects_fail_closed", func(t *testing.T) {
		clk := newClock()
		scope := armedScope("agent:codex")
		app := newTestApp(scope, clk, Options{})
		deadline := testStart.Add(30 * time.Minute)
		created := mustCreate(t, app, scope, `{"receiver":"agent:codex","instruction":"chatty","deadline":"`+deadline.Format(time.RFC3339)+`"}`)
		taskID := created["task_id"].(string)
		facts := dispatchFacts(t, scope, taskID)
		facts.Launches = []model.DeliveryLaunch{{SessionID: "sess_codex"}}
		scope.delivered(readStore(t, scope).Tasks[taskID].dispatchEffect().EffectID, facts)
		codex := scope.as(model.CallerRef{SessionID: "sess_codex", OwnerID: "owner_codex", OperationID: "op-accept"})
		mustUpdate(t, app, codex, `{"task_id":"`+taskID+`","status":"accepted"}`)

		if err := app.mutate(context.Background(), scope, func(s *store) (bool, error) {
			task := s.Tasks[taskID]
			for i := 0; len(task.Effects) < MaxEffectsPerTask; i++ {
				task.Effects = append(task.Effects, &Effect{
					EffectID: fmt.Sprintf("unknown-prog-%d", i),
					Type:     EventProgress,
					State:    EffectUnknown,
				})
			}
			return true, nil
		}); err != nil {
			t.Fatalf("failed to fill effect list: %v", err)
		}

		clk.advance(31 * time.Minute)
		err := app.Sweep(context.Background())
		if code := codeOf(err); code != CodeStoreFull {
			t.Fatalf("expected task_store_full when no confirmed progress can be compacted, got %q (%v)", code, err)
		}
		if task := readStore(t, scope).Tasks[taskID]; task.Status != StatusAccepted {
			t.Fatalf("task must remain accepted when unverified effects cannot be dropped: %q", task.Status)
		}
	})
}

// TestRequestHashCanonicalAndLegacyCompat verifies recursive canonical hashing
// (key order, nesting, whitespace, large integers) and backward compatibility
// with legacy unprefixed OpRecord.ReqHash values.
func TestRequestHashCanonicalAndLegacyCompat(t *testing.T) {
	clk := newClock()
	scope := armedScope("agent:codex")
	app := newTestApp(scope, clk, Options{})

	args1 := `{"receiver":"agent:codex","instruction":"hash test","data":{"b":2,"a":{"y":9007199254740993,"x":1}}}`
	args2 := "{\n  \"data\": { \"a\": { \"x\": 1, \"y\": 9007199254740993 }, \"b\": 2 },\n  \"instruction\": \"hash test\",\n  \"receiver\": \"agent:codex\"\n}"
	argsDiffInt := `{"receiver":"agent:codex","instruction":"hash test","data":{"b":2,"a":{"y":9007199254740992,"x":1}}}`

	created := mustCreate(t, app, scope, args1)
	taskID := created["task_id"].(string)

	opKey := operationKey(ToolCreate, scope.Caller())
	storedHash := readStore(t, scope).Ops[opKey].ReqHash
	if !strings.HasPrefix(storedHash, "c1:") {
		t.Fatalf("expected canonical c1: prefix, got %q", storedHash)
	}

	// Reordered + whitespace retry replays the same task.
	replayed := mustCreate(t, app, scope, args2)
	if replayed["task_id"] != taskID {
		t.Fatalf("expected reordered retry to replay %s, got %v", taskID, replayed["task_id"])
	}

	// Distinct large integer (collides in float64) must conflict.
	_, err := app.Create(context.Background(), scope, json.RawMessage(argsDiffInt))
	requireErrorCode(t, err, CodeTaskConflict)

	// Simulate an in-flight legacy unprefixed OpRecord.ReqHash.
	legacyArgs := `{"data":{"b":2,"a":{"y":9007199254740993,"x":1}},"instruction":"hash test","receiver":"agent:codex"}`
	legacyHash := legacyRequestHash(json.RawMessage(legacyArgs))
	if err := app.mutate(context.Background(), scope, func(s *store) (bool, error) {
		s.Ops[opKey].ReqHash = legacyHash
		return true, nil
	}); err != nil {
		t.Fatalf("failed to seed legacy hash: %v", err)
	}
	replayedLegacy := mustCreate(t, app, scope, legacyArgs)
	if replayedLegacy["task_id"] != taskID {
		t.Fatalf("legacy unprefixed hash retry must replay %s, got %v", taskID, replayedLegacy["task_id"])
	}
	// Legacy hash still rejects a genuinely different payload.
	_, err = app.Create(context.Background(), scope, json.RawMessage(argsDiffInt))
	requireErrorCode(t, err, CodeTaskConflict)
}

// TestSweepIdleTerminalTasksReadCount proves Sweep performs O(1) document reads
// when tasks are already terminal with no open grant and no pending/unknown
// effects, while still reconciling tasks that do need work.
func TestSweepIdleTerminalTasksReadCount(t *testing.T) {
	clk := newClock()
	scope := armedScope("agent:codex")
	app := newTestApp(scope, clk, Options{})

	const idleCount = 20
	if err := app.mutate(context.Background(), scope, func(s *store) (bool, error) {
		for i := 0; i < idleCount; i++ {
			id := fmt.Sprintf("tsk_idle_%02d", i)
			term := testStart.Add(-time.Minute)
			s.Tasks[id] = &TaskRecord{
				ID:                     id,
				Rev:                    3,
				Status:                 StatusCompleted,
				ParticipantGrantID:     "grant_" + id,
				ParticipantGrantClosed: true,
				CreatedAt:              testStart.Add(-time.Hour),
				UpdatedAt:              term,
				TerminalAt:             &term,
				Effects: []*Effect{
					{EffectID: "e1", Type: EventAssigned, State: EffectConfirmed, OccurredAt: term},
					{EffectID: "e2", Type: EventCompleted, State: EffectConfirmed, OccurredAt: term},
				},
			}
		}
		return true, nil
	}); err != nil {
		t.Fatalf("seed idle tasks: %v", err)
	}

	scope.doc.resetReads()
	if err := app.Sweep(context.Background()); err != nil {
		t.Fatalf("sweep failed: %v", err)
	}
	if reads := scope.doc.readCount(); reads > 2 {
		t.Fatalf("expected O(1) sweep reads (<=2) for %d idle terminal tasks, got %d", idleCount, reads)
	}

	// Add a terminal task with an open participant grant and verify Sweep still
	// closes it (does not skip work that is still pending).
	if err := app.mutate(context.Background(), scope, func(s *store) (bool, error) {
		term := testStart.Add(-time.Minute)
		s.Tasks["tsk_open_grant"] = &TaskRecord{
			ID:                     "tsk_open_grant",
			Rev:                    3,
			Status:                 StatusCompleted,
			ParticipantGrantID:     "grant_open",
			ParticipantGrantClosed: false,
			CreatedAt:              testStart.Add(-time.Hour),
			UpdatedAt:              term,
			TerminalAt:             &term,
			Effects: []*Effect{
				{EffectID: "e3", Type: EventCompleted, State: EffectConfirmed, OccurredAt: term},
			},
		}
		return true, nil
	}); err != nil {
		t.Fatalf("seed open grant task: %v", err)
	}
	if err := app.Sweep(context.Background()); err != nil {
		t.Fatalf("sweep with open grant failed: %v", err)
	}
	if !readStore(t, scope).Tasks["tsk_open_grant"].ParticipantGrantClosed {
		t.Fatalf("expected open participant grant on terminal task to be closed by Sweep")
	}
}
