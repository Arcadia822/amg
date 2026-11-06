package taskapp

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

// acceptanceFacts arranges the delivery facts a Task acceptance depends on: the
// admitted dispatch Event plus the launch Core recorded against its trigger.
func acceptanceFacts(t *testing.T, scope *fakeScope, taskID string, launches ...model.DeliveryLaunch) {
	t.Helper()
	facts := dispatchFacts(t, scope, taskID)
	facts.Launches = launches
	scope.delivered(readStore(t, scope).Tasks[taskID].dispatchEffect().EffectID, facts)
}

// messageAttempts counts the publishes the Task App actually attempted for one
// event type. A replayed tool operation must add none.
func messageAttempts(scope *fakeScope, eventType string) int {
	count := 0
	for _, event := range scope.attempts() {
		if event.Type == eventType {
			count++
		}
	}
	return count
}

// acceptTask drives one Task to accepted through the real tool surface and
// returns the accepting caller view.
func acceptTask(t *testing.T, app *App, scope *fakeScope, taskID string) *fakeScope {
	t.Helper()
	acceptanceFacts(t, scope, taskID,
		model.DeliveryLaunch{TriggerID: "trg_fac52", SubscriptionID: "sub_codex", SessionID: "sess_codex", Status: "started"})
	receiver := scope.as(model.CallerRef{SessionID: "sess_codex", OwnerID: "owner_codex", OperationID: "op-accept"})
	mustUpdate(t, app, receiver, `{"task_id":"`+taskID+`","status":"accepted"}`)
	return receiver
}

// mustMessage runs one amg_task_message call through the real tool surface.
func mustMessage(t *testing.T, app *App, scope model.ToolCallScope, args string) map[string]any {
	t.Helper()
	out, err := app.SendTaskMessage(context.Background(), scope, json.RawMessage(args))
	if err != nil {
		t.Fatalf("amg_task_message failed: %v", err)
	}
	return asMap(t, out)
}

// TestTaskMessageRetryIsIdempotentAndPayloadBound pins the tool-level message
// boundary: an accepted Task admits one message per transport operation, the
// retry returns that committed Event without a second attempt, and the same
// operation with different content is a visible conflict.
func TestTaskMessageRetryIsIdempotentAndPayloadBound(t *testing.T) {
	clk := newClock()
	scope := armedScope("agent:codex")
	app := newTestApp(scope, clk, Options{})
	created := mustCreate(t, app, scope, createArgs("agent:codex", "Plan the trip"))
	taskID := created["task_id"].(string)

	sender := scope.as(model.CallerRef{SessionID: "sess_caller", OwnerID: "owner_caller", OperationID: "op-msg-1"})
	args := `{"task_id":"` + taskID + `","content":"what is the outline?"}`
	// The Task is assigned, not accepted: no message route exists yet.
	_, err := app.SendTaskMessage(context.Background(), sender, json.RawMessage(args))
	requireErrorCode(t, err, CodeNotAccepted)

	acceptTask(t, app, scope, taskID)
	sent := mustMessage(t, app, sender, args)
	if sent["status"] != model.TargetedResultConfirmed {
		t.Fatalf("expected a confirmed message, got %v", sent)
	}
	eventID, _ := sent["event_id"].(string)
	if eventID == "" {
		t.Fatalf("the message result must name its Event: %v", sent)
	}
	if sent["reply_to"] != "agent://@amg/"+taskID {
		t.Fatalf("the message must carry the task reply address, got %v", sent["reply_to"])
	}
	if got := messageAttempts(scope, "task.message"); got != 1 {
		t.Fatalf("expected exactly one message publish, got %d", got)
	}

	// The identical retry replays the committed result: same Event, no second
	// publish attempt, nothing that could become a second live frame.
	retried := mustMessage(t, app, sender, args)
	if retried["event_id"] != eventID {
		t.Fatalf("a retry must return the same Event, got %v after %v", retried["event_id"], eventID)
	}
	if got := messageAttempts(scope, "task.message"); got != 1 {
		t.Fatalf("a retried message must not publish again, got %d attempts", got)
	}

	// The same operation with a different payload is a conflict, and it changes
	// nothing the earlier message committed.
	changed := `{"task_id":"` + taskID + `","content":"a different question"}`
	_, err = app.SendTaskMessage(context.Background(), sender, json.RawMessage(changed))
	requireErrorCode(t, err, CodeTaskConflict)
	if got := messageAttempts(scope, "task.message"); got != 1 {
		t.Fatalf("a conflicting retry must not publish, got %d attempts", got)
	}

	// A fresh operation is a new message.
	next := scope.as(model.CallerRef{SessionID: "sess_caller", OwnerID: "owner_caller", OperationID: "op-msg-2"})
	second := mustMessage(t, app, next, `{"task_id":"`+taskID+`","content":"thanks"}`)
	if second["event_id"] == eventID {
		t.Fatalf("a new operation must mint a new Event, got %v twice", eventID)
	}
	if got := messageAttempts(scope, "task.message"); got != 2 {
		t.Fatalf("expected two message publishes, got %d", got)
	}

	// The accepted child may answer, and only the other participant is ever the
	// recipient: the model supplies no address.
	child := scope.as(model.CallerRef{SessionID: "sess_codex", OwnerID: "owner_codex", OperationID: "op-msg-reply"})
	reply := mustMessage(t, app, child, `{"task_id":"`+taskID+`","content":"outline attached"}`)
	if reply["status"] != model.TargetedResultConfirmed {
		t.Fatalf("expected the child's reply to be confirmed, got %v", reply)
	}
	outsider := scope.as(model.CallerRef{SessionID: "sess_outsider", OwnerID: "owner_other", OperationID: "op-msg-outsider"})
	_, err = app.SendTaskMessage(context.Background(), outsider, json.RawMessage(`{"task_id":"`+taskID+`","content":"let me in"}`))
	requireErrorCode(t, err, CodeInvalidActor)
}

// TestTerminalTaskRejectsMessageAdmission covers the terminal boundary: a
// cancelled or expired Task accepts no message, commits no Event for one, and
// closes the stored participant grant before the refusal.
func TestTerminalTaskRejectsMessageAdmission(t *testing.T) {
	t.Run("cancelled task", func(t *testing.T) {
		clk := newClock()
		base := armedScope("agent:codex")
		scope := &recordingScope{fakeScope: base}
		app := newTestApp(scope, clk, Options{})
		created := mustCreate(t, app, scope, createArgs("agent:codex", "work"))
		taskID := created["task_id"].(string)
		acceptTask(t, app, base, taskID)
		mustUpdate(t, app, scope, `{"task_id":"`+taskID+`","status":"cancelled"}`)

		// The route is closed by the terminal commit: one grant closure and one
		// cooperative stop frame to the exact accepted child, both before the
		// refused message below.
		if grants := scope.closedGrantIDs(); len(grants) != 1 || grants[0] != "grant."+taskID {
			t.Fatalf("cancel must close the Task's participant grant once, got %v", grants)
		}
		stops := scope.controlFrames()
		if len(stops) != 1 || stops[0].TaskID != taskID || stops[0].SessionID != "sess_codex" {
			t.Fatalf("cancel must attempt one stop frame to the accepted child, got %v", stops)
		}

		before := messageAttempts(base, "task.message")
		sender := base.as(model.CallerRef{SessionID: "sess_caller", OwnerID: "owner_caller", OperationID: "op-msg-cancelled"})
		_, err := app.SendTaskMessage(context.Background(), sender, json.RawMessage(`{"task_id":"`+taskID+`","content":"still there?"}`))
		requireErrorCode(t, err, CodeNotAccepted)
		if got := messageAttempts(base, "task.message"); got != before {
			t.Fatalf("a cancelled Task must publish no message, got %d attempts", got)
		}
		task := readStore(t, base).Tasks[taskID]
		if task.ParticipantGrantID == "" {
			t.Fatalf("the accepted Task must keep its historical grant binding: %+v", task)
		}
	})

	t.Run("expired task", func(t *testing.T) {
		clk := newClock()
		scope := armedScope("agent:codex")
		app := newTestApp(scope, clk, Options{})
		deadline := testStart.Add(10 * time.Minute).Format(time.RFC3339)
		created := mustCreate(t, app, scope, `{"receiver":"agent:codex","instruction":"slow work","deadline":"`+deadline+`"}`)
		taskID := created["task_id"].(string)
		acceptTask(t, app, scope, taskID)
		clk.advance(11 * time.Minute)

		before := messageAttempts(scope, "task.message")
		sender := scope.as(model.CallerRef{SessionID: "sess_caller", OwnerID: "owner_caller", OperationID: "op-msg-expired"})
		_, err := app.SendTaskMessage(context.Background(), sender, json.RawMessage(`{"task_id":"`+taskID+`","content":"late question"}`))
		requireErrorCode(t, err, CodeNotAccepted)
		if got := messageAttempts(scope, "task.message"); got != before {
			t.Fatalf("an expired Task must publish no message, got %d attempts", got)
		}
		task := readStore(t, scope).Tasks[taskID]
		if task.Status != StatusExpired {
			t.Fatalf("the deadline must terminate the Task before the message: %+v", task)
		}
	})
}

// recordingScope records the targeted recovery calls the Task App makes, so a
// terminal Task's suppression is observed as behavior, not inferred from the
// store after the fact.
type recordingScope struct {
	*fakeScope

	mu           sync.Mutex
	rejected     []string
	authorized   []string
	closedGrants []string
	controls     []model.TaskControlFrame
}

func (r *recordingScope) RejectTargetedAssignment(ctx context.Context, operationID, reason string) error {
	r.mu.Lock()
	r.rejected = append(r.rejected, operationID+": "+reason)
	r.mu.Unlock()
	return r.fakeScope.RejectTargetedAssignment(ctx, operationID, reason)
}

func (r *recordingScope) AuthorizeTargetedAssignment(ctx context.Context, operationID string) (model.TargetedPublishResult, error) {
	r.mu.Lock()
	r.authorized = append(r.authorized, operationID)
	r.mu.Unlock()
	return r.fakeScope.AuthorizeTargetedAssignment(ctx, operationID)
}

func (r *recordingScope) CloseTaskParticipantGrant(ctx context.Context, grantID string) error {
	r.mu.Lock()
	r.closedGrants = append(r.closedGrants, grantID)
	r.mu.Unlock()
	return r.fakeScope.CloseTaskParticipantGrant(ctx, grantID)
}

func (r *recordingScope) SendTaskControl(ctx context.Context, frame model.TaskControlFrame) error {
	r.mu.Lock()
	r.controls = append(r.controls, frame)
	r.mu.Unlock()
	return r.fakeScope.SendTaskControl(ctx, frame)
}

func (r *recordingScope) rejections() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.rejected...)
}

func (r *recordingScope) authorizations() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.authorized...)
}

func (r *recordingScope) closedGrantIDs() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.closedGrants...)
}

func (r *recordingScope) controlFrames() []model.TaskControlFrame {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]model.TaskControlFrame(nil), r.controls...)
}

// mutateStore rewrites the aggregate document once, the same way a crash
// between two domain commits leaves it: the Task's business truth and its
// dispatch effect disagree.
func mutateStore(t *testing.T, scope *fakeScope, apply func(*store)) {
	t.Helper()
	ctx := context.Background()
	rev, raw, err := scope.doc.Read(ctx, DocName)
	if err != nil {
		t.Fatalf("failed to read the task store: %v", err)
	}
	s, err := decodeStore(raw)
	if err != nil {
		t.Fatalf("failed to decode the task store: %v", err)
	}
	apply(s)
	payload, err := json.Marshal(s)
	if err != nil {
		t.Fatalf("failed to encode the task store: %v", err)
	}
	if _, err := scope.doc.Commit(ctx, DocName, rev, payload); err != nil {
		t.Fatalf("failed to rewrite the task store: %v", err)
	}
}

// TestRecoverySuppressesPreparedAssignmentForTerminalTask pins the recovery
// branch: an assignment effect still pending when the Task is already terminal
// (cancelled) or past its deadline (expired) is invalidated under the per-Task
// gate. Recovery authorizes no dispatch, republishes nothing, and records the
// suppression as a failed effect.
func TestRecoverySuppressesPreparedAssignmentForTerminalTask(t *testing.T) {
	t.Run("cancelled", func(t *testing.T) {
		clk := newClock()
		base := armedScope("agent:codex")
		scope := &recordingScope{fakeScope: base}
		app := newTestApp(scope, clk, Options{})
		created := mustCreate(t, app, scope, createArgs("agent:codex", "work"))
		taskID := created["task_id"].(string)
		assignedBefore := countPublished(base.publishedEvents(), EventAssigned)

		// A crash after the Task committed terminal state but before the prepared
		// assignment admission was invalidated.
		mutateStore(t, base, func(s *store) {
			task := s.Tasks[taskID]
			task.Status = StatusCancelled
			task.dispatchEffect().State = EffectPending
		})

		if err := app.Recover(context.Background()); err != nil {
			t.Fatalf("recovery must converge: %v", err)
		}
		if got := scope.rejections(); len(got) != 1 {
			t.Fatalf("recovery must invalidate the prepared assignment once, got %v", got)
		}
		if got := scope.authorizations(); len(got) != 0 {
			t.Fatalf("recovery must not authorize a terminal Task's dispatch, got %v", got)
		}
		eff := readStore(t, base).Tasks[taskID].dispatchEffect()
		if eff.State != EffectFailed {
			t.Fatalf("a suppressed assignment must be recorded as failed, got %+v", eff)
		}
		if got := countPublished(base.publishedEvents(), EventAssigned); got != assignedBefore {
			t.Fatalf("recovery must republish nothing, got %d assignment events (was %d)", got, assignedBefore)
		}
	})

	t.Run("expired", func(t *testing.T) {
		clk := newClock()
		base := armedScope("agent:codex")
		scope := &recordingScope{fakeScope: base}
		app := newTestApp(scope, clk, Options{})
		deadline := testStart.Add(10 * time.Minute).Format(time.RFC3339)
		created := mustCreate(t, app, scope, `{"receiver":"agent:codex","instruction":"slow work","deadline":"`+deadline+`"}`)
		taskID := created["task_id"].(string)
		assignedBefore := countPublished(base.publishedEvents(), EventAssigned)
		clk.advance(11 * time.Minute)

		// The Task is still assigned in the store with a pending dispatch effect:
		// the deadline passed before recovery ran.
		mutateStore(t, base, func(s *store) {
			s.Tasks[taskID].dispatchEffect().State = EffectPending
		})

		if err := app.Recover(context.Background()); err != nil {
			t.Fatalf("recovery must converge: %v", err)
		}
		if got := scope.rejections(); len(got) != 1 {
			t.Fatalf("recovery must invalidate the expired assignment once, got %v", got)
		}
		if got := scope.authorizations(); len(got) != 0 {
			t.Fatalf("recovery must not authorize an expired Task's dispatch, got %v", got)
		}
		if eff := readStore(t, base).Tasks[taskID].dispatchEffect(); eff.State != EffectFailed {
			t.Fatalf("a suppressed assignment must be recorded as failed, got %+v", eff)
		}
		if got := countPublished(base.publishedEvents(), EventAssigned); got != assignedBefore {
			t.Fatalf("recovery must republish nothing, got %d assignment events (was %d)", got, assignedBefore)
		}
	})
}
