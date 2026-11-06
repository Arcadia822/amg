package core

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/arcadia/amg/pkg/model"
	"github.com/nats-io/nats.go"
)

// assignmentFixture is one valid Task assignment: an initiating Session with its
// exact receipt subscription and one pinned new-session receiver rule. It is the
// same shape the Task App produces, so the tests below exercise Core's real
// admission, index and recovery paths instead of a stub.
type assignmentFixture struct {
	svc      *Service
	parent   model.Subscriber
	receiver model.ReceiverRuleFact
	event    model.Event
}

func taskCondition(t *testing.T, path string, value any) model.Condition {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("failed to encode condition value: %v", err)
	}
	return model.Condition{Path: path, Op: "eq", Value: raw}
}

func newAssignmentFixture(t *testing.T) *assignmentFixture {
	t.Helper()
	ctx := context.Background()
	svc := newTestService(t, Options{Catalog: taskCatalog(), Runtimes: &stubRuntimeDirectory{}})

	parent, err := svc.RegisterSession(ctx, model.Subscriber{
		ID: "sess_parent", Title: "Parent", Harness: "omp", Workspace: "/tmp/parent-ws",
	})
	if err != nil {
		t.Fatalf("failed to register the parent session: %v", err)
	}
	if _, err := svc.RegisterSession(ctx, model.Subscriber{
		ID: "sess_other", Title: "Other", Harness: "omp", Workspace: "/tmp/other-ws",
	}); err != nil {
		t.Fatalf("failed to register the unrelated session: %v", err)
	}
	if _, err := svc.RegisterSession(ctx, model.Subscriber{
		ID: "sess_sibling", Title: "Sibling", Harness: "omp", Workspace: "/tmp/parent-ws", OwnerID: parent.OwnerID,
	}); err != nil {
		t.Fatalf("failed to register the same-owner session: %v", err)
	}
	subscribeInSession(t, svc, parent.ID, model.Subscription{
		ID:      "sub_receipt",
		App:     "task",
		Filters: []model.Condition{taskCondition(t, "type", "task.assigned")},
	})
	if err := svc.PutAgent(ctx, model.Subscriber{ID: "agent_codex", Title: "Codex"}, model.AgentSettings{Harness: "omp", Workspace: "/tmp/codex-ws"}); err != nil {
		t.Fatalf("failed to put the agent identity: %v", err)
	}
	subscribeNewSession(t, svc, "agent_codex", model.Subscription{
		ID:  "sub_codex_tasks",
		App: "task",
		Filters: []model.Condition{
			taskCondition(t, "type", "task.assigned"),
			taskCondition(t, "data.assignee", "agent:codex"),
		},
		NewSessionSetup: &model.NewSessionSetup{Runtime: testRuntimeID, Harness: "omp", Workspace: "/tmp/codex-ws", Instruction: "handle it"},
	})

	event := model.Event{
		ID:       "evt_assigned_1",
		AppID:    "task",
		Type:     "task.assigned",
		Channel:  "task.codex",
		DedupKey: "task.assigned.tsk_1.1",
		Summary:  model.Summary{Title: "Trip plan", Body: "plan the trip"},
		Data: json.RawMessage(`{"format":"amg.task.assigned.v1","task_id":"tsk_1","title":"Trip plan",` +
			`"instruction":"plan the trip","assignee":"agent:codex",` +
			`"caller":{"session_id":"sess_parent","owner_id":"` + parent.OwnerID + `","reply_to":"sess_parent"}}`),
		OccurredAt: time.Now().UTC(),
	}
	facts, err := svc.AppContext(taskAppID)
	if err != nil {
		t.Fatalf("failed to bind the Task App context: %v", err)
	}
	rules, err := facts.MatchReceiverRules(ctx, model.ReceiverTarget{Kind: "agent", ID: "agent_codex"}, event)
	if err != nil {
		t.Fatalf("failed to match receiver rules: %v", err)
	}
	if len(rules) != 1 {
		t.Fatalf("expected exactly one pinned receiver, got %+v", rules)
	}
	return &assignmentFixture{svc: svc, parent: parent, receiver: rules[0], event: event}
}

// request builds the exact targeted publication the Task App issues for its
// assignment effect.
func (f *assignmentFixture) request(operationID string, event model.Event) model.TargetedPublishRequest {
	return model.TargetedPublishRequest{
		OperationID:           operationID,
		Kind:                  model.TargetedKindTaskAssigned,
		TaskID:                "tsk_1",
		EffectID:              operationID,
		Event:                 event,
		Receiver:              &model.ReceiverRoute{SubscriptionID: f.receiver.SubscriptionID, Revision: f.receiver.Revision, ProfileGeneration: f.receiver.ProfileGeneration, TargetSessionID: f.receiver.TargetSessionID},
		ReceiptSubscriptionID: "sub_receipt",
	}
}

func (f *assignmentFixture) publish(t *testing.T, operationID string, event model.Event) model.TargetedPublishResult {
	t.Helper()
	result, err := f.svc.PublishToReceivers(context.Background(), f.request(operationID, event))
	if err != nil {
		t.Fatalf("PublishToReceivers failed: %v", err)
	}
	if result.Status != model.TargetedResultConfirmed {
		t.Fatalf("expected a confirmed assignment, got %+v", result)
	}
	return result
}

// TestTargetedAssignmentIsPrivateAndRawPublishRefused proves the Task boundary:
// an assignment Event carries an explicit session audience, an unrelated Session
// can neither list nor open it, and a raw Task publication is refused outright.
func TestTargetedAssignmentIsPrivateAndRawPublishRefused(t *testing.T) {
	f := newAssignmentFixture(t)
	f.publish(t, "op-assigned-1", f.event)
	ctx := context.Background()

	var mode, key string
	if err := f.svc.db.QueryRow(`SELECT audience_mode, audience_key FROM events WHERE id = ?`, f.event.ID).Scan(&mode, &key); err != nil {
		t.Fatalf("failed to read the admitted event: %v", err)
	}
	if mode != model.AudienceModeExplicitSessions {
		t.Fatalf("a Task Event must be private, got mode %q", mode)
	}
	var audience int
	if err := f.svc.db.QueryRow(`SELECT COUNT(*) FROM event_audience WHERE event_id = ? AND session_id = ?`, f.event.ID, f.parent.ID).Scan(&audience); err != nil {
		t.Fatalf("failed to read the event audience: %v", err)
	}
	if audience != 1 {
		t.Fatalf("the initiating Session must be in the audience, got %d rows", audience)
	}

	parentCtx := model.WithAccessContext(ctx, model.AccessContext{SessionID: f.parent.ID})
	page, err := f.svc.EventsRetained(parentCtx, f.parent.ID, taskAppID, "", 20)
	if err != nil {
		t.Fatalf("the initiating session must read its retained Task history: %v", err)
	}
	if len(page.Events) != 1 || page.Events[0].ID != f.event.ID {
		t.Fatalf("expected exactly the admitted assignment, got %+v", page.Events)
	}

	otherCtx := model.WithAccessContext(ctx, model.AccessContext{SessionID: "sess_other"})
	page, err = f.svc.EventsRetained(otherCtx, "sess_other", taskAppID, "", 20)
	if err != nil {
		t.Fatalf("an unrelated session's retained listing must not fail: %v", err)
	}
	if len(page.Events) != 0 {
		t.Fatalf("an unrelated session must not enumerate a private Task Event, got %+v", page.Events)
	}
	if _, err := f.svc.Detail(otherCtx, "sess_other", f.event.ID, false); err == nil {
		t.Fatalf("an unrelated session must not open a private Task Event")
	}
	var states int
	if err := f.svc.db.QueryRow(`SELECT COUNT(*) FROM event_states WHERE subscriber_id = ? AND event_id = ?`, "sess_other", f.event.ID).Scan(&states); err != nil {
		t.Fatalf("failed to read the unrelated session's state: %v", err)
	}
	if states != 0 {
		t.Fatalf("a refused read must create no read state, got %d rows", states)
	}

	// A same-owner sibling is a different Session, and the Event's audience is
	// exact sessions, so the owner relation does not widen it.
	siblingCtx := model.WithAccessContext(ctx, model.AccessContext{SessionID: "sess_sibling"})
	if _, err := f.svc.Detail(siblingCtx, "sess_sibling", f.event.ID, false); err == nil {
		t.Fatalf("a same-owner sibling must not open a Task Event addressed to another session")
	}

	raw := f.event
	raw.ID = "evt_raw_task"
	raw.DedupKey = "task.assigned.tsk_raw.1"
	if _, err := f.svc.Ingest(parentCtx, raw); err == nil {
		t.Fatalf("a raw Task publication must be refused by ordinary admission")
	}
	var rawRows int
	if err := f.svc.db.QueryRow(`SELECT COUNT(*) FROM events WHERE id = ?`, raw.ID).Scan(&rawRows); err != nil {
		t.Fatalf("failed to query the refused event: %v", err)
	}
	if rawRows != 0 {
		t.Fatalf("a refused raw Task publication must append nothing")
	}
}

// TestTargetedRecoveryRestoresAudienceWithoutRelaunch simulates a crash between
// the JetStream append and the local index commit: recovery must restore the
// stored audience and the reader's state, and must never launch or reindex the
// Event as ordinary traffic.
func TestTargetedRecoveryRestoresAudienceWithoutRelaunch(t *testing.T) {
	f := newAssignmentFixture(t)
	ctx := context.Background()
	req := f.request("op-crash-1", f.event)

	// Validation is the real one; only the append-to-index window is cut short.
	tx, err := f.svc.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("failed to begin validation tx: %v", err)
	}
	_, audience, err := f.svc.validateTargetedTx(ctx, tx, req)
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("targeted validation failed: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("failed to commit validation: %v", err)
	}
	req.Audience = audience
	req.Event.AudienceMode = model.AudienceModeExplicitSessions
	// PublishToReceivers stamps reception before the append; the crash window is
	// between that append and the local index, so recovery must see the same fact.
	req.Event.ReceivedAt = time.Now().UTC()
	if err := f.svc.insertTargetedAdmission(ctx, req, targetedPayloadHash(req)); err != nil {
		t.Fatalf("failed to prepare the admission: %v", err)
	}
	envelope, err := json.Marshal(req.Event)
	if err != nil {
		t.Fatalf("failed to encode the event: %v", err)
	}
	msg := nats.NewMsg("amg.events.task.task.assigned")
	msg.Data = envelope
	msg.Header.Set("Nats-Msg-Id", "targeted:"+req.Event.ID)
	if _, err := f.svc.js.PublishMsg(msg); err != nil {
		t.Fatalf("failed to append the event: %v", err)
	}

	// The crash happened here. Startup recovery indexes what was appended.
	if err := f.svc.recoverUnindexedJetStream(ctx); err != nil {
		t.Fatalf("recovery failed: %v", err)
	}

	var mode string
	if err := f.svc.db.QueryRow(`SELECT audience_mode FROM events WHERE id = ?`, req.Event.ID).Scan(&mode); err != nil {
		t.Fatalf("recovery must index the appended Event: %v", err)
	}
	if mode != model.AudienceModeExplicitSessions {
		t.Fatalf("recovery must restore the stored private audience, got %q", mode)
	}
	var audienceRows int
	if err := f.svc.db.QueryRow(`SELECT COUNT(*) FROM event_audience WHERE event_id = ? AND session_id = ?`, req.Event.ID, f.parent.ID).Scan(&audienceRows); err != nil {
		t.Fatalf("failed to read the recovered audience: %v", err)
	}
	if audienceRows != 1 {
		t.Fatalf("recovery must restore the exact audience, got %d rows", audienceRows)
	}
	var stateRows int
	if err := f.svc.db.QueryRow(`SELECT COUNT(*) FROM event_states WHERE subscriber_id = ? AND event_id = ?`, f.parent.ID, req.Event.ID).Scan(&stateRows); err != nil {
		t.Fatalf("failed to read the recovered state: %v", err)
	}
	if stateRows != 1 {
		t.Fatalf("recovery must restore the receipt read state, got %d rows", stateRows)
	}
	var triggers int
	if err := f.svc.db.QueryRow(`SELECT COUNT(*) FROM triggers WHERE event_id = ?`, req.Event.ID).Scan(&triggers); err != nil {
		t.Fatalf("failed to query triggers: %v", err)
	}
	if triggers != 0 {
		t.Fatalf("recovery must not relaunch the receiver, got %d triggers", triggers)
	}
	var admissionState string
	var seq uint64
	if err := f.svc.db.QueryRow(`SELECT admission_state, js_sequence FROM targeted_event_admissions WHERE operation_id = ?`, "op-crash-1").Scan(&admissionState, &seq); err != nil {
		t.Fatalf("failed to read the admission: %v", err)
	}
	if admissionState != model.TargetedAdmissionCommitted || seq == 0 {
		t.Fatalf("recovery must commit the admission with its sequence, got %q/%d", admissionState, seq)
	}

	// The durable Event stays readable by its exact audience after recovery.
	parentCtx := model.WithAccessContext(ctx, model.AccessContext{SessionID: f.parent.ID})
	if _, err := f.svc.Detail(parentCtx, f.parent.ID, req.Event.ID, false); err != nil {
		t.Fatalf("the participant must open the recovered Event: %v", err)
	}
	otherCtx := model.WithAccessContext(ctx, model.AccessContext{SessionID: "sess_other"})
	if _, err := f.svc.Detail(otherCtx, "sess_other", req.Event.ID, false); err == nil {
		t.Fatalf("recovery must not widen the audience to another session")
	}
}

// TestTargetedReservationSurvivesOrdinaryPush proves the buffer guarantee: a
// reserved slot cannot be taken by a notification or control frame while the
// message admission is still appending its Event.
func TestTargetedReservationSurvivesOrdinaryPush(t *testing.T) {
	svc := newTestService(t, Options{Catalog: taskCatalog()})
	ctx := context.Background()
	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_r", Title: "R"}); err != nil {
		t.Fatalf("failed to register the session: %v", err)
	}
	ep := newSessionEndpoint("gen-1")
	svc.endpointsMu.Lock()
	svc.endpoints["sess_r"] = ep
	svc.endpointsMu.Unlock()

	// Fill every slot but the last, then reserve the last one.
	for range cap(ep.frames) - 1 {
		svc.endpointsMu.Lock()
		ok := pushFrameLocked(ep, model.EndpointFrame{Kind: model.EndpointFrameNotification}, false)
		svc.endpointsMu.Unlock()
		if !ok {
			t.Fatalf("filling the buffer failed")
		}
	}
	svc.endpointsMu.Lock()
	ep.reserved++
	svc.endpointsMu.Unlock()

	svc.endpointsMu.Lock()
	ordinary := pushFrameLocked(ep, model.EndpointFrame{Kind: model.EndpointFrameNotification}, false)
	queuedAfterOrdinary := len(ep.frames)
	svc.endpointsMu.Unlock()
	if ordinary {
		t.Fatalf("an ordinary frame must not consume the room a message reserved")
	}
	if queuedAfterOrdinary != cap(ep.frames)-1 {
		t.Fatalf("the ordinary frame must be dropped, got %d queued", queuedAfterOrdinary)
	}
	if !svc.enqueueEndpointFrame(ep, model.EndpointFrame{Kind: model.EndpointFrameTaskMessage}) {
		t.Fatalf("the reserved frame must use the slot it promised")
	}
	if len(ep.frames) != cap(ep.frames) {
		t.Fatalf("the reserved frame must fill the buffer, got %d", len(ep.frames))
	}
}
