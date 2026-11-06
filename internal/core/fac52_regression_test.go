package core

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

// taskMessageFixture extends the assignment fixture with the one accepted child
// Session that can exchange task messages: the participant grant, the child's
// live endpoint and the exact parent receipt are the only inputs Core accepts.
type taskMessageFixture struct {
	svc     *Service
	parent  model.Subscriber
	child   model.Subscriber
	grant   string
	stream  *EndpointStream
	taskID  string
	content string
}

func newTaskMessageFixture(t *testing.T) *taskMessageFixture {
	t.Helper()
	f := newAssignmentFixture(t)
	ctx := context.Background()
	child, err := f.svc.RegisterSession(ctx, model.Subscriber{
		ID: "sess_child", Title: "Child", Harness: "omp", Workspace: "/tmp/child-ws",
	})
	if err != nil {
		t.Fatalf("failed to register the child session: %v", err)
	}
	grant, err := f.svc.IssueTaskParticipantGrant(ctx, model.TaskParticipantGrantRequest{
		TaskID:          "tsk_1",
		ParentSessionID: f.parent.ID,
		ChildSessionID:  child.ID,
	})
	if err != nil {
		t.Fatalf("failed to issue the participant grant: %v", err)
	}
	return &taskMessageFixture{
		svc:     f.svc,
		parent:  f.parent,
		child:   child,
		grant:   grant,
		stream:  attachTestEndpoint(t, f.svc, child.ID),
		taskID:  "tsk_1",
		content: "what is the outline?",
	}
}

func (m *taskMessageFixture) request(eventID, content string, from ChildDirection) model.TaskMessageRequest {
	req := model.TaskMessageRequest{
		GrantID:            m.grant,
		TaskID:             m.taskID,
		CallerSessionID:    m.parent.ID,
		RecipientSessionID: m.child.ID,
		ParentSessionID:    m.parent.ID,
		ChildSessionID:     m.child.ID,
		Content:            content,
		Data:               json.RawMessage(`{}`),
		EventID:            eventID,
	}
	if from == ChildToParent {
		req.CallerSessionID = m.child.ID
		req.RecipientSessionID = m.parent.ID
	}
	return req
}

// ChildDirection names which participant sends: the Task App resolves the same
// pair in both directions and never accepts a caller-chosen recipient.
type ChildDirection int

const (
	ParentToChild ChildDirection = iota
	ChildToParent
)

func (m *taskMessageFixture) send(t *testing.T, eventID, content string, from ChildDirection) model.TargetedPublishResult {
	t.Helper()
	result, err := m.svc.SendTaskMessage(context.Background(), m.request(eventID, content, from))
	if err != nil {
		t.Fatalf("SendTaskMessage failed: %v", err)
	}
	return result
}

// awaitTaskMessage reads frames until the wanted task message arrives, so an
// intervening notification on the same stream does not make the assertion flaky.
func awaitTaskMessage(t *testing.T, stream *EndpointStream, wantEventID string) *model.TaskMessageFrame {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case frame := <-stream.Frames:
			if frame.Kind != model.EndpointFrameTaskMessage || frame.TaskMessage == nil {
				continue
			}
			if frame.TaskMessage.EventID == wantEventID {
				return frame.TaskMessage
			}
		case <-deadline:
			t.Fatalf("timed out waiting for task message %s", wantEventID)
			return nil
		}
	}
}

func countTaskEvents(t *testing.T, svc *Service, eventType string) int {
	t.Helper()
	var count int
	if err := svc.db.QueryRow(`SELECT COUNT(*) FROM events WHERE app_id = ? AND type = ?`, taskAppID, eventType).Scan(&count); err != nil {
		t.Fatalf("failed to count %s events: %v", eventType, err)
	}
	return count
}

// TestTaskMessageRetryReturnsSameEventAndOneFrame pins the live-message
// idempotency boundary: one transport operation can append one Event and attempt
// one frame, a retry returns that committed Event, and the same operation with a
// changed payload is a visible conflict instead of a second message.
func TestTaskMessageRetryReturnsSameEventAndOneFrame(t *testing.T) {
	m := newTaskMessageFixture(t)

	first := m.send(t, "evt_msg_1", m.content, ParentToChild)
	if first.Status != model.TargetedResultConfirmed || first.EventID != "evt_msg_1" {
		t.Fatalf("expected a confirmed first message, got %+v", first)
	}
	if first.LiveDelivery != model.TargetedLiveEnqueued {
		t.Fatalf("expected the live frame to be durably recorded, got %q", first.LiveDelivery)
	}
	frame := awaitTaskMessage(t, m.stream, "evt_msg_1")
	if frame.Format != model.TaskMessageFormat || frame.TaskID != m.taskID {
		t.Fatalf("unexpected message frame: %+v", frame)
	}
	if frame.From != model.SessionAddress(m.parent.ID) {
		t.Fatalf("the frame must name the sending participant, got %q", frame.From)
	}
	if frame.ReplyTo != "agent://@amg/"+m.taskID {
		t.Fatalf("the frame must carry the task reply address, got %q", frame.ReplyTo)
	}
	if frame.Content != m.content {
		t.Fatalf("the frame must carry the full content, got %q", frame.Content)
	}

	retry := m.send(t, "evt_msg_1", m.content, ParentToChild)
	if retry.EventID != first.EventID || retry.Status != first.Status || retry.LiveDelivery != model.TargetedLiveEnqueued {
		t.Fatalf("a retry must return the committed result, got %+v after %+v", retry, first)
	}
	// The retry returns the durable enqueue fact; it never attempts a second
	// frame, so nothing else arrives on the child's endpoint.
	expectEndpointSilence(t, m.stream, 200*time.Millisecond)
	if got := countTaskEvents(t, m.svc, "task.message"); got != 1 {
		t.Fatalf("a retried message must not append a second Event, got %d", got)
	}

	// The same operation with a different payload is a conflict, never a quiet
	// replacement of the message that already committed.
	if _, err := m.svc.SendTaskMessage(context.Background(), m.request("evt_msg_1", "a different question", ParentToChild)); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected ErrInvalid for a reused operation with a new payload, got %v", err)
	}
	expectEndpointSilence(t, m.stream, 200*time.Millisecond)
	if got := countTaskEvents(t, m.svc, "task.message"); got != 1 {
		t.Fatalf("a conflicting retry must not append an Event, got %d", got)
	}

	// The private audience is the exact participant pair, in both directions.
	parentStream := attachTestEndpoint(t, m.svc, m.parent.ID)
	reply := m.send(t, "evt_msg_reply", "here is the outline", ChildToParent)
	if reply.Status != model.TargetedResultConfirmed {
		t.Fatalf("expected a confirmed child reply, got %+v", reply)
	}
	awaitTaskMessage(t, parentStream, "evt_msg_reply")
	if got := countTaskEvents(t, m.svc, "task.message"); got != 2 {
		t.Fatalf("the reply must append exactly one more Event, got %d", got)
	}
	var audience int
	if err := m.svc.db.QueryRow(`SELECT COUNT(*) FROM event_audience WHERE event_id = ?`, "evt_msg_reply").Scan(&audience); err != nil {
		t.Fatalf("failed to read the message audience: %v", err)
	}
	if audience != 2 {
		t.Fatalf("a task message must be readable by exactly its two participants, got %d", audience)
	}
}

// TestEndpointLeaseStaleChallengeAndFreshGenerationRestoreTaskRoute pins the
// heartbeat boundary a live Task message depends on: only the outstanding
// challenge of the current generation renews the lease, an expired lease blocks
// messages without committing an Event, and the same Session reattaching with a
// fresh generation restores the route.
func TestEndpointLeaseStaleChallengeAndFreshGenerationRestoreTaskRoute(t *testing.T) {
	m := newTaskMessageFixture(t)
	ctx := context.Background()
	svc := m.svc

	firstGen := m.stream.Generation
	heartbeat, err := svc.EndpointHeartbeat(ctx, m.child.ID, firstGen)
	if err != nil {
		t.Fatalf("the attached endpoint must issue a heartbeat: %v", err)
	}
	if heartbeat.Generation != firstGen || heartbeat.ChallengeID == "" {
		t.Fatalf("unexpected heartbeat: %+v", heartbeat)
	}
	if err := svc.AcknowledgeEndpointHeartbeat(ctx, m.child.ID, firstGen, heartbeat.ChallengeID); err != nil {
		t.Fatalf("the outstanding challenge must renew the lease: %v", err)
	}
	// The challenge is one-use: a replay of the same acknowledgement is refused.
	if err := svc.AcknowledgeEndpointHeartbeat(ctx, m.child.ID, firstGen, heartbeat.ChallengeID); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected a replayed challenge to be refused, got %v", err)
	}
	next, err := svc.EndpointHeartbeat(ctx, m.child.ID, firstGen)
	if err != nil {
		t.Fatalf("the endpoint must issue the next challenge: %v", err)
	}
	if next.ChallengeID == heartbeat.ChallengeID {
		t.Fatalf("a renewed lease must mint a new one-use challenge, got %q twice", next.ChallengeID)
	}

	// A clean detach blocks the message route immediately, and the route keeps
	// no Event for the refused send.
	if err := svc.DetachEndpoint(ctx, m.stream); err != nil {
		t.Fatalf("failed to detach the child endpoint: %v", err)
	}
	if _, err := svc.EndpointHeartbeat(ctx, m.child.ID, firstGen); !errors.Is(err, ErrInvalid) {
		t.Fatalf("a detached generation must not accept a heartbeat, got %v", err)
	}
	detached := m.send(t, "evt_msg_detached", "while detached", ParentToChild)
	if detached.Status != model.TargetedResultRejected {
		t.Fatalf("a detached recipient must reject the message, got %+v", detached)
	}
	if got := countTaskEvents(t, svc, "task.message"); got != 0 {
		t.Fatalf("a rejected send must commit no Event, got %d", got)
	}

	// The same Session reattaches with a fresh generation. A challenge minted for
	// the departed generation can never renew the new lease.
	fresh := attachTestEndpoint(t, svc, m.child.ID)
	if fresh.Generation == firstGen {
		t.Fatalf("a reattach must mint a new endpoint generation, got %q twice", firstGen)
	}
	if err := svc.AcknowledgeEndpointHeartbeat(ctx, m.child.ID, fresh.Generation, next.ChallengeID); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected a challenge from the departed generation to be refused, got %v", err)
	}
	if err := svc.AcknowledgeEndpointHeartbeat(ctx, m.child.ID, firstGen, next.ChallengeID); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected a heartbeat naming the old generation to be refused, got %v", err)
	}

	issued, err := svc.EndpointHeartbeat(ctx, m.child.ID, fresh.Generation)
	if err != nil {
		t.Fatalf("the fresh endpoint must issue its own challenge: %v", err)
	}
	// An expired lease refuses the acknowledgement and the message that would
	// depend on it, without terminalizing anything.
	if _, err := svc.db.ExecContext(ctx, `
		UPDATE subscribers SET endpoint_lease_expires_at = ? WHERE id = ?
	`, time.Now().UTC().Add(-time.Minute), m.child.ID); err != nil {
		t.Fatalf("failed to expire the endpoint lease: %v", err)
	}
	if err := svc.AcknowledgeEndpointHeartbeat(ctx, m.child.ID, fresh.Generation, issued.ChallengeID); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected an expired lease to refuse the acknowledgement, got %v", err)
	}
	expired := m.send(t, "evt_msg_expired", "while expired", ParentToChild)
	if expired.Status != model.TargetedResultRejected {
		t.Fatalf("an expired lease must reject the message, got %+v", expired)
	}
	expectEndpointSilence(t, fresh, 200*time.Millisecond)
	if got := countTaskEvents(t, svc, "task.message"); got != 0 {
		t.Fatalf("an expired lease must commit no Event, got %d", got)
	}

	// A fresh attach with a fresh challenge restores the task-scoped route.
	restored := attachTestEndpoint(t, svc, m.child.ID)
	renewed, err := svc.EndpointHeartbeat(ctx, m.child.ID, restored.Generation)
	if err != nil {
		t.Fatalf("the restored endpoint must issue a challenge: %v", err)
	}
	if err := svc.AcknowledgeEndpointHeartbeat(ctx, m.child.ID, restored.Generation, renewed.ChallengeID); err != nil {
		t.Fatalf("a fresh challenge must renew the restored lease: %v", err)
	}
	if live, err := svc.endpointLeaseFresh(ctx, m.child.ID); err != nil || !live {
		t.Fatalf("the restored lease must be fresh, got %v (err %v)", live, err)
	}
	recovered := m.send(t, "evt_msg_recovered", "back online", ParentToChild)
	if recovered.Status != model.TargetedResultConfirmed || recovered.LiveDelivery != model.TargetedLiveEnqueued {
		t.Fatalf("expected the restored route to deliver, got %+v", recovered)
	}
	awaitTaskMessage(t, restored, "evt_msg_recovered")
	expectEndpointSilence(t, restored, 200*time.Millisecond)
}

// newOnceSessionReceiver builds one Task assignment addressed to a session-owning
// once rule: the rule is the receiver, the parent receipt is the same one the
// Task App creates, and both are the exact facts Core revalidates.
func newOnceSessionReceiver(t *testing.T) (*Service, model.Subscriber, model.Event, model.ReceiverRuleFact) {
	ctx := context.Background()
	svc := newTestService(t, Options{Catalog: taskCatalog(), Runtimes: &stubRuntimeDirectory{}})
	parent, err := svc.RegisterSession(ctx, model.Subscriber{
		ID: "sess_once_parent", Title: "Parent", Harness: "omp", Workspace: "/tmp/once-parent",
	})
	if err != nil {
		t.Fatalf("failed to register the parent session: %v", err)
	}
	subscribeInSession(t, svc, parent.ID, model.Subscription{
		ID:      "sub_once_receipt",
		App:     "task",
		Filters: []model.Condition{taskCondition(t, "type", "task.assigned")},
	})
	worker, err := svc.RegisterSession(ctx, model.Subscriber{
		ID: "sess_once_worker", Title: "Worker", Harness: "omp", Workspace: "/tmp/once-worker", OwnerID: parent.OwnerID,
	})
	if err != nil {
		t.Fatalf("failed to register the worker session: %v", err)
	}
	subscribeInSession(t, svc, worker.ID, model.Subscription{
		ID:           "sub_once_worker",
		App:          "task",
		Once:         true,
		EnableNotify: true,
		Filters: []model.Condition{
			taskCondition(t, "type", "task.assigned"),
			taskCondition(t, "data.assignee", "agent:codex"),
		},
	})
	event := model.Event{
		ID:       "evt_once_1",
		AppID:    "task",
		Type:     "task.assigned",
		Channel:  "task.codex",
		DedupKey: "task.assigned.tsk_once.1",
		Summary:  model.Summary{Title: "Trip plan", Body: "plan the trip"},
		Data: json.RawMessage(`{"format":"amg.task.assigned.v1","task_id":"tsk_once","title":"Trip plan",` +
			`"instruction":"plan the trip","assignee":"agent:codex",` +
			`"caller":{"session_id":"sess_once_parent","owner_id":"` + parent.OwnerID + `","reply_to":"sess_once_parent"}}`),
		OccurredAt: time.Now().UTC(),
	}
	facts, err := svc.AppContext(taskAppID)
	if err != nil {
		t.Fatalf("failed to bind the Task App context: %v", err)
	}
	rules, err := facts.MatchReceiverRules(ctx, model.ReceiverTarget{Kind: "session", ID: worker.ID}, event)
	if err != nil {
		t.Fatalf("failed to match receiver rules: %v", err)
	}
	if len(rules) != 1 {
		t.Fatalf("expected exactly one session receiver, got %+v", rules)
	}
	return svc, parent, event, rules[0]
}

func publishOnce(t *testing.T, svc *Service, rule model.ReceiverRuleFact, operationID string, event model.Event) model.TargetedPublishResult {
	t.Helper()
	result, err := svc.PublishToReceivers(context.Background(), model.TargetedPublishRequest{
		OperationID:           operationID,
		Kind:                  model.TargetedKindTaskAssigned,
		TaskID:                "tsk_once",
		EffectID:              operationID,
		Event:                 event,
		Receiver:              &model.ReceiverRoute{SubscriptionID: rule.SubscriptionID, Revision: rule.Revision, ProfileGeneration: rule.ProfileGeneration, TargetSessionID: rule.TargetSessionID},
		ReceiptSubscriptionID: "sub_once_receipt",
	})
	if err != nil {
		t.Fatalf("PublishToReceivers failed: %v", err)
	}
	return result
}

// TestOnceSessionReceiverIsConsumedAndNeverReassigns proves a once receiver is
// spent by the assignment it selected: the same pinned fact cannot deliver a
// second assignment, the rule stops being a candidate, and no Event or
// notification is created for the refused attempt.
func TestOnceSessionReceiverIsConsumedAndNeverReassigns(t *testing.T) {
	svc, parent, event, rule := newOnceSessionReceiver(t)

	first := publishOnce(t, svc, rule, "op-once-1", event)
	if first.Status != model.TargetedResultConfirmed || first.EventID != event.ID {
		t.Fatalf("expected a confirmed first assignment, got %+v", first)
	}
	// The assignment is private: exactly the initiating Session and the selected
	// session receiver form its audience.
	var participants int
	if err := svc.db.QueryRow(`
		SELECT COUNT(*) FROM event_audience WHERE event_id = ? AND session_id IN (?, ?)
	`, event.ID, parent.ID, rule.TargetSessionID).Scan(&participants); err != nil {
		t.Fatalf("failed to read the assignment audience: %v", err)
	}
	if participants != 2 {
		t.Fatalf("the assignment must be readable by its initiator and receiver, got %d participants", participants)
	}
	var status, terminalEvent string
	if err := svc.db.QueryRow(`SELECT status, COALESCE(terminal_event_id, '') FROM subscriptions WHERE id = ?`, rule.SubscriptionID).
		Scan(&status, &terminalEvent); err != nil {
		t.Fatalf("failed to read the receiver rule: %v", err)
	}
	if status != model.SubscriptionStatusConsumed || terminalEvent != event.ID {
		t.Fatalf("a once receiver must be consumed by the Event it selected, got %q/%q", status, terminalEvent)
	}
	notifications, err := svc.Notifications(context.Background(), rule.TargetSessionID)
	if err != nil {
		t.Fatalf("failed to read the receiver's notifications: %v", err)
	}
	if len(notifications) != 1 || notifications[0].EventID != event.ID {
		t.Fatalf("expected exactly one assignment notification, got %+v", notifications)
	}

	// A second attempt with the same pinned fact is refused: the rule is spent,
	// and Core never falls back to another rule or to App-wide matching.
	second := event
	second.ID = "evt_once_2"
	second.DedupKey = "task.assigned.tsk_once.2"
	result := publishOnce(t, svc, rule, "op-once-2", second)
	if result.Status != model.TargetedResultRejected {
		t.Fatalf("a consumed receiver must refuse the next assignment, got %+v", result)
	}
	var stored int
	if err := svc.db.QueryRow(`SELECT COUNT(*) FROM events WHERE id = ?`, second.ID).Scan(&stored); err != nil {
		t.Fatalf("failed to read the refused event: %v", err)
	}
	if stored != 0 {
		t.Fatalf("a refused assignment must append nothing, got %d rows", stored)
	}
	notifications, err = svc.Notifications(context.Background(), rule.TargetSessionID)
	if err != nil || len(notifications) != 1 {
		t.Fatalf("a refused assignment must not notify again, got %+v (err %v)", notifications, err)
	}

	facts, err := svc.AppContext(taskAppID)
	if err != nil {
		t.Fatalf("failed to bind the Task App context: %v", err)
	}
	rules, err := facts.MatchReceiverRules(context.Background(), model.ReceiverTarget{Kind: "session", ID: rule.TargetSessionID}, second)
	if err != nil {
		t.Fatalf("failed to match receiver rules: %v", err)
	}
	if len(rules) != 0 {
		t.Fatalf("a consumed rule must not be a receiver candidate, got %+v", rules)
	}
}

// TestPreparedAssignmentRejectionNeverAppendsOrLaunches covers the recovery
// branch a terminal Task depends on: an assignment admission prepared before the
// append is invalidated on recovery, so no Event and no Runtime launch exist,
// and authorizing the same row afterwards stays rejected.
func TestPreparedAssignmentRejectionNeverAppendsOrLaunches(t *testing.T) {
	f := newAssignmentFixture(t)
	ctx := context.Background()
	dir, ok := f.svc.opts.Runtimes.(*stubRuntimeDirectory)
	if !ok {
		t.Fatalf("expected the stub Runtime directory in this fixture")
	}

	prepared := f.event
	prepared.ID = "evt_prepared_1"
	prepared.DedupKey = "task.assigned.tsk_1.1"
	req := f.request("op-prepared-1", prepared)
	if err := f.svc.insertTargetedAdmission(ctx, req, targetedPayloadHash(req)); err != nil {
		t.Fatalf("failed to prepare the assignment admission: %v", err)
	}
	admission, err := f.svc.targetedAdmission(ctx, "op-prepared-1")
	if err != nil || admission == nil {
		t.Fatalf("expected a prepared admission, got %+v (err %v)", admission, err)
	}
	if admission.AdmissionState != model.TargetedAdmissionPrepared || admission.JetStreamSequence != 0 {
		t.Fatalf("unexpected prepared admission: %+v", admission)
	}

	if err := f.svc.RejectTargetedAssignment(ctx, "op-prepared-1", "task is terminal before admission"); err != nil {
		t.Fatalf("failed to reject the prepared assignment: %v", err)
	}
	rejected, err := f.svc.targetedAdmission(ctx, "op-prepared-1")
	if err != nil {
		t.Fatalf("failed to read the rejected admission: %v", err)
	}
	if rejected.AdmissionState != model.TargetedAdmissionRejected {
		t.Fatalf("recovery must invalidate the unappended admission, got %+v", rejected)
	}
	var appended int
	if err := f.svc.db.QueryRow(`SELECT COUNT(*) FROM events WHERE id = ?`, prepared.ID).Scan(&appended); err != nil {
		t.Fatalf("failed to read the prepared event: %v", err)
	}
	if appended != 0 {
		t.Fatalf("an invalidated admission must append no Event, got %d rows", appended)
	}
	if launches := dir.recorded(); len(launches) != 0 {
		t.Fatalf("an invalidated admission must launch nothing, got %+v", launches)
	}

	authorized, err := f.svc.AuthorizeTargetedAssignment(ctx, "op-prepared-1")
	if err != nil {
		t.Fatalf("authorizing a rejected admission must be answered, not fail: %v", err)
	}
	if authorized.Status != model.TargetedResultRejected {
		t.Fatalf("a rejected admission must never be authorized, got %+v", authorized)
	}
	if appended := countTaskEvents(t, f.svc, "task.assigned"); appended != 0 {
		t.Fatalf("no assignment Event may exist, got %d", appended)
	}
	if launches := dir.recorded(); len(launches) != 0 {
		t.Fatalf("a rejected admission must launch nothing, got %+v", launches)
	}
}

// bindingCatalog is the Inbox App boundary double: it answers the profile the
// Inbox binding held when resolution started and can hold that resolution open,
// which is exactly the window a profile binding must not interleave with.
type bindingCatalog struct {
	*stubCatalog

	mu       sync.Mutex
	profile  model.SessionProfile
	entered  chan struct{}
	release  chan struct{}
	resolves int
}

func (c *bindingCatalog) ResolveEventAudience(ctx context.Context, appID, channel string) (model.EventAudience, bool, error) {
	if appID != "inbox" {
		return model.EventAudience{}, false, nil
	}
	c.mu.Lock()
	c.resolves++
	resolved := c.profile
	entered, release := c.entered, c.release
	c.mu.Unlock()
	if resolved.Key == "" {
		return model.EventAudience{}, false, errors.New("inbox is legacy_unbound")
	}
	if entered != nil {
		close(entered)
	}
	if release != nil {
		select {
		case <-release:
		case <-ctx.Done():
			return model.EventAudience{}, false, ctx.Err()
		}
	}
	return model.EventAudience{Mode: model.AudienceModeProfile, Key: resolved.Key, InboxID: "inb_regress"}, true, nil
}

func (c *bindingCatalog) setProfile(profile model.SessionProfile) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.profile = profile
}

func (c *bindingCatalog) resolveCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.resolves
}

// inboxBindingAuthorizer stands in for the Inbox App's own authorization: it
// names the one canonical channel and returns the binding intent Core applies
// before the subscription record is written.
type inboxBindingAuthorizer struct {
	channel string
	bind    *model.SessionProfile
}

func (a *inboxBindingAuthorizer) AuthorizeApp(_ context.Context, req model.AppAccessRequest) (model.AppAccessScope, error) {
	if req.App != "inbox" {
		return model.AppAccessScope{App: req.App, Unrestricted: true}, nil
	}
	scope := model.AppAccessScope{App: req.App, Channels: []string{a.channel}, Retained: true}
	if a.bind != nil {
		scope.BindInboxID = "inb_regress"
		scope.BindProfile = *a.bind
	}
	return scope, nil
}

// TestInboxProfileBindingSerializesWithAudienceResolvingPublish pins the lock
// order Main fixed: an Inbox profile bind and an Inbox publication that is
// resolving its profile audience cannot interleave, so the Event is either
// wholly pre-bind or wholly post-bind. A bind that overtakes an in-flight
// resolution would leave the appended Event carrying the old profile key while
// the Inbox is already bound to the new one.
func TestInboxProfileBindingSerializesWithAudienceResolvingPublish(t *testing.T) {
	catalog := &bindingCatalog{
		stubCatalog: taskCatalog(),
		entered:     make(chan struct{}),
		release:     make(chan struct{}),
	}
	profileA := model.NewSessionProfile("owner_a", "omp", "/tmp/ws-a")
	profileB := model.NewSessionProfile("owner_b", "codex", "/tmp/ws-b")
	catalog.setProfile(profileA)
	svc := newTestService(t, Options{
		Catalog:       catalog,
		AppAuthorizer: &inboxBindingAuthorizer{channel: "inbox.inb_regress", bind: &profileB},
	})
	ctx := context.Background()
	creator, err := svc.RegisterSession(ctx, model.Subscriber{
		ID: "sess_inbox_creator", Title: "Creator", Harness: "codex", Workspace: "/tmp/ws-b",
	})
	if err != nil {
		t.Fatalf("failed to register the creating session: %v", err)
	}

	type outcome struct {
		event model.Event
		err   error
	}
	published := make(chan outcome, 1)
	go func() {
		event, err := svc.Ingest(ctx, model.Event{
			ID:      "evt_inbox_race",
			AppID:   "inbox",
			Type:    "inbox.message",
			Channel: "inbox.inb_regress",
			Summary: model.Summary{Title: "Inbox", Body: "payload"},
			Data:    json.RawMessage(`{"inbox_id":"inb_regress","message_id":"m1","content":"hello"}`),
		})
		published <- outcome{event: event, err: err}
	}()

	select {
	case <-catalog.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the publication never reached Inbox audience resolution")
	}

	// The Inbox binding moves to profile B while the publication's audience
	// resolution is still in flight. The bind must wait for that admission.
	bound := make(chan error, 1)
	go func() {
		_, err := svc.CreateSubscription(ctx, model.Subscription{
			ID:                 "sub_inbox_bind",
			App:                "inbox",
			Channel:            "inbox.inb_regress",
			Mode:               model.SubscriptionModeInSession,
			CreatedBySessionID: creator.ID,
		})
		bound <- err
	}()

	select {
	case err := <-bound:
		t.Fatalf("the profile bind must not complete while a publish resolves its audience (err %v)", err)
	case <-time.After(200 * time.Millisecond):
	}

	close(catalog.release)
	result := <-published
	if result.err != nil {
		t.Fatalf("the publication must be admitted, got %v", result.err)
	}
	if result.event.ID != "evt_inbox_race" {
		t.Fatalf("the publication must return the admitted Event, got %+v", result.event)
	}
	if err := <-bound; err != nil {
		t.Fatalf("the profile bind must complete after the publication: %v", err)
	}
	if catalog.resolveCount() != 1 {
		t.Fatalf("expected exactly one audience resolution, got %d", catalog.resolveCount())
	}

	// The Event was appended under profile A's resolution, then the ordered bind
	// stamped it to profile B. A bind that ran in the middle would have left the
	// old key behind.
	var mode, key string
	if err := svc.db.QueryRow(`SELECT audience_mode, audience_key FROM events WHERE id = ?`, "evt_inbox_race").Scan(&mode, &key); err != nil {
		t.Fatalf("failed to read the admitted Event audience: %v", err)
	}
	if mode != model.AudienceModeProfile || key != profileB.Key {
		t.Fatalf("the retained Event must carry the bound profile, got %q/%q", mode, key)
	}
}
