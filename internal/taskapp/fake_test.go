package taskapp

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

// fakeDoc is an in-memory CAS document store. It is the App-side fake for the
// one interface the domain actually uses, so a test can force a conflict or a
// reopen without a real Core.
type fakeDoc struct {
	mu        sync.Mutex
	rev       model.DocRevision
	payload   json.RawMessage
	conflicts int
	commits   int
	reads     int
}

func (d *fakeDoc) Read(context.Context, model.DocName) (model.DocRevision, json.RawMessage, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.reads++
	if len(d.payload) == 0 {
		return model.RevisionAbsent, nil, nil
	}
	out := make(json.RawMessage, len(d.payload))
	copy(out, d.payload)
	return d.rev, out, nil
}

func (d *fakeDoc) Commit(_ context.Context, _ model.DocName, expected model.DocRevision, payload json.RawMessage) (model.DocRevision, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.commits++
	if d.conflicts > 0 {
		d.conflicts--
		// Simulate a concurrent writer winning this round: the stored revision
		// moves under the caller's expected one.
		d.rev++
		if len(d.payload) == 0 {
			d.payload = json.RawMessage(`{"format":"` + storeFormat + `","seq":0,"tasks":{},"ops":{}}`)
		} else {
			var s store
			if json.Unmarshal(d.payload, &s) == nil {
				s.Seq++
				if raw, err := json.Marshal(&s); err == nil {
					d.payload = raw
				}
			}
		}
		return 0, &model.DocConflictError{Doc: DocName, Expected: expected, Actual: d.rev}
	}
	if d.rev != expected {
		return 0, &model.DocConflictError{Doc: DocName, Expected: expected, Actual: d.rev}
	}
	out := make(json.RawMessage, len(payload))
	copy(out, payload)
	d.payload = out
	d.rev++
	return d.rev, nil
}

func (d *fakeDoc) resetReads() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.reads = 0
}

func (d *fakeDoc) readCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.reads
}

func (d *fakeDoc) setPayload(raw string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.payload = json.RawMessage(raw)
	d.rev++
}

// fakeRec is the call recorder several scopes share, so facts a test arranges
// once (deliveries, session facts, rules) and interactions performed by
// different callers are all observed in one place.
type fakeRec struct {
	mu            sync.Mutex
	published     []model.Event
	attempts      []model.Event
	subscribed    []model.SubscriptionRequest
	schedules     []model.ScheduleRequest
	cancelled     []string
	cleanups      []model.CleanupRef
	rules         map[string][]model.ReceiverRuleFact
	deliveries    map[string]model.DeliveryFacts
	sessionFacts  map[string]model.SessionFact
	publishErr    error
	admitOnError  bool
	scheduleErr   error
	subscribeFail int
	scheduleSeq   int
}

// fakeScope is a model.ToolCallScope and model.AppContext whose facts a test
// controls exactly. Every interaction is recorded, so the domain's real calls
// (one subscription, one schedule, one publish per effect) are asserted, not
// assumed.
type fakeScope struct {
	doc    *fakeDoc
	rec    *fakeRec
	caller model.CallerRef
}

func newFakeScope() *fakeScope {
	return &fakeScope{
		doc: &fakeDoc{},
		rec: &fakeRec{
			rules:        map[string][]model.ReceiverRuleFact{},
			deliveries:   map[string]model.DeliveryFacts{},
			sessionFacts: map[string]model.SessionFact{},
		},
		caller: model.CallerRef{SessionID: "sess_caller", OwnerID: "owner_caller", OperationID: "op-1"},
	}
}

// as returns another caller's view over the same document and recorded facts.
func (f *fakeScope) as(caller model.CallerRef) *fakeScope {
	return &fakeScope{doc: f.doc, rec: f.rec, caller: caller}
}

func (f *fakeScope) AppID() string { return AppID }

func (f *fakeScope) Caller() model.CallerRef { return f.caller }

func (f *fakeScope) Release() {}

func (f *fakeScope) Store() model.DocumentStore { return f.doc }

func (f *fakeScope) Publish(_ context.Context, event model.Event) (model.Event, error) {
	rec := f.rec
	rec.mu.Lock()
	defer rec.mu.Unlock()
	rec.attempts = append(rec.attempts, event)
	if rec.publishErr != nil {
		if rec.admitOnError && !rec.admittedLocked(event.DedupKey) {
			// Core committed the event but the response never came back.
			rec.published = append(rec.published, event)
		}
		return event, rec.publishErr
	}
	// Core's persistent index keeps one event per (app, dedup key): a retried
	// publish returns the admitted event instead of creating a second one.
	if !rec.admittedLocked(event.DedupKey) {
		rec.published = append(rec.published, event)
	}
	return event, nil
}

func (rec *fakeRec) admittedLocked(dedupKey string) bool {
	for _, event := range rec.published {
		if event.DedupKey == dedupKey {
			return true
		}
	}
	return false
}

func (f *fakeScope) Subscribe(_ context.Context, req model.SubscriptionRequest) (model.Subscription, error) {
	rec := f.rec
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if rec.subscribeFail > 0 {
		rec.subscribeFail--
		return model.Subscription{}, fmt.Errorf("subscription backend unavailable")
	}
	rec.subscribed = append(rec.subscribed, req)
	owner := req.OwnerID
	if owner == "" {
		owner = f.caller.SessionID
	}
	return model.Subscription{
		ID:                 req.ID,
		Mode:               req.Mode,
		OwnerID:            owner,
		CreatedByApp:       AppID,
		App:                req.App,
		Filters:            req.Filters,
		Enabled:            true,
		CleanupRef:         model.CleanupRef("ref.sub." + req.ID),
		CreatedBySessionID: req.CreatedBySessionID,
	}, nil
}

func (f *fakeScope) Schedule(_ context.Context, req model.ScheduleRequest) (model.ScheduleReceipt, error) {
	rec := f.rec
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if rec.scheduleErr != nil {
		return model.ScheduleReceipt{}, rec.scheduleErr
	}
	rec.schedules = append(rec.schedules, req)
	rec.scheduleSeq++
	id := fmt.Sprintf("sch_%d", rec.scheduleSeq)
	return model.ScheduleReceipt{ID: id, CleanupRef: model.CleanupRef("ref.sched." + req.OperationID), NextFireAt: req.At}, nil
}

func (f *fakeScope) CancelSchedule(_ context.Context, id string) error {
	f.rec.mu.Lock()
	defer f.rec.mu.Unlock()
	f.rec.cancelled = append(f.rec.cancelled, id)
	return nil
}

func (f *fakeScope) Cleanup(_ context.Context, ref model.CleanupRef) error {
	f.rec.mu.Lock()
	defer f.rec.mu.Unlock()
	f.rec.cleanups = append(f.rec.cleanups, ref)
	return nil
}

func (f *fakeScope) SessionFacts(_ context.Context, ids []string) ([]model.SessionFact, error) {
	f.rec.mu.Lock()
	defer f.rec.mu.Unlock()
	var out []model.SessionFact
	for _, id := range ids {
		if fact, ok := f.rec.sessionFacts[id]; ok {
			out = append(out, fact)
		}
	}
	return out, nil
}

func (f *fakeScope) MatchReceiverRules(_ context.Context, target model.ReceiverTarget, _ model.Event) ([]model.ReceiverRuleFact, error) {
	f.rec.mu.Lock()
	defer f.rec.mu.Unlock()
	return f.rec.rules[target.Kind+":"+target.ID], nil
}

func (f *fakeScope) Deliveries(_ context.Context, dedupKey string, target model.ReceiverTarget) (model.DeliveryFacts, error) {
	f.rec.mu.Lock()
	defer f.rec.mu.Unlock()
	facts := f.rec.deliveries[dedupKey]
	if !facts.Admitted {
		return model.DeliveryFacts{Admitted: false}, nil
	}
	if target.Kind == TargetAgent {
		filtered := facts
		filtered.Launches = nil
		for _, launch := range facts.Launches {
			filtered.Launches = append(filtered.Launches, launch)
		}
		return filtered, nil
	}
	filtered := facts
	filtered.Launches = nil
	for _, launch := range facts.Launches {
		if launch.SessionID == target.ID {
			filtered.Launches = append(filtered.Launches, launch)
		}
	}
	return filtered, nil
}

// DeliveryReceivers mirrors Core's unreceipted dispatch list: every recorded
// launch of the event except the exact parent receipt subscription.
func (f *fakeScope) DeliveryReceivers(_ context.Context, dedupKey, receiptSubscriptionID string) ([]model.DeliveryLaunch, error) {
	f.rec.mu.Lock()
	defer f.rec.mu.Unlock()
	facts := f.rec.deliveries[dedupKey]
	var out []model.DeliveryLaunch
	for _, launch := range facts.Launches {
		if receiptSubscriptionID != "" && launch.SubscriptionID == receiptSubscriptionID {
			continue
		}
		out = append(out, launch)
	}
	return out, nil
}

// helpers for assertions and arrangements

func (f *fakeScope) ruleFor(kind, id string, facts ...model.ReceiverRuleFact) {
	f.rec.mu.Lock()
	defer f.rec.mu.Unlock()
	f.rec.rules[kind+":"+id] = facts
}

func (f *fakeScope) endSession(id string) {
	f.rec.mu.Lock()
	defer f.rec.mu.Unlock()
	f.rec.sessionFacts[id] = model.SessionFact{SessionID: id, Status: "ended"}
}

func (f *fakeScope) delivered(dedupKey string, facts model.DeliveryFacts) {
	f.rec.mu.Lock()
	defer f.rec.mu.Unlock()
	f.rec.deliveries[dedupKey] = facts
}

func (f *fakeScope) admit(dedupKey string) {
	f.rec.mu.Lock()
	defer f.rec.mu.Unlock()
	f.rec.deliveries[dedupKey] = model.DeliveryFacts{Admitted: true}
}

func (f *fakeScope) setPublishError(err error, admitAnyway bool) {
	f.rec.mu.Lock()
	defer f.rec.mu.Unlock()
	f.rec.publishErr = err
	f.rec.admitOnError = admitAnyway
}

func (f *fakeScope) setScheduleError(err error) {
	f.rec.mu.Lock()
	defer f.rec.mu.Unlock()
	f.rec.scheduleErr = err
}

func (f *fakeScope) publishedTypes() []string {
	f.rec.mu.Lock()
	defer f.rec.mu.Unlock()
	out := make([]string, 0, len(f.rec.published))
	for _, event := range f.rec.published {
		out = append(out, event.Type+"@"+event.DedupKey)
	}
	return out
}

func (f *fakeScope) publishedEvents() []model.Event {
	f.rec.mu.Lock()
	defer f.rec.mu.Unlock()
	out := make([]model.Event, len(f.rec.published))
	copy(out, f.rec.published)
	return out
}

func (f *fakeScope) attempts() []model.Event {
	f.rec.mu.Lock()
	defer f.rec.mu.Unlock()
	out := make([]model.Event, len(f.rec.attempts))
	copy(out, f.rec.attempts)
	return out
}

func (f *fakeScope) subscriptionCount() int {
	f.rec.mu.Lock()
	defer f.rec.mu.Unlock()
	return len(f.rec.subscribed)
}

func (f *fakeScope) scheduleCount() int {
	f.rec.mu.Lock()
	defer f.rec.mu.Unlock()
	return len(f.rec.schedules)
}

func (f *fakeScope) subscriptions() []model.SubscriptionRequest {
	f.rec.mu.Lock()
	defer f.rec.mu.Unlock()
	out := make([]model.SubscriptionRequest, len(f.rec.subscribed))
	copy(out, f.rec.subscribed)
	return out
}

func (f *fakeScope) schedules() []model.ScheduleRequest {
	f.rec.mu.Lock()
	defer f.rec.mu.Unlock()
	out := make([]model.ScheduleRequest, len(f.rec.schedules))
	copy(out, f.rec.schedules)
	return out
}

func mustCreate(t *testing.T, app *App, scope model.ToolCallScope, args string) map[string]any {
	t.Helper()
	out, err := app.Create(context.Background(), scope, json.RawMessage(args))
	if err != nil {
		t.Fatalf("amg_task_create failed: %v", err)
	}
	return asMap(t, out)
}

func mustUpdate(t *testing.T, app *App, scope model.ToolCallScope, args string) map[string]any {
	t.Helper()
	out, err := app.Update(context.Background(), scope, json.RawMessage(args))
	if err != nil {
		t.Fatalf("amg_task_update failed: %v", err)
	}
	return asMap(t, out)
}

func asMap(t *testing.T, value any) map[string]any {
	t.Helper()
	switch typed := value.(type) {
	case map[string]any:
		return typed
	case json.RawMessage:
		var out map[string]any
		if err := json.Unmarshal(typed, &out); err != nil {
			t.Fatalf("failed to decode result: %v", err)
		}
		return out
	default:
		raw, err := json.Marshal(value)
		if err != nil {
			t.Fatalf("failed to re-encode result: %v", err)
		}
		var out map[string]any
		if err := json.Unmarshal(raw, &out); err != nil {
			t.Fatalf("failed to decode result: %v", err)
		}
		return out
	}
}

func readStore(t *testing.T, scope *fakeScope) *store {
	t.Helper()
	_, raw, err := scope.doc.Read(context.Background(), DocName)
	if err != nil {
		t.Fatalf("failed to read the task store: %v", err)
	}
	s, err := decodeStore(raw)
	if err != nil {
		t.Fatalf("failed to decode the task store: %v", err)
	}
	return s
}

func statusOf(t *testing.T, out map[string]any) string {
	t.Helper()
	status, _ := out["status"].(string)
	if status == "" {
		t.Fatalf("result carries no status: %v", out)
	}
	return status
}

func requireErrorCode(t *testing.T, err error, code string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error %s, got nil", code)
	}
	if got := codeOf(err); got != code {
		t.Fatalf("expected error code %s, got %q (%v)", code, got, err)
	}
}

func countPublished(events []model.Event, eventType string) int {
	count := 0
	for _, event := range events {
		if event.Type == eventType {
			count++
		}
	}
	return count
}

func dedupKeys(events []model.Event) []string {
	out := make([]string, 0, len(events))
	for _, event := range events {
		if event.Type == EventAssigned {
			out = append(out, event.DedupKey)
		}
	}
	return out
}

func unique(values []string) bool {
	seen := map[string]bool{}
	for _, value := range values {
		if seen[value] {
			return false
		}
		seen[value] = true
	}
	return true
}

type clock struct {
	mu      sync.Mutex
	current time.Time
}

func (c *clock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.current
}

func (c *clock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.current = c.current.Add(d)
}

func newTestApp(scope model.AppContext, clk *clock, opts Options) *App {
	opts.Now = clk.now
	return New(scope, opts)
}

// TaskAppContext: the fake mirrors Core's targeted contract closely enough for
// the domain tests. A production Core revalidates routes and audiences; the
// fake records the Event through its ordinary publish hook.
func (f *fakeScope) PublishToReceivers(ctx context.Context, req model.TargetedPublishRequest) (model.TargetedPublishResult, error) {
	event, err := f.Publish(ctx, req.Event)
	if err != nil {
		// A transport failure is not an admission answer: Core never proves a
		// rejection this way, so the effect stays open for a later pass.
		return model.TargetedPublishResult{Status: model.TargetedResultUnknown, EventID: req.Event.ID, Reason: err.Error()}, nil
	}
	return model.TargetedPublishResult{Status: model.TargetedResultConfirmed, EventID: event.ID}, nil
}

func (f *fakeScope) IssueTaskParticipantGrant(_ context.Context, req model.TaskParticipantGrantRequest) (string, error) {
	return "grant." + req.TaskID, nil
}

func (f *fakeScope) CloseTaskParticipantGrant(context.Context, string) error { return nil }

func (f *fakeScope) SendTaskMessage(ctx context.Context, req model.TaskMessageRequest) (model.TargetedPublishResult, error) {
	event, err := f.Publish(ctx, model.Event{
		ID:      req.EventID,
		AppID:   AppID,
		Type:    "task.message",
		ReplyTo: "agent://@amg/" + req.TaskID,
		Data:    req.Data,
		Summary: model.Summary{Title: "Task message", Body: req.Content},
	})
	if err != nil {
		return model.TargetedPublishResult{Status: model.TargetedResultRejected, EventID: req.EventID, Reason: err.Error()}, nil
	}
	return model.TargetedPublishResult{Status: model.TargetedResultConfirmed, EventID: event.ID, LiveDelivery: model.TargetedLiveEnqueued}, nil
}

func (f *fakeScope) SendTaskControl(context.Context, model.TaskControlFrame) error { return nil }

func (f *fakeScope) AuthorizeTargetedAssignment(ctx context.Context, operationID string) (model.TargetedPublishResult, error) {
	if facts := f.rec.deliveries[operationID]; facts.Admitted {
		return model.TargetedPublishResult{Status: model.TargetedResultConfirmed, EventID: operationID}, nil
	}
	return model.TargetedPublishResult{Status: model.TargetedResultUnknown, EventID: operationID}, nil
}

func (f *fakeScope) RejectTargetedAssignment(context.Context, string, string) error { return nil }

func (f *fakeScope) GrantTaskEventAudience(context.Context, model.TaskHistoryAudienceRequest) error {
	return nil
}
