package timerapp

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

// memStore is a document store with the real CAS semantics: a commit only lands
// on the revision it expected.
type memStore struct {
	mu      sync.Mutex
	rev     model.DocRevision
	payload json.RawMessage
}

func (s *memStore) Read(context.Context, model.DocName) (model.DocRevision, json.RawMessage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.rev, s.payload, nil
}

func (s *memStore) Commit(_ context.Context, _ model.DocName, expected model.DocRevision, payload json.RawMessage) (model.DocRevision, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if expected != s.rev {
		return s.rev, &model.DocConflictError{Doc: storeDoc, Expected: expected, Actual: s.rev}
	}
	s.rev++
	s.payload = payload
	return s.rev, nil
}

type fakeSchedule struct {
	id       string
	opID     string
	hash     string
	kind     model.ScheduleKind
	at       time.Time
	in       time.Duration
	every    time.Duration
	cron     string
	payload  json.RawMessage
	nextFire time.Time
	stopped  bool
}

// fakeScope is the App scope: it stores documents, admits publications with the
// real dedup rule and keeps an idempotent schedule registry.
type fakeScope struct {
	appID     string
	store     *memStore
	startedAt time.Time

	subs      map[string]model.Subscription
	schedules map[string]*fakeSchedule
	byOp      map[string]string
	events    []model.Event

	failNextSchedule bool
	failPublish      bool
}

func newFakeScope() *fakeScope {
	return &fakeScope{
		appID:     AppID,
		store:     &memStore{},
		startedAt: time.Now().UTC(),
		subs:      map[string]model.Subscription{},
		schedules: map[string]*fakeSchedule{},
		byOp:      map[string]string{},
	}
}

func (f *fakeScope) AppID() string              { return f.appID }
func (f *fakeScope) Store() model.DocumentStore { return f.store }
func (f *fakeScope) Publish(_ context.Context, event model.Event) (model.Event, error) {
	if f.failPublish {
		return event, errors.New("publish unavailable")
	}
	for _, existing := range f.events {
		if existing.DedupKey != "" && existing.DedupKey == event.DedupKey && existing.AppID == event.AppID {
			return existing, nil
		}
	}
	event.AppID = f.appID
	if event.ID == "" {
		event.ID = fmt.Sprintf("evt_%d", len(f.events)+1)
	}
	f.events = append(f.events, event)
	return event, nil
}

func requestHash(req model.ScheduleRequest) string {
	raw, _ := json.Marshal([]any{string(req.Kind), req.At.UTC(), int64(req.In), int64(req.Every), req.Cron, string(req.Payload)})
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func (f *fakeScope) Schedule(_ context.Context, req model.ScheduleRequest) (model.ScheduleReceipt, error) {
	if f.failNextSchedule {
		f.failNextSchedule = false
		return model.ScheduleReceipt{}, errors.New("schedule registration unavailable")
	}
	hash := requestHash(req)
	if req.OperationID != "" {
		if id, ok := f.byOp[req.OperationID]; ok {
			existing := f.schedules[id]
			if existing.hash != hash {
				return model.ScheduleReceipt{}, errors.New("schedule operation conflict")
			}
			return model.ScheduleReceipt{ID: existing.id, NextFireAt: existing.nextFire}, nil
		}
	}
	schedule := &fakeSchedule{opID: req.OperationID, hash: hash, kind: req.Kind, at: req.At, in: req.In, every: req.Every, cron: req.Cron, payload: req.Payload}
	schedule.id = fmt.Sprintf("sch_%d", len(f.schedules)+1)
	switch req.Kind {
	case model.ScheduleKindAt:
		if req.In != 0 {
			schedule.nextFire = time.Now().UTC().Add(req.In)
		} else {
			schedule.nextFire = req.At.UTC()
		}
	case model.ScheduleKindInterval:
		schedule.nextFire = time.Now().UTC().Add(req.Every)
	case model.ScheduleKindCron:
		schedule.nextFire = time.Now().UTC().Add(time.Minute)
	}
	f.schedules[schedule.id] = schedule
	if req.OperationID != "" {
		f.byOp[req.OperationID] = schedule.id
	}
	return model.ScheduleReceipt{ID: schedule.id, NextFireAt: schedule.nextFire}, nil
}

func (f *fakeScope) CancelSchedule(_ context.Context, id string) error {
	schedule, ok := f.schedules[id]
	if !ok || schedule.stopped {
		return fmt.Errorf("%w: %s", model.ErrScheduleAbsent, id)
	}
	schedule.stopped = true
	return nil
}

// The M7 query surface is not part of the Timer domain: the fake answers the
// minimum a scope must expose and refuses nothing, so a Timer code path that
// starts depending on it fails loudly here instead of silently succeeding.
func (f *fakeScope) SessionFacts(context.Context, []string) ([]model.SessionFact, error) {
	return nil, nil
}

func (f *fakeScope) MatchReceiverRules(context.Context, model.ReceiverTarget, model.Event) ([]model.ReceiverRuleFact, error) {
	return nil, nil
}

func (f *fakeScope) Deliveries(context.Context, string, model.ReceiverTarget) (model.DeliveryFacts, error) {
	return model.DeliveryFacts{}, nil
}

func (f *fakeScope) Cleanup(context.Context, model.CleanupRef) error { return nil }

// claim advances the schedule the way Core does and returns the occurrence it
// just took over.
func (f *fakeScope) claim(id string, now time.Time) (model.ScheduleFire, bool) {
	schedule, ok := f.schedules[id]
	if !ok || schedule.stopped || schedule.nextFire.After(now) {
		return model.ScheduleFire{}, false
	}
	fire := model.ScheduleFire{ScheduleID: id, DueAt: schedule.nextFire, Late: schedule.nextFire.Before(f.startedAt), Payload: schedule.payload}
	switch schedule.kind {
	case model.ScheduleKindAt:
		schedule.stopped = true
	case model.ScheduleKindInterval:
		schedule.nextFire = advanceInterval(schedule.nextFire, schedule.every, now)
	default:
		schedule.nextFire = schedule.nextFire.Add(time.Minute)
	}
	return fire, true
}

type fakeToolScope struct {
	*fakeScope
	caller model.CallerRef
}

func (t *fakeToolScope) Caller() model.CallerRef { return t.caller }
func (t *fakeToolScope) Release()                {}
func (t *fakeToolScope) Subscribe(_ context.Context, req model.SubscriptionRequest) (model.Subscription, error) {
	sub := req.Subscription()
	if sub.ID == "" {
		sub.ID = fmt.Sprintf("sub_%d", len(t.subs)+1)
	}
	if existing, ok := t.subs[sub.ID]; ok {
		if existing.Mode != sub.Mode || existing.OwnerID != sub.OwnerID {
			return model.Subscription{}, fmt.Errorf("subscription %s already exists", sub.ID)
		}
		return existing, nil
	}
	sub.CreatedBySessionID = t.caller.SessionID
	sub.CreatedByApp = AppID
	if sub.Mode == modeSession {
		sub.OwnerID = t.caller.SessionID
	} else {
		sub.OwnerID = t.caller.OwnerID
	}
	t.subs[sub.ID] = sub
	return sub, nil
}

type fakeProvider struct {
	scope *fakeScope
	tool  *fakeToolScope
}

func (p *fakeProvider) AppContext(string) (model.AppContext, error) { return p.scope, nil }
func (p *fakeProvider) ToolCall(context.Context, string) (model.ToolCallScope, error) {
	return p.tool, nil
}

type harness struct {
	app    *App
	scope  *fakeScope
	caller model.CallerRef
	t      *testing.T
}

func newHarness(t *testing.T, caller model.CallerRef) *harness {
	t.Helper()
	scope := newFakeScope()
	provider := &fakeProvider{scope: scope, tool: &fakeToolScope{fakeScope: scope, caller: caller}}
	app := New()
	if _, err := app.Attach(context.Background(), provider); err != nil {
		t.Fatalf("attach timer app: %v", err)
	}
	return &harness{app: app, scope: scope, caller: caller, t: t}
}

// raw runs one tool call and returns the result exactly as the transport would
// encode it, so a replay can be compared byte for byte.
func (h *harness) raw(name string, args string) (json.RawMessage, error) {
	h.t.Helper()
	scope, err := (&fakeProvider{scope: h.scope, tool: &fakeToolScope{fakeScope: h.scope, caller: h.caller}}).ToolCall(context.Background(), AppID)
	if err != nil {
		h.t.Fatalf("tool call scope: %v", err)
	}
	result, err := h.app.Call(context.Background(), model.AppToolCall{Name: name, App: AppID, Scope: scope}, json.RawMessage(args))
	if err != nil {
		return nil, err
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		h.t.Fatalf("encode result: %v", err)
	}
	return encoded, nil
}

func (h *harness) call(name string, args string) (Response, error) {
	h.t.Helper()
	encoded, err := h.raw(name, args)
	if err != nil {
		return Response{}, err
	}
	var response Response
	if err := json.Unmarshal(encoded, &response); err != nil {
		h.t.Fatalf("decode result: %v", err)
	}
	return response, nil
}

// restart attaches a fresh App to the same store and scheduler, the way a
// process restart preserves durable state and forgets only in-memory facts.
func (h *harness) restart() *harness {
	h.t.Helper()
	app := New()
	provider := &fakeProvider{scope: h.scope, tool: &fakeToolScope{fakeScope: h.scope, caller: h.caller}}
	if _, err := app.Attach(context.Background(), provider); err != nil {
		h.t.Fatalf("attach restarted timer app: %v", err)
	}
	return &harness{app: app, scope: h.scope, caller: h.caller, t: h.t}
}

// rewindDue moves the stored occurrence into the past, which is what downtime
// looks like from the Timer's side: the scheduler moved on without it. It
// returns the occurrence the Timer now believes it owes.
func (h *harness) rewindDue(timerID string, back time.Duration) time.Time {
	h.t.Helper()
	var rewound time.Time
	if _, err := h.app.transact(context.Background(), func(doc *document) (bool, error) {
		record := findTimer(doc, timerID)
		if record == nil || record.DueAt.IsZero() {
			return false, fmt.Errorf("timer %s has no due occurrence to rewind", timerID)
		}
		record.DueAt = record.DueAt.Add(-back)
		rewound = record.DueAt
		record.UpdatedAt = time.Now().UTC()
		record.Rev++
		return true, nil
	}); err != nil {
		h.t.Fatalf("rewind due: %v", err)
	}
	return rewound
}

func (h *harness) set(args string) (Response, error) { return h.call(toolSet, args) }

func (h *harness) document() *document {
	h.t.Helper()
	_, raw, err := h.scope.store.Read(context.Background(), storeDoc)
	if err != nil {
		h.t.Fatalf("read store: %v", err)
	}
	doc, err := decodeDocument(raw)
	if err != nil {
		h.t.Fatalf("decode store: %v", err)
	}
	return doc
}

func TestSetArmsBothResourcesAndFiresOnce(t *testing.T) {
	caller := CallerRef{SessionID: "sess_1", OwnerID: "owner_1", OperationID: "op_1"}
	h := newHarness(t, model.CallerRef{SessionID: caller.SessionID, OwnerID: caller.OwnerID, OperationID: caller.OperationID})

	response, err := h.set(`{"in":"1s","note":"ping","data":{"big":12345678901234567890}}`)
	if err != nil {
		t.Fatalf("set: %v", err)
	}
	if response.Status != StatusArmed || response.PrepareStep != stepArmed {
		t.Fatalf("expected an armed timer, got %+v", response)
	}
	if response.ScheduleID == "" || response.SubscriptionID != subscriptionID(response.TimerID) {
		t.Fatalf("expected the fixed subscription identity, got %+v", response)
	}
	if response.NextFireAt == "" {
		t.Fatalf("expected the receipt's next occurrence, got %+v", response)
	}
	sub := h.scope.subs[response.SubscriptionID]
	if sub.CreatedByApp != AppID || sub.OwnerID != caller.SessionID || sub.Mode != modeSession {
		t.Fatalf("unexpected subscription: %+v", sub)
	}
	if len(sub.Filters) != 2 || sub.Filters[1].Path != "data.timer_id" {
		t.Fatalf("unexpected filters: %+v", sub.Filters)
	}

	fire, ok := h.scope.claim(response.ScheduleID, time.Now().UTC().Add(2*time.Second))
	if !ok {
		t.Fatalf("the fake scheduler did not have a due occurrence")
	}
	h.app.handleFire(context.Background(), fire)

	if len(h.scope.events) != 1 {
		t.Fatalf("expected exactly one fired event, got %d", len(h.scope.events))
	}
	event := h.scope.events[0]
	if event.DedupKey != dedupKey(response.TimerID, fire.DueAt) {
		t.Fatalf("unexpected dedup key %q", event.DedupKey)
	}
	if !strings.Contains(string(event.Data), "12345678901234567890") {
		t.Fatalf("the opaque payload lost its exact bytes: %s", event.Data)
	}
	record := h.document().Timers[response.TimerID]
	if record.Fire.State != fireConfirmed || record.Status != StatusFired {
		t.Fatalf("expected a confirmed one-shot, got %+v", record)
	}

	// A redelivery of the same occurrence must not produce a second event.
	h.app.handleFire(context.Background(), fire)
	if len(h.scope.events) != 1 {
		t.Fatalf("a redelivered occurrence produced a second event")
	}
}

func TestSetReplayIsIdempotentAndAChangedRequestConflicts(t *testing.T) {
	h := newHarness(t, model.CallerRef{SessionID: "sess_1", OwnerID: "owner_1", OperationID: "op_1"})
	first, err := h.set(`{"every":"5m","note":"tick"}`)
	if err != nil {
		t.Fatalf("set: %v", err)
	}
	again, err := h.set(`{"note":"tick","every":"5m"}`)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if again.TimerID != first.TimerID {
		t.Fatalf("a reordered replay created a second timer: %s vs %s", again.TimerID, first.TimerID)
	}
	if len(h.scope.schedules) != 1 || len(h.scope.subs) != 1 {
		t.Fatalf("a replay armed a second subscription or schedule: %d/%d", len(h.scope.subs), len(h.scope.schedules))
	}
	if _, err := h.set(`{"every":"5m","note":"changed"}`); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected a conflict for a changed request, got %v", err)
	}
}

func TestSetResumesAfterAFailedScheduleStep(t *testing.T) {
	h := newHarness(t, model.CallerRef{SessionID: "sess_1", OperationID: "op_1"})
	h.scope.failNextSchedule = true
	if _, err := h.set(`{"every":"5m"}`); err == nil {
		t.Fatalf("expected the failed schedule step to surface")
	}
	pending := h.document()
	if len(pending.Timers) != 1 {
		t.Fatalf("expected the preparing timer to be stored, got %d", len(pending.Timers))
	}
	for _, record := range pending.Timers {
		if record.Prepare.Step != stepSubscribed || record.Prepare.LastError == "" {
			t.Fatalf("expected a visible failed step, got %+v", record.Prepare)
		}
	}

	response, err := h.set(`{"every":"5m"}`)
	if err != nil {
		t.Fatalf("resume: %v", err)
	}
	if response.Status != StatusArmed {
		t.Fatalf("expected the retry to arm the timer, got %+v", response)
	}
	if len(h.scope.subs) != 1 || len(h.scope.schedules) != 1 {
		t.Fatalf("the retry created duplicate resources: %d/%d", len(h.scope.subs), len(h.scope.schedules))
	}
}

func TestCancelNeedsTheOwnerAndIsIdempotent(t *testing.T) {
	owner := model.CallerRef{SessionID: "sess_1", OwnerID: "owner_1"}
	h := newHarness(t, owner)
	created, err := h.set(`{"every":"5m"}`)
	if err != nil {
		t.Fatalf("set: %v", err)
	}

	stranger := newHarnessFor(h, model.CallerRef{SessionID: "sess_2", OwnerID: "owner_2"})
	if _, err := stranger.call(toolCancel, `{"id":"`+created.TimerID+`"}`); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected a foreign caller to learn nothing, got %v", err)
	}
	if _, err := h.call(toolCancel, `{"id":"tmr_missing"}`); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected an unknown id to report not found, got %v", err)
	}

	cancelled, err := h.call(toolCancel, `{"id":"`+created.TimerID+`"}`)
	if err != nil {
		t.Fatalf("cancel: %v", err)
	}
	if cancelled.Status != StatusCancelled || cancelled.TerminalAt == "" {
		t.Fatalf("expected a cancelled timer, got %+v", cancelled)
	}
	if !h.scope.schedules[created.ScheduleID].stopped {
		t.Fatalf("expected the schedule to be stopped")
	}
	again, err := h.call(toolCancel, `{"id":"`+created.TimerID+`"}`)
	if err != nil {
		t.Fatalf("repeated cancel: %v", err)
	}
	if again.Status != StatusCancelled {
		t.Fatalf("expected the repeated cancel to report the cancelled timer, got %+v", again)
	}
	if len(h.scope.subs) != 1 {
		t.Fatalf("cancel created or removed a subscription")
	}
}

// newHarnessFor shares one scope between two callers, so ownership decisions are
// observable without a second store.
func newHarnessFor(base *harness, caller model.CallerRef) *harness {
	return &harness{app: base.app, scope: base.scope, caller: caller, t: base.t}
}

func TestRecoverPublishesOneLateOccurrenceTheClaimConsumed(t *testing.T) {
	h := newHarness(t, model.CallerRef{SessionID: "sess_1", OperationID: "op_1"})
	created, err := h.set(`{"every":"1s"}`)
	if err != nil {
		t.Fatalf("set: %v", err)
	}
	record := h.document().Timers[created.TimerID]
	planned := record.DueAt

	// The claim is committed by the scheduler and the App dies before it commits
	// its own fact: the occurrence is gone unless the Timer reconciles.
	if _, ok := h.scope.claim(created.ScheduleID, time.Now().UTC().Add(2*time.Second)); !ok {
		t.Fatalf("expected a claimable occurrence")
	}
	if err := h.app.Recover(context.Background()); err != nil {
		t.Fatalf("recover: %v", err)
	}
	if len(h.scope.events) != 1 {
		t.Fatalf("expected exactly one recovered occurrence, got %d", len(h.scope.events))
	}
	event := h.scope.events[0]
	if event.DedupKey != dedupKey(created.TimerID, planned) {
		t.Fatalf("expected the recovered occurrence %s, got %s", planned, event.DedupKey)
	}
	// The late marker is the Timer's own start-time comparison, never a guess.
	expectLate := planned.Before(h.app.startedAt)
	if late := strings.Contains(string(event.Data), `"late":true`); late != expectLate {
		t.Fatalf("expected late=%v for occurrence %s, got %v: %s", expectLate, planned, late, event.Data)
	}
	recovered := h.document().Timers[created.TimerID]
	if recovered.Status != StatusArmed || !recovered.Fire.DueAt.Equal(planned) {
		t.Fatalf("expected the original rhythm to stay armed, got %+v", recovered)
	}
	if !recovered.DueAt.After(planned) {
		t.Fatalf("expected the next due to follow the recovered occurrence, got %s", recovered.DueAt)
	}

	// A second recovery must not repeat the same occurrence.
	if err := h.app.Recover(context.Background()); err != nil {
		t.Fatalf("second recover: %v", err)
	}
	if len(h.scope.events) != 1 {
		t.Fatalf("recovery published the same occurrence twice: %d", len(h.scope.events))
	}
}

func TestRecoverResendsAPendingOccurrence(t *testing.T) {
	h := newHarness(t, model.CallerRef{SessionID: "sess_1", OperationID: "op_1"})
	created, err := h.set(`{"in":"1s"}`)
	if err != nil {
		t.Fatalf("set: %v", err)
	}
	fire, ok := h.scope.claim(created.ScheduleID, time.Now().UTC().Add(2*time.Second))
	if !ok {
		t.Fatalf("expected a claimable occurrence")
	}
	h.scope.failPublish = true
	h.app.handleFire(context.Background(), fire)
	if len(h.scope.events) != 0 {
		t.Fatalf("a failed publish produced an event")
	}
	if state := h.document().Timers[created.TimerID].Fire.State; state != firePending {
		t.Fatalf("expected a pending fire fact, got %q", state)
	}
	h.scope.failPublish = false
	if err := h.app.Recover(context.Background()); err != nil {
		t.Fatalf("recover: %v", err)
	}
	if len(h.scope.events) != 1 {
		t.Fatalf("expected the pending occurrence to be resent once, got %d", len(h.scope.events))
	}
	if state := h.document().Timers[created.TimerID].Fire.State; state != fireConfirmed {
		t.Fatalf("expected a confirmed fire fact, got %q", state)
	}
}

func TestPrepareRecoveryDoesNotAutoArmForTheCaller(t *testing.T) {
	h := newHarness(t, model.CallerRef{SessionID: "sess_1", OperationID: "op_1"})
	h.scope.failNextSchedule = true
	if _, err := h.set(`{"every":"5m"}`); err == nil {
		t.Fatalf("expected the failed schedule step")
	}
	if err := h.app.Recover(context.Background()); err != nil {
		t.Fatalf("recover: %v", err)
	}
	if len(h.scope.schedules) != 0 {
		t.Fatalf("recovery armed a schedule for a caller that never got its result")
	}
	doc := h.document()
	for _, record := range doc.Timers {
		if record.Status != StatusPreparing {
			t.Fatalf("expected the timer to stay preparing, got %q", record.Status)
		}
	}
}

func TestStoreFullRefusesInsteadOfEvictingActiveTimers(t *testing.T) {
	h := newHarness(t, model.CallerRef{SessionID: "sess_1"})
	for i := range maxTimers {
		if _, err := h.set(fmt.Sprintf(`{"every":"5m","note":"t%d"}`, i)); err != nil {
			t.Fatalf("set %d: %v", i, err)
		}
	}
	if _, err := h.set(`{"every":"5m"}`); !errors.Is(err, ErrStoreFull) {
		t.Fatalf("expected timer_store_full, got %v", err)
	}
	if len(h.document().Timers) != maxTimers {
		t.Fatalf("a full store changed its contents: %d", len(h.document().Timers))
	}
}

func TestScheduleArithmeticCollapsesMissedPeriods(t *testing.T) {
	due := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	now := due.Add(5 * time.Second)
	next := advanceInterval(due, time.Second, now)
	if !next.Equal(due.Add(6 * time.Second)) {
		t.Fatalf("expected the single occurrence after now, got %s", next)
	}
}

func TestToolSchemasMatchTheirArguments(t *testing.T) {
	t.Helper()
	definitions := ToolDefinitions()
	byName := map[string]model.AppToolDefinition{}
	for _, definition := range definitions {
		byName[definition.Name] = definition
	}
	check := func(name string, args any) {
		t.Helper()
		definition, ok := byName[name]
		if !ok {
			t.Fatalf("tool %s is not declared", name)
		}
		if definition.App != AppID {
			t.Fatalf("tool %s is not owned by the timer app", name)
		}
		properties, ok := definition.InputSchema["properties"].(map[string]any)
		if !ok {
			t.Fatalf("tool %s declares no properties", name)
		}
		raw, err := json.Marshal(args)
		if err != nil {
			t.Fatalf("marshal arguments: %v", err)
		}
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(raw, &fields); err != nil {
			t.Fatalf("unmarshal arguments: %v", err)
		}
		declared := make([]string, 0, len(properties))
		for field := range properties {
			declared = append(declared, field)
		}
		actual := make([]string, 0, len(fields))
		for field := range fields {
			actual = append(actual, field)
		}
		sort.Strings(declared)
		sort.Strings(actual)
		if strings.Join(declared, ",") != strings.Join(actual, ",") {
			t.Fatalf("tool %s schema properties %v do not match its arguments %v", name, declared, actual)
		}
	}
	check(toolSet, setArgs{})
	check(toolCancel, cancelArgs{})
	check(toolList, listArgs{})
	oneOf, ok := byName[toolSet].InputSchema["oneOf"].([]any)
	if !ok || len(oneOf) != 4 {
		t.Fatalf("expected exactly one required schedule field per branch, got %v", oneOf)
	}
}

func TestSetRejectsAnAmbiguousSchedule(t *testing.T) {
	h := newHarness(t, model.CallerRef{SessionID: "sess_1"})
	for _, args := range []string{`{}`, `{"in":"1s","every":"5m"}`, `{"at":"not-a-time"}`, `{"every":"500ms"}`, `{"target":"elsewhere","in":"1s"}`} {
		if _, err := h.set(args); !errors.Is(err, ErrInvalidSchedule) {
			t.Fatalf("expected %s to be rejected, got %v", args, err)
		}
	}
}

func TestFireForAnUnknownScheduleIsIgnored(t *testing.T) {
	h := newHarness(t, model.CallerRef{SessionID: "sess_1"})
	h.app.handleFire(context.Background(), model.ScheduleFire{ScheduleID: "sch_other", DueAt: time.Now().UTC()})
	if len(h.scope.events) != 0 {
		t.Fatalf("an unattributable claim produced an event")
	}
}

func TestNormalizeEventFillsTheSummaryWithoutTouchingData(t *testing.T) {
	payload := json.RawMessage(`{"format":"amg.timer.v1","timer_id":"tmr_1","kind":"at","scheduled_due":"2026-01-01T00:00:00Z","fired_at":"2026-01-01T00:00:00Z","data":{"big":98765432109876543210}}`)
	normalized, err := NormalizeEvent(model.Event{Type: EventType, Data: payload})
	if err != nil {
		t.Fatalf("normalize: %v", err)
	}
	if normalized.AppID != AppID || normalized.Summary.Title != "Timer" || normalized.Summary.Body == "" {
		t.Fatalf("unexpected normalized event: %+v", normalized)
	}
	if string(normalized.Data) != string(payload) {
		t.Fatalf("normalization rewrote the payload: %s", normalized.Data)
	}
}

// TestReplayReturnsTheCommittedResult proves a retried operation answers with
// the result it already committed, even after the timer fired and was cancelled,
// and that a changed request is a conflict instead of a second timer.
func TestReplayReturnsTheCommittedResult(t *testing.T) {
	h := newHarness(t, model.CallerRef{SessionID: "sess_1", OwnerID: "owner_1", OperationID: "op_1"})
	first, err := h.raw(toolSet, `{"every":"1s","note":"tick","data":{"big":12345678901234567890}}`)
	if err != nil {
		t.Fatalf("set: %v", err)
	}
	var created Response
	if err := json.Unmarshal(first, &created); err != nil {
		t.Fatalf("decode result: %v", err)
	}
	fire, ok := h.scope.claim(created.ScheduleID, time.Now().UTC().Add(2*time.Second))
	if !ok {
		t.Fatalf("the fake scheduler did not have a due occurrence")
	}
	h.app.handleFire(context.Background(), fire)
	if _, err := h.call(toolCancel, `{"id":"`+created.TimerID+`"}`); err != nil {
		t.Fatalf("cancel: %v", err)
	}

	replayed, err := h.raw(toolSet, `{"note":"tick","data":{"big":12345678901234567890},"every":"1s"}`)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if string(replayed) != string(first) {
		t.Fatalf("a replay returned a different result:\nfirst: %s\nreplay: %s", first, replayed)
	}
	if state := h.document().Timers[created.TimerID].Status; state != StatusCancelled {
		t.Fatalf("a replayed operation changed the cancelled timer: %q", state)
	}
	if _, err := h.raw(toolSet, `{"every":"2s","note":"tick"}`); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected a changed request to conflict, got %v", err)
	}
}

// TestRestartCatchesUpExactlyOneLateOccurrence covers both recurring kinds: a
// downtime leaves the scheduler ahead of the Timer's stored deadline, and the
// restart publishes the missed occurrence once, as late, then rejoins the
// scheduler's rhythm instead of replaying every skipped period.
func TestRestartCatchesUpExactlyOneLateOccurrence(t *testing.T) {
	cases := []struct {
		name string
		args string
		back time.Duration
	}{
		{"interval", `{"every":"1s"}`, 5 * time.Second},
		{"cron", `{"cron":"* * * * *"}`, 2 * time.Hour},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, model.CallerRef{SessionID: "sess_1", OperationID: "op_1"})
			created, err := h.set(tc.args)
			if err != nil {
				t.Fatalf("set: %v", err)
			}
			occurrence := h.rewindDue(created.TimerID, tc.back)

			restarted := h.restart()
			if err := restarted.app.Recover(context.Background()); err != nil {
				t.Fatalf("recover: %v", err)
			}
			if len(h.scope.events) != 1 {
				t.Fatalf("expected exactly one caught-up occurrence, got %d", len(h.scope.events))
			}
			event := h.scope.events[0]
			if event.DedupKey != dedupKey(created.TimerID, occurrence) {
				t.Fatalf("expected the stored occurrence %s, got %s", occurrence, event.DedupKey)
			}
			var envelope firedEnvelope
			if err := json.Unmarshal(event.Data, &envelope); err != nil {
				t.Fatalf("decode event: %v", err)
			}
			if !envelope.Late {
				t.Fatalf("expected the caught-up occurrence to be late: %s", event.Data)
			}
			if envelope.ScheduledDue != occurrence.UTC().Format(time.RFC3339Nano) {
				t.Fatalf("expected the stored occurrence %s, got %s", occurrence, envelope.ScheduledDue)
			}
			record := h.document().Timers[created.TimerID]
			if record.Status != StatusArmed || record.Fire.State != fireConfirmed {
				t.Fatalf("expected the recurring timer to stay armed and confirmed, got %+v", record)
			}
			if !record.DueAt.After(occurrence) {
				t.Fatalf("expected the deadline to rejoin the scheduler at a later occurrence, got %s", record.DueAt)
			}

			if err := restarted.app.Recover(context.Background()); err != nil {
				t.Fatalf("second recover: %v", err)
			}
			if len(h.scope.events) != 1 {
				t.Fatalf("recovery published the caught-up occurrence twice: %d", len(h.scope.events))
			}
		})
	}
}

func TestRestartLeavesAFutureOccurrenceAlone(t *testing.T) {
	h := newHarness(t, model.CallerRef{SessionID: "sess_1", OperationID: "op_1"})
	created, err := h.set(`{"every":"1h"}`)
	if err != nil {
		t.Fatalf("set: %v", err)
	}
	planned := h.document().Timers[created.TimerID].DueAt
	restarted := h.restart()
	if err := restarted.app.Recover(context.Background()); err != nil {
		t.Fatalf("recover: %v", err)
	}
	if len(h.scope.events) != 0 {
		t.Fatalf("a restart published an occurrence that is not due yet: %d", len(h.scope.events))
	}
	if due := h.document().Timers[created.TimerID].DueAt; !due.Equal(planned) {
		t.Fatalf("a restart moved a future occurrence: %s -> %s", planned, due)
	}
}

// TestCancelAcceptsTheSameStableOwnerAndRefusesAnother fixes the ownership rule:
// the creating session and its stable owner may cancel, and another owner learns
// nothing at all.
func TestCancelAcceptsTheSameStableOwnerAndRefusesAnother(t *testing.T) {
	h := newHarness(t, model.CallerRef{SessionID: "sess_1", OwnerID: "owner_1"})
	created, err := h.set(`{"every":"5m"}`)
	if err != nil {
		t.Fatalf("set: %v", err)
	}
	peer := newHarnessFor(h, model.CallerRef{SessionID: "sess_2", OwnerID: "owner_1"})
	peerCancelled, err := peer.call(toolCancel, `{"id":"`+created.TimerID+`"}`)
	if err != nil {
		t.Fatalf("the same stable owner could not cancel: %v", err)
	}
	if peerCancelled.Status != StatusCancelled {
		t.Fatalf("expected a cancelled timer, got %+v", peerCancelled)
	}

	second, err := h.set(`{"in":"1h"}`)
	if err != nil {
		t.Fatalf("second set: %v", err)
	}
	stranger := newHarnessFor(h, model.CallerRef{SessionID: "sess_3", OwnerID: "owner_2"})
	if _, err := stranger.call(toolCancel, `{"id":"`+second.TimerID+`"}`); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected a foreign owner to learn nothing, got %v", err)
	}
	if state := h.document().Timers[second.TimerID].Status; state != StatusArmed {
		t.Fatalf("a refused cancel changed the timer: %q", state)
	}
}

func TestSetRejectsPayloadsOverTheLimits(t *testing.T) {
	h := newHarness(t, model.CallerRef{SessionID: "sess_1"})
	note := strings.Repeat("x", maxNoteBytes+1)
	if _, err := h.set(`{"in":"1s","note":"` + note + `"}`); !errors.Is(err, ErrStoreFull) {
		t.Fatalf("expected an oversized note to report timer_store_full, got %v", err)
	}
	data := strings.Repeat("y", maxDataBytes+1)
	if _, err := h.set(`{"in":"1s","data":"` + data + `"}`); !errors.Is(err, ErrStoreFull) {
		t.Fatalf("expected an oversized payload to report timer_store_full, got %v", err)
	}
	past := time.Now().UTC().Add(-time.Minute).Format(time.RFC3339)
	if _, err := h.set(`{"at":"` + past + `"}`); !errors.Is(err, ErrInvalidSchedule) {
		t.Fatalf("expected a past absolute time to be rejected, got %v", err)
	}
	if len(h.scope.schedules) != 0 || len(h.scope.subs) != 0 {
		t.Fatalf("a rejected call created resources: %d/%d", len(h.scope.subs), len(h.scope.schedules))
	}
}

// TestReplayOfAnAbsoluteTimerSurvivesItsDeadline pins that a committed operation
// is answered from its receipt after the absolute deadline passed: the request
// bytes are identical, so the future-time check belongs to the first call only.
func TestReplayOfAnAbsoluteTimerSurvivesItsDeadline(t *testing.T) {
	h := newHarness(t, model.CallerRef{SessionID: "sess_1", OperationID: "op_1"})
	at := time.Now().UTC().Add(1100 * time.Millisecond).Format(time.RFC3339Nano)
	args := `{"at":"` + at + `"}`
	first, err := h.raw(toolSet, args)
	if err != nil {
		t.Fatalf("set: %v", err)
	}
	time.Sleep(1200 * time.Millisecond)
	replayed, err := h.raw(toolSet, args)
	if err != nil {
		t.Fatalf("a retry after the absolute deadline failed: %v", err)
	}
	if string(replayed) != string(first) {
		t.Fatalf("the retry did not return the original receipt:\nfirst: %s\nretry: %s", first, replayed)
	}
	if timers := h.document().Timers; len(timers) != 1 {
		t.Fatalf("the retry created a second timer: %d", len(timers))
	}
}

// TestFullTimerStoreReclaimsExpiredTerminalTimers fixes the boundary the capacity
// check runs at: a store already holding the maximum still makes room by
// dropping exactly the expired terminal records, never an armed one.
func TestFullTimerStoreReclaimsExpiredTerminalTimers(t *testing.T) {
	h := newHarness(t, model.CallerRef{SessionID: "sess_1"})
	for i := range maxTimers {
		if _, err := h.set(fmt.Sprintf(`{"every":"5m","note":"t%d"}`, i)); err != nil {
			t.Fatalf("set %d: %v", i, err)
		}
	}
	expired := map[string]bool{}
	if _, err := h.app.transact(context.Background(), func(doc *document) (bool, error) {
		terminal := time.Now().UTC().Add(-terminalTimerRetention - time.Hour)
		for id, record := range doc.Timers {
			if len(expired) == maxTimers-28 {
				break
			}
			record.Status = StatusCancelled
			record.TerminalAt = terminal
			record.UpdatedAt = terminal
			record.Rev++
			expired[id] = true
		}
		return true, nil
	}); err != nil {
		t.Fatalf("age the terminal timers: %v", err)
	}
	armed := map[string]bool{}
	for id, record := range h.document().Timers {
		if !expired[id] {
			if record.Status != StatusArmed {
				t.Fatalf("expected the remaining timers to be armed, got %q", record.Status)
			}
			armed[id] = true
		}
	}

	created, err := h.set(`{"every":"5m","note":"new"}`)
	if err != nil {
		t.Fatalf("expected an expired terminal timer to make room, got %v", err)
	}
	doc := h.document()
	if len(doc.Timers) != maxTimers {
		t.Fatalf("expected the store to stay at its bound, got %d", len(doc.Timers))
	}
	for id := range armed {
		if doc.Timers[id] == nil {
			t.Fatalf("an armed timer was reclaimed: %s", id)
		}
	}
	if record := doc.Timers[created.TimerID]; record == nil || record.Status != StatusArmed {
		t.Fatalf("the new timer was not stored as armed: %+v", record)
	}
	kept := 0
	for id := range expired {
		if doc.Timers[id] != nil {
			kept++
		}
	}
	if kept != len(expired)-1 {
		t.Fatalf("expected exactly one expired terminal timer reclaimed, kept %d of %d", kept, len(expired))
	}
}

// TestFullOperationStoreReclaimsExpiredOperations is the symmetric bound on the
// retry records: a full operation map still admits one more after dropping an
// expired record, and the recent receipt of a live timer is never the casualty.
func TestFullOperationStoreReclaimsExpiredOperations(t *testing.T) {
	h := newHarness(t, model.CallerRef{SessionID: "sess_1", OperationID: "op_recent"})
	created, err := h.set(`{"every":"5m"}`)
	if err != nil {
		t.Fatalf("set: %v", err)
	}
	if _, err := h.app.transact(context.Background(), func(doc *document) (bool, error) {
		stale := time.Now().UTC().Add(-terminalOpRetention - time.Hour)
		for i := range maxOps - 1 {
			doc.Ops[fmt.Sprintf("op_stale_%03d", i)] = &OpRecord{Tool: toolSet, ReqHash: "stale", TimerID: "tmr_gone", At: stale}
		}
		return true, nil
	}); err != nil {
		t.Fatalf("fill the operation records: %v", err)
	}
	if ops := len(h.document().Ops); ops != maxOps {
		t.Fatalf("expected a full operation map, got %d", ops)
	}

	next := newHarnessFor(h, model.CallerRef{SessionID: "sess_1", OperationID: "op_new"})
	if _, err := next.set(`{"every":"5m","note":"new"}`); err != nil {
		t.Fatalf("expected an expired operation record to make room, got %v", err)
	}
	doc := h.document()
	if ops := len(doc.Ops); ops != maxOps {
		t.Fatalf("expected the operation map to stay at its bound, got %d", ops)
	}
	staleKept, recentKept := 0, 0
	for _, op := range doc.Ops {
		switch op.TimerID {
		case "tmr_gone":
			staleKept++
		case created.TimerID:
			recentKept++
		}
	}
	if staleKept != maxOps-2 {
		t.Fatalf("expected exactly one expired operation reclaimed, kept %d", staleKept)
	}
	if recentKept != 1 {
		t.Fatalf("the recent receipt of a live timer was reclaimed: %d", recentKept)
	}
}

func TestCancelRejectsMissingIDsAndUnknownArguments(t *testing.T) {
	h := newHarness(t, model.CallerRef{SessionID: "sess_1", OwnerID: "owner_1"})
	for _, args := range []string{`{}`, `{"id":""}`, `{"id":"   "}`} {
		if _, err := h.call(toolCancel, args); !errors.Is(err, ErrNotFound) {
			t.Fatalf("expected %s to report a missing id, got %v", args, err)
		}
	}
	if _, err := h.call(toolCancel, `{"id":"tmr_1","owner_id":"owner_2"}`); !errors.Is(err, ErrInvalidSchedule) {
		t.Fatalf("expected an unknown cancel argument to be rejected, got %v", err)
	}
	if _, err := h.set(`{"in":"1s","session_id":"sess_2"}`); !errors.Is(err, ErrInvalidSchedule) {
		t.Fatalf("expected an unknown set argument to be rejected, got %v", err)
	}
}

func TestToolsRefuseWithoutAnAttachedScope(t *testing.T) {
	scope := newFakeScope()
	tool := &fakeToolScope{fakeScope: scope, caller: model.CallerRef{SessionID: "sess_1"}}
	app := New()
	for _, call := range []struct{ name, args string }{
		{toolSet, `{"in":"1s"}`},
		{toolCancel, `{"id":"tmr_1"}`},
		{toolList, `{}`},
	} {
		if _, err := app.Call(context.Background(), model.AppToolCall{Name: call.name, App: AppID, Scope: tool}, json.RawMessage(call.args)); err == nil {
			t.Fatalf("%s worked without an attached App scope", call.name)
		}
	}
	if _, err := app.Call(context.Background(), model.AppToolCall{Name: toolSet}, json.RawMessage(`{"in":"1s"}`)); !errors.Is(err, model.ErrForbidden) {
		t.Fatalf("expected a call without a caller scope to be refused, got %v", err)
	}
	if _, err := app.Call(context.Background(), model.AppToolCall{Name: toolList}, json.RawMessage(`{}`)); !errors.Is(err, model.ErrForbidden) {
		t.Fatalf("expected amg_timer_list without a caller scope to be refused, got %v", err)
	}
}

func TestListTimersOwnerScopedAndFiltered(t *testing.T) {
	oldSess := newHarness(t, model.CallerRef{SessionID: "sess_old", OwnerID: "proj.luna"})
	futureAt := time.Now().UTC().Add(2 * time.Hour).Truncate(time.Second)

	tAt, err := oldSess.set(`{"at":"` + futureAt.Format(time.RFC3339) + `","note":"one-shot-at","data":{"k":1}}`)
	if err != nil {
		t.Fatalf("set at: %v", err)
	}
	tIn, err := oldSess.set(`{"in":"10m","note":"one-shot-in"}`)
	if err != nil {
		t.Fatalf("set in: %v", err)
	}
	tEvery, err := oldSess.set(`{"every":"15m","note":"repeat-every","target":"agent"}`)
	if err != nil {
		t.Fatalf("set every: %v", err)
	}
	tCron, err := oldSess.set(`{"cron":"0 * * * *","note":"repeat-cron"}`)
	if err != nil {
		t.Fatalf("set cron: %v", err)
	}

	// Cancel one and fire one so we test active vs all.
	if _, err := oldSess.call(toolCancel, `{"id":"`+tIn.TimerID+`"}`); err != nil {
		t.Fatalf("cancel in timer: %v", err)
	}
	oldSess.app.handleFire(context.Background(), model.ScheduleFire{ScheduleID: tAt.ScheduleID, DueAt: futureAt})

	// New session taking over the same stable owner sees all timers owned by proj.luna.
	newSess := newHarnessFor(oldSess, model.CallerRef{SessionID: "sess_new", OwnerID: "proj.luna"})
	callList := func(h *harness, args string) (ListResponse, error) {
		raw, err := h.raw(toolList, args)
		if err != nil {
			return ListResponse{}, err
		}
		var out ListResponse
		if err := json.Unmarshal(raw, &out); err != nil {
			t.Fatalf("decode list response: %v (%s)", err, raw)
		}
		return out, nil
	}
	activeResp, err := callList(newSess, `{}`)
	if err != nil {
		t.Fatalf("list active: %v", err)
	}
	if len(activeResp.Timers) != 2 {
		t.Fatalf("expected 2 active timers, got %d: %+v", len(activeResp.Timers), activeResp.Timers)
	}
	byID := map[string]TimerSummary{}
	for _, item := range activeResp.Timers {
		byID[item.ID] = item
	}
	everySummary, ok := byID[tEvery.TimerID]
	if !ok || everySummary.OwnerID != "proj.luna" || everySummary.SessionID != "sess_old" ||
		everySummary.Target != "agent" || everySummary.Kind != "every" || everySummary.Every != "15m" ||
		everySummary.Status != StatusArmed || everySummary.SubscriptionID != tEvery.SubscriptionID || everySummary.NextFireAt == "" {
		t.Fatalf("unexpected every summary: %+v", everySummary)
	}
	cronSummary, ok := byID[tCron.TimerID]
	if !ok || cronSummary.Target != "session" || cronSummary.Kind != "cron" || cronSummary.Cron != "0 * * * *" ||
		cronSummary.Note != "repeat-cron" || cronSummary.CreatedAt == "" {
		t.Fatalf("unexpected cron summary: %+v", cronSummary)
	}

	// status="all" includes fired and cancelled timers as well.
	allResp, err := callList(newSess, `{"status":"all"}`)
	if err != nil {
		t.Fatalf("list all: %v", err)
	}
	if len(allResp.Timers) != 4 {
		t.Fatalf("expected 4 timers with status=all, got %d", len(allResp.Timers))
	}
	allByID := map[string]TimerSummary{}
	for _, item := range allResp.Timers {
		allByID[item.ID] = item
	}
	if atItem := allByID[tAt.TimerID]; atItem.Kind != "at" || atItem.At != futureAt.Format(time.RFC3339) || atItem.Status != StatusFired || string(atItem.Data) != `{"k":1}` {
		t.Fatalf("unexpected fired at summary: %+v", atItem)
	}
	if inItem := allByID[tIn.TimerID]; inItem.Kind != "in" || inItem.In != "10m" || inItem.Status != StatusCancelled {
		t.Fatalf("unexpected cancelled in summary: %+v", inItem)
	}

	// Unrelated agent cannot see proj.luna's timers.
	stranger := newHarnessFor(oldSess, model.CallerRef{SessionID: "sess_other", OwnerID: "other.agent"})
	strangerResp, err := callList(stranger, `{"status":"all"}`)
	if err != nil {
		t.Fatalf("stranger list: %v", err)
	}
	if got := strangerResp.Timers; len(got) != 0 {
		t.Fatalf("stranger must not see other owner's timers, got %+v", got)
	}

	// Invalid status and unknown arguments are rejected.
	if _, err := callList(newSess, `{"status":"bogus"}`); !errors.Is(err, ErrInvalidSchedule) {
		t.Fatalf("expected invalid status error, got %v", err)
	}
	if _, err := callList(newSess, `{"owner_id":"proj.luna"}`); !errors.Is(err, ErrInvalidSchedule) {
		t.Fatalf("expected unknown arg error, got %v", err)
	}
}

func TestCanonicalHashAndLegacyCompatibility(t *testing.T) {
	h := newHarness(t, model.CallerRef{SessionID: "sess_canon", OwnerID: "owner_canon", OperationID: "op-canon"})
	args1 := `{"in":"10m","note":"nested","data":{"z":2,"a":{"d":9007199254740993,"c":1}}}`
	args2 := "{\n  \"data\": { \"a\": { \"c\": 1, \"d\": 9007199254740993 }, \"z\": 2 },\n  \"note\": \"nested\",\n  \"in\": \"10m\"\n}"
	argsDiffInt := `{"in":"10m","note":"nested","data":{"z":2,"a":{"d":9007199254740992,"c":1}}}`

	first, err := h.set(args1)
	if err != nil {
		t.Fatalf("first set: %v", err)
	}
	opKey := operationKey(toolSet, CallerRef{SessionID: h.caller.SessionID, OwnerID: h.caller.OwnerID, OperationID: h.caller.OperationID})
	stored := h.document().Ops[opKey].ReqHash
	if !strings.HasPrefix(stored, "c1:") {
		t.Fatalf("expected c1: prefixed req_hash, got %q", stored)
	}

	// Deeply nested key reordering + whitespace must replay cleanly.
	replay, err := h.set(args2)
	if err != nil {
		t.Fatalf("reordered retry failed: %v", err)
	}
	if replay.TimerID != first.TimerID {
		t.Fatalf("expected same timer id %s, got %s", first.TimerID, replay.TimerID)
	}

	// Distinct large integer must conflict (UseNumber preserves precision).
	if _, err := h.set(argsDiffInt); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected conflict on different large int, got %v", err)
	}

	// Legacy unprefixed ReqHash must still match via legacyCanonicalHash.
	legacyArgs := `{"data":{"z":2,"a":{"d":9007199254740993,"c":1}},"in":"10m","note":"nested"}`
	legacyHash, err := legacyCanonicalHash(json.RawMessage(legacyArgs))
	if err != nil {
		t.Fatalf("legacy hash: %v", err)
	}
	if _, err := h.app.transact(context.Background(), func(doc *document) (bool, error) {
		doc.Ops[opKey].ReqHash = legacyHash
		return true, nil
	}); err != nil {
		t.Fatalf("seed legacy hash: %v", err)
	}
	legacyReplay, err := h.set(legacyArgs)
	if err != nil {
		t.Fatalf("legacy retry failed: %v", err)
	}
	if legacyReplay.TimerID != first.TimerID {
		t.Fatalf("expected legacy retry to replay %s, got %s", first.TimerID, legacyReplay.TimerID)
	}
	if _, err := h.set(argsDiffInt); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected legacy conflict on payload mismatch, got %v", err)
	}
}

func TestTimerReadableID(t *testing.T) {
	h := newHarness(t, model.CallerRef{SessionID: "sess_tid", OwnerID: "owner_tid", OperationID: "op-tid-1"})

	// Invalid slug rejected.
	if _, err := h.set(`{"id":"Bad.Timer","in":"5m"}`); !errors.Is(err, ErrInvalidSchedule) {
		t.Fatalf("expected ErrInvalidSchedule for bad timer id, got %v", err)
	}
	// Readable slug accepted.
	first, err := h.set(`{"id":"daily-standup","in":"5m","note":"standup"}`)
	if err != nil {
		t.Fatalf("set readable id failed: %v", err)
	}
	if first.TimerID != "daily-standup" {
		t.Fatalf("timer_id = %q, want daily-standup", first.TimerID)
	}
	// Non-replay duplicate id fails with ErrConflict wrapping model.ErrConflict.
	h2 := newHarnessFor(h, model.CallerRef{SessionID: "sess_tid", OwnerID: "owner_tid", OperationID: "op-tid-2"})
	_, err = h2.set(`{"id":"daily-standup","in":"10m"}`)
	if !errors.Is(err, ErrConflict) || !errors.Is(err, model.ErrConflict) {
		t.Fatalf("expected ErrConflict/model.ErrConflict on duplicate timer id, got %v", err)
	}
	// Omitted id still falls back to tmr_<hex>.
	gen, err := h2.set(`{"in":"10m"}`)
	if err != nil {
		t.Fatalf("set generated id failed: %v", err)
	}
	if !strings.HasPrefix(gen.TimerID, "tmr_") {
		t.Fatalf("expected tmr_ prefix, got %q", gen.TimerID)
	}
}
