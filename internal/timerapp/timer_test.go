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

	"github.com/arcadia/amg/internal/model"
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

func (h *harness) call(name string, args string) (Response, error) {
	h.t.Helper()
	scope, err := (&fakeProvider{scope: h.scope, tool: &fakeToolScope{fakeScope: h.scope, caller: h.caller}}).ToolCall(context.Background(), AppID)
	if err != nil {
		h.t.Fatalf("tool call scope: %v", err)
	}
	result, err := h.app.Call(context.Background(), model.AppToolCall{Name: name, App: AppID, Scope: scope}, json.RawMessage(args))
	if err != nil {
		return Response{}, err
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		h.t.Fatalf("encode result: %v", err)
	}
	var response Response
	if err := json.Unmarshal(encoded, &response); err != nil {
		h.t.Fatalf("decode result: %v", err)
	}
	return response, nil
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
