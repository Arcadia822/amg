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

func taskCatalog() *stubCatalog {
	return &stubCatalog{apps: []model.App{{
		ID:              "task",
		Name:            "Task",
		Enabled:         true,
		RetainedHistory: true,
		Delivery: model.AppDelivery{
			Modes:         []string{model.SubscriptionModeInSession, model.SubscriptionModeNewSession},
			DefaultMode:   model.SubscriptionModeInSession,
			DefaultNotify: false,
		},
	}}}
}

func taskDraftEvent() model.Event {
	return model.Event{
		AppID:      "task",
		Type:       "task.assigned",
		OccurredAt: time.Now().UTC(),
		Data:       json.RawMessage(`{"task_id":"tsk_1","assignee":"agent:codex"}`),
	}
}

func typeCondition(eventType string) model.Condition {
	value, _ := json.Marshal(eventType)
	return model.Condition{Path: "type", Op: "eq", Value: value}
}

// TestCtxMatchReceiverRulesScopesToNamedTarget verifies admission queries only
// ever see the named target's own enabled rules: another receiver's rule never
// widens an admission, and two matching rules are visible as an ambiguity.
func TestCtxMatchReceiverRulesScopesToNamedTarget(t *testing.T) {
	svc := newTestService(t, Options{Catalog: taskCatalog()})
	ctx := context.Background()

	for _, id := range []string{"sess_a", "sess_b"} {
		if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: id, Title: id}); err != nil {
			t.Fatalf("failed to register %s: %v", id, err)
		}
	}
	subscribeInSession(t, svc, "sess_a", model.Subscription{ID: "sub_a1", App: "task", Filters: []model.Condition{typeCondition("task.assigned")}})
	subscribeInSession(t, svc, "sess_b", model.Subscription{ID: "sub_b1", App: "task", Filters: []model.Condition{typeCondition("task.assigned")}})

	// A rule that pins another event type does not match this draft: the query
	// evaluates conditions, it does not assume every rule of the target applies.
	subscribeInSession(t, svc, "sess_a", model.Subscription{ID: "sub_a_other", App: "task", Filters: []model.Condition{typeCondition("task.completed")}})

	callCtx := model.WithAccessContext(ctx, model.AccessContext{SessionID: "sess_a"})
	scope, err := svc.ToolCall(callCtx, "task")
	if err != nil {
		t.Fatalf("failed to bind a tool call scope: %v", err)
	}
	defer scope.Release()

	facts, err := scope.MatchReceiverRules(ctx, model.ReceiverTarget{Kind: "session", ID: "sess_a"}, taskDraftEvent())
	if err != nil {
		t.Fatalf("MatchReceiverRules failed: %v", err)
	}
	if len(facts) != 1 || facts[0].SubscriptionID != "sub_a1" || facts[0].OwnerID != "sess_a" {
		t.Fatalf("expected only sess_a's own rule, got %+v", facts)
	}
	if facts[0].Mode != model.SubscriptionModeInSession || !facts[0].Enabled {
		t.Fatalf("unexpected rule facts: %+v", facts[0])
	}

	// Another receiver's rule must not be visible for this target.
	other, err := scope.MatchReceiverRules(ctx, model.ReceiverTarget{Kind: "session", ID: "sess_b"}, taskDraftEvent())
	if err != nil {
		t.Fatalf("MatchReceiverRules failed: %v", err)
	}
	if len(other) != 1 || other[0].SubscriptionID != "sub_b1" {
		t.Fatalf("expected sess_b's own rule, got %+v", other)
	}

	// An agent target with no rule of its own is simply unsubscribed.
	none, err := scope.MatchReceiverRules(ctx, model.ReceiverTarget{Kind: "agent", ID: "codex"}, taskDraftEvent())
	if err != nil {
		t.Fatalf("MatchReceiverRules failed: %v", err)
	}
	if len(none) != 0 {
		t.Fatalf("expected no rule for an unsubscribed agent, got %+v", none)
	}

	// Two matching rules for one target are reported as two facts: the caller
	// must refuse the ambiguity rather than resolve it by first acceptance.
	subscribeInSession(t, svc, "sess_a", model.Subscription{ID: "sub_a2", App: "task", Filters: []model.Condition{typeCondition("task.assigned")}})
	ambiguous, err := scope.MatchReceiverRules(ctx, model.ReceiverTarget{Kind: "session", ID: "sess_a"}, taskDraftEvent())
	if err != nil {
		t.Fatalf("MatchReceiverRules failed: %v", err)
	}
	if len(ambiguous) != 2 {
		t.Fatalf("expected two matching rules, got %+v", ambiguous)
	}

	// An unknown target kind is refused instead of guessed.
	if _, err := scope.MatchReceiverRules(ctx, model.ReceiverTarget{Kind: "channel", ID: "x"}, taskDraftEvent()); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected ErrInvalid for an unknown target kind, got %v", err)
	}
}

// TestCtxDeliveriesReportsAdmittedEventAndLaunches verifies the delivery fact
// query: an admitted targeted Event with its real launches for an agent target,
// and the plain receive fact for the session the assignment was addressed to.
// A Task Event reaches these facts only through the targeted surface: a raw Task
// publication is refused before it can become an Event.
func TestCtxDeliveriesReportsAdmittedEventAndLaunches(t *testing.T) {
	f := newAssignmentFixture(t)
	f.publish(t, "op-deliveries-1", f.event)
	ctx := context.Background()

	callCtx := model.WithAccessContext(ctx, model.AccessContext{SessionID: f.parent.ID})
	scope, err := f.svc.ToolCall(callCtx, "task")
	if err != nil {
		t.Fatalf("failed to bind a tool call scope: %v", err)
	}
	defer scope.Release()

	facts, err := scope.Deliveries(ctx, f.event.DedupKey, model.ReceiverTarget{Kind: "agent", ID: "agent_codex"})
	if err != nil {
		t.Fatalf("Deliveries failed: %v", err)
	}
	if !facts.Admitted || facts.EventID != f.event.ID {
		t.Fatalf("expected the admitted event fact, got %+v", facts)
	}
	if len(facts.Launches) != 1 {
		t.Fatalf("expected exactly one launch, got %+v", facts.Launches)
	}
	launch := facts.Launches[0]
	if launch.TriggerID == "" || launch.SubscriptionID != "sub_codex_tasks" || launch.Status == "" {
		t.Fatalf("unexpected launch fact: %+v", launch)
	}
	if launch.SessionID != "" {
		t.Fatalf("the launched session has not registered yet, got %q", launch.SessionID)
	}

	sessionFacts, err := scope.Deliveries(ctx, f.event.DedupKey, model.ReceiverTarget{Kind: "session", ID: f.parent.ID})
	if err != nil {
		t.Fatalf("Deliveries failed: %v", err)
	}
	if len(sessionFacts.Launches) != 1 || sessionFacts.Launches[0].SessionID != f.parent.ID {
		t.Fatalf("an in-session delivery reports its receive fact: %+v", sessionFacts.Launches)
	}
	if sessionFacts.Launches[0].TriggerID != "" {
		t.Fatalf("an in-session delivery has no trigger: %+v", sessionFacts.Launches[0])
	}

	// An unrelated session recorded no receive fact, so the query reports none.
	otherFacts, err := scope.Deliveries(ctx, f.event.DedupKey, model.ReceiverTarget{Kind: "session", ID: "sess_other"})
	if err != nil {
		t.Fatalf("Deliveries failed: %v", err)
	}
	if len(otherFacts.Launches) != 0 {
		t.Fatalf("a session outside the audience has no receive fact: %+v", otherFacts.Launches)
	}

	// An unknown dedup key is simply unadmitted: the query never invents one.
	missing, err := scope.Deliveries(ctx, "eff_never", model.ReceiverTarget{Kind: "agent", ID: "agent_codex"})
	if err != nil {
		t.Fatalf("Deliveries failed: %v", err)
	}
	if missing.Admitted {
		t.Fatalf("an unknown dedup key must not report admission: %+v", missing)
	}
}

// TestCtxCleanupRefIsBoundToAppStepAndResource verifies the scoped cleanup
// credential: it cancels exactly the resource the App created for that step,
// stays idempotent, and never authorizes another App, step or a foreign row.
func TestCtxCleanupRefIsBoundToAppStepAndResource(t *testing.T) {
	svc := newTestService(t, Options{Catalog: taskCatalog()})
	ctx := context.Background()

	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_caller", Title: "Caller"}); err != nil {
		t.Fatalf("failed to register the caller: %v", err)
	}
	callCtx := model.WithAccessContext(ctx, model.AccessContext{SessionID: "sess_caller"})
	scope, err := svc.ToolCall(callCtx, "task")
	if err != nil {
		t.Fatalf("failed to bind a tool call scope: %v", err)
	}
	defer scope.Release()

	notify := true
	sub, err := scope.Subscribe(ctx, model.SubscriptionRequest{
		ID:           "task.rcpt.tsk_1",
		Mode:         model.SubscriptionModeInSession,
		App:          "task",
		Filters:      []model.Condition{typeCondition("task.completed")},
		EnableNotify: &notify,
	})
	if err != nil {
		t.Fatalf("failed to create the receipt subscription: %v", err)
	}
	if sub.CleanupRef == "" {
		t.Fatalf("a subscription created through the ctx scope must carry a cleanup ref")
	}
	if sub.CreatedByApp != "task" || sub.OwnerID != "sess_caller" {
		t.Fatalf("unexpected subscription binding: %+v", sub)
	}

	if err := scope.Cleanup(ctx, sub.CleanupRef); err != nil {
		t.Fatalf("Cleanup failed: %v", err)
	}
	if status := subscriptionStatus(t, svc, "sess_caller", sub.ID); status != model.SubscriptionStatusCancelled {
		t.Fatalf("cleanup must terminate the subscription, got status %q", status)
	}
	if err := scope.Cleanup(ctx, sub.CleanupRef); err != nil {
		t.Fatalf("cleanup must be idempotent, got %v", err)
	}
	// A terminal rule no longer admits anything: the same fact that ends delivery in
	// Core's own matching pass must end it for the App's admission query, or the App
	// would dispatch an effect Core then silently drops.
	completedDraft := model.Event{AppID: "task", Type: "task.completed", OccurredAt: time.Now().UTC(), Data: json.RawMessage(`{"task_id":"tsk_1"}`)}
	if facts, err := scope.MatchReceiverRules(ctx, model.ReceiverTarget{Kind: "session", ID: "sess_caller"}, completedDraft); err != nil {
		t.Fatalf("MatchReceiverRules failed: %v", err)
	} else if len(facts) != 0 {
		t.Fatalf("a cancelled rule must not match, got %+v", facts)
	}

	// A ref minted for another App is refused before anything is touched.
	foreign := mintCleanupRef("other", cleanupKindSubscription, "task.rcpt.tsk_1", "sess_caller", sub.ID)
	if err := scope.Cleanup(ctx, foreign); !errors.Is(err, ErrForbidden) {
		t.Fatalf("expected ErrForbidden for another App's ref, got %v", err)
	}

	// A subscription this App did not create through its scope cannot be claimed
	// even with a well-formed ref naming it.
	foreignSub := subscribeInSession(t, svc, "sess_caller", model.Subscription{ID: "sub_foreign", App: "task", Filters: []model.Condition{typeCondition("task.completed")}})
	claim := mintCleanupRef("task", cleanupKindSubscription, "sub_foreign", "sess_caller", foreignSub.ID)
	if err := scope.Cleanup(ctx, claim); !errors.Is(err, ErrForbidden) {
		t.Fatalf("expected ErrForbidden for a subscription created outside the App scope, got %v", err)
	}
	if status := subscriptionStatus(t, svc, "sess_caller", foreignSub.ID); status != model.SubscriptionStatusActive {
		t.Fatalf("a refused claim must leave the subscription active, got status %q", status)
	}

	// Schedules get the same treatment through the background scope.
	bg, err := svc.AppContext("task")
	if err != nil {
		t.Fatalf("failed to bind the background scope: %v", err)
	}
	receipt, err := bg.Schedule(ctx, model.ScheduleRequest{Kind: model.ScheduleKindAt, At: time.Now().UTC().Add(time.Hour), OperationID: "task.dl.tsk_1"})
	if err != nil {
		t.Fatalf("Schedule failed: %v", err)
	}
	if receipt.ID == "" || receipt.CleanupRef == "" {
		t.Fatalf("a schedule must return its id and cleanup ref: %+v", receipt)
	}
	if err := bg.Cleanup(ctx, receipt.CleanupRef); err != nil {
		t.Fatalf("schedule cleanup failed: %v", err)
	}
	if err := bg.Cleanup(ctx, receipt.CleanupRef); err != nil {
		t.Fatalf("schedule cleanup must be idempotent, got %v", err)
	}

	// A released tool scope refuses the M7 methods.
	released, err := svc.ToolCall(callCtx, "task")
	if err != nil {
		t.Fatalf("failed to bind a second scope: %v", err)
	}
	released.Release()
	if _, err := released.Schedule(ctx, model.ScheduleRequest{Kind: model.ScheduleKindAt, At: time.Now().UTC().Add(time.Hour)}); !errors.Is(err, ErrToolCallEnded) {
		t.Fatalf("a released scope must refuse scheduling, got %v", err)
	}
	if _, err := released.Deliveries(ctx, "eff", model.ReceiverTarget{Kind: "agent", ID: "a"}); !errors.Is(err, ErrToolCallEnded) {
		t.Fatalf("a released scope must refuse delivery queries, got %v", err)
	}
}

// TestCtxScheduleReplayIsOwnerScoped verifies the shared scheduler identity
// through the ctx surface: one App replays its own registration, and another
// App's identical request is its own separate schedule.
func TestCtxScheduleReplayIsOwnerScoped(t *testing.T) {
	svc := newTestService(t, Options{Catalog: taskCatalog()})
	ctx := context.Background()
	at := time.Now().UTC().Add(time.Hour).Truncate(time.Second)

	task, err := svc.AppContext("task")
	if err != nil {
		t.Fatalf("failed to bind the task scope: %v", err)
	}
	first, err := task.Schedule(ctx, model.ScheduleRequest{Kind: model.ScheduleKindAt, At: at, OperationID: "task.dl.tsk_1"})
	if err != nil {
		t.Fatalf("Schedule failed: %v", err)
	}
	replay, err := task.Schedule(ctx, model.ScheduleRequest{Kind: model.ScheduleKindAt, At: at, OperationID: "task.dl.tsk_1"})
	if err != nil {
		t.Fatalf("a replay must recover the original registration, got %v", err)
	}
	if replay.ID != first.ID {
		t.Fatalf("expected the original schedule id, got %s and %s", first.ID, replay.ID)
	}
	if _, err := task.Schedule(ctx, model.ScheduleRequest{Kind: model.ScheduleKindAt, At: at.Add(time.Minute), OperationID: "task.dl.tsk_1"}); !errors.Is(err, ErrScheduleConflict) {
		t.Fatalf("expected ErrScheduleConflict for a changed request, got %v", err)
	}

	other, err := svc.AppContext("timer")
	if err != nil {
		t.Fatalf("failed to bind the second App scope: %v", err)
	}
	otherReceipt, err := other.Schedule(ctx, model.ScheduleRequest{Kind: model.ScheduleKindAt, At: at, OperationID: "task.dl.tsk_1"})
	if err != nil {
		t.Fatalf("another App must be able to register its own schedule: %v", err)
	}
	if otherReceipt.ID == first.ID {
		t.Fatalf("one App's identity must never adopt another owner's registration")
	}

	// A cancelled schedule stays a tombstone: its replay recovers the receipt
	// instead of arming a second timer.
	if err := task.CancelSchedule(ctx, first.ID); err != nil {
		t.Fatalf("CancelSchedule failed: %v", err)
	}
	after, err := task.Schedule(ctx, model.ScheduleRequest{Kind: model.ScheduleKindAt, At: at, OperationID: "task.dl.tsk_1"})
	if err != nil {
		t.Fatalf("a replay after cancellation must recover the receipt, got %v", err)
	}
	if after.ID != first.ID {
		t.Fatalf("expected the tombstoned id, got %s", after.ID)
	}
}

// TestCtxSessionFactsReportsRegisteredAndEnded verifies the lifecycle facts an
// App reconciles from: known sessions report their state, unknown ids are
// absent rather than guessed.
func TestCtxSessionFactsReportsRegisteredAndEnded(t *testing.T) {
	svc := newTestService(t, Options{Catalog: taskCatalog()})
	ctx := context.Background()
	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_live", Title: "Live"}); err != nil {
		t.Fatalf("failed to register a session: %v", err)
	}
	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_done", Title: "Done"}); err != nil {
		t.Fatalf("failed to register a session: %v", err)
	}
	if err := svc.EndSession(ctx, "sess_done"); err != nil {
		t.Fatalf("failed to end a session: %v", err)
	}

	bg, err := svc.AppContext("task")
	if err != nil {
		t.Fatalf("failed to bind the background scope: %v", err)
	}
	facts, err := bg.SessionFacts(ctx, []string{"sess_live", "sess_done", "sess_missing"})
	if err != nil {
		t.Fatalf("SessionFacts failed: %v", err)
	}
	if len(facts) != 2 {
		t.Fatalf("expected two known facts, got %+v", facts)
	}
	byID := map[string]model.SessionFact{}
	for _, fact := range facts {
		byID[fact.SessionID] = fact
	}
	if byID["sess_live"].Status == "ended" {
		t.Fatalf("a live session must not report an ended fact: %+v", byID["sess_live"])
	}
	if byID["sess_done"].Status != "ended" || byID["sess_done"].EndedAt == nil {
		t.Fatalf("an ended session must report its ended fact: %+v", byID["sess_done"])
	}
}

// subscriptionStatus reports the stored lifecycle status of one subscription, or
// "" when the owner holds no such record. FAC-47 keeps a cancelled subscription
// as a terminal row instead of deleting it, so "no longer active" - never
// "absent" - is what a cancellation must be proven with.
func subscriptionStatus(t *testing.T, svc *Service, ownerID, id string) string {
	t.Helper()
	subs, err := svc.Subscriptions(context.Background(), ownerID)
	if err != nil {
		t.Fatalf("failed to list subscriptions: %v", err)
	}
	for _, sub := range subs {
		if sub.ID == id {
			return sub.Status
		}
	}
	return ""
}

// TestCtxCleanupRejectsTamperedBindings proves the cleanup credential checks
// every binding, not just the App: changing the step or owner of a
// subscription-or-schedule ref is refused and cancels nothing.
func TestCtxCleanupRejectsTamperedBindings(t *testing.T) {
	svc := newTestService(t, Options{Catalog: taskCatalog()})
	ctx := context.Background()
	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_caller", Title: "Caller"}); err != nil {
		t.Fatalf("failed to register the caller: %v", err)
	}
	callCtx := model.WithAccessContext(ctx, model.AccessContext{SessionID: "sess_caller"})
	scope, err := svc.ToolCall(callCtx, "task")
	if err != nil {
		t.Fatalf("failed to bind a tool call scope: %v", err)
	}
	defer scope.Release()

	sub, err := scope.Subscribe(ctx, model.SubscriptionRequest{
		ID:      "task.rcpt.tsk_1",
		Mode:    model.SubscriptionModeInSession,
		App:     "task",
		Filters: []model.Condition{typeCondition("task.completed")},
	})
	if err != nil {
		t.Fatalf("failed to create the receipt subscription: %v", err)
	}
	// A ref whose step differs from the resource the App created is refused.
	wrongStep := mintCleanupRef("task", cleanupKindSubscription, "task.rcpt.tsk_other", "sess_caller", sub.ID)
	if err := scope.Cleanup(ctx, wrongStep); !errors.Is(err, ErrForbidden) {
		t.Fatalf("expected ErrForbidden for a changed step, got %v", err)
	}
	if status := subscriptionStatus(t, svc, "sess_caller", sub.ID); status != model.SubscriptionStatusActive {
		t.Fatalf("a refused step change must leave the subscription active, got status %q", status)
	}
	if err := scope.Cleanup(ctx, sub.CleanupRef); err != nil {
		t.Fatalf("the original ref must still work: %v", err)
	}

	bg, err := svc.AppContext("task")
	if err != nil {
		t.Fatalf("failed to bind the background scope: %v", err)
	}
	at := time.Now().UTC().Add(time.Hour)
	receipt, err := bg.Schedule(ctx, model.ScheduleRequest{Kind: model.ScheduleKindAt, At: at, OperationID: "task.dl.tsk_1"})
	if err != nil {
		t.Fatalf("Schedule failed: %v", err)
	}
	for name, tampered := range map[string]model.CleanupRef{
		"step":  mintCleanupRef("task", cleanupKindSchedule, "task.dl.tsk_other", "task", receipt.ID),
		"owner": mintCleanupRef("task", cleanupKindSchedule, "task.dl.tsk_1", "someone_else", receipt.ID),
	} {
		if err := bg.Cleanup(ctx, tampered); !errors.Is(err, ErrForbidden) {
			t.Fatalf("expected ErrForbidden for a changed %s, got %v", name, err)
		}
	}
	// The schedule is still registered: a replay recovers the same receipt.
	replay, err := bg.Schedule(ctx, model.ScheduleRequest{Kind: model.ScheduleKindAt, At: at, OperationID: "task.dl.tsk_1"})
	if err != nil || replay.ID != receipt.ID {
		t.Fatalf("a refused tamper must leave the schedule registered, got %+v (%v)", replay, err)
	}
	if err := bg.Cleanup(ctx, receipt.CleanupRef); err != nil {
		t.Fatalf("the original schedule ref must still work: %v", err)
	}
	if err := bg.CancelSchedule(ctx, receipt.ID); !errors.Is(err, model.ErrScheduleAbsent) {
		t.Fatalf("the cleaned schedule must be absent, got %v", err)
	}
}

// TestCtxToolScopeScheduleKindIsScopeEnforced proves a tool-call scope refuses
// recurring schedules even when the caller passes a bare context, while the
// background scope keeps recurring registration available and ignores any
// caller left on its context.
func TestCtxToolScopeScheduleKindIsScopeEnforced(t *testing.T) {
	svc := newTestService(t, Options{Catalog: taskCatalog()})
	ctx := context.Background()
	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_caller", Title: "Caller"}); err != nil {
		t.Fatalf("failed to register the caller: %v", err)
	}
	callCtx := model.WithAccessContext(ctx, model.AccessContext{SessionID: "sess_caller"})
	scope, err := svc.ToolCall(callCtx, "task")
	if err != nil {
		t.Fatalf("failed to bind a tool call scope: %v", err)
	}
	defer scope.Release()

	// A bare context must not widen the tool scope: the rule is the scope's own.
	if _, err := scope.Schedule(context.Background(), model.ScheduleRequest{Kind: model.ScheduleKindInterval, Every: 2 * time.Second, OperationID: "task.every.1"}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("a tool scope must refuse an interval schedule regardless of ctx, got %v", err)
	}

	bg, err := svc.AppContext("task")
	if err != nil {
		t.Fatalf("failed to bind the background scope: %v", err)
	}
	if _, err := bg.Schedule(context.Background(), model.ScheduleRequest{Kind: model.ScheduleKindInterval, Every: 2 * time.Second, OperationID: "task.every.bg"}); err != nil {
		t.Fatalf("the background scope must allow an interval schedule, got %v", err)
	}
	// A caller left on the background scope's context is dropped, not adopted.
	callerCtx := model.WithAccessContext(context.Background(), model.AccessContext{SessionID: "sess_caller"})
	if _, err := bg.Schedule(callerCtx, model.ScheduleRequest{Kind: model.ScheduleKindInterval, Every: 2 * time.Second, OperationID: "task.every.bg2"}); err != nil {
		t.Fatalf("a background scope must ignore a stray caller and keep recurring registration, got %v", err)
	}
}

// TestCtxCleanupIsIdempotentUnderConcurrencyAndTerminalRace proves the cleanup
// ref converges on one terminal resource: concurrent callers of the same ref all
// succeed, and a record another terminal path already ended (once consumption or
// a deadline expiry in the dispatch transaction) is not turned into a not-found
// error after its four bindings and terminal state were re-verified.
func TestCtxCleanupIsIdempotentUnderConcurrencyAndTerminalRace(t *testing.T) {
	svc := newTestService(t, Options{Catalog: taskCatalog()})
	ctx := context.Background()
	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_caller", Title: "Caller"}); err != nil {
		t.Fatalf("failed to register the caller: %v", err)
	}
	callCtx := model.WithAccessContext(ctx, model.AccessContext{SessionID: "sess_caller"})
	scope, err := svc.ToolCall(callCtx, "task")
	if err != nil {
		t.Fatalf("failed to bind a tool call scope: %v", err)
	}
	defer scope.Release()

	notify := true
	sub, err := scope.Subscribe(ctx, model.SubscriptionRequest{
		ID:           "task.rcpt.race",
		Mode:         model.SubscriptionModeInSession,
		App:          "task",
		Filters:      []model.Condition{typeCondition("task.completed")},
		EnableNotify: &notify,
	})
	if err != nil {
		t.Fatalf("failed to create the receipt subscription: %v", err)
	}

	// Eight callers of one ref: exactly one cancellation is recorded, and no
	// caller may observe the resource between "active" and "cancelled".
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- scope.Cleanup(ctx, sub.CleanupRef)
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent cleanup of one ref must converge, got %v", err)
		}
	}
	if status := subscriptionStatus(t, svc, "sess_caller", sub.ID); status != model.SubscriptionStatusCancelled {
		t.Fatalf("cleanup must terminate the subscription, got status %q", status)
	}

	// A once record its own targeted delivery consumed is terminal through another
	// path: the assignment selects this exact session rule and consumes it in the
	// transaction that admits the Event.
	once, err := scope.Subscribe(ctx, model.SubscriptionRequest{
		ID:      "task.rcpt.once",
		Mode:    model.SubscriptionModeInSession,
		App:     "task",
		Filters: []model.Condition{typeCondition("task.assigned")},
		Once:    true,
	})
	if err != nil {
		t.Fatalf("failed to create the once subscription: %v", err)
	}
	var revision uint64
	if err := svc.db.QueryRow(`SELECT MAX(revision) FROM subscription_revisions WHERE subscription_id = ?`, once.ID).Scan(&revision); err != nil {
		t.Fatalf("failed to read the once rule revision: %v", err)
	}
	assigned, err := svc.PublishToReceivers(ctx, model.TargetedPublishRequest{
		OperationID: "op-once-1",
		Kind:        model.TargetedKindTaskAssigned,
		TaskID:      "tsk_once",
		EffectID:    "eff_once",
		Event: model.Event{
			ID:       "evt_once_1",
			AppID:    "task",
			Type:     "task.assigned",
			DedupKey: "task.assigned.tsk_once.1",
			Summary:  model.Summary{Title: "once"},
			Data:     json.RawMessage(`{"task_id":"tsk_once","assignee":"session:sess_caller","caller":{"session_id":"sess_caller"}}`),
		},
		Receiver: &model.ReceiverRoute{SubscriptionID: once.ID, Revision: revision, TargetSessionID: "sess_caller"},
	})
	if err != nil {
		t.Fatalf("failed to publish the consuming assignment: %v", err)
	}
	if assigned.Status != model.TargetedResultConfirmed {
		t.Fatalf("expected a confirmed assignment, got %+v", assigned)
	}
	waitForSubscriptionStatus(t, svc, "sess_caller", once.ID, model.SubscriptionStatusConsumed, 3*time.Second)
	if err := scope.Cleanup(ctx, once.CleanupRef); err != nil {
		t.Fatalf("cleanup must converge on a record another terminal path ended, got %v", err)
	}
	if status := subscriptionStatus(t, svc, "sess_caller", once.ID); status != model.SubscriptionStatusConsumed {
		t.Fatalf("cleanup must not rewrite a terminal fact, got status %q", status)
	}
	if err := scope.Cleanup(ctx, once.CleanupRef); err != nil {
		t.Fatalf("repeated cleanup of a consumed record must converge, got %v", err)
	}
}
