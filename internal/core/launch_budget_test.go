package core

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

// setSpecs replaces the declared runtime specs of the shared stub, letting a test
// take the registered target offline between two events.
func (s *stubRuntimes) setSpecs(specs []model.RuntimeSpec) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.specs = specs
}

// waitForCreations polls a runtime stub until it has recorded exactly the expected
// number of creation requests. More than expected fails immediately: a refused
// launch must never reach a Runtime.
func waitForCreations(t *testing.T, stub *stubRuntimes, want int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		got := len(stub.creationRequests())
		switch {
		case got == want:
			return
		case got > want:
			t.Fatalf("expected at most %d creation requests, got %d", want, got)
		case time.Now().After(deadline):
			t.Fatalf("expected %d creation requests, got %d before the deadline", want, got)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// putBudgetAgent registers the Agent identity every budget test subscribes for,
// with the launch settings a config-path new-session subscription resolves from.
func putBudgetAgent(t *testing.T, svc *Service, agentID string) {
	t.Helper()
	if err := svc.PutAgent(context.Background(), model.Subscriber{ID: agentID, Title: "Budget Agent"}, model.AgentSettings{
		Runtime: testRuntimeID, Harness: "omp", Workspace: "/tmp/budget-ws",
	}); err != nil {
		t.Fatalf("failed to put agent: %v", err)
	}
}

// ingestGithubPush admits one matching github event. No dedup key is set, so every
// call is a distinct event that must be matched on its own.
func ingestGithubPush(t *testing.T, svc *Service) model.Event {
	t.Helper()
	event, err := svc.Ingest(context.Background(), model.Event{
		AppID: "github",
		Type:  "push",
		// A signed inbound delivery; `verified` records that provenance and is not
		// what decides the launch - the subscription rule is.
		Source:  model.Source{Platform: "github", Verified: true},
		Summary: model.Summary{Title: "Push", Body: "launch budget"},
		Data:    json.RawMessage(`{"action":"opened"}`),
	})
	if err != nil {
		t.Fatalf("failed to ingest event: %v", err)
	}
	return event
}

// triggerForEvent reports the one trigger a subscription recorded for one event,
// through the Service API an operator reads.
func triggerForEvent(t *testing.T, svc *Service, agentID, eventID string) model.Trigger {
	t.Helper()
	triggers, err := svc.Triggers(context.Background(), agentID)
	if err != nil {
		t.Fatalf("failed to list triggers: %v", err)
	}
	for _, trigger := range triggers {
		if trigger.EventID == eventID {
			return trigger
		}
	}
	t.Fatalf("no trigger recorded for event %s", eventID)
	return model.Trigger{}
}

// unreadForApp reports the badge count one subscriber holds for one App.
func unreadForApp(t *testing.T, svc *Service, subscriberID, appID string) int {
	t.Helper()
	badges, err := svc.Apps(context.Background(), subscriberID)
	if err != nil {
		t.Fatalf("failed to list app badges: %v", err)
	}
	for _, badge := range badges {
		if badge.App.ID == appID {
			return badge.UnreadCount
		}
	}
	t.Fatalf("no badge for app %s, got %+v", appID, badges)
	return -1
}

// TestLaunchBudgetDefaultBlocksEleventhLaunch pins the default budget: ten
// dispatched creations per window, then a visible refusal that keeps the event an
// unseen fact and never reaches the Runtime.
func TestLaunchBudgetDefaultBlocksEleventhLaunch(t *testing.T) {
	ctx := context.Background()
	runtimes := newRuntimeStub()
	svc := newTestService(t, Options{Runtimes: runtimes})
	agentID := "agent_budget_default"
	putBudgetAgent(t, svc, agentID)
	subscribeNewSession(t, svc, agentID, model.Subscription{App: "github"})

	var events []model.Event
	for range 11 {
		events = append(events, ingestGithubPush(t, svc))
	}

	// Triggers are written inside the admission transaction, so the refusal is
	// visible as soon as the eleventh ingest returned.
	triggers, err := svc.Triggers(ctx, agentID)
	if err != nil || len(triggers) != 11 {
		t.Fatalf("expected 11 triggers, got %d (err %v)", len(triggers), err)
	}
	var blocked model.Trigger
	blockedCount := 0
	for _, trigger := range triggers {
		switch trigger.Status {
		case TriggerStatusFailed:
			blockedCount++
			blocked = trigger
			if !strings.Contains(trigger.Error, "launch budget exhausted") {
				t.Fatalf("the refused trigger must name the exhausted budget, got %q", trigger.Error)
			}
		case TriggerStatusLaunching:
		default:
			t.Fatalf("a dispatched trigger must stay launching, got %q (%s)", trigger.Status, trigger.Error)
		}
		if trigger.SessionID != "" {
			t.Fatalf("no session may start for a dispatched trigger in these tests, got %q", trigger.SessionID)
		}
	}
	if blockedCount != 1 {
		t.Fatalf("expected exactly one budget refusal, got %d", blockedCount)
	}
	waitForCreations(t, runtimes, 10)

	// The refused event is neither dropped nor marked read: it stays an unseen fact
	// on the owner's Pad with a visible reason.
	blockedEvent := blocked.EventID
	found := false
	for _, event := range events {
		if event.ID == blockedEvent {
			found = true
		}
	}
	if !found {
		t.Fatalf("the refused trigger must point at one of the ingested events, got %q", blockedEvent)
	}
	detail, err := svc.Detail(ctx, agentID, blockedEvent, false)
	if err != nil || detail.Event.ID != blockedEvent {
		t.Fatalf("the refused event must stay readable (err %v)", err)
	}
	if detail.State.Seen {
		t.Fatalf("a refused launch must never mark the event read, got %+v", detail.State)
	}
	if unread := unreadForApp(t, svc, agentID, "github"); unread != 11 {
		t.Fatalf("expected 11 unread events on the owner's pad, got %d", unread)
	}
}

// TestLaunchBudgetOverrideFreezesToRevision pins the per-subscription override and
// the future-only contract: the refusal names the budget that was in effect when
// its event arrived, and an edit governs only later events while the counter keeps
// counting forward.
func TestLaunchBudgetOverrideFreezesToRevision(t *testing.T) {
	ctx := context.Background()
	runtimes := newRuntimeStub()
	svc := newTestService(t, Options{Runtimes: runtimes})
	agentID := "agent_budget_override"
	putBudgetAgent(t, svc, agentID)
	subscription := subscribeNewSession(t, svc, agentID, model.Subscription{
		App:          "github",
		LaunchBudget: &model.LaunchBudget{Limit: 2},
	})

	// The stored record carries the fully resolved, frozen budget: an omitted
	// window became the default one.
	subs, err := svc.Subscriptions(ctx, agentID)
	if err != nil {
		t.Fatalf("failed to list subscriptions: %v", err)
	}
	var stored model.Subscription
	for _, sub := range subs {
		if sub.ID == subscription.ID {
			stored = sub
		}
	}
	if stored.LaunchBudget == nil || stored.LaunchBudget.Limit != 2 || stored.LaunchBudget.Window != time.Hour.String() {
		t.Fatalf("expected the frozen budget {2 %s}, got %+v", time.Hour.String(), stored.LaunchBudget)
	}

	ingestGithubPush(t, svc)
	ingestGithubPush(t, svc)
	third := ingestGithubPush(t, svc)
	waitForCreations(t, runtimes, 2)

	blockedThird := triggerForEvent(t, svc, agentID, third.ID)
	if blockedThird.Status != TriggerStatusFailed ||
		!strings.Contains(blockedThird.Error, "2 new-session launches per "+time.Hour.String()) {
		t.Fatalf("the refusal must name the budget in effect for that event, got status=%q error=%q",
			blockedThird.Status, blockedThird.Error)
	}

	// A later edit is a new revision: the events already matched keep exactly the
	// refusal they were given, and no launch is replayed for them.
	edited := subscription
	edited.LaunchBudget = &model.LaunchBudget{Limit: 3, Window: "1h"}
	if _, err := svc.CreateSubscription(ctx, edited); err != nil {
		t.Fatalf("failed to revise the subscription: %v", err)
	}
	if after := triggerForEvent(t, svc, agentID, third.ID); after.Error != blockedThird.Error ||
		after.Status != TriggerStatusFailed {
		t.Fatalf("a budget edit must not rewrite an already effective snapshot, got status=%q error=%q",
			after.Status, after.Error)
	}
	if got := len(runtimes.creationRequests()); got != 2 {
		t.Fatalf("the edit must not launch the refused event, got %d creation requests", got)
	}

	fourth := ingestGithubPush(t, svc)
	waitForCreations(t, runtimes, 3)
	if launch := triggerForEvent(t, svc, agentID, fourth.ID); launch.Status != TriggerStatusLaunching {
		t.Fatalf("the revised budget must admit the next event, got status=%q (%s)", launch.Status, launch.Error)
	}

	fifth := ingestGithubPush(t, svc)
	blockedFifth := triggerForEvent(t, svc, agentID, fifth.ID)
	if blockedFifth.Status != TriggerStatusFailed ||
		!strings.Contains(blockedFifth.Error, "3 new-session launches per "+time.Hour.String()) {
		t.Fatalf("the refusal must name the revised budget, got status=%q error=%q",
			blockedFifth.Status, blockedFifth.Error)
	}
	waitForCreations(t, runtimes, 3)
	if blockedFifth.ID == blockedThird.ID || blockedFifth.EventID == blockedThird.EventID {
		t.Fatalf("each refused event keeps its own trigger row")
	}
}

// TestLaunchBudgetCounterSurvivesRestart pins the crash contract: the counter and
// its window are read back after a restart, an unexpired window keeps its charge,
// and a restart can never hand out a fresh budget.
func TestLaunchBudgetCounterSurvivesRestart(t *testing.T) {
	ctx := context.Background()
	tmpDir, err := os.MkdirTemp("", "amg-core-budget-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	firstRuntimes := newRuntimeStub()
	svc, err := New(ctx, Options{DataDir: tmpDir, Runtimes: firstRuntimes})
	if err != nil {
		t.Fatalf("failed to create core service: %v", err)
	}
	agentID := "agent_budget_restart"
	putBudgetAgent(t, svc, agentID)
	subscribeNewSession(t, svc, agentID, model.Subscription{
		App:          "github",
		LaunchBudget: &model.LaunchBudget{Limit: 1},
	})
	ingestGithubPush(t, svc)
	waitForCreations(t, firstRuntimes, 1)
	if err := svc.Close(); err != nil {
		t.Fatalf("failed to close service: %v", err)
	}

	secondRuntimes := newRuntimeStub()
	restored, err := New(ctx, Options{DataDir: tmpDir, Runtimes: secondRuntimes})
	if err != nil {
		t.Fatalf("failed to restore core service: %v", err)
	}
	defer restored.Close()

	second := ingestGithubPush(t, restored)
	blocked := triggerForEvent(t, restored, agentID, second.ID)
	if blocked.Status != TriggerStatusFailed || !strings.Contains(blocked.Error, "launch budget exhausted") {
		t.Fatalf("the restored window must keep its charge, got status=%q error=%q", blocked.Status, blocked.Error)
	}
	time.Sleep(100 * time.Millisecond)
	if got := len(secondRuntimes.creationRequests()); got != 0 {
		t.Fatalf("a restart must never hand out a fresh budget, got %d creation requests", got)
	}
	if got := len(firstRuntimes.creationRequests()); got != 1 {
		t.Fatalf("the pre-restart window charged exactly one launch, got %d", got)
	}
}

// TestLaunchBudgetWindowResetDoesNotReplayBlockedEvent pins the fixed tumbling
// window: the reset admits new events only, and an event refused in an earlier
// window is never launched afterwards.
func TestLaunchBudgetWindowResetDoesNotReplayBlockedEvent(t *testing.T) {
	runtimes := newRuntimeStub()
	svc := newTestService(t, Options{Runtimes: runtimes})
	agentID := "agent_budget_window"
	putBudgetAgent(t, svc, agentID)
	subscribeNewSession(t, svc, agentID, model.Subscription{
		App:          "github",
		LaunchBudget: &model.LaunchBudget{Limit: 1, Window: "1s"},
	})

	// Align the first charge with the start of a fixed window, so the block and the
	// reset land at known boundaries instead of racing the window edge.
	start := time.Now().UTC().Truncate(time.Second).Add(time.Second)
	time.Sleep(time.Until(start.Add(200 * time.Millisecond)))

	ingestGithubPush(t, svc)
	blockedEvent := ingestGithubPush(t, svc)
	blocked := triggerForEvent(t, svc, agentID, blockedEvent.ID)
	if blocked.Status != TriggerStatusFailed ||
		!strings.Contains(blocked.Error, "1 new-session launches per 1s") {
		t.Fatalf("the second event must be refused inside the window, got status=%q error=%q",
			blocked.Status, blocked.Error)
	}
	waitForCreations(t, runtimes, 1)

	time.Sleep(time.Until(start.Add(1100 * time.Millisecond)))
	third := ingestGithubPush(t, svc)
	waitForCreations(t, runtimes, 2)

	// The window reset admitted the new event, and never replays the refused one.
	if launch := triggerForEvent(t, svc, agentID, third.ID); launch.Status == TriggerStatusFailed {
		t.Fatalf("a new event must launch after the window reset, got %q (%s)", launch.Status, launch.Error)
	}
	again := triggerForEvent(t, svc, agentID, blockedEvent.ID)
	if again.Status != TriggerStatusFailed || again.SessionID != "" {
		t.Fatalf("a refused event must never launch after the reset, got status=%q session=%q",
			again.Status, again.SessionID)
	}
	for _, request := range runtimes.creationRequests() {
		if request.TriggerID == blocked.ID {
			t.Fatalf("the refused trigger %s must never reach a Runtime", blocked.ID)
		}
	}
}

// TestLaunchBudgetChargeKeptForUnknownAndRefusedDispatches pins the no-refund rule:
// a dispatch whose outcome nobody can state and a dispatch refused after the send
// both keep their charge, so only new launches consume the remaining budget.
func TestLaunchBudgetChargeKeptForUnknownAndRefusedDispatches(t *testing.T) {
	runtimes := newRuntimeStub()
	var mu sync.Mutex
	calls := 0
	runtimes.createCb = func(req model.RuntimeCreateRequest) (model.RuntimeCreateResult, error) {
		mu.Lock()
		calls++
		call := calls
		mu.Unlock()
		switch call {
		case 1:
			return model.RuntimeCreateResult{}, model.RuntimeDeliveryError{
				Dispatched: true, Err: errors.New("connection lost after the write"),
			}
		case 2:
			return model.RuntimeCreateResult{}, errors.New("runtime refused the creation")
		}
		return model.RuntimeCreateResult{
			Status:     model.RuntimeStatusCreated,
			SessionRef: "rt-sess-" + req.TriggerID,
			Entry:      json.RawMessage(`{"kind":"url","url":"http://127.0.0.1:1/session"}`),
		}, nil
	}
	svc := newTestService(t, Options{Runtimes: runtimes})
	agentID := "agent_budget_outcomes"
	putBudgetAgent(t, svc, agentID)
	subscribeNewSession(t, svc, agentID, model.Subscription{
		App:          "github",
		LaunchBudget: &model.LaunchBudget{Limit: 3},
	})

	unknown := ingestGithubPush(t, svc)
	waitForTrigger(t, svc, func(status, _, _, _ string) bool { return status == TriggerStatusUnknown })
	if trigger := triggerForEvent(t, svc, agentID, unknown.ID); trigger.Status != TriggerStatusUnknown {
		t.Fatalf("the lost answer must be recorded as unknown, got %q", trigger.Status)
	}

	refused := ingestGithubPush(t, svc)
	waitForTrigger(t, svc, func(status, _, _, deliveryErr string) bool {
		return status == TriggerStatusFailed && strings.Contains(deliveryErr, "runtime refused the creation")
	})
	if trigger := triggerForEvent(t, svc, agentID, refused.ID); trigger.Status != TriggerStatusFailed {
		t.Fatalf("the post-send refusal must be recorded as failed, got %q", trigger.Status)
	}

	created := ingestGithubPush(t, svc)
	waitForCreations(t, runtimes, 3)

	blocked := ingestGithubPush(t, svc)
	refusal := triggerForEvent(t, svc, agentID, blocked.ID)
	if refusal.Status != TriggerStatusFailed ||
		!strings.Contains(refusal.Error, "3 new-session launches per "+time.Hour.String()) {
		t.Fatalf("unknown and refused dispatches must keep their charge, got status=%q error=%q",
			refusal.Status, refusal.Error)
	}
	if launch := triggerForEvent(t, svc, agentID, created.ID); launch.Status != TriggerStatusLaunching {
		t.Fatalf("the third dispatch must still launch, got %q (%s)", launch.Status, launch.Error)
	}
	waitForCreations(t, runtimes, 3)
}

// TestLaunchBudgetUnlaunchedEventChargesNothing pins the other side of the charge
// rule: a matching event whose dispatch never reaches a Runtime (here: the target
// was disabled after subscription) is a visible failure that consumes no budget.
func TestLaunchBudgetUnlaunchedEventChargesNothing(t *testing.T) {
	runtimes := newRuntimeStub()
	svc := newTestService(t, Options{Runtimes: runtimes})
	agentID := "agent_budget_unlaunched"
	putBudgetAgent(t, svc, agentID)
	subscribeNewSession(t, svc, agentID, model.Subscription{
		App:          "github",
		LaunchBudget: &model.LaunchBudget{Limit: 2},
	})

	runtimes.setSpecs([]model.RuntimeSpec{{ID: testRuntimeID, Name: testRuntimeID, Enabled: false}})
	unlaunched := ingestGithubPush(t, svc)
	refused := triggerForEvent(t, svc, agentID, unlaunched.ID)
	if refused.Status != TriggerStatusFailed ||
		!strings.Contains(refused.Error, "is not registered by any enabled plugin") {
		t.Fatalf("an offline target must fail visibly, got status=%q error=%q", refused.Status, refused.Error)
	}
	if got := len(runtimes.creationRequests()); got != 0 {
		t.Fatalf("an unresolvable target must dispatch nothing, got %d", got)
	}

	runtimes.setSpecs([]model.RuntimeSpec{stubRuntimeSpec(testRuntimeID)})
	ingestGithubPush(t, svc)
	third := ingestGithubPush(t, svc)
	waitForCreations(t, runtimes, 2)
	if launch := triggerForEvent(t, svc, agentID, third.ID); launch.Status != TriggerStatusLaunching {
		t.Fatalf("the unlaunched event must not consume budget, got status=%q (%s)", launch.Status, launch.Error)
	}

	fourth := ingestGithubPush(t, svc)
	blocker := triggerForEvent(t, svc, agentID, fourth.ID)
	if blocker.Status != TriggerStatusFailed ||
		!strings.Contains(blocker.Error, "2 new-session launches per "+time.Hour.String()) {
		t.Fatalf("the budget must be charged from zero, got status=%q error=%q", blocker.Status, blocker.Error)
	}
	waitForCreations(t, runtimes, 2)
}

// TestCancelledLaunchBudgetSubscriptionStopsMatching pins the cancel contract: a
// cancelled subscription matches no future event, while the launches it already
// dispatched stay exactly as recorded.
func TestCancelledLaunchBudgetSubscriptionStopsMatching(t *testing.T) {
	ctx := context.Background()
	runtimes := newRuntimeStub()
	svc := newTestService(t, Options{Runtimes: runtimes})
	agentID := "agent_budget_cancelled"
	putBudgetAgent(t, svc, agentID)
	subscription := subscribeNewSession(t, svc, agentID, model.Subscription{
		App:          "github",
		LaunchBudget: &model.LaunchBudget{Limit: 1},
	})

	first := ingestGithubPush(t, svc)
	waitForCreations(t, runtimes, 1)
	dispatched := triggerForEvent(t, svc, agentID, first.ID)

	if err := svc.CancelSubscription(ctx, subscription.ID); err != nil {
		t.Fatalf("failed to cancel subscription: %v", err)
	}

	ingestGithubPush(t, svc)
	if triggers, err := svc.Triggers(ctx, agentID); err != nil || len(triggers) != 1 {
		t.Fatalf("a cancelled subscription must match no future event, got %d triggers (err %v)", len(triggers), err)
	}
	time.Sleep(100 * time.Millisecond)
	if got := len(runtimes.creationRequests()); got != 1 {
		t.Fatalf("cancel must not withdraw or re-issue any dispatch, got %d creation requests", got)
	}
	after := triggerForEvent(t, svc, agentID, first.ID)
	if after.Status != dispatched.Status || after.RuntimeRequestID != dispatched.RuntimeRequestID {
		t.Fatalf("the dispatched launch must stay as recorded, got status=%q request=%q",
			after.Status, after.RuntimeRequestID)
	}
}

// TestLaunchBudgetValidation pins the field's boundaries: only new-session
// subscriptions carry a budget, and an unusable value is rejected instead of being
// silently clamped.
func TestLaunchBudgetValidation(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, Options{Runtimes: newRuntimeStub()})

	session, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_budget_invalid", Title: "Session"})
	if err != nil {
		t.Fatalf("failed to register session: %v", err)
	}
	_, err = svc.CreateSubscription(ctx, model.Subscription{
		Mode:               model.SubscriptionModeInSession,
		CreatedBySessionID: session.ID,
		App:                "github",
		LaunchBudget:       &model.LaunchBudget{Limit: 1},
	})
	if !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), "launch-budget is only valid") {
		t.Fatalf("an in-session budget must be refused, got %v", err)
	}

	agentID := "agent_budget_invalid"
	putBudgetAgent(t, svc, agentID)
	setup := &model.NewSessionSetup{Instruction: "handle event"}
	if _, err := svc.CreateSubscription(ctx, model.Subscription{
		Mode: model.SubscriptionModeNewSession, OwnerID: agentID, App: "github",
		NewSessionSetup: setup, LaunchBudget: &model.LaunchBudget{Limit: -1},
	}); !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), "limit must be at least 1") {
		t.Fatalf("a negative limit must be refused, got %v", err)
	}
	if _, err := svc.CreateSubscription(ctx, model.Subscription{
		Mode: model.SubscriptionModeNewSession, OwnerID: agentID, App: "github",
		NewSessionSetup: setup, LaunchBudget: &model.LaunchBudget{Window: "soon"},
	}); !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), "positive duration") {
		t.Fatalf("an unparseable window must be refused, got %v", err)
	}
}

// budgetCounter reports the counter row a subscription currently holds: the
// window it was charged in, that window's recorded expiry, and its usage.
func budgetCounter(t *testing.T, svc *Service, subscriptionID string) (time.Time, time.Time, int) {
	t.Helper()
	var windowStart, expiresAt time.Time
	var used int
	if err := svc.db.QueryRow(`
		SELECT window_start, expires_at, count FROM launch_budget_counters WHERE subscription_id = ?
	`, subscriptionID).Scan(&windowStart, &expiresAt, &used); err != nil {
		t.Fatalf("failed to read the launch budget counter: %v", err)
	}
	return windowStart, expiresAt, used
}

// TestLaunchBudgetUnsentDispatchSettlesItsReservation pins the settlement rule: a
// creation request the Runtime provably never received - its plugin process is
// gone, so the answer comes before any send - returns its charge to the window that
// took it. The budget therefore tracks sessions that may exist, not attempts: the
// next event still launches and the limit still holds afterwards.
func TestLaunchBudgetUnsentDispatchSettlesItsReservation(t *testing.T) {
	runtimes := newRuntimeStub()
	var mu sync.Mutex
	calls := 0
	runtimes.createCb = func(req model.RuntimeCreateRequest) (model.RuntimeCreateResult, error) {
		mu.Lock()
		calls++
		call := calls
		mu.Unlock()
		if call == 1 {
			return model.RuntimeCreateResult{}, model.RuntimeDeliveryError{
				Dispatched: false, Err: errors.New("plugin budget_probe is not running"),
			}
		}
		return model.RuntimeCreateResult{
			Status:     model.RuntimeStatusCreated,
			SessionRef: "rt-sess-" + req.TriggerID,
			Entry:      json.RawMessage(`{"kind":"url","url":"http://127.0.0.1:1/session"}`),
		}, nil
	}
	svc := newTestService(t, Options{Runtimes: runtimes})
	agentID := "agent_budget_unsent"
	putBudgetAgent(t, svc, agentID)
	subscribeNewSession(t, svc, agentID, model.Subscription{
		App:          "github",
		LaunchBudget: &model.LaunchBudget{Limit: 1},
	})

	unsent := ingestGithubPush(t, svc)
	waitForTrigger(t, svc, func(status, _, _, deliveryErr string) bool {
		return status == TriggerStatusFailed && strings.Contains(deliveryErr, "is not running")
	})

	next := ingestGithubPush(t, svc)
	waitForCreations(t, runtimes, 2)
	if launch := triggerForEvent(t, svc, agentID, next.ID); launch.Status != TriggerStatusLaunching {
		t.Fatalf("an unsent dispatch must return its reservation, got status=%q (%s)", launch.Status, launch.Error)
	}
	if failure := triggerForEvent(t, svc, agentID, unsent.ID); failure.Status != TriggerStatusFailed {
		t.Fatalf("the unsent dispatch must stay a visible failure, got %q", failure.Status)
	}

	blocked := ingestGithubPush(t, svc)
	refusal := triggerForEvent(t, svc, agentID, blocked.ID)
	if refusal.Status != TriggerStatusFailed || !strings.Contains(refusal.Error, "launch budget exhausted") {
		t.Fatalf("the settled reservation must not widen the budget, got status=%q error=%q",
			refusal.Status, refusal.Error)
	}
	time.Sleep(100 * time.Millisecond)
	if got := len(runtimes.creationRequests()); got != 2 {
		t.Fatalf("exactly one settled and one dispatched launch may reach a Runtime, got %d", got)
	}
}

// TestLaunchBudgetSettlementMatchesOneWindowOnce pins the two identities a
// settlement needs: the trigger row settles a reservation once, and the charge
// names the window that took it. A repeated answer for the same request refunds
// nothing more, and an answer that arrives after that window ended never credits
// the window that replaced it.
func TestLaunchBudgetSettlementMatchesOneWindowOnce(t *testing.T) {
	runtimes := newRuntimeStub()
	svc := newTestService(t, Options{Runtimes: runtimes})
	agentID := "agent_budget_settlement"
	putBudgetAgent(t, svc, agentID)
	subscription := subscribeNewSession(t, svc, agentID, model.Subscription{
		App:          "github",
		LaunchBudget: &model.LaunchBudget{Limit: 3},
	})

	first := ingestGithubPush(t, svc)
	second := ingestGithubPush(t, svc)
	waitForCreations(t, runtimes, 2)

	windowStart, expiresAt, used := budgetCounter(t, svc, subscription.ID)
	if used != 2 || !windowStart.Add(time.Hour).Equal(expiresAt) {
		t.Fatalf("expected two charges in a one-hour window, got %d shared by %s..%s", used, windowStart, expiresAt)
	}
	charge := launchBudgetCharge{subscriptionID: subscription.ID, windowStart: windowStart, expiresAt: expiresAt}
	firstTrigger := triggerForEvent(t, svc, agentID, first.ID)

	svc.settleUnsentLaunch(firstTrigger.ID, charge, "plugin budget_probe is not running")
	svc.settleUnsentLaunch(firstTrigger.ID, charge, "plugin budget_probe is not running")
	if _, _, after := budgetCounter(t, svc, subscription.ID); after != 1 {
		t.Fatalf("one reservation may be settled once, got %d charges", after)
	}

	// The next window charges on its own; the earlier reservation must not reach it.
	nextExpiry := expiresAt.Add(time.Hour)
	if _, err := svc.db.Exec(`
		UPDATE launch_budget_counters SET window_start = ?, expires_at = ?, count = 1 WHERE subscription_id = ?
	`, expiresAt, nextExpiry, subscription.ID); err != nil {
		t.Fatalf("failed to move the counter to the next window: %v", err)
	}
	secondTrigger := triggerForEvent(t, svc, agentID, second.ID)
	svc.settleUnsentLaunch(secondTrigger.ID, charge, "plugin budget_probe is not running")
	if _, _, after := budgetCounter(t, svc, subscription.ID); after != 1 {
		t.Fatalf("a settlement must not credit a window it never charged, got %d charges", after)
	}
	if settled := triggerForEvent(t, svc, agentID, second.ID); settled.Status != TriggerStatusFailed {
		t.Fatalf("the unsent answer must stay visible even when its window is gone, got %q", settled.Status)
	}
}

// TestLaunchBudgetCounterSurvivesCancellation pins the cancel rule against the
// lifecycle record: a cancelled subscription is a terminal fact, so restating the
// same id never revives it and can never spend the budget it already used. The
// counter stays behind with the window it charged.
func TestLaunchBudgetCounterSurvivesCancellation(t *testing.T) {
	ctx := context.Background()
	runtimes := newRuntimeStub()
	svc := newTestService(t, Options{Runtimes: runtimes})
	agentID := "agent_budget_recancel"
	putBudgetAgent(t, svc, agentID)
	subscription := subscribeNewSession(t, svc, agentID, model.Subscription{
		App:          "github",
		LaunchBudget: &model.LaunchBudget{Limit: 1},
	})

	ingestGithubPush(t, svc)
	waitForCreations(t, runtimes, 1)
	if err := svc.CancelSubscription(ctx, subscription.ID); err != nil {
		t.Fatalf("failed to cancel subscription: %v", err)
	}
	restated, err := svc.CreateSubscription(ctx, subscription)
	if err != nil {
		t.Fatalf("restating a terminal id must be accepted as a no-op: %v", err)
	}
	if restated.Status != model.SubscriptionStatusCancelled {
		t.Fatalf("restating a cancelled id must never revive it, got %q", restated.Status)
	}

	ingestGithubPush(t, svc)
	if triggers, err := svc.Triggers(ctx, agentID); err != nil || len(triggers) != 1 {
		t.Fatalf("a cancelled subscription must never launch again, got %+v (err %v)", triggers, err)
	}
	if got := len(runtimes.creationRequests()); got != 1 {
		t.Fatalf("the cancelled subscription may not launch again, got %d", got)
	}
	if _, _, used := budgetCounter(t, svc, subscription.ID); used != 1 {
		t.Fatalf("the cancelled subscription's spent window must stay counted, got %d", used)
	}
}

// TestLaunchBudgetRevisionChangeKeepsRunningWindow pins a revision's future-only
// policy against the counter: shortening the window does not reset usage a
// still-running window holds, and the stored counter keeps the expiry of the window
// that charged it.
func TestLaunchBudgetRevisionChangeKeepsRunningWindow(t *testing.T) {
	ctx := context.Background()
	runtimes := newRuntimeStub()
	svc := newTestService(t, Options{Runtimes: runtimes})
	agentID := "agent_budget_revision"
	putBudgetAgent(t, svc, agentID)
	subscription := subscribeNewSession(t, svc, agentID, model.Subscription{
		App:          "github",
		LaunchBudget: &model.LaunchBudget{Limit: 1},
	})

	ingestGithubPush(t, svc)
	waitForCreations(t, runtimes, 1)

	edited := subscription
	edited.LaunchBudget = &model.LaunchBudget{Limit: 1, Window: "1s"}
	if _, err := svc.CreateSubscription(ctx, edited); err != nil {
		t.Fatalf("failed to revise the subscription: %v", err)
	}

	blocked := ingestGithubPush(t, svc)
	refusal := triggerForEvent(t, svc, agentID, blocked.ID)
	if refusal.Status != TriggerStatusFailed || !strings.Contains(refusal.Error, "launch budget exhausted") {
		t.Fatalf("a shorter window must not reset a window that is still running, got status=%q error=%q",
			refusal.Status, refusal.Error)
	}
	if got := len(runtimes.creationRequests()); got != 1 {
		t.Fatalf("the revised window may not admit an event before the charged window ends, got %d", got)
	}
	windowStart, expiresAt, used := budgetCounter(t, svc, subscription.ID)
	if used != 1 || !windowStart.Add(time.Hour).Equal(expiresAt) {
		t.Fatalf("the counter must keep the expiry of the window that charged it, got %d in %s..%s",
			used, windowStart, expiresAt)
	}
}

// TestLaunchBudgetLegacyCounterKeepsHistoricalWindow pins the migration rule
// for a counter stored before its expiry existed: the window that charged it is
// recovered from the subscription's revision history and persisted, so a later
// revision that shortens the window to nothing cannot refresh the usage that
// still-running window holds, and no new request reaches the Runtime.
func TestLaunchBudgetLegacyCounterKeepsHistoricalWindow(t *testing.T) {
	ctx := context.Background()
	runtimes := newRuntimeStub()
	svc := newTestService(t, Options{Runtimes: runtimes})
	agentID := "agent_budget_legacy"
	putBudgetAgent(t, svc, agentID)
	subscription := subscribeNewSession(t, svc, agentID, model.Subscription{
		App:          "github",
		LaunchBudget: &model.LaunchBudget{Limit: 1},
	})

	ingestGithubPush(t, svc)
	waitForCreations(t, runtimes, 1)

	// A counter written before the expiry column existed carries none.
	if _, err := svc.db.Exec(`
		UPDATE launch_budget_counters SET expires_at = NULL WHERE subscription_id = ?
	`, subscription.ID); err != nil {
		t.Fatalf("failed to drop the stored expiry: %v", err)
	}
	edited := subscription
	edited.LaunchBudget = &model.LaunchBudget{Limit: 1, Window: "1ns"}
	if _, err := svc.CreateSubscription(ctx, edited); err != nil {
		t.Fatalf("failed to revise the subscription: %v", err)
	}

	blocked := ingestGithubPush(t, svc)
	refusal := triggerForEvent(t, svc, agentID, blocked.ID)
	if refusal.Status != TriggerStatusFailed || !strings.Contains(refusal.Error, "launch budget exhausted") {
		t.Fatalf("a shortened window must not refresh a legacy counter, got status=%q error=%q",
			refusal.Status, refusal.Error)
	}
	if got := len(runtimes.creationRequests()); got != 1 {
		t.Fatalf("the recovered window may not admit an event before it ended, got %d", got)
	}
	windowStart, expiresAt, used := budgetCounter(t, svc, subscription.ID)
	if used != 1 || !windowStart.Add(time.Hour).Equal(expiresAt) {
		t.Fatalf("the recovered historical window must be persisted on the counter, got %d in %s..%s",
			used, windowStart, expiresAt)
	}
}

// TestRecoverLaunchBudgetWindowBoundsAHistorylessCounter pins the bound on
// recovery: a legacy counter whose subscription history cannot state the window
// that charged it ends under the documented default, so the subscription is
// held only for that window and never locked forever.
func TestRecoverLaunchBudgetWindowBoundsAHistorylessCounter(t *testing.T) {
	svc := newTestService(t, Options{Runtimes: newRuntimeStub()})
	tx, err := svc.db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatalf("failed to begin transaction: %v", err)
	}
	defer tx.Rollback()
	window, err := recoverLaunchBudgetWindow(context.Background(), tx, "missing-subscription", time.Now().UTC())
	if err != nil {
		t.Fatalf("recovery must stay bounded without history: %v", err)
	}
	if window != defaultLaunchBudgetWindow {
		t.Fatalf("a historyless counter must fall back to the default window, got %s", window)
	}
}

// TestLaunchBudgetLegacyRevisionHistoryStillReceives pins the recovery scan
// against a revision written before budgets existed: its NULL budget states the
// documented default instead of failing the dispatch, so the event is received
// and a later event of another app is never blocked behind the gap a failure
// inside the dispatch transaction would have left.
func TestLaunchBudgetLegacyRevisionHistoryStillReceives(t *testing.T) {
	ctx := context.Background()
	runtimes := newRuntimeStub()
	svc := newTestService(t, Options{Runtimes: runtimes})
	agentID := "agent_budget_nullrev"
	putBudgetAgent(t, svc, agentID)
	subscription := subscribeNewSession(t, svc, agentID, model.Subscription{
		App:          "github",
		LaunchBudget: &model.LaunchBudget{Limit: 1},
	})

	ingestGithubPush(t, svc)
	waitForCreations(t, runtimes, 1)

	// The revision is legacy: it stores no budget at all, exactly like one
	// written before the budget field existed.
	if _, err := svc.db.Exec(`
		UPDATE subscription_revisions SET budget_json = NULL WHERE subscription_id = ? AND revision = 1
	`, subscription.ID); err != nil {
		t.Fatalf("failed to drop the legacy revision budget: %v", err)
	}
	// The counter is legacy too, and its window has already ended.
	stale := time.Now().UTC().Add(-2 * time.Hour)
	if _, err := svc.db.Exec(`
		UPDATE launch_budget_counters SET window_start = ?, expires_at = NULL WHERE subscription_id = ?
	`, stale, subscription.ID); err != nil {
		t.Fatalf("failed to age the legacy counter: %v", err)
	}

	received := ingestGithubPush(t, svc)
	if launch := triggerForEvent(t, svc, agentID, received.ID); launch.Status == TriggerStatusFailed {
		t.Fatalf("a NULL legacy revision must not fail the dispatch, got status=%q error=%q",
			launch.Status, launch.Error)
	}
	waitForCreations(t, runtimes, 2)

	// A failure inside the dispatch transaction leaves an unfinished sequence,
	// so the next event of any app would be blocked behind the gap it opened.
	other, err := svc.Ingest(ctx, model.Event{
		AppID:   "webhook",
		Type:    "push",
		Source:  model.Source{Platform: "webhook", Verified: true},
		Summary: model.Summary{Title: "Push", Body: "after the legacy revision"},
	})
	if err != nil || other.ID == "" {
		t.Fatalf("an event after the recovered revision must be admitted, got id=%q err=%v", other.ID, err)
	}
}

// TestCancelledLegacyCounterKeepsRecoveredWindow pins the cancellation order
// against the lifecycle record: a cancelled id is terminal, so restating it can
// neither revive it nor end the recovered window. The revision history the legacy
// counter's expiry is recovered from stays behind with the terminal record.
func TestCancelledLegacyCounterKeepsRecoveredWindow(t *testing.T) {
	ctx := context.Background()
	runtimes := newRuntimeStub()
	svc := newTestService(t, Options{Runtimes: runtimes})
	agentID := "agent_budget_recancel_legacy"
	putBudgetAgent(t, svc, agentID)
	subscription := subscribeNewSession(t, svc, agentID, model.Subscription{
		App:          "github",
		LaunchBudget: &model.LaunchBudget{Limit: 1, Window: "24h"},
	})

	ingestGithubPush(t, svc)
	waitForCreations(t, runtimes, 1)

	// The counter is legacy - no stored expiry - and its day-long window still
	// runs with the one launch it already spent.
	stale := time.Now().UTC().Add(-2 * time.Hour)
	if _, err := svc.db.Exec(`
		UPDATE launch_budget_counters SET window_start = ?, expires_at = NULL WHERE subscription_id = ?
	`, stale, subscription.ID); err != nil {
		t.Fatalf("failed to age the legacy counter: %v", err)
	}

	if err := svc.CancelSubscription(ctx, subscription.ID); err != nil {
		t.Fatalf("failed to cancel subscription: %v", err)
	}
	edited := subscription
	edited.LaunchBudget = &model.LaunchBudget{Limit: 1, Window: "1ns"}
	restated, err := svc.CreateSubscription(ctx, edited)
	if err != nil {
		t.Fatalf("restating the cancelled id must be accepted as a no-op: %v", err)
	}
	if restated.Status != model.SubscriptionStatusCancelled {
		t.Fatalf("a shorter window restated under the same id must not revive it, got %q", restated.Status)
	}

	ingestGithubPush(t, svc)
	if triggers, err := svc.Triggers(ctx, agentID); err != nil || len(triggers) != 1 {
		t.Fatalf("a cancelled subscription must never launch again, got %+v (err %v)", triggers, err)
	}
	if got := len(runtimes.creationRequests()); got != 1 {
		t.Fatalf("the recovered 24h window may not admit a launch after the rebuild, got %d", got)
	}
	var used int
	if err := svc.db.QueryRow(`SELECT count FROM launch_budget_counters WHERE subscription_id = ?`, subscription.ID).Scan(&used); err != nil {
		t.Fatalf("failed to read the legacy counter: %v", err)
	}
	if used != 1 {
		t.Fatalf("cancel must keep the recovered window's usage, got %d", used)
	}
}
