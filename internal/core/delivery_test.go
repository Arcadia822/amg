package core

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

// deliveryPolicy builds a policy with one tumbling window and no quiet period.
func deliveryPolicy(windowSeconds int) *model.DeliveryPolicy {
	return &model.DeliveryPolicy{WindowSeconds: windowSeconds}
}

// registerTestAgent creates the stable Agent identity a configuration-written
// new-session subscription needs, with the launch context resolved setup inherits.
func registerTestAgent(t *testing.T, svc *Service, id string) {
	t.Helper()
	if err := svc.PutAgent(context.Background(), model.Subscriber{ID: id, Title: id}, model.AgentSettings{
		Runtime: testRuntimeID, Harness: "omp", Workspace: "/tmp/" + id,
	}); err != nil {
		t.Fatalf("failed to register agent %s: %v", id, err)
	}
}

// dndAround builds a quiet period offset from now in UTC.
func dndAround(now time.Time, startOffset, endOffset time.Duration) *model.DNDWindow {
	return &model.DNDWindow{
		Start: now.Add(startOffset).UTC().Format("15:04"),
		End:   now.Add(endOffset).UTC().Format("15:04"),
		TZ:    "UTC",
	}
}

// waitDeliveryOutcome waits until the subscription's latest window reached one of
// the given terminal states. It never calls the sweep itself: the scheduler tick is
// what must advance the window.
func waitDeliveryOutcome(t *testing.T, svc *Service, ownerID, subscriptionID string, want ...string) model.Subscription {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		subs, err := svc.Subscriptions(context.Background(), ownerID)
		if err == nil {
			for _, sub := range subs {
				if sub.ID != subscriptionID || sub.Delivery == nil {
					continue
				}
				for _, state := range want {
					if sub.Delivery.State == state {
						return sub
					}
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("subscription %s never reached %v before the deadline", subscriptionID, want)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// waitCreationRequests waits for the consumer-observable fact behind a window: the
// Runtime was actually asked to create the session. A window's decision commits
// (state=dispatched) before the creation request is sent on its delivery goroutine,
// so a count read right after the state is a race with the consumer, not a fact
// about the gateway. A count above want is never a race - it is a second creation -
// so it fails immediately instead of being waited out.
func waitCreationRequests(t *testing.T, runtimes *stubRuntimes, want int) []model.RuntimeCreateRequest {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		requests := runtimes.creationRequests()
		if len(requests) > want {
			t.Fatalf("expected %d creation requests, got %d", want, len(requests))
		}
		if len(requests) == want {
			return requests
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected %d creation requests, got %d", want, len(requests))
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// ingestDeliveryEvents admits n matching github events and returns their ids.
func ingestDeliveryEvents(t *testing.T, svc *Service, n int) []string {
	t.Helper()
	ids := make([]string, 0, n)
	for range n {
		event, err := svc.Ingest(context.Background(), model.Event{
			AppID:   "github",
			Type:    "push",
			Summary: model.Summary{Title: "Push", Body: "watch"},
			Data:    json.RawMessage(`{"action":"opened"}`),
		})
		if err != nil {
			t.Fatalf("failed to ingest event: %v", err)
		}
		ids = append(ids, event.ID)
	}
	return ids
}

// TestDeliveryWindowAggregatesOneWakeWithEveryID proves the product contract of one
// window: several matching events produce exactly one wake, that wake names every
// original event, and each original event keeps its own read state and can still be
// opened on its own.
func TestDeliveryWindowAggregatesOneWakeWithEveryID(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, Options{})
	session, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_window", Title: "Window"})
	if err != nil {
		t.Fatalf("failed to register session: %v", err)
	}
	sub := subscribeInSession(t, svc, session.ID, model.Subscription{
		App: "github", EnableNotify: true, DeliveryPolicy: deliveryPolicy(1),
	})

	wake := make(chan *model.Notification, 1)
	go func() {
		notification, waitErr := svc.Wait(ctx, session.ID, 5*time.Second)
		if waitErr != nil {
			wake <- nil
			return
		}
		wake <- notification
	}()
	time.Sleep(50 * time.Millisecond)

	ids := ingestDeliveryEvents(t, svc, 3)
	// Admission alone must not wake: a windowed subscription defers its one wake.
	select {
	case early := <-wake:
		t.Fatalf("a windowed subscription must not wake at admission, got %+v", early)
	case <-time.After(150 * time.Millisecond):
	}
	if early, err := svc.Notifications(ctx, session.ID); err != nil || len(early) != 0 {
		t.Fatalf("admission must not create a notification for a window, got %+v (err %v)", early, err)
	}

	var notification *model.Notification
	select {
	case notification = <-wake:
	case <-time.After(5 * time.Second):
		t.Fatalf("the window never woke the session")
	}
	if notification == nil {
		t.Fatalf("expected exactly one aggregated wake, got none")
	}
	for _, id := range ids {
		if !strings.Contains(notification.Summary.Body, id) {
			t.Fatalf("the aggregate wake must name every original event %s, got %q", id, notification.Summary.Body)
		}
	}
	if !strings.Contains(notification.Summary.Title, "3 条事件") {
		t.Fatalf("expected a deterministic aggregate title, got %q", notification.Summary.Title)
	}
	stored, err := svc.Notifications(ctx, session.ID)
	if err != nil || len(stored) != 1 {
		t.Fatalf("expected exactly one stored notification for the window, got %d (err %v)", len(stored), err)
	}

	// Every event keeps its own read state and is openable on its own.
	page, err := svc.Events(ctx, session.ID, "github", "", 10)
	if err != nil || len(page.Events) != 3 {
		t.Fatalf("expected three visible events, got %d (err %v)", len(page.Events), err)
	}
	for _, row := range page.Events {
		if row.State.Seen || !row.State.Notify {
			t.Fatalf("a windowed event must stay an independent unread notify badge, got %+v", row.State)
		}
	}
	if _, err := svc.Detail(ctx, session.ID, ids[0], true); err != nil {
		t.Fatalf("failed to open one windowed event: %v", err)
	}
	page, err = svc.Events(ctx, session.ID, "github", "", 10)
	if err != nil {
		t.Fatalf("failed to re-read events: %v", err)
	}
	for _, row := range page.Events {
		wantSeen := row.ID == ids[0]
		if row.State.Seen != wantSeen {
			t.Fatalf("opening one event must not mark its siblings: %s seen=%v want %v", row.ID, row.State.Seen, wantSeen)
		}
	}

	decided := waitDeliveryOutcome(t, svc, session.ID, sub.ID, model.DeliveryBatchDispatched)
	if decided.Delivery.EventCount != 3 {
		t.Fatalf("expected the window to report three collected events, got %+v", decided.Delivery)
	}
}

// TestDeliveryQuietSemantics pins the quiet-period math the wake decision rests on:
// wall-clock HH:MM in an explicit zone, half-open at both ends, and a start after the
// end crossing midnight.
func TestDeliveryQuietSemantics(t *testing.T) {
	shanghai, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Fatalf("failed to load the test zone: %v", err)
	}
	crossing := &model.DeliveryPolicy{DND: &model.DNDWindow{Start: "22:00", End: "08:00", TZ: "Asia/Shanghai"}}
	daytime := &model.DeliveryPolicy{DND: &model.DNDWindow{Start: "09:00", End: "17:00", TZ: "Asia/Shanghai"}}
	for _, tc := range []struct {
		name  string
		at    time.Time
		quiet bool
	}{
		{"crossing start is quiet", time.Date(2026, 3, 1, 22, 0, 0, 0, shanghai), true},
		{"crossing before midnight", time.Date(2026, 3, 1, 23, 59, 0, 0, shanghai), true},
		{"crossing after midnight", time.Date(2026, 3, 2, 0, 30, 0, 0, shanghai), true},
		{"crossing end is awake", time.Date(2026, 3, 2, 8, 0, 0, 0, shanghai), false},
		{"crossing outside", time.Date(2026, 3, 2, 12, 0, 0, 0, shanghai), false},
		{"daytime inside", time.Date(2026, 3, 1, 12, 0, 0, 0, shanghai), true},
		{"daytime end is awake", time.Date(2026, 3, 1, 17, 0, 0, 0, shanghai), false},
		{"daytime before start", time.Date(2026, 3, 1, 8, 59, 0, 0, shanghai), false},
	} {
		policy := crossing
		if strings.HasPrefix(tc.name, "daytime") {
			policy = daytime
		}
		if got := deliveryQuiet(policy, tc.at); got != tc.quiet {
			t.Fatalf("%s: quiet=%v want %v", tc.name, got, tc.quiet)
		}
	}
	// The same instant must be judged in the zone, not in the host's local time.
	if !deliveryQuiet(crossing, time.Date(2026, 3, 1, 15, 0, 0, 0, time.UTC)) {
		t.Fatalf("23:00 Shanghai stored as 15:00Z must be quiet")
	}
	if deliveryQuiet(nil, time.Now()) || deliveryQuiet(&model.DeliveryPolicy{}, time.Now()) {
		t.Fatalf("a policy without a quiet period is never quiet")
	}
}

// TestDeliveryWindowDueOutsideDNDDispatchesOnce proves the explicit awake case: a
// window whose due instant is outside the quiet period wakes exactly once.
func TestDeliveryWindowDueOutsideDNDDispatchesOnce(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, Options{})
	session, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_awake", Title: "Awake"})
	if err != nil {
		t.Fatalf("failed to register session: %v", err)
	}
	now := time.Now()
	sub := subscribeInSession(t, svc, session.ID, model.Subscription{
		App: "github", EnableNotify: true,
		DeliveryPolicy: &model.DeliveryPolicy{WindowSeconds: 1, DND: dndAround(now, 2*time.Hour, 4*time.Hour)},
	})

	ids := ingestDeliveryEvents(t, svc, 2)
	decided := waitDeliveryOutcome(t, svc, session.ID, sub.ID, model.DeliveryBatchDispatched)
	if decided.Delivery.BlockedReason != "" {
		t.Fatalf("a window due outside the quiet period must wake, got %+v", decided.Delivery)
	}
	notifications, err := svc.Notifications(ctx, session.ID)
	if err != nil || len(notifications) != 1 {
		t.Fatalf("expected exactly one aggregated notification, got %d (err %v)", len(notifications), err)
	}
	for _, id := range ids {
		if !strings.Contains(notifications[0].Summary.Body, id) {
			t.Fatalf("the wake must name %s, got %q", id, notifications[0].Summary.Body)
		}
	}
}

// TestDeliveryWindowDNDBlocksAndNeverBackfills proves the default quiet semantics: a
// window that comes due inside quiet hours never wakes, stays visibly blocked with
// its reason, keeps every event as a badge, and is not delivered later.
func TestDeliveryWindowDNDBlocksAndNeverBackfills(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, Options{})
	session, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_quiet", Title: "Quiet"})
	if err != nil {
		t.Fatalf("failed to register session: %v", err)
	}
	now := time.Now()
	sub := subscribeInSession(t, svc, session.ID, model.Subscription{
		App: "github", EnableNotify: true,
		DeliveryPolicy: &model.DeliveryPolicy{WindowSeconds: 1, DND: dndAround(now, -2*time.Hour, 2*time.Hour)},
	})

	ids := ingestDeliveryEvents(t, svc, 2)
	blocked := waitDeliveryOutcome(t, svc, session.ID, sub.ID, model.DeliveryBatchBlocked)
	if !strings.Contains(blocked.Delivery.BlockedReason, "免打扰") {
		t.Fatalf("a quiet window must state its quiet reason, got %+v", blocked.Delivery)
	}
	if blocked.Delivery.EventCount != len(ids) {
		t.Fatalf("the blocked window keeps every collected event, got %+v", blocked.Delivery)
	}

	// Nothing woke and nothing is injected later by another sweep.
	if notification, err := svc.Wait(ctx, session.ID, 500*time.Millisecond); err != nil || notification != nil {
		t.Fatalf("a quiet window must not wake a waiter, got %+v (err %v)", notification, err)
	}
	svc.sweepDeliveryBatches(ctx)
	if notifications, err := svc.Notifications(ctx, session.ID); err != nil || len(notifications) != 0 {
		t.Fatalf("a blocked window is never backfilled, got %+v (err %v)", notifications, err)
	}
	page, err := svc.Events(ctx, session.ID, "github", "", 10)
	if err != nil || len(page.Events) != len(ids) {
		t.Fatalf("events must stay visible while quiet, got %d (err %v)", len(page.Events), err)
	}
	for _, row := range page.Events {
		if row.State.Seen {
			t.Fatalf("a quiet period must not change read state, got %+v", row.State)
		}
	}
}

// TestDeliveryQuietSuppressesImmediateWake proves the non-windowed quiet path: the
// notification exists as a visible surface, but no waiter is woken, and the wake is
// never injected later.
func TestDeliveryQuietSuppressesImmediateWake(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, Options{})
	session, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_quiet_immediate", Title: "Quiet Immediate"})
	if err != nil {
		t.Fatalf("failed to register session: %v", err)
	}
	now := time.Now()
	subscribeInSession(t, svc, session.ID, model.Subscription{
		App: "github", EnableNotify: true,
		DeliveryPolicy: &model.DeliveryPolicy{DND: dndAround(now, -1*time.Hour, 1*time.Hour)},
	})

	ingestDeliveryEvents(t, svc, 1)
	if notification, err := svc.Wait(ctx, session.ID, 400*time.Millisecond); err != nil || notification != nil {
		t.Fatalf("a quiet period must not wake, got %+v (err %v)", notification, err)
	}
	notifications, err := svc.Notifications(ctx, session.ID)
	if err != nil || len(notifications) != 1 {
		t.Fatalf("the notification surface stays visible during a quiet period, got %d (err %v)", len(notifications), err)
	}
	page, err := svc.Events(ctx, session.ID, "github", "", 10)
	if err != nil || len(page.Events) != 1 || page.Events[0].State.Seen {
		t.Fatalf("the badge stays unread during a quiet period, got %+v (err %v)", page.Events, err)
	}
}

// TestDeliveryQuietBlocksNewSessionLaunch proves a quiet period starts no session
// and records why on the visible trigger surface.
func TestDeliveryQuietBlocksNewSessionLaunch(t *testing.T) {
	ctx := context.Background()
	runtimes := newRuntimeStub()
	svc := newTestService(t, Options{Runtimes: runtimes})
	registerTestAgent(t, svc, "agent_quiet_launch")
	now := time.Now()
	sub := subscribeNewSession(t, svc, "agent_quiet_launch", model.Subscription{
		App:            "github",
		DeliveryPolicy: &model.DeliveryPolicy{DND: dndAround(now, -1*time.Hour, 1*time.Hour)},
	})

	ingestDeliveryEvents(t, svc, 1)
	if got := len(runtimes.creationRequests()); got != 0 {
		t.Fatalf("a quiet period must start no session, got %d creation requests", got)
	}
	triggers, err := svc.Triggers(ctx, sub.OwnerID)
	if err != nil || len(triggers) != 1 {
		t.Fatalf("expected one visible trigger record, got %d (err %v)", len(triggers), err)
	}
	if triggers[0].Status != TriggerStatusFailed || !strings.Contains(triggers[0].Error, "免打扰") {
		t.Fatalf("a quiet refusal must be visible on the trigger, got %+v", triggers[0])
	}
}

// TestDeliveryWindowNewSessionOneLaunchNamesEveryID proves a windowed new-session
// subscription starts exactly one session for the whole window, from the frozen
// revision, and that the launched session sees every collected event.
func TestDeliveryWindowNewSessionOneLaunchNamesEveryID(t *testing.T) {
	ctx := context.Background()
	runtimes := newRuntimeStub()
	svc := newTestService(t, Options{Runtimes: runtimes})
	runtimes.mu.Lock()
	runtimes.createCb = registerOnTrigger(t, svc, "sess_window_launched")
	runtimes.mu.Unlock()
	registerTestAgent(t, svc, "agent_window_launch")
	sub := subscribeNewSession(t, svc, "agent_window_launch", model.Subscription{
		App: "github", DeliveryPolicy: deliveryPolicy(1),
		NewSessionSetup: &model.NewSessionSetup{
			Runtime: testRuntimeID, Harness: "omp", Workspace: "/tmp/window-ws", Instruction: "triage the window",
		},
	})

	ids := ingestDeliveryEvents(t, svc, 3)
	if got := len(runtimes.creationRequests()); got != 0 {
		t.Fatalf("a windowed subscription must not create at admission, got %d", got)
	}
	decided := waitDeliveryOutcome(t, svc, sub.OwnerID, sub.ID, model.DeliveryBatchDispatched)
	if decided.Delivery.EventCount != 3 {
		t.Fatalf("expected three collected events, got %+v", decided.Delivery)
	}
	// The decision commits before its creation request leaves on the delivery
	// goroutine, so the consumer's own fact - exactly one real create call - is what
	// this waits for; an over-count is a second creation and fails immediately.
	requests := waitCreationRequests(t, runtimes, 1)
	request := requests[0]
	for _, id := range ids {
		if !strings.Contains(request.Instruction, id) {
			t.Fatalf("the creation instruction must name %s, got %q", id, request.Instruction)
		}
	}
	if !strings.Contains(request.Instruction, "triage the window") {
		t.Fatalf("the frozen subscription instruction must be preserved, got %q", request.Instruction)
	}
	triggers, err := svc.Triggers(ctx, sub.OwnerID)
	if err != nil || len(triggers) != 1 {
		t.Fatalf("expected exactly one trigger for the window, got %d (err %v)", len(triggers), err)
	}
	if triggers[0].BatchID == "" || triggers[0].EventID != ids[len(ids)-1] {
		t.Fatalf("the trigger must identify its window and its last event, got %+v", triggers[0])
	}
	// The trigger is recorded before the Runtime's session registers itself; the
	// association is a separate fact, so wait for it instead of racing the callback.
	deadline := time.Now().Add(3 * time.Second)
	for {
		launched, err := svc.Events(ctx, "sess_window_launched", "github", "", 10)
		if err == nil && len(launched.Events) == 3 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the launched session must see every collected event, got %d (err %v)", len(launched.Events), err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestDeliveryWindowCancelDoesNotDispatch proves a cancelled plan never wakes: the
// window is visibly blocked instead of delivered after its end.
func TestDeliveryWindowCancelDoesNotDispatch(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, Options{})
	session, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_cancel_window", Title: "Cancel"})
	if err != nil {
		t.Fatalf("failed to register session: %v", err)
	}
	sub := subscribeInSession(t, svc, session.ID, model.Subscription{
		App: "github", EnableNotify: true, DeliveryPolicy: deliveryPolicy(1),
	})
	ingestDeliveryEvents(t, svc, 2)
	if err := svc.Unsubscribe(ctx, session.ID, sub.ID); err != nil {
		t.Fatalf("failed to cancel the subscription: %v", err)
	}
	time.Sleep(1200 * time.Millisecond)
	svc.sweepDeliveryBatches(ctx)
	if notifications, err := svc.Notifications(ctx, session.ID); err != nil || len(notifications) != 0 {
		t.Fatalf("a cancelled subscription must not deliver its window, got %+v (err %v)", notifications, err)
	}
	var state, reason string
	if err := svc.db.QueryRow(`SELECT state, blocked_reason FROM delivery_batches WHERE subscription_id = ?`, sub.ID).Scan(&state, &reason); err != nil {
		t.Fatalf("failed to read the cancelled window: %v", err)
	}
	if state != model.DeliveryBatchBlocked || !strings.Contains(reason, "取消") {
		t.Fatalf("expected a blocked window with the cancel reason, got %s %q", state, reason)
	}
}

// TestDeliveryWindowSessionEndDoesNotDispatch proves ending the owner session stops
// its window instead of waking a session that no longer exists.
func TestDeliveryWindowSessionEndDoesNotDispatch(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, Options{})
	session, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_end_window", Title: "End"})
	if err != nil {
		t.Fatalf("failed to register session: %v", err)
	}
	sub := subscribeInSession(t, svc, session.ID, model.Subscription{
		App: "github", EnableNotify: true, DeliveryPolicy: deliveryPolicy(1),
	})
	ingestDeliveryEvents(t, svc, 2)
	if err := svc.EndSession(ctx, session.ID); err != nil {
		t.Fatalf("failed to end the session: %v", err)
	}
	time.Sleep(1200 * time.Millisecond)
	svc.sweepDeliveryBatches(ctx)
	if notifications, err := svc.Notifications(ctx, session.ID); err != nil || len(notifications) != 0 {
		t.Fatalf("an ended session must not be woken by its window, got %+v (err %v)", notifications, err)
	}
	var state string
	if err := svc.db.QueryRow(`SELECT state FROM delivery_batches WHERE subscription_id = ?`, sub.ID).Scan(&state); err != nil {
		t.Fatalf("failed to read the ended window: %v", err)
	}
	if state != model.DeliveryBatchBlocked {
		t.Fatalf("expected the window to be blocked by the session end, got %s", state)
	}
}

// TestDeliveryWindowRevisionFrozen proves a policy edit governs only later events: the
// open window keeps the revision and policy it opened under, and the new revision
// starts its own behavior.
func TestDeliveryWindowRevisionFrozen(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, Options{})
	session, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_revision", Title: "Revision"})
	if err != nil {
		t.Fatalf("failed to register session: %v", err)
	}
	sub := subscribeInSession(t, svc, session.ID, model.Subscription{
		App: "github", EnableNotify: true, DeliveryPolicy: deliveryPolicy(2),
	})
	windowIDs := ingestDeliveryEvents(t, svc, 2)

	// Turn aggregation off: the new revision applies to events received afterwards.
	updated := subscribeInSession(t, svc, session.ID, model.Subscription{
		ID: sub.ID, App: "github", EnableNotify: true,
	})
	if updated.ID != sub.ID {
		t.Fatalf("expected the same subscription id, got %q", updated.ID)
	}
	immediateIDs := ingestDeliveryEvents(t, svc, 1)
	immediate, err := svc.Notifications(ctx, session.ID)
	if err != nil || len(immediate) != 1 {
		t.Fatalf("the second revision must notify immediately, got %d (err %v)", len(immediate), err)
	}
	if immediate[0].EventID != immediateIDs[0] {
		t.Fatalf("the immediate notification must belong to its own event, got %+v", immediate[0])
	}

	decided := waitDeliveryOutcome(t, svc, session.ID, sub.ID, model.DeliveryBatchDispatched)
	if decided.Delivery.EventCount != 2 {
		t.Fatalf("the open window keeps only its own events, got %+v", decided.Delivery)
	}
	notifications, err := svc.Notifications(ctx, session.ID)
	if err != nil || len(notifications) != 2 {
		t.Fatalf("expected the window notification plus the immediate one, got %d (err %v)", len(notifications), err)
	}
	var windowNotification *model.Notification
	for i := range notifications {
		if strings.Contains(notifications[i].Summary.Body, windowIDs[0]) {
			windowNotification = &notifications[i]
		}
	}
	if windowNotification == nil {
		t.Fatalf("expected one notification naming the frozen window events, got %+v", notifications)
	}
	for _, id := range windowIDs {
		if !strings.Contains(windowNotification.Summary.Body, id) {
			t.Fatalf("the frozen window must name %s, got %q", id, windowNotification.Summary.Body)
		}
	}
	if strings.Contains(windowNotification.Summary.Body, immediateIDs[0]) {
		t.Fatalf("the frozen window must not absorb the later event %s", immediateIDs[0])
	}
}

// TestDeliveryWindowRestartRecoversDueOnce proves restart reconciliation: a window
// that came due while the gateway was down is delivered once with its original ids,
// and a second restart adds nothing.
func TestDeliveryWindowRestartRecoversDueOnce(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	first, err := New(ctx, Options{DataDir: dir})
	if err != nil {
		t.Fatalf("failed to create the first service: %v", err)
	}
	session, err := first.RegisterSession(ctx, model.Subscriber{ID: "sess_restart_window", Title: "Restart"})
	if err != nil {
		t.Fatalf("failed to register session: %v", err)
	}
	sub := subscribeInSession(t, first, session.ID, model.Subscription{
		App: "github", EnableNotify: true, DeliveryPolicy: deliveryPolicy(1),
	})
	ids := ingestDeliveryEvents(t, first, 3)
	if err := first.Close(); err != nil {
		t.Fatalf("failed to close the first service: %v", err)
	}
	// The window ends while nothing is running.
	time.Sleep(1200 * time.Millisecond)

	second, err := New(ctx, Options{DataDir: dir})
	if err != nil {
		t.Fatalf("failed to restart the service: %v", err)
	}
	defer second.Close()
	decided := waitDeliveryOutcome(t, second, session.ID, sub.ID, model.DeliveryBatchDispatched)
	if decided.Delivery.EventCount != 3 {
		t.Fatalf("the recovered window keeps its collected ids, got %+v", decided.Delivery)
	}
	notifications, err := second.Notifications(ctx, session.ID)
	if err != nil || len(notifications) != 1 {
		t.Fatalf("a restart delivers the due window once, got %d (err %v)", len(notifications), err)
	}
	for _, id := range ids {
		if !strings.Contains(notifications[0].Summary.Body, id) {
			t.Fatalf("the recovered wake must name %s, got %q", id, notifications[0].Summary.Body)
		}
	}

	// A second restart has nothing left to deliver.
	if err := second.Close(); err != nil {
		t.Fatalf("failed to close the second service: %v", err)
	}
	third, err := New(ctx, Options{DataDir: dir})
	if err != nil {
		t.Fatalf("failed to restart the service twice: %v", err)
	}
	defer third.Close()
	time.Sleep(1300 * time.Millisecond)
	notifications, err = third.Notifications(ctx, session.ID)
	if err != nil || len(notifications) != 1 {
		t.Fatalf("a second restart must not deliver the window again, got %d (err %v)", len(notifications), err)
	}
}

// TestDeliveryWindowRecoveryBlocksUnindexedWindow proves a recovered admission never
// re-fires a wake: the window it joins is visibly blocked instead.
func TestDeliveryWindowRecoveryBlocksUnindexedWindow(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, Options{})
	session, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_recovery_window", Title: "Recovery"})
	if err != nil {
		t.Fatalf("failed to register session: %v", err)
	}
	event, err := svc.Ingest(ctx, model.Event{
		AppID: "github", Type: "push", Summary: model.Summary{Title: "Push", Body: "recover"},
	})
	if err != nil {
		t.Fatalf("failed to ingest event: %v", err)
	}
	policyJSON := `{"window-seconds":1}`
	tx, err := svc.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("failed to begin tx: %v", err)
	}
	batchID, err := appendDeliveryEventTx(ctx, tx, deliverySubscription{
		ID: "sub_recovered", Revision: 1, Mode: model.SubscriptionModeInSession,
		OwnerID: session.ID, AppID: "github", Notify: true,
		Policy: &model.DeliveryPolicy{WindowSeconds: 1}, PolicyJSON: policyJSON,
	}, event, true)
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("failed to append the recovered event: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("failed to commit the recovered window: %v", err)
	}
	var state, reason string
	if err := svc.db.QueryRow(`SELECT state, blocked_reason FROM delivery_batches WHERE id = ?`, batchID).Scan(&state, &reason); err != nil {
		t.Fatalf("failed to read the recovered window: %v", err)
	}
	if state != model.DeliveryBatchBlocked || !strings.Contains(reason, "重启恢复") {
		t.Fatalf("a recovered window must be blocked with its reason, got %s %q", state, reason)
	}
}

// TestDeliveryWindowBudgetChargesOncePerBatch proves the unified launch budget: one
// window charges one launch, and a later window refused by the exhausted budget is
// visibly blocked with its reason instead of waiting for a replay.
func TestDeliveryWindowBudgetChargesOncePerBatch(t *testing.T) {
	runtimes := newRuntimeStub()
	svc := newTestService(t, Options{Runtimes: runtimes})
	registerTestAgent(t, svc, "agent_window_budget")
	sub := subscribeNewSession(t, svc, "agent_window_budget", model.Subscription{
		App: "github", DeliveryPolicy: deliveryPolicy(1),
		NewSessionSetup: &model.NewSessionSetup{Harness: "omp", Workspace: "/tmp/window-budget", Instruction: "triage"},
		LaunchBudget:    &model.LaunchBudget{Limit: 1, Window: "1h"},
	})

	ingestDeliveryEvents(t, svc, 2)
	waitDeliveryOutcome(t, svc, sub.OwnerID, sub.ID, model.DeliveryBatchDispatched)
	// The charge is one real creation call; wait for that consumer fact instead of
	// reading the counter while the delivery goroutine may not have run yet.
	waitCreationRequests(t, runtimes, 1)

	// The next window is refused by the already spent window.
	time.Sleep(1100 * time.Millisecond)
	ingestDeliveryEvents(t, svc, 1)
	blocked := waitDeliveryOutcome(t, svc, sub.OwnerID, sub.ID, model.DeliveryBatchBlocked)
	if !strings.Contains(blocked.Delivery.BlockedReason, "launch budget exhausted") {
		t.Fatalf("an exhausted budget must state its refusal, got %+v", blocked.Delivery)
	}
	if got := len(runtimes.creationRequests()); got != 1 {
		t.Fatalf("a refused window must start nothing, got %d creation requests", got)
	}
}

// TestDeliveryBatchDueIsClaimedAtMostOnce drives the claim directly: two concurrent
// claims of the same window yield one dispatch.
func TestDeliveryBatchDueIsClaimedAtMostOnce(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, Options{})
	session, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_claim", Title: "Claim"})
	if err != nil {
		t.Fatalf("failed to register session: %v", err)
	}
	sub := subscribeInSession(t, svc, session.ID, model.Subscription{
		App: "github", EnableNotify: true, DeliveryPolicy: deliveryPolicy(1),
	})
	ingestDeliveryEvents(t, svc, 1)

	// Unbind the sweep so this test owns the only claim: the scheduler keeps an
	// occurrence pending for an owner without a bound handler instead of consuming it.
	svc.mu.Lock()
	delete(svc.scheduleHandlers, deliverySchedulerOwner)
	svc.mu.Unlock()
	time.Sleep(1200 * time.Millisecond)

	subs, err := svc.Subscriptions(ctx, session.ID)
	if err != nil || len(subs) != 1 || subs[0].Delivery == nil {
		t.Fatalf("expected a visible window, got %+v (err %v)", subs, err)
	}
	if subs[0].ID != sub.ID {
		t.Fatalf("expected the window of the stored subscription, got %q", subs[0].ID)
	}
	batchID := subs[0].Delivery.ID
	first, err := svc.claimDeliveryBatch(ctx, batchID)
	if err != nil || !first {
		t.Fatalf("the first claim must win, got %v (err %v)", first, err)
	}
	second, err := svc.claimDeliveryBatch(ctx, batchID)
	if err != nil || second {
		t.Fatalf("a second claim must lose, got %v (err %v)", second, err)
	}
	// A claimed window is finished exactly once.
	svc.finishDeliveryBatch(ctx, batchID)
	svc.finishDeliveryBatch(ctx, batchID)
	notifications, err := svc.Notifications(ctx, session.ID)
	if err != nil || len(notifications) != 1 {
		t.Fatalf("expected exactly one notification after the claim, got %d (err %v)", len(notifications), err)
	}
}

// TestDeliveryDisableBlocksOpenWindow proves a disabled subscription cannot keep
// collecting or dispatch after it is enabled again: the write that stores
// enabled=false also closes the window it already opened, visibly.
func TestDeliveryDisableBlocksOpenWindow(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, Options{})
	session, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_disable_window", Title: "Disable"})
	if err != nil {
		t.Fatalf("failed to register session: %v", err)
	}
	sub := subscribeInSession(t, svc, session.ID, model.Subscription{
		App: "github", EnableNotify: true, DeliveryPolicy: deliveryPolicy(2),
	})
	ingestDeliveryEvents(t, svc, 1)

	update := func(enabled bool) {
		t.Helper()
		if _, err := svc.CreateSubscription(ctx, model.Subscription{
			ID: sub.ID, Mode: model.SubscriptionModeInSession, OwnerID: session.ID,
			App: "github", EnableNotify: true, Enabled: enabled, DeliveryPolicy: deliveryPolicy(2),
		}); err != nil {
			t.Fatalf("failed to update the subscription: %v", err)
		}
	}
	update(false)
	blocked := waitDeliveryOutcome(t, svc, session.ID, sub.ID, model.DeliveryBatchBlocked)
	if !strings.Contains(blocked.Delivery.BlockedReason, "禁用") || blocked.Delivery.EventCount != 1 {
		t.Fatalf("disabling must block the open window with its reason, got %+v", blocked.Delivery)
	}

	// Re-enabling starts a new revision but must not revive the blocked window.
	update(true)
	time.Sleep(2500 * time.Millisecond)
	svc.sweepDeliveryBatches(ctx)
	if notifications, err := svc.Notifications(ctx, session.ID); err != nil || len(notifications) != 0 {
		t.Fatalf("a window collected while disabled must never dispatch, got %+v (err %v)", notifications, err)
	}
}

// TestDeliveryTerminalSubscriptionKeepsItsWindowLifetime proves window identity
// under the terminal contract: cancelling closes the subscription lifetime, so a
// later configuration write under the same id is accepted and bumps the revision
// but keeps the cancelled fact, the generation and the window that lifetime already
// opened - it never collects or dispatches again. A new subscription id is the
// documented way to another lifetime; it mints its own generation and owns its own
// window.
func TestDeliveryTerminalSubscriptionKeepsItsWindowLifetime(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, Options{})
	session, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_recreate_window", Title: "Recreate"})
	if err != nil {
		t.Fatalf("failed to register session: %v", err)
	}
	alignDeliveryWindow(2 * time.Second)
	sub := subscribeInSession(t, svc, session.ID, model.Subscription{
		App: "github", EnableNotify: true, DeliveryPolicy: deliveryPolicy(2),
	})
	var firstGeneration string
	if err := svc.db.QueryRow(`SELECT generation FROM subscriptions WHERE id = ?`, sub.ID).Scan(&firstGeneration); err != nil || firstGeneration == "" {
		t.Fatalf("the subscription must own a server generation, got %q (err %v)", firstGeneration, err)
	}
	cancelledIDs := ingestDeliveryEvents(t, svc, 1)
	if err := svc.Unsubscribe(ctx, session.ID, sub.ID); err != nil {
		t.Fatalf("failed to cancel the subscription: %v", err)
	}

	// The management API accepts and preserves the public created_at, so a caller is
	// free to replay every field of the cancelled record. The write is accepted and
	// the revision moves, and the terminal fact still wins: this row is a closed
	// lifetime, not a template for a second one under the same id.
	restated, err := svc.CreateSubscription(ctx, model.Subscription{
		ID: sub.ID, Mode: model.SubscriptionModeInSession, OwnerID: session.ID,
		CreatedAt: sub.CreatedAt, App: "github", EnableNotify: true, Enabled: true,
		DeliveryPolicy: deliveryPolicy(2),
	})
	if err != nil {
		t.Fatalf("a configuration write on a terminal record must be accepted: %v", err)
	}
	if restated.Status != model.SubscriptionStatusCancelled {
		t.Fatalf("a configuration write must not revive a cancelled record, got %+v", restated)
	}
	var storedStatus, storedGeneration string
	if err := svc.db.QueryRow(`SELECT status, generation FROM subscriptions WHERE id = ?`, sub.ID).Scan(&storedStatus, &storedGeneration); err != nil {
		t.Fatalf("failed to read the cancelled record: %v", err)
	}
	if storedStatus != model.SubscriptionStatusCancelled || storedGeneration != firstGeneration {
		t.Fatalf("the restated write must leave the cancelled lifetime's generation untouched, got %s %q", storedStatus, storedGeneration)
	}

	// A new id is the documented way to start another lifetime; it gets its own
	// generation and its own window, and it never inherits the cancelled one.
	replacement := subscribeInSession(t, svc, session.ID, model.Subscription{
		App: "github", EnableNotify: true, DeliveryPolicy: deliveryPolicy(2),
	})
	if replacement.ID == sub.ID {
		t.Fatalf("the replacement must be a new subscription id, got %q", replacement.ID)
	}
	var secondGeneration string
	if err := svc.db.QueryRow(`SELECT generation FROM subscriptions WHERE id = ?`, replacement.ID).Scan(&secondGeneration); err != nil || secondGeneration == "" {
		t.Fatalf("the new subscription must own a generation, got %q (err %v)", secondGeneration, err)
	}
	if secondGeneration == firstGeneration {
		t.Fatalf("a new subscription must not reuse the cancelled generation %q", firstGeneration)
	}
	deliveredIDs := ingestDeliveryEvents(t, svc, 1)

	decided := waitDeliveryOutcome(t, svc, session.ID, replacement.ID, model.DeliveryBatchDispatched)
	if decided.Delivery.EventCount != 1 {
		t.Fatalf("the new subscription must own its own one-event window, got %+v", decided.Delivery)
	}
	notifications, err := svc.Notifications(ctx, session.ID)
	if err != nil || len(notifications) != 1 {
		t.Fatalf("the new subscription must deliver its event once, got %d (err %v)", len(notifications), err)
	}
	if !strings.Contains(notifications[0].Summary.Body, deliveredIDs[0]) || strings.Contains(notifications[0].Summary.Body, cancelledIDs[0]) {
		t.Fatalf("the new window must carry only its own event, got %q", notifications[0].Summary.Body)
	}

	// Each lifetime keeps exactly its own window: the cancelled one stays blocked
	// with the event it collected, the new one is dispatched with its own event.
	windowState := func(id string) (string, string) {
		t.Helper()
		var state, idsJSON string
		if err := svc.db.QueryRow(`
			SELECT state, event_ids_json FROM delivery_batches WHERE subscription_id = ?
		`, id).Scan(&state, &idsJSON); err != nil {
			t.Fatalf("failed to read the window of %s: %v", id, err)
		}
		return state, idsJSON
	}
	if state, idsJSON := windowState(sub.ID); state != model.DeliveryBatchBlocked || !strings.Contains(idsJSON, cancelledIDs[0]) {
		t.Fatalf("the cancelled lifetime must keep its own blocked window, got %s %s", state, idsJSON)
	}
	if state, idsJSON := windowState(replacement.ID); state != model.DeliveryBatchDispatched || !strings.Contains(idsJSON, deliveredIDs[0]) {
		t.Fatalf("the new lifetime must own a dispatched window with its own event, got %s %s", state, idsJSON)
	}
}

// TestDeliveryWindowCreationCreditsOneDeliveryThenCloses pins the delivery counter
// ownership of the window path: one window decision is one creation request, so the
// sweep registers exactly one delivery credit for it. A credit settled without
// being taken is a negative WaitGroup counter (the delivery goroutine panics), and a
// credit taken without being settled keeps Close waiting forever - so the real
// sweep must dispatch once and Close must still return.
func TestDeliveryWindowCreationCreditsOneDeliveryThenCloses(t *testing.T) {
	runtimes := newRuntimeStub()
	svc := newTestService(t, Options{Runtimes: runtimes})
	registerTestAgent(t, svc, "agent_window_credit")
	sub := subscribeNewSession(t, svc, "agent_window_credit", model.Subscription{
		App: "github", DeliveryPolicy: deliveryPolicy(1),
		NewSessionSetup: &model.NewSessionSetup{
			Runtime: testRuntimeID, Harness: "omp", Workspace: "/tmp/window-credit", Instruction: "credit the window",
		},
	})
	alignDeliveryWindow(time.Second)
	ingestDeliveryEvents(t, svc, 2)

	waitDeliveryOutcome(t, svc, sub.OwnerID, sub.ID, model.DeliveryBatchDispatched)
	// One window is one real creation call: the helper waits for the consumer fact
	// and fails immediately on a second creation.
	waitCreationRequests(t, runtimes, 1)
	closed := make(chan error, 1)
	go func() { closed <- svc.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("Close must succeed after a window delivery, got %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Close must not wait on a window delivery credit that was never settled")
	}
}

// TestDeliveryWindowCreationSurvivesConcurrentClose races the same window decision
// with shutdown: whichever wins, the counter stays balanced - no negative counter
// panic, no second creation for the one window, and Close returns.
func TestDeliveryWindowCreationSurvivesConcurrentClose(t *testing.T) {
	runtimes := newRuntimeStub()
	svc := newTestService(t, Options{Runtimes: runtimes})
	registerTestAgent(t, svc, "agent_window_close")
	subscribeNewSession(t, svc, "agent_window_close", model.Subscription{
		App: "github", DeliveryPolicy: deliveryPolicy(1),
		NewSessionSetup: &model.NewSessionSetup{
			Runtime: testRuntimeID, Harness: "omp", Workspace: "/tmp/window-close",
		},
	})
	alignDeliveryWindow(time.Second)
	ingestDeliveryEvents(t, svc, 1)

	// The window is due one interval after the align; shutdown starts right as the
	// sweep can decide it.
	time.Sleep(1100 * time.Millisecond)
	closed := make(chan error, 1)
	go func() { closed <- svc.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("Close must succeed while a window decision races it, got %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Close must not wait on a window delivery credit that was never settled")
	}
	if got := len(runtimes.creationRequests()); got > 1 {
		t.Fatalf("one window may create at most once, got %d", got)
	}
}

// alignDeliveryWindow waits until just after an epoch-aligned window boundary so a
// test's events land in one fresh window instead of racing the previous one.
func alignDeliveryWindow(window time.Duration) {
	rem := time.Duration(time.Now().UnixNano() % int64(window))
	if rem < 0 {
		rem += window
	}
	if rem > 200*time.Millisecond {
		time.Sleep(window - rem + 100*time.Millisecond)
	}
}

// TestDeliveryWakeJudgesEveryMatchedPolicy proves that overlapping subscriptions are
// judged together: a quiet subscription created first must not suppress the wake of
// an awake subscription that also matches the same event.
func TestDeliveryWakeJudgesEveryMatchedPolicy(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, Options{})
	now := time.Now()
	quiet := func() model.Subscription {
		return model.Subscription{
			App: "github", EnableNotify: true,
			DeliveryPolicy: &model.DeliveryPolicy{DND: dndAround(now, -1*time.Hour, 1*time.Hour)},
		}
	}
	normal := func() model.Subscription {
		return model.Subscription{App: "github", EnableNotify: true}
	}
	quietFirst, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_quiet_first", Title: "Quiet First"})
	if err != nil {
		t.Fatalf("failed to register the first session: %v", err)
	}
	normalFirst, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_normal_first", Title: "Normal First"})
	if err != nil {
		t.Fatalf("failed to register the second session: %v", err)
	}
	subscribeInSession(t, svc, quietFirst.ID, quiet())
	subscribeInSession(t, svc, quietFirst.ID, normal())
	subscribeInSession(t, svc, normalFirst.ID, normal())
	subscribeInSession(t, svc, normalFirst.ID, quiet())

	type outcome struct {
		notification *model.Notification
		err          error
	}
	wait := func(sessionID string) chan outcome {
		ch := make(chan outcome, 1)
		go func() {
			notification, err := svc.Wait(ctx, sessionID, 3*time.Second)
			ch <- outcome{notification: notification, err: err}
		}()
		return ch
	}
	firstWait, secondWait := wait(quietFirst.ID), wait(normalFirst.ID)
	time.Sleep(50 * time.Millisecond)
	ingestDeliveryEvents(t, svc, 1)

	for name, ch := range map[string]chan outcome{"quiet subscription first": firstWait, "normal subscription first": secondWait} {
		select {
		case got := <-ch:
			if got.err != nil || got.notification == nil {
				t.Fatalf("%s: an awake matching subscription must wake the waiter, got %+v (err %v)", name, got.notification, got.err)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("%s: the waiter was never woken", name)
		}
	}
}
