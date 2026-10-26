package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/arcadia/amg/internal/model"
)

// lifecycleOptions keeps the scheduler floor below the deadlines these tests use
// while every other behavior stays the production one.
func lifecycleOptions(t *testing.T) Options {
	t.Helper()
	return Options{DataDir: t.TempDir(), ScheduleMinInterval: 20 * time.Millisecond}
}

func registerLifecycleSession(t *testing.T, svc *Service, id string) model.Subscriber {
	t.Helper()
	session, err := svc.RegisterSession(context.Background(), model.Subscriber{ID: id, Title: id})
	if err != nil {
		t.Fatalf("failed to register session %s: %v", id, err)
	}
	return session
}

func registerLifecycleAgent(t *testing.T, svc *Service, id string) {
	t.Helper()
	if err := svc.PutAgent(context.Background(), model.Subscriber{ID: id, Title: id}, model.AgentSettings{
		Runtime:   testRuntimeID,
		Harness:   "omp",
		Workspace: "/tmp/" + id,
	}); err != nil {
		t.Fatalf("failed to register agent %s: %v", id, err)
	}
}

// ingestGithub admits one verified github event: only a verified event may launch a
// new-session subscription, so the launch half of a lifecycle test needs one.
func ingestGithub(t *testing.T, svc *Service, action string, dedupKey string) model.Event {
	t.Helper()
	event, err := svc.Ingest(context.Background(), model.Event{
		AppID:    "github",
		Source:   model.Source{Platform: "github", Verified: true},
		Type:     "pull_request",
		DedupKey: dedupKey,
		Summary:  model.Summary{Title: "PR " + action, Body: action},
		Data:     json.RawMessage(`{"action":"` + action + `"}`),
	})
	if err != nil {
		t.Fatalf("failed to ingest %s event: %v", action, err)
	}
	return event
}

// waitForSubscriptionStatus watches the record through the same reader a consumer
// uses until it reports the wanted status.
func waitForSubscriptionStatus(t *testing.T, svc *Service, subscriberID, subscriptionID, want string, within time.Duration) model.Subscription {
	t.Helper()
	limit := time.Now().Add(within)
	for {
		subs, err := svc.SubscriptionsForSubscriber(context.Background(), subscriberID)
		if err != nil {
			t.Fatalf("failed to list subscriptions: %v", err)
		}
		for _, sub := range subs {
			if sub.ID != subscriptionID {
				continue
			}
			if sub.Status == want {
				return sub
			}
			if time.Now().After(limit) {
				t.Fatalf("subscription %s stayed %q instead of %q", subscriptionID, sub.Status, want)
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func subscriptionByID(t *testing.T, svc *Service, subscriberID, subscriptionID string) model.Subscription {
	t.Helper()
	subs, err := svc.SubscriptionsForSubscriber(context.Background(), subscriberID)
	if err != nil {
		t.Fatalf("failed to list subscriptions: %v", err)
	}
	for _, sub := range subs {
		if sub.ID == subscriptionID {
			return sub
		}
	}
	t.Fatalf("subscription %s is not readable for %s", subscriptionID, subscriberID)
	return model.Subscription{}
}

func notificationsFor(t *testing.T, svc *Service, subscriberID string) []model.Notification {
	t.Helper()
	notifications, err := svc.Notifications(context.Background(), subscriberID)
	if err != nil {
		t.Fatalf("failed to read notifications: %v", err)
	}
	return notifications
}

func unreadGithub(t *testing.T, svc *Service, subscriberID string) int {
	t.Helper()
	badges, err := svc.Apps(context.Background(), subscriberID)
	if err != nil {
		t.Fatalf("failed to read app badges: %v", err)
	}
	for _, badge := range badges {
		if badge.App.ID == "github" {
			return badge.UnreadCount
		}
	}
	return 0
}

// TestOnceInSessionConsumesFirstMatch pins the one-shot half of an in-session
// subscription: the first selected event lands once, in a silent red dot and a
// notification alike, and the record turns terminal at that moment.
func TestOnceInSessionConsumesFirstMatch(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, lifecycleOptions(t))
	session := registerLifecycleSession(t, svc, "sess_once")

	sub := subscribeInSession(t, svc, session.ID, model.Subscription{App: "github", EnableNotify: true, Once: true})
	first := ingestGithub(t, svc, "opened", "once-1")
	ingestGithub(t, svc, "closed", "once-2")

	if notifications := notificationsFor(t, svc, session.ID); len(notifications) != 1 || notifications[0].EventID != first.ID {
		t.Fatalf("a once subscription must notify exactly its first match, got %+v", notifications)
	}
	if unread := unreadGithub(t, svc, session.ID); unread != 1 {
		t.Fatalf("a once subscription must raise one red dot, got %d", unread)
	}
	page, err := svc.Events(ctx, session.ID, "github", "", 20)
	if err != nil || len(page.Events) != 1 || page.Events[0].ID != first.ID {
		t.Fatalf("only the selected event may be delivered, got %+v (err %v)", page.Events, err)
	}
	consumed := subscriptionByID(t, svc, session.ID, sub.ID)
	if consumed.Status != model.SubscriptionStatusConsumed {
		t.Fatalf("a once subscription must end consumed, got %q", consumed.Status)
	}
	if consumed.TerminalEventID != first.ID {
		t.Fatalf("the consumption must name the selected event, got %q", consumed.TerminalEventID)
	}
	if consumed.TerminatedAt == "" {
		t.Fatalf("a terminal record must state when it ended, got %+v", consumed)
	}

	// Re-admitting the already admitted event is not a second selection: the
	// record stays consumed by the original event.
	if _, err := svc.Ingest(ctx, model.Event{
		AppID:    "github",
		Type:     "pull_request",
		DedupKey: "once-1",
		Summary:  model.Summary{Title: "PR opened", Body: "opened"},
		Data:     json.RawMessage(`{"action":"opened"}`),
	}); err != nil {
		t.Fatalf("failed to replay the deduplicated event: %v", err)
	}
	if notifications := notificationsFor(t, svc, session.ID); len(notifications) != 1 || notifications[0].EventID != first.ID {
		t.Fatalf("a deduplicated replay must not notify again, got %+v", notifications)
	}
	if replayed := subscriptionByID(t, svc, session.ID, sub.ID); replayed.TerminalEventID != first.ID {
		t.Fatalf("a deduplicated replay must not re-consume, got %+v", replayed)
	}

	// A silent once subscription still consumes exactly once.
	silent := subscribeInSession(t, svc, session.ID, model.Subscription{App: "github", Once: true})
	ingestGithub(t, svc, "silent-1", "silent-1")
	ingestGithub(t, svc, "silent-2", "silent-2")
	if unread := unreadGithub(t, svc, session.ID); unread != 2 {
		t.Fatalf("the second event must not be counted after a silent once consumed, got %d", unread)
	}
	if consumedSilent := subscriptionByID(t, svc, session.ID, silent.ID); consumedSilent.Status != model.SubscriptionStatusConsumed {
		t.Fatalf("a silent once subscription must still end consumed, got %+v", consumedSilent)
	}
	if len(notificationsFor(t, svc, session.ID)) != 1 {
		t.Fatalf("a silent once subscription must never raise a notification")
	}
}

// TestOnceNewSessionTriggersExactlyOnce pins the one-shot half of a new-session
// subscription: one event selects it, the trigger freezes the launch snapshot, and
// the terminal fact stops every later event from launching again.
func TestOnceNewSessionTriggersExactlyOnce(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, Options{
		DataDir:             t.TempDir(),
		Runtimes:            newRuntimeStub(),
		ScheduleMinInterval: 20 * time.Millisecond,
	})
	registerLifecycleAgent(t, svc, "agent_once")
	sub := subscribeNewSession(t, svc, "agent_once", model.Subscription{App: "github", Once: true})

	first := ingestGithub(t, svc, "opened", "once-new-1")
	ingestGithub(t, svc, "closed", "once-new-2")

	consumed := waitForSubscriptionStatus(t, svc, "agent_once", sub.ID, model.SubscriptionStatusConsumed, 3*time.Second)
	if consumed.TerminalEventID != first.ID {
		t.Fatalf("the consumption must name the selected event, got %q", consumed.TerminalEventID)
	}
	triggers, err := svc.Triggers(ctx, "agent_once")
	if err != nil || len(triggers) != 1 {
		t.Fatalf("a once subscription must launch exactly once, got %+v (err %v)", triggers, err)
	}
	if triggers[0].EventID != first.ID || triggers[0].SubscriptionID != sub.ID {
		t.Fatalf("the trigger must name the selected event and subscription, got %+v", triggers[0])
	}
	if triggers[0].Settings.Runtime != testRuntimeID || triggers[0].Settings.Harness != "omp" {
		t.Fatalf("the trigger must carry the frozen launch snapshot, got %+v", triggers[0].Settings)
	}
	if len(notificationsFor(t, svc, "agent_once")) != 0 {
		t.Fatalf("the owner must not receive a notification the subscription never enabled")
	}
}

// TestOnceConsumesWhenTheLaunchCannotBeCreated pins the degradation contract: the
// selected event is terminal even when the frozen execution target is gone, the
// failure stays visible on the trigger, and no later window re-runs the launch.
func TestOnceConsumesWhenTheLaunchCannotBeCreated(t *testing.T) {
	ctx := context.Background()
	runtimes := newRuntimeStub()
	svc := newTestService(t, Options{DataDir: t.TempDir(), Runtimes: runtimes, ScheduleMinInterval: 20 * time.Millisecond})
	registerLifecycleAgent(t, svc, "agent_degraded")
	sub := subscribeNewSession(t, svc, "agent_degraded", model.Subscription{App: "github", Once: true})

	// The execution target disappears after the snapshot was frozen.
	runtimes.mu.Lock()
	runtimes.specs = nil
	runtimes.mu.Unlock()

	ingestGithub(t, svc, "opened", "degraded-1")
	waitForSubscriptionStatus(t, svc, "agent_degraded", sub.ID, model.SubscriptionStatusConsumed, 3*time.Second)

	triggers, err := svc.Triggers(ctx, "agent_degraded")
	if err != nil || len(triggers) != 1 {
		t.Fatalf("the selection must still be recorded as a trigger, got %+v (err %v)", triggers, err)
	}
	if triggers[0].Status != "failed" || triggers[0].Error == "" {
		t.Fatalf("a launch that cannot be created must stay visibly failed, got %+v", triggers[0])
	}
	ingestGithub(t, svc, "reopened", "degraded-2")
	if triggers, err := svc.Triggers(ctx, "agent_degraded"); err != nil || len(triggers) != 1 {
		t.Fatalf("a consumed once subscription must not launch again, got %+v (err %v)", triggers, err)
	}
}

// TestDeadlineExpiresWithoutEvent pins the deadline half: the record expires from
// its own persisted deadline, the expiry fact is readable, and an event that
// arrives at or after the deadline is never delivered retroactively.
func TestDeadlineExpiresWithoutEvent(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, lifecycleOptions(t))
	session := registerLifecycleSession(t, svc, "sess_deadline")

	deadline := time.Now().UTC().Add(120 * time.Millisecond).Format(time.RFC3339Nano)
	sub := subscribeInSession(t, svc, session.ID, model.Subscription{App: "github", EnableNotify: true, Deadline: deadline})
	if sub.Status != model.SubscriptionStatusActive || sub.Deadline == "" {
		t.Fatalf("a stated deadline must start active, got %+v", sub)
	}

	expired := waitForSubscriptionStatus(t, svc, session.ID, sub.ID, model.SubscriptionStatusExpired, 5*time.Second)
	if expired.ExpiredAt != sub.Deadline {
		t.Fatalf("the expiry must name the deadline that ended it, got %q want %q", expired.ExpiredAt, sub.Deadline)
	}
	if expired.TerminatedAt == "" {
		t.Fatalf("the expiry must record when it was decided, got %+v", expired)
	}
	if expired.TerminalEventID != "" {
		t.Fatalf("a deadline expiry must not name an event, got %q", expired.TerminalEventID)
	}

	ingestGithub(t, svc, "late", "late-1")
	if unread := unreadGithub(t, svc, session.ID); unread != 0 {
		t.Fatalf("a late event must not raise a red dot, got %d", unread)
	}
	if notifications := notificationsFor(t, svc, session.ID); len(notifications) != 0 {
		t.Fatalf("a late event must not be delivered retroactively, got %+v", notifications)
	}
	if page, err := svc.Events(ctx, session.ID, "github", "", 20); err != nil || len(page.Events) != 0 {
		t.Fatalf("a late event must not be indexed for the expired subscription, got %+v (err %v)", page.Events, err)
	}
}

// TestDeadlineExpiresAcrossDowntimeOnRestart pins recovery: the service is stopped
// across the deadline, and the restarted service reconciles the terminal state from
// the persisted deadline instead of relying on any callback it missed.
func TestDeadlineExpiresAcrossDowntimeOnRestart(t *testing.T) {
	dir := t.TempDir()
	first := newTestService(t, Options{DataDir: dir, ScheduleMinInterval: 20 * time.Millisecond})
	session := registerLifecycleSession(t, first, "sess_downtime")
	deadline := time.Now().UTC().Add(150 * time.Millisecond).Format(time.RFC3339Nano)
	sub := subscribeInSession(t, first, session.ID, model.Subscription{App: "github", EnableNotify: true, Deadline: deadline})
	if err := first.Close(); err != nil {
		t.Fatalf("failed to stop the first service: %v", err)
	}
	time.Sleep(250 * time.Millisecond)

	second := newTestService(t, Options{DataDir: dir, ScheduleMinInterval: 20 * time.Millisecond})
	recovered := subscriptionByID(t, second, session.ID, sub.ID)
	if recovered.Status != model.SubscriptionStatusExpired || recovered.ExpiredAt != sub.Deadline {
		t.Fatalf("a restart across the deadline must reconcile the expiry, got %+v", recovered)
	}
	ingestGithub(t, second, "after-restart", "after-restart-1")
	if notifications := notificationsFor(t, second, session.ID); len(notifications) != 0 {
		t.Fatalf("no notification may be delivered after a recovered expiry, got %+v", notifications)
	}
}

// TestConsumedSubscriptionSurvivesRestart pins that the terminal fact and the
// delivered history outlive a restart, so a restart neither re-consumes nor
// re-delivers.
func TestConsumedSubscriptionSurvivesRestart(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	first := newTestService(t, Options{DataDir: dir, ScheduleMinInterval: 20 * time.Millisecond})
	session := registerLifecycleSession(t, first, "sess_persist")
	sub := subscribeInSession(t, first, session.ID, model.Subscription{App: "github", EnableNotify: true, Once: true})
	selected := ingestGithub(t, first, "opened", "persist-1")
	if notifications := notificationsFor(t, first, session.ID); len(notifications) != 1 {
		t.Fatalf("the first service must deliver the selected event once, got %+v", notifications)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("failed to stop the first service: %v", err)
	}

	second := newTestService(t, Options{DataDir: dir, ScheduleMinInterval: 20 * time.Millisecond})
	recovered := subscriptionByID(t, second, session.ID, sub.ID)
	if recovered.Status != model.SubscriptionStatusConsumed || recovered.TerminalEventID != selected.ID {
		t.Fatalf("the consumption must survive a restart, got %+v", recovered)
	}
	page, err := second.Events(ctx, session.ID, "github", "", 20)
	if err != nil || len(page.Events) != 1 || page.Events[0].ID != selected.ID {
		t.Fatalf("history delivered before the restart must stay readable, got %+v (err %v)", page.Events, err)
	}
	ingestGithub(t, second, "closed", "persist-2")
	if notifications := notificationsFor(t, second, session.ID); len(notifications) != 1 {
		t.Fatalf("a restart must not give the consumed subscription a second event, got %+v", notifications)
	}
	if after := subscriptionByID(t, second, session.ID, sub.ID); after.TerminalEventID != selected.ID {
		t.Fatalf("the terminal event must stay the original selection, got %+v", after)
	}
}

// TestTerminalSubscriptionNeverRevives pins the terminal state machine: re-applying
// configuration under the same id keeps whatever terminal state ended the record,
// while a new subscription id starts a fresh active record.
func TestTerminalSubscriptionNeverRevives(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, lifecycleOptions(t))
	session := registerLifecycleSession(t, svc, "sess_revive")

	sub := subscribeInSession(t, svc, session.ID, model.Subscription{App: "github", Once: true})
	ingestGithub(t, svc, "opened", "revive-1")
	if consumed := subscriptionByID(t, svc, session.ID, sub.ID); consumed.Status != model.SubscriptionStatusConsumed {
		t.Fatalf("the subscription must be consumed before the revival check, got %+v", consumed)
	}

	// A changed configuration under the same id bumps the revision but never
	// revives the ended record.
	changed := sub
	changed.Filters = []model.Condition{{Path: "data.action", Op: "eq", Value: json.RawMessage(`"closed"`)}}
	updated, err := svc.CreateSubscription(ctx, changed)
	if err != nil {
		t.Fatalf("a configuration write on a terminal record must be accepted: %v", err)
	}
	if updated.Status != model.SubscriptionStatusConsumed {
		t.Fatalf("a configuration write must not revive a consumed record, got %+v", updated)
	}
	ingestGithub(t, svc, "closed", "revive-2")
	if after := subscriptionByID(t, svc, session.ID, sub.ID); after.Status != model.SubscriptionStatusConsumed {
		t.Fatalf("a terminated record must never match again, got %+v", after)
	}

	// The explicit way back is a new subscription id.
	fresh := subscribeInSession(t, svc, session.ID, model.Subscription{App: "github", Once: true})
	if fresh.Status != model.SubscriptionStatusActive || fresh.ID == sub.ID {
		t.Fatalf("a new subscription id must start active, got %+v", fresh)
	}

	// The same rule holds for an expired deadline: restating the deadline it
	// already stores keeps the record expired, and a new future deadline does not
	// revive it either.
	deadline := time.Now().UTC().Add(80 * time.Millisecond).Format(time.RFC3339Nano)
	expiring := subscribeInSession(t, svc, session.ID, model.Subscription{App: "github", Deadline: deadline})
	expired := waitForSubscriptionStatus(t, svc, session.ID, expiring.ID, model.SubscriptionStatusExpired, 5*time.Second)
	restated := expiring
	allowed, err := svc.CreateSubscription(ctx, restated)
	if err != nil || allowed.Status != model.SubscriptionStatusExpired {
		t.Fatalf("restating the stored deadline must keep the expiry, got %+v (err %v)", allowed, err)
	}
	extended := expiring
	extended.Deadline = time.Now().UTC().Add(time.Hour).Format(time.RFC3339Nano)
	afterExtension, err := svc.CreateSubscription(ctx, extended)
	if err != nil {
		t.Fatalf("a future deadline on a terminal record must be accepted: %v", err)
	}
	if afterExtension.Status != model.SubscriptionStatusExpired || afterExtension.ExpiredAt != expired.ExpiredAt {
		t.Fatalf("an extended deadline must not revive an expired record, got %+v", afterExtension)
	}
}

// TestCancelKeepsHistoryAndConvergesWithOnceAndDeadline pins the cancel half: a
// cancelled record stays readable with its triggers, stops matching future events,
// and a concurrent once or deadline termination can only ever leave one terminal
// state.
func TestCancelKeepsHistoryAndConvergesWithOnceAndDeadline(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, lifecycleOptions(t))

	for i := range 12 {
		session := registerLifecycleSession(t, svc, fmt.Sprintf("sess_race_%d", i))
		deadline := time.Now().UTC().Add(300 * time.Millisecond).Format(time.RFC3339Nano)
		sub := subscribeInSession(t, svc, session.ID, model.Subscription{App: "github", EnableNotify: true, Once: true, Deadline: deadline})

		var wg sync.WaitGroup
		start := make(chan struct{})
		var ingestErr, cancelErr error
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			_, ingestErr = svc.Ingest(ctx, model.Event{
				AppID:   "github",
				Type:    "pull_request",
				Summary: model.Summary{Title: "PR race", Body: "race"},
				Data:    json.RawMessage(`{"action":"opened"}`),
			})
		}()
		go func() {
			defer wg.Done()
			<-start
			cancelErr = svc.Unsubscribe(ctx, session.ID, sub.ID)
		}()
		close(start)
		wg.Wait()
		if ingestErr != nil {
			t.Fatalf("iteration %d: ingest failed: %v", i, ingestErr)
		}

		final := subscriptionByID(t, svc, session.ID, sub.ID)
		notifications := notificationsFor(t, svc, session.ID)
		switch final.Status {
		case model.SubscriptionStatusConsumed:
			if len(notifications) != 1 || final.TerminalEventID == "" {
				t.Fatalf("iteration %d: consumed must deliver exactly the selected event, got %+v status=%q", i, notifications, final.Status)
			}
			if cancelErr == nil {
				t.Fatalf("iteration %d: cancelling an already consumed record must report the terminal state, got nil", i)
			}
		case model.SubscriptionStatusCancelled:
			if len(notifications) != 0 || final.TerminalEventID != "" {
				t.Fatalf("iteration %d: a cancelled record must not deliver the racing event, got %+v", i, notifications)
			}
		default:
			t.Fatalf("iteration %d: the race must leave one terminal state, got %q", i, final.Status)
		}
	}
}

// TestSubscriptionDeadlineBoundary pins the deadline value boundary at the Core
// entry every caller shares: a stated value must be RFC3339 in the future, an
// omitted one leaves the record without a deadline, and a stored value reads back
// canonical.
func TestSubscriptionDeadlineBoundary(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, lifecycleOptions(t))
	session := registerLifecycleSession(t, svc, "sess_boundary")

	for _, tc := range []struct {
		name     string
		deadline string
		wantErr  bool
	}{
		{"omitted", "", false},
		{"not a timestamp", "tomorrow", true},
		{"date only", "2026-10-26", true},
		{"already passed", time.Now().UTC().Add(-time.Minute).Format(time.RFC3339), true},
	} {
		_, err := svc.CreateSubscription(ctx, model.Subscription{
			Mode:               model.SubscriptionModeInSession,
			CreatedBySessionID: session.ID,
			App:                "github",
			Enabled:            true,
			Deadline:           tc.deadline,
		})
		if tc.wantErr && !errors.Is(err, ErrInvalid) {
			t.Fatalf("%s: expected an invalid deadline, got %v", tc.name, err)
		}
		if !tc.wantErr && err != nil {
			t.Fatalf("%s: expected the deadline to be accepted, got %v", tc.name, err)
		}
	}

	offset := time.Now().UTC().Add(time.Hour).Truncate(time.Second).In(time.FixedZone("plus2", 2*3600))
	sub := subscribeInSession(t, svc, session.ID, model.Subscription{App: "github", Deadline: offset.Format(time.RFC3339)})
	want := offset.UTC().Format(time.RFC3339Nano)
	if sub.Deadline != want {
		t.Fatalf("a stated offset must read back canonical UTC, got %q want %q", sub.Deadline, want)
	}
	if stored := subscriptionByID(t, svc, session.ID, sub.ID); stored.Deadline != want || stored.Status != model.SubscriptionStatusActive {
		t.Fatalf("the stored record must keep the canonical deadline, got %+v", stored)
	}
}

func deadlineSchedules(t *testing.T, svc *Service, enabledOnly bool) []string {
	t.Helper()
	query := `SELECT id FROM app_schedules WHERE owner_id = ?`
	if enabledOnly {
		query += ` AND enabled = 1`
	}
	rows, err := svc.db.Query(query, subscriptionDeadlineScheduleOwner)
	if err != nil {
		t.Fatalf("failed to read the deadline schedules: %v", err)
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatalf("failed to scan a deadline schedule: %v", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("deadline schedule rows error: %v", err)
	}
	return ids
}

// TestEndSessionDisarmsDeadlineSubscriptions pins the session-owned lifecycle: a
// session whose in-session subscription armed a deadline one-shot ends cleanly, its
// subscription rows disappear with it, and the armed schedule becomes a cancelled
// tombstone instead of being left to fire against a removed record. A session with
// no deadline subscription keeps ending exactly as before.
func TestEndSessionDisarmsDeadlineSubscriptions(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, lifecycleOptions(t))
	session := registerLifecycleSession(t, svc, "sess_end_armed")
	deadline := time.Now().UTC().Add(time.Hour).Format(time.RFC3339Nano)
	sub := subscribeInSession(t, svc, session.ID, model.Subscription{App: "github", EnableNotify: true, Deadline: deadline})
	if sub.Status != model.SubscriptionStatusActive {
		t.Fatalf("the armed subscription must start active, got %+v", sub)
	}
	if armed := deadlineSchedules(t, svc, true); len(armed) != 1 {
		t.Fatalf("a stated deadline must arm exactly one schedule, got %v", armed)
	}

	if err := svc.EndSession(ctx, session.ID); err != nil {
		t.Fatalf("ending a session with an armed deadline must succeed: %v", err)
	}
	if subs, err := svc.SubscriptionsForSubscriber(ctx, session.ID); err != nil || len(subs) != 0 {
		t.Fatalf("the ended session must own no subscriptions, got %+v (err %v)", subs, err)
	}
	if subs, err := svc.Subscriptions(ctx, session.ID); err != nil || len(subs) != 0 {
		t.Fatalf("the ended session's subscription rows must be gone, got %+v (err %v)", subs, err)
	}
	if armed := deadlineSchedules(t, svc, true); len(armed) != 0 {
		t.Fatalf("ending the session must cancel the armed deadline, got %v", armed)
	}
	if all := deadlineSchedules(t, svc, false); len(all) != 1 {
		t.Fatalf("the cancelled schedule must stay as a tombstone, got %v", all)
	}

	// A session without any deadline subscription still ends normally.
	plain := registerLifecycleSession(t, svc, "sess_end_plain")
	subscribeInSession(t, svc, plain.ID, model.Subscription{App: "github"})
	if err := svc.EndSession(ctx, plain.ID); err != nil {
		t.Fatalf("a session without a deadline subscription must still end: %v", err)
	}
}
