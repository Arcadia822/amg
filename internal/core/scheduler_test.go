package core

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/arcadia/amg/internal/model"
)

// appOwner returns a background App-scope context for one owner, the identity
// in-process internal Apps and the host bind for scheduler calls.
func appOwner(appID string) context.Context {
	return WithAppScope(context.Background(), appID)
}

// toolScope returns a tool-call scope: the same App identity plus the caller
// session a transport binds for the duration of one tool call.
func toolScope(appID, sessionID string) context.Context {
	return model.WithAccessContext(
		WithAppScope(context.Background(), appID),
		model.AccessContext{SessionID: sessionID},
	)
}

// fastScheduleOptions keeps the caps small so quota tests stay fast and the
// floor low so recurring schedules fire within a test's budget.
func fastScheduleOptions(t *testing.T) Options {
	t.Helper()
	return Options{
		DataDir:             t.TempDir(),
		ScheduleMinInterval: 20 * time.Millisecond,
		ScheduleMaxPerOwner: 4,
	}
}

// bindScheduleHandler attaches a collecting handler for one owner. Sends never
// block: these tests watch early fires, and a full buffer only means the
// observation window already saw more than it needs.
func bindScheduleHandler(t *testing.T, svc *Service, appID string) chan ScheduleFire {
	t.Helper()
	fires := make(chan ScheduleFire, 256)
	if err := svc.SetScheduleHandler(appOwner(appID), func(_ context.Context, fire ScheduleFire) {
		select {
		case fires <- fire:
		default:
		}
	}); err != nil {
		t.Fatalf("failed to bind the schedule handler: %v", err)
	}
	return fires
}

func waitForFire(t *testing.T, fires <-chan ScheduleFire, within time.Duration) ScheduleFire {
	t.Helper()
	select {
	case fire := <-fires:
		return fire
	case <-time.After(within):
		t.Fatalf("no schedule fire arrived within %v", within)
		return ScheduleFire{}
	}
}

func assertNoFire(t *testing.T, fires <-chan ScheduleFire, during time.Duration) {
	t.Helper()
	select {
	case fire := <-fires:
		t.Fatalf("unexpected schedule fire %+v", fire)
	case <-time.After(during):
	}
}

// assertOnlyOnTimeFires drains the window and fails on any late fire: late is
// reserved for occurrences that were missed while nothing was running.
func assertOnlyOnTimeFires(t *testing.T, fires <-chan ScheduleFire, during time.Duration) {
	t.Helper()
	deadline := time.After(during)
	for {
		select {
		case fire := <-fires:
			if fire.Late {
				t.Fatalf("only recovery catch-up fires may be late, got %+v", fire)
			}
		case <-deadline:
			return
		}
	}
}

func TestScheduleAtFiresOnce(t *testing.T) {
	svc := newTestService(t, fastScheduleOptions(t))
	fires := bindScheduleHandler(t, svc, "app-at")

	receipt, err := svc.Schedule(appOwner("app-at"), ScheduleSpec{
		Kind:    ScheduleKindAt,
		In:      80 * time.Millisecond,
		Payload: json.RawMessage(`{"case":"at"}`),
	}, "")
	if err != nil {
		t.Fatalf("failed to register the one-shot schedule: %v", err)
	}
	if receipt.ID == "" || receipt.Owner != "app-at" || receipt.Kind != ScheduleKindAt {
		t.Fatalf("unexpected registration receipt %+v", receipt)
	}

	fire := waitForFire(t, fires, 3*time.Second)
	if fire.ScheduleID != receipt.ID {
		t.Fatalf("expected the fire of schedule %s, got %+v", receipt.ID, fire)
	}
	if fire.Late {
		t.Errorf("an on-time fire must not carry the late marker, got %+v", fire)
	}
	if string(fire.Payload) != `{"case":"at"}` {
		t.Errorf("the payload must round-trip unchanged, got %s", fire.Payload)
	}
	assertNoFire(t, fires, 400*time.Millisecond)

	var (
		enabled   int
		fireCount int
		history   string
	)
	if err := svc.db.QueryRow(
		`SELECT enabled, fire_count, fire_history_json FROM app_schedules WHERE id = ?`, receipt.ID,
	).Scan(&enabled, &fireCount, &history); err != nil {
		t.Fatalf("failed to read the fired schedule: %v", err)
	}
	if enabled != 0 || fireCount != 1 {
		t.Errorf("a fired one-shot must complete exactly once, got enabled=%d fire_count=%d", enabled, fireCount)
	}
	var entries []fireHistoryEntry
	if err := json.Unmarshal([]byte(history), &entries); err != nil || len(entries) != 1 || entries[0].Late {
		t.Errorf("the fire history must record exactly one on-time fire, got %s (err %v)", history, err)
	}
}

func TestScheduleIntervalFiresOnCadence(t *testing.T) {
	svc := newTestService(t, fastScheduleOptions(t))
	fires := bindScheduleHandler(t, svc, "app-interval")

	if _, err := svc.Schedule(appOwner("app-interval"), ScheduleSpec{
		Kind:  ScheduleKindInterval,
		Every: 150 * time.Millisecond,
	}, ""); err != nil {
		t.Fatalf("failed to register the interval schedule: %v", err)
	}

	first := waitForFire(t, fires, 3*time.Second)
	second := waitForFire(t, fires, 3*time.Second)
	if first.Late || second.Late {
		t.Fatalf("on-time interval fires must not be late, got %+v and %+v", first, second)
	}
	if gap := second.DueAt.Sub(first.DueAt); gap != 150*time.Millisecond {
		t.Errorf("interval fires must stay on the registered cadence, got a due gap of %v", gap)
	}
	if second.DueAt.Sub(first.FiredAt) <= 0 {
		t.Errorf("the second occurrence must follow the first fire, got %+v after %+v", second, first)
	}
}

func TestScheduleCronFires(t *testing.T) {
	svc := newTestService(t, fastScheduleOptions(t))
	fires := bindScheduleHandler(t, svc, "app-cron")

	receipt, err := svc.Schedule(appOwner("app-cron"), ScheduleSpec{
		Kind: ScheduleKindCron,
		Cron: "* * * * * *",
	}, "")
	if err != nil {
		t.Fatalf("failed to register the cron schedule: %v", err)
	}

	fire := waitForFire(t, fires, 3*time.Second)
	if fire.Kind != ScheduleKindCron || fire.Late {
		t.Fatalf("expected an on-time cron fire, got %+v", fire)
	}
	if !fire.DueAt.Equal(receipt.NextFireAt) {
		t.Errorf("the first cron fire must be the registered occurrence %v, got %v", receipt.NextFireAt, fire.DueAt)
	}
}

func TestScheduleMissedDuringDowntimeFiresOnceLate(t *testing.T) {
	opts := fastScheduleOptions(t)
	svc1 := newTestService(t, opts)
	fires1 := bindScheduleHandler(t, svc1, "app-recover")

	atReceipt, err := svc1.Schedule(appOwner("app-recover"), ScheduleSpec{
		Kind: ScheduleKindAt,
		In:   1500 * time.Millisecond,
	}, "")
	if err != nil {
		t.Fatalf("failed to register the one-shot schedule: %v", err)
	}
	ivReceipt, err := svc1.Schedule(appOwner("app-recover"), ScheduleSpec{
		Kind:  ScheduleKindInterval,
		Every: 300 * time.Millisecond,
	}, "")
	if err != nil {
		t.Fatalf("failed to register the interval schedule: %v", err)
	}
	// Nothing comes due before the first run stops: the downtime below has to
	// span both occurrences for the recovery to mean anything.
	assertNoFire(t, fires1, 150*time.Millisecond)

	// Downtime starts before either schedule comes due, and the sleep crosses
	// the one-shot's occurrence plus several interval occurrences.
	if err := svc1.Close(); err != nil {
		t.Fatalf("failed to stop the first run: %v", err)
	}
	time.Sleep(2 * time.Second)

	svc2 := newTestService(t, opts)
	fires2 := bindScheduleHandler(t, svc2, "app-recover")

	// Recovery backfills exactly one fire per schedule, both marked late, in
	// due order. The goroutines that deliver them may complete in either order.
	seen := make(map[ScheduleID]ScheduleFire, 2)
	for range 2 {
		fire := waitForFire(t, fires2, 5*time.Second)
		if !fire.Late {
			t.Fatalf("a fire missed during downtime must be marked late, got %+v", fire)
		}
		if _, duplicate := seen[fire.ScheduleID]; duplicate {
			t.Fatalf("schedule %s backfilled more than once: %+v", fire.ScheduleID, fire)
		}
		seen[fire.ScheduleID] = fire
	}
	atFire, ok := seen[atReceipt.ID]
	if !ok || atFire.Kind != ScheduleKindAt || !atFire.DueAt.Equal(atReceipt.NextFireAt) {
		t.Fatalf("the missed one-shot must backfill once at its original occurrence, got %+v", seen)
	}
	if _, ok := seen[ivReceipt.ID]; !ok {
		t.Fatalf("the missed interval occurrence must backfill once, got %+v", seen)
	}

	// The interval resumes after the single catch-up instead of replaying the
	// occurrences that were missed.
	resumed := waitForFire(t, fires2, 3*time.Second)
	if resumed.Kind != ScheduleKindInterval || resumed.Late {
		t.Fatalf("the interval must resume on time after its one catch-up, got %+v", resumed)
	}
	assertOnlyOnTimeFires(t, fires2, 600*time.Millisecond)

	var atFireCount int
	if err := svc2.db.QueryRow(`SELECT fire_count FROM app_schedules WHERE id = ?`, atReceipt.ID).Scan(&atFireCount); err != nil {
		t.Fatalf("failed to read the recovered one-shot: %v", err)
	}
	if atFireCount != 1 {
		t.Errorf("the one-shot must fire exactly once across both runs, got %d", atFireCount)
	}
	var history string
	if err := svc2.db.QueryRow(`SELECT fire_history_json FROM app_schedules WHERE id = ?`, ivReceipt.ID).Scan(&history); err != nil {
		t.Fatalf("failed to read the interval history: %v", err)
	}
	var entries []fireHistoryEntry
	if err := json.Unmarshal([]byte(history), &entries); err != nil {
		t.Fatalf("failed to decode the interval history %q: %v", history, err)
	}
	lateEntries := 0
	for _, entry := range entries {
		if entry.Late {
			lateEntries++
		}
	}
	if lateEntries != 1 {
		t.Errorf("the whole downtime must collapse into exactly one late fire, got %d in %s", lateEntries, history)
	}
}

func TestScheduleFiredOnceSurvivesRestart(t *testing.T) {
	opts := fastScheduleOptions(t)
	svc1 := newTestService(t, opts)
	fires1 := bindScheduleHandler(t, svc1, "app-once")

	receipt, err := svc1.Schedule(appOwner("app-once"), ScheduleSpec{
		Kind: ScheduleKindAt,
		In:   100 * time.Millisecond,
	}, "")
	if err != nil {
		t.Fatalf("failed to register the one-shot schedule: %v", err)
	}
	fire := waitForFire(t, fires1, 3*time.Second)
	if fire.ScheduleID != receipt.ID || fire.Late {
		t.Fatalf("expected the original on-time fire, got %+v", fire)
	}
	if err := svc1.Close(); err != nil {
		t.Fatalf("failed to stop the first run: %v", err)
	}

	svc2 := newTestService(t, opts)
	fires2 := bindScheduleHandler(t, svc2, "app-once")
	assertNoFire(t, fires2, 500*time.Millisecond)

	var fireCount int
	if err := svc2.db.QueryRow(`SELECT fire_count FROM app_schedules WHERE id = ?`, receipt.ID).Scan(&fireCount); err != nil {
		t.Fatalf("failed to read the fired schedule: %v", err)
	}
	if fireCount != 1 {
		t.Errorf("an already-fired occurrence must not be claimed again, got fire_count=%d", fireCount)
	}
}

func TestScheduleCancelStopsFutureFires(t *testing.T) {
	svc := newTestService(t, fastScheduleOptions(t))
	fires := bindScheduleHandler(t, svc, "app-cancel")

	receipt, err := svc.Schedule(appOwner("app-cancel"), ScheduleSpec{
		Kind:  ScheduleKindInterval,
		Every: 150 * time.Millisecond,
	}, "")
	if err != nil {
		t.Fatalf("failed to register the interval schedule: %v", err)
	}
	first := waitForFire(t, fires, 3*time.Second)

	if err := svc.CancelSchedule(appOwner("app-cancel"), receipt.ID); err != nil {
		t.Fatalf("failed to cancel the schedule: %v", err)
	}
	assertNoFire(t, fires, 500*time.Millisecond)
	// The fire that already happened stays observed above: cancel only stops
	// what had not fired yet.
	if first.ScheduleID != receipt.ID {
		t.Fatalf("unexpected fire %+v", first)
	}

	if err := svc.CancelSchedule(appOwner("app-cancel"), receipt.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("a repeated cancel must report not found, got %v", err)
	}
	if err := svc.CancelSchedule(appOwner("app-cancel"), "sch_missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("an unknown schedule must report not found, got %v", err)
	}

	foreign, err := svc.Schedule(appOwner("app-foreign"), ScheduleSpec{
		Kind: ScheduleKindAt,
		In:   time.Hour,
	}, "")
	if err != nil {
		t.Fatalf("failed to register a foreign schedule: %v", err)
	}
	if err := svc.CancelSchedule(appOwner("app-cancel"), foreign.ID); !errors.Is(err, ErrInvalid) {
		t.Fatalf("another owner's schedule must be refused, got %v", err)
	}
}

func TestScheduleOwnerEntryLimit(t *testing.T) {
	svc := newTestService(t, fastScheduleOptions(t))

	ids := make([]ScheduleID, 0, 4)
	for i := range 4 {
		receipt, err := svc.Schedule(appOwner("app-cap"), ScheduleSpec{
			Kind: ScheduleKindAt,
			In:   time.Hour,
		}, "")
		if err != nil {
			t.Fatalf("registration %d must fit the owner quota: %v", i+1, err)
		}
		ids = append(ids, receipt.ID)
	}
	if _, err := svc.Schedule(appOwner("app-cap"), ScheduleSpec{
		Kind: ScheduleKindAt,
		In:   time.Hour,
	}, ""); !errors.Is(err, ErrScheduleLimit) {
		t.Fatalf("the fifth registration must exceed the owner quota, got %v", err)
	}

	// Another owner is counted separately.
	if _, err := svc.Schedule(appOwner("app-other-cap"), ScheduleSpec{
		Kind: ScheduleKindAt,
		In:   time.Hour,
	}, ""); err != nil {
		t.Fatalf("another owner must be unaffected by the first owner's quota: %v", err)
	}

	// A canceled entry frees quota again.
	if err := svc.CancelSchedule(appOwner("app-cap"), ids[0]); err != nil {
		t.Fatalf("failed to cancel a quota entry: %v", err)
	}
	if _, err := svc.Schedule(appOwner("app-cap"), ScheduleSpec{
		Kind: ScheduleKindAt,
		In:   time.Hour,
	}, ""); err != nil {
		t.Fatalf("a canceled entry must free its quota: %v", err)
	}
}

func TestScheduleScopeRules(t *testing.T) {
	svc := newTestService(t, fastScheduleOptions(t))
	fires := bindScheduleHandler(t, svc, "app-scope")

	// Without App scope there is no owner to register under.
	if _, err := svc.Schedule(context.Background(), ScheduleSpec{Kind: ScheduleKindAt, In: time.Hour}, ""); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("an unscoped registration must be unauthorized, got %v", err)
	}
	sessionOnly := model.WithAccessContext(context.Background(), model.AccessContext{SessionID: "sess_scope"})
	if _, err := svc.Schedule(sessionOnly, ScheduleSpec{Kind: ScheduleKindAt, In: time.Hour}, ""); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("a caller without App scope must not register, got %v", err)
	}
	if err := svc.SetScheduleHandler(context.Background(), func(context.Context, ScheduleFire) {}); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("an unscoped callback binding must be unauthorized, got %v", err)
	}

	// A tool-call scope registers one-shot entries only: long-term schedules
	// are refused even though the same scope may register an at/in fire.
	tool := toolScope("app-scope", "sess_scope")
	if _, err := svc.Schedule(tool, ScheduleSpec{Kind: ScheduleKindInterval, Every: time.Hour}, ""); !errors.Is(err, ErrForbidden) {
		t.Fatalf("a tool-call scope must not register an interval, got %v", err)
	}
	if _, err := svc.Schedule(tool, ScheduleSpec{Kind: ScheduleKindCron, Cron: "* * * * *"}, ""); !errors.Is(err, ErrForbidden) {
		t.Fatalf("a tool-call scope must not register a cron schedule, got %v", err)
	}
	toolReceipt, err := svc.Schedule(tool, ScheduleSpec{Kind: ScheduleKindAt, In: 80 * time.Millisecond}, "")
	if err != nil {
		t.Fatalf("a tool-call scope must still register a one-shot: %v", err)
	}

	fire := waitForFire(t, fires, 3*time.Second)
	if fire.ScheduleID != toolReceipt.ID || fire.Late {
		t.Fatalf("the tool-scope one-shot must fire to its App's callback, got %+v", fire)
	}

	// Background App scope owns the long-term kinds the tool scope was refused.
	if _, err := svc.Schedule(appOwner("app-scope"), ScheduleSpec{Kind: ScheduleKindInterval, Every: time.Hour}, ""); err != nil {
		t.Fatalf("background App scope must register an interval: %v", err)
	}
}

func TestScheduleSpecValidation(t *testing.T) {
	svc := newTestService(t, Options{
		DataDir:             t.TempDir(),
		ScheduleMinInterval: 200 * time.Millisecond,
		ScheduleMaxPerOwner: 8,
	})
	ctx := appOwner("app-valid")

	cases := []struct {
		name    string
		spec    ScheduleSpec
		wantErr bool
	}{
		{"unknown kind", ScheduleSpec{Kind: "hourly"}, true},
		{"at without time", ScheduleSpec{Kind: ScheduleKindAt}, true},
		{"at with both forms", ScheduleSpec{Kind: ScheduleKindAt, At: time.Now().Add(time.Hour), In: time.Second}, true},
		{"at in the past", ScheduleSpec{Kind: ScheduleKindAt, At: time.Now().Add(-time.Minute)}, true},
		{"at inside the floor", ScheduleSpec{Kind: ScheduleKindAt, In: 100 * time.Millisecond}, true},
		{"interval missing", ScheduleSpec{Kind: ScheduleKindInterval}, true},
		{"interval below the floor", ScheduleSpec{Kind: ScheduleKindInterval, Every: 100 * time.Millisecond}, true},
		{"interval carrying a cron field", ScheduleSpec{Kind: ScheduleKindInterval, Every: time.Second, Cron: "* * * * *"}, true},
		{"cron missing", ScheduleSpec{Kind: ScheduleKindCron}, true},
		{"cron unparsable", ScheduleSpec{Kind: ScheduleKindCron, Cron: "not a cron"}, true},
		{"cron carrying an interval field", ScheduleSpec{Kind: ScheduleKindCron, Cron: "* * * * *", Every: time.Second}, true},
		{"invalid payload", ScheduleSpec{Kind: ScheduleKindAt, In: time.Second, Payload: json.RawMessage("{oops")}, true},
		{"one-shot", ScheduleSpec{Kind: ScheduleKindAt, In: 400 * time.Millisecond}, false},
		{"interval", ScheduleSpec{Kind: ScheduleKindInterval, Every: 500 * time.Millisecond}, false},
		{"cron", ScheduleSpec{Kind: ScheduleKindCron, Cron: "*/5 * * * *"}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := svc.Schedule(ctx, tc.spec, "")
			if tc.wantErr && !errors.Is(err, ErrInvalid) {
				t.Fatalf("expected ErrInvalid, got %v", err)
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("expected a valid registration, got %v", err)
			}
		})
	}
}

func TestScheduleMinimumIntervalFloor(t *testing.T) {
	svc := newTestService(t, Options{
		DataDir:             t.TempDir(),
		ScheduleMinInterval: 90 * time.Second,
		ScheduleMaxPerOwner: 8,
	})
	ctx := appOwner("app-floor")

	// A standard minute cron has a 60s gap, which the 90s floor refuses.
	if _, err := svc.Schedule(ctx, ScheduleSpec{Kind: ScheduleKindCron, Cron: "* * * * *"}, ""); !errors.Is(err, ErrInvalid) {
		t.Fatalf("a cron tighter than the floor must be refused, got %v", err)
	}
	if _, err := svc.Schedule(ctx, ScheduleSpec{Kind: ScheduleKindInterval, Every: 30 * time.Second}, ""); !errors.Is(err, ErrInvalid) {
		t.Fatalf("an interval tighter than the floor must be refused, got %v", err)
	}
	if _, err := svc.Schedule(ctx, ScheduleSpec{Kind: ScheduleKindInterval, Every: 2 * time.Minute}, ""); err != nil {
		t.Fatalf("an interval at the floor must register: %v", err)
	}
}

func TestScheduleRegistrationIdempotentByOperation(t *testing.T) {
	svc := newTestService(t, fastScheduleOptions(t))
	ctx := appOwner("app-op")

	first, err := svc.Schedule(ctx, ScheduleSpec{Kind: ScheduleKindAt, In: time.Hour}, "op-deadline")
	if err != nil {
		t.Fatalf("failed to register the first schedule: %v", err)
	}
	again, err := svc.Schedule(ctx, ScheduleSpec{Kind: ScheduleKindAt, In: time.Hour}, "op-deadline")
	if err != nil {
		t.Fatalf("failed to repeat the registration: %v", err)
	}
	if again.ID != first.ID {
		t.Fatalf("the same operation must return the original receipt, got %s then %s", first.ID, again.ID)
	}
	var rows int
	if err := svc.db.QueryRow(
		`SELECT COUNT(*) FROM app_schedules WHERE owner_id = ? AND operation_id = ?`, "app-op", "op-deadline",
	).Scan(&rows); err != nil {
		t.Fatalf("failed to count the operation's rows: %v", err)
	}
	if rows != 1 {
		t.Fatalf("the same operation must stay one row, got %d", rows)
	}

	third, err := svc.Schedule(ctx, ScheduleSpec{Kind: ScheduleKindAt, In: time.Hour}, "op-other")
	if err != nil {
		t.Fatalf("failed to register a different operation: %v", err)
	}
	if third.ID == first.ID {
		t.Fatalf("a different operation must schedule independently, got %s", third.ID)
	}

	fourth, err := svc.Schedule(ctx, ScheduleSpec{Kind: ScheduleKindAt, In: time.Hour}, "")
	if err != nil {
		t.Fatalf("failed to register without an operation id: %v", err)
	}
	fifth, err := svc.Schedule(ctx, ScheduleSpec{Kind: ScheduleKindAt, In: time.Hour}, "")
	if err != nil {
		t.Fatalf("failed to register a second time without an operation id: %v", err)
	}
	if fourth.ID == fifth.ID {
		t.Fatalf("without an operation id every registration must be a new schedule, got %s twice", fourth.ID)
	}
}

func TestScheduleCallbackRebindDeliversOnce(t *testing.T) {
	svc := newTestService(t, fastScheduleOptions(t))
	first := bindScheduleHandler(t, svc, "app-rebind")
	second := make(chan ScheduleFire, 256)
	// The second binding replaces the first.
	if err := svc.SetScheduleHandler(appOwner("app-rebind"), func(_ context.Context, fire ScheduleFire) {
		select {
		case second <- fire:
		default:
		}
	}); err != nil {
		t.Fatalf("failed to rebind the schedule handler: %v", err)
	}

	if _, err := svc.Schedule(appOwner("app-rebind"), ScheduleSpec{
		Kind: ScheduleKindAt,
		In:   80 * time.Millisecond,
	}, ""); err != nil {
		t.Fatalf("failed to register the one-shot schedule: %v", err)
	}
	fire := waitForFire(t, second, 3*time.Second)
	if fire.Late {
		t.Fatalf("the rebound handler must receive the fire on time, got %+v", fire)
	}
	assertNoFire(t, first, 400*time.Millisecond)
}

func TestScheduleAfterClose(t *testing.T) {
	svc := newTestService(t, fastScheduleOptions(t))
	if err := svc.Close(); err != nil {
		t.Fatalf("failed to close the service: %v", err)
	}
	if _, err := svc.Schedule(appOwner("app-closed"), ScheduleSpec{Kind: ScheduleKindAt, In: time.Hour}, ""); !errors.Is(err, ErrClosed) {
		t.Fatalf("registration after close must report ErrClosed, got %v", err)
	}
	if err := svc.CancelSchedule(appOwner("app-closed"), "sch_any"); !errors.Is(err, ErrClosed) {
		t.Fatalf("cancellation after close must report ErrClosed, got %v", err)
	}
	if err := svc.SetScheduleHandler(appOwner("app-closed"), func(context.Context, ScheduleFire) {}); !errors.Is(err, ErrClosed) {
		t.Fatalf("callback binding after close must report ErrClosed, got %v", err)
	}
}

func TestScheduleOperationConflictOnDifferentRequest(t *testing.T) {
	svc := newTestService(t, fastScheduleOptions(t))
	ctx := appOwner("app-conflict")

	first, err := svc.Schedule(ctx, ScheduleSpec{
		Kind:    ScheduleKindAt,
		In:      time.Hour,
		Payload: json.RawMessage(`{"task":"A"}`),
	}, "op-deadline")
	if err != nil {
		t.Fatalf("failed to register the first request: %v", err)
	}

	// A different payload under the same operation reports a conflict instead
	// of returning the other request's schedule.
	if _, err := svc.Schedule(ctx, ScheduleSpec{
		Kind:    ScheduleKindAt,
		In:      time.Hour,
		Payload: json.RawMessage(`{"task":"B"}`),
	}, "op-deadline"); !errors.Is(err, ErrScheduleConflict) {
		t.Fatalf("a changed payload must report a conflict, got %v", err)
	}
	// A different time field is a different request too.
	if _, err := svc.Schedule(ctx, ScheduleSpec{
		Kind:    ScheduleKindAt,
		In:      2 * time.Hour,
		Payload: json.RawMessage(`{"task":"A"}`),
	}, "op-deadline"); !errors.Is(err, ErrScheduleConflict) {
		t.Fatalf("a changed time field must report a conflict, got %v", err)
	}

	// The same JSON with different spacing is a different request: the identity
	// compares the submitted bytes, not their compacted form.
	if _, err := svc.Schedule(ctx, ScheduleSpec{
		Kind:    ScheduleKindAt,
		In:      time.Hour,
		Payload: json.RawMessage(`{ "task": "A" }`),
	}, "op-deadline"); !errors.Is(err, ErrScheduleConflict) {
		t.Fatalf("a payload whose bytes differ must report a conflict, got %v", err)
	}

	// The identical request still recovers the original receipt: a relative
	// one-shot keeps one identity even though the retry resolves a new instant.
	again, err := svc.Schedule(ctx, ScheduleSpec{
		Kind:    ScheduleKindAt,
		In:      time.Hour,
		Payload: json.RawMessage(`{"task":"A"}`),
	}, "op-deadline")
	if err != nil {
		t.Fatalf("the identical request must recover the receipt: %v", err)
	}
	if again.ID != first.ID || !again.NextFireAt.Equal(first.NextFireAt) {
		t.Fatalf("the identical request must return the original receipt, got %+v then %+v", first, again)
	}
	var rows int
	if err := svc.db.QueryRow(
		`SELECT COUNT(*) FROM app_schedules WHERE owner_id = ? AND operation_id = ?`, "app-conflict", "op-deadline",
	).Scan(&rows); err != nil {
		t.Fatalf("failed to count the operation rows: %v", err)
	}
	if rows != 1 {
		t.Fatalf("a conflicting operation must stay one row, got %d", rows)
	}
}

func TestScheduleExpiredDeadlineReplayReturnsOriginal(t *testing.T) {
	svc := newTestService(t, fastScheduleOptions(t))
	fires := bindScheduleHandler(t, svc, "app-expired")
	ctx := appOwner("app-expired")
	spec := ScheduleSpec{
		Kind:    ScheduleKindAt,
		At:      time.Now().UTC().Add(150 * time.Millisecond),
		Payload: json.RawMessage(`{"task":"deadline"}`),
	}

	first, err := svc.Schedule(ctx, spec, "op-expired")
	if err != nil {
		t.Fatalf("failed to register the absolute deadline: %v", err)
	}
	if fire := waitForFire(t, fires, 3*time.Second); fire.ScheduleID != first.ID {
		t.Fatalf("unexpected fire %+v", fire)
	}

	// The same request replayed after the deadline recovers the original
	// receipt instead of failing the lead-time validation as a new entry.
	again, err := svc.Schedule(ctx, spec, "op-expired")
	if err != nil {
		t.Fatalf("a replay after the deadline must recover the receipt, got %v", err)
	}
	if again.ID != first.ID || again.NextFireAt != first.NextFireAt {
		t.Fatalf("the expired replay must return the original schedule, got %+v then %+v", first, again)
	}
	assertNoFire(t, fires, 300*time.Millisecond)
}

func TestScheduleCancelKeepsOperationTombstone(t *testing.T) {
	svc := newTestService(t, fastScheduleOptions(t))
	fires := bindScheduleHandler(t, svc, "app-tombstone")
	ctx := appOwner("app-tombstone")
	spec := ScheduleSpec{
		Kind:    ScheduleKindInterval,
		Every:   150 * time.Millisecond,
		Payload: json.RawMessage(`{"task":"tick"}`),
	}

	receipt, err := svc.Schedule(ctx, spec, "op-tick")
	if err != nil {
		t.Fatalf("failed to register the interval: %v", err)
	}
	if fire := waitForFire(t, fires, 3*time.Second); fire.ScheduleID != receipt.ID {
		t.Fatalf("unexpected fire %+v", fire)
	}
	if err := svc.CancelSchedule(ctx, receipt.ID); err != nil {
		t.Fatalf("failed to cancel the schedule: %v", err)
	}

	// Replaying the cancelled registration must not arm a new timer or create
	// a second row: the original receipt comes back and the tombstone stays.
	again, err := svc.Schedule(ctx, spec, "op-tick")
	if err != nil {
		t.Fatalf("a replay of the cancelled operation must return the original receipt: %v", err)
	}
	if again.ID != receipt.ID {
		t.Fatalf("the replay must not create a new schedule, got %s then %s", receipt.ID, again.ID)
	}
	var (
		rows     int
		active   int
		canceled int
	)
	if err := svc.db.QueryRow(
		`SELECT COUNT(*), SUM(enabled), SUM(canceled_at IS NOT NULL) FROM app_schedules WHERE owner_id = ? AND operation_id = ?`,
		"app-tombstone", "op-tick",
	).Scan(&rows, &active, &canceled); err != nil {
		t.Fatalf("failed to inspect the operation row: %v", err)
	}
	if rows != 1 || active != 0 || canceled != 1 {
		t.Fatalf("cancel must leave one inactive tombstone, got rows=%d active=%d canceled=%d", rows, active, canceled)
	}
	assertNoFire(t, fires, 400*time.Millisecond)
	if err := svc.CancelSchedule(ctx, receipt.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("a repeated cancel must report not found, got %v", err)
	}
}

func TestScheduleCronFloorCoversEveryGap(t *testing.T) {
	svc := newTestService(t, Options{
		DataDir:             t.TempDir(),
		ScheduleMinInterval: 90 * time.Second,
		ScheduleMaxPerOwner: 8,
	})
	ctx := appOwner("app-cron-floor")

	// Adjacent minutes repeat every hour: where the registration lands in the
	// hour must not hide the 1m gap behind one longer first interval.
	if _, err := svc.Schedule(ctx, ScheduleSpec{Kind: ScheduleKindCron, Cron: "5,6 * * * *"}, ""); !errors.Is(err, ErrInvalid) {
		t.Fatalf("a recurring 1m gap must be refused below the 90s floor, got %v", err)
	}
	if _, err := svc.Schedule(ctx, ScheduleSpec{Kind: ScheduleKindCron, Cron: "*/5 * * * *"}, ""); err != nil {
		t.Fatalf("a five-minute cadence must clear the floor: %v", err)
	}
	if _, err := svc.Schedule(ctx, ScheduleSpec{Kind: ScheduleKindCron, Cron: "* * * * * *"}, ""); !errors.Is(err, ErrInvalid) {
		t.Fatalf("a per-second cron must be refused below the 90s floor, got %v", err)
	}
	if _, err := svc.Schedule(ctx, ScheduleSpec{Kind: ScheduleKindCron, Cron: "@every 60s"}, ""); !errors.Is(err, ErrInvalid) {
		t.Fatalf("@every below the floor must be refused, got %v", err)
	}
	if _, err := svc.Schedule(ctx, ScheduleSpec{Kind: ScheduleKindCron, Cron: "@every 90s"}, ""); err != nil {
		t.Fatalf("@every at the floor must register: %v", err)
	}
	if _, err := svc.Schedule(ctx, ScheduleSpec{Kind: ScheduleKindCron, Cron: "0 0 * * *"}, ""); err != nil {
		t.Fatalf("a daily schedule keeps 24h between fires and must clear the floor: %v", err)
	}
}

func TestScheduleAcceptsTheMinimumLeadTime(t *testing.T) {
	svc := newTestService(t, Options{DataDir: t.TempDir()})
	ctx := appOwner("app-min-lead")

	if _, err := svc.Schedule(ctx, ScheduleSpec{Kind: ScheduleKindAt, In: DefaultScheduleMinInterval}, ""); err != nil {
		t.Fatalf("a one-shot exactly at the minimum lead must register: %v", err)
	}
	if _, err := svc.Schedule(ctx, ScheduleSpec{Kind: ScheduleKindAt, In: DefaultScheduleMinInterval - 10*time.Millisecond}, ""); !errors.Is(err, ErrInvalid) {
		t.Fatalf("a one-shot inside the minimum lead must be refused, got %v", err)
	}
	if _, err := svc.Schedule(ctx, ScheduleSpec{Kind: ScheduleKindInterval, Every: DefaultScheduleMinInterval}, ""); err != nil {
		t.Fatalf("an interval exactly at the minimum must register: %v", err)
	}
	if _, err := svc.Schedule(ctx, ScheduleSpec{Kind: ScheduleKindCron, Cron: "* * * * * *"}, ""); err != nil {
		t.Fatalf("a per-second cron exactly at the minimum must register: %v", err)
	}
}

func TestScheduleCancelledContextDoesNotRegister(t *testing.T) {
	svc := newTestService(t, fastScheduleOptions(t))
	ctx, cancel := context.WithCancel(appOwner("app-cancelled"))
	cancel()

	if _, err := svc.Schedule(ctx, ScheduleSpec{Kind: ScheduleKindAt, In: time.Hour}, "op-cancelled"); !errors.Is(err, context.Canceled) {
		t.Fatalf("a cancelled App context must not register, got %v", err)
	}
	var rows int
	if err := svc.db.QueryRow(`SELECT COUNT(*) FROM app_schedules WHERE owner_id = ?`, "app-cancelled").Scan(&rows); err != nil {
		t.Fatalf("failed to count the owner's rows: %v", err)
	}
	if rows != 0 {
		t.Fatalf("a cancelled App context must not write a schedule, got %d rows", rows)
	}
}

func TestScheduleCronFloorCoversRepeatedWallClockTime(t *testing.T) {
	if _, err := time.LoadLocation("America/New_York"); err != nil {
		t.Skipf("zone data for America/New_York is unavailable: %v", err)
	}
	const expr = "CRON_TZ=America/New_York 30 1 * * *"
	sched, err := scheduleCronParser.Parse(expr)
	if err != nil {
		t.Fatalf("failed to parse the zoned cron expression: %v", err)
	}

	// The fall-back repeats 01:30 local time, so the schedule really fires an
	// hour apart even though its fields state one firing a day.
	first := sched.Next(time.Date(2026, 10, 31, 12, 0, 0, 0, time.UTC))
	second := sched.Next(first)
	if gap := second.Sub(first); gap != time.Hour {
		t.Fatalf("the repeated wall-clock time must fire an hour apart, got %v (%v then %v)", gap, first, second)
	}

	svc := newTestService(t, Options{
		DataDir:             t.TempDir(),
		ScheduleMinInterval: 2 * time.Hour,
		ScheduleMaxPerOwner: 8,
	})
	ctx := appOwner("app-cron-dst")
	_, err = svc.Schedule(ctx, ScheduleSpec{Kind: ScheduleKindCron, Cron: expr}, "")
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("a cron whose real gap falls to 1h must be refused by a 2h floor, got %v", err)
	}
	if err != nil && !strings.Contains(err.Error(), "1h0m0s") {
		t.Fatalf("the refusal must state the gap it measured, got %v", err)
	}
	// A daily schedule away from the repeated hour keeps at least 23h and passes.
	if _, err := svc.Schedule(ctx, ScheduleSpec{Kind: ScheduleKindCron, Cron: "CRON_TZ=America/New_York 0 3 * * *"}, ""); err != nil {
		t.Fatalf("a daily schedule away from the repeated hour must clear the floor: %v", err)
	}
	// The floor decides, not the zone: the same expression passes at a floor
	// equal to the gap it really keeps.
	hourly := newTestService(t, Options{
		DataDir:             t.TempDir(),
		ScheduleMinInterval: time.Hour,
		ScheduleMaxPerOwner: 8,
	})
	if _, err := hourly.Schedule(appOwner("app-cron-dst"), ScheduleSpec{Kind: ScheduleKindCron, Cron: expr}, ""); err != nil {
		t.Fatalf("the same expression must register at a floor equal to its real gap: %v", err)
	}
}

func TestAdvanceCronFireSkipsTheRepeatedWallClockTime(t *testing.T) {
	if _, err := time.LoadLocation("America/New_York"); err != nil {
		t.Skipf("zone data for America/New_York is unavailable: %v", err)
	}
	sched, err := scheduleCronParser.Parse("CRON_TZ=America/New_York 30 1 * * *")
	if err != nil {
		t.Fatalf("failed to parse the zoned cron expression: %v", err)
	}

	// The fire being claimed is the 01:30 EDT occurrence; the next raw
	// occurrence is the repeated 01:30 EST one, only an hour later.
	previous := time.Date(2026, 11, 1, 5, 30, 0, 0, time.UTC)
	now := previous.Add(time.Minute)
	if raw := sched.Next(now.In(time.Local)); raw.Sub(previous) != time.Hour {
		t.Fatalf("the fixture must sit one hour before the repeated occurrence, got %v", raw.Sub(previous))
	}
	next := advanceCronFire(sched, previous, now, 2*time.Hour)
	want := time.Date(2026, 11, 2, 6, 30, 0, 0, time.UTC)
	if !next.Equal(want) {
		t.Fatalf("the guard must skip the repeated occurrence, got %v", next)
	}
	if gap := next.Sub(previous); gap < 2*time.Hour {
		t.Fatalf("the guard must keep at least the floor, got %v", gap)
	}
}
