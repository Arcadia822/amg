// Command schedsmoke is the isolated verification program for the Core
// scheduler (FAC-31). It drives the scheduler component directly against one
// private data directory, in two process phases so the downtime between them is
// a real process exit rather than an in-process pause.
//
// It never invents success: every observation is printed as a JSON line, every
// failed expectation increments the failure count, and the process exits
// non-zero when any expectation fails.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/model"
)

const appID = "schedsmoke"

type meta struct {
	Case string `json:"case"`
}

type fireLine struct {
	Event      string    `json:"event"`
	Phase      string    `json:"phase"`
	Case       string    `json:"case"`
	ScheduleID string    `json:"schedule_id"`
	DueAt      time.Time `json:"due_at"`
	FiredAt    time.Time `json:"fired_at"`
	Late       bool      `json:"late"`
}

var failures int

func emit(v any) {
	encoded, err := json.Marshal(v)
	if err != nil {
		fatal("failed to encode output: %v", err)
	}
	fmt.Println(string(encoded))
}

func fatal(format string, args ...any) {
	emit(map[string]any{"event": "fatal", "detail": fmt.Sprintf(format, args...)})
	os.Exit(2)
}

func pass(name, detail string) {
	emit(map[string]any{"event": "pass", "name": name, "detail": detail})
}

func fail(name, detail string) {
	failures++
	emit(map[string]any{"event": "fail", "name": name, "detail": detail})
}

func appCtx() context.Context {
	return core.WithAppScope(context.Background(), appID)
}

func toolCtx() context.Context {
	return model.WithAccessContext(appCtx(), model.AccessContext{SessionID: "sess_schedsmoke"})
}

func payloadOf(c string) json.RawMessage {
	return json.RawMessage(`{"case":"` + c + `"}`)
}

// bindHandler attaches the owner's due callback: fires are printed and counted
// per case so every expectation below observes deliveries, never internal state.
func bindHandler(svc *core.Service, phase string, fires chan<- core.ScheduleFire) {
	err := svc.SetScheduleHandler(appCtx(), func(_ context.Context, fire core.ScheduleFire) {
		var m meta
		_ = json.Unmarshal(fire.Payload, &m)
		emit(fireLine{
			Event:      "fired",
			Phase:      phase,
			Case:       m.Case,
			ScheduleID: fire.ScheduleID,
			DueAt:      fire.DueAt,
			FiredAt:    fire.FiredAt,
			Late:       fire.Late,
		})
		select {
		case fires <- fire:
		default:
		}
	})
	if err != nil {
		fatal("failed to bind the schedule handler: %v", err)
	}
}

func caseOf(fire core.ScheduleFire) string {
	var m meta
	_ = json.Unmarshal(fire.Payload, &m)
	return m.Case
}

// recvCase waits for the first fire of one case, skipping the other schedules
// that keep firing in the background, and reports whether it arrived in time.
func recvCase(fires <-chan core.ScheduleFire, want string, within time.Duration) (core.ScheduleFire, bool) {
	deadline := time.After(within)
	for {
		select {
		case fire := <-fires:
			if caseOf(fire) == want {
				return fire, true
			}
		case <-deadline:
			return core.ScheduleFire{}, false
		}
	}
}

// drainWindow collects every fire inside a fixed observation window.
func drainWindow(fires <-chan core.ScheduleFire, during time.Duration) []core.ScheduleFire {
	var collected []core.ScheduleFire
	deadline := time.After(during)
	for {
		select {
		case fire := <-fires:
			collected = append(collected, fire)
		case <-deadline:
			return collected
		}
	}
}

func register(svc *core.Service, name string, spec core.ScheduleSpec, operationID string) core.ScheduleReceipt {
	receipt, err := svc.Schedule(appCtx(), spec, operationID)
	if err != nil {
		fatal("failed to register %s: %v", name, err)
	}
	emit(map[string]any{
		"event": "registered", "case": name, "id": receipt.ID,
		"kind": receipt.Kind, "next_fire_at": receipt.NextFireAt,
	})
	return receipt
}

// expectRefused asserts that a registration is refused with the wanted error.
func expectRefused(name string, err error, want error, wantUnauthorized bool) {
	switch {
	case wantUnauthorized && errors.Is(err, core.ErrUnauthorized):
		pass(name, "refused as unauthorized")
	case want != nil && errors.Is(err, want):
		pass(name, "refused as required")
	case err == nil:
		fail(name, "registration was accepted but must be refused")
	default:
		fail(name, fmt.Sprintf("wrong error: %v", err))
	}
}

func runRegister(dataDir string) {
	svc, err := core.New(context.Background(), core.Options{DataDir: dataDir})
	if err != nil {
		fatal("failed to start the first run: %v", err)
	}
	defer func() {
		if err := svc.Close(); err != nil {
			fatal("failed to stop the first run: %v", err)
		}
	}()

	fires := make(chan core.ScheduleFire, 512)
	bindHandler(svc, "register", fires)

	// Scope probes: no scope cannot register at all, a tool-call scope cannot
	// register long-term schedules, and the same tool-call scope still
	// registers a one-shot owned by its App.
	expectRefused("no_scope_interval_refused",
		intervalProbe(svc, context.Background(), time.Hour),
		nil, true)
	expectRefused("tool_scope_interval_refused",
		intervalProbe(svc, toolCtx(), time.Hour),
		core.ErrForbidden, false)
	expectRefused("tool_scope_cron_refused",
		toolCronProbe(svc),
		core.ErrForbidden, false)
	register(svc, "tool-at", core.ScheduleSpec{Kind: core.ScheduleKindAt, In: 1500 * time.Millisecond, Payload: payloadOf("tool-at")}, "")

	// The three schedule kinds under App scope.
	oneshot := register(svc, "oneshot", core.ScheduleSpec{Kind: core.ScheduleKindAt, In: 2 * time.Second, Payload: payloadOf("oneshot")}, "op-onseshot")
	register(svc, "interval", core.ScheduleSpec{Kind: core.ScheduleKindInterval, Every: time.Second, Payload: payloadOf("interval")}, "")
	register(svc, "cron", core.ScheduleSpec{Kind: core.ScheduleKindCron, Cron: "* * * * * *", Payload: payloadOf("cron")}, "")

	// This absolute one-shot is replayed after it fires: the request identity
	// must be matched before the lead-time check, or the retry would be
	// refused as an expired registration.
	absoluteAt := time.Now().UTC().Add(2500 * time.Millisecond)
	absolute := register(svc, "absolute", core.ScheduleSpec{Kind: core.ScheduleKindAt, At: absoluteAt, Payload: payloadOf("absolute")}, "op-absolute")

	// One-shot registration with the same operation id returns the original
	// schedule instead of a second row.
	if again, err := svc.Schedule(appCtx(), core.ScheduleSpec{Kind: core.ScheduleKindAt, In: 2 * time.Second, Payload: payloadOf("oneshot")}, "op-onseshot"); err != nil {
		fail("operation_id_replay", fmt.Sprintf("replay failed: %v", err))
	} else if again.ID != oneshot.ID {
		fail("operation_id_replay", fmt.Sprintf("replay created %s instead of %s", again.ID, oneshot.ID))
	} else {
		pass("operation_id_replay", "same operation returned "+again.ID)
	}

	// The same operation id with a different payload is a conflict, not a
	// second registration of the changed request.
	if _, err := svc.Schedule(appCtx(), core.ScheduleSpec{Kind: core.ScheduleKindAt, In: 2 * time.Second, Payload: payloadOf("other")}, "op-onseshot"); !errors.Is(err, core.ErrScheduleConflict) {
		fail("operation_conflict", fmt.Sprintf("expected ErrScheduleConflict, got %v", err))
	} else {
		pass("operation_conflict", "a changed payload was refused under the original operation")
	}

	// The default floor refuses a sub-second interval.
	if _, err := svc.Schedule(appCtx(), core.ScheduleSpec{Kind: core.ScheduleKindInterval, Every: 500 * time.Millisecond}, ""); !errors.Is(err, core.ErrInvalid) {
		fail("default_min_interval", fmt.Sprintf("expected ErrInvalid for 500ms, got %v", err))
	} else {
		pass("default_min_interval", "500ms interval refused by the 1s floor")
	}

	// Every kind fires exactly once per observed occurrence before this run exits.
	want := map[string]bool{"oneshot": false, "interval": false, "cron": false, "tool-at": false, "absolute": false}
	deadline := time.After(8 * time.Second)
collect:
	for {
		select {
		case fire := <-fires:
			if _, tracked := want[caseOf(fire)]; tracked {
				want[caseOf(fire)] = true
			}
			done := true
			for _, seen := range want {
				if !seen {
					done = false
				}
			}
			if done {
				break collect
			}
		case <-deadline:
			break collect
		}
	}
	for name, seen := range want {
		if seen {
			pass(name+"_fired", "observed before the first run exited")
		} else {
			fail(name+"_fired", "no fire observed before the first run exited")
		}
	}

	// The identical absolute request replayed after its deadline recovers the
	// original receipt instead of failing as an expired registration.
	replayed, err := svc.Schedule(appCtx(), core.ScheduleSpec{Kind: core.ScheduleKindAt, At: absoluteAt, Payload: payloadOf("absolute")}, "op-absolute")
	switch {
	case err != nil:
		fail("operation_expired_replay", fmt.Sprintf("expected the original receipt, got %v", err))
	case replayed.ID != absolute.ID:
		fail("operation_expired_replay", fmt.Sprintf("replay created %s instead of %s", replayed.ID, absolute.ID))
	default:
		pass("operation_expired_replay", "the expired absolute replay recovered "+replayed.ID)
	}

	// This one is registered last and comes due only while the process is gone:
	// the second run must backfill it exactly once with late=true.
	missed := register(svc, "missed", core.ScheduleSpec{Kind: core.ScheduleKindAt, In: 3 * time.Second, Payload: payloadOf("missed")}, "")
	emit(map[string]any{"event": "downtime_starts", "case": "missed", "id": missed.ID, "fires_at": missed.NextFireAt})

}

// intervalProbe registers an interval under the given scope and returns the
// error without any other observation.
func intervalProbe(svc *core.Service, ctx context.Context, every time.Duration) error {
	_, err := svc.Schedule(ctx, core.ScheduleSpec{Kind: core.ScheduleKindInterval, Every: every}, "")
	return err
}

func toolCronProbe(svc *core.Service) error {
	_, err := svc.Schedule(toolCtx(), core.ScheduleSpec{Kind: core.ScheduleKindCron, Cron: "* * * * *"}, "")
	return err
}

func runRecover(dataDir string) {
	svc, err := core.New(context.Background(), core.Options{DataDir: dataDir})
	if err != nil {
		fatal("failed to start the recovery run: %v", err)
	}
	defer func() {
		if err := svc.Close(); err != nil {
			fatal("failed to stop the recovery run: %v", err)
		}
	}()

	fires := make(chan core.ScheduleFire, 512)
	bindHandler(svc, "recover", fires)

	// The whole observation window: every schedule whose occurrence passed
	// during the downtime must appear exactly once with late=true, then
	// resume on time; the schedules that already fired must stay silent.
	collected := drainWindow(fires, 6*time.Second)
	byCase := map[string][]core.ScheduleFire{}
	for _, fire := range collected {
		byCase[caseOf(fire)] = append(byCase[caseOf(fire)], fire)
	}

	missed := byCase["missed"]
	if len(missed) != 1 || !missed[0].Late {
		fail("missed_backfilled_once_late", fmt.Sprintf("expected exactly one late fire, got %d (%+v)", len(missed), missed))
	} else {
		pass("missed_backfilled_once_late", fmt.Sprintf("one fire, late=true, due %s", missed[0].DueAt.Format(time.RFC3339Nano)))
	}
	for _, name := range []string{"interval", "cron"} {
		got := byCase[name]
		lateCount, onTimeAfter := 0, false
		for i, fire := range got {
			if fire.Late {
				lateCount++
				if i != 0 {
					onTimeAfter = true
				}
			}
		}
		switch {
		case len(got) == 0:
			fail(name+"_resumes_after_catchup", "no fire observed in the window")
		case lateCount != 1:
			fail(name+"_resumes_after_catchup", fmt.Sprintf("expected exactly one late catch-up, got %d in %d fires", lateCount, len(got)))
		case len(got) < 2:
			fail(name+"_resumes_after_catchup", fmt.Sprintf("expected the cadence to resume after the catch-up, got %d fire(s)", len(got)))
		case onTimeAfter:
			fail(name+"_resumes_after_catchup", "a late fire appeared after the first catch-up")
		case got[0].Late != true:
			fail(name+"_resumes_after_catchup", fmt.Sprintf("the first fire must be the late catch-up, got %+v", got[0]))
		default:
			pass(name+"_resumes_after_catchup", fmt.Sprintf("1 late catch-up then %d on-time fires", len(got)-1))
		}
	}
	for _, name := range []string{"oneshot", "tool-at"} {
		if len(byCase[name]) != 0 {
			fail(name+"_fired_once_across_restart", fmt.Sprintf("already-fired schedule fired again: %+v", byCase[name]))
		} else {
			pass(name+"_fired_once_across_restart", "no second fire after the restart")
		}
	}

	// Cancellation stops future fires only: this schedule fires once, is
	// canceled, and must stay silent for several periods afterwards.
	cancelled := register(svc, "cancel", core.ScheduleSpec{Kind: core.ScheduleKindInterval, Every: time.Second, Payload: payloadOf("cancel")}, "op-cancel")
	firstCancel, ok := recvCase(fires, "cancel", 3*time.Second)
	if !ok {
		fail("cancel_then_silent", "the cancel-case schedule never fired")
	} else if err := svc.CancelSchedule(appCtx(), cancelled.ID); err != nil {
		fail("cancel_then_silent", fmt.Sprintf("cancel failed: %v", err))
	} else {
		emit(map[string]any{"event": "cancelled", "case": "cancel", "id": cancelled.ID, "first_due_at": firstCancel.DueAt})
		afterCancel := 0
		for _, fire := range drainWindow(fires, 2500*time.Millisecond) {
			if caseOf(fire) == "cancel" {
				afterCancel++
			}
		}
		if afterCancel != 0 {
			fail("cancel_then_silent", fmt.Sprintf("%d fires after the cancel", afterCancel))
		} else {
			pass("cancel_then_silent", "no fire after the cancel")
			// The cancelled registration replays into its tombstone: the
			// original receipt comes back and the timer stays off.
			replayed, err := svc.Schedule(appCtx(), core.ScheduleSpec{Kind: core.ScheduleKindInterval, Every: time.Second, Payload: payloadOf("cancel")}, "op-cancel")
			switch {
			case err != nil:
				fail("cancel_operation_tombstone", fmt.Sprintf("replay failed: %v", err))
			case replayed.ID != cancelled.ID:
				fail("cancel_operation_tombstone", fmt.Sprintf("replay created %s instead of %s", replayed.ID, cancelled.ID))
			default:
				rearmed := 0
				for _, fire := range drainWindow(fires, 1500*time.Millisecond) {
					if caseOf(fire) == "cancel" {
						rearmed++
					}
				}
				if rearmed != 0 {
					fail("cancel_operation_tombstone", fmt.Sprintf("%d fires after the replay", rearmed))
				} else {
					pass("cancel_operation_tombstone", "the cancelled operation kept its tombstone and stayed silent")
				}
			}
		}
	}

	// Owner quota: the default cap admits exactly 100 active schedules and
	// refuses the next one, with a separate owner unaffected.
	limitCtx := core.WithAppScope(context.Background(), "schedsmoke-limit")
	accepted := 0
	var quotaErr error
	for i := range 101 {
		_, err := svc.Schedule(limitCtx, core.ScheduleSpec{Kind: core.ScheduleKindAt, In: 24 * time.Hour}, "")
		if err != nil {
			quotaErr = err
			emit(map[string]any{"event": "quota_probe", "attempt": i + 1, "error": err.Error()})
			break
		}
		accepted++
	}
	if accepted != core.DefaultScheduleMaxPerOwner || !errors.Is(quotaErr, core.ErrScheduleLimit) {
		fail("owner_entry_limit", fmt.Sprintf("accepted %d then error %v, want %d then ErrScheduleLimit", accepted, quotaErr, core.DefaultScheduleMaxPerOwner))
	} else {
		pass("owner_entry_limit", fmt.Sprintf("accepted %d, the next registration refused", accepted))
	}

	emit(map[string]any{"event": "summary", "phase": "recover", "failures": failures})
	if failures > 0 {
		os.Exit(1)
	}
}

func main() {
	phase := flag.String("phase", "", "register | recover")
	dataDir := flag.String("data-dir", "", "private data directory shared by both phases")
	flag.Parse()
	if *dataDir == "" {
		fatal("--data-dir is required")
	}
	switch *phase {
	case "register":
		runRegister(*dataDir)
		emit(map[string]any{"event": "summary", "phase": "register", "failures": failures})
		if failures > 0 {
			os.Exit(1)
		}
	case "recover":
		runRecover(*dataDir)
	default:
		fatal("--phase must be register or recover, got %q", *phase)
	}
}
