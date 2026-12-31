package taskapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

// Sweep reconciles every task against its durable facts: deadlines whose
// callback never arrived, execution sessions that explicitly ended, pending
// effects whose publication is unverified, and age-based compaction. It is the
// recovery path a scheduler callback and a lifecycle hook both fall back on.
func (a *App) Sweep(ctx context.Context) error {
	if a.bg == nil {
		return errf(CodeInvalidArgument, "the task app has no background scope yet")
	}
	s, err := a.read(ctx, a.bg)
	if err != nil {
		return err
	}
	var sweepErrs []error
	for _, id := range sortedTaskIDs(s) {
		if !taskNeedsSweep(s.Tasks[id]) {
			continue
		}
		if err := a.sweepTaskGated(ctx, id); err != nil {
			// One task's failure (for example a full effect list refusing the
			// expiry event) is reported, never disguised as success, and the rest
			// of the store is still reconciled.
			sweepErrs = append(sweepErrs, fmt.Errorf("task %s: %w", id, err))
		}
	}
	if err := a.mutate(ctx, a.bg, func(s *store) (bool, error) {
		return a.compact(s, a.now()), nil
	}); err != nil {
		sweepErrs = append(sweepErrs, err)
	}
	return errors.Join(sweepErrs...)
}

// sweepTask reconciles one task: its persistent deadline, its authoritative
// execution session, and its pending effects.
func (a *App) sweepTask(ctx context.Context, scope model.AppContext, taskID string) error {
	now := a.now()
	if err := a.mutate(ctx, scope, func(s *store) (bool, error) {
		t := s.Tasks[taskID]
		if t == nil || isTerminal(t.Status) {
			return false, nil
		}
		if t.DeadlineAt != nil && !t.DeadlineAt.After(now) {
			if t.Status == StatusPreparing {
				t.Prepare.Cause = "deadline expired before dispatch"
			}
			if err := applyExpiry(a, t, now); err != nil {
				return false, err
			}
			return true, nil
		}
		return false, nil
	}); err != nil {
		return err
	}

	s, err := a.read(ctx, scope)
	if err != nil {
		return err
	}
	t := s.Tasks[taskID]
	if t != nil && !isTerminal(t.Status) {
		launchSession, launchTrigger := "", ""
		// Before acceptance, the authoritative execution session is the one Core
		// registered against this task's own dispatch trigger. An in-session target
		// has no trigger: its receiver fact is the session itself.
		if t.Accept == nil && t.Delivery.ExecutionSessionID == "" {
			switch t.Assignee.Kind {
			case TargetAgent:
				if eff := t.dispatchEffect(); eff != nil {
					if facts, derr := scope.Deliveries(ctx, eff.EffectID, t.Assignee.Target()); derr == nil {
						for _, launch := range facts.Launches {
							if launch.SessionID != "" {
								launchSession, launchTrigger = launch.SessionID, launch.TriggerID
								break
							}
						}
					}
				}
			case TargetSession:
				// An in-session target has no trigger or launch: the named session
				// is its authoritative execution session from the dispatch on, so an
				// explicit end fact must orphan the task before acceptance too.
				launchSession = t.Assignee.ID
			}
		}

		sessionIDs := make([]string, 0, 2)
		if sid := t.activeSessionID(); sid != "" {
			sessionIDs = append(sessionIDs, sid)
		}
		if launchSession != "" && launchSession != t.Delivery.ExecutionSessionID {
			sessionIDs = append(sessionIDs, launchSession)
		}
		ended := map[string]bool{}
		if len(sessionIDs) > 0 {
			facts, ferr := scope.SessionFacts(ctx, sessionIDs)
			if ferr != nil {
				return ferr
			}
			for _, fact := range facts {
				if fact.Status == "ended" {
					ended[fact.SessionID] = true
				}
			}
		}

		if launchSession != "" || len(ended) > 0 {
			if err := a.mutate(ctx, scope, func(s *store) (bool, error) {
				t := s.Tasks[taskID]
				if t == nil || isTerminal(t.Status) {
					return false, nil
				}
				changed := false
				if launchSession != "" && t.Delivery.ExecutionSessionID == "" {
					t.Delivery.ExecutionSessionID = launchSession
					if launchTrigger != "" {
						t.Delivery.TriggerID = launchTrigger
					}
					started := now
					t.Delivery.StartedAt = &started
					t.UpdatedAt = now
					changed = true
				}
				if sid := t.activeSessionID(); sid != "" && ended[sid] {
					if err := a.applyOrphan(t, now); err != nil {
						return false, err
					}
					changed = true
				}
				return changed, nil
			}); err != nil {
				return err
			}
		}
	}
	// A terminal Task has no message route. The sweep and the deadline callback own
	// the transition, so they close the grant exactly like a tool-driven terminal
	// update does; the call is idempotent and a failure leaves the flag unset for
	// the next pass.
	if after, readErr := a.read(ctx, scope); readErr == nil {
		if t := after.Tasks[taskID]; t != nil && isTerminal(t.Status) && !t.ParticipantGrantClosed {
			if closeErr := a.closeParticipantGrant(ctx, scope, taskID); closeErr != nil {
				return closeErr
			}
		}
	}
	return a.publishPending(ctx, scope, []string{taskID})
}

// sweepTaskGated reconciles one task while holding its operation gate, so a
// deadline expiry or an orphan transition can never interleave with a message
// admission on the same task.
func (a *App) sweepTaskGated(ctx context.Context, taskID string) error {
	return a.withTaskGate(taskID, func() error {
		return a.sweepTask(ctx, a.bg, taskID)
	})
}

// applyOrphan records the one orphaned terminal fact an explicitly ended
// execution session justifies. Disconnects, idle sessions and restarts never
// reach here: only a persisted ended fact does.
func (a *App) applyOrphan(t *TaskRecord, now time.Time) error {
	if isTerminal(t.Status) {
		return nil
	}
	t.Rev++
	t.Status = StatusOrphaned
	t.TerminalAt = &now
	t.UpdatedAt = now
	eid := effectID(t, EventOrphaned)
	envelope, err := a.eventEnvelope(t, EventOrphaned, eid, now,
		effectSummary(t, EventOrphaned, "the execution session ended before the task finished"),
		transitionData(t, StatusOrphaned))
	if err != nil {
		return err
	}
	return registerEffect(t, eid, EventOrphaned, now, envelope)
}

// HandleDeadlineFire receives one due schedule occurrence. The callback is at
// most once, so it only records the durable fired flag and lets the ordinary
// sweep decide the transition; a lost callback is recovered by the sweep's own
// deadline comparison.
func (a *App) HandleDeadlineFire(ctx context.Context, fire model.ScheduleFire) {
	if a.bg == nil {
		return
	}
	taskID := ""
	if len(fire.Payload) > 0 {
		var payload struct {
			TaskID string `json:"task_id"`
		}
		if json.Unmarshal(fire.Payload, &payload) == nil {
			taskID = payload.TaskID
		}
	}
	found := taskID
	err := a.mutate(ctx, a.bg, func(s *store) (bool, error) {
		t := s.Tasks[taskID]
		if t == nil {
			for _, candidate := range s.Tasks {
				if candidate.Prepare.ScheduleID == fire.ScheduleID {
					t = candidate
					found = candidate.ID
					break
				}
			}
		}
		if t == nil || isTerminal(t.Status) || t.Prepare.DeadlineFired {
			return false, nil
		}
		t.Prepare.DeadlineFired = true
		t.UpdatedAt = a.now()
		return true, nil
	})
	if err != nil || found == "" {
		return
	}
	_ = a.sweepTaskGated(ctx, found)
}

// HandleSessionFact reacts to one committed lifecycle transition. It is only a
// prompt: an ended fact triggers reconciliation of the tasks bound to that
// session, and a dropped notification is recovered by the sweep.
func (a *App) HandleSessionFact(ctx context.Context, update model.SessionFactUpdate) {
	if update.Event != model.SessionEventEnded {
		return
	}
	s, err := a.read(ctx, a.bg)
	if err != nil {
		return
	}
	for _, id := range sortedTaskIDs(s) {
		t := s.Tasks[id]
		if t == nil || isTerminal(t.Status) {
			continue
		}
		bound := t.Delivery.ExecutionSessionID
		if t.Accept != nil && t.Accept.SessionID != "" {
			bound = t.Accept.SessionID
		}
		if bound == update.Fact.SessionID {
			_ = a.sweepTaskGated(ctx, id)
		}
	}
}

// Run performs the startup reconciliation and then the low-frequency sweep
// until ctx is canceled. Sweep errors are reported and never stop the loop: the
// next pass retries the same durable facts.
func (a *App) Run(ctx context.Context, onError func(error)) {
	if err := a.Sweep(ctx); err != nil && onError != nil {
		onError(err)
	}
	ticker := time.NewTicker(a.opts.SweepInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := a.Sweep(ctx); err != nil && onError != nil {
				onError(err)
			}
		}
	}
}

// compact applies the only deletions the contract allows: confirmed effect
// envelopes past their age keep their skeleton, terminal tasks past their
// retention with every effect confirmed are dropped, and aged operation records
// go (losing their retry dedup, a documented cost). Active, pending and unknown
// state is never deleted.
func (a *App) compact(s *store, now time.Time) bool {
	changed := false
	for id, t := range s.Tasks {
		for _, eff := range t.Effects {
			if eff.State == EffectConfirmed && len(eff.Envelope) > 0 && now.Sub(eff.OccurredAt) > a.opts.EnvelopeRetention {
				eff.Envelope = nil
				changed = true
			}
		}
		if !isTerminal(t.Status) || t.TerminalAt == nil || now.Sub(*t.TerminalAt) <= a.opts.TaskRetention {
			continue
		}
		allConfirmed := true
		for _, eff := range t.Effects {
			if eff.State != EffectConfirmed {
				allConfirmed = false
				break
			}
		}
		if allConfirmed {
			delete(s.Tasks, id)
			changed = true
		}
	}
	for key, op := range s.Ops {
		if now.Sub(op.At) > a.opts.OpRetention {
			delete(s.Ops, key)
			changed = true
		}
	}
	return changed
}

// taskNeedsSweep reports whether a task from the Sweep snapshot requires
// per-task reconciliation. Already-terminal tasks with no open participant
// grant and zero pending or unknown effects need only age-based compaction.
func taskNeedsSweep(t *TaskRecord) bool {
	if t == nil {
		return false
	}
	if !isTerminal(t.Status) {
		return true
	}
	if t.ParticipantGrantID != "" && !t.ParticipantGrantClosed {
		return true
	}
	for _, eff := range t.Effects {
		if eff.State == EffectPending || eff.State == EffectUnknown {
			return true
		}
	}
	return false
}

func sortedTaskIDs(s *store) []string {
	ids := make([]string, 0, len(s.Tasks))
	for id := range s.Tasks {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}
