package taskapp

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

// updateInput is the amg_task_update model surface. Actor, caller and effect
// identity never come from here.
type updateInput struct {
	TaskID string `json:"task_id"`
	Status string `json:"status"`
	Note   string `json:"note"`
	Result *struct {
		Summary string   `json:"summary"`
		Refs    []string `json:"refs"`
	} `json:"result"`
	Data      json.RawMessage `json:"data"`
	FailError *struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

func parseUpdateInput(args json.RawMessage) (updateInput, error) {
	var in updateInput
	if len(args) > 0 {
		if err := json.Unmarshal(args, &in); err != nil {
			return in, errf(CodeInvalidArgument, "invalid arguments: %v", err)
		}
	}
	in.TaskID = strings.TrimSpace(in.TaskID)
	if in.TaskID == "" {
		return in, errf(CodeInvalidArgument, "task_id is required")
	}
	switch in.Status {
	case StatusAccepted, "progress", StatusCompleted, StatusFailed, StatusCancelled:
	default:
		return in, errf(CodeInvalidArgument, "status must be one of accepted, progress, completed, failed, cancelled")
	}
	if in.Result != nil && len(in.Result.Summary) > MaxResultSummary {
		return in, errf(CodeInvalidArgument, "result summary exceeds %d bytes", MaxResultSummary)
	}
	if len(in.Data) > MaxData {
		return in, errf(CodeInvalidArgument, "data exceeds %d bytes", MaxData)
	}
	return in, nil
}

// Update runs amg_task_update: it reconciles the task's real facts first, then
// applies exactly one transition under CAS. The same transport operation replays
// its committed result; a different operation on a terminal task conflicts and
// reads the winner instead of rewriting history.
func (a *App) Update(ctx context.Context, scope model.ToolCallScope, args json.RawMessage) (any, error) {
	in, err := parseUpdateInput(args)
	if err != nil {
		return nil, err
	}
	// Every transition holds the Task's gate, not only the terminal ones: the
	// reconciliation this call performs may itself commit a terminal fact, and a
	// concurrent message admission must never interleave with either.
	var out any
	var updateErr error
	if gateErr := a.withTaskGate(in.TaskID, func() error {
		out, updateErr = a.updateUnlocked(ctx, scope, args)
		return updateErr
	}); gateErr != nil {
		return nil, gateErr
	}
	return out, nil
}

func (a *App) updateUnlocked(ctx context.Context, scope model.ToolCallScope, args json.RawMessage) (any, error) {
	caller := scope.Caller()
	sessionID := strings.TrimSpace(caller.SessionID)
	if sessionID == "" {
		return nil, errf(CodeInvalidActor, "amg_task_update requires a registered caller session")
	}
	in, err := parseUpdateInput(args)
	if err != nil {
		return nil, err
	}
	reqHash := requestHash(args)
	opKey := operationKey(ToolUpdate, caller)

	// A committed operation replays its exact original result, before any
	// terminal or actor check would refuse it.
	s, err := a.read(ctx, scope)
	if err != nil {
		return nil, err
	}
	if opKey != "" {
		if op, ok := s.Ops[opKey]; ok {
			if !matchRequestHash(op.ReqHash, args, reqHash) {
				return nil, errf(CodeTaskConflict, "operation %q was already used with a different request", caller.OperationID)
			}
			return renderStoredResult(op.Result)
		}
	}

	// Reconcile the task's own facts before acting: an expired deadline or an
	// explicitly ended execution session is already a terminal fact, and a late
	// update must observe it, not overwrite it.
	if err := a.sweepTask(ctx, scope, in.TaskID); err != nil {
		return nil, err
	}

	var acceptSession, acceptTrigger string
	if in.Status == StatusAccepted {
		s, err := a.read(ctx, scope)
		if err != nil {
			return nil, err
		}
		t := s.Tasks[in.TaskID]
		if t == nil {
			return nil, errf(CodeTaskNotFound, "task %s is unknown", in.TaskID)
		}
		if !isTerminal(t.Status) && t.Status == StatusAssigned {
			acceptSession, acceptTrigger, err = a.resolveAcceptance(ctx, scope, t, caller)
			if err != nil {
				return nil, err
			}
		}
	}

	now := a.now()
	err = a.mutate(ctx, scope, func(s *store) (bool, error) {
		if opKey != "" {
			if op, ok := s.Ops[opKey]; ok {
				if !matchRequestHash(op.ReqHash, args, reqHash) {
					return false, errf(CodeTaskConflict, "operation %q was already used with a different request", caller.OperationID)
				}
				return false, nil
			}
		}
		t := s.Tasks[in.TaskID]
		if t == nil {
			return false, errf(CodeTaskNotFound, "task %s is unknown", in.TaskID)
		}
		if isTerminal(t.Status) {
			return false, errf(CodeTaskConflict, "task %s is already %s", t.ID, t.Status)
		}

		switch in.Status {
		case StatusAccepted:
			if t.Status != StatusAssigned {
				return false, errf(CodeTaskConflict, "task %s is %s, not assigned", t.ID, t.Status)
			}
			t.Rev++
			t.Status = StatusAccepted
			t.Accept = &AcceptState{SessionID: acceptSession, At: now}
			t.Delivery.ExecutionSessionID = acceptSession
			if acceptTrigger != "" {
				t.Delivery.TriggerID = acceptTrigger
			}
			if t.Delivery.StartedAt == nil {
				t.Delivery.StartedAt = &now
			}
			t.UpdatedAt = now
			if err := a.addTransitionEffect(t, EventAccepted, now, ""); err != nil {
				return false, err
			}

		case "progress":
			if t.Status != StatusAccepted {
				return false, errf(CodeTaskConflict, "task %s is %s, not accepted", t.ID, t.Status)
			}
			if t.Accept == nil || t.Accept.SessionID != sessionID {
				return false, errf(CodeInvalidActor, "only the accepting session can report progress on task %s", t.ID)
			}
			t.Rev++
			t.Progress = &ProgressState{At: now, Note: strings.TrimSpace(in.Note)}
			t.UpdatedAt = now
			if err := a.addTransitionEffect(t, EventProgress, now, t.Progress.Note); err != nil {
				return false, err
			}

		case StatusCompleted, StatusFailed:
			if t.Status != StatusAccepted {
				return false, errf(CodeTaskConflict, "task %s is %s, not accepted", t.ID, t.Status)
			}
			if t.Accept == nil || t.Accept.SessionID != sessionID {
				return false, errf(CodeInvalidActor, "only the accepting session can finish task %s", t.ID)
			}
			t.Rev++
			t.Status = in.Status
			t.TerminalAt = &now
			t.UpdatedAt = now
			if len(in.Data) > 0 {
				t.Data = in.Data
			}
			if in.Status == StatusCompleted {
				result := &ResultState{}
				if in.Result != nil {
					result.Summary = strings.TrimSpace(in.Result.Summary)
					result.Refs = compactStrings(in.Result.Refs)
				}
				t.Result = result
				if err := a.addTransitionEffect(t, EventCompleted, now, result.Summary); err != nil {
					return false, err
				}
			} else {
				failure := &ErrorState{}
				if in.FailError != nil {
					failure.Code = strings.TrimSpace(in.FailError.Code)
					failure.Message = strings.TrimSpace(in.FailError.Message)
				}
				if failure.Code == "" && failure.Message == "" {
					return false, errf(CodeInvalidArgument, "failed requires an error code or message")
				}
				t.Error = failure
				if err := a.addTransitionEffect(t, EventFailed, now, failure.Message); err != nil {
					return false, err
				}
			}

		case StatusCancelled:
			if sessionID != t.Caller.SessionID && (caller.OwnerID == "" || caller.OwnerID != t.Caller.OwnerID) {
				return false, errf(CodeInvalidActor, "only the initiating caller or the same owner can cancel task %s", t.ID)
			}
			t.Rev++
			t.Status = StatusCancelled
			t.TerminalAt = &now
			t.UpdatedAt = now
			if err := a.addTransitionEffect(t, EventCancelled, now, ""); err != nil {
				return false, err
			}
			// An unpublished dispatch effect is stopped here; a published one
			// cannot be recalled, and the receiver checks the task state before it
			// acts.
			if eff := t.dispatchEffect(); eff != nil && eff.State == EffectPending {
				eff.State = EffectFailed
				eff.LastError = "task cancelled before the dispatch event was published"
			}
		}

		if opKey != "" {
			if len(s.Ops) >= MaxOps {
				return false, errf(CodeStoreFull, "the task store already holds %d operation records", MaxOps)
			}
			result, err := json.Marshal(updateOutput(t))
			if err != nil {
				return false, err
			}
			s.Ops[opKey] = &OpRecord{
				Tool:        ToolUpdate,
				SessionID:   sessionID,
				OwnerID:     caller.OwnerID,
				OperationID: strings.TrimSpace(caller.OperationID),
				ReqHash:     reqHash,
				TaskID:      t.ID,
				Result:      result,
				At:          now,
			}
		}
		return true, nil
	})
	if err != nil {
		return nil, err
	}

	// Acceptance mints the immutable participant grant after the CAS commit: the
	// exact parent receipt Session and the Session this transition accepted.
	if in.Status == StatusAccepted {
		if err := a.ensureParticipantGrant(ctx, scope, in.TaskID); err != nil {
			return nil, err
		}
	}
	// A terminal Task closes its message route before any live control frame is
	// attempted. The committed state already owns the terminal fact, so a failed
	// closure suppresses the frame and is retried by recovery instead.
	if isTerminal(in.Status) {
		if err := a.closeParticipantGrant(ctx, scope, in.TaskID); err != nil {
			if in.Status == StatusCancelled {
				return nil, err
			}
		}
		if in.Status == StatusCancelled {
			if err := a.sendCancellationFrame(ctx, scope, in.TaskID); err != nil {
				return nil, err
			}
		}
	}

	if isTerminal(in.Status) {
		// The caller already holds this Task's gate.
		_ = a.publishTaskPending(ctx, scope, in.TaskID)
	} else {
		_ = a.publishPending(ctx, scope, []string{in.TaskID})
	}

	s, err = a.read(ctx, scope)
	if err != nil {
		return nil, err
	}
	t := s.Tasks[in.TaskID]
	if t == nil {
		return nil, errf(CodeTaskNotFound, "task %s is unknown", in.TaskID)
	}
	return updateOutput(t), nil
}

// addTransitionEffect builds and registers one transition's event.
func (a *App) addTransitionEffect(t *TaskRecord, eventType string, now time.Time, note string) error {
	eid := effectID(t, eventType)
	envelope, err := a.eventEnvelope(t, eventType, eid, now, effectSummary(t, eventType, note), transitionData(t, t.Status))
	if err != nil {
		return err
	}
	return registerEffect(t, eid, eventType, now, envelope)
}

// resolveAcceptance binds acceptance to Core's delivery facts: a session target
// requires the task's receive fact at this exact session; an agent target
// requires the session Core registered against this task's dispatch trigger.
// Both are facts, never a model claim.
func (a *App) resolveAcceptance(ctx context.Context, scope model.AppContext, t *TaskRecord, caller model.CallerRef) (string, string, error) {
	sessionID := strings.TrimSpace(caller.SessionID)
	eff := t.dispatchEffect()
	if eff == nil {
		return "", "", errf(CodeInvalidActor, "task %s has no committed dispatch fact", t.ID)
	}
	facts, err := scope.Deliveries(ctx, eff.EffectID, t.Assignee.Target())
	if err != nil {
		return "", "", err
	}
	if !facts.Admitted {
		return "", "", errf(CodeInvalidActor, "task %s has no admitted dispatch fact", t.ID)
	}
	if t.Assignee.Kind == TargetSession {
		if sessionID != t.Assignee.ID {
			return "", "", errf(CodeInvalidActor, "task %s targets session %s", t.ID, t.Assignee.ID)
		}
		for _, launch := range facts.Launches {
			if launch.SessionID == sessionID {
				return sessionID, launch.TriggerID, nil
			}
		}
		return "", "", errf(CodeInvalidActor, "task %s was not delivered to this session", t.ID)
	}
	for _, launch := range facts.Launches {
		if launch.SessionID != "" && launch.SessionID == sessionID {
			return sessionID, launch.TriggerID, nil
		}
	}
	return "", "", errf(CodeInvalidActor, "this session was not launched for task %s", t.ID)
}

// updateOutput is the committed update result shape.
func updateOutput(t *TaskRecord) map[string]any {
	transitionedAt := t.UpdatedAt
	if t.TerminalAt != nil {
		transitionedAt = *t.TerminalAt
	}
	out := map[string]any{
		"task_id":         t.ID,
		"revision":        t.Rev,
		"status":          t.Status,
		"transitioned_at": transitionedAt.Format(time.RFC3339Nano),
	}
	if t.Result != nil {
		out["result"] = t.Result
	}
	if t.Error != nil {
		out["error"] = t.Error
	}
	return out
}

func renderStoredResult(raw json.RawMessage) (any, error) {
	if len(raw) == 0 {
		return map[string]any{}, nil
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, errf(CodeTaskConflict, "stored operation result is unreadable: %v", err)
	}
	return out, nil
}

func compactStrings(values []string) []string {
	out := make([]string, 0, len(values))
	for _, value := range values {
		if trimmed := strings.TrimSpace(value); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}
