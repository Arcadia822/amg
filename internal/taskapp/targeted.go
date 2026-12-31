package taskapp

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/arcadia/amg/pkg/model"
)

// ensureParticipantGrant mints the immutable participant grant for an accepted
// Task when it is still missing. Acceptance commits first, so a crash between
// the commit and the grant is repaired by the same idempotent call on recovery.
func (a *App) ensureParticipantGrant(ctx context.Context, scope model.AppContext, taskID string) error {
	s, err := a.read(ctx, scope)
	if err != nil {
		return err
	}
	t := s.Tasks[taskID]
	if t == nil {
		return errf(CodeTaskNotFound, "task %s is unknown", taskID)
	}
	if t.Accept == nil || t.ParticipantGrantID != "" || t.Caller.SessionID == "" {
		return nil
	}
	tctx, err := taskContext(scope)
	if err != nil {
		return err
	}
	grantID, grantErr := tctx.IssueTaskParticipantGrant(ctx, model.TaskParticipantGrantRequest{
		TaskID:          t.ID,
		ParentSessionID: t.Caller.SessionID,
		ChildSessionID:  t.Accept.SessionID,
	})
	if grantErr != nil {
		return grantErr
	}
	return a.mutate(ctx, scope, func(s *store) (bool, error) {
		current := s.Tasks[taskID]
		if current == nil || current.ParticipantGrantID == grantID {
			return false, nil
		}
		current.ParticipantGrantID = grantID
		return true, nil
	})
}

// closeParticipantGrant closes the Task's message route. It is idempotent and
// leaves the grant ID stored as the historical binding.
func (a *App) closeParticipantGrant(ctx context.Context, scope model.AppContext, taskID string) error {
	s, err := a.read(ctx, scope)
	if err != nil {
		return err
	}
	t := s.Tasks[taskID]
	if t == nil || t.ParticipantGrantID == "" || t.ParticipantGrantClosed {
		return nil
	}
	tctx, err := taskContext(scope)
	if err != nil {
		return err
	}
	if err := tctx.CloseTaskParticipantGrant(ctx, t.ParticipantGrantID); err != nil {
		return err
	}
	return a.mutate(ctx, scope, func(s *store) (bool, error) {
		current := s.Tasks[taskID]
		if current == nil || current.ParticipantGrantClosed {
			return false, nil
		}
		current.ParticipantGrantClosed = true
		return true, nil
	})
}

// sendCancellationFrame attempts exactly one ephemeral cooperative-cancellation
// frame to the accepted child. It runs only after the terminal commit and the
// grant closure; a failure is returned and never retried by replay.
func (a *App) sendCancellationFrame(ctx context.Context, scope model.AppContext, taskID string) error {
	s, err := a.read(ctx, scope)
	if err != nil {
		return err
	}
	t := s.Tasks[taskID]
	if t == nil || t.Accept == nil || t.Accept.SessionID == "" {
		return nil
	}
	tctx, err := taskContext(scope)
	if err != nil {
		return err
	}
	return tctx.SendTaskControl(ctx, model.TaskControlFrame{
		TaskID:    t.ID,
		SessionID: t.Accept.SessionID,
		Kind:      "task_cancelled",
	})
}

type messageInput struct {
	TaskID  string          `json:"task_id"`
	Content string          `json:"content"`
	Data    json.RawMessage `json:"data"`
}

// SendTaskMessage runs amg_task_message: a participant-checked direct message on
// one accepted Task. The Task App derives both participants from its own record;
// the model supplies no sender, recipient or reply address.
func (a *App) SendTaskMessage(ctx context.Context, scope model.ToolCallScope, args json.RawMessage) (any, error) {
	var rawMap map[string]json.RawMessage
	if err := json.Unmarshal(args, &rawMap); err != nil {
		return nil, errf(CodeInvalidArgument, "invalid amg_task_message arguments: %v", err)
	}
	for key := range rawMap {
		switch key {
		case "task_id", "content", "data":
		default:
			return nil, errf(CodeInvalidArgument, "parameter %q is not accepted: amg_task_message takes only task_id, content and data; the sender and recipient derive from the Task record", key)
		}
	}
	var in messageInput
	if err := json.Unmarshal(args, &in); err != nil {
		return nil, errf(CodeInvalidArgument, "invalid amg_task_message arguments: %v", err)
	}
	in.TaskID = strings.TrimSpace(in.TaskID)
	if in.TaskID == "" {
		return nil, errf(CodeInvalidArgument, "task_id is required")
	}
	if strings.TrimSpace(in.Content) == "" {
		return nil, errf(CodeInvalidArgument, "content is required")
	}
	if len(in.Data) > 0 && string(in.Data) != "null" {
		var object map[string]json.RawMessage
		if err := json.Unmarshal(in.Data, &object); err != nil || object == nil {
			return nil, errf(CodeInvalidArgument, "data must be a JSON object")
		}
	} else {
		in.Data = json.RawMessage("{}")
	}

	caller := scope.Caller()
	sessionID := strings.TrimSpace(caller.SessionID)
	if sessionID == "" {
		return nil, errf(CodeInvalidActor, "amg_task_message requires a registered caller session")
	}
	opKey := operationKey(ToolMessage, caller)
	reqHash := requestHash(args)
	var out any
	err := a.withTaskGate(in.TaskID, func() error {
		s, err := a.read(ctx, scope)
		if err != nil {
			return err
		}
		// A retry of one transport operation returns the committed result, so it can
		// never append a second Event or attempt a second live frame.
		if opKey != "" {
			if op, ok := s.Ops[opKey]; ok {
				if !matchRequestHash(op.ReqHash, args, reqHash) {
					return errf(CodeTaskConflict, "operation %q was already used with a different request", caller.OperationID)
				}
				return renderStoredResultInto(op.Result, &out)
			}
		}
		t := s.Tasks[in.TaskID]
		if t == nil {
			return errf(CodeTaskNotFound, "task %s is unknown", in.TaskID)
		}
		// The deadline is judged under the same gate as the message: an expired Task
		// is terminal before the message can be admitted.
		if t.DeadlineAt != nil && !t.DeadlineAt.After(a.now()) && t.Status == StatusAccepted {
			if err := a.commitExpiry(ctx, scope, t.ID, "deadline reached before a task message"); err != nil {
				return err
			}
			if err := a.closeParticipantGrant(ctx, scope, t.ID); err != nil {
				return err
			}
			return errf(CodeNotAccepted, "task %s reached its deadline during this message; messages require an accepted task", t.ID)
		}
		if t.Status != StatusAccepted {
			return errf(CodeNotAccepted, "task %s is %s; messages require an accepted task", t.ID, t.Status)
		}
		if t.LegacyFanout {
			return errf(CodeNotAccepted, "task %s is a legacy fanout and has no task message route", t.ID)
		}
		if t.Accept == nil || t.ParticipantGrantID == "" {
			return errf(CodeNotAccepted, "task %s has no active participant grant", t.ID)
		}
		var recipient string
		switch sessionID {
		case t.Caller.SessionID:
			recipient = t.Accept.SessionID
		case t.Accept.SessionID:
			recipient = t.Caller.SessionID
		default:
			return errf(CodeInvalidActor, "only the initiating or accepting session may message task %s", t.ID)
		}
		if recipient == "" || recipient == sessionID {
			return errf(CodeInvalidActor, "task %s has no distinct message recipient", t.ID)
		}
		tctx, err := taskContext(scope)
		if err != nil {
			return err
		}
		// The Event identity is bound to the real transport operation, so Core's
		// durable admission returns the same Event to a retry instead of appending a
		// second one.
		eventID := "evt_" + newID("")
		if opKey != "" {
			eventID = "evt_" + opKey
		}
		result, err := tctx.SendTaskMessage(ctx, model.TaskMessageRequest{
			GrantID:            t.ParticipantGrantID,
			TaskID:             t.ID,
			CallerSessionID:    sessionID,
			RecipientSessionID: recipient,
			ParentSessionID:    t.Caller.SessionID,
			ChildSessionID:     t.Accept.SessionID,
			Content:            in.Content,
			Data:               in.Data,
			EventID:            eventID,
		})
		if err != nil {
			return err
		}
		rendered := map[string]any{
			"task_id":       t.ID,
			"event_id":      firstNonEmpty(result.EventID, eventID),
			"status":        result.Status,
			"live_delivery": result.LiveDelivery,
			"reply_to":      "agent://@amg/" + t.ID,
		}
		if result.Reason != "" {
			rendered["reason"] = result.Reason
		}
		out = rendered
		if opKey != "" {
			if err := a.recordOperation(ctx, scope, opKey, ToolMessage, caller, reqHash, t.ID, rendered); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// renderStoredResultInto decodes one committed operation result into out.
func renderStoredResultInto(raw json.RawMessage, out *any) error {
	rendered, err := renderStoredResult(raw)
	if err != nil {
		return err
	}
	*out = rendered
	return nil
}

// recordOperation commits one tool operation's identity and result, so a retry
// with the same transport operation replays it instead of repeating the effect.
func (a *App) recordOperation(ctx context.Context, scope model.AppContext, opKey, tool string, caller model.CallerRef, reqHash, taskID string, result any) error {
	raw, err := json.Marshal(result)
	if err != nil {
		return err
	}
	return a.mutate(ctx, scope, func(s *store) (bool, error) {
		if _, ok := s.Ops[opKey]; ok {
			return false, nil
		}
		if len(s.Ops) >= MaxOps {
			return false, errf(CodeStoreFull, "the task store already holds %d operation records", MaxOps)
		}
		s.Ops[opKey] = &OpRecord{
			Tool:        tool,
			SessionID:   strings.TrimSpace(caller.SessionID),
			OwnerID:     caller.OwnerID,
			OperationID: strings.TrimSpace(caller.OperationID),
			ReqHash:     reqHash,
			TaskID:      taskID,
			Result:      raw,
			At:          a.now(),
		}
		return true, nil
	})
}

// reconcileTargetedAssignments is the Task-App-authorized recovery branch. For
// each Task it takes the per-Task gate, re-reads status, deadline, effect state
// and the pinned receiver fact, then either authorizes exactly that dispatch or
// rejects an unappended assignment. It never broadcasts and never republishes.
func (a *App) reconcileTargetedAssignments(ctx context.Context, scope model.AppContext) error {
	s, err := a.read(ctx, scope)
	if err != nil {
		return err
	}
	ids := make([]string, 0, len(s.Tasks))
	for id := range s.Tasks {
		ids = append(ids, id)
	}
	for _, taskID := range ids {
		if err := a.withTaskGate(taskID, func() error {
			current, err := a.read(ctx, scope)
			if err != nil {
				return err
			}
			t := current.Tasks[taskID]
			if t == nil {
				return nil
			}
			eff := t.dispatchEffect()
			if eff == nil || (eff.State != EffectPending && eff.State != EffectUnknown && eff.State != EffectConfirmed) {
				return nil
			}
			tctx, err := taskContext(scope)
			if err != nil {
				return err
			}
			if isTerminal(t.Status) || (t.DeadlineAt != nil && !t.DeadlineAt.After(a.now())) {
				if eff.State == EffectPending {
					if err := tctx.RejectTargetedAssignment(ctx, eff.EffectID, "task is terminal or expired before assignment dispatch"); err != nil {
						return err
					}
					a.setEffectState(ctx, scope, t.ID, eff.EffectID, EffectFailed, "assignment suppressed: task is terminal or expired")
				}
				return nil
			}
			if t.Status != StatusAssigned && t.Status != StatusAccepted {
				return nil
			}
			result, err := tctx.AuthorizeTargetedAssignment(ctx, eff.EffectID)
			if err != nil {
				return err
			}
			switch result.Status {
			case model.TargetedResultConfirmed:
				a.setEffectState(ctx, scope, t.ID, eff.EffectID, EffectConfirmed, "")
			case model.TargetedResultRejected:
				// The pinned receiver can no longer serve this assignment, and the
				// Task's own dispatch fact is immutable: the gap is terminal.
				a.setEffectState(ctx, scope, t.ID, eff.EffectID, EffectFailed,
					firstNonEmpty(result.Reason, "the pinned receiver refused the assignment"))
			case model.TargetedResultUnknown:
				a.setEffectState(ctx, scope, t.ID, eff.EffectID, EffectUnknown,
					firstNonEmpty(result.Reason, "assignment dispatch outcome is not durably known"))
			}
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}
