package taskapp

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/arcadia/amg/pkg/model"
)

// scheduleMinLead mirrors Core's scheduler floor: a one-shot registration must
// sit at least this far ahead. A deadline closer than that is already due, so
// the task expires instead of registering a schedule that cannot fire.
const scheduleMinLead = time.Second

// receiptSubscriptionID is the stable preparation-step identity of a task's
// receipt subscription. Repeating the step adopts the same id instead of
// creating a second rule.
func receiptSubscriptionID(taskID string) string { return "task.rcpt." + taskID }

// deadlineOperationID is the stable App-internal identity of a task's deadline
// registration. It is the scheduler's replay key inside this App's own owner
// scope; it claims no transport retry guarantee of the original tool call.
func deadlineOperationID(taskID string) string { return "task.dl." + taskID }

type createInput struct {
	ID          string          `json:"id"`
	Key         string          `json:"key"`
	Receiver    string          `json:"receiver"`
	Instruction string          `json:"instruction"`
	Title       string          `json:"title"`
	Data        json.RawMessage `json:"data"`
	Deadline    string          `json:"deadline"`
}

// parseReceiver splits one typed receiver address. Only the two registered
// addressing forms are accepted; anything else would be an address the model
// invented.
func parseReceiver(raw string) (model.ReceiverTarget, error) {
	text := strings.TrimSpace(raw)
	if text == "" {
		return model.ReceiverTarget{}, errf(CodeInvalidArgument, "receiver is required, as session:<id> or agent:<id>")
	}
	kind, id, found := strings.Cut(text, ":")
	if !found {
		return model.ReceiverTarget{}, errf(CodeInvalidArgument, "receiver %q must be session:<id> or agent:<id>", raw)
	}
	id = strings.TrimSpace(id)
	switch kind {
	case TargetSession, TargetAgent:
	default:
		return model.ReceiverTarget{}, errf(CodeInvalidArgument, "receiver %q must be session:<id> or agent:<id>", raw)
	}
	if id == "" {
		return model.ReceiverTarget{}, errf(CodeInvalidArgument, "receiver %q names no %s id", raw, kind)
	}
	return model.ReceiverTarget{Kind: kind, ID: id}, nil
}

func parseCreateInput(args json.RawMessage) (createInput, model.ReceiverTarget, *time.Time, error) {
	var in createInput
	if len(args) > 0 {
		if err := json.Unmarshal(args, &in); err != nil {
			return in, model.ReceiverTarget{}, nil, errf(CodeInvalidArgument, "invalid arguments: %v", err)
		}
	}
	if in.ID != "" && in.Key != "" && in.ID != in.Key {
		return in, model.ReceiverTarget{}, nil, errf(CodeInvalidArgument, "id and key conflict; supply only one")
	}
	slug := in.ID
	if slug == "" {
		slug = in.Key
	}
	if slug != "" {
		validatedID, err := model.ValidateSlug(slug)
		if err != nil {
			return in, model.ReceiverTarget{}, nil, errf(CodeInvalidArgument, "task %v", err)
		}
		in.ID = validatedID
		in.Key = validatedID
	}
	target, err := parseReceiver(in.Receiver)
	if err != nil {
		return in, target, nil, err
	}
	in.Instruction = strings.TrimSpace(in.Instruction)
	if in.Instruction == "" {
		return in, target, nil, errf(CodeInvalidArgument, "instruction is required")
	}
	if len(in.Instruction) > MaxInstruction {
		return in, target, nil, errf(CodeInvalidArgument, "instruction exceeds %d bytes", MaxInstruction)
	}
	in.Title = strings.TrimSpace(in.Title)
	if utf8.RuneCountInString(in.Title) > maxTitleRunes {
		in.Title = truncateRunes(in.Title, maxTitleRunes)
	}
	if len(in.Data) > MaxData {
		return in, target, nil, errf(CodeInvalidArgument, "data exceeds %d bytes", MaxData)
	}
	if len(in.Data) > 0 && !json.Valid(in.Data) {
		return in, target, nil, errf(CodeInvalidArgument, "data must be valid JSON")
	}
	deadline, err := parseDeadline(in.Deadline)
	if err != nil {
		return in, target, nil, err
	}
	return in, target, deadline, nil
}

// draftAssignedEvent is the exact event admission evaluates: the same envelope
// the dispatch would publish, built before anything is stored.
func (a *App) draftAssignedEvent(in createInput, target model.ReceiverTarget, caller model.CallerRef) model.Event {
	data := assignedData(target, CallerFacts{
		SessionID: caller.SessionID,
		OwnerID:   caller.OwnerID,
		ReplyTo:   caller.SessionID,
	}, in.Title, in.Instruction, in.Data, nil)
	raw, _ := json.Marshal(data)
	return model.Event{
		AppID:      AppID,
		Type:       EventAssigned,
		OccurredAt: a.now(),
		Data:       raw,
		Summary:    model.Summary{Title: truncateRunes(defaultTitle(in.Title, in.Instruction), maxTitleRunes), Body: truncateRunes(in.Instruction, maxSummaryBodySize)},
	}
}

// Create runs amg_task_create: validate the caller and the target, admit
// against the receiver's own rules, commit the task and operation record, then
// perform the independent preparation steps and dispatch. Every step's real
// result is persisted before the next one starts; an interrupted call resumes
// from its stored prepare step under the same caller.
func (a *App) Create(ctx context.Context, scope model.ToolCallScope, args json.RawMessage) (any, error) {
	caller := scope.Caller()
	sessionID := strings.TrimSpace(caller.SessionID)
	if sessionID == "" {
		return nil, errf(CodeInvalidActor, "amg_task_create requires a registered caller session")
	}
	in, target, deadline, err := parseCreateInput(args)
	if err != nil {
		return nil, err
	}
	reqHash := requestHash(args)
	opKey := operationKey(ToolCreate, caller)

	// Replay fast path: an already committed operation returns to its own task
	// without re-running admission, which may legitimately have changed since.
	taskID := ""
	var receiver model.ReceiverRoute
	s, err := a.read(ctx, scope)
	if err != nil {
		return nil, err
	}
	if opKey != "" {
		if op, ok := s.Ops[opKey]; ok {
			if !matchRequestHash(op.ReqHash, args, reqHash) {
				return nil, errf(CodeTaskConflict, "operation %q was already used with a different request", caller.OperationID)
			}
			taskID = op.TaskID
		}
	}

	if taskID == "" {
		// T1/T6 admission: only the named target's own enabled rules count, and
		// zero or multiple matches refuse the dispatch instead of resolving it by
		// first acceptance.
		rules, err := scope.MatchReceiverRules(ctx, target, a.draftAssignedEvent(in, target, caller))
		if err != nil {
			return nil, err
		}
		switch {
		case len(rules) == 0:
			return nil, errf(CodeTargetNotSubscribed, "no enabled Task receiver rule matches %s", target.Kind+":"+target.ID)
		case len(rules) > 1:
			return nil, errf(CodeAmbiguousReceiver, "%d receiver rules match %s; refusing an ambiguous dispatch", len(rules), target.Kind+":"+target.ID)
		}
		// A Task assignment is immediate. A window or a quiet period belongs to
		// that rule's own wake policy, which this dispatch never applies, so an
		// unsupported policy is refused here instead of being silently bypassed.
		if policy := rules[0].Delivery; policy != nil && (policy.WindowSeconds > 0 || policy.DND != nil) {
			return nil, errf(CodeInvalidArgument, "receiver rule %s uses a delivery window or quiet period; a Task assignment needs an immediate receiver", rules[0].SubscriptionID)
		}
		receiver = model.ReceiverRoute{
			SubscriptionID:    rules[0].SubscriptionID,
			Revision:          rules[0].Revision,
			ProfileGeneration: rules[0].ProfileGeneration,
			TargetSessionID:   rules[0].TargetSessionID,
		}
		if in.ID != "" {
			taskID = in.ID
		} else {
			taskID = newID("tsk")
		}
		createdAt := a.now()
		err = a.mutate(ctx, scope, func(s *store) (bool, error) {
			if opKey != "" {
				if op, ok := s.Ops[opKey]; ok {
					if !matchRequestHash(op.ReqHash, args, reqHash) {
						return false, errf(CodeTaskConflict, "operation %q was already used with a different request", caller.OperationID)
					}
					taskID = op.TaskID
					return false, nil
				}
			}
			if _, exists := s.Tasks[taskID]; exists {
				return false, errf(CodeTaskConflict, "task %q already exists", taskID)
			}
			if len(s.Tasks) >= MaxTasks {
				return false, errf(CodeStoreFull, "the task store already holds %d tasks", MaxTasks)
			}
			if opKey != "" && len(s.Ops) >= MaxOps {
				return false, errf(CodeStoreFull, "the task store already holds %d operation records", MaxOps)
			}
			task := &TaskRecord{
				ID:          taskID,
				Key:         in.Key,
				Rev:         1,
				Status:      StatusPreparing,
				CreatedAt:   createdAt,
				UpdatedAt:   createdAt,
				Caller:      CallerFacts{SessionID: sessionID, OwnerID: caller.OwnerID, ReplyTo: sessionID},
				Assignee:    Assignee{Kind: target.Kind, ID: target.ID},
				Title:       in.Title,
				Instruction: in.Instruction,
				Data:        in.Data,
				DeadlineAt:  deadline,
				Receiver:    receiver,
			}
			s.Tasks[taskID] = task
			if opKey != "" {
				result, _ := json.Marshal(map[string]string{"task_id": taskID})
				s.Ops[opKey] = &OpRecord{
					Tool:        ToolCreate,
					SessionID:   sessionID,
					OwnerID:     caller.OwnerID,
					OperationID: strings.TrimSpace(caller.OperationID),
					ReqHash:     reqHash,
					TaskID:      taskID,
					Result:      result,
					At:          createdAt,
				}
			}
			return true, nil
		})
		if err != nil {
			return nil, err
		}
	}

	if err := a.advancePreparation(ctx, scope, taskID); err != nil {
		return nil, err
	}
	// Publication is best-effort after the state commit; an unpublished effect
	// stays pending and the next sweep verifies or retries the same event.
	_ = a.publishPending(ctx, scope, []string{taskID})
	return a.createOutput(ctx, scope, taskID)
}

// advancePreparation performs the remaining preparation steps in order. Each
// step commits its real result before the next one runs, so a crash or an
// interrupted call resumes from the recorded step instead of duplicating a
// subscription, a schedule or a dispatch.
func (a *App) advancePreparation(ctx context.Context, scope model.ToolCallScope, taskID string) error {
	for range 8 {
		s, err := a.read(ctx, scope)
		if err != nil {
			return err
		}
		t := s.Tasks[taskID]
		if t == nil {
			return errf(CodeTaskNotFound, "task %s is unknown", taskID)
		}
		if t.Status != StatusPreparing {
			return nil
		}
		now := a.now()
		if t.DeadlineAt != nil && !t.DeadlineAt.After(now) {
			return a.commitExpiry(ctx, scope, taskID, "deadline expired during preparation")
		}

		if t.Prepare.ReceiptSubID == "" {
			// The receipt subscription belongs to the caller: a task's progress and
			// terminal events reach the initiating session, never a new one.
			notify := true
			sub, err := scope.Subscribe(ctx, model.SubscriptionRequest{
				ID:           receiptSubscriptionID(taskID),
				Mode:         model.SubscriptionModeInSession,
				App:          AppID,
				Filters:      []model.Condition{{Path: "data.task_id", Op: "eq", Value: jsonString(taskID)}},
				EnableNotify: &notify,
			})
			if err != nil {
				return a.recordPrepareCause(ctx, scope, taskID, fmt.Sprintf("receipt subscription failed: %v", err))
			}
			subID, cleanupRef := sub.ID, sub.CleanupRef
			if err := a.commitStep(ctx, scope, taskID, func(t *TaskRecord) bool {
				t.Prepare.Step = StepReceiptSubscribed
				t.Prepare.ReceiptSubID = subID
				t.Prepare.ReceiptCleanupRef = cleanupRef
				return true
			}); err != nil {
				return err
			}
			continue
		}

		if t.DeadlineAt != nil && t.Prepare.ScheduleID == "" && !t.Prepare.DeadlineFired {
			if !t.DeadlineAt.After(now.Add(scheduleMinLead)) {
				return a.commitExpiry(ctx, scope, taskID, "deadline expired during preparation")
			}
			payload, _ := json.Marshal(map[string]string{"task_id": taskID})
			receipt, err := scope.Schedule(ctx, model.ScheduleRequest{
				Kind:        model.ScheduleKindAt,
				At:          *t.DeadlineAt,
				Payload:     payload,
				OperationID: deadlineOperationID(taskID),
			})
			if err != nil {
				return a.recordPrepareCause(ctx, scope, taskID, fmt.Sprintf("deadline registration failed: %v", err))
			}
			scheduleID, cleanupRef := receipt.ID, receipt.CleanupRef
			if err := a.commitStep(ctx, scope, taskID, func(t *TaskRecord) bool {
				t.Prepare.Step = StepDeadlineRegistered
				t.Prepare.ScheduleID = scheduleID
				t.Prepare.ScheduleCleanupRef = cleanupRef
				t.Prepare.DeadlineOperationID = deadlineOperationID(taskID)
				return true
			}); err != nil {
				return err
			}
			continue
		}

		// Final dispatch decision, decided in one commit: a deadline that fired or
		// passed during preparation ends the task as expired and never publishes
		// task.assigned.
		return a.commitDispatch(ctx, scope, taskID)
	}
	return errf(CodeTaskConflict, "task %s preparation did not converge", taskID)
}

// commitStep persists one preparation step's real result.
func (a *App) commitStep(ctx context.Context, scope model.AppContext, taskID string, apply func(*TaskRecord) bool) error {
	return a.mutate(ctx, scope, func(s *store) (bool, error) {
		t := s.Tasks[taskID]
		if t == nil || t.Status != StatusPreparing {
			return false, nil
		}
		if !apply(t) {
			return false, nil
		}
		t.Rev++
		t.UpdatedAt = a.now()
		return true, nil
	})
}

// recordPrepareCause persists a visible reason preparation stopped. It is a
// task-internal fact: no external event is published for it.
func (a *App) recordPrepareCause(ctx context.Context, scope model.AppContext, taskID, cause string) error {
	err := a.mutate(ctx, scope, func(s *store) (bool, error) {
		t := s.Tasks[taskID]
		if t == nil || t.Status != StatusPreparing || t.Prepare.Cause == cause {
			return false, nil
		}
		t.Prepare.Cause = cause
		t.UpdatedAt = a.now()
		return true, nil
	})
	if err != nil {
		return err
	}
	return nil
}

// assignedData is the dispatch payload. data.assignee is the receiver address
// string a receiver pins in its subscription filter.
func assignedData(target model.ReceiverTarget, caller CallerFacts, title, instruction string, data json.RawMessage, deadlineAt *time.Time) map[string]any {
	payload := map[string]any{
		"format":      "amg.task.assigned.v1",
		"task_id":     "",
		"assignee":    target.Kind + ":" + target.ID,
		"caller":      caller,
		"instruction": instruction,
	}
	if title != "" {
		payload["title"] = title
	}
	if len(data) > 0 {
		payload["data"] = data
	}
	if deadlineAt != nil {
		payload["deadline_at"] = deadlineAt.Format(time.RFC3339)
	}
	return payload
}

// transitionData is the payload of every non-dispatch task event.
func transitionData(t *TaskRecord, status string) map[string]any {
	payload := map[string]any{
		"format":   "amg.task.event.v1",
		"task_id":  t.ID,
		"assignee": t.Assignee.Address(),
		"status":   status,
	}
	if t.Accept != nil {
		payload["accepted_by"] = t.Accept.SessionID
	}
	if t.Progress != nil && status == StatusAccepted {
		payload["progress"] = t.Progress
	}
	if t.Result != nil {
		payload["result"] = t.Result
	}
	if t.Error != nil {
		payload["error"] = t.Error
	}
	return payload
}

// commitDispatch decides assigned-versus-expired in one commit.
func (a *App) commitDispatch(ctx context.Context, scope model.AppContext, taskID string) error {
	return a.mutate(ctx, scope, func(s *store) (bool, error) {
		t := s.Tasks[taskID]
		if t == nil || t.Status != StatusPreparing {
			return false, nil
		}
		now := a.now()
		if t.Prepare.DeadlineFired || (t.DeadlineAt != nil && !t.DeadlineAt.After(now)) {
			t.Prepare.Cause = "deadline expired before dispatch"
			if err := applyExpiry(a, t, now); err != nil {
				return false, err
			}
			return true, nil
		}
		t.Rev++
		t.Status = StatusAssigned
		t.Prepare.Step = StepDispatched
		t.Prepare.Cause = ""
		t.UpdatedAt = now
		data := assignedData(t.Assignee.Target(), t.Caller, t.Title, t.Instruction, t.Data, t.DeadlineAt)
		data["task_id"] = t.ID
		eid := effectID(t, EventAssigned)
		envelope, err := a.eventEnvelope(t, EventAssigned, eid, now, effectSummary(t, EventAssigned, ""), data)
		if err != nil {
			return false, err
		}
		if err := registerEffect(t, eid, EventAssigned, now, envelope); err != nil {
			return false, err
		}
		t.Delivery.DedupKey = eid
		var env model.Event
		if json.Unmarshal(envelope, &env) == nil {
			t.Delivery.EventID = env.ID
		}
		return true, nil
	})
}

// applyExpiry moves one non-terminal task into expired and registers its
// effect. It is shared by preparation, the sweep and the deadline callback so
// every path produces the same single terminal fact.
func applyExpiry(a *App, t *TaskRecord, now time.Time) error {
	if isTerminal(t.Status) {
		return nil
	}
	t.Rev++
	t.Status = StatusExpired
	t.TerminalAt = &now
	t.UpdatedAt = now
	eid := effectID(t, EventExpired)
	envelope, err := a.eventEnvelope(t, EventExpired, eid, now, effectSummary(t, EventExpired, "deadline reached"), transitionData(t, StatusExpired))
	if err != nil {
		return err
	}
	return registerEffect(t, eid, EventExpired, now, envelope)
}

// commitExpiry applies the expiry transition under CAS.
func (a *App) commitExpiry(ctx context.Context, scope model.AppContext, taskID, cause string) error {
	return a.mutate(ctx, scope, func(s *store) (bool, error) {
		t := s.Tasks[taskID]
		if t == nil || isTerminal(t.Status) {
			return false, nil
		}
		if cause != "" {
			t.Prepare.Cause = cause
		}
		if err := applyExpiry(a, t, a.now()); err != nil {
			return false, err
		}
		return true, nil
	})
}

// publishState reports the current publication fact of the dispatch effect, or
// of the latest effect when the dispatch was never registered.
func publishState(t *TaskRecord) string {
	if eff := t.dispatchEffect(); eff != nil {
		switch eff.State {
		case EffectConfirmed:
			return "confirmed"
		case EffectUnknown:
			return "unknown"
		case EffectFailed:
			return "rejected"
		default:
			return "pending"
		}
	}
	if len(t.Effects) > 0 {
		switch last := t.Effects[len(t.Effects)-1].State; last {
		case EffectConfirmed:
			return "confirmed"
		case EffectUnknown:
			return "unknown"
		case EffectFailed:
			return "rejected"
		}
	}
	return "pending"
}

// createOutput renders the create result from the committed state.
func (a *App) createOutput(ctx context.Context, scope model.AppContext, taskID string) (any, error) {
	s, err := a.read(ctx, scope)
	if err != nil {
		return nil, err
	}
	t := s.Tasks[taskID]
	if t == nil {
		return nil, errf(CodeTaskNotFound, "task %s is unknown", taskID)
	}
	out := map[string]any{
		"task_id":      t.ID,
		"revision":     t.Rev,
		"status":       t.Status,
		"prepare_step": t.Prepare.Step,
		"publish":      publishState(t),
		"reply_to":     t.Caller.ReplyTo,
		"delivery":     t.Delivery,
	}
	if t.Prepare.Cause != "" {
		out["prepare_cause"] = t.Prepare.Cause
	}
	if t.DeadlineAt != nil {
		out["deadline_at"] = t.DeadlineAt.Format(time.RFC3339)
	}
	return out, nil
}

func defaultTitle(title, instruction string) string {
	if strings.TrimSpace(title) != "" {
		return title
	}
	return instruction
}

// jsonString encodes one string condition value.
func jsonString(value string) json.RawMessage {
	raw, _ := json.Marshal(value)
	return raw
}
