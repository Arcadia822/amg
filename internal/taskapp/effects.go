package taskapp

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

// publishJob is one committed effect awaiting targeted delivery.
type publishJob struct {
	taskID     string
	effectID   string
	eventType  string
	envelope   json.RawMessage
	occurredAt time.Time
	receiver   model.ReceiverRoute
	receipt    string
}

// publishPending publishes every pending effect of the named tasks. It runs
// after the state commit, never inside it: a publish outcome can be unknown,
// while the committed transition never is. Each Task is published under its
// own operation gate, so a message admission and a terminal transition can
// never interleave with the dispatch of the same Task.
func (a *App) publishPending(ctx context.Context, scope model.AppContext, taskIDs []string) error {
	// Publication is deliberately not gated here: Update already holds the Task
	// gate for a terminal transition, and the gate is not reentrant. The committed
	// effect carries the terminal state, and publishTaskPending re-checks it.
	for _, taskID := range taskIDs {
		if err := a.publishTaskPending(ctx, scope, taskID); err != nil {
			return err
		}
	}
	return nil
}

func (a *App) publishTaskPending(ctx context.Context, scope model.AppContext, taskID string) error {
	s, err := a.read(ctx, scope)
	if err != nil {
		return err
	}
	t := s.Tasks[taskID]
	if t == nil {
		return nil
	}
	var jobs []publishJob
	for _, eff := range t.Effects {
		if eff.State != EffectPending || len(eff.Envelope) == 0 {
			continue
		}
		jobs = append(jobs, publishJob{
			taskID:     t.ID,
			effectID:   eff.EffectID,
			eventType:  eff.Type,
			envelope:   eff.Envelope,
			occurredAt: eff.OccurredAt,
			receiver:   t.Receiver,
			receipt:    t.Prepare.ReceiptSubID,
		})
	}
	for _, job := range jobs {
		// A pending effect may already be admitted: the targeted admission is
		// idempotent per OperationID and returns the stored result instead of
		// appending a second Event.
		a.publishOne(ctx, scope, job)
	}
	return nil
}

// publishOne publishes one committed effect and records the real outcome:
// confirmed only when Core admitted the Event, unknown when Core cannot prove
// either outcome, failed only when Core proved no Event was appended.
func (a *App) publishOne(ctx context.Context, scope model.AppContext, job publishJob) {
	if a.now().Sub(job.occurredAt) > a.opts.RepublishHorizon {
		// Past the verification horizon neither an admission fact nor a safe retry
		// exists: the visible gap stays unknown and the event is never re-fired.
		a.setEffectState(ctx, scope, job.taskID, job.effectID, EffectUnknown,
			"targeted delivery outcome is unverifiable beyond the verification horizon")
		return
	}
	tctx, err := taskContext(scope)
	if err != nil {
		a.setEffectState(ctx, scope, job.taskID, job.effectID, EffectUnknown, err.Error())
		return
	}
	var ev model.Event
	if err := json.Unmarshal(job.envelope, &ev); err != nil {
		a.setEffectState(ctx, scope, job.taskID, job.effectID, EffectFailed,
			fmt.Sprintf("committed envelope is unreadable: %v", err))
		return
	}
	req := model.TargetedPublishRequest{
		OperationID:           job.effectID,
		TaskID:                job.taskID,
		EffectID:              job.effectID,
		Event:                 ev,
		ReceiptSubscriptionID: job.receipt,
	}
	if job.eventType == EventAssigned {
		req.Kind = model.TargetedKindTaskAssigned
		if job.receiver.SubscriptionID == "" {
			a.setEffectState(ctx, scope, job.taskID, job.effectID, EffectUnknown,
				"task has no pinned receiver fact; the legacy migration must resolve it before dispatch")
			return
		}
		receiver := job.receiver
		req.Receiver = &receiver
	} else {
		req.Kind = model.TargetedKindTaskLifecycle
	}
	result, publishErr := tctx.PublishToReceivers(ctx, req)
	switch result.Status {
	case model.TargetedResultConfirmed:
		a.setEffectState(ctx, scope, job.taskID, job.effectID, EffectConfirmed, "")
	case model.TargetedResultUnknown:
		a.setEffectState(ctx, scope, job.taskID, job.effectID, EffectUnknown, firstNonEmpty(result.Reason, "targeted delivery outcome is not durably known"))
	case model.TargetedResultRejected:
		// A proven rejection appended no Event and its cause is the Task's own
		// immutable dispatch fact (a rule that was edited, disabled, rebound, or a
		// policy this path cannot honour). Re-sending it would be refused by exactly
		// the same validation, so the gap is surfaced as a terminal failure.
		a.setEffectState(ctx, scope, job.taskID, job.effectID, EffectFailed,
			firstNonEmpty(result.Reason, publishErrText(publishErr), "targeted delivery was rejected"))
	default:
		// No admission answer at all: the outcome is genuinely unknown, and the
		// effect stays pending for a later verification pass to settle.
		a.setEffectState(ctx, scope, job.taskID, job.effectID, EffectPending,
			firstNonEmpty(publishErrText(publishErr), "targeted delivery returned no admission answer"))
	}
}

// publishErrText renders a publication error for the effect record, or "".
func publishErrText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

// setEffectState records one publication outcome. Once an effect is confirmed
// or unknown, later attempts never rewrite it: the event is either admitted or
// left as a visible gap.
func (a *App) setEffectState(ctx context.Context, scope model.AppContext, taskID, effectID, state, lastErr string) {
	_ = a.mutate(ctx, scope, func(s *store) (bool, error) {
		t := s.Tasks[taskID]
		if t == nil {
			return false, nil
		}
		eff := t.effectByID(effectID)
		if eff == nil {
			return false, nil
		}
		if eff.State == EffectConfirmed || eff.State == EffectUnknown {
			return false, nil
		}
		if eff.State == state && eff.LastError == lastErr {
			return false, nil
		}
		eff.State = state
		eff.LastError = lastErr
		return true, nil
	})
}
