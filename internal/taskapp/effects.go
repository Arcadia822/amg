package taskapp

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/arcadia/amg/internal/model"
)

// publishJob is one committed effect awaiting publication.
type publishJob struct {
	taskID     string
	effectID   string
	envelope   json.RawMessage
	occurredAt time.Time
	target     model.ReceiverTarget
}

// publishPending publishes every pending effect of the named tasks. It runs
// after the state commit, never inside it: a publish outcome can be unknown,
// while the committed transition never is.
func (a *App) publishPending(ctx context.Context, scope model.AppContext, taskIDs []string) error {
	s, err := a.read(ctx, scope)
	if err != nil {
		return err
	}
	var jobs []publishJob
	for _, id := range taskIDs {
		t := s.Tasks[id]
		if t == nil {
			continue
		}
		for _, eff := range t.Effects {
			if eff.State != EffectPending || len(eff.Envelope) == 0 {
				continue
			}
			jobs = append(jobs, publishJob{
				taskID:     t.ID,
				effectID:   eff.EffectID,
				envelope:   eff.Envelope,
				occurredAt: eff.OccurredAt,
				target:     t.Assignee.Target(),
			})
		}
	}
	for _, job := range jobs {
		// A pending effect may already be admitted: a lost publish response is
		// indistinguishable from a lost request, and only Core's admission fact
		// under the same dedup key can tell them apart. Check it before re-firing.
		if facts, err := scope.Deliveries(ctx, job.effectID, job.target); err == nil && facts.Admitted {
			a.setEffectState(ctx, scope, job.taskID, job.effectID, EffectConfirmed, "")
			continue
		}
		if a.now().Sub(job.occurredAt) > a.opts.RepublishHorizon {
			// Past the horizon neither an admission fact nor a safe retry exists:
			// the event may have aged out of the index, so a re-publish could
			// become a second event. Keep the visible gap instead.
			a.setEffectState(ctx, scope, job.taskID, job.effectID, EffectUnknown,
				"publish outcome unverifiable beyond the verification horizon; not re-firing a possibly admitted event")
			continue
		}
		a.publishOne(ctx, scope, job)
	}
	return nil
}

// publishOne publishes one committed effect and records the real outcome:
// confirmed only when Core accepted the event (or its persistent admission fact
// proves an earlier attempt did), unknown when neither is provable, pending
// while the same envelope may still be retried inside the verification horizon.
func (a *App) publishOne(ctx context.Context, scope model.AppContext, job publishJob) {
	var ev model.Event
	if err := json.Unmarshal(job.envelope, &ev); err != nil {
		a.setEffectState(ctx, scope, job.taskID, job.effectID, EffectFailed,
			fmt.Sprintf("committed envelope is unreadable: %v", err))
		return
	}
	_, pubErr := scope.Publish(ctx, ev)
	if pubErr == nil {
		a.setEffectState(ctx, scope, job.taskID, job.effectID, EffectConfirmed, "")
		return
	}
	// The response may have been lost after Core committed: the admission fact
	// under the same dedup key is the authority, not the transport error.
	if facts, err := scope.Deliveries(ctx, job.effectID, job.target); err == nil && facts.Admitted {
		a.setEffectState(ctx, scope, job.taskID, job.effectID, EffectConfirmed, "")
		return
	}
	if a.now().Sub(job.occurredAt) > a.opts.RepublishHorizon {
		a.setEffectState(ctx, scope, job.taskID, job.effectID, EffectUnknown,
			"publish outcome unverifiable beyond the verification horizon; not re-firing a possibly admitted event")
		return
	}
	a.setEffectState(ctx, scope, job.taskID, job.effectID, EffectPending, pubErr.Error())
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
