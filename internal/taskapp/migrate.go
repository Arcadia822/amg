package taskapp

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/arcadia/amg/pkg/model"
)

// migrateStore upgrades a v1 aggregate to v2 before any pending publication or
// tool is served. It runs under the same CAS discipline as every other write:
// an admitted effect is never republished, and active Task state is never
// dropped. A v1 Task whose dispatch cannot be proven to have reached exactly
// one receiver is marked legacy_fanout and denied task messages.
func (a *App) migrateStore(ctx context.Context, scope model.AppContext) error {
	docStore := scope.Store()
	for range maxCommitAttempts {
		rev, raw, err := docStore.Read(ctx, DocName)
		if err != nil {
			return err
		}
		s, err := decodeStore(raw)
		if err != nil {
			return err
		}
		if s.Format == storeFormat {
			return nil
		}
		changed, err := a.migrateRecords(ctx, scope, s)
		if err != nil {
			return err
		}
		if changed {
			s.Format = storeFormat
			s.Seq++
			enc, err := encodeStore(s)
			if err != nil {
				return err
			}
			if _, err := docStore.Commit(ctx, DocName, rev, enc); err != nil {
				if errors.Is(err, model.ErrDocConflict) {
					continue
				}
				return err
			}
		}
		// Grants are reconciled by Recover for every format, not only during a v1
		// upgrade: a v2 acceptance interrupted before its mint must heal too.
		return nil
	}
	return errf(CodeTaskConflict, "the task store kept conflicting while migrating")
}

func (a *App) migrateRecords(ctx context.Context, scope model.AppContext, s *store) (bool, error) {
	changed := false
	for _, t := range s.Tasks {
		if t.Receiver.SubscriptionID != "" {
			continue
		}
		eff := t.dispatchEffect()
		if eff == nil {
			continue
		}
		var env model.Event
		if len(eff.Envelope) == 0 || json.Unmarshal(eff.Envelope, &env) != nil {
			t.LegacyFanout = true
			changed = true
			continue
		}
		rules, err := scope.MatchReceiverRules(ctx, t.Assignee.Target(), env)
		if err != nil {
			return changed, err
		}
		tctx, err := taskContext(scope)
		if err != nil {
			return changed, err
		}
		// Every dispatch Core recorded for this event is inspected, not only the
		// ones addressed to the named assignee: a pre-targeted Task that reached a
		// second owner, or that left a launch unresolved, is exactly the fanout this
		// classification must refuse to call single. Only the exact parent receipt
		// is excluded, because it is a read subscription and never a receiver.
		receivers, err := tctx.DeliveryReceivers(ctx, eff.EffectID, t.Prepare.ReceiptSubID)
		if err != nil {
			return changed, err
		}
		distinct := map[string]bool{}
		dispatchedRules := map[string]bool{}
		for _, launch := range receivers {
			key := firstNonEmpty(launch.SubscriptionID, launch.TriggerID)
			if key == "" {
				key = launch.AgentID + "|" + launch.SessionID + "|" + launch.Status
			}
			distinct[key] = true
			if launch.SubscriptionID != "" {
				dispatchedRules[launch.SubscriptionID] = true
			}
		}
		sessionDelivered := false
		if t.Assignee.Target().Kind == TargetSession {
			facts, ferr := scope.Deliveries(ctx, eff.EffectID, t.Assignee.Target())
			if ferr != nil {
				return changed, ferr
			}
			sessionDelivered = len(facts.Launches) > 0
		}
		single := len(rules) == 1 && len(distinct) <= 1 && len(dispatchedRules) <= 1
		if len(dispatchedRules) == 1 && rules[0].SubscriptionID != "" && !dispatchedRules[rules[0].SubscriptionID] {
			// The one receiver the event actually reached is not the rule that
			// matches today; the admitted route cannot be pinned to it.
			single = false
		}
		if t.Assignee.Target().Kind == TargetSession {
			if len(distinct) != 0 || !sessionDelivered {
				single = false
			}
		}
		if !single {
			t.LegacyFanout = true
			changed = true
			continue
		}
		t.Receiver = model.ReceiverRoute{
			SubscriptionID:    rules[0].SubscriptionID,
			Revision:          rules[0].Revision,
			ProfileGeneration: rules[0].ProfileGeneration,
			TargetSessionID:   rules[0].TargetSessionID,
		}
		changed = true
	}
	return changed, nil
}

// reconcileGrants issues participant grants for every accepted Task that lacks
// one, in any store format: a crash between the acceptance commit and the grant
// mint must not leave an accepted Task without its one message route. A Task
// classified as a legacy fanout never gets a route, because its peer cannot be
// proven.
func (a *App) reconcileGrants(ctx context.Context, scope model.AppContext) error {
	s, err := a.read(ctx, scope)
	if err != nil {
		return err
	}
	var pending []string
	for _, t := range s.Tasks {
		if t.Accept == nil || t.ParticipantGrantID != "" || t.LegacyFanout || t.Caller.SessionID == "" {
			continue
		}
		pending = append(pending, t.ID)
	}
	for _, taskID := range pending {
		if err := a.ensureParticipantGrant(ctx, scope, taskID); err != nil {
			return err
		}
	}
	return nil
}

// grantLegacyAudiences stamps the retained history of every Task whose Events
// predate the targeted surface. The audience is exactly the initiating Session
// plus the accepted child when that peer is proven; the Task App never invents a
// participant, and an unprovable one leaves the history private.
func (a *App) grantLegacyAudiences(ctx context.Context, scope model.AppContext) error {
	s, err := a.read(ctx, scope)
	if err != nil {
		return err
	}
	tctx, err := taskContext(scope)
	if err != nil {
		return err
	}
	for _, taskID := range sortedTaskIDs(s) {
		t := s.Tasks[taskID]
		if t == nil || t.Caller.SessionID == "" {
			continue
		}
		child := ""
		if t.Accept != nil && !t.LegacyFanout && t.ParticipantGrantID != "" {
			child = t.Accept.SessionID
		}
		if err := tctx.GrantTaskEventAudience(ctx, model.TaskHistoryAudienceRequest{
			TaskID:          t.ID,
			ParentSessionID: t.Caller.SessionID,
			ChildSessionID:  child,
		}); err != nil {
			return err
		}
	}
	return nil
}
