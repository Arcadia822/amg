package core

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

// cleanupRefPrefix versions the opaque cleanup credential so a stale or foreign
// string can never be mistaken for one Core minted.
const cleanupRefPrefix = "amg.resref.v1."

// cleanupRefPayload is the binding Core verifies before it cancels anything:
// the App that created the resource, the stable preparation step it was created
// under, the caller the step ran for, and the resource itself. A ref is opaque
// to the App; carrying it never authorizes a different App, step, caller or
// resource, so an identical payload cannot claim a subscription the App did not
// create through its own scope.
type cleanupRefPayload struct {
	App      string `json:"app"`
	Kind     string `json:"kind"`
	Step     string `json:"step"`
	Owner    string `json:"owner"`
	Resource string `json:"resource"`
}

const (
	cleanupKindSubscription = "subscription"
	cleanupKindSchedule     = "schedule"
)

func mintCleanupRef(app, kind, step, owner, resource string) model.CleanupRef {
	raw, err := json.Marshal(cleanupRefPayload{App: app, Kind: kind, Step: step, Owner: owner, Resource: resource})
	if err != nil {
		// The payload is four plain strings; marshaling it cannot fail.
		panic(fmt.Sprintf("mint cleanup ref: %v", err))
	}
	return model.CleanupRef(cleanupRefPrefix + base64.RawURLEncoding.EncodeToString(raw))
}

func parseCleanupRef(ref model.CleanupRef) (cleanupRefPayload, error) {
	var payload cleanupRefPayload
	text := string(ref)
	if !strings.HasPrefix(text, cleanupRefPrefix) {
		return payload, fmt.Errorf("%w: unrecognized cleanup ref", ErrInvalid)
	}
	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(text, cleanupRefPrefix))
	if err != nil {
		return payload, fmt.Errorf("%w: malformed cleanup ref", ErrInvalid)
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return payload, fmt.Errorf("%w: malformed cleanup ref", ErrInvalid)
	}
	if payload.App == "" || payload.Step == "" || payload.Resource == "" {
		return payload, fmt.Errorf("%w: incomplete cleanup ref", ErrInvalid)
	}
	if payload.Kind != cleanupKindSubscription && payload.Kind != cleanupKindSchedule {
		return payload, fmt.Errorf("%w: unknown cleanup ref kind %q", ErrInvalid, payload.Kind)
	}
	return payload, nil
}

// cleanupRefMatchesSubscription reports whether a ref still names exactly the
// subscription it was minted for: the App that created it, the caller it was
// created for, the stable preparation step, and the resource itself. Every one of
// the four bindings has to hold, so a tampered ref authorizes nothing.
func cleanupRefMatchesSubscription(payload cleanupRefPayload, sub model.Subscription) bool {
	return sub.CreatedByApp == payload.App &&
		sub.OwnerID == payload.Owner &&
		payload.Step == sub.ID &&
		payload.Resource == sub.ID
}

// SessionFacts returns the persisted lifecycle facts of the requested sessions.
// An id with no registered session is simply absent: absence is not an ended
// fact, and the caller reconciles only what Core actually recorded.
func (c *appContext) SessionFacts(ctx context.Context, ids []string) ([]model.SessionFact, error) {
	all, err := c.svc.SessionFacts(ctx)
	if err != nil {
		return nil, err
	}
	wanted := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if id = strings.TrimSpace(id); id != "" {
			wanted[id] = struct{}{}
		}
	}
	if len(wanted) == 0 {
		return nil, nil
	}
	facts := make([]model.SessionFact, 0, len(wanted))
	for _, fact := range all {
		if _, ok := wanted[fact.SessionID]; ok {
			facts = append(facts, fact)
		}
	}
	return facts, nil
}

// receiverRuleMode maps the typed target to the one delivery mode that can
// serve it: a session target routes into that running session, an agent target
// launches through that Agent identity's rules.
func receiverRuleMode(target model.ReceiverTarget) (string, error) {
	switch target.Kind {
	case "session":
		return model.SubscriptionModeInSession, nil
	case "agent":
		return model.SubscriptionModeNewSession, nil
	default:
		return "", fmt.Errorf("%w: unknown receiver target kind %q", ErrInvalid, target.Kind)
	}
}

// MatchReceiverRules evaluates the bound App's own receiver rules against one
// draft event for the named target, using the same effective-revision matching
// the dispatch path uses. Only the target's own enabled rules count: rules of
// other receivers never widen an admission, and zero or multiple matches are
// facts the caller must reject on, not resolve by first acceptance.
func (c *appContext) MatchReceiverRules(ctx context.Context, target model.ReceiverTarget, event model.Event) ([]model.ReceiverRuleFact, error) {
	mode, err := receiverRuleMode(target)
	if err != nil {
		return nil, err
	}
	owner := strings.TrimSpace(target.ID)
	if owner == "" {
		return nil, fmt.Errorf("%w: a receiver target needs a registered id", ErrInvalid)
	}
	now := time.Now().UTC()
	appClause := "rv.app_id = ?"
	if mode == model.SubscriptionModeInSession {
		appClause = "(rv.app_id = ? OR rv.app_id = '')"
	}
	rows, err := c.svc.db.QueryContext(ctx, `
		SELECT rv.subscription_id, rv.owner_id, rv.filters_json, COALESCE(rv.channel, ''), rv.enabled, rv.revision,
		       COALESCE(rv.setup_json, ''), COALESCE(rv.budget_json, ''), COALESCE(rv.delivery_json, '')
		FROM subscription_revisions rv
		JOIN subscriptions s ON s.id = rv.subscription_id
		WHERE s.mode = ?
		  AND s.status = ?
		  AND rv.owner_id = ?
		  AND `+appClause+`
		  AND rv.enabled = 1
		  AND rv.effective_at <= ?
		  AND rv.revision = (
		      SELECT MAX(r2.revision) FROM subscription_revisions r2
		      WHERE r2.subscription_id = rv.subscription_id AND r2.effective_at <= ?
		  )
	`, mode, model.SubscriptionStatusActive, owner, c.appID, now, now)
	if err != nil {
		return nil, fmt.Errorf("failed to query receiver rules: %w", err)
	}
	defer rows.Close()

	var facts []model.ReceiverRuleFact
	for rows.Next() {
		var (
			subID        string
			ruleOwner    string
			filtersRaw   string
			channel      string
			enabledInt   int
			revision     uint64
			setupJSON    string
			budgetJSON   string
			deliveryJSON string
		)
		if err := rows.Scan(&subID, &ruleOwner, &filtersRaw, &channel, &enabledInt, &revision, &setupJSON, &budgetJSON, &deliveryJSON); err != nil {
			return nil, fmt.Errorf("failed to scan receiver rule: %w", err)
		}
		if !matchChannel(channel, event.Channel) {
			continue
		}
		var filters []model.Condition
		if filtersRaw != "" {
			_ = json.Unmarshal([]byte(filtersRaw), &filters)
		}
		matched, matchErr := MatchesConditions(event, filters)
		if matchErr != nil || !matched {
			continue
		}
		var setup model.NewSessionSetup
		if setupJSON != "" {
			_ = json.Unmarshal([]byte(setupJSON), &setup)
		}
		var budget *model.LaunchBudget
		if budgetJSON != "" {
			var parsed model.LaunchBudget
			if json.Unmarshal([]byte(budgetJSON), &parsed) == nil {
				budget = &parsed
			}
		}
		var policy *model.DeliveryPolicy
		if strings.TrimSpace(deliveryJSON) != "" {
			var parsed model.DeliveryPolicy
			if json.Unmarshal([]byte(deliveryJSON), &parsed) == nil {
				policy = &parsed
			}
		}
		fact := model.ReceiverRuleFact{
			SubscriptionID:    subID,
			OwnerID:           ruleOwner,
			Mode:              mode,
			Enabled:           enabledInt != 0,
			Revision:          revision,
			ProfileGeneration: receiverProfileGeneration(ruleOwner, setup, budget, c.svc.runtimeRegistrationRevision(setup.Runtime)),
			Delivery:          policy,
		}
		if mode == model.SubscriptionModeInSession {
			// A session rule delivers into its own owner; that is the exact session
			// the caller pins in the Task's receiver route.
			fact.TargetSessionID = ruleOwner
		}
		facts = append(facts, fact)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("receiver rule rows error: %w", err)
	}
	return facts, nil
}

// Deliveries reports the admission fact of this App's event under one dedup key
// together with what its dispatch actually recorded for the target: launch
// triggers with their registered sessions for an agent target, or the plain
// receive fact of the named session for a session target. An unadmitted effect
// stays unadmitted; this query never creates anything.
func (c *appContext) Deliveries(ctx context.Context, dedupKey string, target model.ReceiverTarget) (model.DeliveryFacts, error) {
	dedupKey = strings.TrimSpace(dedupKey)
	if dedupKey == "" {
		return model.DeliveryFacts{}, fmt.Errorf("%w: a dedup key is required", ErrInvalid)
	}
	if _, err := receiverRuleMode(target); err != nil {
		return model.DeliveryFacts{}, err
	}
	targetID := strings.TrimSpace(target.ID)
	if targetID == "" {
		return model.DeliveryFacts{}, fmt.Errorf("%w: a receiver target needs a registered id", ErrInvalid)
	}

	var (
		eventID    string
		occurredAt time.Time
	)
	err := c.svc.db.QueryRowContext(ctx,
		`SELECT id, occurred_at FROM events WHERE app_id = ? AND dedup_key = ? ORDER BY seq DESC LIMIT 1`,
		c.appID, dedupKey,
	).Scan(&eventID, &occurredAt)
	if errors.Is(err, sql.ErrNoRows) {
		return model.DeliveryFacts{Admitted: false}, nil
	}
	if err != nil {
		return model.DeliveryFacts{}, fmt.Errorf("failed to query admitted event: %w", err)
	}
	facts := model.DeliveryFacts{Admitted: true, EventID: eventID, OccurredAt: occurredAt}

	if target.Kind == "agent" {
		rows, err := c.svc.db.QueryContext(ctx, `
			SELECT id, rule_id, COALESCE(session_id, ''), COALESCE(runtime_session_ref, ''), status
			FROM triggers WHERE event_id = ? AND agent_id = ?
		`, eventID, targetID)
		if err != nil {
			return model.DeliveryFacts{}, fmt.Errorf("failed to query launch triggers: %w", err)
		}
		defer rows.Close()
		for rows.Next() {
			var launch model.DeliveryLaunch
			if err := rows.Scan(&launch.TriggerID, &launch.SubscriptionID, &launch.SessionID, &launch.RuntimeRef, &launch.Status); err != nil {
				return model.DeliveryFacts{}, fmt.Errorf("failed to scan launch trigger: %w", err)
			}
			facts.Launches = append(facts.Launches, launch)
		}
		if err := rows.Err(); err != nil {
			return model.DeliveryFacts{}, fmt.Errorf("launch trigger rows error: %w", err)
		}
		return facts, nil
	}

	var count int
	if err := c.svc.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM event_states WHERE subscriber_id = ? AND event_id = ?`,
		targetID, eventID,
	).Scan(&count); err != nil {
		return model.DeliveryFacts{}, fmt.Errorf("failed to query receive fact: %w", err)
	}
	if count > 0 {
		facts.Launches = append(facts.Launches, model.DeliveryLaunch{
			SessionID: targetID,
			Status:    "received",
		})
	}
	return facts, nil
}

// DeliveryReceivers lists every dispatch Core recorded for one admitted Event of
// this App, except the exact parent receipt subscription. A trigger whose launch
// never resolved is listed too: the absence of a Session is an unresolved
// receiver, not an absent one.
func (c *appContext) DeliveryReceivers(ctx context.Context, dedupKey, receiptSubscriptionID string) ([]model.DeliveryLaunch, error) {
	dedupKey = strings.TrimSpace(dedupKey)
	if dedupKey == "" {
		return nil, fmt.Errorf("%w: a dedup key is required", ErrInvalid)
	}
	var eventID string
	err := c.svc.db.QueryRowContext(ctx,
		`SELECT id FROM events WHERE app_id = ? AND dedup_key = ? ORDER BY seq DESC LIMIT 1`,
		c.appID, dedupKey,
	).Scan(&eventID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to query the admitted event: %w", err)
	}
	rows, err := c.svc.db.QueryContext(ctx, `
		SELECT id, rule_id, agent_id, COALESCE(session_id, ''), COALESCE(runtime_session_ref, ''), status
		FROM triggers WHERE event_id = ? ORDER BY created_at
	`, eventID)
	if err != nil {
		return nil, fmt.Errorf("failed to query dispatch triggers: %w", err)
	}
	defer rows.Close()
	var launches []model.DeliveryLaunch
	for rows.Next() {
		var launch model.DeliveryLaunch
		if err := rows.Scan(&launch.TriggerID, &launch.SubscriptionID, &launch.AgentID, &launch.SessionID, &launch.RuntimeRef, &launch.Status); err != nil {
			return nil, fmt.Errorf("failed to scan dispatch trigger: %w", err)
		}
		// The parent receipt is a read subscription, never an execution receiver:
		// it is the one dispatch the classification must not count.
		if receiptSubscriptionID != "" && launch.SubscriptionID == receiptSubscriptionID {
			continue
		}
		launches = append(launches, launch)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("dispatch trigger rows error: %w", err)
	}
	return launches, nil
}

// Cleanup cancels one preparative resource through its opaque ref. The ref's
// binding is re-verified against the stored resource, so a ref is only ever a
// handle on something this App created for that exact step and caller.
func (c *appContext) Cleanup(ctx context.Context, ref model.CleanupRef) error {
	payload, err := parseCleanupRef(ref)
	if err != nil {
		return err
	}
	if payload.App != c.appID {
		return fmt.Errorf("%w: the cleanup ref belongs to another App", ErrForbidden)
	}
	switch payload.Kind {
	case cleanupKindSubscription:
		// Authorization, the terminal judgment and the cancellation are one
		// critical section, so a second cleanup of the same ref can never observe
		// the resource between "still active" and "cancelled". The terminal writers
		// that run in the dispatch transaction (once consumption, deadline expiry)
		// do not take this lock, so the cancellation can still lose that race.
		c.svc.mu.Lock()
		defer c.svc.mu.Unlock()
		if c.svc.closed {
			return ErrClosed
		}
		sub, subErr := c.svc.subscriptionLocked(ctx, payload.Resource)
		if subErr != nil {
			if errors.Is(subErr, ErrNotFound) {
				// FAC-47 keeps every terminal record, so an absent row was never a
				// resource of this App: the ref names nothing to cancel.
				return nil
			}
			return subErr
		}
		if !cleanupRefMatchesSubscription(payload, sub) {
			return fmt.Errorf("%w: the cleanup ref no longer names a resource this App created for that step and caller", ErrForbidden)
		}
		// A record that already reached a terminal state is the end state cleanup
		// converges on: the second call succeeds without rewriting anything, and a
		// terminal fact recorded by another path (once, deadline, explicit cancel) is
		// never turned into an error here.
		if sub.Status != model.SubscriptionStatusActive {
			return nil
		}
		if err := c.svc.terminateSubscriptionLocked(ctx, payload.Resource); err != nil {
			if !errors.Is(err, ErrNotFound) {
				return err
			}
			// Another terminal path finished the record after the read above. Re-read
			// and converge only when the same authorized resource is now terminal;
			// the state changed by someone else, not this ref's target, stays an error.
			again, readErr := c.svc.subscriptionLocked(ctx, payload.Resource)
			if readErr != nil {
				return readErr
			}
			if !cleanupRefMatchesSubscription(payload, again) {
				return fmt.Errorf("%w: the cleanup ref no longer names a resource this App created for that step and caller", ErrForbidden)
			}
			if again.Status != model.SubscriptionStatusActive {
				return nil
			}
			return err
		}
		return nil
	case cleanupKindSchedule:
		// The registration row is the durable record the ref must match: owner,
		// operation step and resource are compared before anything is cancelled,
		// so a tampered ref can never stop a different or longer-lived schedule.
		var (
			ownerID     string
			operationID string
		)
		err := c.svc.db.QueryRowContext(ctx,
			`SELECT owner_id, operation_id FROM app_schedules WHERE id = ?`, payload.Resource,
		).Scan(&ownerID, &operationID)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("failed to read the schedule registration: %w", err)
		}
		if ownerID != payload.Owner || ownerID != payload.App || operationID != payload.Step {
			return fmt.Errorf("%w: the cleanup ref does not match the registered schedule's owner, step and resource", ErrForbidden)
		}
		if err := c.svc.CancelSchedule(WithAppScope(ctx, c.appID), payload.Resource); err != nil {
			if errors.Is(err, ErrNotFound) {
				return nil
			}
			return err
		}
		return nil
	default:
		return fmt.Errorf("%w: unknown cleanup ref kind %q", ErrInvalid, payload.Kind)
	}
}

// The tool-call overrides keep the liveness guard on every M7 method, exactly
// like Publish and Store: a scope kept past its call refuses to work, so a
// background task can never inherit a released caller's authority.

func (t *toolCallScope) SessionFacts(ctx context.Context, ids []string) ([]model.SessionFact, error) {
	if err := t.valid(ctx); err != nil {
		return nil, err
	}
	return t.appContext.SessionFacts(ctx, ids)
}

func (t *toolCallScope) MatchReceiverRules(ctx context.Context, target model.ReceiverTarget, event model.Event) ([]model.ReceiverRuleFact, error) {
	if err := t.valid(ctx); err != nil {
		return nil, err
	}
	return t.appContext.MatchReceiverRules(ctx, target, event)
}

func (t *toolCallScope) Deliveries(ctx context.Context, dedupKey string, target model.ReceiverTarget) (model.DeliveryFacts, error) {
	if err := t.valid(ctx); err != nil {
		return model.DeliveryFacts{}, err
	}
	return t.appContext.Deliveries(ctx, dedupKey, target)
}

func (t *toolCallScope) Cleanup(ctx context.Context, ref model.CleanupRef) error {
	if err := t.valid(ctx); err != nil {
		return err
	}
	if t.readOnly {
		return fmt.Errorf("%w: management read-only scope refuses writes", ErrForbidden)
	}
	return t.appContext.Cleanup(ctx, ref)
}
