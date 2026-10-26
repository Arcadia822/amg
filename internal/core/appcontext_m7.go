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

	"github.com/arcadia/amg/internal/model"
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

// SetAppScheduleHandler binds the due callback of one App, adapting the shared
// model handler shape to the scheduler's own. Host wiring binds each App's
// handler; the scheduler never invents an App callback of its own.
func (s *Service) SetAppScheduleHandler(ctx context.Context, appID string, handler model.ScheduleHandler) error {
	appID = strings.TrimSpace(appID)
	if appID == "" {
		return fmt.Errorf("%w: app is required", ErrInvalid)
	}
	var bound ScheduleHandler
	if handler != nil {
		bound = func(ctx context.Context, fire ScheduleFire) {
			handler(ctx, model.ScheduleFire{
				ScheduleID: fire.ScheduleID,
				DueAt:      fire.DueAt,
				Late:       fire.Late,
				Payload:    fire.Payload,
			})
		}
	}
	return s.SetScheduleHandler(WithAppScope(ctx, appID), bound)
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
		SELECT rv.subscription_id, rv.owner_id, rv.filters_json, COALESCE(rv.channel, ''), rv.enabled
		FROM subscription_revisions rv
		JOIN subscriptions s ON s.id = rv.subscription_id
		WHERE s.mode = ?
		  AND rv.owner_id = ?
		  AND `+appClause+`
		  AND rv.enabled = 1
		  AND rv.effective_at <= ?
		  AND rv.revision = (
		      SELECT MAX(r2.revision) FROM subscription_revisions r2
		      WHERE r2.subscription_id = rv.subscription_id AND r2.effective_at <= ?
		  )
	`, mode, owner, c.appID, now, now)
	if err != nil {
		return nil, fmt.Errorf("failed to query receiver rules: %w", err)
	}
	defer rows.Close()

	var facts []model.ReceiverRuleFact
	for rows.Next() {
		var (
			subID      string
			ruleOwner  string
			filtersRaw string
			channel    string
			enabledInt int
		)
		if err := rows.Scan(&subID, &ruleOwner, &filtersRaw, &channel, &enabledInt); err != nil {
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
		facts = append(facts, model.ReceiverRuleFact{
			SubscriptionID: subID,
			OwnerID:        ruleOwner,
			Mode:           mode,
			Enabled:        enabledInt != 0,
		})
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

// Schedule registers one durable schedule for the bound App through the Core
// scheduler and returns its receipt plus the scoped cleanup credential. The
// operation id is the App's own step identity; the scheduler's owner is always
// the bound App, so one App's identity can never adopt another's registration.
func (c *appContext) Schedule(ctx context.Context, req model.ScheduleRequest) (model.ScheduleReceipt, error) {
	// A background App scope never acts for a caller: a caller a transport
	// happened to leave on the context is dropped, so this scope's scheduling
	// semantics never depend on who (if anyone) called it.
	background := model.WithAccessContext(ctx, model.AccessContext{})
	receipt, err := c.svc.Schedule(WithAppScope(background, c.appID), ScheduleSpec{
		Kind:    ScheduleKind(req.Kind),
		At:      req.At,
		In:      req.In,
		Every:   req.Every,
		Cron:    req.Cron,
		Payload: req.Payload,
	}, strings.TrimSpace(req.OperationID))
	if err != nil {
		return model.ScheduleReceipt{}, err
	}
	return model.ScheduleReceipt{
		ID:         receipt.ID,
		CleanupRef: mintCleanupRef(c.appID, cleanupKindSchedule, strings.TrimSpace(req.OperationID), c.appID, receipt.ID),
		NextFireAt: receipt.NextFireAt,
	}, nil
}

func (c *appContext) CancelSchedule(ctx context.Context, id string) error {
	if err := c.svc.CancelSchedule(WithAppScope(ctx, c.appID), id); err != nil {
		if errors.Is(err, ErrNotFound) {
			// Cancelling converges on "not scheduled": an unknown or already
			// cancelled schedule is the end state the caller wanted.
			return model.ErrScheduleAbsent
		}
		return err
	}
	return nil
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
		c.svc.mu.Lock()
		sub, subErr := c.svc.subscriptionLocked(ctx, payload.Resource)
		c.svc.mu.Unlock()
		if subErr != nil {
			if errors.Is(subErr, ErrNotFound) {
				return nil
			}
			return subErr
		}
		// All four bindings are checked one by one: the App that created it, the
		// caller it was created for, the stable preparation step the ref was
		// minted under, and the resource itself.
		if sub.CreatedByApp != payload.App || sub.OwnerID != payload.Owner || payload.Step != sub.ID || payload.Resource != sub.ID {
			return fmt.Errorf("%w: the cleanup ref no longer names a resource this App created for that step and caller", ErrForbidden)
		}
		return c.svc.CancelSubscription(ctx, payload.Resource)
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

func (t *toolCallScope) Schedule(ctx context.Context, req model.ScheduleRequest) (model.ScheduleReceipt, error) {
	if err := t.valid(ctx); err != nil {
		return model.ScheduleReceipt{}, err
	}
	// A tool call may only register a one-shot schedule. The rule is enforced by
	// the scope itself, not by whether the caller's context happens to carry a
	// session: a tool handler passing a bare context still cannot arm a
	// recurring schedule.
	if req.Kind != model.ScheduleKindAt {
		return model.ScheduleReceipt{}, fmt.Errorf("%w: a tool call may register one-shot at/in schedules only", ErrForbidden)
	}
	return t.appContext.Schedule(ctx, req)
}

func (t *toolCallScope) CancelSchedule(ctx context.Context, id string) error {
	if err := t.valid(ctx); err != nil {
		return err
	}
	return t.appContext.CancelSchedule(ctx, id)
}

func (t *toolCallScope) Cleanup(ctx context.Context, ref model.CleanupRef) error {
	if err := t.valid(ctx); err != nil {
		return err
	}
	return t.appContext.Cleanup(ctx, ref)
}
