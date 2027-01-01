package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

// normalizeSubscriptionMode validates the mode instead of trusting it: an unknown
// mode is rejected rather than silently behaving like the default.
func normalizeSubscriptionMode(mode string) (string, error) {
	switch strings.TrimSpace(mode) {
	case "", model.SubscriptionModeInSession:
		return model.SubscriptionModeInSession, nil
	case model.SubscriptionModeNewSession:
		return model.SubscriptionModeNewSession, nil
	default:
		return "", fmt.Errorf("%w: mode must be %q or %q, got %q", ErrInvalid, model.SubscriptionModeInSession, model.SubscriptionModeNewSession, mode)
	}
}

// CreateSubscription creates or updates one subscription record.
//
// A session-bound call (CreatedBySessionID set) writes on behalf of that session
// only: the owner comes from the session's own registration, the record is enabled,
// and a caller-supplied owner is ignored. A record without a creating session is an
// administrative or configuration write and must name an existing owner whose kind
// matches the mode.
//
// The configuration is stored as an immutable revision. The effective time of a
// change is the server clock, so a client can never back-date or pre-date it, and an
// event is always matched against the revision that was in effect when it arrived.
func (s *Service) CreateSubscription(ctx context.Context, sub model.Subscription) (model.Subscription, error) {
	return s.createSubscription(ctx, sub, nil)
}

// createSubscription is the one subscription write path. accept, when non-nil, is
// the lifecycle guard of a short-lived caller (an App tool call): Core invokes it
// inside the service critical section, after the external authorizer has answered
// and immediately before the record is written, and it holds the returned release
// function until that write has committed or failed. The guard therefore nests
// cleanly inside the writer lock without ever being held while an external App
// decides, and Release has a single linearization point against acceptance.
func (s *Service) createSubscription(ctx context.Context, sub model.Subscription, accept func() (func(), error)) (model.Subscription, error) {
	// Profile binding and publication share the admission gate. Always acquire it
	// before mu, as targeted publication does, so a bind cannot split resolution
	// of an Inbox audience from its append and index transaction.
	if strings.TrimSpace(sub.App) == "inbox" || sub.ResourceID != "" {
		s.pipelineMu.Lock()
		defer s.pipelineMu.Unlock()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return sub, ErrClosed
	}
	return s.createSubscriptionLocked(ctx, sub, accept)
}

func (s *Service) createSubscriptionLocked(ctx context.Context, sub model.Subscription, accept func() (func(), error)) (model.Subscription, error) {
	sessionCaller := model.AccessContextFrom(ctx).SessionID != ""
	if access := model.AccessContextFrom(ctx); access.SessionID != "" {
		if sub.CreatedBySessionID != "" && sub.CreatedBySessionID != access.SessionID {
			return sub, fmt.Errorf("%w: subscription caller cannot be replaced", ErrForbidden)
		}
		sub.CreatedBySessionID = access.SessionID
		sub.OwnerID = ""
	}
	if accept == nil && sub.ID != "" {
		validatedID, err := model.ValidateSlug(sub.ID)
		if err != nil {
			return sub, fmt.Errorf("%w: subscription %v", ErrInvalid, err)
		}
		sub.ID = validatedID
	}
	sub.App = strings.TrimSpace(sub.App)
	if sub.App == "" {
		return sub, fmt.Errorf("%w: app is required", ErrInvalid)
	}
	if sub.Filters == nil {
		sub.Filters = []model.Condition{}
	}
	sub.Behaviors = compactStrings(sub.Behaviors)
	policy, err := normalizeDeliveryPolicy(sub.DeliveryPolicy)
	if err != nil {
		return sub, err
	}
	sub.DeliveryPolicy = policy

	sub.Channel = strings.TrimSpace(sub.Channel)

	app, ok := s.catalogAppLocked(sub.App)
	if !ok {
		app = model.App{ID: sub.App}
	}

	mode := strings.TrimSpace(sub.Mode)
	if mode == "" && app.Delivery.DefaultMode != "" {
		mode = app.Delivery.DefaultMode
	}
	if mode == "" {
		mode = model.SubscriptionModeInSession
	}
	normalized, err := normalizeSubscriptionMode(mode)
	if err != nil {
		return sub, err
	}
	sub.Mode = normalized
	deadline, err := s.subscriptionDeadlineLocked(ctx, sub.ID, sub.Deadline)
	if err != nil {
		return sub, err
	}
	sub.Deadline = deadline

	// A request that omits enable-notify carries no explicit marker and the
	// pre-default false, so the App's declared default fills it in; an explicit
	// false or true (ExplicitNotify set) and a caller that set the field directly
	// both keep the value they chose.
	if sub.ExplicitNotify == nil && !sub.EnableNotify && len(app.Delivery.Modes) > 0 {
		sub.EnableNotify = app.Delivery.DefaultNotify
	}

	if err := validateSubscriptionDelivery(sub, app); err != nil {
		return sub, err
	}

	if s.catalog != nil {
		if err := s.catalog.Validate(sub.App, sub.Filters); err != nil {
			return sub, err
		}
	}
	// The caller's eligibility is decided before authorization, because
	// authorization may have a durable side effect: an Inbox profile binding is
	// applied under the same request that authorizes it. An ended or non-session
	// caller that could never own the record must be refused first, so a rejected
	// subscription can neither claim a legacy Inbox nor suppress another profile's
	// retained state.
	var session *model.Subscriber
	if sub.CreatedBySessionID != "" {
		loaded, err := s.subscriberLocked(ctx, sub.CreatedBySessionID)
		if err != nil {
			return sub, err
		}
		if loaded.Kind != "session" {
			return sub, fmt.Errorf("%w: %s is a %s, not a session", ErrInvalid, sub.CreatedBySessionID, loaded.Kind)
		}
		if loaded.Status == "ended" {
			return sub, fmt.Errorf("%w: session %s has ended and can no longer create subscriptions", ErrAlreadyEnded, sub.CreatedBySessionID)
		}
		session = &loaded
	}
	// Authorization is per request and per App, and it happens before any row is
	// written. The canonical channel the authorizer returns is what an in-session
	// record is stored with, so future dispatch follows the authorized resource and
	// never a channel the caller merely named. A management credential authorizes
	// human reads only; it never stands in for the authority to subscribe.
	// The mode travels with the request so a resource-scoped App can authorize one
	// lifecycle and refuse the other; Core enforces the answer generically and holds
	// no App-specific rule of its own.
	sub.ResourceID = strings.TrimSpace(sub.ResourceID)
	if sub.SessionScoped && (accept == nil || sub.CreatedByApp != sub.App || sub.Mode != model.SubscriptionModeInSession || sub.ResourceID == "" || sub.Channel == "" || strings.ContainsAny(sub.Channel, "*>")) {
		return sub, fmt.Errorf("%w: session_scoped requires an App tool scope, concrete resource and exact in-session channel", ErrForbidden)
	}
	authorizationAccess := model.AccessContextFrom(ctx)
	authorizationAccess.ResourceID = sub.ResourceID
	if session != nil {
		authorizationAccess.SessionID = session.ID
	}
	ctx = model.WithAccessContext(ctx, authorizationAccess)
	if sub.ResourceID != "" && session == nil {
		resource, resourceErr := s.resourceLocked(ctx, sub.App, sub.ResourceID)
		if resourceErr != nil {
			return sub, resourceErr
		}
		if resource.OwnerID != "" && (!authorizationAccess.Management || authorizationAccess.SessionID != "" || resource.OwnerID != sub.OwnerID) {
			return sub, fmt.Errorf("%w: management subscription must name the resource's stable owner", ErrForbidden)
		}
	}
	_, canonicalChannel, err := s.authorizeSubscribe(ctx, sub.App, sub.Mode, sub.Channel, sub.Filters)
	if err != nil {
		return sub, err
	}
	if sub.Mode == model.SubscriptionModeInSession {
		sub.Channel = canonicalChannel
	}
	// write performs the record write behind the caller's lifecycle guard. The
	// guard's final check and the commit are one acceptance: a scope that ended
	// while an external authorizer was deciding is refused here, and Release cannot
	// interleave between the check and the committed record.
	write := func(ownerWrites func(context.Context, *sql.Tx) error) (model.Subscription, error) {
		if accept == nil {
			return s.putSubscriptionLocked(ctx, sub, ownerWrites, sessionCaller)
		}
		done, err := accept()
		if err != nil {
			return sub, err
		}
		defer done()
		return s.putSubscriptionLocked(ctx, sub, ownerWrites, sessionCaller)
	}
	switch sub.Mode {
	case model.SubscriptionModeInSession:
		if sub.NewSessionSetup != nil {
			return sub, fmt.Errorf("%w: new-session-setup is only valid for mode=%s", ErrInvalid, model.SubscriptionModeNewSession)
		}
		if sub.LaunchBudget != nil {
			return sub, fmt.Errorf("%w: launch-budget is only valid for mode=%s", ErrInvalid, model.SubscriptionModeNewSession)
		}
		// An in-session subscription belongs to the session that created it and ends
		// with that session, so its owner is the session row itself.
		if session != nil {
			sub.OwnerID = session.ID
		}
		if sub.OwnerID == "" {
			return sub, fmt.Errorf("%w: owner_id is required", ErrInvalid)
		}
		owner, err := s.subscriberLocked(ctx, sub.OwnerID)
		if err != nil {
			if errors.Is(err, ErrNotFound) {
				return sub, fmt.Errorf("%w: owner %s does not exist", ErrInvalid, sub.OwnerID)
			}
			return sub, err
		}
		if owner.Kind != "session" {
			return sub, fmt.Errorf("%w: owner %s is a %s; %s subscriptions belong to a session", ErrInvalid, sub.OwnerID, owner.Kind, model.SubscriptionModeInSession)
		}
	case model.SubscriptionModeNewSession:
		if sub.Channel != "" {
			return sub, fmt.Errorf("%w: channel is only valid for %s subscriptions", ErrInvalid, model.SubscriptionModeInSession)
		}
		if len(sub.Behaviors) > 0 {
			return sub, fmt.Errorf("%w: behaviors are only valid for %s subscriptions", ErrInvalid, model.SubscriptionModeInSession)
		}
		// The budget resolves to its frozen values with the rest of the launch
		// snapshot: a later edit is a new revision and never rewrites what an event
		// already matched under.
		frozenBudget, err := normalizeLaunchBudget(sub.LaunchBudget)
		if err != nil {
			return sub, err
		}
		sub.LaunchBudget = &frozenBudget
		if session != nil {
			// The caller's registration supplies the stable identity, and a caller can
			// never pick a different owner for it.
			sub.OwnerID = session.OwnerID
		}
		// A session without a registered identity can still create a durable
		// subscription from the launch context it explicitly names. The identity is
		// only adopted once the whole request has been accepted, so a rejected setup
		// leaves the caller's binding exactly as it was.
		adoptSessionID := ""
		if sub.OwnerID == "" {
			derived := stableOwnerID(subscriptionRequestHarness(sub), subscriptionRequestWorkspace(sub))
			if derived == "" {
				return sub, fmt.Errorf("%w: mode=%s requires a stable owner: register the session with launch_settings, or provide new-session-setup.harness and workspace", ErrInvalid, model.SubscriptionModeNewSession)
			}
			sub.OwnerID = derived
			if session != nil {
				adoptSessionID = session.ID
			}
		}
		// The whole launch snapshot - instruction, bound context and harness
		// capability - is resolved and validated before any owner write, so an
		// unacceptable request mutates neither the owner identity nor the caller.
		if err := s.resolveNewSessionSetupLocked(ctx, &sub, session); err != nil {
			return sub, err
		}
		createOwner := false
		owner, err := s.subscriberLocked(ctx, sub.OwnerID)
		switch {
		case err == nil && owner.Kind != "agent":
			return sub, fmt.Errorf("%w: owner %s is a %s; %s subscriptions belong to a stable Agent identity", ErrInvalid, sub.OwnerID, owner.Kind, model.SubscriptionModeNewSession)
		case errors.Is(err, ErrNotFound):
			// A session-created subscription establishes its owner identity from the
			// frozen launch context; a configuration write must name an existing owner.
			if session == nil {
				return sub, fmt.Errorf("%w: owner %s does not exist", ErrInvalid, sub.OwnerID)
			}
			createOwner = true
		case err != nil:
			return sub, err
		}
		// The caller's own binding and the owner row it needs are committed in the
		// same transaction as the subscription and its revision, so a failed write
		// never leaves a half-applied ownership behind.
		stored, err := write(func(writeCtx context.Context, tx *sql.Tx) error {
			if adoptSessionID != "" {
				if err := adoptOwnerTx(writeCtx, tx, adoptSessionID, sub.OwnerID); err != nil {
					return err
				}
			}
			if createOwner {
				return ensureOwnerTx(writeCtx, tx, sub)
			}
			return nil
		})
		if err != nil {
			return sub, err
		}
		return s.storedSubscriptionLocked(ctx, stored.ID)
	}

	stored, err := write(nil)
	if err != nil {
		return sub, err
	}
	return s.storedSubscriptionLocked(ctx, stored.ID)
}

// validateSubscriptionDelivery enforces the App's declared delivery contract:
// the requested mode must be one the App declares, and every event type the
// subscription's filters (or the App's whole type catalog when unfiltered) can
// reach must declare that mode. An App whose catalog entry declares no delivery
// contract has no restriction to enforce here; the declaration itself is
// required when the App is compiled.
func validateSubscriptionDelivery(sub model.Subscription, app model.App) error {
	if len(app.Delivery.Modes) == 0 {
		return nil
	}
	if !app.Delivery.SupportsMode(sub.Mode, "") {
		return fmt.Errorf("%w: app %q does not support mode %q; supported modes: %s", ErrInvalid, app.ID, sub.Mode, strings.Join(app.Delivery.Modes, ", "))
	}
	if len(app.Delivery.ByEventType) == 0 {
		return nil
	}
	eventTypes := model.ExtractSelectedEventTypes(sub.Filters)
	if len(eventTypes) == 0 {
		eventTypes = app.EventTypes
	}
	for _, eventType := range eventTypes {
		if !app.Delivery.SupportsMode(sub.Mode, eventType) {
			return fmt.Errorf("%w: mode %q is not supported for event type %q of app %q; supported modes for this event type: %s", ErrInvalid, sub.Mode, eventType, app.ID, strings.Join(app.Delivery.SupportedModes(eventType), ", "))
		}
	}
	return nil
}

// subscriptionRequestHarness and subscriptionRequestWorkspace report the launch
// context a request names explicitly, before any fallback.
func subscriptionRequestHarness(sub model.Subscription) string {
	if sub.NewSessionSetup == nil {
		return ""
	}
	return strings.TrimSpace(sub.NewSessionSetup.Harness)
}

func subscriptionRequestWorkspace(sub model.Subscription) string {
	if sub.NewSessionSetup == nil {
		return ""
	}
	return strings.TrimSpace(sub.NewSessionSetup.Workspace)
}

// resolveNewSessionSetupLocked freezes a new-session subscription's execution
// target at creation time: the request's own fields win, then the creating session's
// bound launch settings and registered context, then the owner's Agent settings. A
// field the launch binding owns may be restated or omitted, never contradicted: an
// override of the bound runtime, harness or workspace is refused here. The target
// must be a runtime an enabled plugin registers, and a harness that runtime accepts,
// so a snapshot that could never become a session is refused here - before the
// subscription, its revision, its owner or any caller binding is written - instead
// of failing on every matching event. Args come from existing configuration only, so
// a model can never invent launch arguments, and the resolved snapshot is what every
// future revision of this subscription carries.
func (s *Service) resolveNewSessionSetupLocked(ctx context.Context, sub *model.Subscription, session *model.Subscriber) error {
	setup := sub.NewSessionSetup
	if setup == nil {
		return fmt.Errorf("%w: mode=%s requires new-session-setup with a non-empty instruction", ErrInvalid, model.SubscriptionModeNewSession)
	}
	setup.Runtime = strings.TrimSpace(setup.Runtime)
	setup.Harness = strings.TrimSpace(setup.Harness)
	// The workspace belongs to the execution target: a leading `~` or a relative
	// path is expanded by the runtime that owns the machine, so the gateway records
	// the literal instead of rewriting it with its own working directory.
	setup.Workspace = strings.TrimSpace(setup.Workspace)
	setup.Instruction = strings.TrimSpace(setup.Instruction)
	if setup.Instruction == "" {
		return fmt.Errorf("%w: new-session-setup.instruction is required", ErrInvalid)
	}

	// A bound session owns the execution context its tools inherit: the gateway
	// rejects an override of that context instead of hiding the field. The bound
	// context is the session's launch binding when it recorded one and its
	// registered harness and workspace otherwise, so a partial or absent
	// launch_settings can never leave the binding unenforced. The runtime a launch
	// recorded is part of that context: a subscription may restate it or omit it and
	// inherit it, never re-point the session at a different execution target.
	if session != nil && session.LaunchBound {
		boundRuntime := launchRuntime(session)
		boundHarness := launchHarness(session)
		boundWorkspace := launchWorkspace(session)
		if setup.Runtime != "" && boundRuntime != "" && setup.Runtime != boundRuntime {
			return fmt.Errorf("%w: runtime %q overrides the session's bound runtime %q", ErrInvalid, setup.Runtime, boundRuntime)
		}
		if setup.Harness != "" && boundHarness != "" && setup.Harness != boundHarness {
			return fmt.Errorf("%w: harness %q overrides the session's bound harness %q", ErrInvalid, setup.Harness, boundHarness)
		}
		if setup.Workspace != "" && boundWorkspace != "" && setup.Workspace != boundWorkspace {
			return fmt.Errorf("%w: workspace %q overrides the session's bound workspace %q", ErrInvalid, setup.Workspace, boundWorkspace)
		}
	}
	if setup.Runtime == "" {
		setup.Runtime = launchRuntime(session)
	}
	if setup.Harness == "" {
		setup.Harness = launchHarness(session)
	}
	if setup.Workspace == "" {
		setup.Workspace = launchWorkspace(session)
	}

	ownerArgs := []string(nil)
	if owner, err := s.subscriberLocked(ctx, sub.OwnerID); err == nil && owner.Settings != nil {
		if setup.Runtime == "" {
			setup.Runtime = strings.TrimSpace(owner.Settings.Runtime)
		}
		if setup.Harness == "" {
			setup.Harness = strings.TrimSpace(owner.Settings.Harness)
		}
		if setup.Workspace == "" {
			setup.Workspace = strings.TrimSpace(owner.Settings.Workspace)
		}
		ownerArgs = owner.Settings.Args
	}

	// A launch binding records the arguments its session was actually started with, so
	// those arguments are used verbatim: an empty argv is a fact about that launch, not
	// a missing value to be filled from a live Agent setting. A session that recorded
	// no binding of its own inherits the owner Agent's defaults, and a model can never
	// invent launch arguments either way.
	setup.Args = ownerArgs
	if session != nil && session.LaunchSettings != nil {
		setup.Args = session.LaunchSettings.Args
	}

	if setup.Harness == "" || setup.Workspace == "" {
		return fmt.Errorf("%w: mode=%s requires a resolvable harness and workspace; provide new-session-setup.harness/workspace or register the session with launch_settings", ErrInvalid, model.SubscriptionModeNewSession)
	}
	if setup.Runtime == "" {
		return fmt.Errorf("%w: mode=%s requires a runtime target; name a registered runtime in new-session-setup.runtime or set it on the owner Agent", ErrInvalid, model.SubscriptionModeNewSession)
	}
	if err := s.verifyRuntimeTarget(*setup); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	sub.NewSessionSetup = setup
	return nil
}

// verifyRuntimeTarget resolves the execution target of one frozen new-session
// snapshot. It is the single authority on whether a snapshot can become a session: a
// snapshot without a target, and a target no enabled plugin registers, both fail
// explicitly and neither ever falls back to running the Harness inside the gateway.
func (s *Service) verifyRuntimeTarget(setup model.NewSessionSetup) error {
	runtimeID := strings.TrimSpace(setup.Runtime)
	if runtimeID == "" {
		return errors.New("legacy new-session snapshot has no runtime target; re-create the subscription with new-session-setup.runtime")
	}
	if s.runtimes == nil {
		return fmt.Errorf("runtime %q is not registered by any enabled plugin", runtimeID)
	}
	spec, ok := s.runtimes.Runtime(runtimeID)
	if !ok || !spec.Enabled {
		return fmt.Errorf("runtime %q is not registered by any enabled plugin", runtimeID)
	}
	if strings.TrimSpace(setup.Harness) == "" {
		return fmt.Errorf("runtime %q needs a harness to create a session with", runtimeID)
	}
	if len(spec.Harnesses) > 0 && !containsString(spec.Harnesses, setup.Harness) {
		return fmt.Errorf("runtime %q does not declare harness %q (declared: %s)", runtimeID, setup.Harness, strings.Join(spec.Harnesses, ", "))
	}
	return nil
}

// adoptOwnerTx records the stable identity a session derived from its own launch
// context, so a later session of the same context finds and cancels the same durable
// subscriptions. An existing owner is never rewritten. It writes through the caller's
// transaction, so the binding only exists once the record that needed it does.
func adoptOwnerTx(ctx context.Context, tx *sql.Tx, sessionID, ownerID string) error {
	_, err := tx.ExecContext(ctx, `UPDATE subscribers SET owner_id = ? WHERE id = ? AND (owner_id IS NULL OR owner_id = '')`, ownerID, sessionID)
	if err != nil {
		return fmt.Errorf("failed to bind session %s to owner %s: %w", sessionID, ownerID, err)
	}
	return nil
}

// ensureOwnerTx creates the owner row a session-created new-session subscription
// needs, so its launches, trigger history and notifications stay visible and
// cancellable under one identity. An existing owner row, including its Agent
// settings, is never modified. It writes through the caller's transaction.
func ensureOwnerTx(ctx context.Context, tx *sql.Tx, sub model.Subscription) error {
	settings := model.AgentSettings{}
	if sub.NewSessionSetup != nil {
		settings = model.AgentSettings{
			Runtime:   sub.NewSessionSetup.Runtime,
			Harness:   sub.NewSessionSetup.Harness,
			Workspace: sub.NewSessionSetup.Workspace,
			Args:      sub.NewSessionSetup.Args,
		}
	}
	settingsJSON, err := json.Marshal(settings)
	if err != nil {
		return fmt.Errorf("failed to marshal owner settings: %w", err)
	}
	_, err = tx.ExecContext(ctx, `
		INSERT INTO subscribers (id, kind, title, harness, workspace, status, connected, created_at, owner_id, launch_settings_json, launch_bound, settings_json, trigger_id)
		VALUES (?, 'agent', ?, ?, ?, 'active', 1, ?, NULL, NULL, 0, ?, '')
		ON CONFLICT(id) DO NOTHING
	`, sub.OwnerID, "Agent "+sub.OwnerID, settings.Harness, settings.Workspace, time.Now().UTC(), string(settingsJSON))
	if err != nil {
		return fmt.Errorf("failed to register owner %s: %w", sub.OwnerID, err)
	}
	return nil
}

// putSubscriptionLocked writes the subscription row and its revision. Re-submitting
// an identical configuration is a no-op that preserves the stored revision and
// effective time, so a restart or a configuration re-sync never resets the
// event-time boundary.
//
// ownerWrites performs the owner bookkeeping the record depends on - adopting the
// creating session and creating the identity it named - inside the same transaction
// as the record itself, so a failed write cannot leave an owner binding or an owner
// row behind, and it is nil when the caller owes none.
func (s *Service) putSubscriptionLocked(ctx context.Context, sub model.Subscription, ownerWrites func(context.Context, *sql.Tx) error, sessionCaller bool) (model.Subscription, error) {
	if sub.ID == "" {
		sub.ID = generateID("sub")
	}
	if sub.Filters == nil {
		sub.Filters = []model.Condition{}
	}
	filtersJSON, err := json.Marshal(sub.Filters)
	if err != nil {
		return sub, fmt.Errorf("failed to marshal filters: %w", err)
	}
	behaviors := sub.Behaviors
	if behaviors == nil {
		behaviors = []string{}
	}
	behaviorsJSON, err := json.Marshal(behaviors)
	if err != nil {
		return sub, fmt.Errorf("failed to marshal behaviors: %w", err)
	}
	setupJSON := ""
	instruction := ""
	if sub.NewSessionSetup != nil {
		bytes, err := json.Marshal(sub.NewSessionSetup)
		if err != nil {
			return sub, fmt.Errorf("failed to marshal new-session-setup: %w", err)
		}
		setupJSON = string(bytes)
		instruction = sub.NewSessionSetup.Instruction
	}
	budgetJSON := ""
	if sub.LaunchBudget != nil {
		raw, err := json.Marshal(sub.LaunchBudget)
		if err != nil {
			return sub, fmt.Errorf("failed to marshal launch-budget: %w", err)
		}
		budgetJSON = string(raw)
	}
	deliveryJSON := ""
	if sub.DeliveryPolicy != nil {
		raw, err := json.Marshal(sub.DeliveryPolicy)
		if err != nil {
			return sub, fmt.Errorf("failed to marshal delivery-policy: %w", err)
		}
		deliveryJSON = string(raw)
	}
	// The window generation belongs to this subscription lifetime and is minted
	// here, never read from a request field: a re-created id with a replayed
	// created_at still gets a different generation and its own windows.
	generation := generateID("gen")
	enabledInt := 0
	if sub.Enabled {
		enabledInt = 1
	}
	notifyInt := 0
	if sub.EnableNotify {
		notifyInt = 1
	}
	onceInt := 0
	if sub.Once {
		onceInt = 1
	}

	var prevRev, prevEnabled, prevNotify, prevOnce int
	var prevMode, prevOwner, prevApp, prevFilters, prevBehaviors, prevInstruction, prevStatus string
	var prevChannel, prevSetup, prevCreatedByApp, prevDeadline, prevBudget, prevDelivery sql.NullString
	var prevCreatedAt time.Time
	var prevResourceID string
	var prevScoped bool
	err = s.db.QueryRowContext(ctx, `
		SELECT mode, owner_id, created_by_app, app_id, channel, filters_json, notify, behaviors_json, enabled, created_at, revision, setup_json, instruction, once, deadline, budget_json, delivery_json, resource_id, session_scoped, status
		FROM subscriptions WHERE id = ?
	`, sub.ID).Scan(&prevMode, &prevOwner, &prevCreatedByApp, &prevApp, &prevChannel, &prevFilters, &prevNotify, &prevBehaviors, &prevEnabled, &prevCreatedAt, &prevRev, &prevSetup, &prevInstruction, &prevOnce, &prevDeadline, &prevBudget, &prevDelivery, &prevResourceID, &prevScoped, &prevStatus)
	exists := false
	if err == nil {
		exists = true
	} else if !errors.Is(err, sql.ErrNoRows) {
		return sub, fmt.Errorf("failed to read subscription: %w", err)
	}
	if exists {
		if prevResourceID != sub.ResourceID || prevScoped != sub.SessionScoped || (prevResourceID != "" && prevApp != sub.App) || (prevScoped && prevChannel.String != sub.Channel) {
			return sub, fmt.Errorf("%w: resource and session scope identity cannot change", ErrForbidden)
		}
		if prevMode != sub.Mode {
			return sub, fmt.Errorf("%w: subscription %s already exists with mode %s", ErrConflict, sub.ID, prevMode)
		}
		if prevOwner != sub.OwnerID {
			return sub, fmt.Errorf("%w: subscription %s already belongs to owner %s", ErrForbidden, sub.ID, prevOwner)
		}
		if sessionCaller && prevStatus != "" && prevStatus != model.SubscriptionStatusActive {
			return sub, fmt.Errorf("%w: subscription %s already exists with terminal status %s", ErrConflict, sub.ID, prevStatus)
		}
		// The creating App is provenance, not configuration: a later revision can
		// neither transfer it nor claim a different creator.
		if sub.CreatedByApp != "" && sub.CreatedByApp != prevCreatedByApp.String {
			return sub, fmt.Errorf("%w: subscription %s was created by app %q", ErrInvalid, sub.ID, prevCreatedByApp.String)
		}
		sub.CreatedByApp = prevCreatedByApp.String
		sameFilters := prevFilters == string(filtersJSON) || (emptyJSONList(prevFilters) && emptyJSONList(string(filtersJSON)))
		sameBehaviors := prevBehaviors == string(behaviorsJSON) || (emptyJSONList(prevBehaviors) && emptyJSONList(string(behaviorsJSON)))
		if prevApp == sub.App && prevChannel.String == sub.Channel && sameFilters && sameBehaviors &&
			prevNotify == notifyInt && prevEnabled == enabledInt && prevSetup.String == setupJSON && prevInstruction == instruction &&
			prevOnce == onceInt && prevDeadline.String == sub.Deadline && prevBudget.String == budgetJSON && prevDelivery.String == deliveryJSON {
			// Unchanged: keep the stored revision and effective time untouched. The
			// record itself is already what was asked for, so only the owner
			// bookkeeping it still owes is written.
			sub.CreatedAt = prevCreatedAt
			if ownerWrites == nil {
				return sub, nil
			}
			tx, err := s.db.BeginTx(ctx, nil)
			if err != nil {
				return sub, fmt.Errorf("failed to begin put subscription tx: %w", err)
			}
			defer func() { _ = tx.Rollback() }()
			if err := ownerWrites(ctx, tx); err != nil {
				return sub, err
			}
			if err := tx.Commit(); err != nil {
				return sub, fmt.Errorf("failed to commit put subscription tx: %w", err)
			}
			return sub, nil
		}
	}

	now := time.Now().UTC()
	if exists {
		sub.CreatedAt = prevCreatedAt
	} else if sub.CreatedAt.IsZero() {
		sub.CreatedAt = now
	}
	rev := 1
	if exists {
		rev = prevRev + 1
	}

	var channelArg, setupArg, createdByAppArg, deadlineArg, budgetArg, deliveryArg any
	if sub.Channel != "" {
		channelArg = sub.Channel
	}
	if setupJSON != "" {
		setupArg = setupJSON
	}
	if sub.CreatedByApp != "" {
		createdByAppArg = sub.CreatedByApp
	}
	if sub.Deadline != "" {
		deadlineArg = sub.Deadline
	}
	if budgetJSON != "" {
		budgetArg = budgetJSON
	}
	if deliveryJSON != "" {
		deliveryArg = deliveryJSON
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return sub, fmt.Errorf("failed to begin put subscription tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if ownerWrites != nil {
		if err := ownerWrites(ctx, tx); err != nil {
			return sub, err
		}
	}

	_, err = tx.ExecContext(ctx, `
		INSERT INTO subscriptions (id, mode, owner_id, created_by_session_id, created_by_app, app_id, channel, filters_json, notify, behaviors_json, enabled, created_at, generation, enabled_at, revision, setup_json, instruction, once, deadline, budget_json, delivery_json, resource_id, session_scoped)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			app_id = excluded.app_id,
			channel = excluded.channel,
			filters_json = excluded.filters_json,
			notify = excluded.notify,
			behaviors_json = excluded.behaviors_json,
			enabled = excluded.enabled,
			enabled_at = excluded.enabled_at,
			revision = excluded.revision,
			setup_json = excluded.setup_json,
			instruction = excluded.instruction,
			once = excluded.once,
			deadline = excluded.deadline,
			budget_json = excluded.budget_json,
			delivery_json = excluded.delivery_json,
			generation = CASE WHEN subscriptions.generation = '' THEN excluded.generation ELSE subscriptions.generation END
	`, sub.ID, sub.Mode, sub.OwnerID, sub.CreatedBySessionID, createdByAppArg, sub.App, channelArg, string(filtersJSON), notifyInt,
		string(behaviorsJSON), enabledInt, sub.CreatedAt, generation, now, rev, setupArg, instruction, onceInt, deadlineArg, budgetArg, deliveryArg, sub.ResourceID, sub.SessionScoped)
	if err != nil {
		return sub, fmt.Errorf("failed to put subscription: %w", err)
	}

	_, err = tx.ExecContext(ctx, `
		INSERT INTO subscription_revisions (subscription_id, revision, owner_id, app_id, channel, filters_json, notify, behaviors_json, instruction, enabled, once, deadline, setup_json, budget_json, delivery_json, effective_at, resource_id, session_scoped)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, sub.ID, rev, sub.OwnerID, sub.App, channelArg, string(filtersJSON), notifyInt, string(behaviorsJSON), instruction, enabledInt, onceInt, deadlineArg, setupArg, budgetArg, deliveryArg, now, sub.ResourceID, sub.SessionScoped)
	if err != nil {
		return sub, fmt.Errorf("failed to insert subscription revision: %w", err)
	}

	// Disabling a subscription stops the windows it already opened in the same
	// transaction that writes the flag, so a re-enable can never make an event
	// collected while disabled wake later: the window stays visibly blocked.
	if enabledInt == 0 {
		if err := blockSubscriptionDeliveryTx(ctx, tx, sub.ID, deliveryCancelledReason, now); err != nil {
			return sub, err
		}
	}

	if err := tx.Commit(); err != nil {
		return sub, fmt.Errorf("failed to commit put subscription tx: %w", err)
	}
	return sub, nil
}

// CancelSubscription ends one subscription at the administrative boundary. It
// authorizes nothing against a caller identity, so session tools cancel through
// Unsubscribe instead. The record keeps its revision and trigger history as a
// cancelled terminal fact: an unknown or already-terminal id is reported as not
// found, a cancelled subscription never matches again, and a running session is
// never terminated. The launch-budget counter of the same id outlives the
// terminal record, so a re-created id can never refresh a budget it already
// spent.
func (s *Service) CancelSubscription(ctx context.Context, id string) error {
	if sessionID := model.AccessContextFrom(ctx).SessionID; sessionID != "" {
		return s.Unsubscribe(ctx, sessionID, id)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	return s.terminateSubscriptionLocked(ctx, id)
}

// Unsubscribe cancels one subscription on behalf of the calling session. An
// in-session subscription can only be cancelled by the session that created it, and
// a new-session subscription only by a session carrying the same stable owner, so an
// unknown or foreign id is rejected instead of silently ignored. An ended session
// may still read history but can never create or cancel a subscription.
func (s *Service) Unsubscribe(ctx context.Context, sessionID string, subscriptionID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}

	session, err := s.subscriberLocked(ctx, sessionID)
	if err != nil {
		return err
	}
	if session.Kind != "session" {
		return fmt.Errorf("%w: %s is a %s, not a session", ErrInvalid, sessionID, session.Kind)
	}
	if session.Status == "ended" {
		return fmt.Errorf("%w: session %s has ended and can no longer cancel subscriptions", ErrAlreadyEnded, sessionID)
	}

	sub, err := s.subscriptionLocked(ctx, subscriptionID)
	if err != nil {
		return err
	}
	switch sub.Mode {
	case model.SubscriptionModeInSession:
		if sub.OwnerID != sessionID {
			return fmt.Errorf("%w: subscription %s belongs to session %s", ErrInvalid, subscriptionID, sub.OwnerID)
		}
	case model.SubscriptionModeNewSession:
		if session.OwnerID == "" || sub.OwnerID != session.OwnerID {
			return fmt.Errorf("%w: subscription %s belongs to owner %s", ErrInvalid, subscriptionID, sub.OwnerID)
		}
	default:
		return fmt.Errorf("%w: subscription %s has unknown mode %q", ErrInvalid, subscriptionID, sub.Mode)
	}
	return s.terminateSubscriptionLocked(ctx, subscriptionID)
}

const subscriptionColumns = `id, mode, owner_id, created_by_session_id, created_by_app, app_id, channel, filters_json, notify, behaviors_json, enabled, created_at, setup_json, instruction, once, deadline, status, expired_at, terminated_at, terminal_event_id, budget_json, delivery_json, resource_id, session_scoped`

func scanSubscriptions(rows *sql.Rows) ([]model.Subscription, error) {
	defer rows.Close()

	result := []model.Subscription{}
	for rows.Next() {
		var sub model.Subscription
		var createdBy, createdByApp, channel, setup, instruction, deadline, status, expiredAt, terminatedAt, terminalEventID, budget, delivery sql.NullString
		var filtersJSON, behaviorsJSON string
		var notifyInt, enabledInt, onceInt int
		if err := rows.Scan(&sub.ID, &sub.Mode, &sub.OwnerID, &createdBy, &createdByApp, &sub.App, &channel, &filtersJSON, &notifyInt,
			&behaviorsJSON, &enabledInt, &sub.CreatedAt, &setup, &instruction, &onceInt, &deadline, &status, &expiredAt, &terminatedAt, &terminalEventID, &budget, &delivery, &sub.ResourceID, &sub.SessionScoped); err != nil {
			return nil, fmt.Errorf("failed to scan subscription: %w", err)
		}
		if createdBy.Valid {
			sub.CreatedBySessionID = createdBy.String
		}
		if createdByApp.Valid {
			sub.CreatedByApp = createdByApp.String
		}
		if channel.Valid {
			sub.Channel = channel.String
		}
		sub.EnableNotify = notifyInt != 0
		sub.Enabled = enabledInt != 0
		sub.Once = onceInt != 0
		sub.Deadline = deadline.String
		sub.Status = status.String
		sub.ExpiredAt = expiredAt.String
		sub.TerminatedAt = terminatedAt.String
		sub.TerminalEventID = terminalEventID.String
		sub.Filters = []model.Condition{}
		_ = json.Unmarshal([]byte(filtersJSON), &sub.Filters)
		if sub.Filters == nil {
			sub.Filters = []model.Condition{}
		}
		if behaviorsJSON != "" && behaviorsJSON != "null" {
			_ = json.Unmarshal([]byte(behaviorsJSON), &sub.Behaviors)
		}
		if setup.Valid && setup.String != "" {
			var parsed model.NewSessionSetup
			if json.Unmarshal([]byte(setup.String), &parsed) == nil {
				sub.NewSessionSetup = &parsed
			}
		}
		if budget.Valid && budget.String != "" {
			var parsed model.LaunchBudget
			if json.Unmarshal([]byte(budget.String), &parsed) == nil {
				sub.LaunchBudget = &parsed
			}
		}
		if delivery.Valid && delivery.String != "" {
			var parsed model.DeliveryPolicy
			if json.Unmarshal([]byte(delivery.String), &parsed) == nil {
				sub.DeliveryPolicy = &parsed
			}
		}
		if sub.NewSessionSetup == nil && sub.Mode == model.SubscriptionModeNewSession {
			sub.NewSessionSetup = &model.NewSessionSetup{Instruction: instruction.String}
		}
		result = append(result, sub)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("subscription rows error: %w", err)
	}
	return result, nil
}

// subscriptionLocked reads one subscription row as the unified record.
func (s *Service) subscriptionLocked(ctx context.Context, id string) (model.Subscription, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+subscriptionColumns+` FROM subscriptions WHERE id = ?`, id)
	if err != nil {
		return model.Subscription{}, fmt.Errorf("failed to query subscription: %w", err)
	}
	subs, err := scanSubscriptions(rows)
	if err != nil {
		return model.Subscription{}, err
	}
	if len(subs) == 0 {
		return model.Subscription{}, fmt.Errorf("%w: subscription %s", ErrNotFound, id)
	}
	return subs[0], nil
}

// Subscriptions lists the subscriptions one owner id holds, or every subscription
// when ownerID is empty. The owner of an in-session record is its session id; the
// owner of a new-session record is a stable Agent identity.
func (s *Service) Subscriptions(ctx context.Context, ownerID string) ([]model.Subscription, error) {
	if sessionID := model.AccessContextFrom(ctx).SessionID; sessionID != "" {
		caller, err := s.Subscriber(ctx, sessionID)
		if err != nil || caller.Kind != "session" {
			return nil, ErrForbidden
		}
		if ownerID != "" && ownerID != caller.ID && ownerID != caller.OwnerID {
			return nil, ErrForbidden
		}
		return s.SubscriptionsForSubscriber(ctx, sessionID)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}

	query := `SELECT ` + subscriptionColumns + ` FROM subscriptions`
	var args []any
	if ownerID != "" {
		query += ` WHERE owner_id = ?`
		args = append(args, ownerID)
	}
	query += ` ORDER BY created_at ASC, id ASC`

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to query subscriptions: %w", err)
	}
	result, err := scanSubscriptions(rows)
	if err != nil {
		return nil, err
	}
	if err := s.attachDeliverySummaries(ctx, result); err != nil {
		return nil, err
	}
	return result, nil
}

// SubscriptionsForSubscriber returns every subscription a subscriber can manage: a
// session sees the subscriptions it created plus the durable subscriptions of its
// stable owner, so a later session of the same identity discovers and cancels what
// an earlier one created; an Agent identity sees the subscriptions it owns.
func (s *Service) SubscriptionsForSubscriber(ctx context.Context, subscriberID string) ([]model.Subscription, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}

	subscriber, err := s.subscriberLocked(ctx, subscriberID)
	if err != nil {
		return nil, err
	}

	rows, err := s.db.QueryContext(ctx, `
		SELECT `+subscriptionColumns+`
		FROM subscriptions
		WHERE owner_id = ? OR (mode = ? AND owner_id = ?)
		ORDER BY created_at ASC, id ASC
	`, subscriberID, model.SubscriptionModeNewSession, subscriber.OwnerID)
	if err != nil {
		return nil, fmt.Errorf("failed to query subscriptions for %s: %w", subscriberID, err)
	}
	result, err := scanSubscriptions(rows)
	if err != nil {
		return nil, err
	}
	if err := s.attachDeliverySummaries(ctx, result); err != nil {
		return nil, err
	}
	return result, nil
}
