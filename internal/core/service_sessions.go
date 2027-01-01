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

// RegisterSession records a session. A session is either standalone (registered by
// its own client) or managed (registered by a launch that carries a trigger id).
//
// Registration also establishes the session's stable owner identity and its launch
// binding: a managed session derives its owner from the subscription that launched
// it, a caller-supplied owner_id is accepted only when it contradicts neither that
// nor an existing non-Agent row, and otherwise the identity is derived from the
// registered harness and canonical workspace so that a later session of the same
// context is the same owner.
//
// launch_settings carries the harness, workspace and args a session inherits for the
// subscriptions it creates; settings stays reserved for Agent-level UI settings and
// is rejected here. A reconnect keeps the persisted owner, binding, launch settings,
// harness, creation time and trigger link: it can restate them, never replace them,
// and it never revives an ended session. An absent field is not an override, so a
// later registration that omits args keeps the recorded args.
//
// The first creation publishes a registered lifecycle fact to the installed App
// hooks after the transaction commits; a reconnect publishes nothing, because the
// session fact already exists and a reconnection never fabricates an end. Hooks
// run outside Core's lock and their failure never affects the returned session.
func (s *Service) RegisterSession(ctx context.Context, sub model.Subscriber) (model.Subscriber, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return sub, ErrClosed
	}

	if sub.ID == "" {
		sub.ID = generateID("sess")
	}
	if sub.Settings != nil {
		return sub, fmt.Errorf("%w: settings is reserved for Agent registration; a session uses launch_settings", ErrInvalid)
	}

	// A managed registration names the trigger that launched it. The trigger's frozen
	// launch is the configuration the session was actually started with, so a launch
	// field this registration omits - the arguments above all - is inherited from it
	// rather than from the Agent's current settings, and a field that contradicts it
	// is rejected instead of silently preferred. The registration's own context is what
	// it states: its launch settings first, then the registered harness and workspace
	// it repeats at the top level.
	if sub.TriggerID != "" {
		frozen, err := s.triggerLaunchLocked(ctx, sub.TriggerID)
		if err != nil {
			return sub, err
		}
		if frozen != nil {
			stated := model.AgentSettings{}
			if sub.LaunchSettings != nil {
				stated = *sub.LaunchSettings
			}
			if strings.TrimSpace(stated.Harness) == "" {
				stated.Harness = sub.Harness
			}
			if stated.Workspace == "" {
				stated.Workspace = sub.Workspace
			}
			if conflict := launchSettingsConflict(*frozen, stated); conflict != nil {
				return sub, conflict
			}
			merged := model.InheritLaunchSettings(stated, *frozen)
			sub.LaunchSettings = &merged
		}
	}
	if sub.LaunchSettings != nil {
		bound := *sub.LaunchSettings
		if bound.Harness != "" && sub.Harness != "" && strings.TrimSpace(bound.Harness) != strings.TrimSpace(sub.Harness) {
			return sub, fmt.Errorf("%w: launch_settings.harness %q conflicts with registered harness %q", ErrInvalid, bound.Harness, sub.Harness)
		}
		if bound.Workspace != "" && sub.Workspace != "" && !workspacesEquivalent(bound.Workspace, sub.Workspace) {
			return sub, fmt.Errorf("%w: launch_settings.workspace %q conflicts with registered workspace %q", ErrInvalid, bound.Workspace, sub.Workspace)
		}
		if sub.Harness == "" {
			sub.Harness = strings.TrimSpace(bound.Harness)
		}
		if sub.Workspace == "" {
			sub.Workspace = bound.Workspace
		}
	}

	incomingHarness := sub.Harness
	incomingWorkspace := sub.Workspace

	// Existing subscriber facts decide whether this is a reconnect or a forbidden
	// revival: an ended session is never restored, a subscriber never changes kind,
	// and a reconnect never replaces a recorded owner or binding.
	var storedKind, storedStatus, storedHarness, storedTitle, storedWorkspace string
	var storedCreatedAt time.Time
	var storedTriggerID, storedOwnerID, storedLaunchJSON sql.NullString
	var storedLaunchBound int
	err := s.db.QueryRowContext(ctx, `
		SELECT kind, status, harness, title, workspace, created_at, trigger_id, owner_id, launch_settings_json, launch_bound
		FROM subscribers WHERE id = ?
	`, sub.ID).Scan(&storedKind, &storedStatus, &storedHarness, &storedTitle, &storedWorkspace, &storedCreatedAt,
		&storedTriggerID, &storedOwnerID, &storedLaunchJSON, &storedLaunchBound)

	var storedLaunch *model.AgentSettings
	if storedLaunchJSON.Valid && storedLaunchJSON.String != "" {
		var settings model.AgentSettings
		if json.Unmarshal([]byte(storedLaunchJSON.String), &settings) == nil {
			storedLaunch = &settings
		}
	}

	// Only a freshly created row is a new lifecycle fact; registration creates no
	// Inbox rules since the cutover. A reconnect updates the existing session and
	// publishes nothing.
	var created bool
	switch {
	case err == nil:
		if storedKind != "session" {
			return sub, fmt.Errorf("%w: subscriber %s is a %s and cannot be registered as a session", ErrInvalid, sub.ID, storedKind)
		}
		if storedStatus == "ended" {
			return sub, ErrAlreadyEnded
		}
		if storedHarness != "" && incomingHarness != "" && incomingHarness != storedHarness {
			return sub, fmt.Errorf("%w: session %s is registered with harness %s", ErrInvalid, sub.ID, storedHarness)
		}
		if storedWorkspace != "" && incomingWorkspace != "" && !workspacesEquivalent(incomingWorkspace, storedWorkspace) {
			return sub, fmt.Errorf("%w: session %s is registered with workspace %s", ErrInvalid, sub.ID, storedWorkspace)
		}
		if storedLaunch != nil {
			if sub.LaunchSettings != nil {
				if conflict := launchSettingsConflict(*storedLaunch, *sub.LaunchSettings); conflict != nil {
					return sub, conflict
				}
				// The persisted binding is the launch this session was started with: a
				// field it records is kept, and a field it omits is filled from the
				// launch this reconnect restates instead of dropping it again.
				merged := model.InheritLaunchSettings(*storedLaunch, *sub.LaunchSettings)
				storedLaunch = &merged
			}
			sub.LaunchSettings = storedLaunch
		}
		if storedLaunchBound != 0 {
			sub.LaunchBound = true
		}
		if storedTriggerID.Valid {
			sub.TriggerID = storedTriggerID.String
		} else {
			// A reconnect must not bind a new trigger: the stored link wins, and a
			// stored NULL clears any trigger id the caller passed.
			sub.TriggerID = ""
		}

		sub.Kind = "session"
		sub.Status = "active"
		sub.Connected = true
		sub.Harness = storedHarness
		sub.CreatedAt = storedCreatedAt
		if sub.Title == "" {
			sub.Title = storedTitle
		}
		sub.Workspace = firstNonEmpty(incomingWorkspace, storedWorkspace)

		if storedOwnerID.Valid && storedOwnerID.String != "" {
			if sub.OwnerID != "" && sub.OwnerID != storedOwnerID.String {
				return sub, fmt.Errorf("%w: session %s is already bound to owner %s", ErrInvalid, sub.ID, storedOwnerID.String)
			}
			sub.OwnerID = storedOwnerID.String
		} else {
			// A row written before owner_id existed records no identity. Reconnect
			// restores one from the launch context the row itself carries - the trigger
			// that launched it, else the registered harness and canonical workspace -
			// and validates any owner the caller restated against it, so a migrated
			// session can still create the instruction-only new-session subscription
			// its tools send.
			ownerContext := sub
			ownerContext.Harness = firstNonEmpty(ownerContext.Harness, incomingHarness)
			ownerContext.Workspace = firstNonEmpty(ownerContext.Workspace, incomingWorkspace)
			ownerID, err := s.resolveSessionOwnerLocked(ctx, ownerContext)
			if err != nil {
				return sub, err
			}
			sub.OwnerID = ownerID
		}
	case errors.Is(err, sql.ErrNoRows):
		created = true
		sub.Kind = "session"
		sub.Status = "active"
		sub.Connected = true
		if sub.CreatedAt.IsZero() {
			sub.CreatedAt = time.Now().UTC()
		}
		ownerID, err := s.resolveSessionOwnerLocked(ctx, sub)
		if err != nil {
			return sub, err
		}
		sub.OwnerID = ownerID
	default:
		return sub, fmt.Errorf("failed to read subscriber %s: %w", sub.ID, err)
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return sub, fmt.Errorf("failed to begin register session tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if sub.TriggerID != "" {
		var eventID, summaryJSON string
		var appID, mergeKey, batchID sql.NullString
		var announce int
		var receivedAt sql.NullTime
		var triggerCreatedAt time.Time
		errTrigger := tx.QueryRowContext(ctx, `
			SELECT t.event_id, t.notify, t.summary_json, e.app_id, e.merge_key, e.received_at, t.created_at, t.batch_id
			FROM triggers t
			LEFT JOIN events e ON e.id = t.event_id
			WHERE t.id = ?
		`, sub.TriggerID).Scan(&eventID, &announce, &summaryJSON, &appID, &mergeKey, &receivedAt, &triggerCreatedAt, &batchID)
		if errTrigger == nil && eventID != "" {
			if !receivedAt.Valid {
				receivedAt.Time = triggerCreatedAt
			}
			// The first real registration resolves a trigger that is still launching
			// or whose dispatch outcome is unknown - a Runtime may have accepted the
			// request before its answer was lost - and it supplies the authoritative
			// Session ID. The guard refuses every other case: a failed trigger is
			// never revived, and a trigger that already holds a session can never be
			// re-pointed at a different one.
			res, err := tx.ExecContext(ctx, `
				UPDATE triggers SET session_id = ?, status = 'started'
				WHERE id = ? AND status IN (?, ?) AND (session_id IS NULL OR session_id = '')
			`, sub.ID, sub.TriggerID, TriggerStatusLaunching, TriggerStatusUnknown)
			if err != nil {
				return sub, fmt.Errorf("failed to link trigger session: %w", err)
			}
			associated, err := res.RowsAffected()
			if err != nil {
				return sub, fmt.Errorf("failed to link trigger session: %w", err)
			}
			// A windowed launch stands for every event its window collected, so the
			// launched session gets the same independent read state for each of them;
			// the trigger event itself is the last one and is always among them.
			linkedIDs := []string{eventID}
			if batchID.Valid && batchID.String != "" {
				if batchEventIDs, err := deliveryBatchEventIDsTx(ctx, tx, batchID.String); err == nil {
					linkedIDs = batchEventIDs
				}
			}
			for _, linkedID := range linkedIDs {
				if _, err := tx.ExecContext(ctx, `
					INSERT OR IGNORE INTO event_states (subscriber_id, event_id, seen, notification_cleared, notification_replaced, notify)
					VALUES (?, ?, 0, 0, 0, 0)
				`, sub.ID, linkedID); err != nil {
					return sub, fmt.Errorf("failed to link event state to triggered session: %w", err)
				}
				// A Session created by a trigger is the one reader the triggering
				// Event's private audience was waiting for: a targeted assignment
				// names its initiating Session, and this is the exact child the same
				// admission launched. An ordinary Event carries no audience mode and
				// is untouched.
				if _, err := tx.ExecContext(ctx, `
					INSERT OR IGNORE INTO event_audience (event_id, session_id)
					SELECT id, ? FROM events WHERE id = ? AND audience_mode = ?
				`, sub.ID, linkedID, model.AudienceModeExplicitSessions); err != nil {
					return sub, fmt.Errorf("failed to grant the launched session the event audience: %w", err)
				}
			}
			if announce != 0 && associated == 1 {
				// enable-notify on a new-session subscription announces the trigger
				// event in the session it launched, and only when this registration
				// performs the first association of that session with that trigger: a
				// later reconnect - after amg_open or a clear, and whatever merge key
				// the event carries - never adds, replaces or re-notifies it. The
				// initial prompt already carries that event, so only the notification
				// state is recorded here: the event is never injected or opened a
				// second time.
				merge := mergeKey.String
				if batchID.Valid && batchID.String != "" {
					// A window notification summarizes the whole batch: no single event
					// may replace it, and a merge that already happened inside the window
					// is never retracted by this announcement.
					merge = ""
				}
				if _, err := insertNotificationTx(ctx, tx, sub.ID, eventID, appID.String, summaryJSON, receivedAt.Time, merge); err != nil {
					return sub, err
				}
			}
		} else if errTrigger != nil && !errors.Is(errTrigger, sql.ErrNoRows) {
			return sub, fmt.Errorf("failed to read trigger %s: %w", sub.TriggerID, errTrigger)
		}
	}

	var launchSettingsArg any
	if sub.LaunchSettings != nil {
		bytes, err := json.Marshal(sub.LaunchSettings)
		if err != nil {
			return sub, fmt.Errorf("failed to marshal launch settings: %w", err)
		}
		launchSettingsArg = string(bytes)
	}
	launchBoundInt := 0
	if sub.LaunchBound {
		launchBoundInt = 1
	}

	_, err = tx.ExecContext(ctx, `
		INSERT INTO subscribers (id, kind, title, harness, workspace, status, connected, created_at, owner_id, launch_settings_json, launch_bound, settings_json, trigger_id)
		VALUES (?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?, NULL, ?)
		ON CONFLICT(id) DO UPDATE SET
			connected = 1,
			title = CASE WHEN excluded.title != '' THEN excluded.title ELSE subscribers.title END,
			workspace = CASE WHEN excluded.workspace != '' THEN excluded.workspace ELSE subscribers.workspace END,
			owner_id = CASE WHEN excluded.owner_id IS NOT NULL AND excluded.owner_id != '' THEN excluded.owner_id ELSE subscribers.owner_id END,
			launch_settings_json = CASE WHEN excluded.launch_settings_json IS NOT NULL AND excluded.launch_settings_json != '' THEN excluded.launch_settings_json ELSE subscribers.launch_settings_json END,
			launch_bound = CASE WHEN excluded.launch_bound != 0 THEN 1 ELSE subscribers.launch_bound END
	`, sub.ID, sub.Kind, sub.Title, sub.Harness, sub.Workspace, sub.Status, sub.CreatedAt, sub.OwnerID, launchSettingsArg, launchBoundInt, sub.TriggerID)
	if err != nil {
		return sub, fmt.Errorf("failed to register session: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return sub, fmt.Errorf("failed to commit register session tx: %w", err)
	}

	if created {
		// A registration owns no endpoint yet: the plugin process attaches its
		// stream after this call, and only that attach may claim the session is
		// reachable. The fact states that explicitly instead of leaving an App to
		// infer reachability from the row's existence.
		s.publishSessionFact(model.SessionFactUpdate{
			Event: model.SessionEventRegistered,
			Fact: model.SessionFact{
				SessionID:      sub.ID,
				TriggerID:      sub.TriggerID,
				OwnerID:        sub.OwnerID,
				Title:          sub.Title,
				Harness:        sub.Harness,
				Workspace:      sub.Workspace,
				Status:         sub.Status,
				RegisteredAt:   sub.CreatedAt,
				EndpointOnline: false,
			},
		})
	}

	return sub, nil
}

// triggerLaunchLocked reads the launch configuration a trigger froze when it was
// recorded. A trigger that is unknown, or whose settings were never stored, yields
// no launch rather than an error: a registration is not made invalid by a stale
// trigger id, it simply has nothing to inherit from.
func (s *Service) triggerLaunchLocked(ctx context.Context, triggerID string) (*model.AgentSettings, error) {
	var settingsJSON string
	err := s.db.QueryRowContext(ctx, `SELECT settings_json FROM triggers WHERE id = ?`, triggerID).Scan(&settingsJSON)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to read trigger %s: %w", triggerID, err)
	}
	settings := model.AgentSettings{}
	if settingsJSON != "" && json.Unmarshal([]byte(settingsJSON), &settings) != nil {
		return nil, nil
	}
	return &settings, nil
}

// resolveSessionOwnerLocked establishes the stable owner of a session being
// registered. A managed launch derives it from the subscription that launched it,
// so the session belongs to the same identity as the subscription that created it;
// a caller-supplied owner that contradicts that, or that names an existing
// non-Agent row, is rejected instead of being silently preferred.
func (s *Service) resolveSessionOwnerLocked(ctx context.Context, sub model.Subscriber) (string, error) {
	ownerID := strings.TrimSpace(sub.OwnerID)
	if sub.TriggerID != "" {
		var triggerOwner string
		err := s.db.QueryRowContext(ctx, `SELECT agent_id FROM triggers WHERE id = ?`, sub.TriggerID).Scan(&triggerOwner)
		switch {
		case err == nil && triggerOwner != "":
			if ownerID != "" && ownerID != triggerOwner {
				return "", fmt.Errorf("%w: owner_id %s contradicts the launching subscription owner %s", ErrInvalid, ownerID, triggerOwner)
			}
			ownerID = triggerOwner
		case err != nil && !errors.Is(err, sql.ErrNoRows):
			return "", fmt.Errorf("failed to read trigger %s owner: %w", sub.TriggerID, err)
		}
	}
	if ownerID != "" {
		kind, err := s.subscriberKindLocked(ctx, ownerID)
		if err != nil {
			return "", err
		}
		if kind != "" && kind != "agent" {
			return "", fmt.Errorf("%w: owner_id %s is a %s, not a stable Agent identity", ErrInvalid, ownerID, kind)
		}
		return ownerID, nil
	}
	// The identity is derived from this session's launch context: the binding it
	// inherited when it has one, otherwise the harness and canonical workspace it
	// registered with.
	return stableOwnerID(launchHarness(&sub), launchWorkspace(&sub)), nil
}

// subscriberKindLocked reports the kind of a subscriber row, or an empty kind when
// the id is not registered at all.
func (s *Service) subscriberKindLocked(ctx context.Context, id string) (string, error) {
	var kind string
	err := s.db.QueryRowContext(ctx, `SELECT kind FROM subscribers WHERE id = ?`, id).Scan(&kind)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("failed to read subscriber %s: %w", id, err)
	}
	return kind, nil
}

// launchSettingsConflict reports whether an incoming launch binding contradicts the
// recorded one. A reconnect may restate or refine its binding, never replace it, and
// an omitted field is never an override.
func launchSettingsConflict(stored, incoming model.AgentSettings) error {
	// Runtime is compared like every other frozen launch field: a registration can
	// never silently re-point a session, and the subscriptions that inherit from it,
	// at a different execution target than the one that launched it.
	if stored.Runtime != "" && incoming.Runtime != "" && strings.TrimSpace(incoming.Runtime) != strings.TrimSpace(stored.Runtime) {
		return fmt.Errorf("%w: launch_settings.runtime %q conflicts with bound runtime %q", ErrInvalid, incoming.Runtime, stored.Runtime)
	}
	if stored.Harness != "" && incoming.Harness != "" && strings.TrimSpace(incoming.Harness) != strings.TrimSpace(stored.Harness) {
		return fmt.Errorf("%w: launch_settings.harness %q conflicts with bound harness %q", ErrInvalid, incoming.Harness, stored.Harness)
	}
	if stored.Workspace != "" && incoming.Workspace != "" && !workspacesEquivalent(incoming.Workspace, stored.Workspace) {
		return fmt.Errorf("%w: launch_settings.workspace %q conflicts with bound workspace %q", ErrInvalid, incoming.Workspace, stored.Workspace)
	}
	if len(stored.Args) > 0 && len(incoming.Args) > 0 && !sameStrings(stored.Args, incoming.Args) {
		return fmt.Errorf("%w: launch_settings.args conflict with the bound launch arguments", ErrInvalid)
	}
	return nil
}

func sameStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// EndSession marks a session ended and invalidates only the subscriptions it
// created: a new-session subscription belongs to a stable owner and keeps matching
// and launching after its creator is gone.
//
// A committed end publishes an ended fact to the installed App hooks, once: a
// repeated end is refused before any transaction and no fact is replayed. Only
// this explicit end - or an authoritative process-exit report that calls it -
// ends a session; a disconnect, an idle session or a hub restart never does.
func (s *Service) EndSession(ctx context.Context, id string) error {
	return s.EndSessionGeneration(ctx, id, "")
}

// EndSessionGeneration refuses a delayed finalization from a replaced transport.
// An empty generation is reserved for explicit management/process-exit callers.
func (s *Service) EndSessionGeneration(ctx context.Context, id, generation string) error {
	return s.EndSessionOwnership(ctx, id, generation, "")
}

func (s *Service) EndSessionOwnership(ctx context.Context, id, generation, claim string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}

	var kind, status, title, harness, workspace string
	var ownerID, triggerID sql.NullString
	var registeredAt time.Time
	var endpointSeenAt sql.NullTime
	err := s.db.QueryRowContext(ctx, `
		SELECT kind, status, owner_id, trigger_id, title, harness, workspace, created_at, endpoint_seen_at
		FROM subscribers WHERE id = ?
	`, id).Scan(&kind, &status, &ownerID, &triggerID, &title, &harness, &workspace, &registeredAt, &endpointSeenAt)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrSessionNotFound
		}
		return err
	}
	if kind != "session" {
		return fmt.Errorf("%w: subscriber %s is a %s, not a session", ErrInvalid, id, kind)
	}
	if status == "ended" {
		return ErrAlreadyEnded
	}
	if generation != "" || claim != "" {
		var current string
		if err := s.db.QueryRowContext(ctx, `SELECT endpoint_generation FROM subscribers WHERE id = ?`, id).Scan(&current); err != nil {
			return err
		}
		if claim != "" && (current != "" || generation != "") {
			var claimed string
			err := s.db.QueryRowContext(ctx, `SELECT generation FROM session_endpoint_claims WHERE session_id = ? AND claim = ?`, id, claim).Scan(&claimed)
			if errors.Is(err, sql.ErrNoRows) {
				return fmt.Errorf("%w: endpoint claim is unknown", ErrInvalid)
			}
			if err != nil {
				return err
			}
			if generation != "" && generation != claimed {
				return fmt.Errorf("%w: endpoint generation does not match its claim", ErrInvalid)
			}
			generation = claimed
		}
		if current != generation {
			return fmt.Errorf("%w: endpoint generation is not current", ErrInvalid)
		}
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to begin end session tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	// The end owns the endpoint fact: the stream is marked offline in the same
	// transaction that ends the session, so a crash cannot leave a session ended
	// with a live-looking endpoint. The last time the stream was seen is kept.
	endedAt := s.currentUTC()
	_, err = tx.ExecContext(ctx, `UPDATE subscribers SET status = 'ended', connected = 0, ended_at = ?, endpoint_online = 0 WHERE id = ?`, endedAt, id)
	if err != nil {
		return fmt.Errorf("failed to end session: %w", err)
	}

	// Ending the session stops its in-session windows with it: the plan is gone,
	// so nothing it collected may still wake a session that no longer exists.
	if _, err := tx.ExecContext(ctx, `
		UPDATE delivery_batches
		SET state = ?, blocked_reason = ?, updated_at = ?
		WHERE state IN (?, ?, ?)
		  AND subscription_id IN (SELECT id FROM subscriptions WHERE mode = ? AND owner_id = ?)
	`, model.DeliveryBatchBlocked, deliveryEndedReason, time.Now().UTC(),
		model.DeliveryBatchCollecting, model.DeliveryBatchDue, model.DeliveryBatchDispatching,
		model.SubscriptionModeInSession, id); err != nil {
		return fmt.Errorf("failed to block delivery windows on session end: %w", err)
	}
	// The deadline one-shots of the subscriptions this session owns are cancelled
	// before the rows disappear, so an ended session leaves nothing armed behind.
	rows, err := tx.QueryContext(ctx, `
		SELECT deadline_schedule_id FROM subscriptions
		WHERE mode = ? AND owner_id = ? AND deadline_schedule_id IS NOT NULL
	`, model.SubscriptionModeInSession, id)
	if err != nil {
		return fmt.Errorf("failed to read subscriptions on session end: %w", err)
	}
	armed := []string{}
	for rows.Next() {
		var scheduleID string
		if err := rows.Scan(&scheduleID); err != nil {
			rows.Close()
			return fmt.Errorf("failed to scan subscription on session end: %w", err)
		}
		armed = append(armed, scheduleID)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return fmt.Errorf("subscription rows error on session end: %w", err)
	}
	rows.Close()

	if _, err := tx.ExecContext(ctx, `UPDATE subscriptions SET status = ?, terminated_at = ? WHERE mode = ? AND owner_id = ? AND session_scoped = 1 AND status = ?`, model.SubscriptionStatusCancelled, storedTimestamp(endedAt), model.SubscriptionModeInSession, id, model.SubscriptionStatusActive); err != nil {
		return fmt.Errorf("terminate worker scopes: %w", err)
	}
	_, err = tx.ExecContext(ctx, `
		DELETE FROM subscription_revisions
		WHERE subscription_id IN (SELECT id FROM subscriptions WHERE mode = ? AND owner_id = ? AND session_scoped = 0)
	`, model.SubscriptionModeInSession, id)
	if err != nil {
		return fmt.Errorf("failed to remove subscriptions on session end: %w", err)
	}
	_, err = tx.ExecContext(ctx, `DELETE FROM subscriptions WHERE mode = ? AND owner_id = ? AND session_scoped = 0`, model.SubscriptionModeInSession, id)
	if err != nil {
		return fmt.Errorf("failed to remove subscriptions on session end: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit end session tx: %w", err)
	}
	for _, scheduleID := range armed {
		// A leftover one-shot can only fire against a removed record and is a
		// no-op, so its cancellation failure never turns the ended session into an
		// error.
		_ = s.cancelScheduleLocked(withCoreScope(ctx, subscriptionDeadlineScheduleOwner), scheduleID)
	}

	// The endpoint stream of the ended session is closed here, after its own row
	// is durable: the handler it releases sees done, stops writing, and its later
	// detach is a no-op - the end already owns the fact. An offline fact is never
	// published for an ended session, and no endpoint is ever replayed into one.
	if ownerID.Valid && strings.TrimSpace(ownerID.String) != "" {
		s.drainEndpointToHoldLocked(ctx, id, strings.TrimSpace(ownerID.String), "session_ended")
	}
	s.releaseEndpoint(id)
	_ = s.reconcileTemporaryGroupsForSessionLocked(ctx, id, endedAt)

	// The end is durable before any App hears about it, and a hook can neither
	// undo nor delay it.
	s.publishSessionFact(model.SessionFactUpdate{
		Event: model.SessionEventEnded,
		Fact: model.SessionFact{
			SessionID:      id,
			TriggerID:      triggerID.String,
			OwnerID:        ownerID.String,
			Title:          title,
			Harness:        harness,
			Workspace:      workspace,
			Status:         "ended",
			RegisteredAt:   registeredAt,
			EndedAt:        &endedAt,
			EndpointOnline: false,
			EndpointSeenAt: nullTimePtr(endpointSeenAt),
		},
	})
	return nil
}

// AttachEndpoint attaches one notification endpoint to an active session and
// returns its read side. A session owns at most one endpoint: a second attach
// replaces the first, closes it, and the replaced handler exits. The attach is a
// persisted observation - the row now says this process holds the stream - and
// its endpoint_online fact is published only after that observation commits.
// Online is never inferred from traffic, and attaching replays nothing.
func (s *Service) AttachEndpoint(ctx context.Context, sessionID string) (*EndpointStream, error) {
	return s.AttachEndpointGeneration(ctx, sessionID, "")
}

// AttachEndpointGeneration reconnects only the transport which still owns the
// last generation. An initial attach intentionally replaces the old transport.
func (s *Service) AttachEndpointGeneration(ctx context.Context, sessionID, previous string) (*EndpointStream, error) {
	return s.AttachEndpointOwnership(ctx, sessionID, previous, "")
}

func (s *Service) AttachEndpointOwnership(ctx context.Context, sessionID, previous, claim string) (*EndpointStream, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}

	var kind, status, current string
	err := s.db.QueryRowContext(ctx, `SELECT kind, status, endpoint_generation FROM subscribers WHERE id = ?`, sessionID).Scan(&kind, &status, &current)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return nil, ErrSessionNotFound
	case err != nil:
		return nil, fmt.Errorf("failed to read session %s: %w", sessionID, err)
	}
	if kind != "session" {
		return nil, fmt.Errorf("%w: subscriber %s is a %s, not a session", ErrInvalid, sessionID, kind)
	}
	// An ended session has no live process to reach: attaching is refused rather
	// than reopening a session that was explicitly ended.
	if status == "ended" {
		return nil, ErrAlreadyEnded
	}
	if previous != "" && current != previous {
		return nil, fmt.Errorf("%w: endpoint generation is not current", ErrInvalid)
	}
	if len(claim) > 128 {
		return nil, fmt.Errorf("%w: endpoint claim is too long", ErrInvalid)
	}

	// Commit the observation before touching the live registry: the only
	// fallible operations happen while the previous endpoint is still the live
	// one, so a cancellation can never leave a replaced stream gone while the
	// row still claims it is reachable.
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	generation := previous
	if claim != "" {
		err := tx.QueryRowContext(ctx, `SELECT generation FROM session_endpoint_claims WHERE session_id = ? AND claim = ?`, sessionID, claim).Scan(&generation)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			if previous != "" {
				return nil, fmt.Errorf("%w: endpoint claim is unknown", ErrInvalid)
			}
			generation = generateID("ep")
			if _, err := tx.ExecContext(ctx, `INSERT INTO session_endpoint_claims (session_id, claim, generation) VALUES (?, ?, ?)`, sessionID, claim, generation); err != nil {
				return nil, err
			}
		case err != nil:
			return nil, err
		case current != generation:
			return nil, fmt.Errorf("%w: endpoint generation is not current", ErrInvalid)
		}
	} else if generation == "" {
		generation = generateID("ep")
	}
	seenAt := s.now().UTC()
	expiresAt := seenAt.Add(endpointLeaseDuration)
	if _, err := tx.ExecContext(ctx, `
		UPDATE subscribers
		SET endpoint_online = 1, endpoint_seen_at = ?, endpoint_generation = ?, endpoint_challenge = '',
		    endpoint_challenge_at = NULL, endpoint_lease_expires_at = ?, last_heartbeat_at = ?
		WHERE id = ?
	`, seenAt, generation, expiresAt, seenAt, sessionID); err != nil {
		return nil, fmt.Errorf("failed to record the endpoint attach of %s: %w", sessionID, err)
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("failed to commit the endpoint attach of %s: %w", sessionID, err)
	}
	fact, err := s.sessionFactLocked(ctx, sessionID)
	if err != nil {
		s.clearEndpointObservation(sessionID)
		return nil, err
	}
	ep := newSessionEndpoint(generation)
	if !s.addEndpoint(sessionID, ep) {
		s.clearEndpointObservation(sessionID)
		return nil, ErrClosed
	}
	s.publishSessionFact(model.SessionFactUpdate{Event: model.SessionEventEndpointOnline, Fact: fact})
	if strings.TrimSpace(fact.OwnerID) != "" {
		_, _ = s.drainOwnerMailHoldsLocked(ctx, sessionID, true)
	}
	return &EndpointStream{
		SessionID:  sessionID,
		Generation: ep.generation,
		Frames:     ep.frames,
		Done:       ep.done,
		endpoint:   ep,
	}, nil
}

// DetachEndpoint detaches exactly the endpoint generation it is given and
// publishes the offline fact when that generation was still the live one. A
// detach of a stream that was already replaced, ended or shut down is a no-op:
// the transition that removed it already owns the fact, an ended session never
// receives an offline fact, and a reconnect never replays what it missed.
func (s *Service) DetachEndpoint(ctx context.Context, stream *EndpointStream) error {
	if stream == nil || stream.endpoint == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		// Close already ended every stream; nothing is left to record.
		return nil
	}
	if !s.endpointIsCurrent(stream.SessionID, stream.endpoint) {
		// A replacement already owns the live stream and published its own
		// online observation; the departed handler must not write offline over it.
		return nil
	}
	var status string
	var ownerID sql.NullString
	err := s.db.QueryRowContext(ctx, `SELECT status, owner_id FROM subscribers WHERE id = ?`, stream.SessionID).Scan(&status, &ownerID)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		s.removeEndpoint(stream.SessionID, stream.endpoint)
		return nil
	case err != nil:
		return fmt.Errorf("failed to read session %s: %w", stream.SessionID, err)
	}
	if ownerID.Valid && strings.TrimSpace(ownerID.String) != "" {
		s.drainStreamToHoldLocked(ctx, stream, strings.TrimSpace(ownerID.String), "endpoint_detached")
	}
	if status == "ended" {
		s.removeEndpoint(stream.SessionID, stream.endpoint)
		return nil
	}
	seenAt := time.Now().UTC()
	if _, err := s.db.ExecContext(ctx, `
		UPDATE subscribers SET endpoint_online = 0, endpoint_seen_at = ? WHERE id = ?
	`, seenAt, stream.SessionID); err != nil {
		// The stream stays attached so the persisted observation and the live
		// connection cannot disagree; the handler will detach again on close.
		return fmt.Errorf("failed to record the endpoint detach of %s: %w", stream.SessionID, err)
	}
	s.removeEndpoint(stream.SessionID, stream.endpoint)
	_ = s.reconcileTemporaryGroupsForSessionLocked(ctx, stream.SessionID, seenAt)
	fact, err := s.sessionFactLocked(ctx, stream.SessionID)
	if err != nil {
		return err
	}
	s.publishSessionFact(model.SessionFactUpdate{Event: model.SessionEventEndpointOffline, Fact: fact})
	return nil
}

func (s *Service) PutAgent(ctx context.Context, sub model.Subscriber, settings model.AgentSettings) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}

	if sub.ID == "" {
		sub.ID = generateID("agent")
	} else {
		validatedID, err := model.ValidateAgentSlug(sub.ID)
		if err != nil {
			return fmt.Errorf("%w: %v", ErrInvalid, err)
		}
		sub.ID = validatedID
	}
	sub.Kind = "agent"
	if sub.CreatedAt.IsZero() {
		sub.CreatedAt = time.Now().UTC()
	}
	sub.Settings = &settings

	settingsBytes, err := json.Marshal(settings)
	if err != nil {
		return fmt.Errorf("failed to marshal agent settings: %w", err)
	}

	_, err = s.db.ExecContext(ctx, `
		INSERT INTO subscribers (id, kind, title, harness, workspace, status, connected, created_at, settings_json, trigger_id)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, '')
		ON CONFLICT(id) DO UPDATE SET
			title = excluded.title,
			harness = excluded.harness,
			workspace = excluded.workspace,
			settings_json = excluded.settings_json
	`, sub.ID, sub.Kind, sub.Title, settings.Harness, settings.Workspace, "active", 1, sub.CreatedAt, string(settingsBytes))

	if err != nil {
		return fmt.Errorf("failed to put agent: %w", err)
	}
	return nil
}

// RecordSessionHeartbeat records a fresh liveness heartbeat from a session's
// plugin or endpoint watcher.
func (s *Service) RecordSessionHeartbeat(ctx context.Context, sessionID string) (time.Time, error) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return time.Time{}, fmt.Errorf("%w: session id is required", ErrInvalid)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return time.Time{}, ErrClosed
	}
	var kind, status, harness string
	err := s.db.QueryRowContext(ctx, `SELECT kind, status, harness FROM subscribers WHERE id = ?`, sessionID).Scan(&kind, &status, &harness)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return time.Time{}, ErrSessionNotFound
	case err != nil:
		return time.Time{}, fmt.Errorf("failed to read session %s: %w", sessionID, err)
	}
	if kind != "session" {
		return time.Time{}, fmt.Errorf("%w: subscriber %s is a %s, not a session", ErrInvalid, sessionID, kind)
	}
	if status == "ended" {
		return time.Time{}, ErrAlreadyEnded
	}
	if harness == "agy" {
		return time.Time{}, fmt.Errorf("%w: standalone session heartbeat unavailable for agy", ErrNotFound)
	}
	now := s.now().UTC()
	if _, err := s.db.ExecContext(ctx, `UPDATE subscribers SET last_heartbeat_at = ? WHERE id = ? AND kind = 'session'`, now, sessionID); err != nil {
		return time.Time{}, fmt.Errorf("failed to record session heartbeat: %w", err)
	}
	return now, nil
}

const subscriberColumns = `id, kind, title, harness, workspace, status, connected, created_at, owner_id, launch_settings_json, launch_bound, settings_json, trigger_id`

// subscriberRowScanner is satisfied by *sql.Row and *sql.Rows, so the single-row and
// list reads share one decoder.
type subscriberRowScanner interface {
	Scan(dest ...any) error
}

func scanSubscriber(row subscriberRowScanner) (model.Subscriber, error) {
	var sub model.Subscriber
	var connectedInt, launchBoundInt int
	var ownerID, launchSettingsJSON, settingsJSON, triggerID sql.NullString
	if err := row.Scan(&sub.ID, &sub.Kind, &sub.Title, &sub.Harness, &sub.Workspace, &sub.Status, &connectedInt,
		&sub.CreatedAt, &ownerID, &launchSettingsJSON, &launchBoundInt, &settingsJSON, &triggerID); err != nil {
		return sub, err
	}
	sub.Connected = connectedInt != 0
	sub.LaunchBound = launchBoundInt != 0
	if ownerID.Valid {
		sub.OwnerID = ownerID.String
	}
	if triggerID.Valid {
		sub.TriggerID = triggerID.String
	}
	if launchSettingsJSON.Valid && launchSettingsJSON.String != "" {
		var settings model.AgentSettings
		if json.Unmarshal([]byte(launchSettingsJSON.String), &settings) == nil {
			sub.LaunchSettings = &settings
		}
	}
	if settingsJSON.Valid && settingsJSON.String != "" {
		var settings model.AgentSettings
		if json.Unmarshal([]byte(settingsJSON.String), &settings) == nil {
			sub.Settings = &settings
		}
	}
	return sub, nil
}

func (s *Service) subscriberLocked(ctx context.Context, id string) (model.Subscriber, error) {
	if s.db == nil {
		return model.Subscriber{}, fmt.Errorf("%w: subscriber %s database unavailable", ErrNotFound, id)
	}
	sub, err := scanSubscriber(s.db.QueryRowContext(ctx, `SELECT `+subscriberColumns+` FROM subscribers WHERE id = ?`, id))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return model.Subscriber{}, fmt.Errorf("%w: subscriber %s", ErrNotFound, id)
		}
		return model.Subscriber{}, fmt.Errorf("failed to read subscriber %s: %w", id, err)
	}
	return sub, nil
}

// Subscriber returns one subscriber row.
func (s *Service) Subscriber(ctx context.Context, id string) (model.Subscriber, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return model.Subscriber{}, ErrClosed
	}
	return s.subscriberLocked(ctx, id)
}

func (s *Service) Subscribers(ctx context.Context) ([]model.Subscriber, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}

	rows, err := s.db.QueryContext(ctx, `SELECT `+subscriberColumns+` FROM subscribers ORDER BY created_at ASC`)
	if err != nil {
		return nil, fmt.Errorf("failed to query subscribers: %w", err)
	}
	defer rows.Close()

	result := []model.Subscriber{}
	for rows.Next() {
		sub, err := scanSubscriber(rows)
		if err != nil {
			return nil, fmt.Errorf("failed to scan subscriber: %w", err)
		}
		result = append(result, sub)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("subscribers rows error: %w", err)
	}
	return result, nil
}
