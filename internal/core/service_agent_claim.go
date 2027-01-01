package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

func validAgentClaimName(raw string) (string, error) {
	name := strings.TrimSpace(raw)
	if name == "" || len(name) > 128 {
		return "", fmt.Errorf("%w: agent name must be 1..128 characters", ErrInvalid)
	}
	if strings.HasPrefix(name, "superseded:") {
		return "", fmt.Errorf("%w: agent name cannot use reserved prefix", ErrInvalid)
	}
	for _, r := range name {
		if r <= 0x20 || r == 0x7f {
			return "", fmt.Errorf("%w: agent name cannot contain whitespace or control characters", ErrInvalid)
		}
	}
	return name, nil
}

// AttachSessionAgentOptions configures optional takeover behavior for
// AttachSessionAgent.
type AttachSessionAgentOptions struct {
	// MigrateSubscriptions controls whether active in-session subscriptions of
	// replaced sessions are migrated to the claiming session (default true) or
	// cancelled (when explicitly false).
	MigrateSubscriptions *bool
}

type subMigrationKey struct {
	appID      string
	resourceID string
	channel    string
	filters    string
	behaviors  string
	notify     int
}

func canonicalConditionsJSON(raw string) string {
	raw = strings.TrimSpace(raw)
	if emptyJSONList(raw) {
		return "[]"
	}
	var conds []model.Condition
	if err := json.Unmarshal([]byte(raw), &conds); err != nil {
		return raw
	}
	if len(conds) == 0 {
		return "[]"
	}
	sort.Slice(conds, func(i, j int) bool {
		if conds[i].Path != conds[j].Path {
			return conds[i].Path < conds[j].Path
		}
		if conds[i].Op != conds[j].Op {
			return conds[i].Op < conds[j].Op
		}
		return string(conds[i].Value) < string(conds[j].Value)
	})
	b, err := json.Marshal(conds)
	if err != nil {
		return raw
	}
	return string(b)
}

func canonicalBehaviorsJSON(raw string) string {
	raw = strings.TrimSpace(raw)
	if emptyJSONList(raw) {
		return "[]"
	}
	var behavs []string
	if err := json.Unmarshal([]byte(raw), &behavs); err != nil {
		return raw
	}
	if len(behavs) == 0 {
		return "[]"
	}
	sort.Strings(behavs)
	b, err := json.Marshal(behavs)
	if err != nil {
		return raw
	}
	return string(b)
}

// AttachSessionAgent claims a stable agent name for a live session. Anyone can
// claim an unoccupied name (which auto-creates the agent subscriber if needed).
// An agy holder can be replaced immediately. Other holders must have been
// silent for longer than agentTakeoverTTL (default 2 minutes). By default, a
// takeover migrates the old holder's active in-session subscriptions to the
// claiming session (cancelling duplicates) and closes the old endpoint. Pass
// MigrateSubscriptions = false to cancel the old holder's in-session
// subscriptions instead.
func (s *Service) AttachSessionAgent(ctx context.Context, sessionID, rawName string, opts ...AttachSessionAgentOptions) (model.SessionAgentAttachment, error) {
	migrateSubscriptions := true
	if len(opts) > 0 && opts[0].MigrateSubscriptions != nil {
		migrateSubscriptions = *opts[0].MigrateSubscriptions
	}
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return model.SessionAgentAttachment{}, fmt.Errorf("%w: session id is required", ErrInvalid)
	}
	name, err := validAgentClaimName(rawName)
	if err != nil {
		return model.SessionAgentAttachment{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return model.SessionAgentAttachment{}, ErrClosed
	}

	var kind, status string
	var currentOwner sql.NullString
	var currentHB sql.NullTime
	err = s.db.QueryRowContext(ctx, `
		SELECT kind, status, owner_id, last_heartbeat_at FROM subscribers WHERE id = ?
	`, sessionID).Scan(&kind, &status, &currentOwner, &currentHB)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return model.SessionAgentAttachment{}, ErrSessionNotFound
	case err != nil:
		return model.SessionAgentAttachment{}, fmt.Errorf("failed to read session %s: %w", sessionID, err)
	}
	if kind != "session" {
		return model.SessionAgentAttachment{}, fmt.Errorf("%w: subscriber %s is a %s, not a session", ErrInvalid, sessionID, kind)
	}
	if status == "ended" {
		return model.SessionAgentAttachment{}, ErrAlreadyEnded
	}

	var agentKind string
	agentExists := false
	err = s.db.QueryRowContext(ctx, `SELECT kind FROM subscribers WHERE id = ?`, name).Scan(&agentKind)
	switch {
	case err == nil:
		if agentKind != "agent" {
			return model.SessionAgentAttachment{}, fmt.Errorf("%w: %q is already registered as %s, not an agent name", ErrInvalid, name, agentKind)
		}
		agentExists = true
	case errors.Is(err, sql.ErrNoRows):
		agentExists = false
	default:
		return model.SessionAgentAttachment{}, fmt.Errorf("failed to inspect agent %q: %w", name, err)
	}

	now := s.now().UTC()
	ttl := s.agentTakeoverTTL
	if ttl <= 0 {
		ttl = AgentTakeoverStaleHeartbeat
	}

	var holdersToReplace []string

	rows, err := s.db.QueryContext(ctx, `
		SELECT id, harness, last_heartbeat_at, endpoint_challenge_at, endpoint_seen_at, created_at
		FROM subscribers
		WHERE kind = 'session' AND owner_id = ? AND id != ? AND status != 'ended'
	`, name, sessionID)
	if err != nil {
		return model.SessionAgentAttachment{}, fmt.Errorf("failed to inspect existing holders of %q: %w", name, err)
	}
	for rows.Next() {
		var holderID, harness string
		var hbAt, chalAt, seenAt sql.NullTime
		var createdAt time.Time
		if scanErr := rows.Scan(&holderID, &harness, &hbAt, &chalAt, &seenAt, &createdAt); scanErr != nil {
			_ = rows.Close()
			return model.SessionAgentAttachment{}, fmt.Errorf("failed to scan holder %q: %w", name, scanErr)
		}
		effectiveHB := createdAt.UTC()
		if seenAt.Valid {
			effectiveHB = seenAt.Time.UTC()
		}
		if chalAt.Valid {
			effectiveHB = chalAt.Time.UTC()
		}
		if hbAt.Valid {
			effectiveHB = hbAt.Time.UTC()
		}
		elapsed := now.Sub(effectiveHB)
		if harness != "agy" && elapsed <= ttl {
			_ = rows.Close()
			remainingSec := int((ttl - elapsed + time.Second - 1) / time.Second)
			if remainingSec < 1 {
				remainingSec = 1
			}
			return model.SessionAgentAttachment{}, fmt.Errorf(
				"%w: agent %q is held by active session %s (last heartbeat %s ago; takeover allowed after %ds)",
				ErrConflict, name, holderID, elapsed.Truncate(time.Second), remainingSec,
			)
		}
		holdersToReplace = append(holdersToReplace, holderID)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return model.SessionAgentAttachment{}, fmt.Errorf("failed to iterate holders of %q: %w", name, err)
	}
	_ = rows.Close()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.SessionAgentAttachment{}, fmt.Errorf("failed to begin agent claim tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if !agentExists {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO subscribers (id, kind, title, harness, workspace, status, connected, created_at, settings_json, trigger_id)
			VALUES (?, 'agent', ?, '', '', 'active', 1, ?, '{}', '')
		`, name, name, now); err != nil {
			return model.SessionAgentAttachment{}, fmt.Errorf("failed to create agent %q: %w", name, err)
		}
	}

	if !currentOwner.Valid || currentOwner.String != name || !currentHB.Valid {
		if _, err := tx.ExecContext(ctx, `
			UPDATE subscribers
			SET owner_id = ?, last_heartbeat_at = COALESCE(last_heartbeat_at, ?)
			WHERE id = ? AND kind = 'session'
		`, name, now, sessionID); err != nil {
			return model.SessionAgentAttachment{}, fmt.Errorf("failed to update session owner: %w", err)
		}
	}

	takenOver := make([]string, 0, len(holdersToReplace))
	cancelledTotal := 0
	var migrated []model.SubscriptionSummary

	var existingKeys map[subMigrationKey]bool
	if migrateSubscriptions && len(holdersToReplace) > 0 {
		existingKeys = make(map[subMigrationKey]bool)
		existingRows, err := tx.QueryContext(ctx, `
			SELECT app_id, resource_id, channel, filters_json, behaviors_json, notify
			FROM subscriptions
			WHERE mode = 'in-session' AND status = 'active' AND enabled = 1 AND session_scoped = 0 AND owner_id = ?
		`, sessionID)
		if err != nil {
			return model.SessionAgentAttachment{}, fmt.Errorf("failed to inspect existing subscriptions for session %s: %w", sessionID, err)
		}
		for existingRows.Next() {
			var appID, resourceID, filtersJSON string
			var channel, behaviorsJSON sql.NullString
			var notify int
			if scanErr := existingRows.Scan(&appID, &resourceID, &channel, &filtersJSON, &behaviorsJSON, &notify); scanErr != nil {
				_ = existingRows.Close()
				return model.SessionAgentAttachment{}, fmt.Errorf("failed to scan existing subscription for session %s: %w", sessionID, scanErr)
			}
			key := subMigrationKey{
				appID:      appID,
				resourceID: resourceID,
				channel:    channel.String,
				filters:    canonicalConditionsJSON(filtersJSON),
				behaviors:  canonicalBehaviorsJSON(behaviorsJSON.String),
				notify:     notify,
			}
			existingKeys[key] = true
		}
		if err := existingRows.Err(); err != nil {
			_ = existingRows.Close()
			return model.SessionAgentAttachment{}, fmt.Errorf("failed to iterate existing subscriptions for session %s: %w", sessionID, err)
		}
		_ = existingRows.Close()
	}

	type oldSubRow struct {
		id            string
		mode          string
		appID         string
		channel       sql.NullString
		filtersJSON   string
		notify        int
		behaviorsJSON sql.NullString
		instruction   string
		enabled       int
		once          int
		deadline      sql.NullString
		setupJSON     sql.NullString
		budgetJSON    sql.NullString
		deliveryJSON  sql.NullString
		revision      int
		resourceID    string
		sessionScoped bool
	}

	for _, oldID := range holdersToReplace {
		if !migrateSubscriptions {
			res, err := tx.ExecContext(ctx, `
				UPDATE subscriptions
				SET enabled = 0, status = 'cancelled', terminated_at = ?
				WHERE mode = 'in-session' AND status = 'active' AND (owner_id = ? OR created_by_session_id = ?)
			`, now, oldID, oldID)
			if err != nil {
				return model.SessionAgentAttachment{}, fmt.Errorf("failed to cancel subscriptions for replaced session %s: %w", oldID, err)
			}
			if affected, affErr := res.RowsAffected(); affErr == nil {
				cancelledTotal += int(affected)
			}
		} else {
			subRows, err := tx.QueryContext(ctx, `
				SELECT id, mode, app_id, channel, filters_json, notify, behaviors_json, instruction, enabled, once, deadline, setup_json, budget_json, delivery_json, revision, resource_id, session_scoped
				FROM subscriptions
				WHERE mode = 'in-session' AND status = 'active' AND (owner_id = ? OR created_by_session_id = ?)
				ORDER BY created_at ASC, id ASC
			`, oldID, oldID)
			if err != nil {
				return model.SessionAgentAttachment{}, fmt.Errorf("failed to query subscriptions for replaced session %s: %w", oldID, err)
			}
			var oldSubs []oldSubRow
			for subRows.Next() {
				var row oldSubRow
				if scanErr := subRows.Scan(
					&row.id, &row.mode, &row.appID, &row.channel, &row.filtersJSON,
					&row.notify, &row.behaviorsJSON, &row.instruction, &row.enabled,
					&row.once, &row.deadline, &row.setupJSON, &row.budgetJSON,
					&row.deliveryJSON, &row.revision, &row.resourceID, &row.sessionScoped,
				); scanErr != nil {
					_ = subRows.Close()
					return model.SessionAgentAttachment{}, fmt.Errorf("failed to scan subscription for replaced session %s: %w", oldID, scanErr)
				}
				oldSubs = append(oldSubs, row)
			}
			if err := subRows.Err(); err != nil {
				_ = subRows.Close()
				return model.SessionAgentAttachment{}, fmt.Errorf("failed to iterate subscriptions for replaced session %s: %w", oldID, err)
			}
			_ = subRows.Close()

			for _, row := range oldSubs {
				dupKey := subMigrationKey{
					appID:      row.appID,
					resourceID: row.resourceID,
					channel:    row.channel.String,
					filters:    canonicalConditionsJSON(row.filtersJSON),
					behaviors:  canonicalBehaviorsJSON(row.behaviorsJSON.String),
					notify:     row.notify,
				}
				// FAC-428 invariant: session_scoped subscriptions (e.g. private worker threads)
				// belong exclusively to the original session and must never be migrated.
				if row.sessionScoped || row.enabled == 0 || existingKeys[dupKey] {
					res, err := tx.ExecContext(ctx, `
						UPDATE subscriptions
						SET enabled = 0, status = 'cancelled', terminated_at = ?
						WHERE id = ?
					`, now, row.id)
					if err != nil {
						return model.SessionAgentAttachment{}, fmt.Errorf("failed to cancel subscription %s for replaced session %s: %w", row.id, oldID, err)
					}
					if affected, affErr := res.RowsAffected(); affErr == nil {
						cancelledTotal += int(affected)
					}
					continue
				}

				newRev := row.revision + 1
				if _, err := tx.ExecContext(ctx, `
					UPDATE subscriptions
					SET owner_id = ?, created_by_session_id = ?, revision = ?, enabled_at = ?
					WHERE id = ?
				`, sessionID, sessionID, newRev, now, row.id); err != nil {
					return model.SessionAgentAttachment{}, fmt.Errorf("failed to migrate subscription %s to session %s: %w", row.id, sessionID, err)
				}
				if _, err := tx.ExecContext(ctx, `
					INSERT INTO subscription_revisions (
						subscription_id, revision, owner_id, app_id, channel, filters_json, notify,
						behaviors_json, instruction, enabled, once, deadline, setup_json, budget_json,
						delivery_json, effective_at, resource_id, session_scoped
					) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
				`, row.id, newRev, sessionID, row.appID, row.channel, row.filtersJSON, row.notify,
					row.behaviorsJSON, row.instruction, row.enabled, row.once, row.deadline, row.setupJSON,
					row.budgetJSON, row.deliveryJSON, now, row.resourceID, row.sessionScoped); err != nil {
					return model.SessionAgentAttachment{}, fmt.Errorf("failed to record migrated subscription revision %s: %w", row.id, err)
				}
				existingKeys[dupKey] = true

				var filters []model.Condition
				if row.filtersJSON != "" {
					_ = json.Unmarshal([]byte(row.filtersJSON), &filters)
				}
				var behaviors []string
				if row.behaviorsJSON.Valid && row.behaviorsJSON.String != "" {
					_ = json.Unmarshal([]byte(row.behaviorsJSON.String), &behaviors)
				}
				migrated = append(migrated, model.SubscriptionSummary{
					ID:         row.id,
					AppID:      row.appID,
					ResourceID: row.resourceID,
					Channel:    row.channel.String,
					Mode:       row.mode,
					Filters:    filters,
					Behaviors:  behaviors,
				})
			}
		}

		if _, err := tx.ExecContext(ctx, `
			UPDATE subscribers
			SET owner_id = ?, endpoint_online = 0, endpoint_generation = '', endpoint_challenge = '', endpoint_challenge_at = NULL, endpoint_lease_expires_at = NULL
			WHERE id = ? AND kind = 'session'
		`, "superseded:"+oldID, oldID); err != nil {
			return model.SessionAgentAttachment{}, fmt.Errorf("failed to supersede session %s: %w", oldID, err)
		}
		takenOver = append(takenOver, oldID)
	}

	if err := tx.Commit(); err != nil {
		return model.SessionAgentAttachment{}, fmt.Errorf("failed to commit agent claim tx: %w", err)
	}

	if len(takenOver) > 0 {
		s.endpointsMu.Lock()
		for _, oldID := range takenOver {
			if ep := s.endpoints[oldID]; ep != nil {
				delete(s.endpoints, oldID)
				ep.close()
			}
		}
		s.endpointsMu.Unlock()
	}

	if fact, factErr := s.sessionFactLocked(ctx, sessionID); factErr == nil {
		s.publishSessionFact(model.SessionFactUpdate{Event: model.SessionEventRegistered, Fact: fact})
	}

	// If the claiming session already has a live endpoint attached, drain any
	// holds waiting on the newly claimed owner immediately.
	s.endpointsMu.Lock()
	hasEndpoint := s.endpoints[sessionID] != nil
	s.endpointsMu.Unlock()
	if hasEndpoint {
		_, _ = s.drainOwnerMailHoldsLocked(ctx, sessionID, true)
	}

	return model.SessionAgentAttachment{
		ID:                     sessionID,
		OwnerID:                name,
		Name:                   name,
		TakenOverSessions:      takenOver,
		CancelledSubscriptions: cancelledTotal,
		MigratedSubscriptions:  migrated,
	}, nil
}
