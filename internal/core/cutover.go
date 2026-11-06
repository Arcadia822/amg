package core

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

const inboxDefaultCutoverVersion = "inbox.default_routes.v1"

// CutoverInboxDefaultRoutes retires the implicit session.<id>/agent.<owner>
// Inbox addresses in one SQL transaction: it snapshots read-only history grants,
// disables existing default-address routing rules as new revisions and records
// the cutover version. Reads never create a subscription, badge or notification,
// and publishing to the retired addresses is refused by the Inbox authorizer.
func (s *Service) CutoverInboxDefaultRoutes(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	var one int
	err := s.db.QueryRowContext(ctx, `SELECT 1 FROM core_migrations WHERE version = ?`, inboxDefaultCutoverVersion).Scan(&one)
	if err == nil {
		return nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("failed to read Inbox cutover state: %w", err)
	}
	now := time.Now().UTC()
	cutoff := s.retentionCutoff()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to begin Inbox cutover tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	// Active own default-address rules: the session keeps the retained history it
	// could read before the cutover.
	rows, err := tx.QueryContext(ctx, `
		SELECT owner_id, channel FROM subscriptions
		WHERE app_id = 'inbox' AND mode = 'in-session' AND status = 'active'
		  AND channel IS NOT NULL AND (channel LIKE 'session.%' OR channel LIKE 'agent.%')
	`)
	if err != nil {
		return fmt.Errorf("failed to snapshot default Inbox rules: %w", err)
	}
	type grant struct{ owner, channel string }
	var grants []grant
	for rows.Next() {
		var g grant
		if err := rows.Scan(&g.owner, &g.channel); err != nil {
			rows.Close()
			return fmt.Errorf("failed to read default Inbox rule: %w", err)
		}
		grants = append(grants, g)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return fmt.Errorf("default Inbox rule rows error: %w", err)
	}
	rows.Close()

	// Every retained agent.<owner> Event keeps a read grant for its owner.
	eventRows, err := tx.QueryContext(ctx, `
		SELECT DISTINCT channel FROM events
		WHERE app_id = 'inbox' AND channel LIKE 'agent.%' AND received_at >= ?
	`, cutoff)
	if err != nil {
		return fmt.Errorf("failed to snapshot retained agent Inbox history: %w", err)
	}
	for eventRows.Next() {
		var channel string
		if err := eventRows.Scan(&channel); err != nil {
			eventRows.Close()
			return fmt.Errorf("failed to read retained agent Inbox channel: %w", err)
		}
		owner := strings.TrimPrefix(channel, "agent.")
		if owner != "" {
			grants = append(grants, grant{owner: owner, channel: channel})
		}
	}
	if err := eventRows.Err(); err != nil {
		eventRows.Close()
		return fmt.Errorf("retained agent Inbox rows error: %w", err)
	}
	eventRows.Close()

	for _, g := range grants {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO legacy_inbox_read_grants (owner_id, channel, cutover_at)
			VALUES (?, ?, ?) ON CONFLICT(owner_id, channel) DO NOTHING
		`, g.owner, g.channel, now); err != nil {
			return fmt.Errorf("failed to record legacy Inbox read grant: %w", err)
		}
	}

	// Disable every default-address routing rule as a new effective revision, so
	// an event received after the cutover can never match the retired address.
	ruleRows, err := tx.QueryContext(ctx, `
		SELECT id, revision FROM subscriptions
		WHERE app_id = 'inbox' AND mode = 'in-session' AND enabled = 1
		  AND channel IS NOT NULL AND (channel LIKE 'session.%' OR channel LIKE 'agent.%')
	`)
	if err != nil {
		return fmt.Errorf("failed to read default Inbox rules for disable: %w", err)
	}
	type rule struct {
		id       string
		revision int
	}
	var rules []rule
	for ruleRows.Next() {
		var r rule
		if err := ruleRows.Scan(&r.id, &r.revision); err != nil {
			ruleRows.Close()
			return fmt.Errorf("failed to scan default Inbox rule: %w", err)
		}
		rules = append(rules, r)
	}
	if err := ruleRows.Err(); err != nil {
		ruleRows.Close()
		return fmt.Errorf("default Inbox disable rows error: %w", err)
	}
	ruleRows.Close()

	for _, r := range rules {
		next := r.revision + 1
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO subscription_revisions (
				subscription_id, revision, owner_id, app_id, channel, filters_json, notify, behaviors_json,
				instruction, enabled, once, deadline, setup_json, budget_json, delivery_json, effective_at
			)
			SELECT subscription_id, ?, owner_id, app_id, channel, filters_json, notify, behaviors_json,
			       instruction, 0, once, deadline, setup_json, budget_json, delivery_json, ?
			FROM subscription_revisions
			WHERE subscription_id = ? AND revision = ?
		`, next, now, r.id, r.revision); err != nil {
			return fmt.Errorf("failed to write disabled Inbox revision: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE subscriptions SET enabled = 0, revision = ?, enabled_at = ? WHERE id = ?
		`, next, now, r.id); err != nil {
			return fmt.Errorf("failed to disable default Inbox rule: %w", err)
		}
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO core_migrations (version, applied_at) VALUES (?, ?)
	`, inboxDefaultCutoverVersion, now); err != nil {
		return fmt.Errorf("failed to record Inbox cutover version: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit Inbox cutover: %w", err)
	}
	return nil
}
