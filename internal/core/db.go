package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

// schemaTables is the current table shape. Every statement is IF NOT EXISTS, so
// running it against an existing database is a no-op.
//
// subscriptions and subscription_revisions are the single store for both
// subscription modes: a row is either an in-session subscription owned by a
// session, or a new-session subscription owned by a stable Agent identity. The
// revision table is the authoritative snapshot per effective time, so an event is
// always matched against the configuration that was in effect when it arrived -
// including the new-session launch setup resolved at creation.
const schemaTables = `
	CREATE TABLE IF NOT EXISTS app_resources (
		app_id TEXT NOT NULL,
		resource_id TEXT NOT NULL,
		resource_json TEXT NOT NULL,
		owner_id TEXT NOT NULL DEFAULT '',
		PRIMARY KEY (app_id, resource_id)
	);
	CREATE TABLE IF NOT EXISTS subscribers (
		id TEXT PRIMARY KEY,
		kind TEXT NOT NULL,
		title TEXT NOT NULL,
		harness TEXT NOT NULL,
		workspace TEXT NOT NULL,
		status TEXT NOT NULL,
		connected INTEGER NOT NULL DEFAULT 1,
		created_at TIMESTAMP NOT NULL,
		owner_id TEXT,
		launch_settings_json TEXT,
		launch_bound INTEGER NOT NULL DEFAULT 0,
		settings_json TEXT,
		trigger_id TEXT,
		inbox_defaults_done INTEGER NOT NULL DEFAULT 0,
		ended_at TIMESTAMP,
		endpoint_online INTEGER NOT NULL DEFAULT 0,
		endpoint_seen_at TIMESTAMP,
		endpoint_generation TEXT NOT NULL DEFAULT '',
		endpoint_challenge TEXT NOT NULL DEFAULT '',
		endpoint_challenge_at TIMESTAMP,
		endpoint_lease_expires_at TIMESTAMP,
		last_heartbeat_at TIMESTAMP
	);

	CREATE TABLE IF NOT EXISTS session_endpoint_claims (
		session_id TEXT NOT NULL REFERENCES subscribers(id) ON DELETE CASCADE,
		claim TEXT NOT NULL,
		generation TEXT NOT NULL,
		PRIMARY KEY (session_id, claim)
	);

	CREATE TABLE IF NOT EXISTS subscriptions (
		id TEXT PRIMARY KEY,
		mode TEXT NOT NULL,
		owner_id TEXT NOT NULL,
		created_by_session_id TEXT,
		created_by_app TEXT,
		app_id TEXT NOT NULL,
		channel TEXT,
		filters_json TEXT NOT NULL,
		notify INTEGER NOT NULL DEFAULT 0,
		behaviors_json TEXT,
		enabled INTEGER NOT NULL DEFAULT 1,
		created_at TIMESTAMP NOT NULL,
		generation TEXT NOT NULL DEFAULT '',
		enabled_at TIMESTAMP NOT NULL,
		revision INTEGER NOT NULL DEFAULT 1,
		setup_json TEXT,
		instruction TEXT NOT NULL DEFAULT '',
		once INTEGER NOT NULL DEFAULT 0,
		deadline TEXT,
		status TEXT NOT NULL DEFAULT 'active',
		expired_at TIMESTAMP,
		terminated_at TIMESTAMP,
		terminal_event_id TEXT,
		deadline_schedule_id TEXT,
		budget_json TEXT,
		delivery_json TEXT
	);

	CREATE TABLE IF NOT EXISTS subscription_revisions (
		subscription_id TEXT NOT NULL,
		revision INTEGER NOT NULL,
		owner_id TEXT NOT NULL,
		app_id TEXT NOT NULL,
		channel TEXT,
		filters_json TEXT NOT NULL,
		notify INTEGER NOT NULL DEFAULT 0,
		behaviors_json TEXT,
		instruction TEXT NOT NULL DEFAULT '',
		enabled INTEGER NOT NULL,
		once INTEGER NOT NULL DEFAULT 0,
		deadline TEXT,
		setup_json TEXT,
		budget_json TEXT,
		delivery_json TEXT,
		effective_at TIMESTAMP NOT NULL,
		PRIMARY KEY (subscription_id, revision)
	);

	CREATE TABLE IF NOT EXISTS events (
		seq INTEGER PRIMARY KEY AUTOINCREMENT,
		js_seq INTEGER NOT NULL,
		id TEXT UNIQUE NOT NULL,
		app_id TEXT NOT NULL,
		type TEXT NOT NULL,
		channel TEXT,
		dedup_key TEXT,
		merge_key TEXT,
		occurred_at TIMESTAMP NOT NULL,
		received_at TIMESTAMP NOT NULL,
		summary_json TEXT NOT NULL,
		source_json TEXT NOT NULL,
		audience_mode TEXT NOT NULL DEFAULT '',
		audience_key TEXT NOT NULL DEFAULT '',
		correlation_id TEXT NOT NULL DEFAULT ''
	);

	CREATE TABLE IF NOT EXISTS event_states (
		subscriber_id TEXT NOT NULL,
		event_id TEXT NOT NULL,
		seen INTEGER NOT NULL DEFAULT 0,
		notification_cleared INTEGER NOT NULL DEFAULT 0,
		notification_replaced INTEGER NOT NULL DEFAULT 0,
		notify INTEGER NOT NULL DEFAULT 0,
		-- wake_delivered is a positive, event-specific receipt written by a
		-- transport boundary, never by queueing: the SSE handler claims it for
		-- the live generation right before the frame becomes visible and
		-- abandons the claim when the write fails, and the long poll writes it
		-- for the notification it hands back. notify stays the
		-- notification-intent bit and never stands in for delivery.
		wake_delivered INTEGER NOT NULL DEFAULT 0,
		PRIMARY KEY (subscriber_id, event_id)
	);

	-- bot_channel_reply_claims is one outbound answer's exclusive claim, taken
	-- before the provider sends anything. It survives a handoff or restart so a
	-- second session cannot send a duplicate, and its idempotency key is derived
	-- once from App, resource and inbound event - never from the reply text.
	-- The row also persists the exact outbound request (content + digest) and
	-- which send state it reached: in_flight, unsent, ambiguous or completed.
	-- A resend is only ever authorized inside the provider's deduplication
	-- window and always reuses the persisted request and key.
	CREATE TABLE IF NOT EXISTS bot_channel_reply_claims (
		app_id TEXT NOT NULL,
		resource_id TEXT NOT NULL,
		inbound_event_id TEXT NOT NULL,
		owner_id TEXT NOT NULL,
		session_id TEXT NOT NULL,
		conversation_id TEXT NOT NULL,
		idempotency_key TEXT NOT NULL,
		content TEXT NOT NULL DEFAULT '',
		request_digest TEXT NOT NULL DEFAULT '',
		send_state TEXT NOT NULL DEFAULT 'in_flight',
		attempt_at TIMESTAMP,
		attempt_count INTEGER NOT NULL DEFAULT 1,
		abandon_reason TEXT NOT NULL DEFAULT '',
		message_id TEXT NOT NULL DEFAULT '',
		claimed_at TIMESTAMP NOT NULL,
		sent_at TIMESTAMP,
		PRIMARY KEY (app_id, resource_id, inbound_event_id)
	);

	CREATE TABLE IF NOT EXISTS notifications (
		id TEXT PRIMARY KEY,
		subscriber_id TEXT NOT NULL,
		event_id TEXT NOT NULL,
		app_id TEXT NOT NULL,
		summary_json TEXT NOT NULL,
		received_at TIMESTAMP NOT NULL,
		merge_key TEXT
	);

	CREATE TABLE IF NOT EXISTS delivery_batches (
		id TEXT PRIMARY KEY,
		subscription_id TEXT NOT NULL,
		revision INTEGER NOT NULL,
		mode TEXT NOT NULL,
		window_key TEXT NOT NULL,
		state TEXT NOT NULL,
		event_ids_json TEXT NOT NULL,
		policy_json TEXT NOT NULL,
		window_starts_at TIMESTAMP NOT NULL,
		window_ends_at TIMESTAMP NOT NULL,
		trigger_id TEXT,
		notification_id TEXT,
		blocked_reason TEXT NOT NULL DEFAULT '',
		created_at TIMESTAMP NOT NULL,
		updated_at TIMESTAMP NOT NULL
	);

	CREATE TABLE IF NOT EXISTS triggers (
		id TEXT PRIMARY KEY,
		event_id TEXT NOT NULL,
		rule_id TEXT NOT NULL,
		agent_id TEXT NOT NULL,
		settings_json TEXT NOT NULL,
		summary_json TEXT NOT NULL,
		instruction TEXT NOT NULL,
		status TEXT NOT NULL,
		notify INTEGER NOT NULL DEFAULT 0,
		session_id TEXT,
		error TEXT,
		batch_id TEXT,
		created_at TIMESTAMP NOT NULL
	);

	CREATE TABLE IF NOT EXISTS behavior_results (
		id TEXT PRIMARY KEY,
		event_id TEXT NOT NULL,
		subscriber_id TEXT NOT NULL,
		subscription_id TEXT,
		behavior_id TEXT NOT NULL,
		point TEXT NOT NULL,
		status TEXT NOT NULL,
		error TEXT,
		created_at TIMESTAMP NOT NULL,
		completed_at TIMESTAMP
	);

	CREATE TABLE IF NOT EXISTS stream_checkpoints (
		stream_name TEXT PRIMARY KEY,
		last_processed_seq INTEGER NOT NULL,
		updated_at TIMESTAMP NOT NULL
	);
	CREATE TABLE IF NOT EXISTS app_schedules (
		id TEXT PRIMARY KEY,
		owner_id TEXT NOT NULL,
		kind TEXT NOT NULL,
		spec_json TEXT NOT NULL,
		payload_json TEXT NOT NULL DEFAULT '',
		operation_id TEXT NOT NULL DEFAULT '',
		request_hash TEXT NOT NULL DEFAULT '',
		next_fire_at TIMESTAMP NOT NULL,
		enabled INTEGER NOT NULL DEFAULT 1,
		fire_count INTEGER NOT NULL DEFAULT 0,
		fire_history_json TEXT NOT NULL DEFAULT '[]',
		created_at TIMESTAMP NOT NULL,
		updated_at TIMESTAMP NOT NULL,
		canceled_at TIMESTAMP
	);
	CREATE TABLE IF NOT EXISTS launch_budget_counters (
		subscription_id TEXT PRIMARY KEY,
		window_start TIMESTAMP NOT NULL,
		expires_at TIMESTAMP,
		count INTEGER NOT NULL
	);
	CREATE TABLE IF NOT EXISTS targeted_event_admissions (
		operation_id TEXT PRIMARY KEY,
		payload_hash TEXT NOT NULL,
		event_id TEXT NOT NULL UNIQUE,
		app_id TEXT NOT NULL,
		event_type TEXT NOT NULL,
		dispatch_kind TEXT NOT NULL,
		task_id TEXT NOT NULL DEFAULT '',
		effect_id TEXT NOT NULL DEFAULT '',
		inbox_id TEXT NOT NULL DEFAULT '',
		receiver_subscription_id TEXT NOT NULL DEFAULT '',
		receiver_revision INTEGER NOT NULL DEFAULT 0,
		receiver_profile_generation TEXT NOT NULL DEFAULT '',
		receiver_session_id TEXT NOT NULL DEFAULT '',
		receipt_subscription_id TEXT NOT NULL DEFAULT '',
		audience_mode TEXT NOT NULL DEFAULT '',
		audience_key TEXT NOT NULL DEFAULT '',
		audience_json TEXT NOT NULL DEFAULT '',
		envelope_json TEXT NOT NULL DEFAULT '',
		js_sequence INTEGER NOT NULL DEFAULT 0,
		admission_state TEXT NOT NULL,
		live_delivery_state TEXT NOT NULL DEFAULT 'not_attempted',
		result TEXT NOT NULL DEFAULT '',
		reason TEXT NOT NULL DEFAULT '',
		created_at TIMESTAMP NOT NULL,
		updated_at TIMESTAMP NOT NULL
	);
	CREATE TABLE IF NOT EXISTS event_audience (
		event_id TEXT NOT NULL,
		session_id TEXT NOT NULL,
		PRIMARY KEY (event_id, session_id)
	);
	CREATE TABLE IF NOT EXISTS task_participant_grants (
		id TEXT PRIMARY KEY,
		task_id TEXT NOT NULL UNIQUE,
		parent_session_id TEXT NOT NULL,
		child_session_id TEXT NOT NULL,
		state TEXT NOT NULL,
		created_at TIMESTAMP NOT NULL,
		closed_at TIMESTAMP
	);
	CREATE TABLE IF NOT EXISTS legacy_inbox_read_grants (
		owner_id TEXT NOT NULL,
		channel TEXT NOT NULL,
		cutover_at TIMESTAMP NOT NULL,
		PRIMARY KEY (owner_id, channel)
	);
	CREATE TABLE IF NOT EXISTS core_migrations (
		version TEXT PRIMARY KEY,
		applied_at TIMESTAMP NOT NULL
	);
	CREATE TABLE IF NOT EXISTS bot_channel_replies (
		app_id TEXT NOT NULL,
		resource_id TEXT NOT NULL,
		owner_id TEXT NOT NULL,
		session_id TEXT NOT NULL,
		inbound_event_id TEXT NOT NULL,
		conversation_id TEXT NOT NULL,
		message_id TEXT NOT NULL,
		verified_at TIMESTAMP NOT NULL,
		PRIMARY KEY (app_id, resource_id)
	);
	CREATE TABLE IF NOT EXISTS owner_mail_holds (
		id TEXT PRIMARY KEY,
		owner_id TEXT NOT NULL,
		source_session_id TEXT NOT NULL DEFAULT '',
		event_id TEXT NOT NULL,
		app_id TEXT NOT NULL DEFAULT '',
		frame_kind TEXT NOT NULL,
		frame_json TEXT NOT NULL,
		delivery_event_ids_json TEXT NOT NULL DEFAULT '[]',
		reason TEXT NOT NULL DEFAULT '',
		status TEXT NOT NULL DEFAULT 'held',
		held_at TIMESTAMP NOT NULL,
		expires_at TIMESTAMP NOT NULL,
		delivered_session_id TEXT NOT NULL DEFAULT '',
		delivered_at TIMESTAMP
	);
	CREATE TABLE IF NOT EXISTS groups (
		id TEXT PRIMARY KEY,
		group_key TEXT NOT NULL DEFAULT '',
		kind TEXT NOT NULL DEFAULT 'persistent',
		title TEXT NOT NULL DEFAULT '',
		status TEXT NOT NULL DEFAULT 'active',
		close_policy TEXT NOT NULL DEFAULT '',
		close_reason TEXT NOT NULL DEFAULT '',
		closed_by TEXT NOT NULL DEFAULT '',
		closed_at TIMESTAMP,
		expires_at TIMESTAMP,
		max_hops INTEGER NOT NULL DEFAULT 4,
		created_by_owner TEXT NOT NULL DEFAULT '',
		created_by_session TEXT NOT NULL DEFAULT '',
		stopped INTEGER NOT NULL DEFAULT 0,
		stopped_by TEXT NOT NULL DEFAULT '',
		stopped_at TIMESTAMP,
		metadata_json TEXT NOT NULL DEFAULT '{}',
		created_at TIMESTAMP NOT NULL,
		updated_at TIMESTAMP NOT NULL
	);
	CREATE TABLE IF NOT EXISTS group_members (
		group_id TEXT NOT NULL REFERENCES groups(id) ON DELETE CASCADE,
		handle TEXT NOT NULL,
		owner_id TEXT NOT NULL DEFAULT '',
		session_id TEXT NOT NULL DEFAULT '',
		joined_at TIMESTAMP NOT NULL,
		PRIMARY KEY (group_id, handle)
	);
	CREATE TABLE IF NOT EXISTS group_messages (
		seq INTEGER PRIMARY KEY AUTOINCREMENT,
		id TEXT UNIQUE NOT NULL,
		group_id TEXT NOT NULL REFERENCES groups(id) ON DELETE CASCADE,
		sender_handle TEXT NOT NULL,
		sender_owner_id TEXT NOT NULL DEFAULT '',
		sender_session_id TEXT NOT NULL DEFAULT '',
		to_json TEXT NOT NULL DEFAULT '[]',
		body TEXT NOT NULL,
		metadata_json TEXT NOT NULL DEFAULT '{}',
		mentions_json TEXT NOT NULL DEFAULT '[]',
		dispatched_json TEXT NOT NULL DEFAULT '[]',
		hop INTEGER NOT NULL DEFAULT 0,
		next_hop INTEGER NOT NULL DEFAULT 0,
		halted INTEGER NOT NULL DEFAULT 0,
		halt_reason TEXT NOT NULL DEFAULT '',
		created_at TIMESTAMP NOT NULL
	);
	CREATE TABLE IF NOT EXISTS dms (
		id TEXT PRIMARY KEY,
		pair_key TEXT NOT NULL,
		peer_a_kind TEXT NOT NULL,
		peer_a_id TEXT NOT NULL,
		peer_b_kind TEXT NOT NULL,
		peer_b_id TEXT NOT NULL,
		title TEXT NOT NULL DEFAULT '',
		status TEXT NOT NULL DEFAULT 'active',
		stopped INTEGER NOT NULL DEFAULT 0,
		stopped_by TEXT NOT NULL DEFAULT '',
		stopped_at TIMESTAMP,
		created_by_owner TEXT NOT NULL DEFAULT '',
		created_by_session TEXT NOT NULL DEFAULT '',
		closed_by TEXT NOT NULL DEFAULT '',
		close_reason TEXT NOT NULL DEFAULT '',
		closed_at TIMESTAMP,
		metadata_json TEXT NOT NULL DEFAULT '{}',
		created_at TIMESTAMP NOT NULL,
		updated_at TIMESTAMP NOT NULL
	);
	CREATE TABLE IF NOT EXISTS dm_messages (
		seq INTEGER PRIMARY KEY AUTOINCREMENT,
		id TEXT UNIQUE NOT NULL,
		dm_id TEXT NOT NULL REFERENCES dms(id) ON DELETE CASCADE,
		sender_kind TEXT NOT NULL,
		sender_id TEXT NOT NULL,
		sender_session_id TEXT NOT NULL DEFAULT '',
		body TEXT NOT NULL,
		metadata_json TEXT NOT NULL DEFAULT '{}',
		operation_id TEXT NOT NULL DEFAULT '',
		req_hash TEXT NOT NULL DEFAULT '',
		delivery_state TEXT NOT NULL DEFAULT '',
		created_at TIMESTAMP NOT NULL
	);
	CREATE TABLE IF NOT EXISTS oauth_device_codes (
		id TEXT PRIMARY KEY,
		device_code_hash TEXT NOT NULL UNIQUE,
		user_code TEXT NOT NULL,
		device_name TEXT NOT NULL DEFAULT '',
		client_name TEXT NOT NULL DEFAULT '',
		scopes_json TEXT NOT NULL DEFAULT '["client"]',
		status TEXT NOT NULL DEFAULT 'pending',
		requested_token_id TEXT NOT NULL DEFAULT '',
		issued_token_id TEXT NOT NULL DEFAULT '',
		interval_sec INTEGER NOT NULL DEFAULT 5,
		last_polled_at TIMESTAMP,
		approved_at TIMESTAMP,
		denied_at TIMESTAMP,
		consumed_at TIMESTAMP,
		expires_at TIMESTAMP NOT NULL,
		created_at TIMESTAMP NOT NULL
	);
	CREATE TABLE IF NOT EXISTS oauth_client_tokens (
		id TEXT PRIMARY KEY,
		device_name TEXT NOT NULL DEFAULT '',
		client_name TEXT NOT NULL DEFAULT '',
		token_hash TEXT NOT NULL UNIQUE,
		scopes_json TEXT NOT NULL DEFAULT '["client"]',
		created_at TIMESTAMP NOT NULL,
		last_used_at TIMESTAMP,
		revoked_at TIMESTAMP
	);
`

const schemaIndexes = `
	CREATE UNIQUE INDEX IF NOT EXISTS idx_events_dedup ON events(app_id, dedup_key) WHERE dedup_key != '';
	CREATE UNIQUE INDEX IF NOT EXISTS idx_triggers_event_rule ON triggers(event_id, rule_id);
	CREATE INDEX IF NOT EXISTS idx_events_app_seq ON events(app_id, seq);
	CREATE INDEX IF NOT EXISTS idx_events_received ON events(received_at);
	CREATE INDEX IF NOT EXISTS idx_event_states_sub ON event_states(subscriber_id, event_id);
	CREATE INDEX IF NOT EXISTS idx_notifications_sub ON notifications(subscriber_id);
	CREATE INDEX IF NOT EXISTS idx_notifications_merge ON notifications(subscriber_id, app_id, merge_key) WHERE merge_key != '';
	CREATE INDEX IF NOT EXISTS idx_subscriptions_owner ON subscriptions(owner_id, mode);
	CREATE INDEX IF NOT EXISTS idx_subscription_revisions_lookup ON subscription_revisions(app_id, effective_at);
	CREATE INDEX IF NOT EXISTS idx_subscriptions_lifecycle ON subscriptions(status, deadline);
	CREATE INDEX IF NOT EXISTS idx_behavior_results_sub ON behavior_results(subscriber_id, event_id);
	CREATE INDEX IF NOT EXISTS idx_app_schedules_due ON app_schedules(enabled, next_fire_at);
	CREATE INDEX IF NOT EXISTS idx_app_schedules_owner ON app_schedules(owner_id, enabled);
	CREATE UNIQUE INDEX IF NOT EXISTS idx_app_schedules_operation ON app_schedules(owner_id, operation_id) WHERE operation_id != '';
	CREATE UNIQUE INDEX IF NOT EXISTS idx_delivery_batches_window ON delivery_batches(subscription_id, revision, window_key);
	CREATE INDEX IF NOT EXISTS idx_delivery_batches_due ON delivery_batches(state, window_ends_at);
	CREATE INDEX IF NOT EXISTS idx_delivery_batches_subscription ON delivery_batches(subscription_id, state);
	CREATE UNIQUE INDEX IF NOT EXISTS idx_triggers_batch ON triggers(batch_id) WHERE batch_id IS NOT NULL AND batch_id != '';
	CREATE INDEX IF NOT EXISTS idx_targeted_admissions_event ON targeted_event_admissions(event_id);
	CREATE INDEX IF NOT EXISTS idx_targeted_admissions_task ON targeted_event_admissions(task_id, dispatch_kind);
	CREATE INDEX IF NOT EXISTS idx_event_audience_session ON event_audience(session_id, event_id);
	CREATE INDEX IF NOT EXISTS idx_task_grants_child ON task_participant_grants(child_session_id, state);
	CREATE INDEX IF NOT EXISTS idx_events_correlation ON events(app_id, correlation_id) WHERE correlation_id != '';
	CREATE INDEX IF NOT EXISTS idx_owner_mail_holds_owner_status ON owner_mail_holds(owner_id, status, held_at);
	CREATE INDEX IF NOT EXISTS idx_owner_mail_holds_dedup ON owner_mail_holds(owner_id, event_id, frame_kind, status);
	CREATE UNIQUE INDEX IF NOT EXISTS idx_groups_active_key ON groups(group_key) WHERE group_key != '' AND status = 'active';
	CREATE INDEX IF NOT EXISTS idx_groups_status_kind ON groups(status, kind, updated_at);
	CREATE UNIQUE INDEX IF NOT EXISTS idx_group_members_unique_owner ON group_members(group_id, owner_id) WHERE owner_id != '';
	CREATE UNIQUE INDEX IF NOT EXISTS idx_group_members_unique_session ON group_members(group_id, session_id) WHERE session_id != '';
	CREATE INDEX IF NOT EXISTS idx_group_members_owner ON group_members(owner_id) WHERE owner_id != '';
	CREATE INDEX IF NOT EXISTS idx_group_members_session ON group_members(session_id) WHERE session_id != '';
	CREATE INDEX IF NOT EXISTS idx_group_messages_group_seq ON group_messages(group_id, seq);
	CREATE UNIQUE INDEX IF NOT EXISTS idx_dms_active_pair ON dms(pair_key) WHERE status = 'active';
	CREATE INDEX IF NOT EXISTS idx_dms_peer_a ON dms(peer_a_kind, peer_a_id);
	CREATE INDEX IF NOT EXISTS idx_dms_peer_b ON dms(peer_b_kind, peer_b_id);
	CREATE INDEX IF NOT EXISTS idx_dms_status_updated ON dms(status, updated_at);
	CREATE INDEX IF NOT EXISTS idx_dm_messages_dm_seq ON dm_messages(dm_id, seq);
	CREATE UNIQUE INDEX IF NOT EXISTS idx_dm_messages_op ON dm_messages(dm_id, sender_session_id, operation_id) WHERE operation_id != '';
	CREATE UNIQUE INDEX IF NOT EXISTS idx_oauth_device_codes_active_user_code ON oauth_device_codes(user_code) WHERE status IN ('pending', 'approved');
	CREATE INDEX IF NOT EXISTS idx_oauth_device_codes_status_expires ON oauth_device_codes(status, expires_at);
	CREATE INDEX IF NOT EXISTS idx_oauth_client_tokens_active ON oauth_client_tokens(revoked_at, created_at);
`

// initSchema prepares a database written by an earlier schema: tables, then the
// legacy subscription storage, then the columns such a database may lack, then
// indexes, then subscription revision history.
//
// It is a bounded one-shot startup migration, so it keeps its original signature
// and does not require a context from the caller.
func initSchema(db *sql.DB) error {
	if _, err := db.Exec(schemaTables); err != nil {
		return fmt.Errorf("execute schema tables error: %w", err)
	}
	if _, err := db.Exec(`DROP TABLE IF EXISTS ops_group_messages; DROP TABLE IF EXISTS ops_group_members; DROP TABLE IF EXISTS ops_groups;`); err != nil {
		return fmt.Errorf("drop legacy ops_group tables error: %w", err)
	}
	if err := migrateLegacySubscriptionStorage(context.Background(), db); err != nil {
		return err
	}
	for _, column := range []struct{ table, name, definition string }{
		{"subscribers", "owner_id", "TEXT"},
		{"subscribers", "launch_settings_json", "TEXT"},
		{"subscribers", "launch_bound", "INTEGER NOT NULL DEFAULT 0"},
		{"subscribers", "inbox_defaults_done", "INTEGER NOT NULL DEFAULT 0"},
		{"subscribers", "ended_at", "TIMESTAMP"},
		{"subscribers", "endpoint_online", "INTEGER NOT NULL DEFAULT 0"},
		{"subscribers", "endpoint_seen_at", "TIMESTAMP"},
		{"subscribers", "endpoint_generation", "TEXT NOT NULL DEFAULT ''"},
		{"subscribers", "endpoint_challenge", "TEXT NOT NULL DEFAULT ''"},
		{"subscribers", "endpoint_challenge_at", "TIMESTAMP"},
		{"subscribers", "endpoint_lease_expires_at", "TIMESTAMP"},
		{"subscribers", "last_heartbeat_at", "TIMESTAMP"},
		{"events", "dedup_key", "TEXT"},
		{"events", "merge_key", "TEXT"},
		{"events", "audience_mode", "TEXT NOT NULL DEFAULT ''"},
		{"events", "audience_key", "TEXT NOT NULL DEFAULT ''"},
		{"events", "correlation_id", "TEXT NOT NULL DEFAULT ''"},
		{"targeted_event_admissions", "receiver_session_id", "TEXT NOT NULL DEFAULT ''"},
		{"triggers", "notify", "INTEGER NOT NULL DEFAULT 0"},
		{"subscriptions", "created_by_app", "TEXT"},
		{"triggers", "runtime", "TEXT"},
		{"triggers", "runtime_request_id", "TEXT"},
		{"triggers", "runtime_session_ref", "TEXT"},
		{"triggers", "runtime_entry_json", "TEXT"},
		{"app_schedules", "request_hash", "TEXT NOT NULL DEFAULT ''"},
		{"app_schedules", "canceled_at", "TIMESTAMP"},
		{"subscriptions", "once", "INTEGER NOT NULL DEFAULT 0"},
		{"subscriptions", "deadline", "TEXT"},
		{"subscriptions", "status", "TEXT NOT NULL DEFAULT 'active'"},
		{"subscriptions", "expired_at", "TIMESTAMP"},
		{"subscriptions", "terminated_at", "TIMESTAMP"},
		{"subscriptions", "terminal_event_id", "TEXT"},
		{"subscriptions", "deadline_schedule_id", "TEXT"},
		{"subscriptions", "budget_json", "TEXT"},
		{"subscription_revisions", "once", "INTEGER NOT NULL DEFAULT 0"},
		{"subscription_revisions", "deadline", "TEXT"},
		{"subscription_revisions", "budget_json", "TEXT"},
		{"launch_budget_counters", "expires_at", "TIMESTAMP"},
		{"subscriptions", "delivery_json", "TEXT"},
		{"subscription_revisions", "delivery_json", "TEXT"},
		{"triggers", "batch_id", "TEXT"},
		{"app_schedules", "request_hash", "TEXT NOT NULL DEFAULT ''"},
		{"app_schedules", "canceled_at", "TIMESTAMP"},
		{"subscriptions", "generation", "TEXT NOT NULL DEFAULT ''"},
		{"events", "resource_id", "TEXT NOT NULL DEFAULT ''"},
		{"subscriptions", "resource_id", "TEXT NOT NULL DEFAULT ''"},
		{"subscriptions", "session_scoped", "INTEGER NOT NULL DEFAULT 0"},
		{"subscription_revisions", "resource_id", "TEXT NOT NULL DEFAULT ''"},
		{"subscription_revisions", "session_scoped", "INTEGER NOT NULL DEFAULT 0"},
		{"event_states", "wake_delivered", "INTEGER NOT NULL DEFAULT 0"},
		{"bot_channel_reply_claims", "content", "TEXT NOT NULL DEFAULT ''"},
		{"bot_channel_reply_claims", "request_digest", "TEXT NOT NULL DEFAULT ''"},
		{"bot_channel_reply_claims", "send_state", "TEXT NOT NULL DEFAULT 'in_flight'"},
		{"bot_channel_reply_claims", "attempt_at", "TIMESTAMP"},
		{"bot_channel_reply_claims", "attempt_count", "INTEGER NOT NULL DEFAULT 1"},
		{"bot_channel_reply_claims", "abandon_reason", "TEXT NOT NULL DEFAULT ''"},
	} {
		if err := ensureColumn(db, column.table, column.name, column.definition); err != nil {
			return err
		}
	}
	// No endpoint process survives a Hub restart: the persisted observation is
	// reset once here instead of being trusted across starts, and no fact is
	// replayed for it. A row whose plugin reattaches is marked online again by
	// the attach itself.
	if _, err := db.Exec(`UPDATE subscribers SET endpoint_online = 0, endpoint_challenge = '', endpoint_challenge_at = NULL, endpoint_lease_expires_at = NULL WHERE endpoint_online != 0 OR endpoint_generation != ''`); err != nil {
		return fmt.Errorf("failed to reset session endpoint observations: %w", err)
	}
	// Every subscription lifetime owns one server-generated window generation.
	// Backfill rows written before the column existed; the value is never taken
	// from a request field, so a client cannot replay it onto a re-created id.
	if _, err := db.Exec(`UPDATE subscriptions SET generation = lower(hex(randomblob(12))) WHERE generation = ''`); err != nil {
		return fmt.Errorf("failed to backfill subscription generations: %w", err)
	}
	if err := migrateEventStatesBadgeCleared(context.Background(), db); err != nil {
		return err
	}
	if _, err := db.Exec(schemaIndexes); err != nil {
		return fmt.Errorf("execute schema indexes error: %w", err)
	}
	if _, err := db.Exec(`CREATE UNIQUE INDEX IF NOT EXISTS idx_resource_session_scope ON subscriptions(app_id, resource_id, channel) WHERE session_scoped = 1; CREATE INDEX IF NOT EXISTS idx_events_resource ON events(app_id, resource_id, seq)`); err != nil {
		return fmt.Errorf("create resource indexes: %w", err)
	}
	if err := reconcileSubscriptionRevisions(context.Background(), db); err != nil {
		return err
	}
	if err := migrateSubscriptionMessagePaths(context.Background(), db); err != nil {
		return err
	}
	return nil
}

// tableColumns reports the column names of a table. A missing table yields an
// empty set instead of an error, because every caller asks about a table that an
// older database may never have created.
func tableColumns(db *sql.DB, table string) (map[string]bool, error) {
	rows, err := db.Query("PRAGMA table_info(" + table + ")")
	if err != nil {
		return nil, fmt.Errorf("failed to read columns of %s: %w", table, err)
	}
	defer rows.Close()

	columns := map[string]bool{}
	for rows.Next() {
		var cid, notNull, pk int
		var name, colType string
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &colType, &notNull, &dflt, &pk); err != nil {
			return nil, fmt.Errorf("failed to scan columns of %s: %w", table, err)
		}
		columns[name] = true
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to enumerate columns of %s: %w", table, err)
	}
	return columns, nil
}

// ensureColumn adds one column to a table written before that column existed.
// The table and column names are compile-time constants, and the check is
// idempotent, so repeated starts and partially-migrated databases are safe.
func ensureColumn(db *sql.DB, table, column, definition string) error {
	columns, err := tableColumns(db, table)
	if err != nil {
		return err
	}
	if columns[column] {
		return nil
	}
	if _, err := db.Exec("ALTER TABLE " + table + " ADD COLUMN " + column + " " + definition); err != nil {
		return fmt.Errorf("failed to add %s.%s: %w", table, column, err)
	}
	return nil
}
func migrateEventStatesBadgeCleared(ctx context.Context, db *sql.DB) error {
	columns, err := tableColumns(db, "event_states")
	if err != nil {
		return err
	}
	if !columns["badge_cleared"] {
		return nil
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to begin badge_cleared migration tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	// The four historical seen/badge combinations collapse with OR: a state that had
	// cleared its badge was seen.
	if _, err := tx.ExecContext(ctx, `
		UPDATE event_states SET seen = 1 WHERE badge_cleared != 0
	`); err != nil {
		return fmt.Errorf("failed to migrate badge_cleared to seen: %w", err)
	}
	if err := dropEventStateBadgeColumn(ctx, tx); err != nil {
		return err
	}
	return tx.Commit()
}

// dropEventStateBadgeColumn removes the obsolete badge column. A SQLite build that
// supports ALTER TABLE DROP COLUMN takes that path; otherwise the table is rewritten
// with the same rows, statement by statement so no multi-statement execution is
// required.
func dropEventStateBadgeColumn(ctx context.Context, tx *sql.Tx) error {
	if _, err := tx.ExecContext(ctx, `ALTER TABLE event_states DROP COLUMN badge_cleared`); err == nil {
		return nil
	}
	rewrite := []string{
		`CREATE TABLE event_states_migrated (
			subscriber_id TEXT NOT NULL,
			event_id TEXT NOT NULL,
			seen INTEGER NOT NULL DEFAULT 0,
			notification_cleared INTEGER NOT NULL DEFAULT 0,
			notification_replaced INTEGER NOT NULL DEFAULT 0,
			notify INTEGER NOT NULL DEFAULT 0,
			wake_delivered INTEGER NOT NULL DEFAULT 0,
			PRIMARY KEY (subscriber_id, event_id)
		)`,
		`INSERT INTO event_states_migrated (subscriber_id, event_id, seen, notification_cleared, notification_replaced, notify, wake_delivered)
		 SELECT subscriber_id, event_id, seen, notification_cleared, notification_replaced, notify, wake_delivered FROM event_states`,
		`DROP TABLE event_states`,
		`ALTER TABLE event_states_migrated RENAME TO event_states`,
		`CREATE INDEX IF NOT EXISTS idx_event_states_sub ON event_states(subscriber_id, event_id)`,
	}
	for _, statement := range rewrite {
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("failed to rewrite event_states without badge_cleared: %w", err)
		}
	}
	return nil
}

// migrateLegacySubscriptionStorage rewrites a database written before the unified
// subscription protocol. Such a database keeps in-session subscriptions in
// subscriptions and persistent rules in persistent_rules/rule_revisions; the
// unified store replaces both.
//
// The rewrite is one transaction, so a failure leaves the legacy tables exactly as
// they were, and it only runs when the legacy shape is still present, so repeated
// starts after a successful migration do nothing. Storage facts are preserved:
// ids, owners, enabled state, creation and effective times, revision numbers and
// the historical rows triggers already reference. The new-session launch setup did
// not exist before, so each migrated revision freezes the owner's settings as they
// are at migration time; a rule whose owner has no harness settings keeps an empty
// snapshot, exactly as its live settings read did.
//
// Events, event states, notifications, triggers, behavior results and the stream
// checkpoint are never touched here, so no historical event is indexed again and
// no trigger or launch is re-created.
func migrateLegacySubscriptionStorage(ctx context.Context, db *sql.DB) error {
	columns, err := tableColumns(db, "subscriptions")
	if err != nil {
		return err
	}
	if len(columns) == 0 || !columns["session_id"] {
		// Fresh database, or one already rewritten: the canonical CREATE TABLE in
		// schemaTables is authoritative.
		return nil
	}

	ruleColumns, err := tableColumns(db, "persistent_rules")
	if err != nil {
		return err
	}
	revisionColumns, err := tableColumns(db, "rule_revisions")
	if err != nil {
		return err
	}
	hasLegacyRules := len(ruleColumns) > 0
	hasLegacyRevisions := len(revisionColumns) > 0

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to begin subscription storage migration: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	statements := []string{
		`DROP TABLE IF EXISTS subscriptions_legacy`,
		`DROP TABLE IF EXISTS persistent_rules_legacy`,
		`DROP TABLE IF EXISTS rule_revisions_legacy`,
		`DROP INDEX IF EXISTS idx_subscriptions_sess`,
		`DROP INDEX IF EXISTS idx_rules_agent`,
		`DROP INDEX IF EXISTS idx_rule_revisions_lookup`,
		`ALTER TABLE subscriptions RENAME TO subscriptions_legacy`,
		canonicalSubscriptionsTable,
		canonicalSubscriptionRevisionsTable,
	}
	if hasLegacyRules {
		statements = append(statements, `ALTER TABLE persistent_rules RENAME TO persistent_rules_legacy`)
	}
	if hasLegacyRevisions {
		statements = append(statements, `ALTER TABLE rule_revisions RENAME TO rule_revisions_legacy`)
	}
	for _, statement := range statements {
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("failed to migrate subscription storage: %w", err)
		}
	}

	// A database written before rule revisions existed has persistent_rules without
	// the revision column. The column is only top-up bookkeeping for the rewrite.
	if hasLegacyRules && !ruleColumns["revision"] {
		if _, err := tx.ExecContext(ctx, `ALTER TABLE persistent_rules_legacy ADD COLUMN revision INTEGER NOT NULL DEFAULT 1`); err != nil {
			return fmt.Errorf("failed to add persistent_rules_legacy.revision: %w", err)
		}
	}

	// In-session subscriptions keep their owning session, creation time and the
	// created_at boundary they already matched on.
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO subscriptions (id, mode, owner_id, created_by_session_id, app_id, channel, filters_json, notify, behaviors_json, enabled, created_at, enabled_at, revision, setup_json, instruction)
		SELECT id, ?, session_id, session_id, app_id, channel, conditions_json, notify, COALESCE(behaviors_json, '[]'), 1, created_at, created_at, 1, NULL, ''
		FROM subscriptions_legacy
	`, model.SubscriptionModeInSession); err != nil {
		return fmt.Errorf("failed to migrate in-session subscriptions: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO subscription_revisions (subscription_id, revision, owner_id, app_id, channel, filters_json, notify, behaviors_json, instruction, enabled, setup_json, effective_at)
		SELECT id, 1, session_id, app_id, channel, conditions_json, notify, COALESCE(behaviors_json, '[]'), '', 1, NULL, created_at
		FROM subscriptions_legacy
	`); err != nil {
		return fmt.Errorf("failed to migrate in-session subscription revisions: %w", err)
	}

	owners, err := legacyOwnerSettings(ctx, tx)
	if err != nil {
		return err
	}

	type legacyRule struct {
		id          string
		agentID     string
		appID       string
		conditions  string
		instruction string
		enabled     int
		revision    int
		createdAt   time.Time
		enabledAt   time.Time
	}
	var rules []legacyRule
	if hasLegacyRules {
		rows, err := tx.QueryContext(ctx, `
			SELECT id, agent_id, app_id, conditions_json, instruction, enabled, created_at, enabled_at, revision
			FROM persistent_rules_legacy
		`)
		if err != nil {
			return fmt.Errorf("failed to enumerate legacy persistent rules: %w", err)
		}
		for rows.Next() {
			var rule legacyRule
			if err := rows.Scan(&rule.id, &rule.agentID, &rule.appID, &rule.conditions, &rule.instruction, &rule.enabled, &rule.createdAt, &rule.enabledAt, &rule.revision); err != nil {
				rows.Close()
				return fmt.Errorf("failed to scan legacy persistent rule: %w", err)
			}
			if rule.revision <= 0 {
				rule.revision = 1
			}
			rules = append(rules, rule)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return fmt.Errorf("failed to enumerate legacy persistent rules: %w", err)
		}
		rows.Close()
	}

	seeded := map[string]map[int]bool{}
	if hasLegacyRevisions {
		rows, err := tx.QueryContext(ctx, `
			SELECT rule_id, revision, agent_id, app_id, conditions_json, instruction, enabled, effective_at
			FROM rule_revisions_legacy
		`)
		if err != nil {
			return fmt.Errorf("failed to enumerate legacy rule revisions: %w", err)
		}
		type legacyRevision struct {
			ruleID      string
			revision    int
			agentID     string
			appID       string
			conditions  string
			instruction string
			enabled     int
			effectiveAt time.Time
		}
		var revisions []legacyRevision
		for rows.Next() {
			var rev legacyRevision
			if err := rows.Scan(&rev.ruleID, &rev.revision, &rev.agentID, &rev.appID, &rev.conditions, &rev.instruction, &rev.enabled, &rev.effectiveAt); err != nil {
				rows.Close()
				return fmt.Errorf("failed to scan legacy rule revision: %w", err)
			}
			revisions = append(revisions, rev)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return fmt.Errorf("failed to enumerate legacy rule revisions: %w", err)
		}
		rows.Close()

		for _, rev := range revisions {
			setup := encodeSetup(owners[rev.agentID], rev.instruction)
			if _, err := tx.ExecContext(ctx, `
				INSERT OR IGNORE INTO subscription_revisions (subscription_id, revision, owner_id, app_id, channel, filters_json, notify, behaviors_json, instruction, enabled, setup_json, effective_at)
				VALUES (?, ?, ?, ?, NULL, ?, 0, '[]', ?, ?, ?, ?)
			`, rev.ruleID, rev.revision, rev.agentID, rev.appID, rev.conditions, rev.instruction, rev.enabled, setup, rev.effectiveAt); err != nil {
				return fmt.Errorf("failed to migrate revision of rule %s: %w", rev.ruleID, err)
			}
			if seeded[rev.ruleID] == nil {
				seeded[rev.ruleID] = map[int]bool{}
			}
			seeded[rev.ruleID][rev.revision] = true
		}
	}

	for _, rule := range rules {
		setup := encodeSetup(owners[rule.agentID], rule.instruction)
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO subscriptions (id, mode, owner_id, created_by_session_id, app_id, channel, filters_json, notify, behaviors_json, enabled, created_at, enabled_at, revision, setup_json, instruction)
			VALUES (?, ?, ?, '', ?, NULL, ?, 0, '[]', ?, ?, ?, ?, ?, ?)
		`, rule.id, model.SubscriptionModeNewSession, rule.agentID, rule.appID, rule.conditions, rule.enabled, rule.createdAt, rule.enabledAt, rule.revision, setup, rule.instruction); err != nil {
			return fmt.Errorf("failed to migrate rule %s: %w", rule.id, err)
		}

		// A rule with no revision history - or none for its stored revision number -
		// still gets exactly one revision, effective at its own enable boundary, so
		// the future-only contract is preserved and no past event can match it.
		if seeded[rule.id][rule.revision] {
			continue
		}
		effectiveAt := rule.enabledAt
		if effectiveAt.IsZero() {
			effectiveAt = rule.createdAt
		}
		if effectiveAt.IsZero() {
			effectiveAt = time.Now().UTC()
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT OR IGNORE INTO subscription_revisions (subscription_id, revision, owner_id, app_id, channel, filters_json, notify, behaviors_json, instruction, enabled, setup_json, effective_at)
			VALUES (?, ?, ?, ?, NULL, ?, 0, '[]', ?, ?, ?, ?)
		`, rule.id, rule.revision, rule.agentID, rule.appID, rule.conditions, rule.instruction, rule.enabled, setup, effectiveAt); err != nil {
			return fmt.Errorf("failed to seed revision for rule %s: %w", rule.id, err)
		}
	}

	dropStatements := []string{
		`DROP TABLE IF EXISTS subscriptions_legacy`,
		`DROP TABLE IF EXISTS persistent_rules_legacy`,
		`DROP TABLE IF EXISTS rule_revisions_legacy`,
	}
	for _, statement := range dropStatements {
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("failed to drop legacy subscription storage: %w", err)
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit subscription storage migration: %w", err)
	}
	return nil
}

// legacyOwnerSettings reads the launch configuration a pre-protocol rule resolved
// live from its owner subscriber row.
type legacyOwner struct {
	harness   string
	workspace string
	args      []string
}

func legacyOwnerSettings(ctx context.Context, tx *sql.Tx) (map[string]legacyOwner, error) {
	rows, err := tx.QueryContext(ctx, `SELECT id, harness, workspace, settings_json FROM subscribers`)
	if err != nil {
		return nil, fmt.Errorf("failed to read subscriber settings for migration: %w", err)
	}
	defer rows.Close()

	owners := map[string]legacyOwner{}
	for rows.Next() {
		var id, harness, workspace string
		var settingsJSON sql.NullString
		if err := rows.Scan(&id, &harness, &workspace, &settingsJSON); err != nil {
			return nil, fmt.Errorf("failed to scan subscriber settings for migration: %w", err)
		}
		owner := legacyOwner{harness: harness, workspace: workspace}
		if settingsJSON.Valid && settingsJSON.String != "" {
			var settings model.AgentSettings
			if json.Unmarshal([]byte(settingsJSON.String), &settings) == nil {
				if settings.Harness != "" {
					owner.harness = settings.Harness
				}
				if settings.Workspace != "" {
					owner.workspace = settings.Workspace
				}
				owner.args = settings.Args
			}
		}
		owners[id] = owner
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read subscriber settings for migration: %w", err)
	}
	return owners, nil
}

func encodeSetup(owner legacyOwner, instruction string) string {
	bytes, err := json.Marshal(model.NewSessionSetup{
		Harness:     owner.harness,
		Workspace:   owner.workspace,
		Args:        owner.args,
		Instruction: instruction,
	})
	if err != nil {
		return ""
	}
	return string(bytes)
}

// canonicalSubscriptionsTable is re-executed after the legacy tables are renamed
// away, so the rewritten database gets the current shape.
const canonicalSubscriptionsTable = `
	CREATE TABLE IF NOT EXISTS subscriptions (
		id TEXT PRIMARY KEY,
		mode TEXT NOT NULL,
		owner_id TEXT NOT NULL,
		created_by_session_id TEXT,
		created_by_app TEXT,
		app_id TEXT NOT NULL,
		channel TEXT,
		filters_json TEXT NOT NULL,
		notify INTEGER NOT NULL DEFAULT 0,
		behaviors_json TEXT,
		enabled INTEGER NOT NULL DEFAULT 1,
		created_at TIMESTAMP NOT NULL,
		enabled_at TIMESTAMP NOT NULL,
		revision INTEGER NOT NULL DEFAULT 1,
		setup_json TEXT,
		instruction TEXT NOT NULL DEFAULT '',
		once INTEGER NOT NULL DEFAULT 0,
		deadline TEXT,
		status TEXT NOT NULL DEFAULT 'active',
		expired_at TIMESTAMP,
		terminated_at TIMESTAMP,
		terminal_event_id TEXT,
		deadline_schedule_id TEXT,
		budget_json TEXT
	);
`

const canonicalSubscriptionRevisionsTable = `
	CREATE TABLE IF NOT EXISTS subscription_revisions (
		subscription_id TEXT NOT NULL,
		revision INTEGER NOT NULL,
		owner_id TEXT NOT NULL,
		app_id TEXT NOT NULL,
		channel TEXT,
		filters_json TEXT NOT NULL,
		notify INTEGER NOT NULL DEFAULT 0,
		behaviors_json TEXT,
		once INTEGER NOT NULL DEFAULT 0,
		deadline TEXT,
		setup_json TEXT,
		budget_json TEXT,
		effective_at TIMESTAMP NOT NULL,
		PRIMARY KEY (subscription_id, revision)
	);
`

// reconcileSubscriptionRevisions seeds one revision for every subscription that
// has no revision history at all, using the subscription's own enable boundary as
// the revision effective time.
//
// This is bookkeeping only: it never touches events, event states, triggers or the
// stream checkpoint, so no historical event is replayed and no trigger is created.
// The future-only contract is preserved, because a revision effective at the
// subscription's enabled_at still cannot match an event received before it.
func reconcileSubscriptionRevisions(ctx context.Context, db *sql.DB) error {
	rows, err := db.QueryContext(ctx, `
		SELECT s.id, s.owner_id, s.app_id, s.channel, s.filters_json, s.notify, s.behaviors_json, s.instruction, s.enabled, s.created_at, s.enabled_at, s.revision, s.setup_json, s.once, s.deadline
		FROM subscriptions s
		WHERE NOT EXISTS (SELECT 1 FROM subscription_revisions r WHERE r.subscription_id = s.id)
	`)
	if err != nil {
		return fmt.Errorf("failed to enumerate subscriptions needing revisions: %w", err)
	}

	type pending struct {
		id          string
		ownerID     string
		appID       string
		channel     string
		filters     string
		notify      int
		behaviors   string
		instruction string
		enabled     int
		revision    int
		setup       string
		once        int
		deadline    string
		effectiveAt time.Time
	}

	var seed []pending
	for rows.Next() {
		var p pending
		var createdAt, enabledAt time.Time
		var channel, setup, behaviors, deadline sql.NullString
		if err := rows.Scan(&p.id, &p.ownerID, &p.appID, &channel, &p.filters, &p.notify, &behaviors, &p.instruction, &p.enabled, &createdAt, &enabledAt, &p.revision, &setup, &p.once, &deadline); err != nil {
			rows.Close()
			return fmt.Errorf("failed to scan subscription needing revision: %w", err)
		}
		p.channel = channel.String
		p.behaviors = behaviors.String
		if p.behaviors == "" {
			p.behaviors = "[]"
		}
		if p.revision <= 0 {
			p.revision = 1
		}
		if setup.Valid {
			p.setup = setup.String
		}
		if deadline.Valid {
			p.deadline = deadline.String
		}

		// The enable time is the historical boundary. A never-enabled subscription
		// keeps a zero enable time, so fall back to creation time rather than year 1.
		effectiveAt := enabledAt
		if effectiveAt.IsZero() {
			effectiveAt = createdAt
		}
		if effectiveAt.IsZero() {
			effectiveAt = time.Now().UTC()
		}
		p.effectiveAt = effectiveAt

		seed = append(seed, p)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return fmt.Errorf("failed to enumerate subscriptions needing revisions: %w", err)
	}
	rows.Close()

	if len(seed) == 0 {
		return nil
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to begin subscription revision migration: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	for _, p := range seed {
		var channelArg, setupArg, deadlineArg any
		if p.channel != "" {
			channelArg = p.channel
		}
		if p.setup != "" {
			setupArg = p.setup
		}
		if p.deadline != "" {
			deadlineArg = p.deadline
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT OR IGNORE INTO subscription_revisions (subscription_id, revision, owner_id, app_id, channel, filters_json, notify, behaviors_json, instruction, enabled, once, deadline, setup_json, effective_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		`, p.id, p.revision, p.ownerID, p.appID, channelArg, p.filters, p.notify, p.behaviors, p.instruction, p.enabled, p.once, deadlineArg, setupArg, p.effectiveAt); err != nil {
			return fmt.Errorf("failed to seed revision for subscription %s: %w", p.id, err)
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit subscription revision migration: %w", err)
	}
	return nil
}

// migrateSubscriptionMessagePaths migrates active subscriptions for message apps
// (agent_message and inbox) from the legacy data.content / data.title filter paths
// to the canonical data.message.content / data.message.title paths.
//
// Historical revisions in subscription_revisions are preserved verbatim so past
// events evaluated during recovery continue to match against their original rules.
// A new revision is appended for each migrated subscription with effective_at set to
// now, matching only future events.
func migrateSubscriptionMessagePaths(ctx context.Context, db *sql.DB) error {
	rows, err := db.QueryContext(ctx, `
		SELECT s.id, s.owner_id, s.app_id, s.channel, s.filters_json, s.notify, s.behaviors_json, s.instruction, s.enabled, s.revision, s.setup_json, s.once, s.deadline, s.budget_json
		FROM subscriptions s
		WHERE s.app_id IN ('agent_message', 'inbox')
	`)
	if err != nil {
		return fmt.Errorf("failed to query subscriptions for message path migration: %w", err)
	}

	type subMigration struct {
		id          string
		ownerID     string
		appID       string
		channel     sql.NullString
		notify      int
		behaviors   sql.NullString
		instruction string
		enabled     int
		revision    int
		setupJSON   sql.NullString
		once        int
		deadline    sql.NullString
		budgetJSON  sql.NullString
		newFilters  string
	}

	var migrations []subMigration
	for rows.Next() {
		var m subMigration
		var rawFilters string
		if err := rows.Scan(&m.id, &m.ownerID, &m.appID, &m.channel, &rawFilters, &m.notify, &m.behaviors, &m.instruction, &m.enabled, &m.revision, &m.setupJSON, &m.once, &m.deadline, &m.budgetJSON); err != nil {
			rows.Close()
			return fmt.Errorf("failed to scan subscription for message path migration: %w", err)
		}
		var conds []model.Condition
		if err := json.Unmarshal([]byte(rawFilters), &conds); err != nil {
			continue
		}
		changed := false
		for i := range conds {
			if conds[i].Path == "data.content" {
				conds[i].Path = "data.message.content"
				changed = true
			} else if conds[i].Path == "data.title" {
				conds[i].Path = "data.message.title"
				changed = true
			}
		}
		if changed {
			newBytes, err := json.Marshal(conds)
			if err != nil {
				rows.Close()
				return fmt.Errorf("failed to marshal migrated conditions: %w", err)
			}
			m.newFilters = string(newBytes)
			migrations = append(migrations, m)
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return fmt.Errorf("failed during subscription migration iteration: %w", err)
	}
	rows.Close()

	if len(migrations) == 0 {
		return nil
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to begin tx for subscription message path migration: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	now := time.Now().UTC()
	for _, m := range migrations {
		newRev := m.revision + 1
		if _, err := tx.ExecContext(ctx, `UPDATE subscriptions SET revision = ?, filters_json = ? WHERE id = ?`, newRev, m.newFilters, m.id); err != nil {
			return fmt.Errorf("failed to update subscription %s: %w", m.id, err)
		}
		var channelArg, setupArg, deadlineArg, budgetArg any
		if m.channel.Valid {
			channelArg = m.channel.String
		}
		if m.setupJSON.Valid {
			setupArg = m.setupJSON.String
		}
		if m.deadline.Valid {
			deadlineArg = m.deadline.String
		}
		if m.budgetJSON.Valid && m.budgetJSON.String != "" {
			budgetArg = m.budgetJSON.String
		}
		behaviors := m.behaviors.String
		if behaviors == "" {
			behaviors = "[]"
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO subscription_revisions (subscription_id, revision, owner_id, app_id, channel, filters_json, notify, behaviors_json, instruction, enabled, once, deadline, setup_json, budget_json, effective_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		`, m.id, newRev, m.ownerID, m.appID, channelArg, m.newFilters, m.notify, behaviors, m.instruction, m.enabled, m.once, deadlineArg, setupArg, budgetArg, now); err != nil {
			return fmt.Errorf("failed to insert migrated revision for %s: %w", m.id, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit subscription message path migration: %w", err)
	}
	return nil
}
