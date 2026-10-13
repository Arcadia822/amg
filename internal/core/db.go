package core

import (
	"database/sql"
	"fmt"
)

func initSchema(db *sql.DB) error {
	schema := `
	CREATE TABLE IF NOT EXISTS subscribers (
		id TEXT PRIMARY KEY,
		kind TEXT NOT NULL,
		title TEXT NOT NULL,
		harness TEXT NOT NULL,
		workspace TEXT NOT NULL,
		status TEXT NOT NULL,
		connected INTEGER NOT NULL DEFAULT 1,
		created_at TIMESTAMP NOT NULL,
		settings_json TEXT,
		trigger_id TEXT
	);

	CREATE TABLE IF NOT EXISTS persistent_rules (
		id TEXT PRIMARY KEY,
		agent_id TEXT NOT NULL,
		app_id TEXT NOT NULL,
		conditions_json TEXT NOT NULL,
		instruction TEXT NOT NULL,
		enabled INTEGER NOT NULL DEFAULT 1,
		created_at TIMESTAMP NOT NULL,
		enabled_at TIMESTAMP NOT NULL,
		revision INTEGER NOT NULL DEFAULT 1
	);

	CREATE TABLE IF NOT EXISTS rule_revisions (
		rule_id TEXT NOT NULL,
		revision INTEGER NOT NULL,
		agent_id TEXT NOT NULL,
		app_id TEXT NOT NULL,
		conditions_json TEXT NOT NULL,
		instruction TEXT NOT NULL,
		enabled INTEGER NOT NULL,
		effective_at TIMESTAMP NOT NULL,
		PRIMARY KEY (rule_id, revision)
	);

	CREATE TABLE IF NOT EXISTS subscriptions (
		id TEXT PRIMARY KEY,
		session_id TEXT NOT NULL,
		app_id TEXT NOT NULL,
		channel TEXT,
		conditions_json TEXT NOT NULL,
		notify INTEGER NOT NULL DEFAULT 0,
		behaviors_json TEXT,
		created_at TIMESTAMP NOT NULL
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
		source_json TEXT NOT NULL
	);

	CREATE TABLE IF NOT EXISTS event_states (
		subscriber_id TEXT NOT NULL,
		event_id TEXT NOT NULL,
		seen INTEGER NOT NULL DEFAULT 0,
		badge_cleared INTEGER NOT NULL DEFAULT 0,
		notification_cleared INTEGER NOT NULL DEFAULT 0,
		notification_replaced INTEGER NOT NULL DEFAULT 0,
		notify INTEGER NOT NULL DEFAULT 0,
		PRIMARY KEY (subscriber_id, event_id)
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

	CREATE TABLE IF NOT EXISTS triggers (
		id TEXT PRIMARY KEY,
		event_id TEXT NOT NULL,
		rule_id TEXT NOT NULL,
		agent_id TEXT NOT NULL,
		settings_json TEXT NOT NULL,
		summary_json TEXT NOT NULL,
		instruction TEXT NOT NULL,
		status TEXT NOT NULL,
		session_id TEXT,
		error TEXT,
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

	CREATE UNIQUE INDEX IF NOT EXISTS idx_events_dedup ON events(app_id, dedup_key) WHERE dedup_key != '';
	CREATE UNIQUE INDEX IF NOT EXISTS idx_triggers_event_rule ON triggers(event_id, rule_id);
	CREATE INDEX IF NOT EXISTS idx_events_app_seq ON events(app_id, seq);
	CREATE INDEX IF NOT EXISTS idx_events_received ON events(received_at);
	CREATE INDEX IF NOT EXISTS idx_event_states_sub ON event_states(subscriber_id, event_id);
	CREATE INDEX IF NOT EXISTS idx_notifications_sub ON notifications(subscriber_id);
	CREATE INDEX IF NOT EXISTS idx_notifications_merge ON notifications(subscriber_id, app_id, merge_key) WHERE merge_key != '';
	CREATE INDEX IF NOT EXISTS idx_subscriptions_sess ON subscriptions(session_id);
	CREATE INDEX IF NOT EXISTS idx_rules_agent ON persistent_rules(agent_id);
	CREATE INDEX IF NOT EXISTS idx_rule_revisions_lookup ON rule_revisions(app_id, effective_at);
	CREATE INDEX IF NOT EXISTS idx_behavior_results_sub ON behavior_results(subscriber_id, event_id);
	`

	if _, err := db.Exec(schema); err != nil {
		return fmt.Errorf("execute schema error: %w", err)
	}
	return nil
}
