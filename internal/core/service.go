package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/arcadia/amg/internal/model"
	nats "github.com/nats-io/nats.go"
)

type launchTask struct {
	trigger model.Trigger
	req     model.LaunchRequest
}

type notifyTask struct {
	sessionID    string
	notification model.Notification
}

type dispatchTask struct {
	point        string
	subscriberID string
	behaviorIDs  []string
	event        model.Event
	notification *model.Notification
}

func (s *Service) dispatchAndIndexTx(ctx context.Context, tx *sql.Tx, jsSeq uint64, event model.Event, cutoff time.Time) ([]notifyTask, []dispatchTask, []launchTask, error) {
	if event.DedupKey != "" {
		_, err := tx.ExecContext(ctx, `
			DELETE FROM event_states WHERE event_id IN (SELECT id FROM events WHERE app_id = ? AND dedup_key = ? AND received_at < ?);
			DELETE FROM notifications WHERE event_id IN (SELECT id FROM events WHERE app_id = ? AND dedup_key = ? AND received_at < ?);
			DELETE FROM triggers WHERE event_id IN (SELECT id FROM events WHERE app_id = ? AND dedup_key = ? AND received_at < ?);
			DELETE FROM events WHERE app_id = ? AND dedup_key = ? AND received_at < ?;
		`, event.AppID, event.DedupKey, cutoff,
			event.AppID, event.DedupKey, cutoff,
			event.AppID, event.DedupKey, cutoff,
			event.AppID, event.DedupKey, cutoff)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("failed to clean expired dedup rows: %w", err)
		}
	}

	summaryBytes, err := json.Marshal(event.Summary)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to marshal summary: %w", err)
	}
	sourceBytes, err := json.Marshal(event.Source)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to marshal source: %w", err)
	}

	_, err = tx.ExecContext(ctx, `
		INSERT INTO events (js_seq, id, app_id, type, channel, dedup_key, merge_key, occurred_at, received_at, summary_json, source_json)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, jsSeq, event.ID, event.AppID, event.Type, event.Channel, event.DedupKey, event.MergeKey,
		event.OccurredAt, event.ReceivedAt, string(summaryBytes), string(sourceBytes))
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to insert event: %w", err)
	}

	type sessionRow struct {
		id string
	}
	sessRows, err := tx.QueryContext(ctx, `SELECT id FROM subscribers WHERE kind = 'session' AND status != 'ended'`)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to query active sessions: %w", err)
	}
	var sessions []sessionRow
	for sessRows.Next() {
		var row sessionRow
		if err := sessRows.Scan(&row.id); err != nil {
			sessRows.Close()
			return nil, nil, nil, fmt.Errorf("failed to scan session row: %w", err)
		}
		sessions = append(sessions, row)
	}
	if err := sessRows.Err(); err != nil {
		sessRows.Close()
		return nil, nil, nil, fmt.Errorf("session rows error: %w", err)
	}
	sessRows.Close()

	var targetSession string
	if event.AppID == "agent_message" && len(event.Data) > 0 {
		var d map[string]any
		if err := json.Unmarshal(event.Data, &d); err == nil {
			if t, ok := d["target"].(string); ok {
				targetSession = t
			}
		}
	}

	type subRow struct {
		channel    string
		conditions []model.Condition
		notify     bool
		behaviors  []string
	}

	var notifyTasks []notifyTask
	var dispatchTasks []dispatchTask

	for _, sess := range sessions {
		isDirect := event.AppID == "agent_message" && targetSession != "" && targetSession == sess.id

		qRows, err := tx.QueryContext(ctx, `
			SELECT channel, conditions_json, notify, behaviors_json
			FROM subscriptions
			WHERE session_id = ? AND (app_id = ? OR app_id = '')
		`, sess.id, event.AppID)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("failed to query subscriptions for %s: %w", sess.id, err)
		}

		var subs []subRow
		for qRows.Next() {
			var ch sql.NullString
			var condJSON, behavJSON string
			var notifyInt int
			if err := qRows.Scan(&ch, &condJSON, &notifyInt, &behavJSON); err != nil {
				qRows.Close()
				return nil, nil, nil, fmt.Errorf("failed to scan subscription: %w", err)
			}
			var conds []model.Condition
			_ = json.Unmarshal([]byte(condJSON), &conds)
			var behavs []string
			_ = json.Unmarshal([]byte(behavJSON), &behavs)
			subs = append(subs, subRow{
				channel:    ch.String,
				conditions: conds,
				notify:     notifyInt != 0,
				behaviors:  behavs,
			})
		}
		if err := qRows.Err(); err != nil {
			qRows.Close()
			return nil, nil, nil, fmt.Errorf("subscription rows error: %w", err)
		}
		qRows.Close()

		matched := isDirect
		notify := false
		var behaviors []string

		for _, sub := range subs {
			if !matchChannel(sub.channel, event.Channel) {
				continue
			}
			condMatch, _ := MatchesConditions(event, sub.conditions)
			if condMatch {
				matched = true
				if sub.notify {
					notify = true
				}
				behaviors = append(behaviors, sub.behaviors...)
			}
		}

		if matched {
			notifyInt := 0
			if notify {
				notifyInt = 1
			}
			_, err = tx.ExecContext(ctx, `
				INSERT INTO event_states (subscriber_id, event_id, seen, badge_cleared, notification_cleared, notification_replaced, notify)
				VALUES (?, ?, 0, 0, 0, 0, ?)
				ON CONFLICT(subscriber_id, event_id) DO UPDATE SET notify = max(notify, excluded.notify)
			`, sess.id, event.ID, notifyInt)
			if err != nil {
				return nil, nil, nil, fmt.Errorf("failed to insert event state: %w", err)
			}

			if notify {
				if event.MergeKey != "" {
					var oldEventID string
					errMerge := tx.QueryRowContext(ctx, `
						SELECT event_id FROM notifications WHERE subscriber_id = ? AND app_id = ? AND merge_key = ?
					`, sess.id, event.AppID, event.MergeKey).Scan(&oldEventID)
					if errMerge == nil && oldEventID != "" {
						_, err = tx.ExecContext(ctx, `
							UPDATE event_states SET notification_replaced = 1 WHERE subscriber_id = ? AND event_id = ?
						`, sess.id, oldEventID)
						if err != nil {
							return nil, nil, nil, fmt.Errorf("failed to update old notification state: %w", err)
						}
						_, err = tx.ExecContext(ctx, `
							DELETE FROM notifications WHERE subscriber_id = ? AND app_id = ? AND merge_key = ?
						`, sess.id, event.AppID, event.MergeKey)
						if err != nil {
							return nil, nil, nil, fmt.Errorf("failed to delete replaced notification: %w", err)
						}
					}
				}

				notifID := generateID("notif")
				_, err = tx.ExecContext(ctx, `
					INSERT INTO notifications (id, subscriber_id, event_id, app_id, summary_json, received_at, merge_key)
					VALUES (?, ?, ?, ?, ?, ?, ?)
				`, notifID, sess.id, event.ID, event.AppID, string(summaryBytes), event.ReceivedAt, event.MergeKey)
				if err != nil {
					return nil, nil, nil, fmt.Errorf("failed to insert notification: %w", err)
				}

				notif := &model.Notification{
					ID:         notifID,
					EventID:    event.ID,
					AppID:      event.AppID,
					Summary:    event.Summary,
					ReceivedAt: event.ReceivedAt,
				}
				notifyTasks = append(notifyTasks, notifyTask{sessionID: sess.id, notification: *notif})

				if len(behaviors) > 0 {
					dispatchTasks = append(dispatchTasks, dispatchTask{
						point:        "notification",
						subscriberID: sess.id,
						behaviorIDs:  behaviors,
						event:        event,
						notification: notif,
					})
				}
			} else {
				if len(behaviors) > 0 {
					dispatchTasks = append(dispatchTasks, dispatchTask{
						point:        "subscription_match",
						subscriberID: sess.id,
						behaviorIDs:  behaviors,
						event:        event,
						notification: nil,
					})
				}
			}
		}
	}

	type ruleRow struct {
		id          string
		agentID     string
		conditions  []model.Condition
		instruction string
	}
	rRows, err := tx.QueryContext(ctx, `
		SELECT id, agent_id, conditions_json, instruction
		FROM persistent_rules
		WHERE enabled = 1 AND app_id = ? AND enabled_at <= ?
	`, event.AppID, event.ReceivedAt)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to query persistent rules: %w", err)
	}

	var rules []ruleRow
	for rRows.Next() {
		var row ruleRow
		var condJSON string
		if err := rRows.Scan(&row.id, &row.agentID, &condJSON, &row.instruction); err != nil {
			rRows.Close()
			return nil, nil, nil, fmt.Errorf("failed to scan rule: %w", err)
		}
		_ = json.Unmarshal([]byte(condJSON), &row.conditions)
		rules = append(rules, row)
	}
	if err := rRows.Err(); err != nil {
		rRows.Close()
		return nil, nil, nil, fmt.Errorf("rule rows error: %w", err)
	}
	rRows.Close()

	var launchTasks []launchTask

	for _, rule := range rules {
		condMatch, _ := MatchesConditions(event, rule.conditions)
		if !condMatch {
			continue
		}

		_, err = tx.ExecContext(ctx, `
			INSERT OR IGNORE INTO event_states (subscriber_id, event_id, seen, badge_cleared, notification_cleared, notification_replaced, notify)
			VALUES (?, ?, 0, 0, 0, 0, 0)
		`, rule.agentID, event.ID)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("failed to insert agent event state: %w", err)
		}

		var existingTrgID string
		errTrg := tx.QueryRowContext(ctx, `SELECT id FROM triggers WHERE event_id = ? AND rule_id = ?`, event.ID, rule.id).Scan(&existingTrgID)
		if errTrg == nil && existingTrgID != "" {
			continue
		}

		var settingsJSON string
		var settings model.AgentSettings
		_ = tx.QueryRowContext(ctx, `SELECT settings_json FROM subscribers WHERE id = ?`, rule.agentID).Scan(&settingsJSON)
		if settingsJSON != "" {
			_ = json.Unmarshal([]byte(settingsJSON), &settings)
		}

		trgID := generateID("trg")
		settingsBytes, _ := json.Marshal(settings)

		_, err = tx.ExecContext(ctx, `
			INSERT INTO triggers (id, event_id, rule_id, agent_id, settings_json, summary_json, instruction, status, created_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, 'launching', ?)
		`, trgID, event.ID, rule.id, rule.agentID, string(settingsBytes), string(summaryBytes), rule.instruction, time.Now().UTC())
		if err != nil {
			return nil, nil, nil, fmt.Errorf("failed to insert trigger record: %w", err)
		}

		launchTasks = append(launchTasks, launchTask{
			trigger: model.Trigger{
				ID:          trgID,
				EventID:     event.ID,
				RuleID:      rule.id,
				AgentID:     rule.agentID,
				Settings:    settings,
				Summary:     event.Summary,
				Instruction: rule.instruction,
				Status:      "launching",
				CreatedAt:   time.Now().UTC(),
			},
			req: model.LaunchRequest{
				TriggerID:   trgID,
				EventID:     event.ID,
				AgentID:     rule.agentID,
				Settings:    settings,
				Summary:     event.Summary,
				Instruction: rule.instruction,
			},
		})
	}

	return notifyTasks, dispatchTasks, launchTasks, nil
}

func (s *Service) Ingest(ctx context.Context, event model.Event) (model.Event, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return event, ErrClosed
	}

	if s.catalog != nil && event.AppID != "" {
		normalized, err := s.catalog.Normalize(event.AppID, event)
		if err != nil {
			s.mu.Unlock()
			return event, fmt.Errorf("normalize failed: %w", err)
		}
		event = normalized
	}

	event.ReceivedAt = time.Now().UTC()
	if event.ID == "" {
		event.ID = generateID("evt")
	}
	if event.OccurredAt.IsZero() {
		event.OccurredAt = event.ReceivedAt
	}

	cutoff := time.Now().UTC().Add(-s.retention)

	if event.DedupKey != "" {
		var existing model.Event
		var summaryJSON, sourceJSON string
		var jsSeq uint64
		err := s.db.QueryRowContext(ctx, `
			SELECT id, app_id, type, channel, dedup_key, merge_key, occurred_at, received_at, summary_json, source_json, js_seq
			FROM events
			WHERE app_id = ? AND dedup_key = ? AND received_at >= ?
		`, event.AppID, event.DedupKey, cutoff).Scan(
			&existing.ID, &existing.AppID, &existing.Type, &existing.Channel,
			&existing.DedupKey, &existing.MergeKey, &existing.OccurredAt,
			&existing.ReceivedAt, &summaryJSON, &sourceJSON, &jsSeq,
		)
		if err == nil {
			_ = json.Unmarshal([]byte(summaryJSON), &existing.Summary)
			_ = json.Unmarshal([]byte(sourceJSON), &existing.Source)
			rawMsg, jsErr := s.js.GetMsg("AMG_EVENTS", jsSeq)
			if jsErr != nil {
				s.mu.Unlock()
				return event, fmt.Errorf("failed to fetch deduplicated event payload from jetstream: %w", jsErr)
			}
			var fullEvt model.Event
			if unmarshalErr := json.Unmarshal(rawMsg.Data, &fullEvt); unmarshalErr != nil {
				s.mu.Unlock()
				return event, fmt.Errorf("failed to unmarshal deduplicated event payload: %w", unmarshalErr)
			}
			existing.Data = fullEvt.Data
			s.mu.Unlock()
			return existing, nil
		} else if !errors.Is(err, sql.ErrNoRows) {
			s.mu.Unlock()
			return event, fmt.Errorf("failed to query dedup: %w", err)
		}
	}

	subj := fmt.Sprintf("amg.events.%s.%s", event.AppID, event.Type)
	msg := nats.NewMsg(subj)
	msgBytes, err := json.Marshal(event)
	if err != nil {
		s.mu.Unlock()
		return event, fmt.Errorf("failed to marshal event: %w", err)
	}
	msg.Data = msgBytes
	if event.DedupKey != "" {
		msg.Header.Set("Nats-Msg-Id", fmt.Sprintf("%s:%s", event.AppID, event.DedupKey))
	} else {
		msg.Header.Set("Nats-Msg-Id", fmt.Sprintf("%s:%s", event.AppID, event.ID))
	}

	pubAck, err := s.js.PublishMsg(msg)
	if err != nil {
		s.mu.Unlock()
		return event, fmt.Errorf("jetstream publish failed: %w", err)
	}

	if pubAck.Duplicate {
		rawMsg, jsErr := s.js.GetMsg("AMG_EVENTS", pubAck.Sequence)
		if jsErr != nil {
			s.mu.Unlock()
			return event, fmt.Errorf("failed to fetch duplicate pubAck original payload: %w", jsErr)
		}
		var origEvt model.Event
		if unmarshalErr := json.Unmarshal(rawMsg.Data, &origEvt); unmarshalErr != nil {
			s.mu.Unlock()
			return event, fmt.Errorf("failed to unmarshal duplicate pubAck original payload: %w", unmarshalErr)
		}
		s.mu.Unlock()
		return origEvt, nil
	}

	jsSeq := pubAck.Sequence

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		s.mu.Unlock()
		return event, fmt.Errorf("failed to begin ingest tx: %w", err)
	}

	notifyTasks, dispatchTasks, launchTasks, err := s.dispatchAndIndexTx(ctx, tx, jsSeq, event, cutoff)
	if err != nil {
		_ = tx.Rollback()
		s.mu.Unlock()
		return event, err
	}

	if err := tx.Commit(); err != nil {
		s.mu.Unlock()
		return event, fmt.Errorf("failed to commit ingest tx: %w", err)
	}

	s.mu.Unlock()

	for _, task := range notifyTasks {
		s.notifyWaiters(task.sessionID, &task.notification)
		if s.launcher != nil {
			_ = s.launcher.Notify(ctx, task.sessionID, task.notification)
		}
	}

	for _, task := range dispatchTasks {
		if s.catalog != nil {
			_ = s.catalog.Dispatch(ctx, model.BehaviorEvent{
				Point:        task.point,
				SubscriberID: task.subscriberID,
				BehaviorIDs:  task.behaviorIDs,
				Event:        task.event,
				Notification: task.notification,
			})
		}
	}

	for _, task := range launchTasks {
		if s.launcher != nil {
			go func(t launchTask) {
				res, launchErr := s.launcher.Launch(context.Background(), t.req)
				s.mu.Lock()
				defer s.mu.Unlock()
				if launchErr != nil {
					_, _ = s.db.Exec(`UPDATE triggers SET status = 'failed', error = ? WHERE id = ? AND status = 'launching'`, launchErr.Error(), t.trigger.ID)
				} else {
					_, _ = s.db.Exec(`UPDATE triggers SET status = 'started', session_id = ? WHERE id = ? AND status = 'launching'`, res.SessionID, t.trigger.ID)
				}
			}(task)
		}
	}

	return event, nil
}

func (s *Service) RegisterSession(ctx context.Context, sub model.Subscriber) (model.Subscriber, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return sub, ErrClosed
	}

	if sub.ID == "" {
		sub.ID = generateID("sess")
	}
	sub.Kind = "session"
	sub.Status = "active"
	sub.Connected = true
	if sub.CreatedAt.IsZero() {
		sub.CreatedAt = time.Now().UTC()
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return sub, fmt.Errorf("failed to begin register session tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if sub.TriggerID != "" {
		var eventID string
		err := tx.QueryRowContext(ctx, `SELECT event_id FROM triggers WHERE id = ?`, sub.TriggerID).Scan(&eventID)
		if err == nil && eventID != "" {
			_, err = tx.ExecContext(ctx, `UPDATE triggers SET session_id = ?, status = 'started' WHERE id = ?`, sub.ID, sub.TriggerID)
			if err != nil {
				return sub, fmt.Errorf("failed to link trigger session: %w", err)
			}
			_, err = tx.ExecContext(ctx, `
				INSERT OR IGNORE INTO event_states (subscriber_id, event_id, seen, badge_cleared, notification_cleared, notification_replaced, notify)
				VALUES (?, ?, 0, 0, 0, 0, 0)
			`, sub.ID, eventID)
			if err != nil {
				return sub, fmt.Errorf("failed to link event state to triggered session: %w", err)
			}
		}
	}

	settingsJSON := ""
	if sub.Settings != nil {
		b, err := json.Marshal(sub.Settings)
		if err != nil {
			return sub, fmt.Errorf("failed to marshal settings: %w", err)
		}
		settingsJSON = string(b)
	}

	_, err = tx.ExecContext(ctx, `
		INSERT INTO subscribers (id, kind, title, harness, workspace, status, connected, created_at, settings_json, trigger_id)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			status = excluded.status,
			connected = excluded.connected,
			title = excluded.title,
			workspace = excluded.workspace,
			trigger_id = excluded.trigger_id
	`, sub.ID, sub.Kind, sub.Title, sub.Harness, sub.Workspace, sub.Status, 1, sub.CreatedAt, settingsJSON, sub.TriggerID)
	if err != nil {
		return sub, fmt.Errorf("failed to register session: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return sub, fmt.Errorf("failed to commit register session tx: %w", err)
	}

	return sub, nil
}

func (s *Service) EndSession(ctx context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}

	var status string
	err := s.db.QueryRowContext(ctx, `SELECT status FROM subscribers WHERE id = ?`, id).Scan(&status)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrSessionNotFound
		}
		return err
	}
	if status == "ended" {
		return ErrAlreadyEnded
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to begin end session tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	_, err = tx.ExecContext(ctx, `UPDATE subscribers SET status = 'ended', connected = 0 WHERE id = ?`, id)
	if err != nil {
		return fmt.Errorf("failed to end session: %w", err)
	}

	_, err = tx.ExecContext(ctx, `DELETE FROM subscriptions WHERE session_id = ?`, id)
	if err != nil {
		return fmt.Errorf("failed to remove subscriptions on session end: %w", err)
	}

	return tx.Commit()
}

func (s *Service) PutAgent(ctx context.Context, sub model.Subscriber, settings model.AgentSettings) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}

	if sub.ID == "" {
		sub.ID = generateID("agent")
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

func (s *Service) PutRule(ctx context.Context, rule model.PersistentRule) (model.PersistentRule, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return rule, ErrClosed
	}

	if s.catalog != nil {
		if err := s.catalog.Validate(rule.AppID, rule.Conditions); err != nil {
			return rule, err
		}
	}

	if rule.ID == "" {
		rule.ID = generateID("prule")
	}
	if rule.CreatedAt.IsZero() {
		rule.CreatedAt = time.Now().UTC()
	}
	if rule.Enabled && rule.EnabledAt.IsZero() {
		rule.EnabledAt = time.Now().UTC()
	}

	condBytes, err := json.Marshal(rule.Conditions)
	if err != nil {
		return rule, fmt.Errorf("failed to marshal conditions: %w", err)
	}

	enabledInt := 0
	if rule.Enabled {
		enabledInt = 1
	}

	_, err = s.db.ExecContext(ctx, `
		INSERT INTO persistent_rules (id, agent_id, app_id, conditions_json, instruction, enabled, created_at, enabled_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			conditions_json = excluded.conditions_json,
			instruction = excluded.instruction,
			enabled = excluded.enabled,
			enabled_at = excluded.enabled_at
	`, rule.ID, rule.AgentID, rule.AppID, string(condBytes), rule.Instruction, enabledInt, rule.CreatedAt, rule.EnabledAt)

	if err != nil {
		return rule, fmt.Errorf("failed to put rule: %w", err)
	}
	return rule, nil
}

func (s *Service) DeleteRule(ctx context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	_, err := s.db.ExecContext(ctx, `DELETE FROM persistent_rules WHERE id = ?`, id)
	if err != nil {
		return fmt.Errorf("failed to delete rule: %w", err)
	}
	return nil
}

func (s *Service) Subscribers(ctx context.Context) ([]model.Subscriber, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}

	rows, err := s.db.QueryContext(ctx, `SELECT id, kind, title, harness, workspace, status, connected, created_at, settings_json, trigger_id FROM subscribers ORDER BY created_at ASC`)
	if err != nil {
		return nil, fmt.Errorf("failed to query subscribers: %w", err)
	}

	var result []model.Subscriber
	for rows.Next() {
		var sub model.Subscriber
		var connectedInt int
		var settingsJSON, triggerID sql.NullString
		if err := rows.Scan(&sub.ID, &sub.Kind, &sub.Title, &sub.Harness, &sub.Workspace, &sub.Status, &connectedInt, &sub.CreatedAt, &settingsJSON, &triggerID); err != nil {
			rows.Close()
			return nil, fmt.Errorf("failed to scan subscriber: %w", err)
		}
		sub.Connected = connectedInt != 0
		if triggerID.Valid {
			sub.TriggerID = triggerID.String
		}
		if settingsJSON.Valid && settingsJSON.String != "" {
			var settings model.AgentSettings
			if json.Unmarshal([]byte(settingsJSON.String), &settings) == nil {
				sub.Settings = &settings
			}
		}
		result = append(result, sub)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, fmt.Errorf("subscribers rows error: %w", err)
	}
	rows.Close()

	return result, nil
}

func (s *Service) Rules(ctx context.Context, subscriberID string) ([]model.PersistentRule, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}

	query := `SELECT id, agent_id, app_id, conditions_json, instruction, enabled, created_at, enabled_at FROM persistent_rules`
	var args []any
	if subscriberID != "" {
		query += ` WHERE agent_id = ?`
		args = append(args, subscriberID)
	}
	query += ` ORDER BY created_at ASC`

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to query rules: %w", err)
	}

	var result []model.PersistentRule
	for rows.Next() {
		var rule model.PersistentRule
		var condJSON string
		var enabledInt int
		if err := rows.Scan(&rule.ID, &rule.AgentID, &rule.AppID, &condJSON, &rule.Instruction, &enabledInt, &rule.CreatedAt, &rule.EnabledAt); err != nil {
			rows.Close()
			return nil, fmt.Errorf("failed to scan rule: %w", err)
		}
		rule.Enabled = enabledInt != 0
		_ = json.Unmarshal([]byte(condJSON), &rule.Conditions)
		result = append(result, rule)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, fmt.Errorf("rules rows error: %w", err)
	}
	rows.Close()

	return result, nil
}

func (s *Service) Subscriptions(ctx context.Context, subscriberID string) ([]model.Subscription, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}

	rows, err := s.db.QueryContext(ctx, `SELECT id, session_id, app_id, channel, conditions_json, notify, behaviors_json, created_at FROM subscriptions WHERE session_id = ? ORDER BY created_at ASC`, subscriberID)
	if err != nil {
		return nil, fmt.Errorf("failed to query subscriptions: %w", err)
	}

	var result []model.Subscription
	for rows.Next() {
		var sub model.Subscription
		var condJSON, behavJSON string
		var notifyInt int
		var ch sql.NullString
		if err := rows.Scan(&sub.ID, &sub.SessionID, &sub.AppID, &ch, &condJSON, &notifyInt, &behavJSON, &sub.CreatedAt); err != nil {
			rows.Close()
			return nil, fmt.Errorf("failed to scan subscription: %w", err)
		}
		if ch.Valid {
			sub.Channel = ch.String
		}
		sub.Notify = notifyInt != 0
		_ = json.Unmarshal([]byte(condJSON), &sub.Conditions)
		_ = json.Unmarshal([]byte(behavJSON), &sub.Behaviors)
		result = append(result, sub)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, fmt.Errorf("subscriptions rows error: %w", err)
	}
	rows.Close()

	return result, nil
}

func (s *Service) Subscribe(ctx context.Context, sessionID string, sub model.Subscription) (model.Subscription, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return sub, ErrClosed
	}

	if s.catalog != nil {
		if err := s.catalog.Validate(sub.AppID, sub.Conditions); err != nil {
			return sub, err
		}
	}

	if sub.ID == "" {
		sub.ID = generateID("sub")
	}
	sub.SessionID = sessionID
	if sub.CreatedAt.IsZero() {
		sub.CreatedAt = time.Now().UTC()
	}

	condBytes, err := json.Marshal(sub.Conditions)
	if err != nil {
		return sub, fmt.Errorf("failed to marshal conditions: %w", err)
	}
	behavBytes, err := json.Marshal(sub.Behaviors)
	if err != nil {
		return sub, fmt.Errorf("failed to marshal behaviors: %w", err)
	}
	notifyInt := 0
	if sub.Notify {
		notifyInt = 1
	}

	_, err = s.db.ExecContext(ctx, `
		INSERT INTO subscriptions (id, session_id, app_id, channel, conditions_json, notify, behaviors_json, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)
	`, sub.ID, sub.SessionID, sub.AppID, sub.Channel, string(condBytes), notifyInt, string(behavBytes), sub.CreatedAt)

	if err != nil {
		return sub, fmt.Errorf("failed to insert subscription: %w", err)
	}
	return sub, nil
}

func (s *Service) Unsubscribe(ctx context.Context, sessionID string, subscriptionID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	_, err := s.db.ExecContext(ctx, `DELETE FROM subscriptions WHERE session_id = ? AND id = ?`, sessionID, subscriptionID)
	if err != nil {
		return fmt.Errorf("failed to delete subscription: %w", err)
	}
	return nil
}

func (s *Service) Apps(ctx context.Context, subscriberID string) ([]model.AppBadge, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}

	cutoff := time.Now().UTC().Add(-s.retention)

	appMap := make(map[string]model.App)
	if s.catalog != nil {
		for _, a := range s.catalog.Apps() {
			appMap[a.ID] = a
		}
	}

	rows, err := s.db.QueryContext(ctx, `SELECT DISTINCT app_id FROM events WHERE received_at >= ?`, cutoff)
	if err != nil {
		return nil, fmt.Errorf("failed to query app IDs from events: %w", err)
	}
	for rows.Next() {
		var appID string
		if err := rows.Scan(&appID); err == nil {
			if _, ok := appMap[appID]; !ok {
				appMap[appID] = model.App{ID: appID, Name: appID, Enabled: true}
			}
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, fmt.Errorf("app rows error: %w", err)
	}
	rows.Close()

	var result []model.AppBadge
	for appID, app := range appMap {
		var unread int
		err := s.db.QueryRowContext(ctx, `
			SELECT count(*)
			FROM event_states es
			JOIN events e ON es.event_id = e.id
			WHERE es.subscriber_id = ? AND e.app_id = ? AND es.seen = 0 AND es.badge_cleared = 0 AND e.received_at >= ?
		`, subscriberID, appID, cutoff).Scan(&unread)
		if err != nil {
			return nil, fmt.Errorf("failed to count unread for app %s: %w", appID, err)
		}

		result = append(result, model.AppBadge{
			App:         app,
			UnreadCount: unread,
		})
	}

	return result, nil
}

func (s *Service) Events(ctx context.Context, subscriberID string, appID string, cursor string, limit int) (model.EventPage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return model.EventPage{}, ErrClosed
	}

	cutoff := time.Now().UTC().Add(-s.retention)

	if limit <= 0 {
		limit = 20
	}
	if limit > 100 {
		limit = 100
	}

	query := `
		SELECT e.seq, e.id, e.app_id, e.type, e.summary_json, e.received_at,
		       es.seen, es.badge_cleared, es.notification_cleared, es.notification_replaced, es.notify
		FROM events e
		JOIN event_states es ON e.id = es.event_id
		WHERE es.subscriber_id = ? AND e.app_id = ? AND e.received_at >= ?
	`
	var args []any
	args = append(args, subscriberID, appID, cutoff)

	if cursor != "" {
		seq, err := strconv.ParseInt(cursor, 10, 64)
		if err == nil {
			query += ` AND e.seq < ?`
			args = append(args, seq)
		}
	}

	query += ` ORDER BY e.seq DESC LIMIT ?`
	args = append(args, limit)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return model.EventPage{}, fmt.Errorf("failed to query events: %w", err)
	}

	var events []model.EventRow
	var lastSeq int64

	for rows.Next() {
		var seq int64
		var row model.EventRow
		var summaryJSON string
		var seen, badgeClr, notifClr, notifRep, notify int

		if err := rows.Scan(
			&seq, &row.ID, &row.AppID, &row.Type, &summaryJSON, &row.ReceivedAt,
			&seen, &badgeClr, &notifClr, &notifRep, &notify,
		); err != nil {
			rows.Close()
			return model.EventPage{}, fmt.Errorf("failed to scan event row: %w", err)
		}

		_ = json.Unmarshal([]byte(summaryJSON), &row.Summary)
		row.State = model.EventState{
			SubscriberID:         subscriberID,
			EventID:              row.ID,
			Seen:                 seen != 0,
			BadgeCleared:         badgeClr != 0,
			NotificationCleared:  notifClr != 0,
			NotificationReplaced: notifRep != 0,
			Notify:               notify != 0,
		}
		events = append(events, row)
		lastSeq = seq
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return model.EventPage{}, fmt.Errorf("events rows error: %w", err)
	}
	rows.Close()

	nextCursor := ""
	if len(events) == limit {
		nextCursor = strconv.FormatInt(lastSeq, 10)
	}

	return model.EventPage{
		Events:     events,
		NextCursor: nextCursor,
	}, nil
}

func (s *Service) Detail(ctx context.Context, subscriberID string, eventID string, markSeen bool) (model.EventDetail, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return model.EventDetail{}, ErrClosed
	}

	cutoff := time.Now().UTC().Add(-s.retention)

	var evt model.Event
	var summaryJSON, sourceJSON string
	var jsSeq uint64
	err := s.db.QueryRowContext(ctx, `
		SELECT js_seq, id, app_id, type, channel, dedup_key, merge_key, occurred_at, received_at, summary_json, source_json
		FROM events
		WHERE id = ? AND received_at >= ?
	`, eventID, cutoff).Scan(
		&jsSeq, &evt.ID, &evt.AppID, &evt.Type, &evt.Channel, &evt.DedupKey, &evt.MergeKey,
		&evt.OccurredAt, &evt.ReceivedAt, &summaryJSON, &sourceJSON,
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return model.EventDetail{}, ErrNotFound
		}
		return model.EventDetail{}, fmt.Errorf("failed to query event: %w", err)
	}
	_ = json.Unmarshal([]byte(summaryJSON), &evt.Summary)
	_ = json.Unmarshal([]byte(sourceJSON), &evt.Source)

	rawMsg, err := s.js.GetMsg("AMG_EVENTS", jsSeq)
	if err != nil {
		return model.EventDetail{}, fmt.Errorf("failed to read raw event from jetstream: %w", err)
	}
	var fullEvent model.Event
	if err := json.Unmarshal(rawMsg.Data, &fullEvent); err != nil {
		return model.EventDetail{}, fmt.Errorf("failed to unmarshal jetstream event data: %w", err)
	}
	evt.Data = fullEvent.Data

	var state model.EventState
	var seen, badgeClr, notifClr, notifRep, notify int
	errState := s.db.QueryRowContext(ctx, `
		SELECT seen, badge_cleared, notification_cleared, notification_replaced, notify
		FROM event_states
		WHERE subscriber_id = ? AND event_id = ?
	`, subscriberID, eventID).Scan(&seen, &badgeClr, &notifClr, &notifRep, &notify)

	if errState == nil {
		state = model.EventState{
			SubscriberID:         subscriberID,
			EventID:              eventID,
			Seen:                 seen != 0,
			BadgeCleared:         badgeClr != 0,
			NotificationCleared:  notifClr != 0,
			NotificationReplaced: notifRep != 0,
			Notify:               notify != 0,
		}
	} else {
		state = model.EventState{
			SubscriberID: subscriberID,
			EventID:      eventID,
		}
	}

	if markSeen {
		state.Seen = true
		state.NotificationCleared = true
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return model.EventDetail{}, fmt.Errorf("failed to begin mark seen tx: %w", err)
		}
		defer func() { _ = tx.Rollback() }()

		_, err = tx.ExecContext(ctx, `
			INSERT INTO event_states (subscriber_id, event_id, seen, badge_cleared, notification_cleared, notification_replaced, notify)
			VALUES (?, ?, 1, ?, 1, ?, ?)
			ON CONFLICT(subscriber_id, event_id) DO UPDATE SET seen = 1, notification_cleared = 1
		`, subscriberID, eventID, badgeClr, notifRep, notify)
		if err != nil {
			return model.EventDetail{}, fmt.Errorf("failed to update event state seen: %w", err)
		}

		_, err = tx.ExecContext(ctx, `DELETE FROM notifications WHERE subscriber_id = ? AND event_id = ?`, subscriberID, eventID)
		if err != nil {
			return model.EventDetail{}, fmt.Errorf("failed to delete notification on seen: %w", err)
		}

		if err := tx.Commit(); err != nil {
			return model.EventDetail{}, fmt.Errorf("failed to commit mark seen tx: %w", err)
		}
	}

	trgRows, errTrg := s.db.QueryContext(ctx, `
		SELECT id, event_id, rule_id, agent_id, settings_json, summary_json, instruction, status, session_id, error, created_at
		FROM triggers
		WHERE event_id = ?
	`, eventID)
	if errTrg != nil {
		return model.EventDetail{}, fmt.Errorf("failed to query triggers for event: %w", errTrg)
	}

	var triggers []model.Trigger
	for trgRows.Next() {
		var t model.Trigger
		var setJSON, sumJSON string
		var sessID, errStr sql.NullString
		if err := trgRows.Scan(&t.ID, &t.EventID, &t.RuleID, &t.AgentID, &setJSON, &sumJSON, &t.Instruction, &t.Status, &sessID, &errStr, &t.CreatedAt); err != nil {
			trgRows.Close()
			return model.EventDetail{}, fmt.Errorf("failed to scan trigger: %w", err)
		}
		_ = json.Unmarshal([]byte(setJSON), &t.Settings)
		_ = json.Unmarshal([]byte(sumJSON), &t.Summary)
		if sessID.Valid {
			t.SessionID = sessID.String
		}
		if errStr.Valid {
			t.Error = errStr.String
		}
		triggers = append(triggers, t)
	}
	if err := trgRows.Err(); err != nil {
		trgRows.Close()
		return model.EventDetail{}, fmt.Errorf("trigger rows error: %w", err)
	}
	trgRows.Close()

	return model.EventDetail{
		Event:    evt,
		State:    state,
		Triggers: triggers,
	}, nil
}

func (s *Service) Notifications(ctx context.Context, subscriberID string) ([]model.Notification, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}

	cutoff := time.Now().UTC().Add(-s.retention)

	rows, err := s.db.QueryContext(ctx, `
		SELECT n.id, n.event_id, n.app_id, n.summary_json, n.received_at
		FROM notifications n
		JOIN event_states es ON n.subscriber_id = es.subscriber_id AND n.event_id = es.event_id
		JOIN events e ON n.event_id = e.id
		WHERE n.subscriber_id = ? AND es.notification_cleared = 0 AND es.notification_replaced = 0 AND e.received_at >= ?
		ORDER BY n.received_at DESC
	`, subscriberID, cutoff)
	if err != nil {
		return nil, fmt.Errorf("failed to query notifications: %w", err)
	}

	var result []model.Notification
	for rows.Next() {
		var notif model.Notification
		var sumJSON string
		if err := rows.Scan(&notif.ID, &notif.EventID, &notif.AppID, &sumJSON, &notif.ReceivedAt); err != nil {
			rows.Close()
			return nil, fmt.Errorf("failed to scan notification: %w", err)
		}
		_ = json.Unmarshal([]byte(sumJSON), &notif.Summary)
		result = append(result, notif)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, fmt.Errorf("notification rows error: %w", err)
	}
	rows.Close()

	return result, nil
}

func (s *Service) Clear(ctx context.Context, subscriberID string, req model.ClearRequest) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to begin clear tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	switch req.Target {
	case "notifications":
		if req.EventID != "" {
			_, err := tx.ExecContext(ctx, `UPDATE event_states SET notification_cleared = 1 WHERE subscriber_id = ? AND event_id = ?`, subscriberID, req.EventID)
			if err != nil {
				return fmt.Errorf("failed to clear notification state: %w", err)
			}
			_, err = tx.ExecContext(ctx, `DELETE FROM notifications WHERE subscriber_id = ? AND event_id = ?`, subscriberID, req.EventID)
			if err != nil {
				return fmt.Errorf("failed to delete notification: %w", err)
			}
		} else if req.AppID != "" {
			_, err := tx.ExecContext(ctx, `
				UPDATE event_states SET notification_cleared = 1
				WHERE subscriber_id = ? AND event_id IN (SELECT id FROM events WHERE app_id = ?)
			`, subscriberID, req.AppID)
			if err != nil {
				return fmt.Errorf("failed to clear app notifications state: %w", err)
			}
			_, err = tx.ExecContext(ctx, `DELETE FROM notifications WHERE subscriber_id = ? AND app_id = ?`, subscriberID, req.AppID)
			if err != nil {
				return fmt.Errorf("failed to delete app notifications: %w", err)
			}
		} else {
			_, err := tx.ExecContext(ctx, `UPDATE event_states SET notification_cleared = 1 WHERE subscriber_id = ?`, subscriberID)
			if err != nil {
				return fmt.Errorf("failed to clear all notification states: %w", err)
			}
			_, err = tx.ExecContext(ctx, `DELETE FROM notifications WHERE subscriber_id = ?`, subscriberID)
			if err != nil {
				return fmt.Errorf("failed to delete all notifications: %w", err)
			}
		}
	case "badges":
		if req.AppID != "" {
			_, err := tx.ExecContext(ctx, `
				UPDATE event_states SET badge_cleared = 1
				WHERE subscriber_id = ? AND event_id IN (SELECT id FROM events WHERE app_id = ?)
			`, subscriberID, req.AppID)
			if err != nil {
				return fmt.Errorf("failed to clear app badges: %w", err)
			}
		} else {
			_, err := tx.ExecContext(ctx, `UPDATE event_states SET badge_cleared = 1 WHERE subscriber_id = ?`, subscriberID)
			if err != nil {
				return fmt.Errorf("failed to clear all badges: %w", err)
			}
		}
	default:
		return ErrInvalid
	}

	return tx.Commit()
}

func (s *Service) Wait(ctx context.Context, subscriberID string, timeout time.Duration) (*model.Notification, error) {
	ch := make(chan *model.Notification, 1)
	s.addWaiter(subscriberID, ch)
	defer s.removeWaiter(subscriberID, ch)

	if timeout <= 0 {
		timeout = 30 * time.Second
	}

	select {
	case notif, ok := <-ch:
		if !ok {
			return nil, ErrClosed
		}
		return notif, nil
	case <-time.After(timeout):
		return nil, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *Service) Triggers(ctx context.Context, subscriberID string) ([]model.Trigger, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}

	query := `SELECT id, event_id, rule_id, agent_id, settings_json, summary_json, instruction, status, session_id, error, created_at FROM triggers`
	var args []any
	if subscriberID != "" {
		query += ` WHERE agent_id = ? OR session_id = ?`
		args = append(args, subscriberID, subscriberID)
	}
	query += ` ORDER BY created_at DESC`

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to query triggers: %w", err)
	}

	var result []model.Trigger
	for rows.Next() {
		var t model.Trigger
		var setJSON, sumJSON string
		var sessID, errStr sql.NullString
		if err := rows.Scan(&t.ID, &t.EventID, &t.RuleID, &t.AgentID, &setJSON, &sumJSON, &t.Instruction, &t.Status, &sessID, &errStr, &t.CreatedAt); err != nil {
			rows.Close()
			return nil, fmt.Errorf("failed to scan trigger: %w", err)
		}
		_ = json.Unmarshal([]byte(setJSON), &t.Settings)
		_ = json.Unmarshal([]byte(sumJSON), &t.Summary)
		if sessID.Valid {
			t.SessionID = sessID.String
		}
		if errStr.Valid {
			t.Error = errStr.String
		}
		result = append(result, t)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, fmt.Errorf("triggers rows error: %w", err)
	}
	rows.Close()

	return result, nil
}

func (s *Service) Send(ctx context.Context, sessionID string, req model.SendRequest) (model.Event, error) {
	dataMap := map[string]any{
		"content": req.Content,
		"from":    sessionID,
	}
	if req.Target != "" {
		dataMap["target"] = req.Target
	}
	if len(req.Mentions) > 0 {
		dataMap["mentions"] = req.Mentions
	}

	dataBytes, err := json.Marshal(dataMap)
	if err != nil {
		return model.Event{}, fmt.Errorf("failed to marshal send request data: %w", err)
	}

	channel := req.Channel
	if channel == "" && req.Target != "" {
		channel = "direct"
	}

	evt := model.Event{
		ID:         generateID("evt"),
		AppID:      "agent_message",
		Type:       "message",
		Channel:    channel,
		DedupKey:   req.DedupKey,
		Summary:    model.Summary{Title: "Agent Message", Body: req.Content},
		Data:       json.RawMessage(dataBytes),
		Source:     model.Source{Platform: "agent", Verified: true},
		OccurredAt: time.Now().UTC(),
	}

	return s.Ingest(ctx, evt)
}
