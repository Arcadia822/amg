package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	nats "github.com/nats-io/nats.go"

	"github.com/arcadia/amg/internal/model"
)

// retiredEventApps are the App ids whose stored facts the FAC-23 cutover moves
// into the read-only historical archive. agent_message lost the direct/channel
// messaging surface to the Inbox default addresses; webhook lost its
// unmatched-request fallback role to the Unrecognized staging App. The list is
// a migration identity, not a live routing rule: after the move nothing writes
// these ids again.
var retiredEventApps = []string{"agent_message", "webhook"}

// historicalOriginal is the source identity an archived event preserves in
// data.original: the App, the event type and the real channel it arrived under.
// A channel event therefore stays a channel fact; it is never re-labelled as a
// direct Inbox target.
type historicalOriginal struct {
	AppID   string `json:"app_id"`
	Type    string `json:"type"`
	Channel string `json:"channel,omitempty"`
}

// historicalEnvelope is the data shape one archived event carries: the wrapped
// source identity plus the source payload verbatim. Nothing about the original
// payload is parsed, normalized or re-published as a new message.
type historicalEnvelope struct {
	Format   string             `json:"format"`
	Original historicalOriginal `json:"original"`
	Payload  json.RawMessage    `json:"payload"`
}

// legacyEventRow is one stored event of a retired App, read before anything is
// rewritten so the single-connection store is never held open across a
// republish.
type legacyEventRow struct {
	id          string
	appID       string
	jsSeq       uint64
	typ         string
	channel     string
	dedupKey    string
	mergeKey    string
	occurredAt  time.Time
	receivedAt  time.Time
	summaryJSON string
	sourceJSON  string
}

// historicalMigrationReport records what one startup migration actually did, so
// an operator sees the fact move instead of inferring it.
type historicalMigrationReport struct {
	Events        int
	SkippedEvents int
	Notifications int
	MovedRules    int
	DisabledRules int
}

// migrateRetiredApps performs the one-shot FAC-23 fact move. It runs at startup
// after the stream checkpoint has caught up, before the gateway serves:
//
//   - every still-served event of a retired App is re-published to the event
//     stream as the same event id under the "historical" archive identity,
//     carrying data.original {app_id, type, channel} and the original payload
//     verbatim, and the stored row is swapped to point at the new stream
//     message in the same transaction that advances the checkpoint. Stored
//     state (event_states) therefore keeps applying and the detail read stays
//     SQLite/stream consistent; triggers, event states and earlier checkpoint
//     progress are never rewritten.
//   - retired-App notification rows follow their events into the archive.
//   - subscription configuration is never silently dropped: an in-session
//     channel=direct agent_message rule moves to the Inbox default address of
//     the session that owned it, and every other retired-App rule (new-session
//     snapshots and named/wildcard channels) keeps its row and snapshot with a
//     disabled revision appended, because the target Apps no longer support the
//     mode or channel it was written for.
//
// The republish uses a stable Nats-Msg-Id, so a restart in the middle of the
// migration reuses the already-published archive message instead of producing a
// second copy; an identical replay is also skipped by the id-existence check in
// catchUpToSeq.
func (s *Service) migrateRetiredApps(ctx context.Context) error {
	if s.js == nil || s.db == nil {
		return nil
	}
	cutoff := time.Now().UTC().Add(-s.retention)

	rows, err := s.db.QueryContext(ctx, `
		SELECT id, app_id, js_seq, type, COALESCE(channel,''), COALESCE(dedup_key,''), COALESCE(merge_key,''),
		       occurred_at, received_at, summary_json, source_json
		FROM events
		WHERE app_id IN ('agent_message','webhook') AND received_at >= ?
		ORDER BY seq ASC
	`, cutoff)
	if err != nil {
		return fmt.Errorf("failed to query retired events: %w", err)
	}
	var pending []legacyEventRow
	for rows.Next() {
		var row legacyEventRow
		if err := rows.Scan(&row.id, &row.appID, &row.jsSeq, &row.typ, &row.channel, &row.dedupKey, &row.mergeKey,
			&row.occurredAt, &row.receivedAt, &row.summaryJSON, &row.sourceJSON); err != nil {
			rows.Close()
			return fmt.Errorf("failed to scan retired event: %w", err)
		}
		pending = append(pending, row)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return fmt.Errorf("retired event rows error: %w", err)
	}
	rows.Close()

	report := historicalMigrationReport{}
	if len(pending) > 0 {
		checkpoint, err := getCheckpoint(ctx, s.db)
		if err != nil {
			return err
		}
		for i := range pending {
			row := &pending[i]
			// The full event (payload, correlation id, reply address) lives in
			// the stream; the row only indexes it. Without the stored message the
			// payload cannot be preserved, so the row is left exactly as it is.
			rawMsg, err := s.js.GetMsg("AMG_EVENTS", row.jsSeq)
			if err != nil {
				if errors.Is(err, nats.ErrMsgNotFound) {
					report.SkippedEvents++
					continue
				}
				return fmt.Errorf("failed to read retired event %s from stream: %w", row.id, err)
			}
			var source model.Event
			if err := json.Unmarshal(rawMsg.Data, &source); err != nil {
				return fmt.Errorf("failed to unmarshal retired event %s: %w", row.id, err)
			}

			rewritten := source
			rewritten.AppID = model.HistoricalAppID
			rewritten.DedupKey = scopedHistoricalDedupKey(row.appID, source.DedupKey, row.dedupKey)
			envelope := historicalEnvelope{
				Format: model.HistoricalEnvelopeFormat,
				Original: historicalOriginal{
					AppID:   row.appID,
					Type:    row.typ,
					Channel: row.channel,
				},
				Payload: source.Data,
			}
			envelopeBytes, err := json.Marshal(envelope)
			if err != nil {
				return fmt.Errorf("failed to encode archived envelope for %s: %w", row.id, err)
			}
			rewritten.Data = envelopeBytes

			msg := nats.NewMsg(fmt.Sprintf("amg.events.%s.%s", model.HistoricalAppID, rewritten.Type))
			msgBytes, err := json.Marshal(rewritten)
			if err != nil {
				return fmt.Errorf("failed to marshal archived event %s: %w", row.id, err)
			}
			msg.Data = msgBytes
			msg.Header.Set("Nats-Msg-Id", "historical:migrate:"+row.id)
			ack, err := s.js.PublishMsg(msg)
			if err != nil {
				return fmt.Errorf("failed to publish archived event %s: %w", row.id, err)
			}
			if ack.Sequence == 0 {
				return fmt.Errorf("archived event %s was accepted without a stream sequence", row.id)
			}

			tx, err := s.db.BeginTx(ctx, nil)
			if err != nil {
				return fmt.Errorf("failed to begin archive tx for %s: %w", row.id, err)
			}
			res, err := tx.ExecContext(ctx, `
				UPDATE events SET app_id = ?, js_seq = ?, dedup_key = ? WHERE id = ? AND app_id = ?
			`, model.HistoricalAppID, ack.Sequence, rewritten.DedupKey, row.id, row.appID)
			if err != nil {
				_ = tx.Rollback()
				return fmt.Errorf("failed to archive event %s: %w", row.id, err)
			}
			if changed, err := res.RowsAffected(); err != nil {
				_ = tx.Rollback()
				return fmt.Errorf("failed to confirm archived event %s: %w", row.id, err)
			} else if changed == 0 {
				// A previous run already swapped this row; the republished
				// message above was the duplicate answer for the same identity.
				_ = tx.Rollback()
				continue
			}
			if ack.Sequence > checkpoint {
				if err := advanceCheckpointMonotonic(ctx, tx, ack.Sequence); err != nil {
					_ = tx.Rollback()
					return fmt.Errorf("failed to advance checkpoint for %s: %w", row.id, err)
				}
				checkpoint = ack.Sequence
			}
			if err := tx.Commit(); err != nil {
				return fmt.Errorf("failed to commit archived event %s: %w", row.id, err)
			}
			report.Events++
		}
	}

	res, err := s.db.ExecContext(ctx, `
		UPDATE notifications SET app_id = ? WHERE app_id IN ('agent_message','webhook')
	`, model.HistoricalAppID)
	if err != nil {
		return fmt.Errorf("failed to re-home retired notifications: %w", err)
	}
	if n, err := res.RowsAffected(); err == nil {
		report.Notifications = int(n)
	}

	if err := s.migrateRetiredSubscriptions(ctx, &report); err != nil {
		return err
	}

	if report.Events > 0 || report.SkippedEvents > 0 || report.Notifications > 0 || report.MovedRules > 0 || report.DisabledRules > 0 {
		fmt.Fprintf(os.Stderr,
			"FAC-23 migration: %d events archived as %q (%d unreadable left in place), %d notifications re-homed, "+
				"%d direct in-session rules moved to Inbox default addresses, %d retired-App rules disabled with their snapshots kept\n",
			report.Events, model.HistoricalAppID, report.SkippedEvents, report.Notifications, report.MovedRules, report.DisabledRules)
	}
	return nil
}

// scopedHistoricalDedupKey keeps the source scoping of a deduplication key
// inside the shared archive identity, so two retired Apps can never collide on
// the archive's unique (app_id, dedup_key) index.
func scopedHistoricalDedupKey(appID, eventKey, rowKey string) string {
	key := eventKey
	if key == "" {
		key = rowKey
	}
	if key == "" {
		return ""
	}
	return appID + ":" + key
}

// migrateRetiredSubscriptions re-homes or disables the subscription rows of a
// retired App without dropping user configuration. Only the mapping that is
// provably the same delivery semantics is rewritten: an in-session rule that
// watched the direct channel now watches the owning session's default Inbox
// address. Everything else (new-session snapshots - Inbox and Unrecognized are
// in-session only - and named/wildcard channels that no longer have a producer)
// keeps its row, its filters and its original revisions, gains a disabled
// revision effective now and stays visible for review.
func (s *Service) migrateRetiredSubscriptions(ctx context.Context, report *historicalMigrationReport) error {
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, mode, owner_id, app_id, COALESCE(channel,''), filters_json, notify, behaviors_json, enabled, revision, COALESCE(setup_json,''), instruction
		FROM subscriptions
		WHERE app_id IN ('agent_message','webhook')
		ORDER BY created_at ASC
	`)
	if err != nil {
		return fmt.Errorf("failed to query retired subscriptions: %w", err)
	}
	type retiredRule struct {
		id, mode, owner, app, channel, filters, behaviors string
		notify, enabled, revision                         int
		setup, instruction                                string
	}
	var rules []retiredRule
	for rows.Next() {
		var r retiredRule
		if err := rows.Scan(&r.id, &r.mode, &r.owner, &r.app, &r.channel, &r.filters, &r.notify, &r.behaviors,
			&r.enabled, &r.revision, &r.setup, &r.instruction); err != nil {
			rows.Close()
			return fmt.Errorf("failed to scan retired subscription: %w", err)
		}
		rules = append(rules, r)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return fmt.Errorf("retired subscription rows error: %w", err)
	}
	rows.Close()

	now := time.Now().UTC()
	for _, rule := range rules {
		moveToInbox := rule.mode == model.SubscriptionModeInSession && rule.app == "agent_message" && rule.channel == "direct"
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return fmt.Errorf("failed to begin subscription migration tx for %s: %w", rule.id, err)
		}
		if moveToInbox {
			address := model.SessionAddress(rule.owner)
			next := rule.revision + 1
			if _, err := tx.ExecContext(ctx, `
				UPDATE subscriptions SET app_id = ?, channel = ?, revision = ? WHERE id = ? AND app_id = 'agent_message'
			`, "inbox", address, next, rule.id); err != nil {
				_ = tx.Rollback()
				return fmt.Errorf("failed to move direct rule %s to Inbox: %w", rule.id, err)
			}
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO subscription_revisions
					(subscription_id, revision, owner_id, app_id, channel, filters_json, notify, behaviors_json, instruction, enabled, setup_json, effective_at)
				VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1, NULL, ?)
			`, rule.id, next, rule.owner, "inbox", address, rule.filters, rule.notify, nullableString(rule.behaviors), rule.instruction, now); err != nil {
				_ = tx.Rollback()
				return fmt.Errorf("failed to append moved revision for %s: %w", rule.id, err)
			}
			if err := tx.Commit(); err != nil {
				return fmt.Errorf("failed to commit moved rule %s: %w", rule.id, err)
			}
			report.MovedRules++
			continue
		}
		if rule.enabled == 0 {
			_ = tx.Rollback()
			continue
		}
		next := rule.revision + 1
		if _, err := tx.ExecContext(ctx, `
			UPDATE subscriptions SET enabled = 0, revision = ? WHERE id = ? AND enabled = 1
		`, next, rule.id); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("failed to disable retired rule %s: %w", rule.id, err)
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO subscription_revisions
				(subscription_id, revision, owner_id, app_id, channel, filters_json, notify, behaviors_json, instruction, enabled, setup_json, effective_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?)
		`, rule.id, next, rule.owner, rule.app, nullableString(rule.channel), rule.filters, rule.notify,
			nullableString(rule.behaviors), rule.instruction, nullableString(rule.setup), now); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("failed to append disabled revision for %s: %w", rule.id, err)
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("failed to commit disabled rule %s: %w", rule.id, err)
		}
		report.DisabledRules++
	}
	return nil
}

// advanceCheckpointMonotonic advances the stream checkpoint without ever moving
// it backwards: a duplicate archive publish can answer with a sequence the
// checkpoint has already passed on an earlier restart.
func advanceCheckpointMonotonic(ctx context.Context, tx *sql.Tx, seq uint64) error {
	_, err := tx.ExecContext(ctx, `
		INSERT INTO stream_checkpoints (stream_name, last_processed_seq, updated_at)
		VALUES ('AMG_EVENTS', ?, ?)
		ON CONFLICT(stream_name) DO UPDATE SET
			last_processed_seq = excluded.last_processed_seq,
			updated_at = excluded.updated_at
		WHERE excluded.last_processed_seq > stream_checkpoints.last_processed_seq
	`, seq, time.Now().UTC())
	return err
}

// nullableString stores an empty optional column as NULL, matching the shape
// the earlier writers used.
func nullableString(v string) any {
	if v == "" {
		return nil
	}
	return v
}
