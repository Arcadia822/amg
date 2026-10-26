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
// The republish uses a stable Nats-Msg-Id and the archive subject is scanned
// first, so a restart in the middle of the migration - even one that outlives
// the stream's duplicate window - claims the message the interrupted attempt
// already published instead of producing a second copy; an identical replay is
// also skipped by the id-existence check in catchUpToSeq.
func (s *Service) migrateRetiredApps(ctx context.Context) error {
	if s.js == nil || s.db == nil {
		return nil
	}
	if _, err := s.db.ExecContext(ctx, historicalArchivePendingTable); err != nil {
		return fmt.Errorf("failed to initialize archive publish bookkeeping: %w", err)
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
		archived, err := s.publishedArchiveMessages(ctx)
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
					// Nothing can be published for a row whose message is gone, so
					// any intent an interrupted attempt left is stale.
					if _, err := s.db.ExecContext(ctx, `DELETE FROM historical_archive_pending WHERE event_id = ?`, row.id); err != nil {
						return fmt.Errorf("failed to drop archive intent for %s: %w", row.id, err)
					}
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

			// A crashed run may already have published this fact: claim that
			// message instead of publishing it again, whatever the stream's
			// duplicate window now says.
			seq, claimed := archived[row.id]
			if !claimed {
				// The intent is committed before the publish, so a crash between
				// the two leaves a durable mark that makes the next startup look
				// for the message instead of publishing a second copy.
				if _, err := s.db.ExecContext(ctx, `
					INSERT INTO historical_archive_pending (event_id, created_at) VALUES (?, ?)
					ON CONFLICT(event_id) DO NOTHING
				`, row.id, time.Now().UTC()); err != nil {
					return fmt.Errorf("failed to record archive intent for %s: %w", row.id, err)
				}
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
				seq = ack.Sequence
				archived[row.id] = seq
			}

			tx, err := s.db.BeginTx(ctx, nil)
			if err != nil {
				return fmt.Errorf("failed to begin archive tx for %s: %w", row.id, err)
			}
			res, err := tx.ExecContext(ctx, `
				UPDATE events SET app_id = ?, js_seq = ?, dedup_key = ? WHERE id = ? AND app_id = ?
			`, model.HistoricalAppID, seq, rewritten.DedupKey, row.id, row.appID)
			if err != nil {
				_ = tx.Rollback()
				return fmt.Errorf("failed to archive event %s: %w", row.id, err)
			}
			if changed, err := res.RowsAffected(); err != nil {
				_ = tx.Rollback()
				return fmt.Errorf("failed to confirm archived event %s: %w", row.id, err)
			} else if changed == 0 {
				// A previous run already swapped this row, so the message is
				// already claimed and nothing is left to move.
				_ = tx.Rollback()
				if _, err := s.db.ExecContext(ctx, `DELETE FROM historical_archive_pending WHERE event_id = ?`, row.id); err != nil {
					return fmt.Errorf("failed to drop archive intent for %s: %w", row.id, err)
				}
				continue
			}
			// The swap and the intent removal commit together: a restart that
			// finds no intent cannot have an unclaimed publication waiting.
			if _, err := tx.ExecContext(ctx, `DELETE FROM historical_archive_pending WHERE event_id = ?`, row.id); err != nil {
				_ = tx.Rollback()
				return fmt.Errorf("failed to clear archive intent for %s: %w", row.id, err)
			}
			if seq > checkpoint {
				if err := advanceCheckpointMonotonic(ctx, tx, seq); err != nil {
					_ = tx.Rollback()
					return fmt.Errorf("failed to advance checkpoint for %s: %w", row.id, err)
				}
				checkpoint = seq
			}
			if err := tx.Commit(); err != nil {
				return fmt.Errorf("failed to commit archived event %s: %w", row.id, err)
			}
			report.Events++
		}
	}

	// An intent never outlives the fact it described: rows that are no longer
	// retired identities (already moved, deleted or expired) cannot be reclaimed.
	if _, err := s.db.ExecContext(ctx, `
		DELETE FROM historical_archive_pending
		WHERE event_id NOT IN (SELECT id FROM events WHERE app_id IN ('agent_message','webhook'))
	`); err != nil {
		return fmt.Errorf("failed to settle archive publish bookkeeping: %w", err)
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

// historicalArchivePendingTable durably records one in-flight archive publish.
// The intent is written before the message is published and removed in the same
// transaction as the row swap, so a restart can tell an interrupted attempt from
// a first run without scanning the event stream on every startup.
const historicalArchivePendingTable = `
	CREATE TABLE IF NOT EXISTS historical_archive_pending (
		event_id   TEXT PRIMARY KEY,
		created_at TIMESTAMP NOT NULL
	);
`

// publishedArchiveMessages returns the archive sequence already published for
// each event while an earlier attempt still owns an in-flight intent. With no
// intent there is nothing to reclaim, so the stream is not read at all.
func (s *Service) publishedArchiveMessages(ctx context.Context) (map[string]uint64, error) {
	var inFlight int
	if err := s.db.QueryRowContext(ctx, `SELECT count(*) FROM historical_archive_pending`).Scan(&inFlight); err != nil {
		return nil, fmt.Errorf("failed to read archive publish bookkeeping: %w", err)
	}
	if inFlight == 0 {
		return map[string]uint64{}, nil
	}
	return s.archivedSequences(ctx)
}

// archivedSequences indexes every archive message the event stream already
// holds by its original event id. A migration attempt that published a message
// and died before committing the row swap leaves exactly that state, and the
// stable Nats-Msg-Id only answers the replay while the stream's duplicate
// window lasts; the index is what lets a later restart reuse the published
// message instead of adding a second copy of the same fact. Only archive
// messages are read, so the scan is bounded by the number of migrated facts.
func (s *Service) archivedSequences(ctx context.Context) (map[string]uint64, error) {
	sequences := map[string]uint64{}
	sub, err := s.js.SubscribeSync(fmt.Sprintf("amg.events.%s.>", model.HistoricalAppID), nats.OrderedConsumer())
	if err != nil {
		return nil, fmt.Errorf("failed to open the archive subject: %w", err)
	}
	defer func() { _ = sub.Unsubscribe() }()
	timeout := 2 * time.Second
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		msg, err := sub.NextMsg(timeout)
		if err != nil {
			if errors.Is(err, nats.ErrTimeout) {
				return sequences, nil
			}
			return nil, fmt.Errorf("failed to read archive messages: %w", err)
		}
		timeout = 250 * time.Millisecond
		meta, err := msg.Metadata()
		if err != nil {
			return nil, fmt.Errorf("failed to read archive message metadata: %w", err)
		}
		var archived model.Event
		if err := json.Unmarshal(msg.Data, &archived); err != nil || archived.ID == "" {
			continue
		}
		if _, ok := sequences[archived.ID]; !ok {
			sequences[archived.ID] = meta.Sequence.Stream
		}
	}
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
			// The appended revision carries the rule's real enable state: a rule
			// the user disabled stays disabled after the move, because dispatch
			// follows the revision, not the row.
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO subscription_revisions
					(subscription_id, revision, owner_id, app_id, channel, filters_json, notify, behaviors_json, instruction, enabled, setup_json, effective_at)
				VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?)
			`, rule.id, next, rule.owner, "inbox", address, rule.filters, rule.notify, nullableString(rule.behaviors), rule.instruction, rule.enabled, now); err != nil {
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
