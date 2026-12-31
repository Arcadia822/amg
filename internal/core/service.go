package core

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/arcadia/amg/internal/canonicaljson"
	"github.com/arcadia/amg/pkg/model"
	nats "github.com/nats-io/nats.go"
)

// indexMode distinguishes live admission from recovery of a message that was
// already accepted by the gateway (published) but never indexed. Recovery must
// complete the original admission's local state while never re-running
// historical external side effects (no new Session, no downstream behavior).
type indexMode int

const (
	modeAdmission indexMode = iota
	modeRecovery
)

// runtimeTask carries one resolved new-session launch: the trigger row already
// recording the delivery, the creation request a Runtime is asked to fulfil, and
// the budget reservation that request took.
type runtimeTask struct {
	trigger model.Trigger
	req     model.RuntimeCreateRequest
	charge  launchBudgetCharge
}

type notifyTask struct {
	sessionID      string
	ownerID        string
	subscriptionID string
	notification   model.Notification
	// eventIDs are the events this wake actually carries. An immediate wake
	// carries one; a closed window carries every event in its batch, so the
	// positive receipt is written for each of them, not just the representative.
	eventIDs []string
	// suppress records the notification without waking a waiter: the event stays
	// visible on the notification and badge surfaces, and a quiet period never
	// injects it into a running session later.
	suppress bool
}

// dispatchTask carries exactly one selected behavior so each behavior is
// dispatched and recorded in isolation from the others.
type dispatchTask struct {
	point          string
	subscriberID   string
	subscriptionID string
	behaviorID     string
	event          model.Event
	notification   *model.Notification
}

// catchUpToSeq advances the persistent checkpoint in strict sequence order up to
// targetSeq. It never skips an unindexed sequence: every sequence is either
// indexed, or transactionally marked as processed when it is provably gone
// (truncated prefix or expired message). The checkpoint never jumps with max().
//
// Live gap filling returns the external work each committed sequence selected, one
// batch per sequence in stream order. The caller runs those batches after it has
// released the pipeline lock, so a gap event's notify and behavior stay together
// and stay ahead of the event that closed the gap.
func (s *Service) catchUpToSeq(ctx context.Context, targetSeq uint64, cutoff time.Time, mode indexMode) (batches []dispatchBatch, err error) {
	cp, err := getCheckpoint(ctx, s.db)
	if err != nil {
		return nil, fmt.Errorf("failed to get checkpoint: %w", err)
	}

	if cp >= targetSeq {
		return nil, nil
	}

	// Messages below the stream's FirstSeq were truncated by MaxAge and can never
	// be read again. Jump the checkpoint past them in one transaction instead of
	// probing every missing sequence one by one.
	if sInfo, infoErr := s.js.StreamInfo("AMG_EVENTS"); infoErr == nil && sInfo != nil {
		first := sInfo.State.FirstSeq
		if first > 0 && cp+1 < first {
			jump := first - 1
			if jump > targetSeq {
				jump = targetSeq
			}
			tx, txErr := s.db.BeginTx(ctx, nil)
			if txErr != nil {
				return nil, txErr
			}
			if advErr := advanceCheckpoint(ctx, tx, jump); advErr != nil {
				_ = tx.Rollback()
				return nil, advErr
			}
			if commitErr := tx.Commit(); commitErr != nil {
				return nil, commitErr
			}
			cp = jump
		}
	}

	for seq := cp + 1; seq <= targetSeq; seq++ {
		rawMsg, err := s.js.GetMsg("AMG_EVENTS", seq)
		if err != nil {
			if errors.Is(err, nats.ErrMsgNotFound) {
				if advErr := s.advanceCheckpointOnly(ctx, seq); advErr != nil {
					return batches, advErr
				}
				continue
			}
			return batches, fmt.Errorf("jetstream error at seq %d: %w", seq, err)
		}

		var event model.Event
		if err := json.Unmarshal(rawMsg.Data, &event); err != nil {
			return batches, fmt.Errorf("corrupted event JSON at seq %d: %w", seq, err)
		}

		if event.ReceivedAt.Before(cutoff) {
			if advErr := s.advanceCheckpointOnly(ctx, seq); advErr != nil {
				return batches, advErr
			}
			continue
		}

		var exists string
		err = s.db.QueryRowContext(ctx, `SELECT id FROM events WHERE id = ?`, event.ID).Scan(&exists)
		if err == nil && exists != "" {
			// Already indexed: skip without re-running any distribution.
			if advErr := s.advanceCheckpointOnly(ctx, seq); advErr != nil {
				return batches, advErr
			}
			continue
		}
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return batches, fmt.Errorf("failed to check indexed event at seq %d: %w", seq, err)
		}

		tx, txErr := s.db.BeginTx(ctx, nil)
		if txErr != nil {
			return batches, txErr
		}

		seqNotify, seqDispatch, seqRuntime, dispatchErr := s.dispatchAndIndexTx(ctx, tx, seq, event, cutoff, mode)
		if dispatchErr != nil {
			_ = tx.Rollback()
			return batches, fmt.Errorf("failed to dispatch recovered event seq %d: %w", seq, dispatchErr)
		}
		if commitErr := tx.Commit(); commitErr != nil {
			return batches, fmt.Errorf("failed to commit recovered event seq %d: %w", seq, commitErr)
		}

		if mode == modeRecovery {
			// Completing an admission restores local state only: no external side
			// effect is re-run. Recovery must not wake in-memory waiters either, because
			// a live amg_wait long-poll would inject the recovered notification into a
			// running session; and it must not launch or dispatch anything. The
			// notification rows stay visible through the query paths.
			continue
		}

		// One batch per sequence: the caller runs a sequence's notify, behavior and
		// runtime delivery together, in stream order. Tasks for already-committed
		// sequences stay owed even when a later sequence fails.
		if len(seqNotify)+len(seqDispatch)+len(seqRuntime) > 0 {
			batches = append(batches, dispatchBatch{notify: seqNotify, behavior: seqDispatch, runtime: seqRuntime})
		}
	}

	return batches, nil
}

func (s *Service) advanceCheckpointOnly(ctx context.Context, seq uint64) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if err := advanceCheckpoint(ctx, tx, seq); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

// deliverRuntimeRequests delivers each pending creation request independently. A
// failure in one never blocks the others, each trigger row records exactly one
// outcome, and nothing is retried: an unavailable Runtime is a recorded failure,
// never a reason to start a session locally.
//
// Every caller owes one delivery credit per task: the dispatch turn registers them
// at admission (dispatchRuntimeCount) while it still holds the pipeline lock, and a
// window registers its own at the commit of its decision (deliverWindowCreation).
// Every path here therefore returns exactly the credits it was given, and Close
// never waits on work that was not started.
//
// A transport outcome the runtime never answered is deliberately not a failure. The
// request may have been accepted before the answer was lost, so the trigger stays
// resolving and is later settled by querying the original request id - never by
// sending a second creation request.
func (s *Service) deliverRuntimeRequests(tasks []runtimeTask) {
	if len(tasks) == 0 {
		return
	}
	s.mu.Lock()
	if s.closed {
		// A closed gateway starts no creation; the rows stay pending and the credits
		// are returned so shutdown never waits on work that was never dispatched.
		s.mu.Unlock()
		for range tasks {
			s.deliveryWG.Done()
		}
		return
	}
	directory := s.runtimes
	if directory == nil {
		// A gateway without a runtime directory can never resolve a target, so the
		// rows are resolved explicitly instead of being left silently pending.
		s.mu.Unlock()
		for _, t := range tasks {
			s.recordLaunchFailure(t.trigger.ID, "this gateway has no runtime directory")
			s.deliveryWG.Done()
		}
		return
	}
	s.mu.Unlock()

	for _, task := range tasks {
		go func(t runtimeTask) {
			defer s.deliveryWG.Done()

			result, err := directory.CreateRuntimeSession(s.ctx, t.req)
			if err != nil {
				var delivery model.RuntimeDeliveryError
				if errors.As(err, &delivery) {
					if delivery.Dispatched {
						// The request reached the runtime but its answer did not come
						// back. Whether a session exists is unknown, and only the
						// original request id may be asked.
						s.recordLaunchUnknown(t.trigger.ID, fmt.Sprintf("%s（%v）", unknownLaunchOutcome, err))
						return
					}
					// The request provably never left the gateway, so its reservation
					// returns to the window that charged it instead of consuming budget
					// for a launch that cannot exist.
					s.settleUnsentLaunch(t.trigger.ID, t.charge, err.Error())
					return
				}
				s.recordLaunchFailure(t.trigger.ID, err.Error())
				return
			}
			// A creation receipt records the Runtime's own session and entry. It is
			// deliberately not 'started': only a Harness registration against this
			// trigger id establishes the authoritative AMG Session ID.
			s.recordLaunchOutcome(t.trigger.ID, result)
		}(task)
	}
}

// deliverWindowCreation delivers the one creation request a window decided, and
// takes the delivery credit at the moment that decision commits to sending it. The
// window path has no admission to pre-register it, so the Add belongs to whatever
// runs this delivery; taking it anywhere else would settle a credit nobody took,
// which a WaitGroup reports as a negative counter. The caller runs the wake only
// after the batch transaction committed, so a rolled-back decision never registers
// a delivery and never strands a credit.
func (s *Service) deliverWindowCreation(task runtimeTask) {
	s.deliveryWG.Add(1)
	s.deliverRuntimeRequests([]runtimeTask{task})
}

// runBehaviors executes every selected behavior independently, one dispatch call
// per behavior, and records a per-subscriber, per-behavior result. A failing
// behavior is recorded and never cancels the remaining selected behaviors;
// failures are visible but nothing is retried automatically. It runs after the
// admitting caller has released the pipeline lock, so a behavior may publish again
// through an App scope without waiting on a lock its own admission still held.
func (s *Service) runBehaviors(ctx context.Context, tasks []dispatchTask) {
	for _, task := range tasks {
		if task.behaviorID == "" {
			continue
		}
		s.runBehavior(ctx, task)
	}
}

// runBehavior executes one behavior and records its result. It runs inside the
// admitting caller's dispatch turn, which Close waits for after the pipeline drain,
// and the result is recorded synchronously and in task order.
func (s *Service) runBehavior(ctx context.Context, task dispatchTask) {
	if s.catalog == nil {
		return
	}
	res := BehaviorResult{
		ID:             generateID("bres"),
		EventID:        task.event.ID,
		SubscriberID:   task.subscriberID,
		SubscriptionID: task.subscriptionID,
		BehaviorID:     task.behaviorID,
		Point:          task.point,
		Status:         BehaviorAccepted,
		CreatedAt:      time.Now().UTC(),
	}
	if err := s.insertBehaviorResult(ctx, res); err != nil {
		return
	}

	derr := s.catalog.Dispatch(ctx, model.BehaviorEvent{
		Point:        task.point,
		SubscriberID: task.subscriberID,
		BehaviorIDs:  []string{task.behaviorID},
		Event:        task.event,
		Notification: task.notification,
	})

	_ = s.finishBehaviorResult(ctx, res.ID, behaviorStatus(derr), errorText(derr))
}

// behaviorStatus maps a downstream catalog dispatch outcome to the result
// vocabulary. Core cannot interpret plugin error kinds, so any error is failed,
// which keeps plugins free of any core import. Mid-session notification delivery is
// the Harness extension's own amg_wait path, not a gateway-side injection, so no
// capability gap is reported here.
func behaviorStatus(err error) string {
	if err == nil {
		return BehaviorSucceeded
	}
	return BehaviorFailed
}

func errorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func (s *Service) insertBehaviorResult(ctx context.Context, res BehaviorResult) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO behavior_results (id, event_id, subscriber_id, subscription_id, behavior_id, point, status, error, created_at, completed_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, NULL)
	`, res.ID, res.EventID, res.SubscriberID, res.SubscriptionID, res.BehaviorID, res.Point, res.Status, res.Error, res.CreatedAt)
	return err
}

func (s *Service) finishBehaviorResult(ctx context.Context, id, status, errMsg string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	_, err := s.db.ExecContext(ctx, `
		UPDATE behavior_results SET status = ?, error = ?, completed_at = ? WHERE id = ?
	`, status, errMsg, time.Now().UTC(), id)
	return err
}

const behaviorResultColumns = `id, event_id, subscriber_id, subscription_id, behavior_id, point, status, error, created_at, completed_at`

// scanBehaviorResults materializes behavior result rows. Callers must have
// finished with any other statement on the same connection first.
func scanBehaviorResults(rows *sql.Rows) ([]BehaviorResult, error) {
	defer rows.Close()

	var result []BehaviorResult
	for rows.Next() {
		var r BehaviorResult
		var subID, errStr sql.NullString
		var completed sql.NullTime
		if err := rows.Scan(&r.ID, &r.EventID, &r.SubscriberID, &subID, &r.BehaviorID, &r.Point, &r.Status, &errStr, &r.CreatedAt, &completed); err != nil {
			return nil, fmt.Errorf("failed to scan behavior result: %w", err)
		}
		if subID.Valid {
			r.SubscriptionID = subID.String
		}
		if errStr.Valid {
			r.Error = errStr.String
		}
		if completed.Valid {
			t := completed.Time
			r.CompletedAt = &t
		}
		result = append(result, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("behavior result rows error: %w", err)
	}
	return result, nil
}

// behaviorResultsForEvent reads the behavior outcomes recorded for one event and
// one subscriber. The caller must hold s.mu.
func (s *Service) behaviorResultsForEvent(ctx context.Context, subscriberID, eventID string) ([]BehaviorResult, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+behaviorResultColumns+`
		FROM behavior_results
		WHERE subscriber_id = ? AND event_id = ?
		ORDER BY created_at ASC
	`, subscriberID, eventID)
	if err != nil {
		return nil, fmt.Errorf("failed to query behavior results for event: %w", err)
	}
	return scanBehaviorResults(rows)
}

// BehaviorResults returns recorded downstream behavior outcomes for a subscriber.
func (s *Service) BehaviorResults(ctx context.Context, subscriberID string) ([]BehaviorResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}

	cutoff := time.Now().UTC().Add(-s.retention)

	rows, err := s.db.QueryContext(ctx, `
		SELECT br.id, br.event_id, br.subscriber_id, br.subscription_id, br.behavior_id, br.point, br.status, br.error, br.created_at, br.completed_at
		FROM behavior_results br
		JOIN events e ON e.id = br.event_id
		WHERE br.subscriber_id = ? AND e.received_at >= ?
		ORDER BY br.created_at DESC
	`, subscriberID, cutoff)
	if err != nil {
		return nil, fmt.Errorf("failed to query behavior results: %w", err)
	}
	return scanBehaviorResults(rows)
}

// dispatchAndIndexTx writes an event index, all per-subscriber state, trigger
// records, and the advanced checkpoint inside one transaction, so a failure can
// never leave a half-distributed event or an advanced cursor.
func (s *Service) dispatchAndIndexTx(ctx context.Context, tx *sql.Tx, jsSeq uint64, event model.Event, cutoff time.Time, mode indexMode) ([]notifyTask, []dispatchTask, []runtimeTask, error) {
	if event.DedupKey != "" {
		_, err := tx.ExecContext(ctx, `
			DELETE FROM event_states WHERE event_id IN (SELECT id FROM events WHERE app_id = ? AND dedup_key = ? AND received_at < ?);
			DELETE FROM notifications WHERE event_id IN (SELECT id FROM events WHERE app_id = ? AND dedup_key = ? AND received_at < ?);
			DELETE FROM triggers WHERE event_id IN (SELECT id FROM events WHERE app_id = ? AND dedup_key = ? AND received_at < ?);
			DELETE FROM behavior_results WHERE event_id IN (SELECT id FROM events WHERE app_id = ? AND dedup_key = ? AND received_at < ?);
			DELETE FROM events WHERE app_id = ? AND dedup_key = ? AND received_at < ?;
		`, event.AppID, event.DedupKey, cutoff,
			event.AppID, event.DedupKey, cutoff,
			event.AppID, event.DedupKey, cutoff,
			event.AppID, event.DedupKey, cutoff,
			event.AppID, event.DedupKey, cutoff)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("failed to clean expired dedup rows: %w", err)
		}
	}

	// A targeted Event is never matched App-wide, including when recovery indexes
	// it. Its durable admission row is the authority for which kind it is and
	// which exact audience and receipt it selected; the classification is exact,
	// so a kind this build does not know still fails closed into index-only.
	admission, err := s.targetedAdmissionByEventTx(ctx, tx, event.ID)
	if err != nil {
		return nil, nil, nil, err
	}

	summaryBytes, err := json.Marshal(event.Summary)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to marshal summary: %w", err)
	}
	sourceBytes, err := json.Marshal(event.Source)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to marshal source: %w", err)
	}

	audienceMode := event.AudienceMode
	audienceKey := event.AudienceKey
	if admission != nil {
		// The stored admission is the only source of a targeted Event's private
		// audience: an envelope is a payload, never an authorization.
		audienceMode = admission.AudienceMode
		audienceKey = admission.AudienceKey
	}
	if admission != nil && admission.DispatchKind == resourceAdmissionKind {
		var frozen model.Event
		if err := json.Unmarshal([]byte(admission.EnvelopeJSON), &frozen); err != nil {
			return nil, nil, nil, err
		}
		event.ResourceID = frozen.ResourceID
		event.AudienceMode, event.AudienceKey = audienceMode, audienceKey
		var audience []string
		if err := json.Unmarshal([]byte(admission.AudienceJSON), &audience); err != nil {
			return nil, nil, nil, err
		}
		for _, sessionID := range audience {
			if _, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO event_audience(event_id, session_id) VALUES (?, ?)`, event.ID, sessionID); err != nil {
				return nil, nil, nil, err
			}
		}
	}

	_, err = tx.ExecContext(ctx, `
		INSERT INTO events (js_seq, id, app_id, type, channel, dedup_key, merge_key, occurred_at, received_at, summary_json, source_json, audience_mode, audience_key, correlation_id, resource_id)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, jsSeq, event.ID, event.AppID, event.Type, event.Channel, event.DedupKey, event.MergeKey,
		event.OccurredAt, event.ReceivedAt, string(summaryBytes), string(sourceBytes), audienceMode, audienceKey, event.CorrelationID, event.ResourceID)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to insert event: %w", err)
	}

	if err := advanceCheckpoint(ctx, tx, jsSeq); err != nil {
		return nil, nil, nil, fmt.Errorf("failed to advance checkpoint: %w", err)
	}
	if admission != nil {
		switch admission.DispatchKind {
		case model.TargetedKindTaskAssigned, model.TargetedKindTaskLifecycle, model.TargetedKindTaskMessage:
			// A Task Event is never matched App-wide, including during recovery: its
			// stored audience and receipt facts are the only dispatch it ever had.
			if err := s.recoverTargetedIndexTx(ctx, tx, jsSeq, event, admission); err != nil {
				return nil, nil, nil, err
			}
			return nil, nil, nil, nil
		case model.TargetedKindInboxProfile, resourceAdmissionKind:
			// A profile-bound Inbox Event is not a Task route. Its admission row is
			// the durable identity that proves recovery owns the same Event; the
			// ordinary profile-gated pipeline below creates exactly the read state,
			// notification and endpoint push the live admission would have.
		default:
			// An admission kind this build does not recognize is not ordinary
			// traffic: fail closed into index-only instead of guessing a route.
			return nil, nil, nil, nil
		}
	} else if isPrivateAudienceApp(event.AppID) {
		// A private App Event with no admission cannot prove its participants, so
		// it is retained but never distributed. This is the v1 ambiguity rule.
		return nil, nil, nil, nil
	}

	type sessionRow struct {
		id        string
		owner     string
		harness   string
		workspace string
	}
	sessRows, err := tx.QueryContext(ctx, `SELECT id, COALESCE(owner_id, ''), harness, workspace FROM subscribers WHERE kind = 'session' AND status != 'ended' AND created_at <= ?`, event.ReceivedAt)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to query active sessions: %w", err)
	}
	var sessions []sessionRow
	for sessRows.Next() {
		var row sessionRow
		if err := sessRows.Scan(&row.id, &row.owner, &row.harness, &row.workspace); err != nil {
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

	type subRow struct {
		id         string
		revision   int
		generation string
		channel    string
		conditions []model.Condition
		notify     bool
		behaviors  []string
		policy     *model.DeliveryPolicy
		policyJSON string
		once       bool
		deadline   string
		resourceID string
		scoped     bool
	}

	var notifyTasks []notifyTask
	var dispatchTasks []dispatchTask
	dispatchNow := time.Now().UTC()

	// Whether an event launches a new session is decided by the subscription rules
	// alone. `source.verified` records whether some boundary authenticated the
	// source, and no inbound boundary does: it is a recorded fact, never a launch
	// precondition. A deployment that wants such a gate belongs at its own
	// admission entry, not here.
	var runtimeTasks []runtimeTask
	if event.AudienceMode != model.AudienceModeProfile && !(event.ResourceID != "" && event.AudienceMode == model.AudienceModeExplicitSessions) {
		// A profile-bound Event belongs to one exact profile; only the in-session
		// rules of a matching reader may serve it. A new-session launch would
		// create a fresh Session whose profile the event never authorized.
		runtimeTasks, err = s.matchNewSessionsTx(ctx, tx, event, mode, summaryBytes)
	}
	if err != nil {
		return nil, nil, nil, err
	}

	// Owner inbox: an Event of a concrete resource bound to a stable owner reaches
	// that owner's current session even when no rule of it matches, the way an
	// inbox lands in whichever session is signed in as its owner (see
	// ownerInboxTargetTx for which one). It is visited last so a rule another
	// session of the same owner holds claims the Event first and the inbox does
	// not duplicate it.
	inboxTarget := ""
	if event.ResourceID != "" && event.AudienceMode == model.AudienceModeOwner && event.AudienceKey != "" {
		inboxTarget, err = ownerInboxTargetTx(ctx, tx, event.AudienceKey, event.ReceivedAt, dispatchNow)
		if err != nil {
			return nil, nil, nil, err
		}
		for i := range sessions {
			if sessions[i].id == inboxTarget {
				target := sessions[i]
				sessions = append(append(sessions[:i:i], sessions[i+1:]...), target)
				break
			}
		}
	}
	// A new-session rule that launches for the Event has claimed it as well.
	ownerClaimed := len(runtimeTasks) > 0
	ownerNotified := false

	for _, sess := range sessions {
		if event.AudienceMode == model.AudienceModeOwner && sess.owner != event.AudienceKey {
			continue
		}
		if event.ResourceID != "" && event.AudienceMode == model.AudienceModeExplicitSessions && event.AudienceKey != sess.id {
			continue
		}
		// A profile-bound Event reaches only a reader whose immutable profile is
		// exactly the bound one. The check runs before any subscription match, so
		// no EventState, notification, unread badge or endpoint frame is created
		// for an incompatible reader.
		if event.AudienceMode == model.AudienceModeProfile {
			profile := model.NewSessionProfile(sess.owner, sess.harness, sess.workspace)
			if !profile.Matches(event.AudienceKey) {
				continue
			}
		}
		// Match the subscription revision that was in effect when the event was
		// received, so an older event is always matched against the configuration
		// that actually applied at that moment.
		qRows, err := tx.QueryContext(ctx, `
			SELECT s.id, s.generation, rv.revision, rv.channel, rv.filters_json, rv.notify, rv.behaviors_json, rv.delivery_json, rv.once, rv.deadline, rv.resource_id, rv.session_scoped
			FROM subscriptions s
			JOIN subscription_revisions rv ON rv.subscription_id = s.id
			WHERE s.mode = ?
			  AND s.owner_id = ?
			  AND s.status = ?
			  AND (rv.app_id = ? OR rv.app_id = '')
			  AND rv.enabled = 1
			  AND rv.effective_at <= ?
			  AND rv.revision = (
			      SELECT MAX(r2.revision) FROM subscription_revisions r2
			      WHERE r2.subscription_id = s.id AND r2.effective_at <= ?
			  )
		`, model.SubscriptionModeInSession, sess.id, model.SubscriptionStatusActive, event.AppID, event.ReceivedAt, event.ReceivedAt)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("failed to query subscriptions for %s: %w", sess.id, err)
		}

		var subs []subRow
		for qRows.Next() {
			var subID string
			var ch, delivery, deadline sql.NullString
			var condJSON, behavJSON string
			var generation string
			var revision, notifyInt, onceInt int
			var resourceID string
			var scoped bool
			if err := qRows.Scan(&subID, &generation, &revision, &ch, &condJSON, &notifyInt, &behavJSON, &delivery, &onceInt, &deadline, &resourceID, &scoped); err != nil {
				qRows.Close()
				return nil, nil, nil, fmt.Errorf("failed to scan subscription: %w", err)
			}
			var conds []model.Condition
			_ = json.Unmarshal([]byte(condJSON), &conds)
			var behavs []string
			_ = json.Unmarshal([]byte(behavJSON), &behavs)
			var policy *model.DeliveryPolicy
			if delivery.Valid && delivery.String != "" {
				var parsed model.DeliveryPolicy
				if json.Unmarshal([]byte(delivery.String), &parsed) == nil {
					policy = &parsed
				}
			}
			subs = append(subs, subRow{
				id:         subID,
				revision:   revision,
				generation: generation,
				channel:    ch.String,
				conditions: conds,
				notify:     notifyInt != 0,
				behaviors:  behavs,
				policy:     policy,
				policyJSON: delivery.String,
				once:       onceInt != 0,
				deadline:   deadline.String,
				resourceID: resourceID,
				scoped:     scoped,
			})
		}
		if err := qRows.Err(); err != nil {
			qRows.Close()
			return nil, nil, nil, fmt.Errorf("subscription rows error: %w", err)
		}
		qRows.Close()

		// Delivery is subscription-only: an event reaches a session through a
		// rule the session holds, never because its payload names that session.
		matched := false
		notify := false
		var matchedSubs []subRow

		for _, sub := range subs {
			if !resourceSubscriptionMatches(event, sub.resourceID, sub.scoped, sess.id) {
				continue
			}
			if !subscriptionEventWithinDeadline(sub.deadline, event.ReceivedAt) {
				// The event arrived at or after this subscription's deadline, so the
				// window is over and the event never counts for it. The expiry is
				// recorded here instead of waiting for the next reconcile tick.
				if _, err := expireSubscriptionTx(ctx, tx, sub.id, sub.deadline, dispatchNow); err != nil {
					return nil, nil, nil, err
				}
				continue
			}
			if !matchChannel(sub.channel, event.Channel) {
				continue
			}
			condMatch, _ := MatchesConditions(event, sub.conditions)
			if condMatch {
				matched = true
				matchedSubs = append(matchedSubs, sub)
				if sub.notify {
					notify = true
				}
			}
		}

		inboxWake := false
		if sess.id == inboxTarget && !matched && !ownerClaimed {
			matched, notify, inboxWake = true, true, true
		} else if matched && inboxTarget != "" && sess.owner == event.AudienceKey && sess.id != inboxTarget {
			ownerClaimed = true
		}
		if matched && event.AudienceMode == model.AudienceModeOwner && sess.owner == event.AudienceKey {
			ownerNotified = true
		}

		// One notification per session is written here, and only for a matching
		// notify subscription that does not aggregate: a windowed subscription
		// defers its single wake to the batch that closes the window, so it never
		// creates a notification at admission. Every matched subscription's policy
		// is judged: any non-quiet path wakes the session, while a quiet path only
		// suppresses the notification when no other matched path is awake.
		var immediate *subRow
		immediateQuiet := false
		for i := range matchedSubs {
			if !matchedSubs[i].notify || deliveryWindowed(matchedSubs[i].policy) {
				continue
			}
			quiet := deliveryQuiet(matchedSubs[i].policy, event.ReceivedAt)
			if !quiet {
				immediate = &matchedSubs[i]
				immediateQuiet = false
				break
			}
			if immediate == nil {
				immediate = &matchedSubs[i]
				immediateQuiet = true
			}
		}
		notifySubscriptionID := ""
		if immediate != nil {
			notifySubscriptionID = immediate.id
		}

		var notifForSession *model.Notification

		if matched {
			notifyInt := 0
			if notify {
				notifyInt = 1
			}
			_, err = tx.ExecContext(ctx, `
				INSERT INTO event_states (subscriber_id, event_id, seen, notification_cleared, notification_replaced, notify)
				VALUES (?, ?, 0, 0, 0, ?)
				ON CONFLICT(subscriber_id, event_id) DO UPDATE SET notify = max(notify, excluded.notify)
			`, sess.id, event.ID, notifyInt)
			if err != nil {
				return nil, nil, nil, fmt.Errorf("failed to insert event state: %w", err)
			}

			if immediate != nil || inboxWake {
				// One writer for notifications keeps live matching and the trigger link
				// of a launched session on identical merge and retention semantics.
				notif, err := insertNotificationTx(ctx, tx, sess.id, event.ID, event.AppID, string(summaryBytes), event.ReceivedAt, event.MergeKey)
				if err != nil {
					return nil, nil, nil, err
				}
				notifForSession = &notif
				notifyTasks = append(notifyTasks, notifyTask{
					sessionID:      sess.id,
					subscriptionID: notifySubscriptionID,
					notification:   notif,
					eventIDs:       []string{event.ID},
					// A quiet period records the notification without a wake: the event
					// keeps its badge and stays readable, and nothing is injected later.
					suppress: immediateQuiet,
				})
			}

			for _, sub := range matchedSubs {
				if sub.notify && deliveryWindowed(sub.policy) {
					if _, err := appendDeliveryEventTx(ctx, tx, deliverySubscription{
						ID:         sub.id,
						Revision:   sub.revision,
						Generation: sub.generation,
						Mode:       model.SubscriptionModeInSession,
						OwnerID:    sess.id,
						AppID:      event.AppID,
						Notify:     sub.notify,
						Policy:     sub.policy,
						PolicyJSON: sub.policyJSON,
					}, event, mode == modeRecovery); err != nil {
						return nil, nil, nil, err
					}
				}
			}

			// Each selected behavior is dispatched as its own task, attributed to
			// the subscription that selected it, so behaviors fail independently.
			for _, sub := range matchedSubs {
				point := "subscription_match"
				var notif *model.Notification
				if sub.notify && !deliveryWindowed(sub.policy) {
					point = "notification"
					notif = notifForSession
				}
				for _, behaviorID := range sub.behaviors {
					if behaviorID == "" {
						continue
					}
					dispatchTasks = append(dispatchTasks, dispatchTask{
						point:          point,
						subscriberID:   sess.id,
						subscriptionID: sub.id,
						behaviorID:     behaviorID,
						event:          event,
						notification:   notif,
					})
				}
			}
			// A once subscription ends with the event it selected. The terminal fact
			// is committed in the same transaction that admits the event, for a
			// silent red dot and a notification alike, and the status guard keeps a
			// duplicate replay from consuming the record a second time.
			for _, sub := range matchedSubs {
				if !sub.once {
					continue
				}
				if _, err := consumeSubscriptionTx(ctx, tx, sub.id, event.ID, dispatchNow); err != nil {
					return nil, nil, nil, err
				}
			}
		}
	}

	if event.ResourceID != "" && event.AudienceMode == model.AudienceModeOwner && event.AudienceKey != "" &&
		!ownerClaimed && !ownerNotified && inboxTarget == "" {
		renderedSummary := event.Summary
		_ = json.Unmarshal(summaryBytes, &renderedSummary)
		notifyTasks = append(notifyTasks, notifyTask{
			ownerID: event.AudienceKey,
			notification: model.Notification{
				ID:         generateID("notif"),
				EventID:    event.ID,
				AppID:      event.AppID,
				Summary:    renderedSummary,
				ReceivedAt: event.ReceivedAt,
			},
			eventIDs: []string{event.ID},
		})
	}

	if admission != nil && (admission.DispatchKind == model.TargetedKindInboxProfile || admission.DispatchKind == resourceAdmissionKind) {
		// The Event, its reader state and its admission outcome commit together, so
		// a restored Event never leaves a prepared row that a later retry mistakes
		// for unfinished work.
		if _, err := tx.ExecContext(ctx, `
			UPDATE targeted_event_admissions
			SET admission_state = ?, result = ?, updated_at = ?
			WHERE event_id = ? AND dispatch_kind = ?
		`, model.TargetedAdmissionCommitted, model.TargetedResultConfirmed, time.Now().UTC(), event.ID, admission.DispatchKind); err != nil {
			return nil, nil, nil, fmt.Errorf("failed to record inbox profile admission: %w", err)
		}
	}

	return notifyTasks, dispatchTasks, runtimeTasks, nil
}

// ownerInboxTargetTx picks the session an owner-inbox Event lands in. Among the
// owner's unended sessions holding a live endpoint lease, the longest-registered
// one keeps the inbox, so a short-lived helper started in the same workspace
// (which signs in as the same owner) never takes it from the running main
// session; once that session's lease lapses, the next live one takes over. With
// no live session the newest unended one is chosen, so a restored session that
// reconnects with the same id still finds its notifications. Only sessions
// registered by the time the Event was received are eligible.
func ownerInboxTargetTx(ctx context.Context, tx *sql.Tx, owner string, receivedAt, now time.Time) (string, error) {
	var id string
	err := tx.QueryRowContext(ctx, `
		SELECT id FROM (
			SELECT id, created_at,
			       (endpoint_online = 1 AND endpoint_lease_expires_at IS NOT NULL AND endpoint_lease_expires_at > ?) AS live
			FROM subscribers
			WHERE kind = 'session' AND status != 'ended' AND owner_id = ? AND created_at <= ?
		)
		ORDER BY live DESC, CASE WHEN live THEN created_at END ASC, created_at DESC, id DESC
		LIMIT 1
	`, now, owner, receivedAt).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("failed to select the owner inbox session of %s: %w", owner, err)
	}
	return id, nil
}

// matchNewSessionsTx matches one event against the new-session subscriptions that
// were in effect when it was received, so a later filter, instruction or
// launch-setup change never applies retroactively to an older event. The launch
// configuration is read from that revision, never from the owner's current Agent
// settings.
func (s *Service) matchNewSessionsTx(ctx context.Context, tx *sql.Tx, event model.Event, mode indexMode, summaryBytes []byte) ([]runtimeTask, error) {
	type newSessionRow struct {
		id          string
		revision    int
		generation  string
		ownerID     string
		filters     []model.Condition
		instruction string
		notify      bool
		once        bool
		deadline    string
		setup       model.NewSessionSetup
		resourceID  string
		budgetJSON  string
		policy      *model.DeliveryPolicy
		policyJSON  string
	}
	nRows, err := tx.QueryContext(ctx, `
		SELECT rv.subscription_id, s.generation, rv.revision, rv.owner_id, rv.filters_json, rv.instruction, rv.notify, rv.setup_json, rv.once, rv.deadline, rv.budget_json, rv.delivery_json, rv.resource_id
		FROM subscription_revisions rv
		JOIN subscriptions s ON s.id = rv.subscription_id
		WHERE s.mode = ?
		  AND s.status = ?
		  AND rv.app_id = ?
		  AND rv.enabled = 1
		  AND rv.effective_at <= ?
		  AND rv.revision = (
		      SELECT MAX(r2.revision) FROM subscription_revisions r2
		      WHERE r2.subscription_id = rv.subscription_id AND r2.effective_at <= ?
		  )
	`, model.SubscriptionModeNewSession, model.SubscriptionStatusActive, event.AppID, event.ReceivedAt, event.ReceivedAt)
	if err != nil {
		return nil, fmt.Errorf("failed to query new-session subscriptions: %w", err)
	}

	var pending []newSessionRow
	for nRows.Next() {
		var row newSessionRow
		var filtersJSON string
		var setupJSON, deadline, budgetJSON, delivery sql.NullString
		var generation string
		var notifyInt, onceInt int
		if err := nRows.Scan(&row.id, &generation, &row.revision, &row.ownerID, &filtersJSON, &row.instruction, &notifyInt, &setupJSON, &onceInt, &deadline, &budgetJSON, &delivery, &row.resourceID); err != nil {
			nRows.Close()
			return nil, fmt.Errorf("failed to scan new-session subscription: %w", err)
		}
		row.budgetJSON = budgetJSON.String
		_ = json.Unmarshal([]byte(filtersJSON), &row.filters)
		if setupJSON.Valid && setupJSON.String != "" {
			_ = json.Unmarshal([]byte(setupJSON.String), &row.setup)
		}
		row.policyJSON = delivery.String
		if delivery.Valid && delivery.String != "" {
			var parsed model.DeliveryPolicy
			if json.Unmarshal([]byte(delivery.String), &parsed) == nil {
				row.policy = &parsed
			}
		}
		row.generation = generation
		row.notify = notifyInt != 0
		row.once = onceInt != 0
		row.deadline = deadline.String
		pending = append(pending, row)
	}
	if err := nRows.Err(); err != nil {
		nRows.Close()
		return nil, fmt.Errorf("new-session subscription rows error: %w", err)
	}
	nRows.Close()

	var runtimeTasks []runtimeTask
	// dispatchNow is the single clock of this matching pass: an expiry and a
	// once-consumption recorded for one event share one timestamp.
	dispatchNow := time.Now().UTC()

	for _, subscription := range pending {
		if !resourceSubscriptionMatches(event, subscription.resourceID, false, "") || (event.AudienceMode == model.AudienceModeOwner && subscription.ownerID != event.AudienceKey) {
			continue
		}
		if !subscriptionEventWithinDeadline(subscription.deadline, event.ReceivedAt) {
			// The event arrived at or after this subscription's deadline, so no
			// session is launched for it and the expiry is recorded now.
			if _, err := expireSubscriptionTx(ctx, tx, subscription.id, subscription.deadline, dispatchNow); err != nil {
				return nil, err
			}
			continue
		}
		condMatch, _ := MatchesConditions(event, subscription.filters)
		if !condMatch {
			continue
		}

		// The owner sees the event as unseen on its own Pad. The launched session's
		// notification state is decided separately by enable-notify, when that
		// session registers.
		_, err = tx.ExecContext(ctx, `
			INSERT OR IGNORE INTO event_states (subscriber_id, event_id, seen, notification_cleared, notification_replaced, notify)
			VALUES (?, ?, 0, 0, 0, 0)
		`, subscription.ownerID, event.ID)
		if err != nil {
			return nil, fmt.Errorf("failed to insert owner event state: %w", err)
		}

		// A windowed subscription starts one session for the whole window: the event
		// joins its batch here, and the single trigger is recorded when the window
		// closes, from the revision frozen in the batch.
		if deliveryWindowed(subscription.policy) {
			if _, err := appendDeliveryEventTx(ctx, tx, deliverySubscription{
				ID:         subscription.id,
				Revision:   subscription.revision,
				Generation: subscription.generation,
				Mode:       model.SubscriptionModeNewSession,
				OwnerID:    subscription.ownerID,
				AppID:      event.AppID,
				Notify:     subscription.notify,
				Policy:     subscription.policy,
				PolicyJSON: subscription.policyJSON,
			}, event, mode == modeRecovery); err != nil {
				return nil, err
			}
			continue
		}

		// One trigger per subscription and event: a re-delivered event never creates
		// a second creation request, and the unique index keeps that true under a
		// race. The storage column keeps its historical name; its value is a
		// subscription id.
		var existingTrgID string
		errTrg := tx.QueryRowContext(ctx, `SELECT id FROM triggers WHERE event_id = ? AND rule_id = ?`, event.ID, subscription.id).Scan(&existingTrgID)
		if errTrg == nil && existingTrgID != "" {
			continue
		}

		setup := subscription.setup
		settings := model.AgentSettings{
			Runtime:   setup.Runtime,
			Harness:   setup.Harness,
			Workspace: setup.Workspace,
			Args:      setup.Args,
		}
		settingsBytes, _ := json.Marshal(settings)
		notifyInt := 0
		if subscription.notify {
			notifyInt = 1
		}

		// Recovery records the trigger without delivering it: an unindexed event's
		// original creation intent is preserved and visible, but never re-fired.
		// Every live admission resolves its execution target here, inside the same
		// transaction, so a snapshot that cannot be created is recorded as a failure
		// with nothing left pending.
		status := "launching"
		statusError := ""
		// Set only by a dispatch that was actually charged; a refusal or a failed
		// target never reaches the delivery list.
		var charge *launchBudgetCharge
		switch {
		case mode == modeRecovery:
			status = "pending"
		case deliveryQuiet(subscription.policy, event.ReceivedAt):
			// A quiet period starts nothing and charges nothing. The reason stays on
			// the trigger record, which is where a listener looks when no session
			// appeared; the event keeps its owner badge.
			status = TriggerStatusFailed
			statusError = deliveryQuietReason
		default:
			// The execution target is resolved before the budget is charged: a
			// snapshot that can never launch is a visible failure and charges nothing.
			if targetErr := s.verifyRuntimeTarget(setup); targetErr != nil {
				status = "failed"
				statusError = targetErr.Error()
				break
			}
			// A live dispatch charges its frozen launch budget in the same transaction
			// that records the creation request as sent, and an exhausted budget is a
			// visible refusal: the event keeps its unseen state, the trigger row records
			// why nothing was started, and no creation request is delivered.
			refusal, charged, budgetErr := consumeLaunchBudgetTx(ctx, tx, subscription.id, subscription.budgetJSON)
			if budgetErr != nil {
				return nil, budgetErr
			}
			if refusal != "" {
				status = "failed"
				statusError = refusal
			}
			charge = charged
		}

		trgID := generateID("trg")
		reqID := generateID("rtreq")
		createdAt := time.Now().UTC()
		_, err = tx.ExecContext(ctx, `
			INSERT INTO triggers (id, event_id, rule_id, agent_id, settings_json, summary_json, instruction, status, error, runtime, runtime_request_id, notify, created_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		`, trgID, event.ID, subscription.id, subscription.ownerID, string(settingsBytes), string(summaryBytes), subscription.instruction,
			status, statusError, setup.Runtime, reqID, notifyInt, createdAt)
		if err != nil {
			return nil, fmt.Errorf("failed to insert trigger record: %w", err)
		}

		// A once subscription ends with the event that selected it, whatever the
		// launch outcome becomes: the selection is the terminal fact, the recorded
		// trigger stays as the visible outcome, and no later window re-runs it.
		if subscription.once {
			if _, err := consumeSubscriptionTx(ctx, tx, subscription.id, event.ID, dispatchNow); err != nil {
				return nil, err
			}
		}

		if status != "launching" {
			continue
		}

		runtimeTasks = append(runtimeTasks, runtimeTask{
			charge: *charge,
			trigger: model.Trigger{
				ID:               trgID,
				EventID:          event.ID,
				SubscriptionID:   subscription.id,
				AgentID:          subscription.ownerID,
				Runtime:          setup.Runtime,
				RuntimeRequestID: reqID,
				Settings:         settings,
				Summary:          event.Summary,
				Instruction:      subscription.instruction,
				Status:           "launching",
				CreatedAt:        createdAt,
			},
			req: model.RuntimeCreateRequest{
				RequestID:   reqID,
				TriggerID:   trgID,
				Runtime:     setup.Runtime,
				Harness:     setup.Harness,
				Workspace:   setup.Workspace,
				Args:        setup.Args,
				Instruction: subscription.instruction,
				GatewayURL:  s.gatewayURL,
				Event: model.RuntimeEvent{
					ID:         event.ID,
					AppID:      event.AppID,
					ResourceID: event.ResourceID,
					Type:       event.Type,
					Channel:    event.Channel,
					Summary:    event.Summary,
					ReceivedAt: event.ReceivedAt,
				},
			},
		})
	}

	return runtimeTasks, nil
}

// insertNotificationTx records one notification for one subscriber and one event,
// applying the same merge-key replacement the live dispatch path uses. It is shared
// by live matching and by the trigger link of a launched session, so both paths
// keep identical merge and retention semantics. It never injects the event into a
// Harness: delivery stays with the caller's notify task or the session's own read.
func insertNotificationTx(ctx context.Context, tx *sql.Tx, subscriberID, eventID, appID, summaryJSON string, receivedAt time.Time, mergeKey string) (model.Notification, error) {
	_, err := tx.ExecContext(ctx, `
		INSERT INTO event_states (subscriber_id, event_id, seen, notification_cleared, notification_replaced, notify)
		VALUES (?, ?, 0, 0, 0, 1)
		ON CONFLICT(subscriber_id, event_id) DO UPDATE SET notify = max(notify, excluded.notify)
	`, subscriberID, eventID)
	if err != nil {
		return model.Notification{}, fmt.Errorf("failed to insert event state: %w", err)
	}

	if mergeKey != "" {
		var replacedEventID string
		errMerge := tx.QueryRowContext(ctx, `
			SELECT event_id FROM notifications WHERE subscriber_id = ? AND app_id = ? AND merge_key = ?
		`, subscriberID, appID, mergeKey).Scan(&replacedEventID)
		if errMerge == nil && replacedEventID != "" {
			if _, err = tx.ExecContext(ctx, `
				UPDATE event_states SET notification_replaced = 1 WHERE subscriber_id = ? AND event_id = ?
			`, subscriberID, replacedEventID); err != nil {
				return model.Notification{}, fmt.Errorf("failed to update replaced notification state: %w", err)
			}
			if _, err = tx.ExecContext(ctx, `
				DELETE FROM notifications WHERE subscriber_id = ? AND app_id = ? AND merge_key = ?
			`, subscriberID, appID, mergeKey); err != nil {
				return model.Notification{}, fmt.Errorf("failed to delete replaced notification: %w", err)
			}
		}
	}

	notifID := generateID("notif")
	_, err = tx.ExecContext(ctx, `
		INSERT INTO notifications (id, subscriber_id, event_id, app_id, summary_json, received_at, merge_key)
		VALUES (?, ?, ?, ?, ?, ?, ?)
	`, notifID, subscriberID, eventID, appID, summaryJSON, receivedAt, mergeKey)
	if err != nil {
		return model.Notification{}, fmt.Errorf("failed to insert notification: %w", err)
	}

	var summary model.Summary
	_ = json.Unmarshal([]byte(summaryJSON), &summary)
	return model.Notification{
		ID:         notifID,
		EventID:    eventID,
		AppID:      appID,
		Summary:    summary,
		ReceivedAt: receivedAt,
	}, nil
}

// Ingest admits an event at Core's trusted boundary. Transport adapters and
// internal composition call it after their own verification established the source;
// an App publishing through its own scope enters through publishScoped, which
// re-derives identity after normalization instead of trusting it.
func (s *Service) Ingest(ctx context.Context, event model.Event) (model.Event, error) {
	return s.ingest(ctx, event, nil)
}

// appSourcePlatform is the one source platform Core stamps on events an App
// publishes through its own scope. Source metadata is gateway-owned: an App never
// declares its own verification or platform, so a publication through an App scope
// can never pass itself off as a verified system entry (the agent channel, a signed
// third-party webhook, or a trusted Inbox composition). Those entries keep their own
// trusted context because they build the source after their own check instead of
// publishing through this scope.
const appSourcePlatform = "app"

// publishScoped admits one event an App published through its own scope. Core
// owns identity on both sides of normalization: the ordinary source descriptor is
// applied before the catalog normalizer runs, so its trust gate treats the body as
// an unverified external publication (a system "from" stays refused), and the
// binding and descriptor are re-derived afterwards, so a normalizer that writes
// them is overridden. A normalized event that names another App is refused rather
// than silently rewritten. A normalizer may shape the payload, type and summary;
// it never gets a channel to write identity.
func (s *Service) publishScoped(ctx context.Context, appID string, event model.Event) (model.Event, error) {
	ctx = context.WithValue(ctx, appPublicationKey{}, appID)
	resourceID := event.ResourceID
	event.Source.Platform = appSourcePlatform
	event.Source.Verified = false
	return s.ingest(ctx, event, func(normalized model.Event) (model.Event, error) {
		if bound := strings.TrimSpace(normalized.AppID); bound != "" && bound != appID {
			return normalized, fmt.Errorf("%w: app scope %q cannot publish an event normalized for app %q", ErrForbidden, appID, bound)
		}
		normalized.AppID = appID
		if normalized.ResourceID != resourceID {
			return normalized, fmt.Errorf("%w: normalization cannot replace concrete resource identity", ErrForbidden)
		}
		normalized.Source.Platform = appSourcePlatform
		normalized.Source.Verified = false
		return normalized, nil
	})
}

// ingest admits one event: normalize, authorize the publication, deduplicate,
// publish to JetStream, then index and distribute it. The publish -> checkpoint ->
// index pipeline is serialized by pipelineMu so the persistent checkpoint always
// advances strictly in stream order.
//
// Only that pipeline holds the lock. The external work an admission selects - waiter
// wakeups, behavior dispatches and runtime creation requests - is queued as one turn
// while the lock is still held, so the queue is in stream order, and a single worker
// drains it after the lock is released. A behavior may therefore publish through an
// App context: that publication queues its own turn behind the events already queued
// and returns its admission result, so it can neither overtake them nor wait for a
// turn only it could dispatch.
func (s *Service) ingest(ctx context.Context, event model.Event, afterNormalize func(model.Event) (model.Event, error)) (model.Event, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return event, ErrClosed
	}
	s.mu.Unlock()

	s.pipelineMu.Lock()
	admitted, batches, err := s.admitLocked(ctx, event, afterNormalize)
	var turn *dispatchTurn
	if len(batches) > 0 {
		s.deliveryWG.Add(dispatchRuntimeCount(batches))
		// The queued turn must outlive the admitting call: a behavior may publish
		// with a context it cancels on return, and the caller of Publish may cancel
		// as soon as the admission is back. Values still come from the admitting
		// context, but cancellation is bounded by the service lifetime instead.
		turn = &dispatchTurn{
			ctx:     dispatchContext{values: ctx, lifetime: s.ctx},
			batches: batches,
			done:    make(chan struct{}),
		}
		s.dispatchMu.Lock()
		s.dispatchQ = append(s.dispatchQ, turn)
		s.dispatchMu.Unlock()
		s.dispatchWG.Add(1)
		s.wakeDispatch()
	}
	s.pipelineMu.Unlock()

	if turn == nil {
		return admitted, err
	}
	if inDispatchTurn(ctx) {
		// A publication made from inside a behavior owns its admission, not the turn
		// it is already running in: it is queued after the events that were already
		// queued and returns now, so it can neither overtake them nor wait on itself.
		return admitted, err
	}
	<-turn.done
	return admitted, err
}

// dispatchTurn is the external work one committed sequence selected, waiting to be
// drained in stream order by the dispatch worker.
type dispatchTurn struct {
	ctx     context.Context
	batches []dispatchBatch
	done    chan struct{}
}

// dispatchContext keeps the values of the admitting context but not its
// cancellation: a caller may cancel right after Publish returns, while the queued
// turn still has to run and record its results. Only the service lifetime bounds it,
// which is also what lets Close cancel in-flight dispatches.
type dispatchContext struct {
	values   context.Context
	lifetime context.Context
}

func (c dispatchContext) Deadline() (time.Time, bool) { return c.lifetime.Deadline() }
func (c dispatchContext) Done() <-chan struct{}       { return c.lifetime.Done() }
func (c dispatchContext) Err() error                  { return c.lifetime.Err() }
func (c dispatchContext) Value(key any) any           { return c.values.Value(key) }

// wakeDispatch nudges the worker without ever blocking an admission.
func (s *Service) wakeDispatch() {
	select {
	case s.dispatchWake <- struct{}{}:
	default:
	}
}

// dispatchLoop drains queued turns one at a time. It stops only when Close has
// stopped new work and every registered turn has been dispatched, which is what
// keeps Close from closing the database under a live dispatch.
func (s *Service) dispatchLoop() {
	for {
		s.dispatchMu.Lock()
		if len(s.dispatchQ) == 0 {
			s.dispatchMu.Unlock()
			select {
			case <-s.dispatchWake:
				continue
			case <-s.dispatchStop:
				return
			}
		}
		turn := s.dispatchQ[0]
		s.dispatchQ[0] = nil
		s.dispatchQ = s.dispatchQ[1:]
		s.dispatchMu.Unlock()

		s.dispatchBatches(turn.ctx, turn.batches)
		close(turn.done)
		s.dispatchWG.Done()
	}
}

// dispatchBatch is the external work one committed sequence selected. Keeping one
// batch per sequence, instead of grouping tasks by kind, is what keeps an earlier
// event's notification observable to its own behavior but never to a later event's.
type dispatchBatch struct {
	notify   []notifyTask
	behavior []dispatchTask
	runtime  []runtimeTask
}

// dispatchTurnKey marks the context a behavior dispatch runs with, so a publication
// made from that behavior is recognised as nested and is queued instead of waited on.
type dispatchTurnKey struct{}

func inDispatchTurn(ctx context.Context) bool {
	turn, _ := ctx.Value(dispatchTurnKey{}).(bool)
	return turn
}

// dispatchBatches runs one admitted event's external work in sequence order. The
// worker is the only caller, so batches never run alongside another admission's, no
// pipeline lock is held, and a behavior may publish again through an App scope.
// Results are still recorded synchronously and in order.
func (s *Service) dispatchBatches(ctx context.Context, batches []dispatchBatch) {
	turnCtx := context.WithValue(ctx, dispatchTurnKey{}, true)
	for _, batch := range batches {
		for _, task := range batch.notify {
			if task.suppress {
				continue
			}
			if task.sessionID == "" && task.ownerID != "" {
				s.holdUndeliveredNotificationForOwner(task.ownerID, &task.notification, task.eventIDs, "no_active_owner_session")
				continue
			}
			s.notifyWaiters(task.sessionID, &task.notification, task.eventIDs)
		}
		s.runBehaviors(turnCtx, batch.behavior)
		s.deliverRuntimeRequests(batch.runtime)
	}
}

// dispatchRuntimeCount reports how many runtime delivery credits the batches owe.
// The admitting caller registers them while it still holds the pipeline lock.
func dispatchRuntimeCount(batches []dispatchBatch) int {
	count := 0
	for _, batch := range batches {
		count += len(batch.runtime)
	}
	return count
}

// admitLocked runs the serialized admission pipeline. It indexes the event, closes
// every earlier unindexed sequence first, and collects the external work the
// committed sequences selected, one batch per sequence in stream order. The caller
// holds pipelineMu and registers the batch work before releasing it.
func (s *Service) admitLocked(ctx context.Context, event model.Event, afterNormalize func(model.Event) (model.Event, error)) (model.Event, []dispatchBatch, error) {
	// Close may have run while we were queued behind the pipeline lock.
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return event, nil, ErrClosed
	}
	s.mu.Unlock()

	var batches []dispatchBatch

	if s.catalog != nil && event.AppID != "" {
		normalized, err := s.catalog.Normalize(event.AppID, event)
		if err != nil {
			return event, nil, fmt.Errorf("%w: normalize failed: %v", ErrAdmissionRejected, err)
		}
		event = normalized
	}
	// Identity is Core's, not the catalog's: a normalizer shapes the payload, type
	// and summary, and whatever it wrote into the binding or the source descriptor is
	// re-derived here from the entry point that admitted the event.
	if afterNormalize != nil {
		rebound, err := afterNormalize(event)
		if err != nil {
			return event, nil, err
		}
		event = rebound
	}
	// The Task App is not an ordinary publisher. Its Events carry private
	// audiences and exact delivery facts that only the Task-App-scoped targeted
	// surface can compute, so a raw publication into it is refused here instead of
	// becoming a schema-valid Event no one could authorize.
	if strings.EqualFold(strings.TrimSpace(event.AppID), taskAppID) {
		return event, nil, fmt.Errorf("%w: Task App events are published only through the Task-App-scoped targeted surface", ErrAdmissionRejected)
	}
	// A profile-bound Event gets its private audience from the App's own binding
	// state before authorization, deduplication or append. A sender can never
	// choose it, and a publication the binding refuses never becomes an Event.
	if audienceEvent, err := s.resolveInboxAudience(ctx, event); err != nil {
		return event, nil, err
	} else {
		event = audienceEvent
	}
	if resourceEvent, err := s.resolveResourceAudience(ctx, event); err != nil {
		return event, nil, err
	} else {
		event = resourceEvent
	}

	// The publication itself is authorized before anything is deduplicated, published
	// or stored: the App that owns the target decides whether this caller may put an
	// event there, and a protected App without an authorizer is closed rather than
	// accepting an anonymous event. The request names the App and the channel the
	// normalized event actually carries - the same shared authorization every other
	// entry point asks - so authority over one resource never becomes authority over
	// another's. An App no catalog declares keeps the public behavior it had, because
	// Core owns no rule that could prove it protected, and reading the stored event
	// stays a separate decision: a publisher learns nothing it could not already read.
	protectedApp := false
	if event.AppID != "" {
		s.mu.Lock()
		publishAccess := model.AccessContextFrom(ctx)
		publishAccess.ResourceID = event.ResourceID
		ctx = model.WithAccessContext(ctx, publishAccess)
		_, publishErr := s.authorizePublish(ctx, event.AppID, event.Channel)
		if app, declared := s.catalogAppLocked(event.AppID); declared {
			protectedApp = app.Protected
		}
		s.mu.Unlock()
		if publishErr != nil {
			return event, nil, fmt.Errorf("%w: %w", ErrAdmissionRejected, publishErr)
		}
	}

	// Inbound timestamps are never trusted: the gateway stamps reception.
	event.ReceivedAt = time.Now().UTC()
	if event.ID == "" {
		event.ID = generateID("evt")
	}
	if event.OccurredAt.IsZero() || event.OccurredAt.After(event.ReceivedAt) {
		event.OccurredAt = event.ReceivedAt
	}
	if validator, ok := s.catalog.(model.AppEventValidator); ok && validator != nil {
		if err := validator.ValidateEvent(event.AppID, event); err != nil {
			// The App's compiled root schema is the same admission every publisher
			// gets: a rejected envelope creates no event, no notification and no
			// trigger, and "it came from this App" is never a substitute.
			return event, nil, fmt.Errorf("event envelope rejected by app %q schema: %w", event.AppID, err)
		}
	} else if protectedApp {
		// A protected App owes structural admission as well as the credential gate:
		// authorization answers who may publish, never what may be published. A
		// catalog that declares protection but provides no compiled root schema
		// cannot prove the envelope, so the gateway fails closed instead of skipping
		// the check. An App that declares no protection keeps the public behavior it
		// had, because Core owns no rule that would make its body structural.
		return event, nil, fmt.Errorf("protected app %q admits no event: the catalog provides no schema validation: %w", event.AppID, ErrForbidden)
	}

	// Admission sanitizes the caller-supplied source before anything is published or
	// stored. A published payload may carry arbitrary opaque Data, but the source
	// descriptor is gateway metadata and must never retain a credential a caller
	// smuggled into it: an Authorization, Cookie, proxy-authorization or session
	// header would otherwise be replayed to every reader of the retained event.
	event.Source.Headers = sanitizeSourceHeaders(event.Source.Headers)

	cutoff := time.Now().UTC().Add(-s.retention)

	if event.DedupKey != "" {
		var existing model.Event
		var summaryJSON, sourceJSON string
		var jsSeq uint64
		err := s.db.QueryRowContext(ctx, `
			SELECT id, app_id, type, channel, dedup_key, merge_key, occurred_at, received_at, summary_json, source_json, js_seq, resource_id, audience_mode, audience_key
			FROM events
			WHERE app_id = ? AND dedup_key = ? AND received_at >= ?
		`, event.AppID, event.DedupKey, cutoff).Scan(
			&existing.ID, &existing.AppID, &existing.Type, &existing.Channel,
			&existing.DedupKey, &existing.MergeKey, &existing.OccurredAt,
			&existing.ReceivedAt, &summaryJSON, &sourceJSON, &jsSeq, &existing.ResourceID, &existing.AudienceMode, &existing.AudienceKey,
		)
		if err == nil {
			_ = json.Unmarshal([]byte(summaryJSON), &existing.Summary)
			_ = json.Unmarshal([]byte(sourceJSON), &existing.Source)
			rawMsg, jsErr := s.js.GetMsg("AMG_EVENTS", jsSeq)
			if jsErr != nil {
				return event, nil, fmt.Errorf("failed to fetch deduplicated event payload from jetstream: %w", jsErr)
			}
			var fullEvt model.Event
			if unmarshalErr := json.Unmarshal(rawMsg.Data, &fullEvt); unmarshalErr != nil {
				return event, nil, fmt.Errorf("failed to unmarshal deduplicated event payload: %w", unmarshalErr)
			}
			existing.Data = fullEvt.Data
			existing.CorrelationID = fullEvt.CorrelationID
			existing.ReplyTo = fullEvt.ReplyTo
			if conflictErr := dedupEventPayloadConflict(existing, event, model.AccessContextFrom(ctx).OperationID); conflictErr != nil {
				return event, nil, conflictErr
			}
			return existing, nil, nil
		} else if !errors.Is(err, sql.ErrNoRows) {
			return event, nil, fmt.Errorf("failed to query dedup: %w", err)
		}
	}
	if frozen, err := s.ensureResourceAdmission(ctx, event); err != nil {
		return event, nil, err
	} else {
		event = frozen
	}

	// The durable profile admission is written only for an Event that survived
	// authorization, schema admission and deduplication, under its final stable
	// Event ID: a repeated attempt therefore stores one row instead of one per
	// try, and a deduplicated publication creates none.
	if event.AudienceMode == model.AudienceModeProfile && event.AppID == "inbox" {
		if err := s.ensureInboxProfileAdmission(ctx, event); err != nil {
			return event, nil, err
		}
	}

	subj := fmt.Sprintf("amg.events.%s.%s", event.AppID, event.Type)
	msg := nats.NewMsg(subj)
	msgBytes, err := json.Marshal(event)
	if err != nil {
		return event, nil, fmt.Errorf("failed to marshal event: %w", err)
	}
	msg.Data = msgBytes
	if event.DedupKey != "" {
		msg.Header.Set("Nats-Msg-Id", fmt.Sprintf("%s:%s", event.AppID, event.DedupKey))
	} else {
		msg.Header.Set("Nats-Msg-Id", fmt.Sprintf("%s:%s", event.AppID, event.ID))
	}

	pubAck, err := s.js.PublishMsg(msg)
	if err != nil {
		return event, nil, fmt.Errorf("jetstream publish failed: %w", err)
	}

	if pubAck.Duplicate {
		// The message is already in JetStream but this attempt must still guarantee
		// it ends up indexed: an earlier attempt may have published successfully and
		// then failed before indexing. Complete it in strict order first. Recovery
		// restores local state only, so it selects no external work.
		rawMsg, jsErr := s.js.GetMsg("AMG_EVENTS", pubAck.Sequence)
		if jsErr != nil {
			return event, nil, fmt.Errorf("failed to fetch duplicate pubAck original payload: %w", jsErr)
		}
		var origEvt model.Event
		if unmarshalErr := json.Unmarshal(rawMsg.Data, &origEvt); unmarshalErr != nil {
			return event, nil, fmt.Errorf("failed to unmarshal duplicate pubAck original payload: %w", unmarshalErr)
		}
		if _, catchUpErr := s.catchUpToSeq(ctx, pubAck.Sequence, cutoff, modeRecovery); catchUpErr != nil {
			return origEvt, nil, fmt.Errorf("failed to complete duplicate admission at seq %d: %w", pubAck.Sequence, catchUpErr)
		}
		if conflictErr := dedupEventPayloadConflict(origEvt, event, model.AccessContextFrom(ctx).OperationID); conflictErr != nil {
			return event, nil, conflictErr
		}
		return origEvt, nil, nil
	}

	jsSeq := pubAck.Sequence

	// Never bypass an unindexed sequence: close every earlier gap first, then
	// index this event. The checkpoint therefore advances strictly by one.
	if jsSeq > 1 {
		gapBatches, catchUpErr := s.catchUpToSeq(ctx, jsSeq-1, cutoff, modeAdmission)
		batches = append(batches, gapBatches...)
		if catchUpErr != nil {
			return event, batches, fmt.Errorf("failed to catch up gaps before sequence %d: %w", jsSeq, catchUpErr)
		}
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return event, batches, fmt.Errorf("failed to begin ingest tx: %w", err)
	}

	ownNotify, ownDispatch, ownRuntime, err := s.dispatchAndIndexTx(ctx, tx, jsSeq, event, cutoff, modeAdmission)
	if err != nil {
		_ = tx.Rollback()
		return event, batches, err
	}

	if err := tx.Commit(); err != nil {
		return event, batches, fmt.Errorf("failed to commit ingest tx: %w", err)
	}

	if len(ownNotify)+len(ownDispatch)+len(ownRuntime) > 0 {
		batches = append(batches, dispatchBatch{notify: ownNotify, behavior: ownDispatch, runtime: ownRuntime})
	}

	return event, batches, nil
}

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

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

// compactStrings trims and drops empty entries, so a stored list never carries
// blank identifiers.
func compactStrings(values []string) []string {
	out := []string{}
	for _, value := range values {
		if trimmed := strings.TrimSpace(value); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

// workspacesEquivalent compares the configured target workspace identities.
// Only the Runtime interprets relative paths and expands a target's home directory.
func workspacesEquivalent(a, b string) bool {
	return strings.TrimSpace(a) == strings.TrimSpace(b)
}

// stableOwnerID derives the durable owner identity of a session that registered no
// owner of its own: one harness plus one target workspace literal always resolve to
// the same identity, so a later session of that context is the same owner on any
// host that derives it. An incomplete context yields no identity rather than a
// shared placeholder, and the raw workspace decides whether the context is complete
// at all: canonicalizing a missing one into "." would hand every unbound caller of
// one harness the same identity, and with it the authority to list and cancel
// another's durable subscriptions.
func stableOwnerID(harness, workspace string) string {
	harness = strings.TrimSpace(harness)
	workspace = strings.TrimSpace(workspace)
	if harness == "" || workspace == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(harness + "\x00" + filepath.Clean(workspace)))
	return "agent_" + hex.EncodeToString(sum[:8])
}

// launchRuntime reports the execution target a session inherited from its launch
// binding. A session that never recorded one has none, and its subscriptions fall
// back to the owner Agent's default rather than to a locally invented target.
func launchRuntime(session *model.Subscriber) string {
	if session == nil || session.LaunchSettings == nil {
		return ""
	}
	return strings.TrimSpace(session.LaunchSettings.Runtime)
}

// launchHarness and launchWorkspace report the launch context a session inherited
// from its binding, falling back to its registered harness and workspace.
func launchHarness(session *model.Subscriber) string {
	if session == nil {
		return ""
	}
	if session.LaunchSettings != nil && strings.TrimSpace(session.LaunchSettings.Harness) != "" {
		return strings.TrimSpace(session.LaunchSettings.Harness)
	}
	return strings.TrimSpace(session.Harness)
}

// launchWorkspace reports the workspace a session inherited from its binding,
// falling back to its registered workspace. The literal is the target's own path
// spelling: the runtime that owns the machine expands it, so the gateway neither
// rewrites it here nor when it freezes a snapshot from it.
func launchWorkspace(session *model.Subscriber) string {
	if session == nil {
		return ""
	}
	if session.LaunchSettings != nil && strings.TrimSpace(session.LaunchSettings.Workspace) != "" {
		return strings.TrimSpace(session.LaunchSettings.Workspace)
	}
	return strings.TrimSpace(session.Workspace)
}

// containsString reports membership for the small identifier lists the launch
// contract compares (declared harnesses of a runtime).
func containsString(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

// emptyJSONList reports whether a stored JSON list holds no entries, so a
// re-submitted empty list never counts as a configuration change.
func emptyJSONList(raw string) bool {
	return raw == "" || raw == "null" || raw == "[]"
}

// Apps lists the Apps a subscriber has retained events for, with the unread count
// of each. The list is authorized per App: an App the request may not read is
// absent rather than empty, so the list never becomes an oracle for protected
// resources, and its unread count is computed over exactly the channels the
// request is authorized for.
func (s *Service) Apps(ctx context.Context, subscriberID string) ([]model.AppBadge, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}

	cutoff := s.retentionCutoff()
	grants := s.resolveReadGrants(ctx)

	appMap := make(map[string]model.App)
	catalogApps, err := s.catalogAppsLocked(ctx)
	if err != nil {
		return nil, err
	}
	for _, a := range catalogApps {
		appMap[a.ID] = a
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
		scope, ok := grants.scopeFor(appID)
		if !ok {
			continue
		}
		unread, err := s.unreadCountLocked(ctx, subscriberID, appID, cutoff, scope)
		if err != nil {
			return nil, err
		}

		result = append(result, model.AppBadge{
			App:         app,
			UnreadCount: unread,
		})
	}
	sort.Slice(result, func(i, j int) bool {
		return result[i].App.ID < result[j].App.ID
	})

	return result, nil
}

// unreadCountLocked counts the unseen retained events of one authorized App. A
// restricted scope counts only the channels it authorizes, so a badge can never
// exceed what the same credential may read. The caller must hold s.mu.
func (s *Service) unreadCountLocked(ctx context.Context, subscriberID, appID string, cutoff time.Time, scope model.AppAccessScope) (int, error) {
	channelPredicate, channelArgs := scopeChannelPredicate(scope, "e")
	audienceClause, audienceArgs, err := audiencePredicate(ctx, s.db, subscriberID, "e")
	if err != nil {
		return 0, err
	}
	query := `
		SELECT count(*)
		FROM event_states es
		JOIN events e ON es.event_id = e.id
		WHERE es.subscriber_id = ? AND e.app_id = ? AND es.seen = 0 AND e.received_at >= ?` + channelPredicate + audienceClause + `
	`
	args := append([]any{subscriberID, appID, cutoff}, channelArgs...)
	args = append(args, audienceArgs...)
	var unread int
	if err := s.db.QueryRowContext(ctx, query, args...).Scan(&unread); err != nil {
		return 0, fmt.Errorf("failed to count unread for app %s: %w", appID, err)
	}
	return unread, nil
}

func (s *Service) Events(ctx context.Context, subscriberID string, appID string, cursor string, limit int) (model.EventPage, error) {
	return s.eventsPage(ctx, subscriberID, appID, cursor, limit, false)
}

// EventsRetained reads the retained history of one App as an ascending, strictly
// paginated stream. The cursor is an index cursor bound to the App and to the
// channels the request authorizes, and a cursor pointing at history that has left
// the retention window is an explicit gap rather than an implicit replay: the
// caller is told the history it asked to continue no longer exists, and nothing is
// silently re-served.
func (s *Service) EventsRetained(ctx context.Context, subscriberID string, appID string, cursor string, limit int) (model.EventPage, error) {
	return s.eventsPage(ctx, subscriberID, appID, cursor, limit, true)
}

func (s *Service) eventsPage(ctx context.Context, subscriberID string, appID string, cursor string, limit int, retained bool) (model.EventPage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return model.EventPage{}, ErrClosed
	}

	appID = strings.TrimSpace(appID)
	if appID == "" {
		return model.EventPage{}, fmt.Errorf("%w: app is required", ErrInvalid)
	}
	// The read is authorized before any row is touched, so a caller without a
	// readable App learns nothing about the events behind it. A retained read needs
	// the App's retained-history capability on top of read authorization: an App
	// that never opted into historical access keeps serving only its delivered
	// events, so `scope=retained` is refused rather than enumerating its past.
	authorize := s.authorizeAppRead
	if retained {
		authorize = s.authorizeRetained
	}
	scope, err := authorize(ctx, appID, "", nil)
	if err != nil {
		return model.EventPage{}, err
	}

	cutoff := s.retentionCutoff()

	if limit <= 0 {
		limit = 20
	}
	if limit > 100 {
		limit = 100
	}

	// A restricted authorized scope reads only the channels it authorizes, so the
	// page can never contain an event from a resource the request does not hold.
	channelPredicate, channelArgs := scopeChannelPredicate(scope, "e")

	audienceClause, audienceArgs, err := audiencePredicate(ctx, s.db, subscriberID, "e")
	if err != nil {
		return model.EventPage{}, err
	}
	if !retained {
		return s.receivedEventsLocked(ctx, subscriberID, appID, cursor, limit, cutoff, channelPredicate+audienceClause, append(channelArgs, audienceArgs...))
	}

	// A retained read is the App's own history in index order. Its cursor is the
	// last index the caller already holds, bound to this App and to the channel
	// scope that authorized the page, so one resource's cursor can never continue
	// another resource's stream.
	cursorSeq := int64(0)
	if cursor != "" {
		boundSeq, err := decodeRetainedCursor(cursor, appID, scope)
		if err != nil {
			return model.EventPage{}, err
		}
		cursorSeq = boundSeq

		// History that has left the retention window cannot be continued, and it is
		// reported as a gap rather than silently skipped: the caller must know the
		// stream it was following is no longer complete.
		var oldestSeq sql.NullInt64
		if err := s.db.QueryRowContext(ctx, `
			SELECT MIN(e.seq) FROM events e
			WHERE e.app_id = ? AND e.received_at >= ?`+channelPredicate+`
		`, append([]any{appID, cutoff}, channelArgs...)...).Scan(&oldestSeq); err != nil {
			return model.EventPage{}, fmt.Errorf("failed to read retained history window: %w", err)
		}
		if !oldestSeq.Valid || cursorSeq < oldestSeq.Int64-1 {
			return model.EventPage{}, fmt.Errorf("%w: events after cursor %s have expired", ErrHistoryGap, cursor)
		}
	}

	query := `
		SELECT e.seq, e.id, e.app_id, e.type, e.summary_json, e.received_at,
		       es.seen, es.notification_cleared, es.notification_replaced, es.notify
		FROM events e
		LEFT JOIN event_states es ON e.id = es.event_id AND es.subscriber_id = ?
		WHERE e.app_id = ? AND e.received_at >= ?` + channelPredicate + audienceClause + `
		  AND e.seq > ?
		ORDER BY e.seq ASC LIMIT ?
	`
	args := append([]any{subscriberID, appID, cutoff}, channelArgs...)
	args = append(args, audienceArgs...)
	args = append(args, cursorSeq, limit)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return model.EventPage{}, fmt.Errorf("failed to query retained events: %w", err)
	}
	defer rows.Close()

	events := []model.EventRow{}
	lastSeq := cursorSeq
	for rows.Next() {
		var seq int64
		var row model.EventRow
		var summaryJSON string
		var seen, notifClr, notifRep, notify sql.NullInt64

		if err := rows.Scan(
			&seq, &row.ID, &row.AppID, &row.Type, &summaryJSON, &row.ReceivedAt,
			&seen, &notifClr, &notifRep, &notify,
		); err != nil {
			return model.EventPage{}, fmt.Errorf("failed to scan retained event row: %w", err)
		}

		_ = json.Unmarshal([]byte(summaryJSON), &row.Summary)
		row.State = model.EventState{
			SubscriberID:         subscriberID,
			EventID:              row.ID,
			Seen:                 seen.Valid && seen.Int64 != 0,
			NotificationCleared:  notifClr.Valid && notifClr.Int64 != 0,
			NotificationReplaced: notifRep.Valid && notifRep.Int64 != 0,
			Notify:               notify.Valid && notify.Int64 != 0,
		}
		events = append(events, row)
		lastSeq = seq
	}
	if err := rows.Err(); err != nil {
		return model.EventPage{}, fmt.Errorf("retained events rows error: %w", err)
	}

	nextCursor := ""
	if len(events) == limit {
		nextCursor = encodeRetainedCursor(appID, scope, lastSeq)
	}

	return model.EventPage{
		Events:     events,
		NextCursor: nextCursor,
	}, nil
}

// receivedEventsLocked is the default per-subscriber read: the events delivered to
// this subscriber, newest first. Its order and cursor semantics are unchanged.
func (s *Service) receivedEventsLocked(ctx context.Context, subscriberID, appID, cursor string, limit int, cutoff time.Time, channelPredicate string, channelArgs []any) (model.EventPage, error) {
	query := `
		SELECT e.seq, e.id, e.app_id, e.type, e.summary_json, e.received_at,
		       es.seen, es.notification_cleared, es.notification_replaced, es.notify
		FROM events e
		JOIN event_states es ON e.id = es.event_id
		WHERE es.subscriber_id = ? AND e.app_id = ? AND e.received_at >= ?` + channelPredicate + `
	`
	args := append([]any{subscriberID, appID, cutoff}, channelArgs...)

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
	defer rows.Close()

	var events []model.EventRow
	var lastSeq int64

	for rows.Next() {
		var seq int64
		var row model.EventRow
		var summaryJSON string
		var seen, notifClr, notifRep, notify int

		if err := rows.Scan(
			&seq, &row.ID, &row.AppID, &row.Type, &summaryJSON, &row.ReceivedAt,
			&seen, &notifClr, &notifRep, &notify,
		); err != nil {
			return model.EventPage{}, fmt.Errorf("failed to scan event row: %w", err)
		}

		_ = json.Unmarshal([]byte(summaryJSON), &row.Summary)
		row.State = model.EventState{
			SubscriberID:         subscriberID,
			EventID:              row.ID,
			Seen:                 seen != 0,
			NotificationCleared:  notifClr != 0,
			NotificationReplaced: notifRep != 0,
			Notify:               notify != 0,
		}
		events = append(events, row)
		lastSeq = seq
	}
	if err := rows.Err(); err != nil {
		return model.EventPage{}, fmt.Errorf("events rows error: %w", err)
	}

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
	var evt model.Event
	readCommitted := false
	s.mu.Lock()
	defer func() {
		s.mu.Unlock()
		if readCommitted {
			s.notifyEventRead(ctx, evt)
		}
	}()
	if s.closed {
		return model.EventDetail{}, ErrClosed
	}

	cutoff := s.retentionCutoff()

	var summaryJSON, sourceJSON string
	var jsSeq uint64
	err := s.db.QueryRowContext(ctx, `
		SELECT js_seq, id, app_id, type, channel, dedup_key, merge_key, occurred_at, received_at, summary_json, source_json, audience_mode, audience_key, resource_id
		FROM events
		WHERE id = ? AND received_at >= ?
	`, eventID, cutoff).Scan(
		&jsSeq, &evt.ID, &evt.AppID, &evt.Type, &evt.Channel, &evt.DedupKey, &evt.MergeKey,
		&evt.OccurredAt, &evt.ReceivedAt, &summaryJSON, &sourceJSON, &evt.AudienceMode, &evt.AudienceKey, &evt.ResourceID,
	)
	if err == nil {
		allowed, audienceErr := eventAudienceAllows(ctx, s.db, evt.AppID, subscriberID, evt.ID, evt.AudienceMode, evt.AudienceKey)
		if audienceErr != nil {
			return model.EventDetail{}, audienceErr
		}
		if !allowed {
			// An unauthorized audience is reported exactly like an unknown Event:
			// the refusal creates no EventState and reveals no existence.
			return model.EventDetail{}, ErrNotFound
		}
		// The App that owns this event decides whether the request may read it. A
		// protected App whose canonical channel the request does not authorize is
		// refused before the body is fetched from JetStream and before any seen
		// state is written, so an unauthorized read can never change delivery state
		// as a side effect of being refused.
		access := model.AccessContextFrom(ctx)
		if access.ResourceID != "" && access.ResourceID != evt.ResourceID {
			return model.EventDetail{}, ErrForbidden
		}
		access.ResourceID = evt.ResourceID
		ctx = model.WithAccessContext(ctx, access)
		ctx = context.WithValue(ctx, resourceEventReadKey{}, true)
		if _, authErr := s.authorizeAppRead(ctx, evt.AppID, evt.Channel, nil); authErr != nil {
			return model.EventDetail{}, authErr
		}
	}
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
	evt.CorrelationID = fullEvent.CorrelationID
	evt.ReplyTo = fullEvent.ReplyTo
	// Private audience is enforcement state, never detail content.
	evt.AudienceMode = ""
	evt.AudienceKey = ""

	var state model.EventState
	var seen, notifClr, notifRep, notify int
	errState := s.db.QueryRowContext(ctx, `
		SELECT seen, notification_cleared, notification_replaced, notify
		FROM event_states
		WHERE subscriber_id = ? AND event_id = ?
	`, subscriberID, eventID).Scan(&seen, &notifClr, &notifRep, &notify)

	if errState == nil {
		state = model.EventState{
			SubscriberID:         subscriberID,
			EventID:              eventID,
			Seen:                 seen != 0,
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
			INSERT INTO event_states (subscriber_id, event_id, seen, notification_cleared, notification_replaced, notify)
			VALUES (?, ?, 1, 1, ?, ?)
			ON CONFLICT(subscriber_id, event_id) DO UPDATE SET seen = 1, notification_cleared = 1
		`, subscriberID, eventID, notifRep, notify)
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
		readCommitted = true
	}

	// The runtime identity of every trigger is part of the detail: the execution
	// target, the original creation request id an unknown outcome must be queried
	// by, and the receipt a runtime handed back are all read here, so an operator
	// never has to open the database to see what was asked of which runtime.
	trgRows, errTrg := s.db.QueryContext(ctx, `
		SELECT `+triggerColumns+`
		FROM triggers
		WHERE event_id = ?
	`, eventID)
	if errTrg != nil {
		return model.EventDetail{}, fmt.Errorf("failed to query triggers for event: %w", errTrg)
	}

	var triggers []model.Trigger
	for trgRows.Next() {
		trigger, err := scanTrigger(trgRows)
		if err != nil {
			trgRows.Close()
			return model.EventDetail{}, fmt.Errorf("failed to scan trigger: %w", err)
		}
		triggers = append(triggers, trigger)
	}
	if err := trgRows.Err(); err != nil {
		trgRows.Close()
		return model.EventDetail{}, fmt.Errorf("trigger rows error: %w", err)
	}
	trgRows.Close()

	// Behavior outcomes for this event and subscriber are embedded so any single
	// detail read, including the Agent amg_open path, sees them without a separate
	// lookup.
	behaviorResults, errBeh := s.behaviorResultsForEvent(ctx, subscriberID, eventID)
	if errBeh != nil {
		return model.EventDetail{}, errBeh
	}

	return model.EventDetail{
		Event:           evt,
		State:           state,
		Triggers:        triggers,
		BehaviorResults: behaviorResults,
	}, nil
}

func (s *Service) Notifications(ctx context.Context, subscriberID string) ([]model.Notification, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}

	cutoff := s.retentionCutoff()
	// The read scope is part of the query, resolved before any result set opens:
	// this database serves one connection, so authorizing row by row would have to
	// wait for the connection the listing already holds while the request keeps
	// the core mutex. One resolved predicate keeps exactly the notifications an
	// authorized App and channel cover - including the owner relation - without
	// that wait.
	scopePredicate, scopeArgs, err := s.eventScopePredicateLocked(ctx, "", "e")
	if err != nil {
		return nil, err
	}
	scopeClause := ""
	if scopePredicate != "" {
		scopeClause = " AND (" + scopePredicate + ")"
	}
	audienceClause, audienceArgs, err := audiencePredicate(ctx, s.db, subscriberID, "e")
	if err != nil {
		return nil, err
	}

	rows, err := s.db.QueryContext(ctx, `
		SELECT n.id, n.event_id, n.app_id, n.summary_json, n.received_at
		FROM notifications n
		JOIN event_states es ON n.subscriber_id = es.subscriber_id AND n.event_id = es.event_id
		JOIN events e ON n.event_id = e.id
		WHERE n.subscriber_id = ? AND es.notification_cleared = 0 AND es.notification_replaced = 0 AND e.received_at >= ?`+scopeClause+audienceClause+`
		ORDER BY n.received_at DESC
	`, append(append([]any{subscriberID, cutoff}, scopeArgs...), audienceArgs...)...)
	if err != nil {
		return nil, fmt.Errorf("failed to query notifications: %w", err)
	}
	defer rows.Close()

	var result []model.Notification
	for rows.Next() {
		var notif model.Notification
		var sumJSON string
		if err := rows.Scan(&notif.ID, &notif.EventID, &notif.AppID, &sumJSON, &notif.ReceivedAt); err != nil {
			return nil, fmt.Errorf("failed to scan notification: %w", err)
		}
		_ = json.Unmarshal([]byte(sumJSON), &notif.Summary)
		result = append(result, notif)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("notification rows error: %w", err)
	}

	return result, nil
}

func (s *Service) Clear(ctx context.Context, subscriberID string, req model.ClearRequest) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}

	// A clear only ever touches events this request may read, and the predicate is
	// resolved before any transaction opens: resolving it runs a query of its own,
	// and this database is limited to one connection, so resolving it inside the
	// transaction would block on the connection the transaction already holds.
	scopePredicate, scopeArgs, err := s.authorizedEventScopeLocked(ctx, req.AppID)
	if err != nil {
		return err
	}
	audienceClause, audienceArgs, err := audiencePredicate(ctx, s.db, subscriberID, "events")
	if err != nil {
		return err
	}
	if scopePredicate == "" {
		scopePredicate = "1=1"
	}
	scopePredicate += audienceClause
	scopeArgs = append(scopeArgs, audienceArgs...)
	if req.EventID != "" {
		var count int
		args := append([]any{req.EventID}, scopeArgs...)
		if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM events WHERE id = ? AND (`+scopePredicate+`)`, args...).Scan(&count); err != nil {
			return err
		}
		if count == 0 {
			var resourceID string
			if err := s.db.QueryRowContext(ctx, `SELECT resource_id FROM events WHERE id = ?`, req.EventID).Scan(&resourceID); err == nil && resourceID != "" {
				return ErrForbidden
			}
		}
	}
	eventScope := ""
	if scopePredicate != "" {
		eventScope = ` AND event_id IN (SELECT id FROM events WHERE ` + scopePredicate + `)`
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to begin clear tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	switch req.Target {
	case "notifications":
		// Clearing notifications marks them read for the notification surface only.
		// It never marks the event seen: the badge and the notification are separate
		// surfaces, and clearing one never silently clears the other.
		args := append([]any{subscriberID}, scopeArgs...)
		if req.EventID != "" {
			// One argument list expanded once: a scalar argument may never be mixed
			// with a slice expansion in the same call.
			eventArgs := append([]any{subscriberID, req.EventID}, scopeArgs...)
			_, err := tx.ExecContext(ctx, `
				UPDATE event_states SET notification_cleared = 1
				WHERE subscriber_id = ? AND event_id = ?`+eventScope+`
			`, eventArgs...)
			if err != nil {
				return fmt.Errorf("failed to clear notification state: %w", err)
			}
			_, err = tx.ExecContext(ctx, `
				DELETE FROM notifications WHERE subscriber_id = ? AND event_id = ?`+eventScope+`
			`, eventArgs...)
			if err != nil {
				return fmt.Errorf("failed to delete notification: %w", err)
			}
		} else {
			_, err := tx.ExecContext(ctx, `
				UPDATE event_states SET notification_cleared = 1
				WHERE subscriber_id = ?`+eventScope+`
			`, args...)
			if err != nil {
				return fmt.Errorf("failed to clear notification states: %w", err)
			}
			_, err = tx.ExecContext(ctx, `
				DELETE FROM notifications
				WHERE subscriber_id = ? AND event_id IN (SELECT id FROM events WHERE 1=1`+appScopeClause(scopePredicate)+`)
			`, args...)
			if err != nil {
				return fmt.Errorf("failed to delete notifications: %w", err)
			}
		}
	case "badges":
		// Clearing badges marks the selected authorized events seen; notifications
		// are untouched, because the two surfaces are independent. An event-scoped
		// clear marks exactly that one authorized event; the fan-out clear marks
		// every authorized one.
		if req.EventID != "" {
			eventArgs := append([]any{subscriberID, req.EventID}, scopeArgs...)
			_, err := tx.ExecContext(ctx, `
				UPDATE event_states SET seen = 1
				WHERE subscriber_id = ? AND event_id = ?`+eventScope+`
			`, eventArgs...)
			if err != nil {
				return fmt.Errorf("failed to clear badge: %w", err)
			}
		} else {
			args := append([]any{subscriberID}, scopeArgs...)
			_, err := tx.ExecContext(ctx, `
				UPDATE event_states SET seen = 1
				WHERE subscriber_id = ?`+eventScope+`
			`, args...)
			if err != nil {
				return fmt.Errorf("failed to clear badges: %w", err)
			}
		}
	default:
		return ErrInvalid
	}

	return tx.Commit()
}

// appScopeClause renders an authorized event predicate inside a subquery that has
// no outer app filter of its own.
func appScopeClause(predicate string) string {
	if predicate == "" {
		return ""
	}
	return " AND (" + predicate + ")"
}

// Wait blocks for the next notification delivered to subscriberID, bounded by
// timeout and by both the caller context and the service lifetime. It always
// returns: a shutdown or a cancelled caller context ends the wait instead of
// leaving a waiter that only a never-arriving timer could release.
// A notification whose App and channel the request does not authorize is never
// handed out: it is skipped and the wait continues, so a credential that lost its
// authority cannot be handed a signal through a long poll.
//
// The long poll's own response is a delivery boundary: the wake receipt is
// written for every event the returned notification carries before Wait returns,
// so the harness that answers right after receiving it finds the evidence. A
// response that never reaches the client cannot be observed from here; the
// process still handed an authorized wake to its transport, which is the
// strongest fact a long poll can prove on its own.
func (s *Service) Wait(ctx context.Context, subscriberID string, timeout time.Duration) (*model.Notification, error) {
	ch := make(chan notificationWake, 1)
	if !s.addWaiter(subscriberID, ch) {
		return nil, ErrClosed
	}
	defer s.removeWaiter(subscriberID, ch)

	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	deadline := time.Now().Add(timeout)

	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return nil, nil
		}
		timer := time.NewTimer(remaining)
		select {
		case wake, ok := <-ch:
			timer.Stop()
			if !ok {
				return nil, ErrClosed
			}
			if !s.notificationAuthorized(ctx, wake.Notification) {
				continue
			}
			if _, err := s.recordWakeDelivery(ctx, subscriberID, wake.EventIDs); err != nil {
				return nil, err
			}
			return wake.Notification, nil
		case <-timer.C:
			return nil, nil
		case <-s.ctx.Done():
			timer.Stop()
			return nil, ErrClosed
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		}
	}
}

// notificationAuthorized reports whether the requesting context may receive one
// notification. The event's stored channel is what decides it, because an authorized
// scope is always a set of canonical channels.
func (s *Service) notificationAuthorized(ctx context.Context, notif *model.Notification) bool {
	if notif == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false
	}
	grants := s.resolveReadGrants(ctx)
	if grants.all || notif.AppID == "group" {
		return true
	}
	var channel string
	if err := s.db.QueryRowContext(ctx, `SELECT channel FROM events WHERE id = ?`, notif.EventID).Scan(&channel); err != nil {
		return false
	}
	return s.grantAllowsChannelLocked(ctx, grants, notif.AppID, channel)
}

func (s *Service) Triggers(ctx context.Context, subscriberID string) ([]model.Trigger, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}

	query := `SELECT ` + triggerColumns + ` FROM triggers`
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
		trigger, err := scanTrigger(rows)
		if err != nil {
			rows.Close()
			return nil, fmt.Errorf("failed to scan trigger: %w", err)
		}
		result = append(result, trigger)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, fmt.Errorf("triggers rows error: %w", err)
	}
	rows.Close()

	return result, nil
}

// Send publishes one message on behalf of a session. The target determines the
// destination App: the Inbox App owns every live message address, and the App
// owns its payload shape and message composition, while Core admits and ingests
// the composed event. A target no App resolves - a bare session id, a
// channel:<name> broadcast, or anything else - is refused here instead of being
// reinterpreted locally: the old agent_message paths were cut over, and channel
// broadcast is not part of this contract. Deduplication is scoped to session +
// operation ID when an operation ID is present.
func (s *Service) Send(ctx context.Context, sessionID string, req model.SendRequest) (model.Event, error) {
	outcome, err := s.sendMessage(ctx, sessionID, req, false)
	if err != nil {
		return model.Event{}, err
	}
	if outcome.Event == nil {
		return model.Event{}, fmt.Errorf("%w: target resolved to outbound delivery without an internal event", ErrInvalid)
	}
	return *outcome.Event, nil
}

// SendWithOutcome publishes or delivers one message on behalf of a session.
// For event-composing Apps (such as Inbox), it admits an Event and returns
// outcome.Event; for Apps implementing AppOutboundSender (such as the Feishu
// channel plugin), it authorizes the bound resource owner, opens a ToolCallScope,
// delivers through the App, and returns outcome.Receipt.
func (s *Service) SendWithOutcome(ctx context.Context, sessionID string, req model.SendRequest) (model.SendOutcome, error) {
	return s.sendMessage(ctx, sessionID, req, true)
}

func (s *Service) sendMessage(ctx context.Context, sessionID string, req model.SendRequest, allowOutbound bool) (model.SendOutcome, error) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return model.SendOutcome{}, fmt.Errorf("%w: session ID is required", ErrInvalid)
	}
	sub, err := s.Subscriber(ctx, sessionID)
	if err != nil {
		return model.SendOutcome{}, fmt.Errorf("%w: session %q: %v", ErrInvalid, sessionID, err)
	}
	if sub.Kind != "session" {
		return model.SendOutcome{}, fmt.Errorf("%w: %s is a %s, not a session", ErrInvalid, sessionID, sub.Kind)
	}
	if sub.Status == "ended" {
		return model.SendOutcome{}, fmt.Errorf("%w: session %q has ended", ErrInvalid, sessionID)
	}
	target, err := normalizeAndValidateSendRequest(&req)
	if err != nil {
		return model.SendOutcome{}, err
	}

	app, resourceID := s.resolveSendTarget(target)
	if app == "" {
		// A bare session id was the removed agent_message direct path. Default
		// addresses are retired Inbox routes too, so a registered session or owner
		// id is not a destination by itself: it is reached through a named Inbox it
		// subscribed to, or through the Task message API.
		hint := ""
		if direct, subErr := s.Subscriber(ctx, target); subErr == nil && direct.Kind == "session" {
			hint = fmt.Sprintf("; %q is a registered session, which is reached through a named Inbox it subscribed to", target)
		}
		return model.SendOutcome{}, fmt.Errorf("%w: target %q does not resolve to an App: use a named inbox.<id> or a registered app resource%s", ErrInvalid, target, hint)
	}

	s.mu.Lock()
	composer := s.composer
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return model.SendOutcome{}, ErrClosed
	}
	if composer == nil {
		return model.SendOutcome{}, fmt.Errorf("%w: app %q does not compose messages", ErrInvalid, app)
	}

	if allowOutbound {
		if outbound, ok := composer.(model.AppOutboundSender); ok && outbound.SupportsOutboundSend(app) {
			return s.sendOutboundAppMessage(ctx, outbound, sub, app, resourceID, req)
		}
	}

	if hasSendExtensions(req) {
		return model.SendOutcome{}, fmt.Errorf("%w: app %q does not support reply or card rendering extensions", ErrInvalid, app)
	}

	composed, err := composer.ComposeMessage(ctx, app, sessionID, req)
	if err != nil {
		return model.SendOutcome{}, err
	}

	// A send is one-way: the retired default addresses provide no routable reply
	// target, so reply_to stays empty for every App. Task messages are the only
	// route with an explicit reply address, and they use agent://@amg/<task_id>
	// through the participant-checked Task message API.

	accessCtx := model.AccessContextFrom(ctx)
	if opID := strings.TrimSpace(accessCtx.OperationID); opID != "" && composed.DedupKey == "" {
		composed.DedupKey = operationDedupKey(sessionID, opID)
	}

	admitted, err := s.Ingest(ctx, composed)
	if err != nil {
		return model.SendOutcome{}, err
	}
	return model.SendOutcome{Event: &admitted}, nil
}

func normalizeAndValidateSendRequest(req *model.SendRequest) (string, error) {
	if req.Format == "" {
		req.Format = "amg.message.v1"
	} else if req.Format != "amg.message.v1" {
		return "", fmt.Errorf("%w: unsupported format %q, must be amg.message.v1", ErrInvalid, req.Format)
	}

	target := strings.TrimSpace(req.Target)
	if target == "" {
		return "", fmt.Errorf("%w: target is required", ErrInvalid)
	}
	if strings.HasPrefix(target, "channel:") {
		return "", fmt.Errorf("%w: channel broadcast was removed with the agent_message App; send to a named Inbox or a registered app resource", ErrInvalid)
	}

	req.Mode = strings.TrimSpace(req.Mode)
	req.MessageID = strings.TrimSpace(req.MessageID)
	req.ReplyToEventID = strings.TrimSpace(req.ReplyToEventID)
	req.RenderMode = strings.TrimSpace(req.RenderMode)

	switch req.Mode {
	case "":
		switch {
		case req.ReplyToEventID != "" && req.MessageID != "":
			return "", fmt.Errorf("%w: reply_to_event_id and message_id cannot be combined", ErrInvalid)
		case req.ReplyToEventID != "":
			req.Mode = "reply"
		case req.MessageID != "":
			req.Mode = "update"
		default:
			req.Mode = "send"
		}
	case "send":
		if req.ReplyToEventID != "" {
			return "", fmt.Errorf("%w: reply_to_event_id cannot be set when mode is send", ErrInvalid)
		}
		if req.MessageID != "" {
			return "", fmt.Errorf("%w: message_id cannot be set when mode is send", ErrInvalid)
		}
	case "reply":
		if req.ReplyToEventID == "" {
			return "", fmt.Errorf("%w: reply_to_event_id is required when mode is reply", ErrInvalid)
		}
		if req.MessageID != "" {
			return "", fmt.Errorf("%w: message_id cannot be set when mode is reply", ErrInvalid)
		}
	case "update":
		if req.MessageID == "" {
			return "", fmt.Errorf("%w: message_id is required when mode is update", ErrInvalid)
		}
		if req.ReplyToEventID != "" {
			return "", fmt.Errorf("%w: reply_to_event_id cannot be set when mode is update", ErrInvalid)
		}
	default:
		return "", fmt.Errorf("%w: unsupported mode %q, must be send, reply, or update", ErrInvalid, req.Mode)
	}

	if req.ReplyInThread && req.Mode != "reply" {
		return "", fmt.Errorf("%w: reply_in_thread is only supported when mode is reply", ErrInvalid)
	}

	if req.RenderMode != "" && req.RenderMode != "card" && req.RenderMode != "text" {
		return "", fmt.Errorf("%w: unsupported render_mode %q, must be card or text", ErrInvalid, req.RenderMode)
	}

	trimmedCard := bytes.TrimSpace(req.Card)
	if len(trimmedCard) > 0 && !bytes.Equal(trimmedCard, []byte("null")) {
		if !bytes.HasPrefix(trimmedCard, []byte("{")) || !bytes.HasSuffix(trimmedCard, []byte("}")) {
			return "", fmt.Errorf("%w: card must be a JSON object", ErrInvalid)
		}
		var obj map[string]any
		if err := json.Unmarshal(trimmedCard, &obj); err != nil || obj == nil {
			return "", fmt.Errorf("%w: card must be a JSON object", ErrInvalid)
		}
		req.Card = json.RawMessage(trimmedCard)
		if req.RenderMode == "text" {
			return "", fmt.Errorf("%w: card cannot be combined with render_mode \"text\"", ErrInvalid)
		}
	} else {
		req.Card = nil
	}

	trimmedCardSpec := bytes.TrimSpace(req.CardSpec)
	if len(trimmedCardSpec) > 0 && !bytes.Equal(trimmedCardSpec, []byte("null")) {
		if !bytes.HasPrefix(trimmedCardSpec, []byte("{")) || !bytes.HasSuffix(trimmedCardSpec, []byte("}")) {
			return "", fmt.Errorf("%w: card_spec must be a JSON object", ErrInvalid)
		}
		var obj map[string]any
		if err := json.Unmarshal(trimmedCardSpec, &obj); err != nil || obj == nil {
			return "", fmt.Errorf("%w: card_spec must be a JSON object", ErrInvalid)
		}
		req.CardSpec = json.RawMessage(trimmedCardSpec)
		if req.RenderMode == "text" {
			return "", fmt.Errorf("%w: card_spec cannot be combined with render_mode \"text\"", ErrInvalid)
		}
	} else {
		req.CardSpec = nil
	}

	if len(req.Card) > 0 && len(req.CardSpec) > 0 {
		return "", fmt.Errorf("%w: card_spec cannot be combined with card", ErrInvalid)
	}

	if req.Mode == "update" {
		if req.RenderMode == "text" {
			return "", fmt.Errorf("%w: render_mode \"text\" is not supported when mode is update", ErrInvalid)
		}
		if len(req.CardSpec) == 0 && len(req.Card) == 0 {
			return "", fmt.Errorf("%w: card_spec or card is required when mode is update", ErrInvalid)
		}
	}

	return target, nil
}

func hasSendExtensions(req model.SendRequest) bool {
	return req.Mode == "reply" || req.Mode == "update" || req.MessageID != "" || req.ReplyToEventID != "" || req.ReplyInThread || req.RenderMode != "" || len(req.Card) > 0 || len(req.CardSpec) > 0
}

func (s *Service) resolveSendTarget(target string) (string, string) {
	var app, resourceID string
	if resolver, ok := s.composer.(model.AppTargetResourceResolver); ok && resolver != nil {
		app, resourceID = resolver.ResolveTarget(target)
	} else if resolver, ok := s.catalog.(model.AppTargetResourceResolver); ok && resolver != nil {
		app, resourceID = resolver.ResolveTarget(target)
	} else if resolver, ok := s.composer.(model.AppTargetResolver); ok && resolver != nil {
		app = resolver.ResolveTargetApp(target)
	} else if resolver, ok := s.catalog.(model.AppTargetResolver); ok && resolver != nil {
		app = resolver.ResolveTargetApp(target)
	} else if s.catalog != nil {
		for _, a := range s.catalog.Apps() {
			for _, res := range a.Resources {
				if res.ID == target || res.Channel == target {
					app, resourceID = a.ID, res.ID
					break
				}
			}
			if app != "" {
				break
			}
		}
	}
	// The Inbox App's own address spelling stays routable even for a catalog that
	// answers no target resolver: an explicit inbox.<id> names that App, while the
	// removed agent_message spellings (a bare session id, channel:<name>) do not.
	if app == "" && (strings.HasPrefix(target, "inbox.") || strings.HasPrefix(target, "inb_")) {
		app = "inbox"
		resourceID = strings.TrimPrefix(target, "inbox.")
	}
	return app, resourceID
}

func (s *Service) sendOutboundAppMessage(ctx context.Context, outbound model.AppOutboundSender, sub model.Subscriber, appID, resourceID string, req model.SendRequest) (model.SendOutcome, error) {
	if resourceID == "" {
		return model.SendOutcome{}, fmt.Errorf("%w: outbound send to app %q requires a concrete resource target", ErrForbidden, appID)
	}
	gate := s.resourceGate(appID, resourceID)
	gate.RLock()
	defer gate.RUnlock()

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return model.SendOutcome{}, ErrClosed
	}
	catalogApp, appOK := s.catalogAppLocked(appID)
	if !appOK || !catalogApp.Enabled {
		s.mu.Unlock()
		return model.SendOutcome{}, fmt.Errorf("%w: app %q is disabled", ErrForbidden, appID)
	}
	if _, declared := s.declaredResourceLocked(appID, resourceID); !declared {
		s.mu.Unlock()
		return model.SendOutcome{}, fmt.Errorf("%w: resource %q is not declared by enabled app %q", ErrForbidden, resourceID, appID)
	}
	if err := s.reconcileResourcesLocked(ctx, appID); err != nil {
		s.mu.Unlock()
		return model.SendOutcome{}, err
	}
	resource, err := s.resourceLocked(ctx, appID, resourceID)
	s.mu.Unlock()
	if err != nil {
		return model.SendOutcome{}, fmt.Errorf("%w: resource %q is unavailable: %v", ErrForbidden, resourceID, err)
	}
	if resource.BindingMode == explicitOwnerBinding {
		boundOwner := strings.TrimSpace(resource.OwnerID)
		if boundOwner == "" {
			return model.SendOutcome{}, fmt.Errorf("%w: resource %q is not bound to an owner; binding is a separate authorized action", ErrForbidden, resourceID)
		}
		if strings.TrimSpace(sub.OwnerID) != boundOwner {
			return model.SendOutcome{}, fmt.Errorf("%w: only the bound owner may send to resource %q", ErrForbidden, resourceID)
		}
	}

	callAccess := model.AccessContextFrom(ctx)
	callAccess.SessionID = sub.ID
	callAccess.ResourceID = resourceID
	callCtx := model.WithAccessContext(ctx, callAccess)
	scope, err := s.ToolCall(callCtx, appID)
	if err != nil {
		return model.SendOutcome{}, err
	}
	defer scope.Release()

	receipt, err := outbound.SendAppMessage(callCtx, scope, model.AppSendRequest{
		AppID:           appID,
		ResourceID:      resourceID,
		SenderSessionID: sub.ID,
		SenderOwnerID:   sub.OwnerID,
		Request:         req,
	})
	if err != nil {
		return model.SendOutcome{}, err
	}
	return model.SendOutcome{Receipt: receipt}, nil
}

// operationDedupKey is the one derivation of a transport operation's persistent
// identity. It is scoped to the calling session, so two sessions may use the same
// operation ID without colliding, and one session + one ID always names the same
// admitted event for the whole retention window.
func operationDedupKey(sessionID, operationID string) string {
	tuple, _ := json.Marshal([]string{sessionID, operationID})
	hash := sha256.Sum256(tuple)
	return fmt.Sprintf("op_%x", hash)
}

func isOpHashToken(s string) bool {
	if len(s) != 3+64 || !strings.HasPrefix(s, "op_") {
		return false
	}
	for i := 3; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func isOperationDedupKey(key string) bool {
	if strings.HasPrefix(key, "op_") {
		return true
	}
	if _, rest, ok := strings.Cut(key, ":"); ok && isOpHashToken(rest) {
		return true
	}
	return false
}

func dedupEventPayloadConflict(existing, incoming model.Event, opID string) error {
	if !isOperationDedupKey(incoming.DedupKey) {
		return nil
	}
	label := strings.TrimSpace(opID)
	if label == "" {
		label = incoming.DedupKey
	}
	if existing.Channel != incoming.Channel || existing.Type != incoming.Type || existing.ResourceID != incoming.ResourceID {
		return fmt.Errorf("%w: operation %q was already used with a different message target or type", ErrConflict, label)
	}
	existingCanon, err := canonicaljson.Marshal(existing.Data)
	if err != nil {
		return fmt.Errorf("%w: operation %q existing payload cannot be canonicalized: %v", ErrConflict, label, err)
	}
	incomingCanon, err := canonicaljson.Marshal(incoming.Data)
	if err != nil {
		return fmt.Errorf("%w: operation %q incoming payload cannot be canonicalized: %v", ErrConflict, label, err)
	}
	if !bytes.Equal(existingCanon, incomingCanon) {
		return fmt.Errorf("%w: operation %q was already used with a different message payload", ErrConflict, label)
	}
	return nil
}
