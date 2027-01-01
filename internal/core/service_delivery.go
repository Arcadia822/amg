package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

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
