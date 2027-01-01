package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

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
