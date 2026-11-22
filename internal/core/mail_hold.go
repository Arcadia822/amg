package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

const (
	// DefaultMailHoldTTL bounds how long held frames remain replayable after a
	// persistent session exits unexpectedly or goes offline.
	DefaultMailHoldTTL = 15 * time.Minute
	// DefaultMailHoldMaxPerOwner caps held frames per persistent owner to prevent
	// unbounded accumulation when no replacement session registers.
	DefaultMailHoldMaxPerOwner = 100
)

func (s *Service) currentUTC() time.Time {
	if s.now != nil {
		return s.now().UTC()
	}
	return time.Now().UTC()
}

func frameIdentity(frame model.EndpointFrame) (eventID, appID string, ok bool) {
	switch frame.Kind {
	case model.EndpointFrameNotification:
		if frame.Notification == nil || strings.TrimSpace(frame.Notification.EventID) == "" {
			return "", "", false
		}
		return strings.TrimSpace(frame.Notification.EventID), strings.TrimSpace(frame.Notification.AppID), true
	case model.EndpointFrameTaskMessage:
		if frame.TaskMessage == nil || strings.TrimSpace(frame.TaskMessage.EventID) == "" {
			return "", "", false
		}
		return strings.TrimSpace(frame.TaskMessage.EventID), "task", true
	default:
		return "", "", false
	}
}

func (s *Service) expireOwnerMailHoldsLocked(ctx context.Context, ownerID string, now time.Time) error {
	if strings.TrimSpace(ownerID) == "" {
		return nil
	}
	_, err := s.db.ExecContext(ctx, `
		UPDATE owner_mail_holds
		SET status = ?
		WHERE owner_id = ? AND status = ? AND expires_at <= ?
	`, model.MailHoldStatusExpired, ownerID, model.MailHoldStatusHeld, now)
	return err
}

func (s *Service) holdOwnerMailLocked(ctx context.Context, ownerID, sourceSessionID string, frame model.EndpointFrame, reason string) error {
	if strings.TrimSpace(ownerID) == "" {
		return nil
	}
	eventID, appID, ok := frameIdentity(frame)
	if !ok {
		return nil
	}
	frameBytes, err := json.Marshal(frame)
	if err != nil {
		return fmt.Errorf("failed to marshal held frame: %w", err)
	}
	deliveryIDs := frame.DeliveryEventIDs
	if len(deliveryIDs) == 0 {
		deliveryIDs = []string{eventID}
	}
	deliveryBytes, err := json.Marshal(deliveryIDs)
	if err != nil {
		return fmt.Errorf("failed to marshal held delivery event ids: %w", err)
	}

	now := s.currentUTC()
	if err := s.expireOwnerMailHoldsLocked(ctx, ownerID, now); err != nil {
		return fmt.Errorf("failed to expire stale owner mail holds: %w", err)
	}

	var existingID string
	err = s.db.QueryRowContext(ctx, `
		SELECT id FROM owner_mail_holds
		WHERE owner_id = ? AND event_id = ? AND frame_kind = ? AND status = ?
		LIMIT 1
	`, ownerID, eventID, frame.Kind, model.MailHoldStatusHeld).Scan(&existingID)
	if err == nil {
		return nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("failed to check held mail deduplication: %w", err)
	}

	// Enforce per-owner hold cap by evicting the oldest held items first.
	var heldCount int
	if err := s.db.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM owner_mail_holds WHERE owner_id = ? AND status = ?
	`, ownerID, model.MailHoldStatusHeld).Scan(&heldCount); err != nil {
		return fmt.Errorf("failed to count owner held mail: %w", err)
	}
	if excess := heldCount - (DefaultMailHoldMaxPerOwner - 1); excess > 0 {
		if _, err := s.db.ExecContext(ctx, `
			UPDATE owner_mail_holds
			SET status = ?
			WHERE id IN (
				SELECT id FROM owner_mail_holds
				WHERE owner_id = ? AND status = ?
				ORDER BY held_at ASC, rowid ASC
				LIMIT ?
			)
		`, model.MailHoldStatusEvicted, ownerID, model.MailHoldStatusHeld, excess); err != nil {
			return fmt.Errorf("failed to evict overflowing held mail: %w", err)
		}
	}

	expiresAt := now.Add(DefaultMailHoldTTL)
	_, err = s.db.ExecContext(ctx, `
		INSERT INTO owner_mail_holds (
			id, owner_id, source_session_id, event_id, app_id, frame_kind,
			frame_json, delivery_event_ids_json, reason, status, held_at, expires_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, generateID("hold"), ownerID, sourceSessionID, eventID, appID, frame.Kind,
		string(frameBytes), string(deliveryBytes), reason, model.MailHoldStatusHeld, now, expiresAt)
	if err != nil {
		return fmt.Errorf("failed to persist held mail: %w", err)
	}
	return nil
}

// holdUndeliveredNotificationForOwner persists a held notification directly under
// the persistent owner when no active session existed to receive it.
func (s *Service) holdUndeliveredNotificationForOwner(ownerID string, notif *model.Notification, eventIDs []string, reason string) {
	ownerID = strings.TrimSpace(ownerID)
	if notif == nil || ownerID == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	_ = s.holdOwnerMailLocked(ctx, ownerID, "", model.EndpointFrame{
		Kind:             model.EndpointFrameNotification,
		Notification:     notif,
		DeliveryEventIDs: eventIDs,
	}, reason)
}

// holdUndeliveredNotification captures notifications that could not be pushed
// onto any live endpoint when the target session belongs to a persistent owner.
func (s *Service) holdUndeliveredNotification(subscriberID string, notif *model.Notification, eventIDs []string) {
	if notif == nil || strings.TrimSpace(subscriberID) == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}

	var kind string
	var ownerID sql.NullString
	if err := s.db.QueryRowContext(ctx, `
		SELECT kind, owner_id FROM subscribers WHERE id = ?
	`, subscriberID).Scan(&kind, &ownerID); err != nil || kind != "session" || !ownerID.Valid || strings.TrimSpace(ownerID.String) == "" {
		return
	}
	_ = s.holdOwnerMailLocked(ctx, strings.TrimSpace(ownerID.String), subscriberID, model.EndpointFrame{
		Kind:             model.EndpointFrameNotification,
		Notification:     notif,
		DeliveryEventIDs: eventIDs,
	}, "endpoint_offline_or_ended")
}

// popBufferedFrames removes queued frames from an attached endpoint without
// blocking so callers never run SQLite writes while holding endpointsMu.
func popBufferedFrames(ep *sessionEndpoint) []model.EndpointFrame {
	if ep == nil {
		return nil
	}
	var out []model.EndpointFrame
	for {
		select {
		case frame, ok := <-ep.frames:
			if !ok {
				return out
			}
			out = append(out, frame)
		default:
			return out
		}
	}
}

func (s *Service) drainEndpointToHoldLocked(ctx context.Context, sessionID, ownerID, reason string) {
	if strings.TrimSpace(ownerID) == "" {
		return
	}
	s.endpointsMu.Lock()
	ep := s.endpoints[sessionID]
	frames := popBufferedFrames(ep)
	s.endpointsMu.Unlock()
	for _, frame := range frames {
		_ = s.holdOwnerMailLocked(ctx, ownerID, sessionID, frame, reason)
	}
}

func (s *Service) drainStreamToHoldLocked(ctx context.Context, stream *EndpointStream, ownerID, reason string) {
	if stream == nil || stream.endpoint == nil || strings.TrimSpace(ownerID) == "" {
		return
	}
	s.endpointsMu.Lock()
	var frames []model.EndpointFrame
	if s.endpoints[stream.SessionID] == stream.endpoint {
		frames = popBufferedFrames(stream.endpoint)
	}
	s.endpointsMu.Unlock()
	for _, frame := range frames {
		_ = s.holdOwnerMailLocked(ctx, ownerID, stream.SessionID, frame, reason)
	}
}

func (s *Service) allEventsWakeDeliveredForOwnerLocked(ctx context.Context, ownerID string, eventIDs []string) (bool, error) {
	if len(eventIDs) == 0 {
		return false, nil
	}
	for _, eventID := range eventIDs {
		var delivered int
		err := s.db.QueryRowContext(ctx, `
			SELECT COALESCE(MAX(es.wake_delivered), 0)
			FROM event_states es
			JOIN subscribers sub ON sub.id = es.subscriber_id
			WHERE sub.owner_id = ? AND es.event_id = ?
		`, ownerID, eventID).Scan(&delivered)
		if err != nil {
			return false, err
		}
		if delivered == 0 {
			return false, nil
		}
	}
	return true, nil
}

// drainOwnerMailHoldsLocked replays non-expired held frames onto a live
// attached session belonging to the same owner. Calling with replacementOnly=true
// replays only frames held for earlier sessions of that owner so same-session
// stream reconnects keep their no-replay contract.
func (s *Service) drainOwnerMailHoldsLocked(ctx context.Context, sessionID string, replacementOnly bool) (int, error) {
	var kind, status string
	var ownerNull sql.NullString
	err := s.db.QueryRowContext(ctx, `
		SELECT kind, status, owner_id FROM subscribers WHERE id = ?
	`, sessionID).Scan(&kind, &status, &ownerNull)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, ErrSessionNotFound
	}
	if err != nil {
		return 0, err
	}
	if kind != "session" {
		return 0, fmt.Errorf("%w: subscriber %s is not a session", ErrInvalid, sessionID)
	}
	if status != "active" {
		return 0, ErrAlreadyEnded
	}
	ownerID := strings.TrimSpace(ownerNull.String)
	if ownerID == "" {
		return 0, nil
	}

	now := s.currentUTC()
	if err := s.expireOwnerMailHoldsLocked(ctx, ownerID, now); err != nil {
		return 0, err
	}

	type heldRow struct {
		id              string
		sourceSessionID string
		eventID         string
		frameJSON       string
		deliveryIDsJSON string
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, source_session_id, event_id, frame_json, delivery_event_ids_json
		FROM owner_mail_holds
		WHERE owner_id = ? AND status = ?
		ORDER BY held_at ASC, rowid ASC
	`, ownerID, model.MailHoldStatusHeld)
	if err != nil {
		return 0, fmt.Errorf("failed to query owner held mail: %w", err)
	}
	var candidates []heldRow
	for rows.Next() {
		var r heldRow
		if scanErr := rows.Scan(&r.id, &r.sourceSessionID, &r.eventID, &r.frameJSON, &r.deliveryIDsJSON); scanErr != nil {
			rows.Close()
			return 0, scanErr
		}
		candidates = append(candidates, r)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, err
	}
	rows.Close()

	drained := 0
	for _, item := range candidates {
		if replacementOnly && item.sourceSessionID == sessionID {
			continue
		}
		var frame model.EndpointFrame
		if err := json.Unmarshal([]byte(item.frameJSON), &frame); err != nil {
			continue
		}
		var deliveryIDs []string
		_ = json.Unmarshal([]byte(item.deliveryIDsJSON), &deliveryIDs)
		if len(deliveryIDs) == 0 && item.eventID != "" {
			deliveryIDs = []string{item.eventID}
		}
		frame.DeliveryEventIDs = deliveryIDs

		alreadyDelivered, err := s.allEventsWakeDeliveredForOwnerLocked(ctx, ownerID, deliveryIDs)
		if err != nil {
			return drained, err
		}
		if alreadyDelivered {
			_, _ = s.db.ExecContext(ctx, `
				UPDATE owner_mail_holds
				SET status = ?, delivered_session_id = ?, delivered_at = ?
				WHERE id = ? AND status = ?
			`, model.MailHoldStatusDelivered, item.sourceSessionID, now, item.id, model.MailHoldStatusHeld)
			continue
		}

		// Ensure target replacement session has event_states rows so SSE boundary
		// ClaimEndpointWake can write wake_delivered=1 cleanly once actually sent.
		if frame.Kind == model.EndpointFrameNotification {
			for _, eid := range deliveryIDs {
				_, _ = s.db.ExecContext(ctx, `
					INSERT OR IGNORE INTO event_states (subscriber_id, event_id, notify, wake_delivered)
					VALUES (?, ?, 1, 0)
				`, sessionID, eid)
			}
		}

		if !s.pushEndpoint(sessionID, frame) {
			break
		}
		if _, err := s.db.ExecContext(ctx, `
			UPDATE owner_mail_holds
			SET status = ?, delivered_session_id = ?, delivered_at = ?
			WHERE id = ? AND status = ?
		`, model.MailHoldStatusDelivered, sessionID, now, item.id, model.MailHoldStatusHeld); err == nil {
			drained++
		}
	}
	return drained, nil
}

// ListOwnerMailHolds inspects mail holds persisted for an owner after expiring
// stale TTL records. Read-only for status queries apart from deterministic TTL aging.
func (s *Service) ListOwnerMailHolds(ctx context.Context, ownerID string, includeResolved bool) ([]model.MailHoldRecord, error) {
	ownerID = strings.TrimSpace(ownerID)
	if ownerID == "" {
		return nil, fmt.Errorf("%w: owner_id is required", ErrInvalid)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}
	now := s.currentUTC()
	if err := s.expireOwnerMailHoldsLocked(ctx, ownerID, now); err != nil {
		return nil, err
	}

	query := `
		SELECT id, owner_id, source_session_id, event_id, app_id, frame_kind, reason, status,
		       held_at, expires_at, delivered_session_id, delivered_at
		FROM owner_mail_holds
		WHERE owner_id = ?
	`
	args := []any{ownerID}
	if !includeResolved {
		query += ` AND status = ?`
		args = append(args, model.MailHoldStatusHeld)
	}
	query += ` ORDER BY held_at ASC, rowid ASC`

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	records := []model.MailHoldRecord{}
	for rows.Next() {
		var r model.MailHoldRecord
		var deliveredAt sql.NullTime
		if err := rows.Scan(
			&r.ID, &r.OwnerID, &r.SourceSessionID, &r.EventID, &r.AppID, &r.FrameKind,
			&r.Reason, &r.Status, &r.HeldAt, &r.ExpiresAt, &r.DeliveredSessionID, &deliveredAt,
		); err != nil {
			return nil, err
		}
		if deliveredAt.Valid {
			t := deliveredAt.Time.UTC()
			r.DeliveredAt = &t
		}
		r.HeldAt = r.HeldAt.UTC()
		r.ExpiresAt = r.ExpiresAt.UTC()
		records = append(records, r)
	}
	return records, rows.Err()
}

// DrainOwnerMailHolds explicitly replays held frames onto sessionID.
func (s *Service) DrainOwnerMailHolds(ctx context.Context, sessionID string, replacementOnly bool) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, ErrClosed
	}
	return s.drainOwnerMailHoldsLocked(ctx, sessionID, replacementOnly)
}
