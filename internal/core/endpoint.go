package core

import (
	"context"
	"crypto/subtle"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

const (
	// endpointChallengeInterval is the cadence at which the endpoint emits a
	// fresh challenge frame.
	endpointChallengeInterval = 15 * time.Second
	// endpointLeaseDuration is the lease a valid acknowledgement renews. A
	// stream that stops acknowledging expires even while its TCP connection or
	// SSE keepalives continue.
	endpointLeaseDuration = 45 * time.Second
)

// EndpointHeartbeat reports the current generation and outstanding one-use
// challenge. Emitting the frame never renews the lease: only the Harness's
// acknowledgement does.
func (s *Service) EndpointHeartbeat(ctx context.Context, sessionID, generation string) (model.EndpointHeartbeat, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return model.EndpointHeartbeat{}, ErrClosed
	}
	var (
		online    int
		current   string
		challenge string
		expires   sql.NullTime
	)
	err := s.db.QueryRowContext(ctx, `
		SELECT endpoint_online, endpoint_generation, endpoint_challenge, endpoint_lease_expires_at
		FROM subscribers WHERE id = ? AND kind = 'session'
	`, sessionID).Scan(&online, &current, &challenge, &expires)
	if errors.Is(err, sql.ErrNoRows) {
		return model.EndpointHeartbeat{}, ErrSessionNotFound
	}
	if err != nil {
		return model.EndpointHeartbeat{}, fmt.Errorf("failed to read endpoint lease: %w", err)
	}
	if online == 0 || current == "" || current != generation {
		return model.EndpointHeartbeat{}, fmt.Errorf("%w: endpoint generation is not current", ErrInvalid)
	}
	if challenge == "" {
		challenge = generateID("chal")
		if _, err := s.db.ExecContext(ctx, `
			UPDATE subscribers SET endpoint_challenge = ?, endpoint_challenge_at = ? WHERE id = ?
		`, challenge, time.Now().UTC(), sessionID); err != nil {
			return model.EndpointHeartbeat{}, fmt.Errorf("failed to issue endpoint challenge: %w", err)
		}
	}
	heartbeat := model.EndpointHeartbeat{
		Generation:     current,
		ChallengeID:    challenge,
		LeaseSeconds:   int(endpointLeaseDuration / time.Second),
		ChallengeEvery: int(endpointChallengeInterval / time.Second),
	}
	if expires.Valid {
		heartbeat.ExpiresAt = expires.Time.UTC()
	}
	return heartbeat, nil
}

// AcknowledgeEndpointHeartbeat accepts exactly the outstanding challenge for the
// current generation, renews the lease by endpointLeaseDuration and mints the
// next one-use challenge. A stale, replayed or expired challenge is refused.
func (s *Service) AcknowledgeEndpointHeartbeat(ctx context.Context, sessionID, generation, challengeID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to begin heartbeat tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var (
		online    int
		current   string
		challenge string
		expires   sql.NullTime
	)
	err = tx.QueryRowContext(ctx, `
		SELECT endpoint_online, endpoint_generation, endpoint_challenge, endpoint_lease_expires_at
		FROM subscribers WHERE id = ? AND kind = 'session'
	`, sessionID).Scan(&online, &current, &challenge, &expires)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrSessionNotFound
	}
	if err != nil {
		return fmt.Errorf("failed to read endpoint lease: %w", err)
	}
	now := time.Now().UTC()
	if online == 0 || current == "" || current != generation {
		return fmt.Errorf("%w: endpoint generation is not current", ErrInvalid)
	}
	if challenge == "" || subtle.ConstantTimeCompare([]byte(challenge), []byte(challengeID)) != 1 {
		return fmt.Errorf("%w: endpoint challenge is not outstanding", ErrInvalid)
	}
	if !expires.Valid || !now.Before(expires.Time) {
		return fmt.Errorf("%w: endpoint lease has expired", ErrInvalid)
	}
	next := generateID("chal")
	if _, err := tx.ExecContext(ctx, `
		UPDATE subscribers
		SET endpoint_challenge = ?, endpoint_challenge_at = ?, endpoint_lease_expires_at = ?, last_heartbeat_at = ?
		WHERE id = ? AND endpoint_generation = ?
	`, next, now, now.Add(endpointLeaseDuration), now, sessionID, generation); err != nil {
		return fmt.Errorf("failed to renew endpoint lease: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit endpoint heartbeat: %w", err)
	}
	return nil
}

// endpointLeaseFresh reports whether the live endpoint of one session still
// holds a durably acknowledged lease. A clean detach removes the generation, so
// a detached endpoint is never fresh.
func (s *Service) endpointLeaseFresh(ctx context.Context, sessionID string) (bool, error) {
	var online int
	var generation string
	var expires sql.NullTime
	err := s.db.QueryRowContext(ctx, `
		SELECT endpoint_online, endpoint_generation, endpoint_lease_expires_at
		FROM subscribers WHERE id = ? AND kind = 'session'
	`, sessionID).Scan(&online, &generation, &expires)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("failed to read endpoint lease: %w", err)
	}
	if online == 0 || generation == "" || !expires.Valid || !time.Now().UTC().Before(expires.Time) {
		return false, nil
	}
	return true, nil
}

// reserveEndpointFrame promises one buffer slot on the recipient's live
// endpoint before an Event is appended. A detached, expired or saturated
// endpoint fails loudly, so a rejected send commits no Event. The caller
// releases the reservation after enqueue or on any failure.
func (s *Service) reserveEndpointFrame(ctx context.Context, sessionID string) (*sessionEndpoint, error) {
	fresh, err := s.endpointLeaseFresh(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	if !fresh {
		return nil, fmt.Errorf("%w: recipient endpoint is offline or its lease expired", ErrInvalid)
	}
	s.endpointsMu.Lock()
	defer s.endpointsMu.Unlock()
	ep := s.endpoints[sessionID]
	if ep == nil {
		return nil, fmt.Errorf("%w: recipient endpoint is detached", ErrInvalid)
	}
	select {
	case <-ep.done:
		return nil, fmt.Errorf("%w: recipient endpoint is detached", ErrInvalid)
	default:
	}
	if cap(ep.frames)-len(ep.frames)-ep.reserved <= 0 {
		return nil, fmt.Errorf("%w: recipient endpoint buffer is full", ErrInvalid)
	}
	ep.reserved++
	return ep, nil
}

// releaseEndpointReservation returns an unused reservation. It is idempotent
// per reservation and never touches a replacement generation.
func (s *Service) releaseEndpointReservation(ep *sessionEndpoint) {
	if ep == nil {
		return
	}
	s.endpointsMu.Lock()
	defer s.endpointsMu.Unlock()
	if ep.reserved > 0 {
		ep.reserved--
	}
}

// enqueueEndpointFrame consumes a reservation and pushes exactly one frame. The
// capacity was promised before any Event was appended, so it is still there
// unless the endpoint detached; a closed generation consumes nothing.
func (s *Service) enqueueEndpointFrame(ep *sessionEndpoint, frame model.EndpointFrame) bool {
	if ep == nil {
		return false
	}
	s.endpointsMu.Lock()
	defer s.endpointsMu.Unlock()
	if ep.reserved > 0 {
		ep.reserved--
	}
	return pushFrameLocked(ep, frame, true)
}

// pushFrameLocked hands one frame to an attached generation while the caller
// holds endpointsMu. A reserved frame may always use the slot it promised; any
// other frame is dropped when only promised capacity is left, so a notification
// or control frame can never consume the room a message admission reserved.
func pushFrameLocked(ep *sessionEndpoint, frame model.EndpointFrame, reserved bool) bool {
	if ep == nil {
		return false
	}
	select {
	case <-ep.done:
		return false
	default:
	}
	if !reserved && cap(ep.frames)-len(ep.frames)-ep.reserved <= 0 {
		return false
	}
	if len(ep.frames) >= cap(ep.frames) {
		return false
	}
	select {
	case ep.frames <- frame:
		return true
	default:
		return false
	}
}

// WakeReceipt is the delivery evidence one transport boundary established for a
// wake. It names only the receipts this claim newly wrote, so abandoning a
// failed write clears exactly its own evidence and never an earlier real
// delivery of the same event to the same session.
type WakeReceipt struct {
	SessionID string
	EventIDs  []string
}

// ClaimEndpointWake records the per-event receipt for a notification frame that
// is about to be written to this stream's generation. The claim runs before the
// bytes reach the consumer, so a harness that answers immediately finds the
// evidence instead of racing a post-write update, and the caller abandons the
// exact claim when the write fails. A stream that is no longer the session's
// live generation cannot claim: the frame it still holds was never handed to
// anyone, and a replacement owns delivery now.
func (s *Service) ClaimEndpointWake(ctx context.Context, stream *EndpointStream, eventIDs []string) (WakeReceipt, error) {
	if stream == nil || len(eventIDs) == 0 {
		return WakeReceipt{}, nil
	}
	s.endpointsMu.Lock()
	current := s.endpoints[stream.SessionID]
	s.endpointsMu.Unlock()
	if current == nil || current != stream.endpoint {
		return WakeReceipt{}, fmt.Errorf("%w: endpoint generation is not current, so its frame was never delivered", ErrInvalid)
	}
	claimed, err := s.recordWakeDelivery(ctx, stream.SessionID, eventIDs)
	if err != nil {
		return WakeReceipt{}, err
	}
	return WakeReceipt{SessionID: stream.SessionID, EventIDs: claimed}, nil
}

// AbandonEndpointWake clears exactly the receipts a failed write claimed. A
// receipt written by an earlier successful delivery of the same event stays, so
// a retry's failure cannot erase a delivery that already happened.
func (s *Service) AbandonEndpointWake(receipt WakeReceipt) {
	if receipt.SessionID == "" || len(receipt.EventIDs) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for _, eventID := range receipt.EventIDs {
		if _, err := s.db.ExecContext(ctx, `
			UPDATE event_states SET wake_delivered = 0 WHERE subscriber_id = ? AND event_id = ?
		`, receipt.SessionID, eventID); err != nil {
			return
		}
	}
}

// recordWakeDelivery writes the positive receipt for every event this session
// had not already receipted and returns exactly those ids. It is the single
// durable write behind every delivery boundary: queueing a frame, a manual
// read, a suppressed notification or a replaced generation never calls it.
func (s *Service) recordWakeDelivery(ctx context.Context, sessionID string, eventIDs []string) ([]string, error) {
	if len(eventIDs) == 0 {
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	claimed := make([]string, 0, len(eventIDs))
	seen := make(map[string]bool, len(eventIDs))
	for _, eventID := range eventIDs {
		if eventID == "" || seen[eventID] {
			continue
		}
		seen[eventID] = true
		result, err := s.db.ExecContext(ctx, `
			UPDATE event_states SET wake_delivered = 1 WHERE subscriber_id = ? AND event_id = ? AND wake_delivered = 0
		`, sessionID, eventID)
		if err != nil {
			return claimed, fmt.Errorf("failed to record wake delivery: %w", err)
		}
		if affected, err := result.RowsAffected(); err == nil && affected > 0 {
			claimed = append(claimed, eventID)
		}
	}
	return claimed, nil
}

// dropQueuedFrames removes buffered frames of the matching sessions that the
// predicate selects. It is used at a profile binding cutover, where a frame
// enqueued under the previous binding must never reach a now-incompatible
// reader; every other queued frame stays deliverable.
func (s *Service) dropQueuedFrames(sessionIDs map[string]bool, shouldDrop func(model.EndpointFrame) bool) {
	if len(sessionIDs) == 0 {
		return
	}
	s.endpointsMu.Lock()
	defer s.endpointsMu.Unlock()
	for sessionID := range sessionIDs {
		ep := s.endpoints[sessionID]
		if ep == nil {
			continue
		}
		kept := make([]model.EndpointFrame, 0, cap(ep.frames))
		for {
			var frame model.EndpointFrame
			var ok bool
			select {
			case frame, ok = <-ep.frames:
			default:
				ok = false
			}
			if !ok {
				break
			}
			if shouldDrop != nil && !shouldDrop(frame) {
				kept = append(kept, frame)
			}
		}
		for _, frame := range kept {
			select {
			case ep.frames <- frame:
			default:
			}
		}
	}
}
