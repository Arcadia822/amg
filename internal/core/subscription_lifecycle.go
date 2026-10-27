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

// subscriptionDeadlineScheduleOwner is the schedule owner every subscription
// deadline one-shot is registered under. It is a Core-internal quota bucket, not
// an App: binding the expiry callback here can never take over an App's own
// handler slot, and the owner's quota bounds armed deadlines exactly like any
// other owner's budget.
const subscriptionDeadlineScheduleOwner = "amg.subscription-deadline"

// subscriptionDeadlinePayload is what a deadline one-shot carries: the fire names
// the subscription whose persisted deadline it enforces.
type subscriptionDeadlinePayload struct {
	SubscriptionID string `json:"subscription_id"`
}

// normalizeSubscriptionDeadline parses and canonicalizes the optional deadline of
// one subscription. An empty value means no deadline; a stated value must be
// RFC3339. The stored form is UTC RFC3339Nano, so one instant always reads back
// identically whatever literal the caller wrote.
func normalizeSubscriptionDeadline(raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", nil
	}
	deadline, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return "", fmt.Errorf("%w: deadline must be an RFC3339 timestamp, got %q", ErrInvalid, raw)
	}
	return deadline.UTC().Format(time.RFC3339Nano), nil
}

// subscriptionDeadlineLocked validates a stated deadline and returns its stored
// form. A new wait must end in the future, because a deadline the server already
// passed cannot describe one. An existing record may restate the deadline it
// already stores even after that instant passed: configuration is re-applied on
// every start, and a historical deadline is a fact about that record rather than a
// new wait. The caller holds the service lock.
func (s *Service) subscriptionDeadlineLocked(ctx context.Context, subscriptionID, raw string) (string, error) {
	canonical, err := normalizeSubscriptionDeadline(raw)
	if err != nil || canonical == "" {
		return canonical, err
	}
	deadline, _ := parseStoredDeadline(canonical)
	if deadline.After(time.Now().UTC()) {
		return canonical, nil
	}
	if subscriptionID != "" {
		if previous, err := s.subscriptionLocked(ctx, subscriptionID); err == nil && previous.Deadline == canonical {
			return canonical, nil
		}
	}
	return "", fmt.Errorf("%w: deadline %s is not in the future", ErrInvalid, deadline.UTC().Format(time.RFC3339))
}

// storedSubscriptionLocked reloads one record after a write and keeps its armed
// deadline in step with what was stored. The caller holds the service lock.
func (s *Service) storedSubscriptionLocked(ctx context.Context, id string) (model.Subscription, error) {
	sub, err := s.subscriptionLocked(ctx, id)
	if err != nil {
		return model.Subscription{}, err
	}
	s.syncSubscriptionDeadlineLocked(ctx, sub)
	return sub, nil
}

// parseStoredDeadline reads one stored deadline. ok is false when the record states
// none. An unreadable value fails closed as the zero instant, so a corrupt row can
// never admit an event past its intended window and is expired by reconciliation
// instead of lingering.
func parseStoredDeadline(raw string) (deadline time.Time, ok bool) {
	if strings.TrimSpace(raw) == "" {
		return time.Time{}, false
	}
	parsed, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return time.Unix(0, 0).UTC(), true
	}
	return parsed.UTC(), true
}

// subscriptionEventWithinDeadline reports whether an event the gateway received at
// receivedAt still falls inside the subscription's deadline window. An unstated
// deadline admits every event; the deadline itself is the first instant outside the
// window, so an event stamped at or after it never matches.
func subscriptionEventWithinDeadline(deadlineRaw string, receivedAt time.Time) bool {
	deadline, ok := parseStoredDeadline(deadlineRaw)
	if !ok {
		return true
	}
	return receivedAt.Before(deadline)
}

// subscriptionDeadlinePassed reports whether the persisted deadline is due at the
// given instant; the deadline moment itself already counts as passed.
func subscriptionDeadlinePassed(deadlineRaw string, at time.Time) bool {
	deadline, ok := parseStoredDeadline(deadlineRaw)
	if !ok {
		return false
	}
	return !at.Before(deadline)
}

func storedTimestamp(at time.Time) string {
	return at.UTC().Format(time.RFC3339Nano)
}

// expireSubscriptionTx records the expiry of one subscription. Only an active
// record transitions, so a deadline sweep racing the scheduler callback or an
// already consumed/cancelled record records nothing. The caller's transaction
// keeps the transition atomic with whatever selected the expiry.
func expireSubscriptionTx(ctx context.Context, tx *sql.Tx, subscriptionID, expiredAt string, now time.Time) (bool, error) {
	result, err := tx.ExecContext(ctx, `
		UPDATE subscriptions
		SET status = ?, expired_at = ?, terminated_at = ?
		WHERE id = ? AND status = ?
	`, model.SubscriptionStatusExpired, expiredAt, storedTimestamp(now), subscriptionID, model.SubscriptionStatusActive)
	if err != nil {
		return false, fmt.Errorf("failed to expire subscription %s: %w", subscriptionID, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("failed to read expiry result for %s: %w", subscriptionID, err)
	}
	return affected > 0, nil
}

// consumeSubscriptionTx records the single-event consumption of a once
// subscription. The event that selected the subscription is part of the record, so
// the terminal fact names what ended it; the active guard keeps a duplicate replay
// from consuming the same record again.
func consumeSubscriptionTx(ctx context.Context, tx *sql.Tx, subscriptionID, eventID string, now time.Time) (bool, error) {
	result, err := tx.ExecContext(ctx, `
		UPDATE subscriptions
		SET status = ?, terminal_event_id = ?, terminated_at = ?
		WHERE id = ? AND status = ?
	`, model.SubscriptionStatusConsumed, eventID, storedTimestamp(now), subscriptionID, model.SubscriptionStatusActive)
	if err != nil {
		return false, fmt.Errorf("failed to consume subscription %s: %w", subscriptionID, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("failed to read consumption result for %s: %w", subscriptionID, err)
	}
	return affected > 0, nil
}

// expireDueSubscriptions reconciles every active subscription against its own
// persisted deadline. It is the authority for expiry, never the scheduler
// callback: that callback is delivered at most once, so startup recovery and each
// scheduler tick re-derive the terminal state from what was actually stored.
func (s *Service) expireDueSubscriptions(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	return s.expireDueSubscriptionsLocked(ctx)
}

func (s *Service) expireDueSubscriptionsLocked(ctx context.Context) error {
	now := time.Now().UTC()
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, deadline FROM subscriptions
		WHERE status = ? AND deadline IS NOT NULL
	`, model.SubscriptionStatusActive)
	if err != nil {
		return fmt.Errorf("failed to enumerate subscriptions with deadlines: %w", err)
	}
	type dueSubscription struct {
		id       string
		deadline string
	}
	var due []dueSubscription
	for rows.Next() {
		var id string
		var deadline sql.NullString
		if err := rows.Scan(&id, &deadline); err != nil {
			rows.Close()
			return fmt.Errorf("failed to scan subscription deadline: %w", err)
		}
		if !subscriptionDeadlinePassed(deadline.String, now) {
			continue
		}
		due = append(due, dueSubscription{id: id, deadline: deadline.String})
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return fmt.Errorf("subscription deadline rows error: %w", err)
	}
	rows.Close()
	if len(due) == 0 {
		return nil
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to begin deadline expiry tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	for _, sub := range due {
		if _, err := expireSubscriptionTx(ctx, tx, sub.id, sub.deadline, now); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit deadline expiry tx: %w", err)
	}
	return nil
}

// handleSubscriptionDeadline enforces one due deadline fire. Delivery is at most
// once and the transition is idempotent, so a fire that races the reconcile sweep,
// a fire for a replaced deadline, or a subscription that already ended records
// nothing.
func (s *Service) handleSubscriptionDeadline(ctx context.Context, fire ScheduleFire) {
	var payload subscriptionDeadlinePayload
	if err := json.Unmarshal(fire.Payload, &payload); err != nil {
		return
	}
	if strings.TrimSpace(payload.SubscriptionID) == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	sub, err := s.subscriptionLocked(ctx, payload.SubscriptionID)
	if err != nil || sub.Status != model.SubscriptionStatusActive || sub.Deadline == "" {
		return
	}
	now := time.Now().UTC()
	if !subscriptionDeadlinePassed(sub.Deadline, now) {
		// The stored deadline no longer matches this fire: the subscription was
		// extended or re-armed, and the stale fire never ends it early.
		return
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := expireSubscriptionTx(ctx, tx, sub.ID, sub.Deadline, now); err != nil {
		return
	}
	_ = tx.Commit()
}

// subscriptionDeadlineScheduleLocked reports the schedule one subscription has
// armed, if any.
func (s *Service) subscriptionDeadlineScheduleLocked(ctx context.Context, subscriptionID string) string {
	var scheduleID sql.NullString
	if err := s.db.QueryRowContext(ctx, `SELECT deadline_schedule_id FROM subscriptions WHERE id = ?`, subscriptionID).Scan(&scheduleID); err != nil {
		return ""
	}
	return scheduleID.String
}

func (s *Service) setSubscriptionDeadlineScheduleLocked(ctx context.Context, subscriptionID, scheduleID string) {
	var arg any
	if scheduleID != "" {
		arg = scheduleID
	}
	_, _ = s.db.ExecContext(ctx, `UPDATE subscriptions SET deadline_schedule_id = ? WHERE id = ?`, arg, subscriptionID)
}

// scheduleNamesDeadline reports whether the armed schedule still fires exactly at
// the stored deadline and has neither fired nor been cancelled.
func (s *Service) scheduleNamesDeadline(ctx context.Context, scheduleID, deadline string) bool {
	want, ok := parseStoredDeadline(deadline)
	if !ok {
		return false
	}
	var nextFire time.Time
	var enabled int
	var canceledAt sql.NullTime
	if err := s.db.QueryRow(`
		SELECT next_fire_at, enabled, canceled_at FROM app_schedules WHERE id = ?
	`, scheduleID).Scan(&nextFire, &enabled, &canceledAt); err != nil {
		return false
	}
	return enabled == 1 && !canceledAt.Valid && nextFire.UTC().Equal(want)
}

// syncSubscriptionDeadlineLocked keeps the armed one-shot in step with the stored
// record: an active subscription with a deadline holds exactly one schedule entry,
// every other state holds none. The persisted deadline stays authoritative - a
// registration the quota refuses leaves the record unarmed instead of failing the
// subscription, and reconciliation still expires it on time. The caller holds the
// service lock.
func (s *Service) syncSubscriptionDeadlineLocked(ctx context.Context, sub model.Subscription) {
	scheduledID := s.subscriptionDeadlineScheduleLocked(ctx, sub.ID)
	wanted := sub.Status == model.SubscriptionStatusActive && sub.Deadline != ""
	if scheduledID != "" {
		if wanted && s.scheduleNamesDeadline(ctx, scheduledID, sub.Deadline) {
			return
		}
		s.releaseSubscriptionDeadlineLocked(ctx, sub.ID)
	}
	if !wanted {
		return
	}
	deadline, _ := parseStoredDeadline(sub.Deadline)
	if !deadline.After(time.Now().UTC()) {
		// Already due: reconciliation records the expiry; nothing to arm.
		return
	}
	payload, err := json.Marshal(subscriptionDeadlinePayload{SubscriptionID: sub.ID})
	if err != nil {
		return
	}
	receipt, err := s.scheduleLocked(
		withCoreScope(ctx, subscriptionDeadlineScheduleOwner),
		ScheduleSpec{Kind: ScheduleKindAt, At: deadline, Payload: payload}, "")
	if err != nil {
		// Quota or lead-time refusal: the persisted deadline is still enforced by
		// reconciliation, so the subscription stays valid and unarmed.
		return
	}
	s.setSubscriptionDeadlineScheduleLocked(ctx, sub.ID, receipt.ID)
}

// releaseSubscriptionDeadlineLocked cancels the armed one-shot of a subscription
// that reached a terminal state or lost its deadline. The schedule row stays as a
// tombstone, so a stale replay can never re-arm an ended record.
func (s *Service) releaseSubscriptionDeadlineLocked(ctx context.Context, subscriptionID string) {
	scheduleID := s.subscriptionDeadlineScheduleLocked(ctx, subscriptionID)
	if scheduleID == "" {
		return
	}
	err := s.cancelScheduleLocked(withCoreScope(ctx, subscriptionDeadlineScheduleOwner), scheduleID)
	if err != nil && !errors.Is(err, ErrNotFound) {
		// Keep the column: the tombstoned row can never fire again, and a later
		// reconciliation retries the bookkeeping.
		return
	}
	s.setSubscriptionDeadlineScheduleLocked(ctx, subscriptionID, "")
}

// terminateSubscriptionLocked records one terminal cancellation for a record that
// is still active. An already-terminal record is reported as not found and never
// rewritten, so concurrent once, deadline and cancel paths converge on whichever
// terminal state happened first and an ended record is never revived.
func (s *Service) terminateSubscriptionLocked(ctx context.Context, id string) error {
	sub, err := s.subscriptionLocked(ctx, id)
	if err != nil {
		return err
	}
	if sub.Status != model.SubscriptionStatusActive {
		return fmt.Errorf("%w: subscription %s is already %s", ErrNotFound, id, sub.Status)
	}
	now := time.Now().UTC()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to begin cancel subscription tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	result, err := tx.ExecContext(ctx, `
		UPDATE subscriptions SET status = ?, terminated_at = ?
		WHERE id = ? AND status = ?
	`, model.SubscriptionStatusCancelled, storedTimestamp(now), id, model.SubscriptionStatusActive)
	if err != nil {
		return fmt.Errorf("failed to cancel subscription %s: %w", id, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("failed to read cancellation result for %s: %w", id, err)
	}
	if affected == 0 {
		return fmt.Errorf("%w: subscription %s is no longer active", ErrNotFound, id)
	}
	// Cancelling stops the open delivery windows in the same transaction that
	// records the terminal fact: a window can never dispatch after the plan it
	// belongs to is gone, and what already dispatched stays exactly as it was.
	if err := blockSubscriptionDeliveryTx(ctx, tx, id, deliveryCancelledReason, now); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit cancel subscription tx: %w", err)
	}
	s.releaseSubscriptionDeadlineLocked(ctx, id)
	s.endAskOfSubscriptionLocked(ctx, id, now)
	return nil
}

// reconcileTerminalDeadlineSchedules cancels armed deadline one-shots of records
// that already ended. A terminal record must hold no armed schedule: cancelling
// releases its quota and leaves the tombstone that a stale replay cannot turn back
// into a timer. It converges whatever path ended the record, so no single writer
// has to unwind the others.
func (s *Service) reconcileTerminalDeadlineSchedules() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	rows, err := s.db.QueryContext(s.ctx, `
		SELECT id FROM subscriptions
		WHERE status != ? AND deadline_schedule_id IS NOT NULL
	`, model.SubscriptionStatusActive)
	if err != nil {
		return
	}
	var ended []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return
		}
		ended = append(ended, id)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return
	}
	rows.Close()
	for _, id := range ended {
		s.releaseSubscriptionDeadlineLocked(s.ctx, id)
	}
}
