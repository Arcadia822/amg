package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/arcadia/amg/internal/model"
)

// The launch budget a new-session subscription gets when it states none: at most
// defaultLaunchBudgetLimit dispatched creations per defaultLaunchBudgetWindow.
// An explicit launch-budget on the subscription overrides it, resolved and frozen
// into the revision that carries it, so an override governs only events received
// under that revision.
const (
	defaultLaunchBudgetLimit  = 10
	defaultLaunchBudgetWindow = time.Hour
)

// normalizeLaunchBudget resolves one requested budget into the values a revision
// stores: an omitted field takes the default, an explicit field must be a positive
// count or a parseable positive duration instead of being silently clamped.
func normalizeLaunchBudget(budget *model.LaunchBudget) (model.LaunchBudget, error) {
	resolved := model.LaunchBudget{
		Limit:  defaultLaunchBudgetLimit,
		Window: defaultLaunchBudgetWindow.String(),
	}
	if budget != nil {
		if budget.Limit != 0 {
			resolved.Limit = budget.Limit
		}
		if window := strings.TrimSpace(budget.Window); window != "" {
			resolved.Window = window
		}
	}
	if resolved.Limit < 1 {
		return resolved, fmt.Errorf("%w: launch-budget.limit must be at least 1, got %d", ErrInvalid, resolved.Limit)
	}
	duration, err := time.ParseDuration(resolved.Window)
	if err != nil || duration <= 0 {
		return resolved, fmt.Errorf("%w: launch-budget.window must be a positive duration, got %q", ErrInvalid, resolved.Window)
	}
	return model.LaunchBudget{Limit: resolved.Limit, Window: duration.String()}, nil
}

// effectiveLaunchBudget reads the budget frozen in one stored revision. A revision
// written before budgets existed carries none, and storage is never the authority
// over the default: either way the caller gets the policy pair, so a dispatch never
// fails over a missing or unusable stored value.
func effectiveLaunchBudget(raw string) (int, time.Duration) {
	limit, window := defaultLaunchBudgetLimit, defaultLaunchBudgetWindow
	if raw == "" || raw == "null" {
		return limit, window
	}
	var budget model.LaunchBudget
	if err := json.Unmarshal([]byte(raw), &budget); err == nil {
		if budget.Limit > 0 {
			limit = budget.Limit
		}
		if parsed, err := time.ParseDuration(budget.Window); err == nil && parsed > 0 {
			window = parsed
		}
	}
	return limit, window
}

// launchBudgetRefusal is the visible marker a blocked launch records on its
// trigger: it names the frozen budget, states that this event started nothing, and
// states that only new events after a window reset may launch - a blocked event is
// never launched later.
func launchBudgetRefusal(limit int, window time.Duration) string {
	return fmt.Sprintf(
		"launch budget exhausted: %d new-session launches per %s already dispatched in this window; no session was started for this event, and a window reset admits new events only, so this event is never launched later",
		limit, window)
}

// launchBudgetCharge names the reservation one dispatch consumed: the counter row
// and the exact window that charged it. Settlement matches this identity instead
// of the subscription alone, so a window that has since rolled over is never
// credited with a charge it did not take.
type launchBudgetCharge struct {
	subscriptionID string
	windowStart    time.Time
	expiresAt      time.Time
}

// consumeLaunchBudgetTx charges one launch against the counter of the
// subscription's frozen budget, inside the dispatch transaction that records the
// creation request as sent: the charge and the sent record commit or roll back
// together, so a crash can never hand out a fresh window on restart.
//
// The window is a fixed tumbling window: its boundaries are clock-aligned, not
// shifted by activity, and an expired window starts a new counter instead of
// extending the old one. A counter records the expiry of the window that charged
// it, and that recorded expiry decides when it ends - not the window length of a
// later revision. Shortening a subscription's window therefore never resets usage
// a still-running window already holds; only windows that start afterwards use
// the new length.
//
// A counter stored before its expiry existed is judged the same way: the window
// that charged it is recovered from the subscription's revision history and
// persisted, so it too can never be shortened into an early reset, and a
// history that cannot state the window still ends it under the documented
// default instead of holding the subscription forever.
//
// An outcome nobody can state and a refusal after the send keep their charge,
// because the request was already handed to a Runtime. Only a dispatch a Runtime
// provably never received settles its reservation back (settleUnsentLaunch). An
// event that never reaches this point (recovery, an unresolvable target, or an
// already-recorded trigger) charges nothing.
//
// An empty refusal means the launch was admitted and charged; a refusal leaves the
// counter untouched and still forbids this event.
func consumeLaunchBudgetTx(ctx context.Context, tx *sql.Tx, subscriptionID, budgetJSON string) (string, *launchBudgetCharge, error) {
	limit, window := effectiveLaunchBudget(budgetJSON)
	now := time.Now().UTC()

	// A counter outlives its subscription only while its window runs, so a window
	// that has already ended is collected here instead of counting ever after.
	if _, err := tx.ExecContext(ctx, `
		DELETE FROM launch_budget_counters WHERE expires_at IS NOT NULL AND expires_at <= ?
	`, now); err != nil {
		return "", nil, fmt.Errorf("failed to expire launch budget counters: %w", err)
	}

	var windowStart time.Time
	var storedExpiry sql.NullTime
	var used int
	err := tx.QueryRowContext(ctx, `
		SELECT window_start, expires_at, count FROM launch_budget_counters WHERE subscription_id = ?
	`, subscriptionID).Scan(&windowStart, &storedExpiry, &used)
	var expiresAt time.Time
	switch {
	case errors.Is(err, sql.ErrNoRows):
		windowStart = now.Truncate(window)
		expiresAt = windowStart.Add(window)
		used = 0
	case err != nil:
		return "", nil, fmt.Errorf("failed to read launch budget counter: %w", err)
	case !storedExpiry.Valid:
		// A counter written before its expiry was stored was charged under the
		// window its subscription froze back then, so that historical window is
		// recovered from the revision history and persisted here: a later
		// revision that shortens the window may never refresh usage a
		// still-running window already holds. Recovery stays bounded - when no
		// revision can state the window, the documented default ends it - so a
		// legacy counter holds its subscription only for a window that could
		// really have charged it, never forever.
		historical, err := recoverLaunchBudgetWindow(ctx, tx, subscriptionID, windowStart)
		if err != nil {
			return "", nil, err
		}
		recoveredExpiry := windowStart.Add(historical)
		if now.Before(recoveredExpiry) {
			expiresAt = recoveredExpiry
			if _, err := tx.ExecContext(ctx, `
				UPDATE launch_budget_counters SET expires_at = ? WHERE subscription_id = ? AND expires_at IS NULL
			`, expiresAt, subscriptionID); err != nil {
				return "", nil, fmt.Errorf("failed to persist recovered launch budget expiry: %w", err)
			}
		} else {
			// The recovered window has already ended: the window that starts
			// now runs under the budget of the revision this event arrived with.
			windowStart = now.Truncate(window)
			expiresAt = windowStart.Add(window)
			used = 0
		}
	case now.Before(storedExpiry.Time):
		// The recorded window still runs: it keeps both its usage and its own
		// expiry, so no later revision can shorten it into an early reset.
		expiresAt = storedExpiry.Time
	default:
		windowStart = now.Truncate(window)
		expiresAt = windowStart.Add(window)
		used = 0
	}

	if used >= limit {
		return launchBudgetRefusal(limit, window), nil, nil
	}
	_, err = tx.ExecContext(ctx, `
		INSERT INTO launch_budget_counters (subscription_id, window_start, expires_at, count)
		VALUES (?, ?, ?, ?)
		ON CONFLICT(subscription_id) DO UPDATE SET
			window_start = excluded.window_start,
			expires_at = excluded.expires_at,
			count = excluded.count
	`, subscriptionID, windowStart, expiresAt, used+1)
	if err != nil {
		return "", nil, fmt.Errorf("failed to charge launch budget: %w", err)
	}
	return "", &launchBudgetCharge{subscriptionID: subscriptionID, windowStart: windowStart, expiresAt: expiresAt}, nil
}

// recoverLaunchBudgetWindow restores the window length that charged a legacy
// counter - one stored before its expiry existed - from the subscription's own
// frozen revision history, and only from revisions that could really have
// charged that window: a revision governs a charge only if it was already in
// effect before the window it would have started could have ended. The longest
// such window wins, so recovery can hold usage back but can never hand out an
// allowance the charging window did not already end. A subscription whose
// history cannot state the window falls back to the documented default, which
// bounds the hold instead of locking the counter forever.
func recoverLaunchBudgetWindow(ctx context.Context, tx *sql.Tx, subscriptionID string, windowStart time.Time) (time.Duration, error) {
	rows, err := tx.QueryContext(ctx, `
		SELECT budget_json, effective_at FROM subscription_revisions WHERE subscription_id = ? ORDER BY effective_at
	`, subscriptionID)
	if err != nil {
		return 0, fmt.Errorf("failed to read subscription revisions for launch budget recovery: %w", err)
	}
	defer rows.Close()
	window := defaultLaunchBudgetWindow
	recovered := false
	for rows.Next() {
		// A revision written before budgets existed carries a NULL budget and
		// states the documented default, exactly like an empty one.
		var budgetJSON sql.NullString
		var effectiveAt time.Time
		if err := rows.Scan(&budgetJSON, &effectiveAt); err != nil {
			return 0, fmt.Errorf("failed to scan subscription revision for launch budget recovery: %w", err)
		}
		_, candidate := effectiveLaunchBudget(budgetJSON.String)
		if !effectiveAt.Before(windowStart.Add(candidate)) {
			continue
		}
		if !recovered || candidate > window {
			window = candidate
		}
		recovered = true
	}
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("failed to iterate subscription revisions for launch budget recovery: %w", err)
	}
	if !recovered {
		return defaultLaunchBudgetWindow, nil
	}
	return window, nil
}

// persistLegacyLaunchBudgetExpiry writes the recovered expiry onto a counter
// that still lacks one while the revision history that can state its window is
// still there to ask. Cancellation removes that history, so the materialized
// expiry is what keeps a re-created id from ending a window that is still
// running; an expiry that is already stored is never touched.
func persistLegacyLaunchBudgetExpiry(ctx context.Context, tx *sql.Tx, subscriptionID string) error {
	var windowStart time.Time
	var storedExpiry sql.NullTime
	err := tx.QueryRowContext(ctx, `
		SELECT window_start, expires_at FROM launch_budget_counters WHERE subscription_id = ?
	`, subscriptionID).Scan(&windowStart, &storedExpiry)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("failed to read launch budget counter: %w", err)
	}
	if storedExpiry.Valid {
		return nil
	}
	window, err := recoverLaunchBudgetWindow(ctx, tx, subscriptionID, windowStart)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE launch_budget_counters SET expires_at = ? WHERE subscription_id = ? AND expires_at IS NULL
	`, windowStart.Add(window), subscriptionID); err != nil {
		return fmt.Errorf("failed to persist recovered launch budget expiry: %w", err)
	}
	return nil
}

// settleUnsentLaunch records a creation request that provably never left the
// gateway - the Runtime answered before any send happened - and returns its
// reservation to the window that took it. The trigger row is the reservation's
// identity: its launching transition can be won once, so a repeated answer for
// the same request neither records nor refunds a second time. Settlement matches
// the charged window as well, so a settlement that arrives after that window
// ended leaves the counter it finds alone: only the window that charged is ever
// credited, and no reservation can be deducted twice.
func (s *Service) settleUnsentLaunch(triggerID string, charge launchBudgetCharge, message string) {
	// The failure record alone is never lost: a settlement that cannot commit rolls
	// its transaction back before the plain failure is written, because only one
	// connection exists and a write through the pool would wait on it forever.
	recordFailure := func() {
		s.mu.Unlock()
		s.recordLaunchFailure(triggerID, message)
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	tx, err := s.db.BeginTx(s.ctx, nil)
	if err != nil {
		recordFailure()
		return
	}
	result, err := tx.ExecContext(s.ctx, `
		UPDATE triggers SET status = ?, error = ? WHERE id = ? AND status = ?
	`, TriggerStatusFailed, message, triggerID, TriggerStatusLaunching)
	if err != nil {
		_ = tx.Rollback()
		recordFailure()
		return
	}
	settled, err := result.RowsAffected()
	if err != nil {
		_ = tx.Rollback()
		recordFailure()
		return
	}
	if settled == 0 {
		// Another answer already settled this row, taking its reservation with it.
		_ = tx.Rollback()
		s.mu.Unlock()
		return
	}
	if _, err := tx.ExecContext(s.ctx, `
		UPDATE launch_budget_counters SET count = count - 1
		WHERE subscription_id = ? AND window_start = ? AND expires_at = ? AND count > 0
	`, charge.subscriptionID, charge.windowStart, charge.expiresAt); err != nil {
		// The failure must still be visible, so the charge stays instead of being
		// settled on a database that could not record the settlement.
		_ = tx.Rollback()
		recordFailure()
		return
	}
	err = tx.Commit()
	s.mu.Unlock()
	if err != nil {
		s.recordLaunchFailure(triggerID, message)
	}
}
