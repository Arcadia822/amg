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

// consumeLaunchBudgetTx charges one launch against the counter of the
// subscription's frozen budget, inside the dispatch transaction that records the
// creation request as sent: the charge and the sent record commit or roll back
// together, so a crash can never hand out a fresh window on restart.
//
// The window is a fixed tumbling window: its boundaries are clock-aligned, not
// shifted by activity, and an expired window starts a new counter instead of
// extending the old one. The counter is never reduced - a dispatch whose outcome
// nobody can state, a refusal after the send, and a settled failure all keep the
// charge, because the request was already handed to a Runtime. An event that never
// reaches this point (recovery, an unresolvable target, or an already-recorded
// trigger) charges nothing.
//
// An empty refusal means the launch was admitted and charged; a refusal leaves the
// counter untouched and still forbids this event.
func consumeLaunchBudgetTx(ctx context.Context, tx *sql.Tx, subscriptionID, budgetJSON string) (string, error) {
	limit, window := effectiveLaunchBudget(budgetJSON)
	now := time.Now().UTC()

	var windowStart time.Time
	var used int
	err := tx.QueryRowContext(ctx, `
		SELECT window_start, count FROM launch_budget_counters WHERE subscription_id = ?
	`, subscriptionID).Scan(&windowStart, &used)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		windowStart = now.Truncate(window)
		used = 0
	case err != nil:
		return "", fmt.Errorf("failed to read launch budget counter: %w", err)
	case now.Sub(windowStart) >= window:
		windowStart = now.Truncate(window)
		used = 0
	}

	if used >= limit {
		return launchBudgetRefusal(limit, window), nil
	}
	_, err = tx.ExecContext(ctx, `
		INSERT INTO launch_budget_counters (subscription_id, window_start, count)
		VALUES (?, ?, ?)
		ON CONFLICT(subscription_id) DO UPDATE SET
			window_start = excluded.window_start,
			count = excluded.count
	`, subscriptionID, windowStart, used+1)
	if err != nil {
		return "", fmt.Errorf("failed to charge launch budget: %w", err)
	}
	return "", nil
}
