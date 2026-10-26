package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/robfig/cron/v3"

	"github.com/arcadia/amg/internal/model"
)

// ScheduleKind selects how a registered schedule produces occurrences.
type ScheduleKind string

const (
	// ScheduleKindAt fires once, at ScheduleSpec.At or ScheduleSpec.In after
	// registration.
	ScheduleKindAt ScheduleKind = "at"
	// ScheduleKindInterval fires every ScheduleSpec.Every.
	ScheduleKindInterval ScheduleKind = "interval"
	// ScheduleKindCron fires on the standard cron expression in ScheduleSpec.Cron.
	ScheduleKindCron ScheduleKind = "cron"
)

// ScheduleID names one registered schedule. It is an alias so the App Context
// signatures read as the contract states them while stored ids stay plain strings.
type ScheduleID = string

// ScheduleSpec is one registration request. Exactly the fields the kind names
// are meaningful: At and In are the absolute and relative forms of one kind and
// are mutually exclusive; Every belongs to interval; Cron belongs to cron.
// Payload is opaque business context the due callback receives unchanged.
type ScheduleSpec struct {
	Kind    ScheduleKind
	At      time.Time
	In      time.Duration
	Every   time.Duration
	Cron    string
	Payload json.RawMessage
}

// ScheduleReceipt is the durable registration fact Schedule returns. Registering
// again with the same owner and operation id returns the original receipt rather
// than a second schedule.
type ScheduleReceipt struct {
	ID         ScheduleID   `json:"id"`
	Owner      string       `json:"owner"`
	Kind       ScheduleKind `json:"kind"`
	NextFireAt time.Time    `json:"next_fire_at"`
}

// ScheduleFire is one due occurrence handed to the owner's callback. The pair
// (ScheduleID, DueAt) identifies the occurrence: the scheduler claims it in the
// same transaction that advances the schedule, so one occurrence invokes at most
// one callback even across a restart. Late reports that the occurrence came due
// while no scheduler was running.
type ScheduleFire struct {
	ScheduleID ScheduleID      `json:"schedule_id"`
	Owner      string          `json:"owner"`
	Kind       ScheduleKind    `json:"kind"`
	DueAt      time.Time       `json:"due_at"`
	FiredAt    time.Time       `json:"fired_at"`
	Late       bool            `json:"late"`
	Payload    json.RawMessage `json:"payload,omitempty"`
}

// ScheduleHandler receives the owner's due fires. The scheduler may invoke it
// concurrently for different occurrences, and it always runs outside the
// service lock. The context is cancelled when the service shuts down.
type ScheduleHandler func(context.Context, ScheduleFire)

const (
	// DefaultScheduleMaxPerOwner caps one owner's active schedules.
	DefaultScheduleMaxPerOwner = 100
	// DefaultScheduleMinInterval floors both the lead time of a one-shot and
	// the gap of a recurring schedule. It keeps any owner from turning the
	// scheduler into a busy loop.
	DefaultScheduleMinInterval = time.Second

	// schedulerTickInterval is how often due schedules are scanned.
	schedulerTickInterval = 100 * time.Millisecond
	// scheduleFireHistoryKeep bounds the per-row history so a fast interval
	// cannot grow one row without end while recent fires stay inspectable.
	scheduleFireHistoryKeep = 20
)

type appScopeKey struct{}

// WithAppScope marks ctx with the App identity that owns scheduler calls. The
// host binds this for a connected App, and in-process internal Apps declare
// their own identity. A transport adds the caller via model.WithAccessContext
// on top of this; the caller's presence is what separates a tool-call scope
// from a background App scope.
func WithAppScope(ctx context.Context, appID string) context.Context {
	return context.WithValue(ctx, appScopeKey{}, strings.TrimSpace(appID))
}

// AppScopeFrom reports the App identity bound to ctx. An empty identity never
// counts as a scope, so a blank WithAppScope falls through to no scope at all.
func AppScopeFrom(ctx context.Context) (string, bool) {
	appID, _ := ctx.Value(appScopeKey{}).(string)
	return appID, appID != ""
}

// scheduleSpecRecord is the persisted kind-specific spec. In resolves to At at
// registration, so only the absolute form is stored.
type scheduleSpecRecord struct {
	At    *time.Time    `json:"at,omitempty"`
	Every time.Duration `json:"every,omitempty"`
	Cron  string        `json:"cron,omitempty"`
}

// fireHistoryEntry is one recorded fire inside app_schedules.fire_history_json.
type fireHistoryEntry struct {
	DueAt   time.Time `json:"due_at"`
	FiredAt time.Time `json:"fired_at"`
	Late    bool      `json:"late"`
}

// scheduleCronParser accepts standard five-field cron, an optional leading
// seconds field, and @descriptor forms, which is the full standard range the
// contract keeps. Cron evaluates against local wall-clock time, as a standard
// crontab does.
var scheduleCronParser = cron.NewParser(
	cron.SecondOptional | cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor,
)

// Schedule registers one durable schedule for the App bound to ctx and returns
// its receipt.
//
// Scope decides which kinds are open to a caller. Every registration requires
// App scope because every schedule is owned by an App, which is also the unit
// the per-owner caps count. A tool-call scope (a caller session on ctx) may
// register only one-shot at/in entries: interval and cron outlive the call that
// created them, so only background App scope may register those.
//
// operationID is the optional business operation identity, the same concept
// transports carry as an idempotency key. Repeating a registration with the
// same owner and operation id returns the original receipt instead of a second
// schedule, so a retried or restarted registration stays one row.
func (s *Service) Schedule(ctx context.Context, spec ScheduleSpec, operationID string) (ScheduleReceipt, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ScheduleReceipt{}, ErrClosed
	}
	appID, ok := AppScopeFrom(ctx)
	if !ok {
		return ScheduleReceipt{}, fmt.Errorf("%w: schedule registration requires App scope", ErrUnauthorized)
	}
	toolCallScope := model.AccessContextFrom(ctx).SessionID != ""
	if toolCallScope && (spec.Kind == ScheduleKindInterval || spec.Kind == ScheduleKindCron) {
		return ScheduleReceipt{}, fmt.Errorf(
			"%w: %s schedules require background App scope; a tool-call scope registers one-shot at/in only",
			ErrForbidden, spec.Kind)
	}

	now := time.Now().UTC()
	var record scheduleSpecRecord
	var nextFire time.Time
	switch spec.Kind {
	case ScheduleKindAt:
		if spec.Every != 0 || spec.Cron != "" {
			return ScheduleReceipt{}, fmt.Errorf("%w: kind at uses At or In, not Every or Cron", ErrInvalid)
		}
		hasAt, hasIn := !spec.At.IsZero(), spec.In != 0
		if hasAt == hasIn {
			return ScheduleReceipt{}, fmt.Errorf("%w: kind at requires exactly one of At or In", ErrInvalid)
		}
		if hasIn {
			spec.At = now.Add(spec.In)
		}
		if !spec.At.After(now.Add(s.scheduleMinInterval)) {
			return ScheduleReceipt{}, fmt.Errorf("%w: the first fire must be at least %v away", ErrInvalid, s.scheduleMinInterval)
		}
		at := spec.At.UTC()
		record.At = &at
		nextFire = at
	case ScheduleKindInterval:
		if !spec.At.IsZero() || spec.In != 0 || spec.Cron != "" {
			return ScheduleReceipt{}, fmt.Errorf("%w: kind interval uses Every only", ErrInvalid)
		}
		if spec.Every <= 0 {
			return ScheduleReceipt{}, fmt.Errorf("%w: the interval must be positive", ErrInvalid)
		}
		if spec.Every < s.scheduleMinInterval {
			return ScheduleReceipt{}, fmt.Errorf("%w: interval %v is below the minimum %v", ErrInvalid, spec.Every, s.scheduleMinInterval)
		}
		record.Every = spec.Every
		nextFire = now.Add(spec.Every)
	case ScheduleKindCron:
		if !spec.At.IsZero() || spec.In != 0 || spec.Every != 0 {
			return ScheduleReceipt{}, fmt.Errorf("%w: kind cron uses Cron only", ErrInvalid)
		}
		expr := strings.TrimSpace(spec.Cron)
		if expr == "" {
			return ScheduleReceipt{}, fmt.Errorf("%w: a cron expression is required", ErrInvalid)
		}
		sched, err := scheduleCronParser.Parse(expr)
		if err != nil {
			return ScheduleReceipt{}, fmt.Errorf("%w: invalid cron expression %q: %s", ErrInvalid, expr, err)
		}
		first := sched.Next(now.In(time.Local))
		if first.IsZero() {
			return ScheduleReceipt{}, fmt.Errorf("%w: cron expression %q never fires", ErrInvalid, expr)
		}
		if second := sched.Next(first); !second.IsZero() {
			if gap := second.Sub(first); gap < s.scheduleMinInterval {
				return ScheduleReceipt{}, fmt.Errorf(
					"%w: cron %q fires at its tightest every %v, below the minimum %v",
					ErrInvalid, expr, gap, s.scheduleMinInterval)
			}
		}
		record.Cron = expr
		nextFire = first.UTC()
	default:
		return ScheduleReceipt{}, fmt.Errorf("%w: unknown schedule kind %q", ErrInvalid, spec.Kind)
	}
	if len(spec.Payload) > 0 && !json.Valid(spec.Payload) {
		return ScheduleReceipt{}, fmt.Errorf("%w: the payload must be valid JSON", ErrInvalid)
	}

	if operationID != "" {
		var (
			existingID    string
			existingKind  string
			existingNext  time.Time
			existingOwner string
		)
		err := s.db.QueryRow(
			`SELECT id, owner_id, kind, next_fire_at FROM app_schedules WHERE owner_id = ? AND operation_id = ?`,
			appID, operationID,
		).Scan(&existingID, &existingOwner, &existingKind, &existingNext)
		if err == nil {
			return ScheduleReceipt{ID: existingID, Owner: existingOwner, Kind: ScheduleKind(existingKind), NextFireAt: existingNext}, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return ScheduleReceipt{}, fmt.Errorf("failed to look up the schedule operation: %w", err)
		}
	}

	var active int
	if err := s.db.QueryRow(`SELECT COUNT(*) FROM app_schedules WHERE owner_id = ? AND enabled = 1`, appID).Scan(&active); err != nil {
		return ScheduleReceipt{}, fmt.Errorf("failed to count the owner's schedules: %w", err)
	}
	if active >= s.scheduleMaxPerOwner {
		return ScheduleReceipt{}, fmt.Errorf("%w: owner %q already has %d schedules", ErrScheduleLimit, appID, active)
	}

	specJSON, err := json.Marshal(record)
	if err != nil {
		return ScheduleReceipt{}, fmt.Errorf("failed to encode the schedule spec: %w", err)
	}
	payload := spec.Payload
	if payload == nil {
		payload = []byte{}
	}
	id := generateID("sch")
	if _, err := s.db.Exec(`
		INSERT INTO app_schedules
			(id, owner_id, kind, spec_json, payload_json, operation_id, next_fire_at, enabled, fire_count, fire_history_json, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, 1, 0, '[]', ?, ?)
	`, id, appID, string(spec.Kind), string(specJSON), string(payload), operationID, nextFire, now, now); err != nil {
		return ScheduleReceipt{}, fmt.Errorf("failed to store the schedule: %w", err)
	}
	return ScheduleReceipt{ID: id, Owner: appID, Kind: spec.Kind, NextFireAt: nextFire}, nil
}

// CancelSchedule stops every future fire of one schedule owned by the App bound
// to ctx. It deletes the schedule row, which frees the owner's quota, and it
// never retracts callbacks that already fired: those were claimed in their own
// transaction. An unknown id reports ErrNotFound and another owner's schedule
// reports ErrInvalid instead of silently ignoring the request.
func (s *Service) CancelSchedule(ctx context.Context, scheduleID ScheduleID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	appID, ok := AppScopeFrom(ctx)
	if !ok {
		return fmt.Errorf("%w: schedule cancellation requires App scope", ErrUnauthorized)
	}
	var owner string
	if err := s.db.QueryRow(`SELECT owner_id FROM app_schedules WHERE id = ?`, scheduleID).Scan(&owner); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%w: schedule %s", ErrNotFound, scheduleID)
		}
		return fmt.Errorf("failed to look up the schedule: %w", err)
	}
	if owner != appID {
		return fmt.Errorf("%w: schedule %s belongs to %s", ErrInvalid, scheduleID, owner)
	}
	if _, err := s.db.Exec(`DELETE FROM app_schedules WHERE id = ?`, scheduleID); err != nil {
		return fmt.Errorf("failed to cancel the schedule: %w", err)
	}
	return nil
}

// SetScheduleHandler binds the due callback of the App bound to ctx; a nil
// handler removes the binding. One handler serves all of that App's schedules
// and a later binding replaces the earlier one. Occurrences that come due with
// no handler bound stay pending instead of being claimed, so an App that has
// not re-attached after a restart still receives its missed fire once it does.
func (s *Service) SetScheduleHandler(ctx context.Context, handler ScheduleHandler) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	appID, ok := AppScopeFrom(ctx)
	if !ok {
		return fmt.Errorf("%w: schedule callbacks require App scope", ErrUnauthorized)
	}
	if handler == nil {
		delete(s.scheduleHandlers, appID)
		return nil
	}
	s.scheduleHandlers[appID] = handler
	return nil
}

// schedulerLoop scans for due schedules until the service stops the loop in
// Close. The fixed tick keeps the component inline: one indexed query per tick
// against the same SQLite database, no timer heap and no second store.
func (s *Service) schedulerLoop() {
	defer s.schedulerWG.Done()
	ticker := time.NewTicker(schedulerTickInterval)
	defer ticker.Stop()
	for {
		select {
		case <-s.stopScheduler:
			return
		case <-ticker.C:
			s.fireDueSchedules()
		}
	}
}

// dueScheduleRow is one loaded due schedule before its claim.
type dueScheduleRow struct {
	id       string
	owner    string
	kind     ScheduleKind
	spec     scheduleSpecRecord
	payload  json.RawMessage
	nextFire time.Time
	history  string
}

// fireDueSchedules claims every schedule whose next fire has arrived and
// delivers the claims to their owners' handlers.
//
// The claim and the schedule's advance happen in single statements while mu is
// held, and the row set is fully read before any statement runs, because the
// connection is shared. mu is never held across handler execution. A schedule
// whose owner has no bound handler is skipped without claiming, so its
// occurrence waits instead of being consumed by a callback that cannot run.
func (s *Service) fireDueSchedules() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	now := time.Now().UTC()
	rows, err := s.db.Query(`
		SELECT id, owner_id, kind, spec_json, payload_json, next_fire_at, fire_history_json
		FROM app_schedules
		WHERE enabled = 1 AND next_fire_at <= ?
		ORDER BY next_fire_at
	`, now)
	if err != nil {
		s.mu.Unlock()
		return
	}
	var due []dueScheduleRow
	for rows.Next() {
		var row dueScheduleRow
		var kind, specJSON, payload string
		if err := rows.Scan(&row.id, &row.owner, &kind, &specJSON, &payload, &row.nextFire, &row.history); err != nil {
			break
		}
		row.payload = json.RawMessage(payload)
		row.kind = ScheduleKind(kind)
		if err := json.Unmarshal([]byte(specJSON), &row.spec); err != nil {
			break
		}
		due = append(due, row)
	}
	_ = rows.Close()
	if err := rows.Err(); err != nil {
		s.mu.Unlock()
		return
	}

	type claim struct {
		fire    ScheduleFire
		handler ScheduleHandler
	}
	var claims []claim
	for _, row := range due {
		handler, bound := s.scheduleHandlers[row.owner]
		if !bound {
			continue
		}
		nextFire, enabled := row.nextFire, 1
		switch row.kind {
		case ScheduleKindAt:
			enabled = 0
		case ScheduleKindInterval:
			if row.spec.Every <= 0 {
				enabled = 0
				break
			}
			nextFire = advanceIntervalFire(row.nextFire, row.spec.Every, now)
		case ScheduleKindCron:
			sched, err := scheduleCronParser.Parse(row.spec.Cron)
			if err != nil {
				enabled = 0
				break
			}
			nextFire = sched.Next(now.In(time.Local)).UTC()
			if nextFire.IsZero() {
				enabled = 0
				break
			}
		default:
			enabled = 0
		}

		// An invalid persisted spec disables without firing: the row cannot
		// state its next occurrence, and a hand-edited database must not stall
		// the loop by staying due forever.
		if enabled == 0 && row.kind != ScheduleKindAt {
			_, _ = s.db.Exec(`UPDATE app_schedules SET enabled = 0, updated_at = ? WHERE id = ?`, now, row.id)
			continue
		}

		fire := ScheduleFire{
			ScheduleID: row.id,
			Owner:      row.owner,
			Kind:       row.kind,
			DueAt:      row.nextFire,
			FiredAt:    now,
			Late:       row.nextFire.Before(s.schedulerStartedAt),
			Payload:    row.payload,
		}
		history := appendFireHistory(row.history, fireHistoryEntry{DueAt: row.nextFire, FiredAt: now, Late: fire.Late})
		if _, err := s.db.Exec(`
			UPDATE app_schedules
			SET next_fire_at = ?, enabled = ?, fire_count = fire_count + 1, fire_history_json = ?, updated_at = ?
			WHERE id = ?
		`, nextFire, enabled, history, now, row.id); err != nil {
			continue
		}
		claims = append(claims, claim{fire: fire, handler: handler})
	}
	s.mu.Unlock()

	for _, c := range claims {
		s.deliveryWG.Add(1)
		go func(c claim) {
			defer s.deliveryWG.Done()
			c.handler(s.ctx, c.fire)
		}(c)
	}
}

// advanceIntervalFire returns the first occurrence strictly after now.
// Occurrences that passed while nothing was running collapse into the single
// fire being claimed: the schedule jumps forward instead of replaying every
// missed period after a downtime.
func advanceIntervalFire(dueAt time.Time, every time.Duration, now time.Time) time.Time {
	next := dueAt.Add(every)
	if next.After(now) {
		return next
	}
	missed := now.Sub(dueAt)/every + 1
	return dueAt.Add(missed * every)
}

// appendFireHistory appends one entry and keeps the newest entries only, so
// the column stays bounded. A corrupt column restarts the history instead of
// failing the fire: the schedule itself is the durable fact, the history is
// the inspection trail.
func appendFireHistory(raw string, entry fireHistoryEntry) string {
	history := []fireHistoryEntry{}
	if raw != "" {
		if err := json.Unmarshal([]byte(raw), &history); err != nil {
			history = []fireHistoryEntry{}
		}
	}
	history = append(history, entry)
	if len(history) > scheduleFireHistoryKeep {
		history = history[len(history)-scheduleFireHistoryKeep:]
	}
	encoded, err := json.Marshal(history)
	if err != nil {
		return raw
	}
	return string(encoded)
}
