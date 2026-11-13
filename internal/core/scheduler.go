package core

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/robfig/cron/v3"

	"github.com/arcadia/amg/pkg/model"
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
// Payload is opaque business context the due callback receives unchanged, and
// the registration identity compares its submitted bytes, so two spellings of
// the same JSON are two different requests.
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
// one callback even across a restart. The claim records that the occurrence was
// handed over, never that the App acted on it: no business result is durable
// until the App commits one itself, and a crash inside the callback loses that
// delivery. Payload is the registration payload unchanged, so the App can match
// the claim to its own operation. Late reports that the occurrence came due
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

// ScheduleHandler receives the owner's due fires. Delivery is at most once per
// occurrence: the claim commits before the callback runs, so the scheduler does
// not redeliver an occurrence whose callback died, crashed, or never finished.
// The App owns the commit of any business result; reconciling unfinished work
// against its own durable deadlines is the App's job, and the fire history is
// not evidence that the work happened. The scheduler may invoke the handler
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
// from a background App scope. The owners Core reserves for itself never come
// from here: withCoreScope names them, and the scheduler calls refuse an App
// scope that claims one.
func WithAppScope(ctx context.Context, appID string) context.Context {
	return context.WithValue(ctx, appScopeKey{}, strings.TrimSpace(appID))
}

// AppScopeFrom reports the App identity bound to ctx. An empty identity never
// counts as a scope, so a blank WithAppScope falls through to no scope at all.
func AppScopeFrom(ctx context.Context) (string, bool) {
	appID, _ := ctx.Value(appScopeKey{}).(string)
	return appID, appID != ""
}

// coreScopeKey marks a context whose owner identity Core declared itself
// rather than an App scope.
type coreScopeKey struct{}

// internalScheduleOwners are the Core subsystem identities no App scope may
// claim. Core's ask, delivery and subscription-deadline subsystems register
// and cancel their schedules through withCoreScope; Schedule, CancelSchedule
// and SetScheduleHandler refuse a scope that names one of them without it.
var internalScheduleOwners = map[string]bool{
	"amg.ask":                   true,
	"amg.core.delivery":         true,
	"amg.subscription-deadline": true,
}

// withCoreScope declares one of the reserved internal owners for a scheduler
// call from Core's own subsystems. It is unexported on purpose: only package
// core can build such a context, so an App scope bound by a host or transport
// can never impersonate an internal owner.
func withCoreScope(ctx context.Context, owner string) context.Context {
	return context.WithValue(WithAppScope(ctx, owner), coreScopeKey{}, true)
}

// scheduleOwnerFrom resolves the owner of one scheduler call from ctx. An
// unscoped context is unauthorized, and a scope that names a reserved internal
// owner without Core's own declaration is forbidden: those owners belong to
// Core, so an App scope may neither register, cancel nor bind them.
func scheduleOwnerFrom(ctx context.Context, what string) (string, error) {
	appID, ok := AppScopeFrom(ctx)
	if !ok {
		return "", fmt.Errorf("%w: schedule %s requires App scope", ErrUnauthorized, what)
	}
	if _, core := ctx.Value(coreScopeKey{}).(bool); !core && internalScheduleOwners[appID] {
		return "", fmt.Errorf(
			"%w: schedule owner %s is an internal Core identity that an App scope may not claim",
			ErrForbidden, appID)
	}
	return appID, nil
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
// contract keeps. An expression evaluates against wall-clock time as a standard
// crontab does: the zone of a leading CRON_TZ=<zone> prefix, or the process's
// local zone when the expression names none.
var scheduleCronParser = cron.NewParser(
	cron.SecondOptional | cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor,
)

// scheduleRequestIdentity is the canonical shape of one registration request.
// In stays as submitted instead of resolved, so a retried relative one-shot
// keeps one identity however much time passed between attempts. The payload
// enters as a digest: encoding a json.RawMessage would compact its whitespace
// and make two different submissions look like one request.
type scheduleRequestIdentity struct {
	Kind          ScheduleKind  `json:"kind"`
	At            *time.Time    `json:"at,omitempty"`
	In            time.Duration `json:"in,omitempty"`
	Every         time.Duration `json:"every,omitempty"`
	Cron          string        `json:"cron,omitempty"`
	PayloadDigest string        `json:"payload_sha256,omitempty"`
}

// scheduleRequestHash returns the identity an operation id may describe only
// once. The payload is hashed as submitted bytes, so a retry must resubmit the
// identical bytes and not one that merely looks equal.
func scheduleRequestHash(spec ScheduleSpec) (string, error) {
	identity := scheduleRequestIdentity{
		Kind:  spec.Kind,
		In:    spec.In,
		Every: spec.Every,
		Cron:  spec.Cron,
	}
	if !spec.At.IsZero() {
		at := spec.At.UTC()
		identity.At = &at
	}
	if len(spec.Payload) > 0 {
		payload := sha256.Sum256(spec.Payload)
		identity.PayloadDigest = hex.EncodeToString(payload[:])
	}
	encoded, err := json.Marshal(identity)
	if err != nil {
		return "", fmt.Errorf("failed to encode the schedule request identity: %w", err)
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:]), nil
}

const (
	// cronVerificationHorizon is how far ahead registration walks a cron
	// schedule's own occurrences before it leaves the rest to the dispatch
	// guard. It spans more than one offset cycle in either hemisphere.
	cronVerificationHorizon = 2 * 365 * 24 * time.Hour
	// cronVerificationSteps bounds that walk so a dense expression cannot turn
	// registration into a long scan.
	cronVerificationSteps = 10000
)

// scheduleCronActualMinGap reports the tightest interval between consecutive
// occurrences the schedule really produces from now, measured with the same
// Next and the same reference time the dispatcher reads. The walk stops at the
// first gap below floor: that pair is the violation the caller refuses, and no
// later pair can undo it. Otherwise it runs to cronVerificationHorizon and
// reports complete; complete is false when the step budget ran out first, and
// the caller then leaves the floor to the dispatch guard, which re-checks the
// interval on every real step instead of refusing the schedule for its density.
func scheduleCronActualMinGap(sched cron.Schedule, now time.Time, floor time.Duration) (gap time.Duration, from time.Time, complete bool) {
	previous := sched.Next(now)
	if previous.IsZero() {
		return 0, time.Time{}, true
	}
	limit := now.Add(cronVerificationHorizon)
	for range cronVerificationSteps {
		next := sched.Next(previous)
		if next.IsZero() || next.After(limit) {
			return gap, from, true
		}
		between := next.Sub(previous)
		if between < floor {
			return between, previous, true
		}
		if gap == 0 || between < gap {
			gap, from = between, previous
		}
		previous = next
	}
	return gap, from, false
}

// Schedule registers one durable schedule for the App bound to ctx and returns
// its receipt.
//
// Scope decides which kinds are open to a caller. Every registration requires
// App scope because every schedule is owned by an App, which is also the unit
// the per-owner caps count. A tool-call scope (a caller session on ctx) may
// register only one-shot at/in entries: interval and cron outlive the call that
// created them, so only background App scope may register those. Core's own
// internal owners are not open to an App scope at all: only withCoreScope
// declares them, so an App cannot register, replace or cancel their schedules.
//
// A recurring schedule must keep the minimum interval between every two of its
// fires, not only between the first two. Interval uses Every. A cron
// expression is evaluated on the wall clock of its own zone, the process's
// local zone when the expression names none, exactly as the dispatcher
// evaluates it: its field set alone states no interval, because date fields can
// make a pair of wall-clock times unreachable and a zone shift can repeat or
// shorten the distance between two firings. Registration therefore walks the
// occurrences the schedule really produces, with the dispatcher's own clock,
// and refuses one whose measured gap is below the floor, reporting that gap;
// the dispatcher re-checks the distance from the previous fire on every advance
// and skips an occurrence that would come too soon, so a later zone-data change
// cannot bring two fires closer than the floor either.
//
// operationID is the optional business operation identity, the same concept
// transports carry as an idempotency key. Repeating a registration with the
// same owner and operation id returns the original receipt instead of a second
// schedule, so a retried or restarted registration stays one row. The replay
// must be the identical request, meaning the same kind, the same submitted time
// fields, and the same payload bytes, compared as submitted: the same JSON with
// other spacing is a different request. The same operation id with any
// difference reports ErrScheduleConflict and leaves the original registration,
// including a cancelled one, untouched. The identity is matched before the time
// validation, so a retry that arrives after its absolute deadline recovers the
// receipt instead of failing as an expired registration.
// A cancelled schedule keeps its identity as a tombstone, so its replay
// recovers the receipt and never arms a new timer. Either way the identity
// lives as long as its row, which the data retention window bounds.
func (s *Service) Schedule(ctx context.Context, spec ScheduleSpec, operationID string) (ScheduleReceipt, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ScheduleReceipt{}, ErrClosed
	}
	return s.scheduleLocked(ctx, spec, operationID)
}

// scheduleLocked is the registration itself, shared by the public entry point and
// the service's own lifecycle writes, which already hold the service lock.
func (s *Service) scheduleLocked(ctx context.Context, spec ScheduleSpec, operationID string) (ScheduleReceipt, error) {
	if err := ctx.Err(); err != nil {
		return ScheduleReceipt{}, fmt.Errorf("schedule registration on a cancelled App context: %w", err)
	}
	appID, err := scheduleOwnerFrom(ctx, "registration")
	if err != nil {
		return ScheduleReceipt{}, err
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
		// Registration and dispatch must read one clock: an expression without
		// CRON_TZ evaluates in the time it is given, so the walk below uses the
		// process's local wall clock rather than the UTC form of the same
		// instant.
		reference := now.In(time.Local)
		first := sched.Next(reference)
		if first.IsZero() {
			return ScheduleReceipt{}, fmt.Errorf("%w: cron expression %q never fires", ErrInvalid, expr)
		}
		// The floor is decided by the occurrences the schedule really fires in
		// that clock, not by its field set: date fields can leave a pair of
		// wall-clock times unreachable, and a zone shift can repeat or shorten
		// one. A walk that exhausts its step budget instead leaves the interval
		// to the dispatch guard.
		if actualGap, from, complete := scheduleCronActualMinGap(sched, reference, s.scheduleMinInterval); complete && actualGap > 0 && actualGap < s.scheduleMinInterval {
			return ScheduleReceipt{}, fmt.Errorf(
				"%w: cron %q fires %v apart from %s, below the minimum %v",
				ErrInvalid, expr, actualGap, from.Format(time.RFC3339), s.scheduleMinInterval)
		}
		spec.Cron = expr
		record.Cron = expr
		nextFire = first.UTC()
	default:
		return ScheduleReceipt{}, fmt.Errorf("%w: unknown schedule kind %q", ErrInvalid, spec.Kind)
	}
	if len(spec.Payload) > 0 && !json.Valid(spec.Payload) {
		return ScheduleReceipt{}, fmt.Errorf("%w: the payload must be valid JSON", ErrInvalid)
	}

	requestHash, err := scheduleRequestHash(spec)
	if err != nil {
		return ScheduleReceipt{}, err
	}
	if operationID != "" {
		var (
			existingID    string
			existingOwner string
			existingKind  string
			existingHash  string
			existingNext  time.Time
		)
		err := s.db.QueryRow(
			`SELECT id, owner_id, kind, request_hash, next_fire_at FROM app_schedules WHERE owner_id = ? AND operation_id = ?`,
			appID, operationID,
		).Scan(&existingID, &existingOwner, &existingKind, &existingHash, &existingNext)
		if err == nil {
			// A row stored before request hashes existed carries no identity
			// to contradict, so it stays recoverable.
			if existingHash != "" && existingHash != requestHash {
				return ScheduleReceipt{}, fmt.Errorf(
					"%w: operation %q is already registered with a different request", ErrScheduleConflict, operationID)
			}
			return ScheduleReceipt{ID: existingID, Owner: existingOwner, Kind: ScheduleKind(existingKind), NextFireAt: existingNext}, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return ScheduleReceipt{}, fmt.Errorf("failed to look up the schedule operation: %w", err)
		}
	}

	if spec.Kind == ScheduleKindAt {
		if spec.In != 0 {
			spec.At = now.Add(spec.In)
		}
		if spec.At.Before(now.Add(s.scheduleMinInterval)) {
			return ScheduleReceipt{}, fmt.Errorf("%w: the first fire must be at least %v away", ErrInvalid, s.scheduleMinInterval)
		}
		at := spec.At.UTC()
		record.At = &at
		nextFire = at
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
			(id, owner_id, kind, spec_json, payload_json, operation_id, request_hash, next_fire_at, enabled, fire_count, fire_history_json, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1, 0, '[]', ?, ?)
	`, id, appID, string(spec.Kind), string(specJSON), string(payload), operationID, requestHash, nextFire, now, now); err != nil {
		return ScheduleReceipt{}, fmt.Errorf("failed to store the schedule: %w", err)
	}
	return ScheduleReceipt{ID: id, Owner: appID, Kind: spec.Kind, NextFireAt: nextFire}, nil
}

// CancelSchedule stops every future fire of one schedule owned by the App bound
// to ctx. The row stays behind as a tombstone: it leaves the owner's active
// quota and never fires again, while the schedule id and operation identity
// survive, so a replay of the original registration request returns the
// original receipt instead of arming the timer a second time. Callbacks that
// already fired stay untouched: those were claimed in their own transaction. An
// unknown id and an already-cancelled schedule report ErrNotFound, and another
// owner's schedule reports ErrInvalid instead of silently ignoring the request.
// A reserved internal owner is cancelled only through withCoreScope: an App
// scope that names one reports ErrForbidden before any row is read.
func (s *Service) CancelSchedule(ctx context.Context, scheduleID ScheduleID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	return s.cancelScheduleLocked(ctx, scheduleID)
}

// cancelScheduleLocked is the cancellation itself, shared by the public entry
// point and the service's own lifecycle writes, which already hold the service
// lock. The owner check stays here, inside the body every caller goes through,
// so a Core lifecycle write can never cancel another owner's schedule either.
func (s *Service) cancelScheduleLocked(ctx context.Context, scheduleID ScheduleID) error {
	appID, err := scheduleOwnerFrom(ctx, "cancellation")
	if err != nil {
		return err
	}
	var owner string
	var canceledAt sql.NullTime
	if err := s.db.QueryRow(`SELECT owner_id, canceled_at FROM app_schedules WHERE id = ?`, scheduleID).Scan(&owner, &canceledAt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%w: schedule %s", ErrNotFound, scheduleID)
		}
		return fmt.Errorf("failed to look up the schedule: %w", err)
	}
	if owner != appID {
		return fmt.Errorf("%w: schedule %s belongs to %s", ErrInvalid, scheduleID, owner)
	}
	if canceledAt.Valid {
		return fmt.Errorf("%w: schedule %s", ErrNotFound, scheduleID)
	}
	now := time.Now().UTC()
	if _, err := s.db.Exec(`UPDATE app_schedules SET enabled = 0, canceled_at = ?, updated_at = ? WHERE id = ?`, now, now, scheduleID); err != nil {
		return fmt.Errorf("failed to cancel the schedule: %w", err)
	}
	return nil
}

// SetScheduleHandler binds the due callback of the App bound to ctx; a nil
// handler removes the binding. One handler serves all of that App's schedules
// and a later binding replaces the earlier one. Occurrences that come due with
// no handler bound stay pending instead of being claimed, so an App that has
// not re-attached after a restart still receives its missed fire once it does.
// A reserved internal owner binds only through withCoreScope, so an App scope
// cannot replace Core's own callback with one that reads the same fires.
func (s *Service) SetScheduleHandler(ctx context.Context, handler ScheduleHandler) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	appID, err := scheduleOwnerFrom(ctx, "callbacks")
	if err != nil {
		return err
	}
	if handler == nil {
		delete(s.scheduleHandlers, appID)
		delete(s.scheduleHandlerGens, appID)
		return nil
	}
	s.scheduleHandlers[appID] = handler
	delete(s.scheduleHandlerGens, appID)
	return nil
}

// SetAppScheduleHandler binds an external App's generation-fenced due handler.
func (s *Service) SetAppScheduleHandler(ctx context.Context, appID, generation string, handler model.ScheduleHandler) error {
	if handler == nil {
		return s.ClearAppScheduleHandler(ctx, appID, generation)
	}
	appID = strings.TrimSpace(appID)
	if appID == "" || internalScheduleOwners[appID] {
		return fmt.Errorf("%w: invalid app schedule owner", ErrForbidden)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	if s.scheduleHandlers == nil {
		s.scheduleHandlers = make(map[string]ScheduleHandler)
	}
	if s.scheduleHandlerGens == nil {
		s.scheduleHandlerGens = make(map[string]string)
	}
	s.scheduleHandlers[appID] = ModelScheduleHandler(handler)
	s.scheduleHandlerGens[appID] = generation
	return nil
}

// ClearAppScheduleHandler removes an external App's due handler only if it
// still belongs to the named generation.
func (s *Service) ClearAppScheduleHandler(ctx context.Context, appID, generation string) error {
	appID = strings.TrimSpace(appID)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	if generation == "" || s.scheduleHandlerGens[appID] == generation {
		delete(s.scheduleHandlers, appID)
		delete(s.scheduleHandlerGens, appID)
	}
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
			// Expiry and armed deadlines are reconciled from what was persisted on
			// every tick, so a fire the scheduler never delivered cannot leave a
			// subscription active past its deadline.
			_ = s.expireDueSubscriptions(s.ctx)
			s.reconcileTerminalDeadlineSchedules()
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
// connection is shared. mu serialises one process only, so the claim update
// also matches the enabled state and next fire it read: a second process that
// read the same due row before this one claimed it finds its own match gone,
// affects no rows and skips the delivery. At-most-once therefore holds across
// processes sharing the database, not only across goroutines. mu is never held
// across handler execution. A schedule whose owner has no bound handler is
// skipped without claiming, so its occurrence waits instead of being consumed
// by a callback that cannot run.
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
			nextFire = advanceCronFire(sched, row.nextFire, now, s.scheduleMinInterval)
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
		result, err := s.db.Exec(`
			UPDATE app_schedules
			SET next_fire_at = ?, enabled = ?, fire_count = fire_count + 1, fire_history_json = ?, updated_at = ?
			WHERE id = ? AND enabled = 1 AND next_fire_at = ?
		`, nextFire, enabled, history, now, row.id, row.nextFire)
		if err != nil {
			continue
		}
		claimed, err := result.RowsAffected()
		if err != nil || claimed != 1 {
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

// advanceCronFire returns the earliest occurrence after now that also keeps the
// minimum interval from the fire being claimed now. Occurrences that passed
// while nothing was running collapse instead of replaying, and a zone that
// falls back and repeats a wall-clock time never produces two fires closer than
// the floor: the repeated occurrence is skipped instead of fired again.
func advanceCronFire(sched cron.Schedule, previous time.Time, now time.Time, minInterval time.Duration) time.Time {
	next := sched.Next(now.In(time.Local))
	if next.IsZero() {
		return next
	}
	floor := previous.Add(minInterval)
	for next.Before(floor) {
		next = sched.Next(next)
		if next.IsZero() {
			return next
		}
	}
	return next.UTC()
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
