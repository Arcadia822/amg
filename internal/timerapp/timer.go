// Package timerapp is the Timer App's domain. One aggregate document holds every
// timer, the fire facts it has committed and the operation records that make a
// retried tool call converge on the timer it already created. The package
// depends on the App scopes Core exposes and never on Core itself.
package timerapp

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

const (
	// AppID is the App identity the Timer publishes and schedules under.
	AppID = "timer"
	// EventType is the single event a timer produces when an occurrence comes due.
	EventType = "timer.fired"
)

const (
	// storeFormat stamps the one document that holds all timer state.
	storeFormat = "amg.timer.store.v1"
	// storeDoc is the fixed root document: the store has no list operation, so
	// enumeration, lookup and reconciliation all read this snapshot.
	storeDoc = model.DocName("timers")

	// maxTimers bounds the aggregate. A full store reports timer_store_full
	// instead of evicting an armed or pending timer.
	maxTimers = 128
	// maxOps bounds the operation records kept for retry convergence.
	maxOps = 512
	// maxNoteBytes and maxDataBytes bound one timer's own payload.
	maxNoteBytes = 4 << 10
	maxDataBytes = 64 << 10

	// terminalTimerRetention is how old a finished timer must be before a full
	// store may drop it. Its event history outlives it in the event store.
	terminalTimerRetention = 30 * 24 * time.Hour
	// terminalOpRetention is how long the retry record of a finished timer is
	// kept. Dropping it gives up retry convergence for that ancient operation,
	// which is the bounded cost of keeping the aggregate small.
	terminalOpRetention = 30 * 24 * time.Hour
)

// Timer lifecycle states. Preparing is the only non-terminal state a failed call
// can leave behind: it resumes only through the same caller retrying the same
// operation, and it owns no schedule before it is armed.
const (
	StatusPreparing = "preparing"
	StatusArmed     = "armed"
	StatusFired     = "fired"
	StatusCancelled = "cancelled"
)

// Preparation steps, in the order they are attempted.
const (
	stepCreated    = "created"
	stepSubscribed = "subscribed"
	stepArmed      = "armed"
)

// Fire states. Pending means the occurrence was claimed and its effect record
// committed before publishing; confirmed means Core admitted the event.
const (
	firePending   = "pending"
	fireConfirmed = "confirmed"
)

// Delivery modes a timer may target: the creating session, or the stable owner
// that session belongs to.
const (
	modeSession = model.SubscriptionModeInSession
	modeAgent   = model.SubscriptionModeNewSession
)

// Typed tool failures. The codes are part of the tool surface.
var (
	ErrConflict        = errors.New("timer_conflict")
	ErrNotFound        = errors.New("timer_not_found")
	ErrStoreFull       = errors.New("timer_store_full")
	ErrInvalidSchedule = errors.New("invalid_timer_schedule")
)

// CallerRef is the transport identity a timer belongs to. It is copied from the
// bound scope, never from tool arguments.
type CallerRef struct {
	SessionID   string `json:"session_id"`
	OwnerID     string `json:"owner_id,omitempty"`
	OperationID string `json:"operation_id,omitempty"`
}

// ScheduleSpec is the schedule as it was submitted, kept exactly so a replay
// hashes identically: at is the absolute form, in/every are durations, cron is
// the expression.
type ScheduleSpec struct {
	At    time.Time     `json:"at,omitempty"`
	In    time.Duration `json:"in,omitempty"`
	Every time.Duration `json:"every,omitempty"`
	Cron  string        `json:"cron,omitempty"`
}

// Prepare records how far the two durable resources got, with the identities a
// retry or a restart adopts instead of creating a second one.
type Prepare struct {
	Step           string `json:"step"`
	SubscriptionID string `json:"subscription_id,omitempty"`
	ScheduleID     string `json:"schedule_id,omitempty"`
	OperationID    string `json:"operation_id,omitempty"`
	LastError      string `json:"last_error,omitempty"`
}

// Fire is the last occurrence fact. DueAt is the occurrence identity; State
// says whether the event was committed as admitted.
type Fire struct {
	DueAt     time.Time `json:"due_at,omitempty"`
	FiredAt   time.Time `json:"fired_at,omitempty"`
	Late      bool      `json:"late,omitempty"`
	State     string    `json:"state,omitempty"`
	LastError string    `json:"last_error,omitempty"`
}

// Record is one timer.
type Record struct {
	ID         string             `json:"id"`
	Rev        uint64             `json:"rev"`
	Status     string             `json:"status"`
	CreatedAt  time.Time          `json:"created_at"`
	UpdatedAt  time.Time          `json:"updated_at"`
	Caller     CallerRef          `json:"caller"`
	Mode       string             `json:"mode"`
	Kind       model.ScheduleKind `json:"kind"`
	Spec       ScheduleSpec       `json:"spec"`
	DueAt      time.Time          `json:"due_at,omitempty"`
	Note       string             `json:"note,omitempty"`
	Data       json.RawMessage    `json:"data,omitempty"`
	Prepare    Prepare            `json:"prepare"`
	Fire       Fire               `json:"fire"`
	TerminalAt time.Time          `json:"terminal_at,omitempty"`
}

// OpRecord is one tool operation. The pair (op key, request hash) makes a
// retried call replay the original timer and rejects a changed request.
type OpRecord struct {
	Tool    string          `json:"tool"`
	Caller  CallerRef       `json:"caller"`
	ReqHash string          `json:"req_hash"`
	TimerID string          `json:"timer_id,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	At      time.Time       `json:"at"`
}

type document struct {
	Format string               `json:"format"`
	Seq    uint64               `json:"seq"`
	Timers map[string]*Record   `json:"timers"`
	Ops    map[string]*OpRecord `json:"ops"`
}

func newDocument() *document {
	return &document{
		Format: storeFormat,
		Timers: map[string]*Record{},
		Ops:    map[string]*OpRecord{},
	}
}

// Response is the tool result for set and cancel. It reports only what the
// Timer itself owns; a value it cannot state is left out instead of guessed.
type Response struct {
	TimerID        string `json:"timer_id"`
	Status         string `json:"status"`
	Kind           string `json:"kind"`
	Mode           string `json:"mode"`
	PrepareStep    string `json:"prepare_step"`
	ScheduleID     string `json:"schedule_id,omitempty"`
	SubscriptionID string `json:"subscription_id,omitempty"`
	// SubscriptionRetained reports that cancelling stopped the schedule but left
	// the subscription row in place: Core exposes no App-scoped way to retire a
	// caller-owned subscription, so the row stays listed and simply receives
	// nothing more for this timer.
	SubscriptionRetained bool   `json:"subscription_retained,omitempty"`
	NextFireAt           string `json:"next_fire_at,omitempty"`
	Fire                 string `json:"fire,omitempty"`
	TerminalAt           string `json:"terminal_at,omitempty"`
}

// TimerSummary is one entry returned by amg_timer_list.
type TimerSummary struct {
	ID             string          `json:"id"`
	OwnerID        string          `json:"owner_id,omitempty"`
	SessionID      string          `json:"session_id,omitempty"`
	Target         string          `json:"target"`
	Status         string          `json:"status"`
	Kind           string          `json:"kind"`
	At             string          `json:"at,omitempty"`
	In             string          `json:"in,omitempty"`
	Every          string          `json:"every,omitempty"`
	Cron           string          `json:"cron,omitempty"`
	Note           string          `json:"note,omitempty"`
	Data           json.RawMessage `json:"data,omitempty"`
	NextFireAt     string          `json:"next_fire_at,omitempty"`
	CreatedAt      string          `json:"created_at"`
	SubscriptionID string          `json:"subscription_id,omitempty"`
}

// ListResponse is the tool result for amg_timer_list.
type ListResponse struct {
	Timers []TimerSummary `json:"timers"`
}

// App is the Timer App. It binds its long-lived scope once at startup and reads
// the caller from each tool-call scope.
type App struct {
	mu        sync.Mutex
	scope     model.AppContext
	startedAt time.Time
}

// New returns an unbound Timer App. Attach binds the scope Core provides.
func New() *App { return &App{} }

func (a *App) AppID() string { return AppID }

// Attach binds the App's long-lived scope and returns the due handler. The host
// binds the handler before calling Recover so a stored occurrence is claimed
// only once the Timer is able to act on it.
func (a *App) Attach(ctx context.Context, provider model.AppScopeProvider) (model.ScheduleHandler, error) {
	if provider == nil {
		return nil, errors.New("timer app requires an App scope provider")
	}
	scope, err := provider.AppContext(AppID)
	if err != nil {
		return nil, err
	}
	a.mu.Lock()
	a.scope = scope
	a.startedAt = time.Now().UTC()
	a.mu.Unlock()
	return a.handleFire, nil
}

func (a *App) boundScope() (model.AppContext, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.scope == nil {
		return nil, errors.New("timer app is not attached to an App scope")
	}
	return a.scope, nil
}

// transact runs one read-modify-write against the timers document under the
// App's own lock and the store's revision check. A conflict re-reads and replays
// the change, because every change is computed from the snapshot it just read.
// An unknown commit outcome is confirmed by reading the document back: only the
// exact payload at the next revision proves the write landed, anything else is
// replayed rather than reported as success.
func (a *App) transact(ctx context.Context, mutate func(*document) (bool, error)) (*document, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.scope == nil {
		return nil, errors.New("timer app is not attached to an App scope")
	}
	store := a.scope.Store()
	for range 5 {
		rev, raw, err := store.Read(ctx, storeDoc)
		if err != nil {
			return nil, fmt.Errorf("read timer store: %w", err)
		}
		doc, err := decodeDocument(raw)
		if err != nil {
			return nil, err
		}
		changed, err := mutate(doc)
		if err != nil {
			return doc, err
		}
		if !changed {
			return doc, nil
		}
		doc.Seq++
		payload, err := json.Marshal(doc)
		if err != nil {
			return nil, fmt.Errorf("encode timer store: %w", err)
		}
		if len(payload) > model.MaxDocBytes {
			return nil, fmt.Errorf("%w: the timer state would exceed %d bytes", ErrStoreFull, model.MaxDocBytes)
		}
		_, err = store.Commit(ctx, storeDoc, rev, payload)
		if err == nil {
			return doc, nil
		}
		if errors.Is(err, model.ErrDocUnknown) {
			confirmed, readErr := a.commitLanded(ctx, store, rev, payload)
			if readErr != nil {
				return nil, readErr
			}
			if confirmed {
				return doc, nil
			}
			continue
		}
		if errors.Is(err, model.ErrDocConflict) {
			continue
		}
		return nil, fmt.Errorf("commit timer store: %w", err)
	}
	return nil, fmt.Errorf("%w: the timer state kept changing under it", model.ErrDocConflict)
}

// commitLanded reports whether the payload is exactly what the store holds at
// the revision after expected. Anything else means the write is not ours to
// claim, and the caller replays the change from a fresh read.
func (a *App) commitLanded(ctx context.Context, store model.DocumentStore, expected model.DocRevision, payload []byte) (bool, error) {
	rev, raw, err := store.Read(ctx, storeDoc)
	if err != nil {
		return false, fmt.Errorf("confirm timer store commit: %w", err)
	}
	return rev == expected+1 && string(raw) == string(payload), nil
}

func decodeDocument(raw json.RawMessage) (*document, error) {
	if len(raw) == 0 {
		return newDocument(), nil
	}
	var doc document
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("%w: timer store: %v", model.ErrDocCorrupt, err)
	}
	if doc.Format != storeFormat {
		return nil, fmt.Errorf("%w: unknown timer store format %q", model.ErrDocCorrupt, doc.Format)
	}
	if doc.Timers == nil {
		doc.Timers = map[string]*Record{}
	}
	if doc.Ops == nil {
		doc.Ops = map[string]*OpRecord{}
	}
	return &doc, nil
}

// pruneTerminal drops old finished timers and their operation records, oldest
// first, only when a limit is reached. Armed, preparing and pending state is
// never dropped: a full store fails the new call instead.
func pruneTerminal(doc *document, now time.Time, needTimers bool, needOps bool) {
	if needTimers {
		type aged struct {
			id string
			at time.Time
		}
		var candidates []aged
		for id, record := range doc.Timers {
			if record.Status != StatusFired && record.Status != StatusCancelled {
				continue
			}
			if record.Fire.State == firePending {
				continue
			}
			if record.TerminalAt.IsZero() || now.Sub(record.TerminalAt) < terminalTimerRetention {
				continue
			}
			candidates = append(candidates, aged{id, record.TerminalAt})
		}
		sort.Slice(candidates, func(i, j int) bool { return candidates[i].at.Before(candidates[j].at) })
		for _, candidate := range candidates {
			if len(doc.Timers) < maxTimers {
				break
			}
			delete(doc.Timers, candidate.id)
			delete(doc.Ops, opKeyOf(doc.Ops, candidate.id))
		}
	}
	if needOps {
		type aged struct {
			key string
			at  time.Time
		}
		var candidates []aged
		for key, op := range doc.Ops {
			record := doc.Timers[op.TimerID]
			if record != nil && record.Status != StatusFired && record.Status != StatusCancelled {
				continue
			}
			if now.Sub(op.At) < terminalOpRetention {
				continue
			}
			candidates = append(candidates, aged{key, op.At})
		}
		sort.Slice(candidates, func(i, j int) bool { return candidates[i].at.Before(candidates[j].at) })
		for _, candidate := range candidates {
			if len(doc.Ops) < maxOps {
				break
			}
			delete(doc.Ops, candidate.key)
		}
	}
}

func opKeyOf(ops map[string]*OpRecord, timerID string) string {
	for key, op := range ops {
		if op.TimerID == timerID {
			return key
		}
	}
	return ""
}

// checkCapacity refuses a new timer or operation that would exceed a hard bound
// after pruning. It never drops active state to make room.
func checkCapacity(doc *document, now time.Time, addingTimer, addingOp bool) error {
	pruneTerminal(doc, now, addingTimer && len(doc.Timers) >= maxTimers, addingOp && len(doc.Ops) >= maxOps)
	if addingTimer && len(doc.Timers) >= maxTimers {
		return fmt.Errorf("%w: %d timers are already stored", ErrStoreFull, len(doc.Timers))
	}
	if addingOp && len(doc.Ops) >= maxOps {
		return fmt.Errorf("%w: %d operations are already stored", ErrStoreFull, len(doc.Ops))
	}
	return nil
}

func findTimer(doc *document, id string) *Record {
	if id == "" {
		return nil
	}
	return doc.Timers[id]
}

func findTimerBySchedule(doc *document, scheduleID string) *Record {
	if scheduleID == "" {
		return nil
	}
	for _, record := range doc.Timers {
		if record.Prepare.ScheduleID == scheduleID {
			return record
		}
	}
	return nil
}

// newTimerID returns a random stable identifier. The store has no list
// operation, so the id is never derived from a counter that a lost document
// could repeat.
func newTimerID() (string, error) {
	var raw [8]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("generate timer id: %w", err)
	}
	return "tmr_" + hex.EncodeToString(raw[:]), nil
}

func responseFor(record *Record) Response {
	out := Response{
		TimerID:        record.ID,
		Status:         record.Status,
		Kind:           string(record.Kind),
		Mode:           record.Mode,
		PrepareStep:    record.Prepare.Step,
		ScheduleID:     record.Prepare.ScheduleID,
		SubscriptionID: record.Prepare.SubscriptionID,
		Fire:           record.Fire.State,
	}
	if record.Status == StatusArmed && !record.DueAt.IsZero() {
		out.NextFireAt = record.DueAt.UTC().Format(time.RFC3339)
	}
	if !record.TerminalAt.IsZero() {
		out.TerminalAt = record.TerminalAt.UTC().Format(time.RFC3339)
	}
	return out
}

func summaryFor(record *Record) TimerSummary {
	target := "session"
	if record.Mode == modeAgent {
		target = "agent"
	}
	summary := TimerSummary{
		ID:             record.ID,
		OwnerID:        record.Caller.OwnerID,
		SessionID:      record.Caller.SessionID,
		Target:         target,
		Status:         record.Status,
		Kind:           string(record.Kind),
		Note:           record.Note,
		Data:           record.Data,
		CreatedAt:      record.CreatedAt.UTC().Format(time.RFC3339),
		SubscriptionID: record.Prepare.SubscriptionID,
	}
	switch {
	case !record.Spec.At.IsZero():
		summary.Kind = "at"
		summary.At = record.Spec.At.UTC().Format(time.RFC3339)
	case record.Spec.In > 0:
		summary.Kind = "in"
		summary.In = formatCompactDuration(record.Spec.In)
	case record.Spec.Every > 0:
		summary.Kind = "every"
		summary.Every = formatCompactDuration(record.Spec.Every)
	case record.Spec.Cron != "":
		summary.Kind = "cron"
		summary.Cron = record.Spec.Cron
	}
	if record.Status == StatusArmed && !record.DueAt.IsZero() {
		summary.NextFireAt = record.DueAt.UTC().Format(time.RFC3339)
	}
	return summary
}

// formatCompactDuration formats a duration without redundant trailing zero
// units (e.g. "15m0s" -> "15m", "1h0m0s" -> "1h") so round-tripped schedule
// strings match canonical human-authored durations.
func formatCompactDuration(d time.Duration) string {
	s := d.String()
	if strings.HasSuffix(s, "m0s") {
		s = strings.TrimSuffix(s, "0s")
	}
	if strings.HasSuffix(s, "h0m") {
		s = strings.TrimSuffix(s, "0m")
	}
	return s
}
