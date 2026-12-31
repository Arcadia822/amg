package taskapp

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/arcadia/amg/internal/canonicaljson"
	"github.com/arcadia/amg/pkg/model"
)

// Error codes the Task tools answer with. They are business consistency codes,
// not an account authentication layer: the caller identity is always Core's.
const (
	CodeTargetNotSubscribed = "target_not_subscribed"
	CodeTaskConflict        = "task_conflict"
	CodeInvalidActor        = "invalid_task_actor"
	CodeAmbiguousReceiver   = "ambiguous_receiver"
	CodeStoreFull           = "task_store_full"
	CodeInvalidArgument     = "invalid_argument"
	CodeTaskNotFound        = "task_not_found"
	CodeUnavailable         = "task_delivery_unavailable"
	CodeNotAccepted         = "task_not_accepted"
)

// Error is a typed Task tool failure.
type Error struct {
	Code    string
	Message string
}

func (e *Error) Error() string {
	return e.Code + ": " + e.Message
}

func errf(code, format string, args ...any) *Error {
	return &Error{Code: code, Message: fmt.Sprintf(format, args...)}
}

// codeOf reports the typed code of a Task failure, or "" for a plain error.
func codeOf(err error) string {
	var typed *Error
	if errors.As(err, &typed) {
		return typed.Code
	}
	return ""
}

// Options tunes the domain's limits and retention windows. The defaults are the
// contract's, not user configuration: callers only override them in tests.
type Options struct {
	Now func() time.Time
	// RepublishHorizon bounds how long an unverified publish is retried. Core's
	// persistent dedup index covers its retention window; past the horizon the
	// effect stays visible as unknown instead of risking a second event.
	RepublishHorizon time.Duration
	// SweepInterval is the low-frequency deadline/orphan/sweep cadence.
	SweepInterval time.Duration
	// TaskRetention, OpRetention and EnvelopeRetention bound compaction.
	TaskRetention     time.Duration
	OpRetention       time.Duration
	EnvelopeRetention time.Duration
}

// DefaultOptions returns the shipped limits and retention windows.
func DefaultOptions() Options {
	return Options{
		Now:               func() time.Time { return time.Now().UTC() },
		RepublishHorizon:  7 * 24 * time.Hour,
		SweepInterval:     time.Minute,
		TaskRetention:     14 * 24 * time.Hour,
		OpRetention:       7 * 24 * time.Hour,
		EnvelopeRetention: 7 * 24 * time.Hour,
	}
}

// App is the Task domain: its records, state machine, preparation recovery,
// effect publication and the three tool handlers (amg_task_create,
// amg_task_update, amg_task_message). It talks to Core only through the App
// contexts Core binds, so it never sees SQL, a path or a caller it did not
// receive.
type App struct {
	bg   model.AppContext
	opts Options
	// gates serializes each Task's message admission against its terminal
	// updates. The map itself is guarded; a per-Task mutex is never evicted while
	// an operation holds it.
	gatesMu sync.Mutex
	gates   map[string]*taskGate
}

// taskGate is one Task's operation serialization point.
type taskGate struct {
	mu   sync.Mutex
	refs int
}

// withTaskGate runs fn while holding the named Task's gate. The entry is
// reference-counted so a long-lived Task accumulates no map entry after its
// last operation.
func (a *App) withTaskGate(taskID string, fn func() error) error {
	a.gatesMu.Lock()
	if a.gates == nil {
		a.gates = map[string]*taskGate{}
	}
	gate := a.gates[taskID]
	if gate == nil {
		gate = &taskGate{}
		a.gates[taskID] = gate
	}
	gate.refs++
	a.gatesMu.Unlock()
	defer func() {
		a.gatesMu.Lock()
		gate.refs--
		if gate.refs == 0 {
			delete(a.gates, taskID)
		}
		a.gatesMu.Unlock()
	}()
	gate.mu.Lock()
	defer gate.mu.Unlock()
	return fn()
}

// taskContext asserts the Task-App-scoped Core capability. A host that binds
// only the ordinary AppContext cannot dispatch targeted Task events.
func taskContext(scope model.AppContext) (model.TaskAppContext, error) {
	ctx, ok := scope.(model.TaskAppContext)
	if !ok || ctx == nil {
		return nil, errf(CodeUnavailable, "the host provides no targeted Task delivery")
	}
	return ctx, nil
}

// New binds the Task domain to the App's long-lived context. Background work
// (deadline sweeps, session-fact reconciliation, effect publication) runs under
// that context and therefore holds no caller authority.
func New(bg model.AppContext, opts Options) *App {
	base := DefaultOptions()
	if opts.Now != nil {
		base.Now = opts.Now
	}
	if opts.RepublishHorizon > 0 {
		base.RepublishHorizon = opts.RepublishHorizon
	}
	if opts.SweepInterval > 0 {
		base.SweepInterval = opts.SweepInterval
	}
	if opts.TaskRetention > 0 {
		base.TaskRetention = opts.TaskRetention
	}
	if opts.OpRetention > 0 {
		base.OpRetention = opts.OpRetention
	}
	if opts.EnvelopeRetention > 0 {
		base.EnvelopeRetention = opts.EnvelopeRetention
	}
	return &App{bg: bg, opts: base}
}

func (a *App) now() time.Time { return a.opts.Now() }

// AppID is this App's own identity; a host never supplies it.
func (a *App) AppID() string { return AppID }

// Attach binds the domain's due-fire handler. When no background scope was
// supplied at construction, the host's provider resolves it, so the host wires
// every App the same way without naming an App id or holding a scope of its
// own.
func (a *App) Attach(ctx context.Context, scopes model.AppScopeProvider) (model.ScheduleHandler, error) {
	if a.bg == nil {
		if scopes == nil {
			return nil, errf(CodeInvalidArgument, "a background scope provider is required to attach the task app")
		}
		bg, err := scopes.AppContext(AppID)
		if err != nil {
			return nil, err
		}
		a.bg = bg
	}
	return a.HandleDeadlineFire, nil
}

// Recover is the startup reconciliation pass: missed deadlines, explicitly
// ended execution sessions, unverified effects and compaction.
func (a *App) Recover(ctx context.Context) error {
	scope := a.bg
	if scope == nil {
		return errf(CodeUnavailable, "the task app is not attached to a background scope")
	}
	if err := a.migrateStore(ctx, scope); err != nil {
		return err
	}
	// A crash between the acceptance commit and the grant mint leaves an accepted
	// Task with no message route. Every accepted Task is reconciled here, whatever
	// the store format, before any tool or dispatch is served.
	if err := a.reconcileGrants(ctx, scope); err != nil {
		return err
	}
	// A Task's retained history is private. A Task whose Events predate the
	// targeted surface gets the audience its own record and Core's delivery facts
	// prove; an unprovable participant leaves the history unreadable.
	if err := a.grantLegacyAudiences(ctx, scope); err != nil {
		return err
	}
	if err := a.reconcileTargetedAssignments(ctx, scope); err != nil {
		return err
	}
	return a.Sweep(ctx)
}

// BackgroundApp is the host-facing lifecycle this domain implements.
var _ model.BackgroundApp = (*App)(nil)

// maxCommitAttempts bounds the read-modify-write retry loop. A CAS conflict is
// a normal concurrent outcome: the domain re-reads, re-applies against the
// fresh state and commits again, so no update is ever lost or blindly replayed.
const maxCommitAttempts = 8

// mutate applies one pure domain change to the aggregate document under CAS.
// apply must be idempotent against fresh state and must not perform I/O: all
// external steps happen outside the commit.
func (a *App) mutate(ctx context.Context, scope model.AppContext, apply func(*store) (bool, error)) error {
	docStore := scope.Store()
	for range maxCommitAttempts {
		rev, raw, err := docStore.Read(ctx, DocName)
		if err != nil {
			return err
		}
		s, err := decodeStore(raw)
		if err != nil {
			return err
		}
		changed, err := apply(s)
		if err != nil {
			return err
		}
		if !changed {
			return nil
		}
		s.Seq++
		enc, err := encodeStore(s)
		if err != nil {
			return err
		}
		if len(enc) > model.MaxDocBytes {
			return errf(CodeStoreFull, "the task store would grow past %d bytes; no active, pending or unverified state is dropped to make room", model.MaxDocBytes)
		}
		if _, err := docStore.Commit(ctx, DocName, rev, enc); err != nil {
			if errors.Is(err, model.ErrDocConflict) {
				continue
			}
			return err
		}
		return nil
	}
	return errf(CodeTaskConflict, "the task store kept conflicting while committing")
}

// read loads the aggregate for queries that do not commit.
func (a *App) read(ctx context.Context, scope model.AppContext) (*store, error) {
	_, raw, err := scope.Store().Read(ctx, DocName)
	if err != nil {
		return nil, err
	}
	return decodeStore(raw)
}

func newID(prefix string) string {
	buf := make([]byte, 12)
	if _, err := rand.Read(buf); err != nil {
		// A failing CSPRNG is not a state the domain can paper over.
		panic(fmt.Sprintf("task id generation failed: %v", err))
	}
	return prefix + hex.EncodeToString(buf)
}

// operationKey is the idempotency scope of one tool operation: the tool name and
// the real transport identity (session plus operation id). A request without a
// transport operation id has no key and therefore no retry-dedup claim.
func operationKey(tool string, caller model.CallerRef) string {
	opID := strings.TrimSpace(caller.OperationID)
	if opID == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(tool + "\x00" + strings.TrimSpace(caller.SessionID) + "\x00" + opID))
	return hex.EncodeToString(sum[:])
}

// requestHash returns the versioned recursive canonical hash ("c1:<sha256hex>")
// of one tool request so an identical retry is recognized regardless of object
// key order or whitespace, and a changed payload under one identity conflicts.
func requestHash(args json.RawMessage) string {
	if hash, err := canonicaljson.Hash(args); err == nil {
		return hash
	}
	return canonicaljson.Prefix + legacyRequestHash(args)
}

// legacyRequestHash preserves the pre-c1 hash calculation (json.Compact only)
// so in-flight retries against unprefixed OpRecord.ReqHash entries never
// falsely conflict across upgrade.
func legacyRequestHash(args json.RawMessage) string {
	var compact bytes.Buffer
	if len(args) == 0 {
		args = json.RawMessage(`{}`)
	}
	if err := json.Compact(&compact, args); err != nil {
		compact.Reset()
		compact.Write(args)
	}
	sum := sha256.Sum256(compact.Bytes())
	return hex.EncodeToString(sum[:])
}

// matchRequestHash checks a stored OpRecord.ReqHash against the incoming
// request using canonical comparison for c1:-prefixed hashes and legacy
// comparison for unprefixed hashes.
func matchRequestHash(stored string, args json.RawMessage, currentHash string) bool {
	if canonicaljson.IsCanonical(stored) {
		return stored == currentHash
	}
	return stored == legacyRequestHash(args)
}

// parseDeadline accepts only an absolute RFC3339 timestamp; relative forms stay
// the caller's arithmetic.
func parseDeadline(raw string) (*time.Time, error) {
	text := strings.TrimSpace(raw)
	if text == "" {
		return nil, nil
	}
	at, err := time.Parse(time.RFC3339, text)
	if err != nil {
		return nil, errf(CodeInvalidArgument, "deadline %q must be an RFC3339 timestamp", raw)
	}
	utc := at.UTC()
	return &utc, nil
}

// truncateRunes bounds stored summaries without splitting a rune.
func truncateRunes(text string, limit int) string {
	if utf8.RuneCountInString(text) <= limit {
		return text
	}
	runes := []rune(text)
	return string(runes[:limit])
}

// eventEnvelope builds the complete, durable event for one effect: identity,
// dedup key and occurrence time are minted once and re-published unchanged, so
// a retry can never become a second event.
func (a *App) eventEnvelope(t *TaskRecord, eventType, effectID string, occurredAt time.Time, summary model.Summary, data any) (json.RawMessage, error) {
	rawData, err := json.Marshal(data)
	if err != nil {
		return nil, fmt.Errorf("failed to encode %s payload: %w", eventType, err)
	}
	envelope := model.Event{
		ID:            "evt_" + newID(""),
		AppID:         AppID,
		Type:          eventType,
		DedupKey:      effectID,
		OccurredAt:    occurredAt,
		CorrelationID: t.ID,
		Summary:       summary,
		Data:          rawData,
		Source:        model.Source{Platform: AppID},
	}
	raw, err := json.Marshal(envelope)
	if err != nil {
		return nil, fmt.Errorf("failed to encode %s envelope: %w", eventType, err)
	}
	return raw, nil
}

// effectSummary builds the readable summary of one transition event.
func effectSummary(t *TaskRecord, eventType string, note string) model.Summary {
	title := strings.TrimSpace(t.Title)
	if title == "" {
		title = truncateRunes(strings.TrimSpace(t.Instruction), maxTitleRunes)
	}
	if title == "" {
		title = "Task"
	}
	body := note
	if body == "" {
		switch eventType {
		case EventAssigned:
			body = t.Instruction
		default:
			body = t.Assignee.Address()
		}
	}
	return model.Summary{Title: truncateRunes(title, maxTitleRunes), Body: truncateRunes(body, maxSummaryBodySize)}
}
