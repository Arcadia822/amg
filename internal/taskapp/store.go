package taskapp

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

// AppID is the Task App's own identity. It owns its event catalog, its three
// tools (amg_task_create, amg_task_update, amg_task_message) and one aggregate
// document; nothing else writes them.
const AppID = "task"

// DocName is the single aggregate document. One known root holds every task,
// pending effect and operation record, so a restart enumerates unfinished work
// without a second index or a List API, and every domain change is one CAS
// Commit instead of a cross-document window.
const DocName = model.DocName("tasks")

// storeFormat versions the payload. The App owns its domain schema; Core owns
// the persistence envelope, so this string only ever guards Task's own bytes.
const storeFormat = "amg.task.store.v2"

// storeFormatV1 is the pre-FAC-52 aggregate. It is accepted only so the startup
// migration can upgrade it in place; a migrated store is written as v2.
const storeFormatV1 = "amg.task.store.v1"

// Task lifecycle states. TaskRecord.Status is the single business truth;
// progress is an event, not a state.
const (
	StatusPreparing = "preparing"
	StatusAssigned  = "assigned"
	StatusAccepted  = "accepted"
	StatusCompleted = "completed"
	StatusFailed    = "failed"
	StatusCancelled = "cancelled"
	StatusExpired   = "expired"
	StatusOrphaned  = "orphaned"
)

// Preparation steps are internal progress inside preparing. They never become
// an external event: the caller observes them through the tool result and the
// task's own record, and no user subscription is awakened for them.
const (
	StepReceiptSubscribed  = "receipt_subbed"
	StepDeadlineRegistered = "deadline_registered"
	StepDispatched         = "dispatched"
)

// Event types belong to the Task App. task.prepare deliberately does not exist:
// preparing is internal state, not a business fact.
const (
	EventAssigned  = "task.assigned"
	EventAccepted  = "task.accepted"
	EventProgress  = "task.progress"
	EventCompleted = "task.completed"
	EventFailed    = "task.failed"
	EventCancelled = "task.cancelled"
	EventExpired   = "task.expired"
	EventOrphaned  = "task.orphaned"
)

// Effect lifecycle. A pending effect is not "sent": only Core's admission fact
// or a successful publish moves it to confirmed.
const (
	EffectPending   = "pending"
	EffectConfirmed = "confirmed"
	EffectFailed    = "failed"
	EffectUnknown   = "unknown"
)

// Receiver address forms. The address string is what a receiver pins in its
// subscription filter (data.assignee) and what the event carries unchanged.
const (
	TargetSession = "session"
	TargetAgent   = "agent"
)

// Hard limits. A full store refuses new work explicitly instead of silently
// dropping active, pending or unknown bytes to make room.
const (
	MaxTasks              = 512
	MaxEffectsPerTask     = 32
	terminalEffectReserve = 1
	MaxOps                = 1024
	MaxInstruction        = 64 * 1024
	MaxData               = 256 * 1024
	MaxResultSummary      = 8 * 1024
	maxTitleRunes         = 120
	maxSummaryBodySize    = 400
)

// CallerFacts is the transport-registered identity a task was created by. A
// model parameter never supplies any of it.
type CallerFacts struct {
	SessionID string `json:"session_id"`
	OwnerID   string `json:"owner_id,omitempty"`
	ReplyTo   string `json:"reply_to"`
}

// Assignee is the typed dispatch target a task was created for.
type Assignee struct {
	Kind string `json:"kind"`
	ID   string `json:"id"`
}

// Address renders the receiver address the event carries and filters match.
func (a Assignee) Address() string {
	if a.Kind == "" || a.ID == "" {
		return ""
	}
	return a.Kind + ":" + a.ID
}

// Target converts the assignee into the ctx query shape.
func (a Assignee) Target() model.ReceiverTarget {
	return model.ReceiverTarget{Kind: a.Kind, ID: a.ID}
}

// PrepareState records each independent preparation step's real result and the
// scoped cleanup handle for every resource it created.
type PrepareState struct {
	Step                string           `json:"step,omitempty"`
	ReceiptSubID        string           `json:"receipt_sub_id,omitempty"`
	ReceiptCleanupRef   model.CleanupRef `json:"receipt_cleanup_ref,omitempty"`
	DeadlineOperationID string           `json:"deadline_operation_id,omitempty"`
	ScheduleID          string           `json:"schedule_id,omitempty"`
	ScheduleCleanupRef  model.CleanupRef `json:"schedule_cleanup_ref,omitempty"`
	DeadlineFired       bool             `json:"deadline_fired,omitempty"`
	Cause               string           `json:"cause,omitempty"`
}

// DeliveryFacts is what Core actually recorded for the dispatch, never what the
// caller hoped for.
type DeliveryFacts struct {
	EventID            string     `json:"event_id,omitempty"`
	DedupKey           string     `json:"dedup_key,omitempty"`
	TriggerID          string     `json:"trigger_id,omitempty"`
	ExecutionSessionID string     `json:"execution_session_id,omitempty"`
	StartedAt          *time.Time `json:"started_at,omitempty"`
}

// AcceptState is the explicit acceptance binding.
type AcceptState struct {
	SessionID string    `json:"session_id"`
	At        time.Time `json:"at"`
}

// ProgressState is the latest progress fact; progress never changes status.
type ProgressState struct {
	At   time.Time `json:"at"`
	Note string    `json:"note,omitempty"`
}

// ResultState keeps the inline summary and artifact references only; the
// original event body stays Core's single copy, read through amg_open.
type ResultState struct {
	Summary string   `json:"summary,omitempty"`
	Refs    []string `json:"refs,omitempty"`
}

// ErrorState is the terminal failure reason.
type ErrorState struct {
	Code    string `json:"code,omitempty"`
	Message string `json:"message,omitempty"`
}

// Effect is one pending or confirmed domain event. The envelope is the complete
// event committed together with the transition, so a retry re-publishes the same
// id, dedup key and occurrence time and Core's persistent index keeps one event.
type Effect struct {
	EffectID      string          `json:"effect_id"`
	Type          string          `json:"type"`
	TransitionRev uint64          `json:"transition_rev"`
	Envelope      json.RawMessage `json:"envelope,omitempty"`
	OccurredAt    time.Time       `json:"occurred_at"`
	State         string          `json:"state"`
	LastError     string          `json:"last_error,omitempty"`
}

// OpRecord is one tool operation's identity scope and committed result.
type OpRecord struct {
	Tool        string          `json:"tool"`
	SessionID   string          `json:"session_id"`
	OwnerID     string          `json:"owner_id,omitempty"`
	OperationID string          `json:"operation_id"`
	ReqHash     string          `json:"req_hash"`
	TaskID      string          `json:"task_id"`
	Result      json.RawMessage `json:"result,omitempty"`
	At          time.Time       `json:"at"`
}

// TaskRecord is one task's complete domain record.
type TaskRecord struct {
	ID     string `json:"id"`
	Key    string `json:"key,omitempty"`
	Rev    uint64 `json:"rev"`
	Status string `json:"status"`
	// Receiver pins the one new-session rule this Task dispatches to, and
	// ParticipantGrantID is the immutable participant grant minted on acceptance.
	Receiver               model.ReceiverRoute `json:"receiver,omitempty"`
	ParticipantGrantID     string              `json:"participant_grant_id,omitempty"`
	ParticipantGrantClosed bool                `json:"participant_grant_closed,omitempty"`
	// LegacyFanout marks a v1 Task whose admitted dispatch cannot be proven to
	// have reached exactly one execution receiver. Task messages are denied; the
	// stored effect is never republished.
	LegacyFanout bool            `json:"legacy_fanout,omitempty"`
	CreatedAt    time.Time       `json:"created_at"`
	UpdatedAt    time.Time       `json:"updated_at"`
	Caller       CallerFacts     `json:"caller"`
	Assignee     Assignee        `json:"assignee"`
	Title        string          `json:"title,omitempty"`
	Instruction  string          `json:"instruction"`
	Data         json.RawMessage `json:"data,omitempty"`
	DeadlineAt   *time.Time      `json:"deadline_at,omitempty"`
	Prepare      PrepareState    `json:"prepare"`
	Delivery     DeliveryFacts   `json:"delivery"`
	Accept       *AcceptState    `json:"accept,omitempty"`
	Progress     *ProgressState  `json:"progress,omitempty"`
	Result       *ResultState    `json:"result,omitempty"`
	Error        *ErrorState     `json:"error,omitempty"`
	Effects      []*Effect       `json:"effects,omitempty"`
	TerminalAt   *time.Time      `json:"terminal_at,omitempty"`
}

// store is the whole aggregate document.
type store struct {
	Format string                 `json:"format"`
	Seq    uint64                 `json:"seq"`
	Tasks  map[string]*TaskRecord `json:"tasks"`
	Ops    map[string]*OpRecord   `json:"ops"`
}

func newStore() *store {
	return &store{Format: storeFormat, Tasks: map[string]*TaskRecord{}, Ops: map[string]*OpRecord{}}
}

// decodeStore reads the aggregate payload. A missing document is the empty
// store; unreadable or foreign bytes fail closed — the App never initializes an
// empty store over state it could not parse.
func decodeStore(raw json.RawMessage) (*store, error) {
	if len(raw) == 0 {
		return newStore(), nil
	}
	var s store
	if err := json.Unmarshal(raw, &s); err != nil {
		return nil, fmt.Errorf("task store payload is unreadable: %w", err)
	}
	if s.Format != storeFormat && s.Format != storeFormatV1 {
		return nil, fmt.Errorf("task store payload has unknown format %q", s.Format)
	}
	if s.Tasks == nil {
		s.Tasks = map[string]*TaskRecord{}
	}
	if s.Ops == nil {
		s.Ops = map[string]*OpRecord{}
	}
	return &s, nil
}

func encodeStore(s *store) (json.RawMessage, error) {
	raw, err := json.Marshal(s)
	if err != nil {
		return nil, fmt.Errorf("failed to encode the task store: %w", err)
	}
	return raw, nil
}

// isTerminal reports whether the status is one of the five terminal states.
// The first terminal commit wins; later attempts read the winner and conflict.
func isTerminal(status string) bool {
	switch status {
	case StatusCompleted, StatusFailed, StatusCancelled, StatusExpired, StatusOrphaned:
		return true
	default:
		return false
	}
}

// dispatchEffect returns the task.assigned effect, the one effect whose
// admission and launch facts bind acceptance and acceptance-time session facts.
func (t *TaskRecord) dispatchEffect() *Effect {
	for _, eff := range t.Effects {
		if eff.Type == EventAssigned {
			return eff
		}
	}
	return nil
}

// effectByID returns one effect.
func (t *TaskRecord) effectByID(id string) *Effect {
	for _, eff := range t.Effects {
		if eff.EffectID == id {
			return eff
		}
	}
	return nil
}

// activeSessionID reports the authoritative execution session this task is
// bound to, when one is known: the explicit acceptor first, then the recorded
// launch.
func (t *TaskRecord) activeSessionID() string {
	if t.Accept != nil && t.Accept.SessionID != "" {
		return t.Accept.SessionID
	}
	return t.Delivery.ExecutionSessionID
}

// effectID is the stable identity of the event one transition produces. The
// transition revision makes it unique within the task, and every retry reuses
// it as the dedup key.
func effectID(t *TaskRecord, eventType string) string {
	return eventType + "." + t.ID + "." + strconv.FormatUint(t.Rev, 10)
}

// isTerminalEvent reports whether the event type is one of the five terminal
// task transition events.
func isTerminalEvent(eventType string) bool {
	switch eventType {
	case EventCompleted, EventFailed, EventCancelled, EventExpired, EventOrphaned:
		return true
	default:
		return false
	}
}

// registerEffect appends one pending effect for a transition that has already
// advanced the task revision. Non-terminal effects are capped below
// MaxEffectsPerTask so terminal transitions always have reserved capacity; for
// legacy tasks already at the cap, a terminal transition compacts the oldest
// confirmed progress effect without dropping unverified history or dispatch.
func registerEffect(t *TaskRecord, id, eventType string, occurredAt time.Time, envelope json.RawMessage) error {
	if !isTerminalEvent(eventType) {
		limit := MaxEffectsPerTask - terminalEffectReserve
		if len(t.Effects) >= limit {
			return errf(CodeStoreFull, "task %s already holds %d effects (non-terminal limit %d reserves %d slot for terminal transition)", t.ID, len(t.Effects), limit, terminalEffectReserve)
		}
	} else {
		for len(t.Effects) >= MaxEffectsPerTask {
			idx := -1
			for i, eff := range t.Effects {
				if eff.Type == EventProgress && eff.State == EffectConfirmed {
					idx = i
					break
				}
			}
			if idx < 0 {
				return errf(CodeStoreFull, "task %s already holds %d effects with no confirmed progress effect to compact", t.ID, MaxEffectsPerTask)
			}
			copy(t.Effects[idx:], t.Effects[idx+1:])
			t.Effects[len(t.Effects)-1] = nil
			t.Effects = t.Effects[:len(t.Effects)-1]
		}
	}
	t.Effects = append(t.Effects, &Effect{
		EffectID:      id,
		Type:          eventType,
		TransitionRev: t.Rev,
		Envelope:      envelope,
		OccurredAt:    occurredAt,
		State:         EffectPending,
	})
	return nil
}

// Unwrap maps conflict and ambiguity codes onto the shared model sentinels so
// outer layers can classify HTTP status codes uniformly.
func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}
	switch e.Code {
	case CodeTaskConflict:
		return model.ErrConflict
	case CodeAmbiguousReceiver:
		return model.ErrAmbiguous
	case CodeTaskNotFound:
		return nil
	default:
		return nil
	}
}

// DiagnosticsSnapshot is the read-only task health view exposed to outer
// diagnostic endpoints without leaking internal store structures.
type DiagnosticsSnapshot struct {
	Active         int `json:"active"`
	Preparing      int `json:"preparing"`
	Orphaned24h    int `json:"orphaned_24h"`
	PendingEffects int `json:"pending_effects"`
	UnknownEffects int `json:"unknown_effects"`
}

// LookupTask returns a cloned read-only TaskRecord matching taskID, or
// (nil, false, nil) when no task with that ID exists.
func (a *App) LookupTask(ctx context.Context, taskID string) (*TaskRecord, bool, error) {
	if a == nil || a.bg == nil || taskID == "" {
		return nil, false, nil
	}
	s, err := a.read(ctx, a.bg)
	if err != nil {
		return nil, false, err
	}
	t := s.Tasks[taskID]
	if t == nil {
		return nil, false, nil
	}
	raw, err := json.Marshal(t)
	if err != nil {
		return nil, false, err
	}
	var cloned TaskRecord
	if err := json.Unmarshal(raw, &cloned); err != nil {
		return nil, false, err
	}
	return &cloned, true, nil
}

// DiagnosticsCounts returns read-only counts of active, preparing, recently
// orphaned tasks, and pending/unknown effects.
func (a *App) DiagnosticsCounts(ctx context.Context) (DiagnosticsSnapshot, error) {
	var snap DiagnosticsSnapshot
	if a == nil || a.bg == nil {
		return snap, nil
	}
	s, err := a.read(ctx, a.bg)
	if err != nil {
		return snap, err
	}
	cutoff := a.now().Add(-24 * time.Hour)
	for _, t := range s.Tasks {
		if t == nil {
			continue
		}
		switch t.Status {
		case StatusPreparing:
			snap.Preparing++
			snap.Active++
		case StatusAssigned, StatusAccepted:
			snap.Active++
		case StatusOrphaned:
			if (t.TerminalAt != nil && !t.TerminalAt.Before(cutoff)) || !t.UpdatedAt.Before(cutoff) {
				snap.Orphaned24h++
			}
		}
		for _, eff := range t.Effects {
			if eff == nil {
				continue
			}
			switch eff.State {
			case EffectPending:
				snap.PendingEffects++
			case EffectUnknown:
				snap.UnknownEffects++
			}
		}
	}
	return snap, nil
}
