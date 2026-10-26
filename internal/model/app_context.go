package model

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

// AppContext is the long-lived, identity-bound surface Core exposes to one App.
// The App publishes only its own events, reads only its own named documents and
// schedules only its own work. It carries no caller, so it can never create a
// subscription on someone's behalf or launch a session: a background
// connection, webhook forwarder or worker holds this scope.
type AppContext interface {
	SchedulerContext
	AppID() string
	Publish(context.Context, Event) (Event, error)
	Store() DocumentStore
}

// CallerRef is the real transport identity of one tool call: the registered
// Session that presented the request, the stable owner that Session resolves to,
// and the operation identity when the transport carried one. A tool argument
// never supplies any of these.
type CallerRef struct {
	SessionID   string
	OwnerID     string
	OperationID string
}

// ToolCallScope is the short-lived scope of one App tool call. It adds the real
// caller Core resolved and the authority to create a subscription owned by that
// caller. Release retires the scope and cancels the call context; after the tool
// returns, or the call context is canceled, every method refuses to work.
type ToolCallScope interface {
	AppContext
	Caller() CallerRef
	Subscribe(context.Context, SubscriptionRequest) (Subscription, error)
	Release()
}

// AppToolCall is one dispatch of an App-provided tool. Name and App are resolved by
// the catalog and Core binds Scope; nothing here is taken from tool arguments.
type AppToolCall struct {
	Name  string
	App   string
	Scope ToolCallScope
}

// AppScopeProvider binds an App's long-lived scope and the short-lived scope of
// one tool call. Core is the only implementation: a host asks it for a scope
// instead of constructing authority from plugin input.
type AppScopeProvider interface {
	AppContext(appID string) (AppContext, error)
	ToolCall(ctx context.Context, appID string) (ToolCallScope, error)
}

// Scheduler (M7). One App-facing schedule surface serves both scopes: the
// long-lived App scope registers durable work of any kind, while a tool-call
// scope may register a single at/in occurrence and never a recurring one. Core
// binds the owner identity; a request never names it, so an App cannot schedule
// work for another App.

// ScheduleKind selects how a registered schedule produces occurrences. The
// values match the stored job kinds one for one.
type ScheduleKind string

const (
	// ScheduleKindAt fires once, at ScheduleRequest.At or In after registration.
	ScheduleKindAt ScheduleKind = "at"
	// ScheduleKindInterval fires every ScheduleRequest.Every.
	ScheduleKindInterval ScheduleKind = "interval"
	// ScheduleKindCron fires on the standard cron expression in ScheduleRequest.Cron.
	ScheduleKindCron ScheduleKind = "cron"
)

// ScheduleRequest is one registration. Exactly the fields its kind names are
// meaningful: At and In are the absolute and relative forms of one kind and are
// mutually exclusive; Every belongs to interval; Cron belongs to cron. Payload
// is opaque bytes the due callback receives unchanged, and OperationID is the
// business operation identity: repeating a registration with the same operation
// id and the same submitted bytes returns the original receipt, while the same
// operation id with any difference is a conflict.
type ScheduleRequest struct {
	Kind        ScheduleKind
	At          time.Time
	In          time.Duration
	Every       time.Duration
	Cron        string
	Payload     json.RawMessage
	OperationID string
}

// CleanupRef is an opaque, App- and caller-scoped handle for limited cleanup of
// one resource an App created. It grants nothing beyond that resource, so a
// background worker can retire its own prepararation leftovers without any
// generic unsubscribe authority.
type CleanupRef string

// ScheduleReceipt is the durable registration fact: the schedule id, the next
// occurrence the scheduler will claim, and the scoped cleanup handle. A replay
// returns the receipt the scheduler currently holds, including an advanced next
// occurrence, so an App can reconcile its own deadlines against it after a
// restart.
type ScheduleReceipt struct {
	ID         string
	CleanupRef CleanupRef
	NextFireAt time.Time
}

// ScheduleFire is one due occurrence handed to the App's handler. The pair
// (ScheduleID, DueAt) identifies the occurrence, and the scheduler claims it in
// the same transaction that advances the schedule, so one occurrence invokes at
// most one handler even across a restart. The claim records only that the
// occurrence was delivered: no App result is durable until the App commits one
// itself, and a crash inside the handler loses that delivery. Payload is the
// registration payload unchanged. Late reports that the occurrence came due
// while no scheduler was running; occurrences missed across a downtime collapse
// into that one fire instead of replaying one by one.
type ScheduleFire struct {
	ScheduleID string
	DueAt      time.Time
	Late       bool
	Payload    json.RawMessage
}

// ScheduleHandler receives the App's due fires. It may run concurrently for
// different occurrences and its context is cancelled when the service stops.
type ScheduleHandler func(context.Context, ScheduleFire)

// SchedulerContext is the scheduling capability of one App scope.
type SchedulerContext interface {
	// Schedule registers one occurrence set and returns the durable receipt.
	Schedule(context.Context, ScheduleRequest) (ScheduleReceipt, error)
	// CancelSchedule stops every future occurrence of one of the App's own
	// schedules. An unknown or already-cancelled id reports ErrScheduleAbsent
	// and changes nothing; the original registration stays recoverable.
	CancelSchedule(ctx context.Context, id string) error
}

// ErrScheduleAbsent reports a schedule id the App owns neither live nor as a
// cancelled tombstone. Cancellation treats it as already stopped.
var ErrScheduleAbsent = errors.New("schedule not found")

// BackgroundApp is an in-process App that owns durable work on the long-lived
// App scope. Attach binds that scope and returns the handler for the App's due
// fires; the host binds the handler before calling Recover, so an occurrence
// that came due while nothing was running is claimed only once the App can act
// on it. Recover reconciles the App's own durable records against that scope.
type BackgroundApp interface {
	AppID() string
	Attach(ctx context.Context, provider AppScopeProvider) (ScheduleHandler, error)
	Recover(ctx context.Context) error
}

// AppEventValidator is an optional catalog capability. It validates one complete
// event envelope against the App's compiled root schema, so admission enforces
// the same constraints everywhere instead of trusting the publisher.
type AppEventValidator interface {
	ValidateEvent(appID string, event Event) error
}
