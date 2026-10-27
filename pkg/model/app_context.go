package model

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

// ErrToolCallEnded reports use of a tool call scope after it was released or
// its call context was canceled. It is the single domain sentinel for that
// fact: Core returns it and the SDK maps the wire error back to it, so an App
// compares against one public error.
var ErrToolCallEnded = errors.New("tool call scope ended")

// AppContext is the long-lived, identity-bound surface Core exposes to one App.
// The App publishes only its own events and reads only its own named documents.
// It carries no caller, so it can never create a subscription on someone's
// behalf: a background connection, webhook forwarder or worker holds this scope.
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

// ScheduleKind selects how a registered schedule produces occurrences. The
// values match Core's scheduler one for one: this is the shared vocabulary,
// not a second dialect.
type ScheduleKind string

const (
	ScheduleKindAt       ScheduleKind = "at"
	ScheduleKindInterval ScheduleKind = "interval"
	ScheduleKindCron     ScheduleKind = "cron"
)

// ScheduleRequest is one durable registration for the bound App. Exactly the
// fields the kind names are meaningful: At and In are the absolute and relative
// forms of one kind and are mutually exclusive; Every belongs to interval; Cron
// belongs to cron. Payload reaches the due callback unchanged. OperationID is
// the App's own stable business step identity (an App-internal generation, not
// a transport retry key): replaying the identical request under the same App
// owner and operation id recovers the original registration, and any byte
// difference reports a conflict instead of a second schedule.
type ScheduleRequest struct {
	Kind        ScheduleKind
	At          time.Time
	In          time.Duration
	Every       time.Duration
	Cron        string
	Payload     json.RawMessage
	OperationID string
}

// ScheduleReceipt is the durable registration fact of one schedule.
type ScheduleReceipt struct {
	ID         string
	CleanupRef CleanupRef
	NextFireAt time.Time
}

// ScheduleFire is one due occurrence handed to the App's handler. Delivery is
// at most once: the App must reconcile its own durable deadlines, because a
// callback that dies is never redelivered.
type ScheduleFire struct {
	ScheduleID string
	DueAt      time.Time
	Late       bool
	Payload    json.RawMessage
}

// CleanupRef is an opaque credential Core mints when a tool call creates a
// preparative resource. It binds the App, the caller, the stable preparation
// step and the resource id, so only the App that created the resource for that
// exact step can ever cancel it; carrying a ref never widens to arbitrary
// subscription or schedule authority.
type CleanupRef string

// ErrScheduleAbsent reports a cancellation of a schedule that is unknown or
// already cancelled. Cancelling converges on "not scheduled", so an App treats
// this as success instead of matching error strings.
var ErrScheduleAbsent = errors.New("schedule absent")

// ScheduleHandler receives one App's due fires. Delivery is at most once per
// occurrence: the claim commits before the callback runs, so the App owns the
// commit of any business result and reconciles unfinished work against its own
// durable deadlines.
type ScheduleHandler func(context.Context, ScheduleFire)

// SchedulerContext is the one shared scheduling surface every App consumes.
// Scope decides which kinds are open: a tool-call scope registers one-shot
// at/in entries only, because interval and cron outlive the call that created
// them; recurring registrations require the background App scope.
type SchedulerContext interface {
	Schedule(ctx context.Context, req ScheduleRequest) (ScheduleReceipt, error)
	CancelSchedule(ctx context.Context, id string) error
}

// BackgroundApp is one in-process App's background lifecycle as the host wires
// it: its identity, the handler attach that returns the due-fire callback, and
// the startup recovery pass. A host can therefore attach every App without
// naming any App id itself, and an App can never mistake another App's fires or
// scope for its own.
type BackgroundApp interface {
	AppID() string
	Attach(ctx context.Context, scopes AppScopeProvider) (ScheduleHandler, error)
	Recover(ctx context.Context) error
}

// AppEventValidator is an optional catalog capability. It validates one complete
// event envelope against the App's compiled root schema, so admission enforces
// the same constraints everywhere instead of trusting the publisher.
type AppEventValidator interface {
	ValidateEvent(appID string, event Event) error
}
