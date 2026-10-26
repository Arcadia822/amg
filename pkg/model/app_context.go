package model

import (
	"context"
	"errors"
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

// AppEventValidator is an optional catalog capability. It validates one complete
// event envelope against the App's compiled root schema, so admission enforces
// the same constraints everywhere instead of trusting the publisher.
type AppEventValidator interface {
	ValidateEvent(appID string, event Event) error
}
