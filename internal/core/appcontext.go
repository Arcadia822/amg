package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

// ErrToolCallEnded reports use of a tool call scope after it was released or its
// call context was canceled. Core returns the public model sentinel, which the SDK
// maps the wire error back to, so both sides of the boundary compare against one
// error and Core code keeps using this local name.
var ErrToolCallEnded = model.ErrToolCallEnded

// appContext is Core's long-lived binding of one App identity. It exposes only the
// App's own publication and its own named documents, so it can never act on behalf
// of a caller.
type appContext struct {
	svc       *Service
	appID     string
	store     model.DocumentStore
	resources map[string]bool
}

// AppContext binds the long-lived scope of one App. The caller names no identity:
// the App ID is the catalog's, and the store Core hands out is scoped to it.
func (s *Service) AppContext(appID string) (model.AppContext, error) {
	appID = strings.TrimSpace(appID)
	if appID == "" {
		return nil, fmt.Errorf("%w: app is required", ErrInvalid)
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, ErrClosed
	}
	err := s.reconcileResourcesLocked(context.Background(), appID)
	resources := map[string]bool{}
	if app, ok := s.catalogAppLocked(appID); ok {
		for _, resource := range app.Resources {
			if resource.BindingMode == explicitOwnerBinding {
				resources[resource.ID] = true
			}
		}
	}
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	store, err := s.AppStore(appID)
	if err != nil {
		return nil, err
	}
	return &appContext{svc: s, appID: appID, store: store, resources: resources}, nil
}

func (c *appContext) AppID() string { return c.appID }

func (c *appContext) Store() model.DocumentStore { return c.store }

// Publish admits one event of the bound App. The App ID is never taken from the
// event: naming a different App is refused instead of being silently rewritten,
// and an event that names none is stamped with the bound App. Admission itself is
// the ordinary Core path, so normalization, the compiled root schema and publish
// authorization all apply exactly as they do to any other publisher.
//
// Identity, however, is Core's: the publication enters the App-scope boundary,
// which re-derives the source from this binding after the catalog normalizer ran.
// A normalizer may shape the payload, type and summary, but its output can never
// certify the event as a trusted system source or hand it to another App.
func (c *appContext) Publish(ctx context.Context, event model.Event) (model.Event, error) {
	if bound := strings.TrimSpace(event.AppID); bound != "" && bound != c.appID {
		return event, fmt.Errorf("%w: app scope %q cannot publish an event of app %q", ErrForbidden, c.appID, bound)
	}
	if event.ResourceID != "" && !c.resources[event.ResourceID] {
		return event, fmt.Errorf("%w: resource is not declared by this App scope", ErrForbidden)
	}
	event.AppID = c.appID
	return c.svc.publishScoped(ctx, c.appID, event)
}

// toolCallScope is one App tool call. Core resolves the caller from the registered
// session row and the transport's operation identity; the tool arguments never
// supply either. resourceID is the concrete resource the catalog dispatched the
// tool for, also never taken from arguments, so a bot channel receipt is judged
// against the scope the call was authorized with. Release retires it, and the
// call context bounds it as well.
type toolCallScope struct {
	appContext
	caller     model.CallerRef
	resourceID string
	ctx        context.Context
	cancel     context.CancelFunc
	readOnly   bool

	mu       sync.Mutex
	released bool
}

// ManagementReadScope binds a short-lived read-only App tool scope for trusted
// management views such as AMG Pad's read-only overview projection. It exposes
// read operations (e.g., Store().Read) without requiring a calling session, while
// refusing every state mutation, publication, subscription, or schedule write.
func (s *Service) ManagementReadScope(ctx context.Context, appID string) (model.ToolCallScope, error) {
	appID = strings.TrimSpace(appID)
	if appID == "" {
		return nil, fmt.Errorf("%w: app is required", ErrInvalid)
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, ErrClosed
	}
	s.mu.Unlock()

	background, err := s.AppContext(appID)
	if err != nil {
		return nil, err
	}
	callCtx, cancel := context.WithCancel(ctx)
	return &toolCallScope{
		appContext: *background.(*appContext),
		caller:     model.CallerRef{OperationID: "management.readonly"},
		ctx:        callCtx,
		cancel:     cancel,
		readOnly:   true,
	}, nil
}

// ToolCall binds the short-lived scope of one App tool call. The caller is the
// session the transport presented, re-checked against Core's own registration, so
// a model cannot name a session, an owner or an operation.
func (s *Service) ToolCall(ctx context.Context, appID string) (model.ToolCallScope, error) {
	access := model.AccessContextFrom(ctx)
	sessionID := strings.TrimSpace(access.SessionID)
	if sessionID == "" {
		return nil, fmt.Errorf("%w: an app tool call requires a registered session", ErrInvalid)
	}
	resourceID := strings.TrimSpace(access.ResourceID)

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, ErrClosed
	}
	session, err := s.subscriberLocked(ctx, sessionID)
	if err == nil && resourceID != "" {
		// A tool bound to a concrete resource can only narrow authority: the
		// resource must be one this App declares before the scope carries it.
		if _, declared := s.declaredResourceLocked(appID, resourceID); !declared {
			err = fmt.Errorf("%w: resource %q is not declared by app %q", ErrForbidden, resourceID, appID)
		}
	}
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if session.Kind != "session" {
		return nil, fmt.Errorf("%w: %s is a %s, not a session", ErrInvalid, sessionID, session.Kind)
	}
	if session.Status == "ended" {
		return nil, fmt.Errorf("%w: session %s has ended and can no longer call app tools", ErrAlreadyEnded, sessionID)
	}

	background, err := s.AppContext(appID)
	if err != nil {
		return nil, err
	}
	callCtx, cancel := context.WithCancel(ctx)
	return &toolCallScope{
		appContext: *background.(*appContext),
		caller: model.CallerRef{
			SessionID:   sessionID,
			OwnerID:     session.OwnerID,
			OperationID: strings.TrimSpace(access.OperationID),
		},
		resourceID: resourceID,
		ctx:        callCtx,
		cancel:     cancel,
	}, nil
}

func (t *toolCallScope) Caller() model.CallerRef { return t.caller }

// Release retires the scope. It is idempotent, and a scope that was already
// canceled by its call context behaves the same way.
func (t *toolCallScope) Release() {
	t.mu.Lock()
	if t.released {
		t.mu.Unlock()
		return
	}
	t.released = true
	t.mu.Unlock()
	t.cancel()
}

func (t *toolCallScope) valid(ctx context.Context) error {
	t.mu.Lock()
	released := t.released
	t.mu.Unlock()
	if released || t.ctx.Err() != nil {
		return model.ErrToolCallEnded
	}
	return ctx.Err()
}

func (t *toolCallScope) Publish(ctx context.Context, event model.Event) (model.Event, error) {
	if err := t.valid(ctx); err != nil {
		return event, err
	}
	if t.readOnly {
		return event, fmt.Errorf("%w: management read-only scope refuses writes", ErrForbidden)
	}
	access := model.AccessContextFrom(t.ctx)
	access.SessionID = t.caller.SessionID
	access.OperationID = t.caller.OperationID
	ctx = model.WithAccessContext(ctx, access)
	return t.appContext.Publish(ctx, event)
}

// PrepareBotChannelReply asks Core to authorize one outbound answer before the
// provider sends it. The App and the concrete resource are the ones this tool
// call was dispatched for; the request names only the inbound event. Core
// validates the bound owner, the caller's real wake delivery and the direct
// conversation, then claims the event exclusively for this session.
func (t *toolCallScope) PrepareBotChannelReply(ctx context.Context, req model.BotChannelReplyRequest) (model.BotChannelReplyPlan, error) {
	if err := t.valid(ctx); err != nil {
		return model.BotChannelReplyPlan{}, err
	}
	if t.readOnly {
		return model.BotChannelReplyPlan{}, fmt.Errorf("%w: management read-only scope refuses writes", ErrForbidden)
	}
	access := model.AccessContextFrom(t.ctx)
	access.SessionID = t.caller.SessionID
	access.OperationID = t.caller.OperationID
	ctx = model.WithAccessContext(ctx, access)
	return t.svc.PrepareBotChannelReply(ctx, t.appID, t.resourceID, req)
}

// RecordBotChannelReply submits one reply receipt for an App that declares
// bot_channel. The App identity and authorized resource come from the scope, so
// another App or another resource can never be evidenced through this call.
// Core re-checks the delivery, the declared inbound type, the claim and the
// conversation before storing any evidence, and this method never binds a
// resource, creates a subscription or picks a runtime.
func (t *toolCallScope) RecordBotChannelReply(ctx context.Context, receipt model.BotChannelReply) (model.BotChannelVerification, error) {
	if err := t.valid(ctx); err != nil {
		return model.BotChannelVerification{}, err
	}
	if t.readOnly {
		return model.BotChannelVerification{}, fmt.Errorf("%w: management read-only scope refuses writes", ErrForbidden)
	}
	access := model.AccessContextFrom(t.ctx)
	access.SessionID = t.caller.SessionID
	access.OperationID = t.caller.OperationID
	ctx = model.WithAccessContext(ctx, access)
	return t.svc.RecordBotChannelReply(ctx, t.appID, t.resourceID, receipt)
}

// AbandonBotChannelReply reports a definite non-send for a claim this scope
// holds. The scope's App and resource are authoritative, so a provider can
// release only its own claim and only before any message was accepted.
func (t *toolCallScope) AbandonBotChannelReply(ctx context.Context, abandonment model.BotChannelAbandonment) error {
	if err := t.valid(ctx); err != nil {
		return err
	}
	if t.readOnly {
		return fmt.Errorf("%w: management read-only scope refuses writes", ErrForbidden)
	}
	access := model.AccessContextFrom(t.ctx)
	access.SessionID = t.caller.SessionID
	access.OperationID = t.caller.OperationID
	ctx = model.WithAccessContext(ctx, access)
	return t.svc.AbandonBotChannelReply(ctx, t.appID, t.resourceID, abandonment)
}

// Subscribe creates a subscription for the bound caller. The caller and the
// creating App come from the scope; a request that names another owner or another
// creating session is refused rather than quietly rewritten. Delivery defaults,
// mode declaration, schema and token authorization stay in the ordinary
// subscription path, so an App gains no authority its caller did not have.
//
// The entry check alone is not enough: token authorization may wait on an external
// App for an unbounded time, so the scope can end while it decides. Core therefore
// receives a lifecycle guard, runs it after that decision and immediately before the
// row is written, and keeps the returned release function until the write settles.
// Release and the final check serialize on the scope mutex, so exactly one order
// holds: a scope that already ended persists nothing, and one accepted before it
// ended keeps the record it committed.
func (t *toolCallScope) Subscribe(ctx context.Context, req model.SubscriptionRequest) (model.Subscription, error) {
	if err := t.valid(ctx); err != nil {
		return model.Subscription{}, err
	}
	if t.readOnly {
		return model.Subscription{}, fmt.Errorf("%w: management read-only scope refuses writes", ErrForbidden)
	}
	if strings.TrimSpace(req.OwnerID) != "" {
		return model.Subscription{}, fmt.Errorf("%w: a tool call cannot name an owner; the caller is bound", ErrForbidden)
	}
	if strings.TrimSpace(req.CreatedBySessionID) != "" {
		return model.Subscription{}, fmt.Errorf("%w: a tool call cannot name a creating session", ErrForbidden)
	}
	if strings.TrimSpace(req.CreatedByApp) != "" {
		return model.Subscription{}, fmt.Errorf("%w: a tool call cannot name a creating app", ErrForbidden)
	}
	sub := req.Subscription()
	sub.OwnerID = ""
	sub.CreatedBySessionID = t.caller.SessionID
	sub.CreatedByApp = t.appID
	sub.Enabled = true
	sub.CreatedAt = time.Time{}
	created, err := t.svc.createSubscription(ctx, sub, func() (func(), error) {
		// The guard is only taken at the acceptance boundary, never while an
		// external authorizer runs, so a slow App decision can never block Release.
		t.mu.Lock()
		if t.released || t.ctx.Err() != nil {
			t.mu.Unlock()
			return nil, model.ErrToolCallEnded
		}
		if err := ctx.Err(); err != nil {
			t.mu.Unlock()
			return nil, err
		}
		return t.mu.Unlock, nil
	})
	if err != nil {
		return model.Subscription{}, err
	}
	// The subscription's own id is the stable preparation step the caller chose
	// (for Task, task.rcpt.<task_id>): the ref binds this App, that step, the
	// resolved owner and the created row, so background cleanup can cancel this
	// exact resource and nothing wider.
	created.CleanupRef = mintCleanupRef(t.appID, cleanupKindSubscription, created.ID, created.OwnerID, created.ID)
	return created, nil
}

// Store returns the bound document store behind a liveness guard, so a store
// handle obtained inside a tool call cannot outlive the call that authorized it.
func (t *toolCallScope) Store() model.DocumentStore {
	return scopedStore{scope: t, inner: t.appContext.store}
}

type scopedStore struct {
	scope *toolCallScope
	inner model.DocumentStore
}

func (s scopedStore) Read(ctx context.Context, name model.DocName) (model.DocRevision, json.RawMessage, error) {
	if err := s.scope.valid(ctx); err != nil {
		return model.RevisionAbsent, nil, err
	}
	return s.inner.Read(ctx, name)
}

func (s scopedStore) Commit(ctx context.Context, name model.DocName, expected model.DocRevision, payload json.RawMessage) (model.DocRevision, error) {
	if err := s.scope.valid(ctx); err != nil {
		return model.RevisionAbsent, err
	}
	if s.scope.readOnly {
		return model.RevisionAbsent, fmt.Errorf("%w: management read-only scope cannot commit state", ErrForbidden)
	}
	return s.inner.Commit(ctx, name, expected, payload)
}

// Schedule registers one schedule for the bound App. The App identity is the
// only authority a registration carries: a caller that happens to ride on the
// context is dropped, because durable scheduled work outlives any one call and
// the App, not that caller, owns it.
func (c *appContext) Schedule(ctx context.Context, req model.ScheduleRequest) (model.ScheduleReceipt, error) {
	return c.schedule(model.WithAccessContext(ctx, model.AccessContext{}), req)
}

func (c *appContext) schedule(ctx context.Context, req model.ScheduleRequest) (model.ScheduleReceipt, error) {
	receipt, err := c.svc.Schedule(WithAppScope(ctx, c.appID), ScheduleSpec{
		Kind:    ScheduleKind(req.Kind),
		At:      req.At,
		In:      req.In,
		Every:   req.Every,
		Cron:    req.Cron,
		Payload: req.Payload,
	}, req.OperationID)
	if err != nil {
		return model.ScheduleReceipt{}, err
	}
	// The registration's own id is the resource, and the App's operation id is the
	// stable preparation step it was created under: the ref binds App, step, owner
	// and resource, so background cleanup can cancel this exact schedule and never
	// a longer-lived one the App registered for another step.
	return model.ScheduleReceipt{
		ID:         receipt.ID,
		CleanupRef: mintCleanupRef(c.appID, cleanupKindSchedule, req.OperationID, c.appID, receipt.ID),
		NextFireAt: receipt.NextFireAt,
	}, nil
}

// CancelSchedule retires one of the bound App's own schedules. An unknown or
// already-cancelled id is reported as absent instead of as a failure, because
// cancellation converges on "no future occurrence" either way.
func (c *appContext) CancelSchedule(ctx context.Context, id string) error {
	err := c.svc.CancelSchedule(WithAppScope(model.WithAccessContext(ctx, model.AccessContext{}), c.appID), ScheduleID(id))
	if errors.Is(err, ErrNotFound) {
		return fmt.Errorf("%w: schedule %s", model.ErrScheduleAbsent, id)
	}
	return err
}

// Schedule is the tool-call form of the same capability: a call may register the
// single occurrence it is about to report, but recurring authority belongs to
// the App's background scope, which outlives the call that granted it. The
// caller's context is kept here so Core re-checks the same restriction.
func (t *toolCallScope) Schedule(ctx context.Context, req model.ScheduleRequest) (model.ScheduleReceipt, error) {
	if err := t.valid(ctx); err != nil {
		return model.ScheduleReceipt{}, err
	}
	if t.readOnly {
		return model.ScheduleReceipt{}, fmt.Errorf("%w: management read-only scope refuses writes", ErrForbidden)
	}
	if req.Kind == model.ScheduleKindInterval || req.Kind == model.ScheduleKindCron {
		return model.ScheduleReceipt{}, fmt.Errorf(
			"%w: %s schedules require the App background scope", ErrForbidden, req.Kind)
	}
	return t.appContext.schedule(ctx, req)
}

func (t *toolCallScope) CancelSchedule(ctx context.Context, id string) error {
	if err := t.valid(ctx); err != nil {
		return err
	}
	if t.readOnly {
		return fmt.Errorf("%w: management read-only scope refuses writes", ErrForbidden)
	}
	return t.appContext.CancelSchedule(ctx, id)
}

// ModelScheduleHandler carries one due claim into the App-facing handler type, so
// a host binds an App's handler without touching the scheduler's own records. A
// nil handler unbinds the callback.
func ModelScheduleHandler(handler model.ScheduleHandler) ScheduleHandler {
	if handler == nil {
		return nil
	}
	return func(ctx context.Context, fire ScheduleFire) {
		handler(ctx, model.ScheduleFire{
			ScheduleID: fire.ScheduleID,
			DueAt:      fire.DueAt,
			Late:       fire.Late,
			Payload:    fire.Payload,
		})
	}
}
