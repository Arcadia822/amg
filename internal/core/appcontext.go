package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/arcadia/amg/internal/model"
)

// ErrToolCallEnded reports use of a tool call scope after it was released or its
// call context was canceled. It is a Core-internal typed error: the SDK maps it
// to its own wire error instead of exposing a data-path sentinel.
var ErrToolCallEnded = errors.New("tool call scope ended")

// appContext is Core's long-lived binding of one App identity. It exposes only the
// App's own publication and its own named documents, so it can never act on behalf
// of a caller.
type appContext struct {
	svc   *Service
	appID string
	store model.DocumentStore
}

// AppContext binds the long-lived scope of one App. The caller names no identity:
// the App ID is the catalog's, and the store Core hands out is scoped to it.
func (s *Service) AppContext(appID string) (model.AppContext, error) {
	appID = strings.TrimSpace(appID)
	if appID == "" {
		return nil, fmt.Errorf("%w: app is required", ErrInvalid)
	}
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return nil, ErrClosed
	}
	store, err := s.AppStore(appID)
	if err != nil {
		return nil, err
	}
	return &appContext{svc: s, appID: appID, store: store}, nil
}

func (c *appContext) AppID() string { return c.appID }

func (c *appContext) Store() model.DocumentStore { return c.store }

// appSourcePlatform is the one source platform Core stamps on events an App
// publishes through its own scope. Source metadata is gateway-owned: an App never
// declares its own verification or platform, so a publication through an App scope
// can never pass itself off as a verified system entry (the agent channel, a signed
// third-party webhook, or a trusted Inbox composition). Those entries keep their own
// trusted context because they build the source after their own check instead of
// publishing through this scope.
const appSourcePlatform = "app"

// Publish admits one event of the bound App. The App ID is never taken from the
// event: naming a different App is refused instead of being silently rewritten,
// and an event that names none is stamped with the bound App. Core also owns the
// source descriptor, so the publication is always an unverified App publication.
// Admission itself is the ordinary Core path, so normalization, the compiled root
// schema and publish authorization all apply exactly as they do to any other
// publisher.
func (c *appContext) Publish(ctx context.Context, event model.Event) (model.Event, error) {
	if bound := strings.TrimSpace(event.AppID); bound != "" && bound != c.appID {
		return event, fmt.Errorf("%w: app scope %q cannot publish an event of app %q", ErrForbidden, c.appID, bound)
	}
	event.AppID = c.appID
	// Core owns the source descriptor. This scope is by definition an ordinary
	// publication, so it is never verified and never claims a system platform: a
	// caller-supplied Source must not be able to certify it as a trusted sender, and
	// the normalizers must see it exactly as any other unverified external body.
	event.Source.Platform = appSourcePlatform
	event.Source.Verified = false
	return c.svc.Ingest(ctx, event)
}

// toolCallScope is one App tool call. Core resolves the caller from the registered
// session row and the transport's operation identity; the tool arguments never
// supply either. Release retires it, and the call context bounds it as well.
type toolCallScope struct {
	appContext
	caller model.CallerRef
	ctx    context.Context
	cancel context.CancelFunc

	mu       sync.Mutex
	released bool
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

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, ErrClosed
	}
	session, err := s.subscriberLocked(ctx, sessionID)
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
		appContext: appContext{svc: s, appID: background.AppID(), store: background.Store()},
		caller: model.CallerRef{
			SessionID:   sessionID,
			OwnerID:     session.OwnerID,
			OperationID: strings.TrimSpace(access.OperationID),
		},
		ctx:    callCtx,
		cancel: cancel,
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
		return ErrToolCallEnded
	}
	return ctx.Err()
}

func (t *toolCallScope) Publish(ctx context.Context, event model.Event) (model.Event, error) {
	if err := t.valid(ctx); err != nil {
		return event, err
	}
	return t.appContext.Publish(ctx, event)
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
	return t.svc.createSubscription(ctx, sub, func() (func(), error) {
		// The guard is only taken at the acceptance boundary, never while an
		// external authorizer runs, so a slow App decision can never block Release.
		t.mu.Lock()
		if t.released || t.ctx.Err() != nil {
			t.mu.Unlock()
			return nil, ErrToolCallEnded
		}
		if err := ctx.Err(); err != nil {
			t.mu.Unlock()
			return nil, err
		}
		return t.mu.Unlock, nil
	})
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
	return s.inner.Commit(ctx, name, expected, payload)
}
