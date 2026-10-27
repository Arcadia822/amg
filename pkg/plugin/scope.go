package plugin

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"sync/atomic"

	"github.com/arcadia/amg/pkg/model"
)

// remoteApp is the SDK-side implementation of model.AppContext: every call is
// one reverse request on the live connection, bound to the scope id the
// gateway registered. It is valid only while its context lives; after
// deactivation or connection loss every method fails.
type remoteApp struct {
	conn    *conn
	scopeID string
	appID   string
	ctx     context.Context
}

func (a *remoteApp) AppID() string { return a.appID }

func (a *remoteApp) alive() error {
	if err := a.ctx.Err(); err != nil {
		return fmt.Errorf("app scope %q ended: %w", a.scopeID, model.ErrToolCallEnded)
	}
	return nil
}

func (a *remoteApp) Publish(ctx context.Context, event model.Event) (model.Event, error) {
	if err := a.alive(); err != nil {
		return model.Event{}, err
	}
	input, err := json.Marshal(event)
	if err != nil {
		return model.Event{}, fmt.Errorf("marshal event: %w", err)
	}
	var accepted model.Event
	if err := a.conn.request(ctx, "ctx.publish", reverseParams{
		ScopeID: a.scopeID,
		AppID:   a.appID,
		Input:   input,
	}, &accepted); err != nil {
		return model.Event{}, err
	}
	return accepted, nil
}

func (a *remoteApp) Store() model.DocumentStore {
	return remoteStore{conn: a.conn, scope: a}
}

// Schedule reports the transport boundary instead of pretending to schedule: the
// gateway's stdio protocol carries no schedule authority for a plugin process, so
// only an in-process App scope can register durable work. A plugin that needs it
// receives a definite refusal it can report, never a silently dropped timer.
func (a *remoteApp) Schedule(context.Context, model.ScheduleRequest) (model.ScheduleReceipt, error) {
	return model.ScheduleReceipt{}, fmt.Errorf("a stdio plugin scope has no schedule authority: %w", model.ErrForbidden)
}

// CancelSchedule is the same boundary as Schedule.
func (a *remoteApp) CancelSchedule(context.Context, string) error {
	return fmt.Errorf("a stdio plugin scope has no schedule authority: %w", model.ErrForbidden)
}

// The M7 query surface is the in-process App contract: it answers from Core's
// own tables and, for cleanup, spends a preparation credential Core minted. The
// stdio protocol carries neither, so a plugin scope refuses each one explicitly
// instead of answering an empty fact that would read as "nothing happened".
func (a *remoteApp) SessionFacts(context.Context, []string) ([]model.SessionFact, error) {
	return nil, fmt.Errorf("a stdio plugin scope has no session fact authority: %w", model.ErrForbidden)
}

func (a *remoteApp) MatchReceiverRules(context.Context, model.ReceiverTarget, model.Event) ([]model.ReceiverRuleFact, error) {
	return nil, fmt.Errorf("a stdio plugin scope has no receiver rule authority: %w", model.ErrForbidden)
}

func (a *remoteApp) Deliveries(context.Context, string, model.ReceiverTarget) (model.DeliveryFacts, error) {
	return model.DeliveryFacts{}, fmt.Errorf("a stdio plugin scope has no delivery fact authority: %w", model.ErrForbidden)
}

func (a *remoteApp) Cleanup(context.Context, model.CleanupRef) error {
	return fmt.Errorf("a stdio plugin scope has no cleanup authority: %w", model.ErrForbidden)
}

// remoteToolCall is the SDK-side implementation of model.ToolCallScope for
// one app.tool.call. It adds the real caller the gateway resolved and the
// subscription authority of that caller. Release is idempotent; every method
// afterwards fails with model.ErrToolCallEnded, mirroring the host scope.
type remoteToolCall struct {
	remoteApp
	caller   model.CallerRef
	released atomic.Bool
	cancel   context.CancelFunc
}

func (t *remoteToolCall) Caller() model.CallerRef { return t.caller }

func (t *remoteToolCall) Release() {
	if t.released.CompareAndSwap(false, true) {
		t.cancel()
	}
}

func (t *remoteToolCall) alive() error {
	if t.released.Load() {
		return fmt.Errorf("tool call scope %q released: %w", t.scopeID, model.ErrToolCallEnded)
	}
	return t.remoteApp.alive()
}

func (t *remoteToolCall) Publish(ctx context.Context, event model.Event) (model.Event, error) {
	if err := t.alive(); err != nil {
		return model.Event{}, err
	}
	return t.remoteApp.Publish(ctx, event)
}

func (t *remoteToolCall) Subscribe(ctx context.Context, req model.SubscriptionRequest) (model.Subscription, error) {
	if err := t.alive(); err != nil {
		return model.Subscription{}, err
	}
	input, err := json.Marshal(req)
	if err != nil {
		return model.Subscription{}, fmt.Errorf("marshal subscription request: %w", err)
	}
	var sub model.Subscription
	if err := t.conn.request(ctx, "ctx.subscribe", reverseParams{
		ScopeID: t.scopeID,
		AppID:   t.appID,
		Input:   input,
	}, &sub); err != nil {
		return model.Subscription{}, err
	}
	return sub, nil
}

func (t *remoteToolCall) Store() model.DocumentStore {
	return remoteStore{conn: t.conn, scope: &t.remoteApp, guard: t}
}

func (t *remoteToolCall) Schedule(ctx context.Context, req model.ScheduleRequest) (model.ScheduleReceipt, error) {
	if err := t.alive(); err != nil {
		return model.ScheduleReceipt{}, err
	}
	return t.remoteApp.Schedule(ctx, req)
}

func (t *remoteToolCall) CancelSchedule(ctx context.Context, id string) error {
	if err := t.alive(); err != nil {
		return err
	}
	return t.remoteApp.CancelSchedule(ctx, id)
}

// remoteStore is the SDK-side implementation of model.DocumentStore. Both
// methods are single-document CAS on the gateway side; revisions travel as
// decimal strings so no uint64 loses precision on the wire.
type remoteStore struct {
	conn  *conn
	scope *remoteApp
	guard *remoteToolCall
}

func (s remoteStore) check(ctx context.Context) error {
	if s.guard != nil {
		if err := s.guard.alive(); err != nil {
			return err
		}
	} else if err := s.scope.alive(); err != nil {
		return err
	}
	return ctx.Err()
}

func (s remoteStore) Read(ctx context.Context, doc model.DocName) (model.DocRevision, json.RawMessage, error) {
	if err := s.check(ctx); err != nil {
		return model.RevisionAbsent, nil, err
	}
	input, err := json.Marshal(map[string]string{"doc": string(doc)})
	if err != nil {
		return model.RevisionAbsent, nil, fmt.Errorf("marshal document read: %w", err)
	}
	var result struct {
		Revision string          `json:"revision"`
		Payload  json.RawMessage `json:"payload"`
	}
	if err := s.conn.request(ctx, "ctx.state.read", reverseParams{
		ScopeID: s.scope.scopeID,
		AppID:   s.scope.appID,
		Input:   input,
	}, &result); err != nil {
		return model.RevisionAbsent, nil, err
	}
	rev, err := strconv.ParseUint(result.Revision, 10, 64)
	if err != nil {
		return model.RevisionAbsent, nil, fmt.Errorf("invalid revision %q: %w", result.Revision, err)
	}
	payload := result.Payload
	if model.DocRevision(rev) == model.RevisionAbsent && (len(payload) == 0 || string(payload) == "null") {
		// A missing document carries no payload. A stored JSON null keeps its
		// bytes: the revision says the document exists.
		payload = nil
	}
	return model.DocRevision(rev), payload, nil
}

func (s remoteStore) Commit(ctx context.Context, doc model.DocName, expected model.DocRevision, payload json.RawMessage) (model.DocRevision, error) {
	if err := s.check(ctx); err != nil {
		return model.RevisionAbsent, err
	}
	if len(payload) > model.MaxDocBytes {
		return model.RevisionAbsent, fmt.Errorf("document payload exceeds %d bytes: %w", model.MaxDocBytes, model.ErrDocInvalid)
	}
	input, err := json.Marshal(map[string]any{
		"doc":      string(doc),
		"expected": strconv.FormatUint(uint64(expected), 10),
		"payload":  payload,
	})
	if err != nil {
		return model.RevisionAbsent, fmt.Errorf("marshal document commit: %w", err)
	}
	var result struct {
		Revision string `json:"revision"`
	}
	if err := s.conn.request(ctx, "ctx.state.commit", reverseParams{
		ScopeID: s.scope.scopeID,
		AppID:   s.scope.appID,
		Input:   input,
	}, &result); err != nil {
		return model.RevisionAbsent, err
	}
	rev, err := strconv.ParseUint(result.Revision, 10, 64)
	if err != nil {
		return model.RevisionAbsent, fmt.Errorf("invalid revision %q: %w", result.Revision, err)
	}
	return model.DocRevision(rev), nil
}
