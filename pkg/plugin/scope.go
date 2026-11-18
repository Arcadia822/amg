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

// Schedule registers one durable schedule for the bound scope. The gateway owns
// the kind restriction: a tool-call scope may register the single occurrence its
// call is about to report, while interval and cron entries belong to the App's
// background scope.
func (a *remoteApp) Schedule(ctx context.Context, req model.ScheduleRequest) (model.ScheduleReceipt, error) {
	if err := a.alive(); err != nil {
		return model.ScheduleReceipt{}, err
	}
	input, err := json.Marshal(req)
	if err != nil {
		return model.ScheduleReceipt{}, fmt.Errorf("marshal schedule request: %w", err)
	}
	var receipt model.ScheduleReceipt
	if err := a.conn.request(ctx, "ctx.schedule", reverseParams{
		ScopeID: a.scopeID,
		AppID:   a.appID,
		Input:   input,
	}, &receipt); err != nil {
		return model.ScheduleReceipt{}, err
	}
	return receipt, nil
}

// CancelSchedule retires one of the bound App's schedules. Cancelling converges
// on "no future occurrence": the gateway reports an unknown or already-cancelled
// id as model.ErrScheduleAbsent.
func (a *remoteApp) CancelSchedule(ctx context.Context, id string) error {
	if err := a.alive(); err != nil {
		return err
	}
	input, err := json.Marshal(struct {
		ID string `json:"id"`
	}{ID: id})
	if err != nil {
		return fmt.Errorf("marshal schedule id: %w", err)
	}
	return a.conn.request(ctx, "ctx.schedule.cancel", reverseParams{
		ScopeID: a.scopeID,
		AppID:   a.appID,
		Input:   input,
	}, nil)
}

func (a *remoteApp) Store() model.DocumentStore {
	return remoteStore{conn: a.conn, scope: a}
}

// SessionFacts answers the persisted lifecycle facts of the requested sessions.
// The ids are the only thing the App names: Core answers from its own tables for
// the sessions it knows and refuses an absurdly wide query, so a scope can never
// read another App's rows or Core's schema. It is the one M7 query the stdio
// transport carries, because a channel that describes a session's reachability
// has to read the fact instead of guessing it.
func (a *remoteApp) SessionFacts(ctx context.Context, ids []string) ([]model.SessionFact, error) {
	if err := a.alive(); err != nil {
		return nil, err
	}
	input, err := json.Marshal(struct {
		IDs []string `json:"ids"`
	}{IDs: ids})
	if err != nil {
		return nil, fmt.Errorf("marshal session fact query: %w", err)
	}
	var facts []model.SessionFact
	if err := a.conn.request(ctx, "ctx.session.facts", reverseParams{
		ScopeID: a.scopeID,
		AppID:   a.appID,
		Input:   input,
	}, &facts); err != nil {
		return nil, err
	}
	return facts, nil
}

// The rest of the M7 query surface stays in-process: MatchReceiverRules,
// Deliveries and Cleanup answer from Core's own dispatch and resource tables, and
// the stdio transport carries no method for any of them. A plugin scope refuses
// each one explicitly instead of answering an empty fact that would read as
// "nothing happened". Scheduling is not in this group: `ctx.schedule` and
// `ctx.schedule.cancel` are real transport methods, so those two relay.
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

// PrepareBotChannelReply asks Core to authorize one outbound answer before this
// provider sends it. The App and the concrete resource are the gateway's, bound
// when the tool was dispatched; the plan names the conversation and idempotency
// key the one send must use, or already reports the accepted message.
func (t *remoteToolCall) PrepareBotChannelReply(ctx context.Context, req model.BotChannelReplyRequest) (model.BotChannelReplyPlan, error) {
	if err := t.alive(); err != nil {
		return model.BotChannelReplyPlan{}, err
	}
	input, err := json.Marshal(req)
	if err != nil {
		return model.BotChannelReplyPlan{}, fmt.Errorf("marshal bot channel reply request: %w", err)
	}
	var plan model.BotChannelReplyPlan
	if err := t.conn.request(ctx, "ctx.channel.prepare", reverseParams{
		ScopeID: t.scopeID,
		AppID:   t.appID,
		Input:   input,
	}, &plan); err != nil {
		return model.BotChannelReplyPlan{}, err
	}
	return plan, nil
}

// RecordBotChannelReply submits one reply receipt to Core for an App that
// declares bot_channel. The gateway checks that the inbound event was really
// delivered to this call's session and that the receipt names the same
// conversation; a refusal leaves no verification behind.
func (t *remoteToolCall) RecordBotChannelReply(ctx context.Context, receipt model.BotChannelReply) (model.BotChannelVerification, error) {
	if err := t.alive(); err != nil {
		return model.BotChannelVerification{}, err
	}
	input, err := json.Marshal(receipt)
	if err != nil {
		return model.BotChannelVerification{}, fmt.Errorf("marshal bot channel reply: %w", err)
	}
	var verification model.BotChannelVerification
	if err := t.conn.request(ctx, "ctx.channel.reply", reverseParams{
		ScopeID: t.scopeID,
		AppID:   t.appID,
		Input:   input,
	}, &verification); err != nil {
		return model.BotChannelVerification{}, err
	}
	return verification, nil
}

// AbandonBotChannelReply reports a definite non-send for a claim this tool call
// holds. The gateway keeps the persisted request and idempotency key, so the
// next attempt is still the same message; a claim with an accepted message is
// refused instead of being released.
func (t *remoteToolCall) AbandonBotChannelReply(ctx context.Context, abandonment model.BotChannelAbandonment) error {
	if err := t.alive(); err != nil {
		return err
	}
	input, err := json.Marshal(abandonment)
	if err != nil {
		return fmt.Errorf("marshal bot channel abandonment: %w", err)
	}
	return t.conn.request(ctx, "ctx.channel.abandon", reverseParams{
		ScopeID: t.scopeID,
		AppID:   t.appID,
		Input:   input,
	}, nil)
}

// SessionFacts keeps the tool scope's own liveness guard: the embedded App
// method would answer for a released call, because a Go method on the embedded
// value never sees the wrapper's release.
func (t *remoteToolCall) SessionFacts(ctx context.Context, ids []string) ([]model.SessionFact, error) {
	if err := t.alive(); err != nil {
		return nil, err
	}
	return t.remoteApp.SessionFacts(ctx, ids)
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
