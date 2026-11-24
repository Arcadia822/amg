package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	"github.com/arcadia/amg/pkg/model"
)

// memStore is an in-memory model.DocumentStore with Core's compare-and-set
// contract, so the App document path under test is the real one.
type memStore struct {
	mu       sync.Mutex
	revs     map[model.DocName]model.DocRevision
	payloads map[model.DocName]json.RawMessage
	// failRead makes every read fail, which is how an unavailable document store is
	// driven.
	failRead error
	// failCommitAfter fails every commit once this many have succeeded, which is how
	// "the platform already has it but the record could not be updated" is driven.
	failCommitAfter int
	commits         int
}

func newMemStore() *memStore {
	return &memStore{
		revs:            map[model.DocName]model.DocRevision{},
		payloads:        map[model.DocName]json.RawMessage{},
		failCommitAfter: -1,
	}
}

func (s *memStore) Read(_ context.Context, doc model.DocName) (model.DocRevision, json.RawMessage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failRead != nil {
		return model.RevisionAbsent, nil, s.failRead
	}
	rev, ok := s.revs[doc]
	if !ok {
		return model.RevisionAbsent, nil, nil
	}
	return rev, append(json.RawMessage(nil), s.payloads[doc]...), nil
}

func (s *memStore) Commit(_ context.Context, doc model.DocName, expected model.DocRevision, payload json.RawMessage) (model.DocRevision, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	current, ok := s.revs[doc]
	if !ok {
		current = model.RevisionAbsent
	}
	if current != expected {
		return current, &model.DocConflictError{Doc: doc, Expected: expected, Actual: current}
	}
	if len(payload) > model.MaxDocBytes {
		return current, fmt.Errorf("payload of %d bytes exceeds the %d byte limit", len(payload), model.MaxDocBytes)
	}
	if s.failCommitAfter >= 0 && s.commits >= s.failCommitAfter {
		return current, errors.New("document store unavailable")
	}
	next := current + 1
	s.revs[doc] = next
	s.payloads[doc] = append(json.RawMessage(nil), payload...)
	return next, nil
}

// fakeApp is the activated App scope a unit test drives the handlers with. It
// records every publication so the normalized event can be inspected exactly as the
// gateway would receive it.
type fakeApp struct {
	store *memStore

	mu        sync.Mutex
	published []model.Event
	// publishErr makes the next publications fail, which is how the
	// redelivery-on-failed-admission path is driven.
	publishErr error
	// facts is what Core would report for the registered sessions; a session
	// absent from it is unknown, exactly like a session Core never saw.
	facts    map[string]model.SessionFact
	factsErr error
}

func newFakeApp() *fakeApp { return &fakeApp{store: newMemStore()} }

func (a *fakeApp) AppID() string { return "lark" }

func (a *fakeApp) Publish(_ context.Context, event model.Event) (model.Event, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.publishErr != nil {
		return model.Event{}, a.publishErr
	}
	event.AppID = "lark"
	event.Source.Platform = "amg_app"
	a.published = append(a.published, event)
	return event, nil
}

func (a *fakeApp) Store() model.DocumentStore { return a.store }

func (a *fakeApp) Schedule(context.Context, model.ScheduleRequest) (model.ScheduleReceipt, error) {
	return model.ScheduleReceipt{}, fmt.Errorf("a plugin scope has no schedule authority: %w", model.ErrForbidden)
}

func (a *fakeApp) CancelSchedule(context.Context, string) error {
	return fmt.Errorf("a plugin scope has no schedule authority: %w", model.ErrForbidden)
}

// SessionFacts answers from the facts a test registered. The stdio transport now
// carries ctx.session.facts, so the fake answers the same way Core does: only the
// sessions it knows, and nothing at all when the read is made to fail.
func (a *fakeApp) SessionFacts(_ context.Context, ids []string) ([]model.SessionFact, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.factsErr != nil {
		return nil, a.factsErr
	}
	reported := make([]model.SessionFact, 0, len(ids))
	for _, id := range ids {
		if fact, ok := a.facts[id]; ok {
			reported = append(reported, fact)
		}
	}
	return reported, nil
}

// setFact registers one session fact the App scope reports.
func (a *fakeApp) setFact(fact model.SessionFact) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.facts == nil {
		a.facts = map[string]model.SessionFact{}
	}
	a.facts[fact.SessionID] = fact
}

// setFactsErr makes every fact read fail, which is how a card that must render
// "unknown" is driven.
func (a *fakeApp) setFactsErr(err error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.factsErr = err
}

func (a *fakeApp) MatchReceiverRules(context.Context, model.ReceiverTarget, model.Event) ([]model.ReceiverRuleFact, error) {
	return nil, fmt.Errorf("a plugin scope has no receiver rule authority: %w", model.ErrForbidden)
}

func (a *fakeApp) Deliveries(context.Context, string, model.ReceiverTarget) (model.DeliveryFacts, error) {
	return model.DeliveryFacts{}, fmt.Errorf("a plugin scope has no delivery fact authority: %w", model.ErrForbidden)
}

func (a *fakeApp) Cleanup(context.Context, model.CleanupRef) error {
	return fmt.Errorf("a plugin scope has no cleanup authority: %w", model.ErrForbidden)
}

func (a *fakeApp) setPublishErr(err error) {
	a.mu.Lock()
	a.publishErr = err
	a.mu.Unlock()
}

// setReadErr makes the App document store unreadable, which is how a handler that
// must ask the platform to redeliver an answer is driven.
func (a *fakeApp) setReadErr(err error) {
	a.store.mu.Lock()
	a.store.failRead = err
	a.store.mu.Unlock()
}

func (a *fakeApp) events() []model.Event {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]model.Event(nil), a.published...)
}

func (a *fakeApp) last() model.Event {
	events := a.events()
	if len(events) == 0 {
		return model.Event{}
	}
	return events[len(events)-1]
}

// dataOf decodes the data payload of the last published event.
func (a *fakeApp) dataOf(t interface {
	Helper()
	Fatalf(string, ...any)
}) larkData {
	t.Helper()
	event := a.last()
	if len(event.Data) == 0 {
		t.Fatalf("published event carries no data payload: %+v", event)
	}
	var data larkData
	if err := json.Unmarshal(event.Data, &data); err != nil {
		t.Fatalf("decode event data: %v", err)
	}
	return data
}

// fakeToolCall is the short-lived scope one unit test drives an App tool with: the
// activated App scope plus the caller Core would have bound and the subscriptions
// the tool asked for. It is deliberately not a second App implementation - the
// App scope above answers everything the tool reads.
type fakeToolCall struct {
	*fakeApp
	caller model.CallerRef

	toolMu   sync.Mutex
	subs     []model.SubscriptionRequest
	subErr   error
	released bool
	// recorder captures bot channel reply receipts; nil means the scope
	// predates that capability, which is how an older gateway is simulated.
	recorder *replyRecorder
	// prepareErr makes the Core pre-flight refuse, and preparePlan overrides the
	// authorization it returns, which is how a replay is driven.
	prepareErr  error
	preparePlan *model.BotChannelReplyPlan
	prepareN    int
	abandoned   []model.BotChannelAbandonment
}

func newFakeToolCall(app *fakeApp, sessionID string) *fakeToolCall {
	return &fakeToolCall{fakeApp: app, caller: model.CallerRef{SessionID: sessionID, OwnerID: sessionID}}
}

// PrepareBotChannelReply stands in for the Core pre-flight: the real gateway
// resolves the conversation from the inbound event and refuses before any send.
func (c *fakeToolCall) PrepareBotChannelReply(_ context.Context, req model.BotChannelReplyRequest) (model.BotChannelReplyPlan, error) {
	c.toolMu.Lock()
	c.prepareN++
	err := c.prepareErr
	plan := c.preparePlan
	c.toolMu.Unlock()
	if err != nil {
		return model.BotChannelReplyPlan{}, err
	}
	if plan != nil {
		return *plan, nil
	}
	return model.BotChannelReplyPlan{
		AppID:          "lark",
		ResourceID:     "lark-fake",
		InboundEventID: req.InboundEventID,
		ConversationID: fakeDirectChatID,
		IdempotencyKey: "channel-reply-test-key",
	}, nil
}
func (c *fakeToolCall) Caller() model.CallerRef { return c.caller }

func (c *fakeToolCall) AbandonBotChannelReply(_ context.Context, abandonment model.BotChannelAbandonment) error {
	c.toolMu.Lock()
	c.abandoned = append(c.abandoned, abandonment)
	c.toolMu.Unlock()
	return nil
}

func (c *fakeToolCall) abandonments() []model.BotChannelAbandonment {
	c.toolMu.Lock()
	defer c.toolMu.Unlock()
	return append([]model.BotChannelAbandonment(nil), c.abandoned...)
}

func (c *fakeToolCall) Subscribe(_ context.Context, req model.SubscriptionRequest) (model.Subscription, error) {
	c.toolMu.Lock()
	defer c.toolMu.Unlock()
	if c.subErr != nil {
		return model.Subscription{}, c.subErr
	}
	c.subs = append(c.subs, req)
	return model.Subscription{
		ID:      req.ID,
		Mode:    req.Mode,
		OwnerID: c.caller.SessionID,
		App:     req.App,
		Channel: req.Channel,
		Status:  model.SubscriptionStatusActive,
	}, nil
}

func (c *fakeToolCall) Release() {
	c.toolMu.Lock()
	c.released = true
	c.toolMu.Unlock()
}

func (c *fakeToolCall) subscriptions() []model.SubscriptionRequest {
	c.toolMu.Lock()
	defer c.toolMu.Unlock()
	return append([]model.SubscriptionRequest(nil), c.subs...)
}

func (c *fakeToolCall) setSubscribeErr(err error) {
	c.toolMu.Lock()
	c.subErr = err
	c.toolMu.Unlock()
}
