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

// The M7 query surface is answered by Core's own tables, and the stdio transport
// carries no method for any of it (see pkg/plugin/scope.go). A channel App never
// calls these, so the fake refuses them exactly as the real plugin scope does
// instead of answering an empty fact that would read as "nothing happened".
func (a *fakeApp) SessionFacts(context.Context, []string) ([]model.SessionFact, error) {
	return nil, fmt.Errorf("a plugin scope has no session fact authority: %w", model.ErrForbidden)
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
