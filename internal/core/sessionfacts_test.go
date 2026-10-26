package core

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/arcadia/amg/internal/model"
)

// factHook is a legitimate App observer double: it records the committed facts it
// is handed and changes no Core state.
func factHook(updates chan model.SessionFactUpdate) model.SessionFactHook {
	return func(_ context.Context, update model.SessionFactUpdate) {
		updates <- update
	}
}

func awaitSessionFact(t *testing.T, updates <-chan model.SessionFactUpdate) model.SessionFactUpdate {
	t.Helper()
	select {
	case update := <-updates:
		return update
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for a session fact")
		return model.SessionFactUpdate{}
	}
}

// TestSessionFactHookReportsNewFactsOnly pins the fact vocabulary: a real
// registration is a registered fact, an explicit end is an ended fact, and a
// reconnect or a repeated end produces nothing - neither a new registration fact
// nor a fabricated end.
func TestSessionFactHookReportsNewFactsOnly(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, Options{})
	updates := make(chan model.SessionFactUpdate, 8)
	svc.SetSessionFactHook("task", factHook(updates))

	first, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_fact", Title: "Fact", Harness: "omp", Workspace: "/tmp/fact-ws"})
	if err != nil {
		t.Fatalf("failed to register the session: %v", err)
	}
	registered := awaitSessionFact(t, updates)
	if registered.Event != model.SessionEventRegistered {
		t.Fatalf("expected a %s fact, got %s", model.SessionEventRegistered, registered.Event)
	}
	if registered.Fact.SessionID != first.ID || registered.Fact.Status != "active" {
		t.Fatalf("unexpected registration fact: %+v", registered.Fact)
	}
	if registered.Fact.OwnerID == "" || registered.Fact.Harness != "omp" || registered.Fact.Workspace != "/tmp/fact-ws" {
		t.Fatalf("registration fact lost the session identity: %+v", registered.Fact)
	}
	if !registered.Fact.RegisteredAt.Equal(first.CreatedAt) {
		t.Fatalf("registration fact time %v, want %v", registered.Fact.RegisteredAt, first.CreatedAt)
	}

	// A reconnect updates the same session. It is not a new fact, so the next
	// delivered update must be the end, never another registration.
	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: first.ID, Title: "Fact"}); err != nil {
		t.Fatalf("reconnect must keep the session: %v", err)
	}

	if err := svc.EndSession(ctx, first.ID); err != nil {
		t.Fatalf("failed to end the session: %v", err)
	}
	ended := awaitSessionFact(t, updates)
	if ended.Event != model.SessionEventEnded || ended.Fact.SessionID != first.ID || ended.Fact.Status != "ended" {
		t.Fatalf("unexpected end fact: %+v", ended)
	}
	if ended.Fact.EndedAt == nil || ended.Fact.EndedAt.IsZero() {
		t.Fatalf("an ended fact must carry when the end was recorded: %+v", ended.Fact)
	}

	// A repeated end is refused before any transaction, so nothing is replayed. A
	// fresh registration afterwards proves the order of what was delivered.
	if err := svc.EndSession(ctx, first.ID); !errors.Is(err, ErrAlreadyEnded) {
		t.Fatalf("expected ErrAlreadyEnded, got %v", err)
	}
	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_fact_next", Title: "Next"}); err != nil {
		t.Fatalf("failed to register the next session: %v", err)
	}
	next := awaitSessionFact(t, updates)
	if next.Event != model.SessionEventRegistered || next.Fact.SessionID != "sess_fact_next" {
		t.Fatalf("a repeated end or reconnect must not replay a fact, got %+v", next)
	}
}

// TestSessionFactHookCanReadCore proves the callback runs outside Core's lock: it
// reads the committed facts back from Core and must not deadlock.
func TestSessionFactHookCanReadCore(t *testing.T) {
	svc := newTestService(t, Options{})
	type readResult struct {
		fact model.SessionFact
		all  []model.SessionFact
		err  error
	}
	results := make(chan readResult, 1)
	svc.SetSessionFactHook("reader", func(ctx context.Context, update model.SessionFactUpdate) {
		fact, err := svc.SessionFact(ctx, update.Fact.SessionID)
		if err != nil {
			results <- readResult{err: err}
			return
		}
		all, err := svc.SessionFacts(ctx)
		results <- readResult{fact: fact, all: all, err: err}
	})

	if _, err := svc.RegisterSession(context.Background(), model.Subscriber{ID: "sess_selfread", Title: "Self"}); err != nil {
		t.Fatalf("failed to register the session: %v", err)
	}

	select {
	case got := <-results:
		if got.err != nil {
			t.Fatalf("the hook could not read Core: %v", got.err)
		}
		if got.fact.SessionID != "sess_selfread" || got.fact.Status != "active" {
			t.Fatalf("unexpected fact read back inside the hook: %+v", got.fact)
		}
		if len(got.all) != 1 || got.all[0].SessionID != "sess_selfread" {
			t.Fatalf("batch read inside the hook returned %+v", got.all)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the hook callback deadlocked reading Core")
	}
}

// TestSessionFactHookFailureDoesNotBlockEnd pins the isolation contract: a
// panicking hook is contained, EndSession still succeeds, the ended state is
// persisted, and every other hook still receives both facts.
func TestSessionFactHookFailureDoesNotBlockEnd(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, Options{})
	svc.SetSessionFactHook("bad", func(context.Context, model.SessionFactUpdate) {
		panic("observer boom")
	})
	updates := make(chan model.SessionFactUpdate, 8)
	svc.SetSessionFactHook("good", factHook(updates))

	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_fail", Title: "Fail"}); err != nil {
		t.Fatalf("failed to register the session: %v", err)
	}
	if registered := awaitSessionFact(t, updates); registered.Event != model.SessionEventRegistered {
		t.Fatalf("a panicking hook must not steal another hook's fact: %+v", registered)
	}

	if err := svc.EndSession(ctx, "sess_fail"); err != nil {
		t.Fatalf("a failing hook must not block EndSession: %v", err)
	}
	if ended := awaitSessionFact(t, updates); ended.Event != model.SessionEventEnded {
		t.Fatalf("expected the ended fact, got %+v", ended)
	}

	fact, err := svc.SessionFact(ctx, "sess_fail")
	if err != nil {
		t.Fatalf("failed to read the session fact: %v", err)
	}
	if fact.Status != "ended" || fact.EndedAt == nil {
		t.Fatalf("the failed hook must not roll back the persisted end: %+v", fact)
	}
}

// TestSessionFactsSurviveRestart proves the fact is Core-persisted state: a
// restarted gateway still reports the end, and startup replays no hook.
func TestSessionFactsSurviveRestart(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()

	first := newTestService(t, Options{DataDir: dataDir})
	if _, err := first.RegisterSession(ctx, model.Subscriber{ID: "sess_restart", Title: "Restart", Harness: "omp", Workspace: "/tmp/restart-ws"}); err != nil {
		t.Fatalf("failed to register the session: %v", err)
	}
	if err := first.EndSession(ctx, "sess_restart"); err != nil {
		t.Fatalf("failed to end the session: %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("failed to close the first service: %v", err)
	}

	second := newTestService(t, Options{DataDir: dataDir})
	updates := make(chan model.SessionFactUpdate, 8)
	second.SetSessionFactHook("task", factHook(updates))

	fact, err := second.SessionFact(ctx, "sess_restart")
	if err != nil {
		t.Fatalf("failed to read the fact after restart: %v", err)
	}
	if fact.Status != "ended" || fact.EndedAt == nil {
		t.Fatalf("a restart must keep the session ended: %+v", fact)
	}
	if fact.Harness != "omp" || fact.Workspace != "/tmp/restart-ws" {
		t.Fatalf("the persisted fact lost its identity: %+v", fact)
	}

	all, err := second.SessionFacts(ctx)
	if err != nil {
		t.Fatalf("failed to read all facts after restart: %v", err)
	}
	if len(all) != 1 || all[0].SessionID != "sess_restart" {
		t.Fatalf("unexpected batch facts after restart: %+v", all)
	}

	select {
	case update := <-updates:
		t.Fatalf("a restart must not replay facts, got %+v", update)
	default:
	}
}

// TestCloseWithBlockedSessionFactHookDoesNotLeak proves shutdown cancels an
// in-flight hook and reclaims the dispatcher goroutine.
func TestCloseWithBlockedSessionFactHookDoesNotLeak(t *testing.T) {
	baseline := runtime.NumGoroutine()
	svc, err := New(context.Background(), Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("failed to create the core service: %v", err)
	}

	var entered sync.Once
	enteredCh := make(chan struct{})
	released := make(chan struct{}, 1)
	svc.SetSessionFactHook("slow", func(ctx context.Context, _ model.SessionFactUpdate) {
		entered.Do(func() { close(enteredCh) })
		<-ctx.Done()
		released <- struct{}{}
	})

	if _, err := svc.RegisterSession(context.Background(), model.Subscriber{ID: "sess_slow", Title: "Slow"}); err != nil {
		t.Fatalf("failed to register the session: %v", err)
	}
	select {
	case <-enteredCh:
	case <-time.After(5 * time.Second):
		t.Fatal("the hook was never dispatched")
	}

	closed := make(chan error, 1)
	go func() { closed <- svc.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("Close failed: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Close must cancel the in-flight hook and return")
	}
	select {
	case <-released:
	case <-time.After(5 * time.Second):
		t.Fatal("the hook must observe the shutdown cancellation")
	}

	deadline := time.Now().Add(5 * time.Second)
	for runtime.NumGoroutine() > baseline+2 {
		if time.Now().After(deadline) {
			t.Fatalf("goroutines leaked: baseline %d, now %d", baseline, runtime.NumGoroutine())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestSessionFactQueueNeverDelaysRegistration proves the bounded queue is a
// notification path: with the dispatcher stuck inside a hook, registration keeps
// committing and the extra facts are dropped instead of stalling Core.
func TestSessionFactQueueNeverDelaysRegistration(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, Options{})

	gate := make(chan struct{})
	var entered sync.Once
	enteredCh := make(chan struct{})
	svc.SetSessionFactHook("stuck", func(context.Context, model.SessionFactUpdate) {
		entered.Do(func() { close(enteredCh) })
		<-gate
	})
	t.Cleanup(func() { close(gate) })

	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_stuck_first", Title: "Stuck"}); err != nil {
		t.Fatalf("failed to register the first session: %v", err)
	}
	select {
	case <-enteredCh:
	case <-time.After(5 * time.Second):
		t.Fatal("the stuck hook was never dispatched")
	}

	for i := range sessionFactQueueSize + 8 {
		id := fmt.Sprintf("sess_bulk_%d", i)
		if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: id, Title: "Bulk"}); err != nil {
			t.Fatalf("registration %s must not wait on a stuck hook: %v", id, err)
		}
	}
}

// TestSessionFactHookIsUniquePerApp pins the per-App lifecycle: a second install
// replaces the first hook, and nil releases the hook.
func TestSessionFactHookIsUniquePerApp(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, Options{})
	firstUpdates := make(chan model.SessionFactUpdate, 8)
	secondUpdates := make(chan model.SessionFactUpdate, 8)
	otherUpdates := make(chan model.SessionFactUpdate, 8)

	svc.SetSessionFactHook("app", factHook(firstUpdates))
	svc.SetSessionFactHook("app", factHook(secondUpdates))
	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_unique", Title: "Unique"}); err != nil {
		t.Fatalf("failed to register the session: %v", err)
	}
	if update := awaitSessionFact(t, secondUpdates); update.Fact.SessionID != "sess_unique" {
		t.Fatalf("unexpected fact for the replacement hook: %+v", update)
	}
	select {
	case update := <-firstUpdates:
		t.Fatalf("the replaced hook must not receive facts, got %+v", update)
	default:
	}

	// Releasing the App's hook stops delivery, and a later fact for another App
	// proves the dispatch of what came before it already finished.
	svc.SetSessionFactHook("app", nil)
	svc.SetSessionFactHook("other", factHook(otherUpdates))
	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_released", Title: "Released"}); err != nil {
		t.Fatalf("failed to register the session: %v", err)
	}
	if update := awaitSessionFact(t, otherUpdates); update.Fact.SessionID != "sess_released" {
		t.Fatalf("unexpected fact for the other App: %+v", update)
	}
	select {
	case update := <-secondUpdates:
		t.Fatalf("a released hook must not receive facts, got %+v", update)
	default:
	}
}

// TestSessionFactsExcludeAgentsAndUnknownIDs pins the read boundary: facts are
// session facts only, and an unknown id is not a fact.
func TestSessionFactsExcludeAgentsAndUnknownIDs(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, Options{})
	settings := model.AgentSettings{Runtime: "tern-local", Harness: "omp", Workspace: "/tmp/agent-ws"}
	if err := svc.PutAgent(ctx, model.Subscriber{ID: "agent_fact", Title: "Agent"}, settings); err != nil {
		t.Fatalf("failed to register the agent: %v", err)
	}
	if _, err := svc.SessionFact(ctx, "agent_fact"); !errors.Is(err, ErrSessionNotFound) {
		t.Fatalf("an agent is not a session fact, got %v", err)
	}
	if _, err := svc.SessionFact(ctx, "sess_missing"); !errors.Is(err, ErrSessionNotFound) {
		t.Fatalf("an unknown session must not yield a fact, got %v", err)
	}

	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_only", Title: "Only"}); err != nil {
		t.Fatalf("failed to register the session: %v", err)
	}
	facts, err := svc.SessionFacts(ctx)
	if err != nil {
		t.Fatalf("failed to read the facts: %v", err)
	}
	if len(facts) != 1 || facts[0].SessionID != "sess_only" || facts[0].Status != "active" {
		t.Fatalf("unexpected facts: %+v", facts)
	}
}
