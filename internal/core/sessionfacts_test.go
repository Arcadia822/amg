package core

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/arcadia/amg/internal/model"
)

// subscribeFacts attaches a test App to its fact channel and detaches the
// subscription when the test ends.
func subscribeFacts(t *testing.T, svc *Service, appID string) <-chan model.SessionFactUpdate {
	t.Helper()
	facts, detach := svc.SubscribeSessionFacts(appID)
	t.Cleanup(detach)
	return facts
}

func awaitSessionFact(t *testing.T, facts <-chan model.SessionFactUpdate) model.SessionFactUpdate {
	t.Helper()
	select {
	case update, ok := <-facts:
		if !ok {
			t.Fatal("the live fact subscription was closed")
		}
		return update
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for a session fact")
		return model.SessionFactUpdate{}
	}
}

// TestSessionFactSubscriptionReportsNewFactsOnly pins the fact vocabulary: a
// real registration is a registered fact, an explicit end is an ended fact, and
// a reconnect or a repeated end produces nothing - neither a new registration
// fact nor a fabricated end.
func TestSessionFactSubscriptionReportsNewFactsOnly(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, Options{})
	facts := subscribeFacts(t, svc, "task")

	first, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_fact", Title: "Fact", Harness: "omp", Workspace: "/tmp/fact-ws"})
	if err != nil {
		t.Fatalf("failed to register the session: %v", err)
	}
	registered := awaitSessionFact(t, facts)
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
	ended := awaitSessionFact(t, facts)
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
	next := awaitSessionFact(t, facts)
	if next.Event != model.SessionEventRegistered || next.Fact.SessionID != "sess_fact_next" {
		t.Fatalf("a repeated end or reconnect must not replay a fact, got %+v", next)
	}
}

// TestSessionFactSubscriberReadsCoreFromOwnGoroutine proves delivery never runs
// App code inside Core: the App consumes its channel on its own goroutine and
// reads the committed facts back without any lock coupling.
func TestSessionFactSubscriberReadsCoreFromOwnGoroutine(t *testing.T) {
	svc := newTestService(t, Options{})
	type readResult struct {
		fact model.SessionFact
		all  []model.SessionFact
		err  error
	}
	results := make(chan readResult, 1)
	facts, detach := svc.SubscribeSessionFacts("reader")
	defer detach()
	go func() {
		update, ok := <-facts
		if !ok {
			results <- readResult{err: errors.New("subscription closed before a fact arrived")}
			return
		}
		fact, err := svc.SessionFact(context.Background(), update.Fact.SessionID)
		if err != nil {
			results <- readResult{err: err}
			return
		}
		all, err := svc.SessionFacts(context.Background())
		results <- readResult{fact: fact, all: all, err: err}
	}()

	if _, err := svc.RegisterSession(context.Background(), model.Subscriber{ID: "sess_selfread", Title: "Self"}); err != nil {
		t.Fatalf("failed to register the session: %v", err)
	}

	select {
	case got := <-results:
		if got.err != nil {
			t.Fatalf("the subscriber could not read Core: %v", got.err)
		}
		if got.fact.SessionID != "sess_selfread" || got.fact.Status != "active" {
			t.Fatalf("unexpected fact read back by the subscriber: %+v", got.fact)
		}
		if len(got.all) != 1 || got.all[0].SessionID != "sess_selfread" {
			t.Fatalf("batch read by the subscriber returned %+v", got.all)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the subscriber deadlocked reading Core")
	}
}

// TestStalledSubscriberNeverBlocksEndSessionOrClose pins the shutdown
// contract: a subscriber that never reads its mailbox can neither delay
// EndSession nor keep Close from returning, even with the mailbox already at
// its bound, while the healthy App next to it still observes every fact. Core
// executes no App code, so there is nothing to interrupt or abandon.
func TestStalledSubscriberNeverBlocksEndSessionOrClose(t *testing.T) {
	ctx := context.Background()
	svc, err := New(ctx, Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("failed to create the core service: %v", err)
	}

	// The stalled App never reads its channel.
	stalled, detachStalled := svc.SubscribeSessionFacts("stalled")
	defer detachStalled()
	healthy := subscribeFacts(t, svc, "healthy")

	// The healthy App is drained by its own goroutine for the whole test.
	healthySeen := make(chan model.SessionFactUpdate, 256)
	healthyDone := make(chan struct{})
	go func() {
		defer close(healthyDone)
		for update := range healthy {
			healthySeen <- update
		}
	}()
	awaitHealthy := func(event, sessionID string) {
		t.Helper()
		deadline := time.After(5 * time.Second)
		for {
			select {
			case update := <-healthySeen:
				if update.Event == event && update.Fact.SessionID == sessionID {
					return
				}
			case <-deadline:
				t.Fatalf("the healthy App never saw the %s fact for %s", event, sessionID)
			}
		}
	}

	// Every operation is bounded: none may wait on the stalled subscriber.
	bounded := func(what string, fn func() error) {
		t.Helper()
		errCh := make(chan error, 1)
		go func() { errCh <- fn() }()
		select {
		case err := <-errCh:
			if err != nil {
				t.Fatalf("%s failed: %v", what, err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("%s must not wait on a stalled subscriber", what)
		}
	}

	var firstID string
	bounded("registration", func() error {
		sub, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_stall", Title: "Stall"})
		if err != nil {
			return err
		}
		firstID = sub.ID
		return nil
	})
	awaitHealthy(model.SessionEventRegistered, "sess_stall")

	// Fill the stalled mailbox past its bound; registrations keep committing
	// and the excess is dropped instead of delaying Core.
	for i := range sessionFactSubscriptionSize + 8 {
		id := fmt.Sprintf("sess_stall_bulk_%d", i)
		bounded("bulk registration "+id, func() error {
			_, err := svc.RegisterSession(ctx, model.Subscriber{ID: id, Title: "Bulk"})
			return err
		})
	}

	bounded("EndSession", func() error { return svc.EndSession(ctx, firstID) })
	awaitHealthy(model.SessionEventEnded, "sess_stall")

	fact, err := svc.SessionFact(ctx, firstID)
	if err != nil || fact.Status != "ended" || fact.EndedAt == nil {
		t.Fatalf("the end must be persisted regardless of the stalled App: %+v, %v", fact, err)
	}

	bounded("Close", svc.Close)

	// Core closes the stalled subscription; draining it ends in the close,
	// never in a hang.
	for {
		select {
		case _, ok := <-stalled:
			if !ok {
				goto closed
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Close must close the stalled subscription")
		}
	}
closed:
	// The healthy App's drain goroutine ends with its closed channel.
	select {
	case <-healthyDone:
	case <-time.After(5 * time.Second):
		t.Fatal("the healthy subscription must be closed by Close")
	}
}

// TestEndedAtIsolatedBetweenApps pins recipient copy isolation: one App
// mutating the EndedAt pointer it was handed changes neither another App's
// fact nor Core's persisted record.
func TestEndedAtIsolatedBetweenApps(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, Options{})
	appA := subscribeFacts(t, svc, "app-a")
	appB := subscribeFacts(t, svc, "app-b")

	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_iso", Title: "Iso", Harness: "omp", Workspace: "/tmp/iso-ws"}); err != nil {
		t.Fatalf("failed to register the session: %v", err)
	}
	if update := awaitSessionFact(t, appA); update.Event != model.SessionEventRegistered || update.Fact.SessionID != "sess_iso" {
		t.Fatalf("unexpected registration fact for App A: %+v", update)
	}
	if update := awaitSessionFact(t, appB); update.Event != model.SessionEventRegistered || update.Fact.SessionID != "sess_iso" {
		t.Fatalf("unexpected registration fact for App B: %+v", update)
	}
	if err := svc.EndSession(ctx, "sess_iso"); err != nil {
		t.Fatalf("failed to end the session: %v", err)
	}

	endedA := awaitSessionFact(t, appA)
	if endedA.Event != model.SessionEventEnded || endedA.Fact.EndedAt == nil || endedA.Fact.EndedAt.IsZero() {
		t.Fatalf("unexpected end fact for App A: %+v", endedA.Fact)
	}
	recorded := *endedA.Fact.EndedAt

	// App A corrupts the copy it received.
	*endedA.Fact.EndedAt = time.Time{}

	endedB := awaitSessionFact(t, appB)
	if endedB.Event != model.SessionEventEnded || endedB.Fact.EndedAt == nil {
		t.Fatalf("unexpected end fact for App B: %+v", endedB.Fact)
	}
	if !endedB.Fact.EndedAt.Equal(recorded) {
		t.Fatalf("App A's mutation leaked into App B: got %v, want %v", endedB.Fact.EndedAt, recorded)
	}

	persisted, err := svc.SessionFact(ctx, "sess_iso")
	if err != nil {
		t.Fatalf("failed to read the persisted fact: %v", err)
	}
	if persisted.EndedAt == nil || !persisted.EndedAt.Equal(recorded) {
		t.Fatalf("App A's mutation leaked into the persisted fact: got %+v, want %v", persisted.EndedAt, recorded)
	}
}

// TestSubscriptionDetachAndReplaceStopOldDelivery pins the per-App
// subscription lifecycle: a replacement closes the old channel so it never
// sees another fact, a stale detach cannot silence the replacement, and
// detaching the live subscription stops its delivery without touching another
// App.
func TestSubscriptionDetachAndReplaceStopOldDelivery(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, Options{})
	first, detachFirst := svc.SubscribeSessionFacts("app")
	second, detachSecond := svc.SubscribeSessionFacts("app")

	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_repl_one", Title: "One"}); err != nil {
		t.Fatalf("failed to register the session: %v", err)
	}
	if update := awaitSessionFact(t, second); update.Fact.SessionID != "sess_repl_one" {
		t.Fatalf("unexpected fact for the replacement subscription: %+v", update)
	}
	if update, ok := <-first; ok {
		t.Fatalf("the replaced subscription must be closed, got %+v", update)
	}

	// A stale detach of the replaced generation must not silence the live one.
	detachFirst()
	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_repl_two", Title: "Two"}); err != nil {
		t.Fatalf("failed to register the session: %v", err)
	}
	if update := awaitSessionFact(t, second); update.Fact.SessionID != "sess_repl_two" {
		t.Fatalf("a stale detach must not stop the live subscription, got %+v", update)
	}

	// Detaching the live subscription closes it: no new fact enters.
	detachSecond()
	other := subscribeFacts(t, svc, "other")
	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_repl_three", Title: "Three"}); err != nil {
		t.Fatalf("failed to register the session: %v", err)
	}
	if update, ok := <-second; ok {
		t.Fatalf("a detached subscription must be closed, got %+v", update)
	}
	// Another App still observes the new fact.
	if update := awaitSessionFact(t, other); update.Fact.SessionID != "sess_repl_three" {
		t.Fatalf("unexpected fact for the other App: %+v", update)
	}
}

// TestSubscriptionOverflowDropsNotificationButFactsStayReadable pins the
// bounded-mailbox contract: a mailbox at its bound drops the excess instead of
// delaying registration, and every dropped fact stays readable through Core.
func TestSubscriptionOverflowDropsNotificationButFactsStayReadable(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, Options{})
	stalled := subscribeFacts(t, svc, "stalled") // never read

	total := sessionFactSubscriptionSize + 8
	for i := range total {
		id := fmt.Sprintf("sess_overflow_%d", i)
		if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: id, Title: "Overflow"}); err != nil {
			t.Fatalf("registration %s must not wait on a full mailbox: %v", id, err)
		}
	}

	// The mailbox holds exactly its bound; the excess facts were dropped.
	received := 0
drain:
	for {
		select {
		case _, ok := <-stalled:
			if !ok {
				t.Fatal("the live subscription must not be closed")
			}
			received++
		default:
			break drain
		}
	}
	if received != sessionFactSubscriptionSize {
		t.Fatalf("mailbox holds %d facts, want the bound %d", received, sessionFactSubscriptionSize)
	}

	// Every fact, including the dropped ones, stays readable through Core.
	all, err := svc.SessionFacts(ctx)
	if err != nil {
		t.Fatalf("failed to read the facts: %v", err)
	}
	if len(all) != total {
		t.Fatalf("read %d facts, want %d", len(all), total)
	}
	for _, fact := range all {
		if fact.Status != "active" {
			t.Fatalf("unexpected persisted fact: %+v", fact)
		}
	}
}

// TestSessionFactsSurviveRestartWithoutReplay proves the fact is
// Core-persisted state: a restarted gateway still reports the end, and a fresh
// subscription receives nothing - subscribing never replays history.
func TestSessionFactsSurviveRestartWithoutReplay(t *testing.T) {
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
	facts := subscribeFacts(t, second, "task")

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
	case update := <-facts:
		t.Fatalf("a restart must not replay facts, got %+v", update)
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
