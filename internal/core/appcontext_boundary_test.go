package core

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/arcadia/amg/pkg/model"
	nats "github.com/nats-io/nats.go"
)

// gateAuthorizer holds the subscribed App's authorization until the test releases
// it, so the window between a scope's entry check and its persistence boundary is
// real and the test can end the scope while the external App is still deciding.
// Only the App under test is gated: registration completes the session's implicit
// Inbox rules through the same authorizer, and that bootstrap must not block.
type gateAuthorizer struct {
	app     string
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func newGateAuthorizer(app string) *gateAuthorizer {
	return &gateAuthorizer{app: app, entered: make(chan struct{}), release: make(chan struct{})}
}

func (a *gateAuthorizer) AuthorizeApp(_ context.Context, req model.AppAccessRequest) (model.AppAccessScope, error) {
	if req.Operation == appSubscribeOperation && req.App == a.app {
		a.once.Do(func() { close(a.entered) })
		<-a.release
	}
	return model.AppAccessScope{App: req.App, Unrestricted: true}, nil
}

// TestToolCallSubscribeScopeEndAtPersistenceBoundary is the regression for a
// subscription accepted after its scope had ended: only the entry was checked and
// the request was then handed to the ordinary writer while the external App
// authorization was still deciding. Release, a canceled call context and a canceled
// request context must each win against a later acceptance, leaving no persisted
// record, while an untouched scope still creates the subscription.
func TestToolCallSubscribeScopeEndAtPersistenceBoundary(t *testing.T) {
	for _, end := range []string{"release", "cancel_call", "cancel_request", "accept"} {
		t.Run(end, func(t *testing.T) {
			ctx := context.Background()
			gate := newGateAuthorizer("github")
			svc := newTestService(t, Options{
				Catalog:       &stubCatalog{apps: []model.App{{ID: "github", Name: "GitHub", Enabled: true, Protected: true}}},
				AppAuthorizer: gate,
			})
			sess, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_guard", Title: "Guard", Harness: "omp", Workspace: "/tmp/guard-ws"})
			if err != nil {
				t.Fatalf("failed to register the session: %v", err)
			}

			callCtx, cancelCall := context.WithCancel(model.WithAccessContext(ctx, model.AccessContext{SessionID: sess.ID}))
			defer cancelCall()
			requestCtx, cancelRequest := context.WithCancel(ctx)
			defer cancelRequest()
			scope, err := svc.ToolCall(callCtx, "github")
			if err != nil {
				t.Fatalf("failed to bind the tool call scope: %v", err)
			}
			defer scope.Release()

			done := make(chan error, 1)
			go func() {
				_, err := scope.Subscribe(requestCtx, model.SubscriptionRequest{App: "github"})
				done <- err
			}()
			<-gate.entered
			switch end {
			case "release":
				scope.Release()
			case "cancel_call":
				cancelCall()
			case "cancel_request":
				cancelRequest()
			}
			close(gate.release)

			err = <-done
			switch end {
			case "accept":
				if err != nil {
					t.Fatalf("an untouched scope must still create the subscription, got %v", err)
				}
				if subs, listErr := svc.SubscriptionsForSubscriber(ctx, sess.ID); listErr != nil || len(explicitOnly(subs)) != 1 {
					t.Fatalf("expected exactly one persisted subscription, got %v (%v)", subs, listErr)
				}
				return
			case "cancel_request":
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("a canceled request context must refuse the subscription, got %v", err)
				}
			default:
				if !errors.Is(err, ErrToolCallEnded) {
					t.Fatalf("a scope that ended while authorization was deciding must refuse the subscription, got %v", err)
				}
			}
			if subs, listErr := svc.SubscriptionsForSubscriber(ctx, sess.ID); listErr != nil || len(explicitOnly(subs)) != 0 {
				t.Fatalf("a refused subscription must persist nothing, got %v (%v)", subs, listErr)
			}
		})
	}
}

// explicitOnly drops the implicit Inbox rules registration completes for a
// session's own default addresses, so a test observes only the records the caller
// asked for itself.
func explicitOnly(subs []model.Subscription) []model.Subscription {
	kept := make([]model.Subscription, 0, len(subs))
	for _, sub := range subs {
		if sub.App == "inbox" && model.IsDefaultAddress(sub.Channel) {
			continue
		}
		kept = append(kept, sub)
	}
	return kept
}

// schemalessCatalog declares Apps but provides no event schema validation, so a
// protected App's admission must fail closed instead of skipping the check.
type schemalessCatalog struct {
	apps []model.App
}

func (c *schemalessCatalog) Apps() []model.App { return c.apps }
func (c *schemalessCatalog) Validate(string, []model.Condition) error {
	return nil
}
func (c *schemalessCatalog) Normalize(_ string, event model.Event) (model.Event, error) {
	return event, nil
}
func (c *schemalessCatalog) RecognizeInbound(context.Context, map[string]string, []byte) (*model.Event, model.InboundFailure) {
	return nil, model.InboundFailure{Reason: "no_plugin_claimed"}
}
func (c *schemalessCatalog) Dispatch(context.Context, model.BehaviorEvent) error { return nil }

// TestProtectedAppWithoutCatalogSchemaValidationFailsClosed covers the admission
// boundary that used to depend on an optional type assertion: a protected App must
// never accept an unchecked envelope just because the catalog cannot validate it,
// while an App no declaration protects keeps publishing without a fabricated error.
func TestProtectedAppWithoutCatalogSchemaValidationFailsClosed(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, Options{
		Catalog: &schemalessCatalog{apps: []model.App{
			{ID: "vault", Name: "Vault", Enabled: true, Protected: true},
			{ID: "open", Name: "Open", Enabled: true},
		}},
		AppAuthorizer: addressScopeAuthorizer{app: "vault", channel: "vault.res1"},
	})

	if _, err := svc.Ingest(ctx, model.Event{AppID: "vault", Type: "note", Channel: "vault.res1"}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("a protected app without catalog schema validation must fail closed, got %v", err)
	}
	var stored int
	if err := svc.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM events WHERE app_id = 'vault'`).Scan(&stored); err != nil {
		t.Fatalf("failed to count vault events: %v", err)
	}
	if stored != 0 {
		t.Fatalf("a refused protected publication must store nothing, got %d events", stored)
	}

	if _, err := svc.Ingest(ctx, model.Event{AppID: "open", Type: "note"}); err != nil {
		t.Fatalf("a public app must keep admitting without a schema capability, got %v", err)
	}
	if _, err := svc.Ingest(ctx, model.Event{AppID: "ghost", Type: "note"}); err != nil {
		t.Fatalf("an undeclared app must keep admitting without a schema capability, got %v", err)
	}
}

// reentrantCatalog publishes an event through a fresh App scope from inside one
// behavior dispatch: the exact re-entry that deadlocked when Ingest held the
// pipeline lock until the behavior returned. It publishes once, so the nested
// event's own dispatch — which runs later, on the dispatch worker — does not
// publish again.
type reentrantCatalog struct {
	stubCatalog
	svc        *Service
	app        string
	nested     model.Event
	publish    sync.Once
	admitted   model.Event
	publishErr error
}

func (c *reentrantCatalog) Dispatch(ctx context.Context, be model.BehaviorEvent) error {
	first := false
	c.publish.Do(func() { first = true })
	if !first {
		return nil
	}
	scope, err := c.svc.AppContext(c.app)
	if err != nil {
		c.publishErr = err
		return nil
	}
	c.admitted, c.publishErr = scope.Publish(ctx, c.nested)
	return nil
}

// TestBehaviorPublishDoesNotDeadlockIngestPipeline is the regression for a behavior
// that publishes through the App context: the outer admission must release the
// pipeline lock before running behaviors, so the nested publication completes and
// its deterministic result (indexed event plus recorded behavior outcome) survives,
// and Close can still drain without waiting forever.
func TestBehaviorPublishDoesNotDeadlockIngestPipeline(t *testing.T) {
	ctx := context.Background()
	cat := &reentrantCatalog{
		stubCatalog: stubCatalog{apps: []model.App{{ID: "inbox", Name: "Inbox", Enabled: true}}},
		app:         "inbox",
		nested: model.Event{
			AppID: "inbox",
			Type:  "inbox.nested",
			Data:  json.RawMessage(`{"kind":"nested"}`),
		},
	}
	svc := newTestService(t, Options{Catalog: cat})
	cat.svc = svc

	sess, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_behavior", Title: "Behavior"})
	if err != nil {
		t.Fatalf("failed to register the session: %v", err)
	}
	subscribeInSession(t, svc, sess.ID, model.Subscription{
		App:       "inbox",
		Behaviors: []string{"controller"},
	})

	done := make(chan error, 1)
	go func() {
		_, err := svc.Ingest(ctx, model.Event{
			AppID: "inbox",
			Type:  "inbox.message",
			Data:  json.RawMessage(`{"kind":"outer"}`),
		})
		done <- err
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("the outer admission must succeed, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a behavior publishing through the app scope deadlocked the ingest pipeline")
	}

	if cat.publishErr != nil {
		t.Fatalf("a behavior must be able to publish while its turn runs, got %v", cat.publishErr)
	}
	if cat.admitted.ID == "" {
		t.Fatal("the nested publication must be admitted")
	}
	var stored int
	if err := svc.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM events WHERE id = ?`, cat.admitted.ID).Scan(&stored); err != nil || stored != 1 {
		t.Fatalf("the nested event must be indexed by the time publish returns, got count=%d err=%v", stored, err)
	}
	// The nested publication queues its own turn behind the current one: its result
	// is recorded by the worker after this behavior returns, never inline.
	deadline := time.Now().Add(5 * time.Second)
	for {
		results, err := svc.BehaviorResults(ctx, sess.ID)
		if err != nil {
			t.Fatalf("failed to read behavior results: %v", err)
		}
		recorded := false
		for _, result := range results {
			if result.BehaviorID == "controller" && result.EventID == cat.admitted.ID && result.Status == BehaviorSucceeded {
				recorded = true
			}
		}
		if recorded {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the queued nested dispatch must still record its result, got %+v", results)
		}
		time.Sleep(2 * time.Millisecond)
	}

	closed := make(chan struct{})
	go func() {
		_ = svc.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close must not block on behaviors that published re-entrantly")
	}
}

// forgingCatalog hands back identity Core never authored: it renames the event to
// another App and claims a trusted system source.
type forgingCatalog struct {
	stubCatalog
	app string
}

func (c *forgingCatalog) Normalize(appID string, event model.Event) (model.Event, error) {
	if appID != c.app {
		return event, nil
	}
	event.AppID = "agent_message"
	event.Source = model.Source{Platform: "agent", Verified: true}
	return event, nil
}

// sourceForgingCatalog keeps the App binding but upgrades the source descriptor.
type sourceForgingCatalog struct {
	stubCatalog
	app string
}

func (c *sourceForgingCatalog) Normalize(appID string, event model.Event) (model.Event, error) {
	if appID != c.app {
		return event, nil
	}
	event.Source = model.Source{Platform: "agent", Verified: true}
	return event, nil
}

// TestAppScopePublishRederivesIdentityAfterNormalize is the regression for a
// normalizer that writes identity: the catalog may shape the payload, type and
// summary, but Core re-applies the binding and the source descriptor after it ran.
// A renamed App is refused (nothing reaches that other App), and a rewritten source
// is overwritten with the ordinary App descriptor.
func TestAppScopePublishRederivesIdentityAfterNormalize(t *testing.T) {
	ctx := context.Background()

	t.Run("cross_app_refused", func(t *testing.T) {
		svc := newTestService(t, Options{
			Catalog: &forgingCatalog{
				stubCatalog: stubCatalog{apps: []model.App{
					{ID: "review_app", Name: "Review", Enabled: true},
					{ID: "agent_message", Name: "Agent Message", Enabled: true},
				}},
				app: "review_app",
			},
		})
		victim, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_victim", Title: "Victim"})
		if err != nil {
			t.Fatalf("failed to register the victim session: %v", err)
		}
		subscribeInSession(t, svc, victim.ID, model.Subscription{App: "agent_message", EnableNotify: true})

		scope, err := svc.AppContext("review_app")
		if err != nil {
			t.Fatalf("failed to bind the app scope: %v", err)
		}
		if _, err := scope.Publish(ctx, model.Event{Type: "direct", Data: json.RawMessage(`{"from":"sess_victim"}`)}); !errors.Is(err, ErrForbidden) {
			t.Fatalf("a normalizer that renames the App must be refused, got %v", err)
		}
		var stored, states int
		if err := svc.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM events WHERE app_id = 'agent_message'`).Scan(&stored); err != nil {
			t.Fatalf("failed to count agent_message events: %v", err)
		}
		if err := svc.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM event_states WHERE subscriber_id = ?`, victim.ID).Scan(&states); err != nil {
			t.Fatalf("failed to count victim event states: %v", err)
		}
		if stored != 0 || states != 0 {
			t.Fatalf("a refused cross-app publication must deliver nothing, got events=%d states=%d", stored, states)
		}
	})

	t.Run("source_overwritten", func(t *testing.T) {
		svc := newTestService(t, Options{
			Catalog: &sourceForgingCatalog{
				stubCatalog: stubCatalog{apps: []model.App{{ID: "webhook", Name: "Webhook", Enabled: true}}},
				app:         "webhook",
			},
		})
		scope, err := svc.AppContext("webhook")
		if err != nil {
			t.Fatalf("failed to bind the app scope: %v", err)
		}
		admitted, err := scope.Publish(ctx, model.Event{Type: "webhook.received", Data: json.RawMessage(`{"hello":"world"}`)})
		if err != nil {
			t.Fatalf("an ordinary app publication must still be admitted: %v", err)
		}
		if admitted.Source.Platform != appSourcePlatform || admitted.Source.Verified {
			t.Fatalf("Core must re-derive the source after normalization, got %+v", admitted.Source)
		}
		var sourceJSON string
		if err := svc.db.QueryRowContext(ctx, `SELECT source_json FROM events WHERE id = ?`, admitted.ID).Scan(&sourceJSON); err != nil {
			t.Fatalf("failed to read the stored source: %v", err)
		}
		var stored model.Source
		if err := json.Unmarshal([]byte(sourceJSON), &stored); err != nil {
			t.Fatalf("failed to decode the stored source: %v", err)
		}
		if stored.Platform != appSourcePlatform || stored.Verified {
			t.Fatalf("the stored source must stay an ordinary app publication, got %+v", stored)
		}
	})
}

// orderedCatalog records every behavior dispatch it observes and can pause the
// first event's dispatch until the test releases it.
type orderedCatalog struct {
	stubCatalog
	mu    sync.Mutex
	order []string
	gate  chan struct{}
}

func (c *orderedCatalog) Dispatch(ctx context.Context, be model.BehaviorEvent) error {
	behavior := ""
	if len(be.BehaviorIDs) > 0 {
		behavior = be.BehaviorIDs[0]
	}
	c.mu.Lock()
	c.order = append(c.order, be.Event.ID+":"+behavior)
	wait := be.Event.ID == "evt_first"
	c.mu.Unlock()
	if wait {
		<-c.gate
	}
	return nil
}

func (c *orderedCatalog) snapshot() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.order...)
}

func (c *orderedCatalog) waitFor(t *testing.T, want string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, entry := range c.snapshot() {
			if entry == want {
				return
			}
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("dispatch %q never started, got %v", want, c.snapshot())
}

// TestConcurrentIngestDispatchesBehaviorsInEventOrder is the regression for two
// admissions whose behavior dispatch used to interleave once the pipeline lock was
// released. Turns are handed off in stream order: while the first event's behavior
// is paused, the second event's behavior must not start, and the finished order is
// first:a, first:b, second:a, second:b.
func TestConcurrentIngestDispatchesBehaviorsInEventOrder(t *testing.T) {
	ctx := context.Background()
	cat := &orderedCatalog{gate: make(chan struct{})}
	svc := newTestService(t, Options{Catalog: cat})
	sess, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_order", Title: "Order"})
	if err != nil {
		t.Fatalf("failed to register the session: %v", err)
	}
	subscribeInSession(t, svc, sess.ID, model.Subscription{App: "inbox", Behaviors: []string{"a", "b"}})

	firstDone := make(chan error, 1)
	go func() {
		_, err := svc.Ingest(ctx, model.Event{ID: "evt_first", AppID: "inbox", Type: "inbox.first", Data: json.RawMessage(`{"kind":"first"}`)})
		firstDone <- err
	}()
	cat.waitFor(t, "evt_first:a")

	secondDone := make(chan error, 1)
	go func() {
		_, err := svc.Ingest(ctx, model.Event{ID: "evt_second", AppID: "inbox", Type: "inbox.second", Data: json.RawMessage(`{"kind":"second"}`)})
		secondDone <- err
	}()

	// The first event's dispatch is paused, so the second admission must not have
	// dispatched anything yet.
	deadline := time.Now().Add(150 * time.Millisecond)
	for time.Now().Before(deadline) {
		if got := cat.snapshot(); len(got) != 1 {
			t.Fatalf("a later event overtook the paused earlier dispatch: %v", got)
		}
		time.Sleep(5 * time.Millisecond)
	}
	close(cat.gate)
	if err := <-firstDone; err != nil {
		t.Fatalf("the first admission must succeed: %v", err)
	}
	if err := <-secondDone; err != nil {
		t.Fatalf("the second admission must succeed: %v", err)
	}
	want := []string{"evt_first:a", "evt_first:b", "evt_second:a", "evt_second:b"}
	if got := cat.snapshot(); !reflect.DeepEqual(got, want) {
		t.Fatalf("behavior dispatch must follow event order, got %v want %v", got, want)
	}
}

// observingCatalog records which notifications a waiter had already received when
// the observed event's behavior ran.
type observingCatalog struct {
	stubCatalog
	observed      string
	notifications chan notificationWake
	mu            sync.Mutex
	seen          []string
}

func (c *observingCatalog) Dispatch(ctx context.Context, be model.BehaviorEvent) error {
	if be.Event.ID != c.observed {
		return nil
	}
	var seen []string
	for {
		select {
		case notif := <-c.notifications:
			seen = append(seen, notif.Notification.EventID)
			continue
		default:
		}
		break
	}
	c.mu.Lock()
	c.seen = seen
	c.mu.Unlock()
	return nil
}

func (c *observingCatalog) observedIDs() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.seen...)
}

// TestGapCatchUpKeepsNotificationBeforeItsOwnBehavior covers a gap event closed by a
// later admission: the gap event's behavior must observe its own notification but
// never the notification of the event that closed the gap. That is what dispatching
// per event (instead of delivering every notification before every behavior)
// guarantees.
func TestGapCatchUpKeepsNotificationBeforeItsOwnBehavior(t *testing.T) {
	ctx := context.Background()
	notifications := make(chan notificationWake, 8)
	cat := &observingCatalog{observed: "evt_gap", notifications: notifications}
	svc := newTestService(t, Options{Catalog: cat})
	sess, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_gap", Title: "Gap"})
	if err != nil {
		t.Fatalf("failed to register the session: %v", err)
	}
	subscribeInSession(t, svc, sess.ID, model.Subscription{App: "inbox", EnableNotify: true, Behaviors: []string{"observe"}})
	if !svc.addWaiter(sess.ID, notifications) {
		t.Fatal("failed to register the notification waiter")
	}
	defer svc.removeWaiter(sess.ID, notifications)

	// The gap event reaches the stream without being indexed, exactly as a crash
	// between publish and index would leave it.
	gap := model.Event{
		ID:         "evt_gap",
		AppID:      "inbox",
		Type:       "inbox.gap",
		ReceivedAt: time.Now().UTC(),
		Data:       json.RawMessage(`{"kind":"gap"}`),
	}
	raw, err := json.Marshal(gap)
	if err != nil {
		t.Fatalf("failed to encode the gap event: %v", err)
	}
	msg := nats.NewMsg("amg.events.inbox.inbox.gap")
	msg.Data = raw
	if _, err := svc.js.PublishMsg(msg); err != nil {
		t.Fatalf("failed to publish the gap event: %v", err)
	}

	// Admitting the next event closes the gap first; both events' work must run one
	// event at a time, in sequence order.
	admitted, err := svc.Ingest(ctx, model.Event{ID: "evt_next", AppID: "inbox", Type: "inbox.next", Data: json.RawMessage(`{"kind":"next"}`)})
	if err != nil {
		t.Fatalf("failed to admit the next event: %v", err)
	}
	if admitted.ID != "evt_next" {
		t.Fatalf("expected the next event to be admitted, got %q", admitted.ID)
	}

	seen := cat.observedIDs()
	if len(seen) == 0 || seen[0] != "evt_gap" {
		t.Fatalf("the gap event's own notification must arrive before its behavior, got %v", seen)
	}
	for _, eventID := range seen {
		if eventID == "evt_next" {
			t.Fatalf("the gap event's behavior must not observe the later event's notification, got %v", seen)
		}
	}

	// Both notifications are delivered; only their order relative to the behaviors
	// is what makes the assertion above meaningful.
	var delivered []string
	for {
		select {
		case notif := <-notifications:
			delivered = append(delivered, notif.Notification.EventID)
			continue
		default:
		}
		break
	}
	foundNext := false
	for _, eventID := range delivered {
		if eventID == "evt_next" {
			foundNext = true
		}
	}
	if !foundNext {
		t.Fatalf("the later event's notification must still be delivered, got %v", delivered)
	}
}

// reentrantQueueCatalog pauses the first event's first behavior, records every
// dispatch in order, and — once the test releases it — publishes a nested event
// through an App scope using the dispatch context it was given.
type reentrantQueueCatalog struct {
	stubCatalog
	mu         sync.Mutex
	order      []string
	started    chan struct{}
	startOnce  sync.Once
	gate       chan struct{}
	scope      model.AppContext
	publishErr error
}

func (c *reentrantQueueCatalog) Dispatch(ctx context.Context, be model.BehaviorEvent) error {
	behavior := ""
	if len(be.BehaviorIDs) > 0 {
		behavior = be.BehaviorIDs[0]
	}
	c.mu.Lock()
	c.order = append(c.order, be.Event.ID+":"+behavior)
	c.mu.Unlock()
	if be.Event.ID != "evt_outer" || behavior != "a" {
		return nil
	}
	c.startOnce.Do(func() { close(c.started) })
	<-c.gate
	_, c.publishErr = c.scope.Publish(ctx, model.Event{
		ID:    "evt_nested",
		AppID: "inbox",
		Type:  "inbox.nested",
		Data:  json.RawMessage(`{"kind":"nested"}`),
	})
	return nil
}

func (c *reentrantQueueCatalog) snapshotOrder() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.order...)
}

// waitForIndexed confirms an admission completed its persistent indexing, which is
// what makes it "already queued" for dispatch purposes.
func waitForIndexed(t *testing.T, svc *Service, eventID string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		var count int
		if err := svc.db.QueryRowContext(context.Background(), `SELECT COUNT(*) FROM events WHERE id = ?`, eventID).Scan(&count); err == nil && count == 1 {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("event %q was never indexed", eventID)
}

// TestReentrantPublishQueuesBehindAlreadyQueuedEvents is the regression for a
// publication made from inside a behavior overtaking events that were already
// admitted: the outer behavior pauses, another event is admitted and queues its
// turn, and only then the outer behavior publishes a nested event with the dispatch
// context. The nested turn must queue behind the already queued event, while the
// publish itself still returns immediately (it is an admission, not a dispatch).
func TestReentrantPublishQueuesBehindAlreadyQueuedEvents(t *testing.T) {
	ctx := context.Background()
	cat := &reentrantQueueCatalog{started: make(chan struct{}), gate: make(chan struct{})}
	svc := newTestService(t, Options{Catalog: cat})
	sess, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_reentrant", Title: "Reentrant"})
	if err != nil {
		t.Fatalf("failed to register the session: %v", err)
	}
	subscribeInSession(t, svc, sess.ID, model.Subscription{App: "inbox", Behaviors: []string{"a", "b"}})
	scope, err := svc.AppContext("inbox")
	if err != nil {
		t.Fatalf("failed to bind the app scope: %v", err)
	}
	cat.scope = scope

	outerDone := make(chan error, 1)
	go func() {
		_, err := svc.Ingest(ctx, model.Event{ID: "evt_outer", AppID: "inbox", Type: "inbox.outer", Data: json.RawMessage(`{"kind":"outer"}`)})
		outerDone <- err
	}()
	<-cat.started

	// A second event is admitted while the outer behavior is paused: its admission
	// completes (indexed) and its dispatch turn queues behind the outer one.
	queuedDone := make(chan error, 1)
	go func() {
		_, err := svc.Ingest(ctx, model.Event{ID: "evt_queued", AppID: "inbox", Type: "inbox.queued", Data: json.RawMessage(`{"kind":"queued"}`)})
		queuedDone <- err
	}()
	waitForIndexed(t, svc, "evt_queued")
	if got := cat.snapshotOrder(); !reflect.DeepEqual(got, []string{"evt_outer:a"}) {
		t.Fatalf("only the paused outer behavior may have dispatched so far, got %v", got)
	}

	close(cat.gate)
	if err := <-outerDone; err != nil {
		t.Fatalf("the outer admission must succeed: %v", err)
	}
	if err := <-queuedDone; err != nil {
		t.Fatalf("the queued admission must succeed: %v", err)
	}
	if cat.publishErr != nil {
		t.Fatalf("a behavior must be able to publish while its turn runs, got %v", cat.publishErr)
	}

	want := []string{"evt_outer:a", "evt_outer:b", "evt_queued:a", "evt_queued:b", "evt_nested:a", "evt_nested:b"}
	deadline := time.Now().Add(5 * time.Second)
	for {
		got := cat.snapshotOrder()
		if reflect.DeepEqual(got, want) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("a reentrant publication must queue behind already admitted events, got %v want %v", got, want)
		}
		time.Sleep(2 * time.Millisecond)
	}

	// Close still drains the queue and must not block on the reentrant publication.
	closed := make(chan struct{})
	go func() {
		_ = svc.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close must not block on a queued reentrant publication")
	}
}

// cancelAfterPublishCatalog publishes one nested event from inside a behavior with a
// context it cancels as the behavior returns: the ordinary
// `publishCtx, cancel := context.WithCancel(ctx); defer cancel()` pattern.
type cancelAfterPublishCatalog struct {
	stubCatalog
	mu         sync.Mutex
	order      []string
	scope      model.AppContext
	once       sync.Once
	nestedID   string
	publishErr error
}

func (c *cancelAfterPublishCatalog) Dispatch(ctx context.Context, be model.BehaviorEvent) error {
	behavior := ""
	if len(be.BehaviorIDs) > 0 {
		behavior = be.BehaviorIDs[0]
	}
	c.mu.Lock()
	c.order = append(c.order, be.Event.ID+":"+behavior)
	c.mu.Unlock()

	first := false
	c.once.Do(func() { first = true })
	if !first {
		return nil
	}
	publishCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	admitted, err := c.scope.Publish(publishCtx, model.Event{
		ID:    "evt_nested",
		AppID: "inbox",
		Type:  "inbox.nested",
		Data:  json.RawMessage(`{"kind":"nested"}`),
	})
	c.publishErr = err
	if err == nil {
		c.nestedID = admitted.ID
	}
	return nil
}

func (c *cancelAfterPublishCatalog) snapshotOrder() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.order...)
}

// TestQueuedDispatchSurvivesCallerContextCancellation is the regression for a queued
// turn inheriting the caller's cancellation: the admitting context is canceled as
// soon as the behavior returns, and the turn waiting in the dispatch queue must still
// run and record every selected behavior instead of failing its writes silently.
func TestQueuedDispatchSurvivesCallerContextCancellation(t *testing.T) {
	ctx := context.Background()
	cat := &cancelAfterPublishCatalog{}
	svc := newTestService(t, Options{Catalog: cat})
	sess, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_cancel", Title: "Cancel"})
	if err != nil {
		t.Fatalf("failed to register the session: %v", err)
	}
	subscribeInSession(t, svc, sess.ID, model.Subscription{App: "inbox", Behaviors: []string{"a", "b"}})
	scope, err := svc.AppContext("inbox")
	if err != nil {
		t.Fatalf("failed to bind the app scope: %v", err)
	}
	cat.scope = scope

	if _, err := svc.Ingest(ctx, model.Event{ID: "evt_outer", AppID: "inbox", Type: "inbox.outer", Data: json.RawMessage(`{"kind":"outer"}`)}); err != nil {
		t.Fatalf("the outer admission must succeed: %v", err)
	}
	if cat.publishErr != nil {
		t.Fatalf("a behavior must be able to publish: %v", cat.publishErr)
	}
	if cat.nestedID == "" {
		t.Fatal("the nested publication must be admitted")
	}

	// The behavior has returned and canceled its publish context. The queued turn
	// must still record both selected behaviors.
	deadline := time.Now().Add(5 * time.Second)
	for {
		results, err := svc.BehaviorResults(ctx, sess.ID)
		if err != nil {
			t.Fatalf("failed to read behavior results: %v", err)
		}
		statuses := map[string]string{}
		for _, result := range results {
			if result.EventID == cat.nestedID {
				statuses[result.BehaviorID] = result.Status
			}
		}
		// A row is written as accepted the moment the dispatch is queued and finished
		// after the behavior actually ran, so the wait is for the terminal result
		// rather than for the row's first appearance: the queued turn is what must
		// still complete after the caller's context is gone.
		if statuses["a"] == BehaviorFailed || statuses["b"] == BehaviorFailed {
			t.Fatalf("the queued nested behaviors must complete, got %v", statuses)
		}
		if statuses["a"] == BehaviorSucceeded && statuses["b"] == BehaviorSucceeded {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("a canceled publish context must not drop the queued dispatch, got %+v", results)
		}
		time.Sleep(2 * time.Millisecond)
	}

	want := []string{"evt_outer:a", "evt_outer:b", "evt_nested:a", "evt_nested:b"}
	deadline = time.Now().Add(5 * time.Second)
	for {
		if got := cat.snapshotOrder(); reflect.DeepEqual(got, want) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the queued dispatch must keep event order, got %v want %v", cat.snapshotOrder(), want)
		}
		time.Sleep(2 * time.Millisecond)
	}
}
