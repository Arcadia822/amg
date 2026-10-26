package core

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/arcadia/amg/internal/model"
)

// gateAuthorizer holds one subscribe authorization until the test releases it, so
// the window between a scope's entry check and its persistence boundary is real and
// the test can end the scope while the external App is still deciding.
type gateAuthorizer struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func newGateAuthorizer() *gateAuthorizer {
	return &gateAuthorizer{entered: make(chan struct{}), release: make(chan struct{})}
}

func (a *gateAuthorizer) AuthorizeApp(_ context.Context, req model.AppAccessRequest) (model.AppAccessScope, error) {
	if req.Operation == "subscribe" {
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
			gate := newGateAuthorizer()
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
				if subs, listErr := svc.SubscriptionsForSubscriber(ctx, sess.ID); listErr != nil || len(subs) != 1 {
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
			if subs, listErr := svc.SubscriptionsForSubscriber(ctx, sess.ID); listErr != nil || len(subs) != 0 {
				t.Fatalf("a refused subscription must persist nothing, got %v (%v)", subs, listErr)
			}
		})
	}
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
func (c *schemalessCatalog) Recognize(context.Context, map[string]string, json.RawMessage) (model.Event, error) {
	return model.Event{}, errStubUnsupported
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
// pipeline lock until the behavior returned. The nested admission selects the same
// behavior again, and that inner dispatch returns instead of publishing again.
type reentrantCatalog struct {
	stubCatalog
	svc        *Service
	app        string
	nested     model.Event
	inFlight   atomic.Bool
	admitted   model.Event
	publishErr error
}

func (c *reentrantCatalog) Dispatch(ctx context.Context, be model.BehaviorEvent) error {
	if !c.inFlight.CompareAndSwap(false, true) {
		return nil
	}
	defer c.inFlight.Store(false)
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
		t.Fatalf("the nested publication must complete before the behavior returns, got %v", cat.publishErr)
	}
	if cat.admitted.ID == "" {
		t.Fatal("the nested publication must be admitted")
	}
	var stored int
	if err := svc.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM events WHERE id = ?`, cat.admitted.ID).Scan(&stored); err != nil || stored != 1 {
		t.Fatalf("the nested event must be indexed, got count=%d err=%v", stored, err)
	}
	results, err := svc.BehaviorResults(ctx, sess.ID)
	if err != nil {
		t.Fatalf("failed to read behavior results: %v", err)
	}
	recorded := false
	for _, result := range results {
		if result.BehaviorID == "controller" && result.EventID != "" && result.Status == BehaviorSucceeded {
			recorded = true
		}
	}
	if !recorded {
		t.Fatalf("the behavior outcome must still be recorded deterministically, got %+v", results)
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
