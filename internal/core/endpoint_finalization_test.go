package core

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

func TestEndpointNeverAcquiredShutdownFinalizesSubscriptions(t *testing.T) {
	for _, failure := range []string{"before-core", "cancelled-before-commit"} {
		t.Run(failure, func(t *testing.T) {
			ctx := context.Background()
			svc := newTestService(t, lifecycleOptions(t))
			session := registerLifecycleSession(t, svc, "never-attached")
			subscribeInSession(t, svc, session.ID, model.Subscription{
				App: "github", Deadline: time.Now().UTC().Add(time.Hour).Format(time.RFC3339Nano),
			})
			if schedules := deadlineSchedules(t, svc, true); len(schedules) != 1 {
				t.Fatalf("subscription did not arm its deadline: %+v", schedules)
			}
			if failure == "cancelled-before-commit" {
				attemptCtx, cancel := context.WithCancel(ctx)
				cancel()
				if _, err := svc.AttachEndpointOwnership(attemptCtx, session.ID, "", "process-a"); !errors.Is(err, context.Canceled) {
					t.Fatalf("cancelled acquisition did not fail before commit: %v", err)
				}
			}
			if err := svc.EndSessionOwnership(ctx, session.ID, "fabricated-generation", "process-a"); !errors.Is(err, ErrInvalid) {
				t.Fatalf("an unacquired generation was accepted: %v", err)
			}
			if err := svc.EndSessionOwnership(ctx, session.ID, "", "process-a"); err != nil {
				t.Fatalf("explicit shutdown before acquisition failed: %v", err)
			}
			fact, err := svc.SessionFact(ctx, session.ID)
			if err != nil || fact.Status != "ended" || fact.EndpointOnline {
				t.Fatalf("shutdown did not end the registered session: %+v %v", fact, err)
			}
			if subscriptions, err := svc.SubscriptionsForSubscriber(ctx, session.ID); err != nil || len(subscriptions) != 0 {
				t.Fatalf("shutdown retained in-session subscriptions: %+v %v", subscriptions, err)
			}
			if schedules := deadlineSchedules(t, svc, true); len(schedules) != 0 {
				t.Fatalf("shutdown retained an armed deadline: %+v", schedules)
			}
			if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: session.ID}); !errors.Is(err, ErrAlreadyEnded) {
				t.Fatalf("shutdown session was revived by registration: %v", err)
			}
			if _, err := svc.AttachEndpointOwnership(ctx, session.ID, "", "process-b"); !errors.Is(err, ErrAlreadyEnded) {
				t.Fatalf("shutdown session was revived by acquisition: %v", err)
			}
			if _, err := svc.CreateSubscription(ctx, model.Subscription{App: "github", Mode: model.SubscriptionModeInSession, CreatedBySessionID: session.ID}); err == nil {
				t.Fatal("ended session created another subscription")
			}
		})
	}
}

func TestEndpointNeverAcquiredShutdownCancelsWorkerScope(t *testing.T) {
	ctx := context.Background()
	catalog := resourceCatalog(true, "instance-a")
	svc := openResourceCore(t, t.TempDir(), catalog, newRuntimeStub())
	registerTestAgent(t, svc, "hornet")
	session := registerResourceSession(t, svc, "never-attached-worker", "hornet", "/worker")
	if _, err := svc.BindAppResource(resourceManagementContext(), "resource-source", "instance-a", "hornet"); err != nil {
		t.Fatal(err)
	}
	scope, err := svc.ToolCall(resourceSessionContext(session.ID, "instance-a"), "resource-source")
	if err != nil {
		t.Fatal(err)
	}
	sub, err := scope.Subscribe(ctx, model.SubscriptionRequest{
		ID: "worker-private", App: "resource-source", ResourceID: "instance-a", Channel: "thread.worker",
		Mode: model.SubscriptionModeInSession, SessionScoped: true,
	})
	scope.Release()
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.EndSessionOwnership(ctx, session.ID, "", "uncommitted-process"); err != nil {
		t.Fatal(err)
	}
	retained := subscriptionByID(t, svc, session.ID, sub.ID)
	if retained.Status != model.SubscriptionStatusCancelled || retained.TerminatedAt == "" {
		t.Fatalf("worker scope remained active after shutdown: %+v", retained)
	}
	if _, err := svc.ToolCall(resourceSessionContext(session.ID, "instance-a"), "resource-source"); err == nil {
		t.Fatal("ended worker retained side-effect authority")
	}
}

func TestEndpointNeverAcquiredShutdownRefusesDetachedOwnership(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	first := newTestService(t, Options{DataDir: dir})
	session := registerLifecycleSession(t, first, "owned-before-shutdown")
	b, err := first.AttachEndpointOwnership(ctx, session.ID, "", "process-b")
	if err != nil {
		t.Fatal(err)
	}
	if err := first.DetachEndpoint(ctx, b); err != nil {
		t.Fatal(err)
	}
	if err := first.EndSessionOwnership(ctx, session.ID, "", "uncommitted-process-a"); !errors.Is(err, ErrInvalid) {
		t.Fatalf("detaching ownership allowed an unrelated shutdown: %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	second := newTestService(t, Options{DataDir: dir})
	if err := second.EndSessionOwnership(ctx, session.ID, "", "uncommitted-process-a"); !errors.Is(err, ErrInvalid) {
		t.Fatalf("restart allowed an unrelated shutdown: %v", err)
	}
	fact, err := second.SessionFact(ctx, session.ID)
	if err != nil || fact.Status == "ended" || fact.EndpointOnline {
		t.Fatalf("refused shutdown changed durable lifecycle: %+v %v", fact, err)
	}
	if err := second.EndSessionOwnership(ctx, session.ID, b.Generation, "process-b"); err != nil {
		t.Fatalf("current detached owner could not finalize: %v", err)
	}
	if err := second.EndSessionOwnership(ctx, session.ID, "", "uncommitted-process-a"); !errors.Is(err, ErrAlreadyEnded) {
		t.Fatalf("ended session entered pre-acquisition finalization again: %v", err)
	}
}
