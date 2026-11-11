package core

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/arcadia/amg/pkg/model"
)

func TestLegacyThreadDenialSurvivesRestartAndOwnerChanges(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	catalog := resourceCatalog(true, "instance-a", "instance-b")
	svc := openResourceCore(t, dir, catalog, newRuntimeStub())
	registerTestAgent(t, svc, "hornet")
	registerTestAgent(t, svc, "foreign")
	worker := registerResourceSession(t, svc, "old-worker", "hornet", "/old")
	replacement := registerResourceSession(t, svc, "new-worker", "hornet", "/new")
	app, err := svc.AppContext("resource-source")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.BindAppResource(resourceManagementContext(), "resource-source", "instance-a", "hornet"); err != nil {
		t.Fatal(err)
	}
	scope, err := svc.ToolCall(resourceSessionContext(worker.ID, "instance-a"), "resource-source")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := scope.Subscribe(ctx, model.SubscriptionRequest{ID: "legacy-private", App: "resource-source", ResourceID: "instance-a", Channel: "thread.legacy", Mode: model.SubscriptionModeInSession, SessionScoped: true}); err != nil {
		t.Fatal(err)
	}
	scope.Release()
	history, err := app.Publish(ctx, resourceDraft("instance-a", "old-history", "thread.legacy"))
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.EndSession(ctx, worker.ID); err != nil {
		t.Fatal(err)
	}
	store, err := svc.AppStore("resource-source")
	if err != nil {
		t.Fatal(err)
	}
	denials := model.LegacyThreadIsolation{Version: 1, Threads: map[string]model.LegacyThreadDenial{"old-lane": {LaneID: "old-lane", SessionID: worker.ID, Channel: "thread.legacy", ChatID: "old-chat", ThreadID: "legacy", RootMessageID: "old-root", ThreadMessageID: "old-anchor", LaneHash: "retained-source-hash"}}}
	raw, _ := json.Marshal(denials)
	if _, err := store.Commit(ctx, model.LegacyThreadIsolationDoc, 0, raw); err != nil {
		t.Fatal(err)
	}
	if err := svc.Close(); err != nil {
		t.Fatal(err)
	}
	svc = openResourceCore(t, dir, catalog, newRuntimeStub())
	app, err = svc.AppContext("resource-source")
	if err != nil {
		t.Fatal(err)
	}
	for _, owner := range []string{"hornet", "foreign"} {
		if _, err := svc.UnbindAppResource(resourceManagementContext(), "resource-source", "instance-a", "hornet"); err != nil && owner == "hornet" {
			t.Fatal(err)
		}
		if _, err := svc.BindAppResource(resourceManagementContext(), "resource-source", "instance-a", owner); err != nil {
			t.Fatal(err)
		}
		for _, resource := range []string{"", "instance-a", "instance-b"} {
			if _, err := app.Publish(ctx, resourceDraft(resource, "late-"+owner+resource, "thread.legacy")); !errors.Is(err, ErrAdmissionRejected) {
				t.Fatalf("late legacy reply reached %s/%s: %v", owner, resource, err)
			}
		}
		alias := resourceDraft("instance-a", "root-only-"+owner, "")
		alias.Data = json.RawMessage(`{"chat_id":"old-chat","root_id":"old-root"}`)
		if _, err := app.Publish(ctx, alias); !errors.Is(err, ErrAdmissionRejected) {
			t.Fatalf("root alias escaped isolation: %v", err)
		}
	}
	if _, err := svc.Detail(resourceSessionContext(worker.ID, "instance-a"), worker.ID, history.ID, false); err != nil {
		t.Fatalf("ended worker lost its own retained history: %v", err)
	}
	if _, err := svc.Detail(resourceSessionContext(replacement.ID, "instance-a"), replacement.ID, history.ID, false); !errors.Is(err, ErrNotFound) {
		t.Fatalf("replacement inherited private history: %v", err)
	}
	if _, err := app.Publish(ctx, resourceDraft("instance-a", "ordinary-intake", "thread.unrelated")); err != nil {
		t.Fatalf("unrelated intake denied: %v", err)
	}
	fact, err := svc.SessionFact(ctx, worker.ID)
	if err != nil || fact.Status != "ended" {
		t.Fatalf("preservation revived worker: %+v %v", fact, err)
	}
}

func TestLegacyPreservationRequiresTrustedManagement(t *testing.T) {
	svc := openResourceCore(t, t.TempDir(), resourceCatalog(true, "instance-a"), newRuntimeStub())
	for _, access := range []model.AccessContext{{}, {SessionID: "worker"}, {Management: true, SessionID: "worker"}, {Management: true, Token: "bearer"}} {
		ctx := model.WithAccessContext(context.Background(), access)
		if _, err := svc.PreserveLegacyThreads(ctx, "resource-source", "instance-a"); !errors.Is(err, ErrForbidden) {
			t.Fatalf("untrusted management accepted %+v: %v", access, err)
		}
	}
}
