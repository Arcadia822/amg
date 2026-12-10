package core

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/arcadia/amg/pkg/model"
	nats "github.com/nats-io/nats.go"
)

func resourceCatalog(retained bool, ids ...string) *stubCatalog {
	app := model.App{ID: "resource-source", Name: "Resource source", Enabled: true, RetainedHistory: retained,
		Delivery: model.AppDelivery{Modes: []string{model.SubscriptionModeInSession, model.SubscriptionModeNewSession}}}
	for _, id := range ids {
		app.Resources = append(app.Resources, model.AppResource{ID: id, Name: id, BindingMode: "explicit-owner", Status: "active"})
	}
	return &stubCatalog{apps: []model.App{app}}
}

func openResourceCore(t *testing.T, dir string, catalog *stubCatalog, runtimes *stubRuntimes) *Service {
	t.Helper()
	svc, err := New(context.Background(), Options{DataDir: dir, Catalog: catalog, Runtimes: runtimes})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	return svc
}

func resourceManagementContext() context.Context {
	return model.WithAccessContext(context.Background(), model.AccessContext{Management: true})
}

func resourceSessionContext(id, resourceID string) context.Context {
	return model.WithAccessContext(context.Background(), model.AccessContext{SessionID: id, ResourceID: resourceID})
}

func registerResourceSession(t *testing.T, svc *Service, id, owner, workspace string) model.Subscriber {
	t.Helper()
	session, err := svc.RegisterSession(context.Background(), model.Subscriber{ID: id, Title: id, OwnerID: owner, Harness: "omp", Workspace: workspace})
	if err != nil {
		t.Fatal(err)
	}
	return session
}

func resourceDraft(resourceID, key, channel string) model.Event {
	return model.Event{ResourceID: resourceID, Type: "message.received", Channel: channel, DedupKey: resourceID + ":message:" + key,
		Summary: model.Summary{Title: key, Body: "private source body"}, Data: json.RawMessage(`{"text":"private source body"}`)}
}

func TestResourceOwnershipKeepsImmutableHistoryAndExactWorkerScope(t *testing.T) {
	ctx := context.Background()
	svc := openResourceCore(t, t.TempDir(), resourceCatalog(true, "instance-a"), newRuntimeStub())
	registerTestAgent(t, svc, "hornet")
	registerTestAgent(t, svc, "foreign")
	worker := registerResourceSession(t, svc, "worker", "hornet", "/different/worker-workspace")
	replacement := registerResourceSession(t, svc, "replacement", "hornet", "/different/replacement-workspace")
	foreign := registerResourceSession(t, svc, "foreign-session", "foreign", "/foreign")
	app, err := svc.AppContext("resource-source")
	if err != nil {
		t.Fatal(err)
	}
	public, err := app.Publish(ctx, resourceDraft("instance-a", "before-binding", ""))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Detail(resourceSessionContext(foreign.ID, "instance-a"), foreign.ID, public.ID, false); err != nil {
		t.Fatalf("unbound intake must retain its ordinary read policy: %v", err)
	}
	if _, err := svc.BindAppResource(resourceManagementContext(), "resource-source", "instance-a", "hornet"); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.BindAppResource(resourceManagementContext(), "resource-source", "instance-a", "hornet"); err != nil {
		t.Fatalf("identical binding must converge: %v", err)
	}
	if _, err := svc.BindAppResource(resourceManagementContext(), "resource-source", "instance-a", "foreign"); !errors.Is(err, ErrForbidden) {
		t.Fatalf("binding must never implicitly transfer ownership: %v", err)
	}
	if _, err := svc.BindAppResource(resourceSessionContext(foreign.ID, ""), "resource-source", "instance-a", "foreign"); !errors.Is(err, ErrForbidden) {
		t.Fatalf("session control request must be rejected: %v", err)
	}
	if _, err := svc.Detail(resourceSessionContext(foreign.ID, "instance-a"), foreign.ID, public.ID, false); err != nil {
		t.Fatalf("binding must not rewrite an earlier public audience: %v", err)
	}

	scope, err := svc.ToolCall(resourceSessionContext(worker.ID, ""), "resource-source")
	if err != nil {
		t.Fatal(err)
	}
	defer scope.Release()
	if _, err := scope.Subscribe(ctx, model.SubscriptionRequest{ID: "worker-thread", App: "resource-source", ResourceID: "instance-a", Channel: "thread.worker", Mode: model.SubscriptionModeInSession, SessionScoped: true}); err != nil {
		t.Fatalf("same-owner worker in another workspace must be authorized: %v", err)
	}
	root, err := app.Publish(ctx, resourceDraft("instance-a", "owner-root", "thread.unclaimed"))
	if err != nil {
		t.Fatal(err)
	}
	if root.AudienceMode != model.AudienceModeOwner || root.AudienceKey != "hornet" {
		t.Fatalf("ordinary platform thread must use stable owner audience: %+v", root)
	}
	thread, err := app.Publish(ctx, resourceDraft("instance-a", "worker-reply", "thread.worker"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Detail(resourceSessionContext(worker.ID, "instance-a"), worker.ID, thread.ID, false); err != nil {
		t.Fatalf("the exact worker must read its reply: %v", err)
	}
	if _, err := svc.Detail(resourceSessionContext(replacement.ID, "instance-a"), replacement.ID, thread.ID, false); !errors.Is(err, ErrNotFound) {
		t.Fatalf("a replacement must not inherit another session's thread: %v", err)
	}
	if _, err := svc.Detail(resourceSessionContext(foreign.ID, "instance-a"), foreign.ID, root.ID, true); !errors.Is(err, ErrNotFound) {
		t.Fatalf("known private event ids must not authorize foreign detail: %v", err)
	}
	if err := svc.Clear(resourceSessionContext(foreign.ID, "instance-a"), foreign.ID, model.ClearRequest{Target: "badges", AppID: "resource-source", EventID: root.ID}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("foreign clear must fail before mutation: %v", err)
	}
	if svc.MayReadEvent(resourceSessionContext(foreign.ID, ""), root) {
		t.Fatal("a deduplicated publication receipt must not disclose a foreign owner's body")
	}
	foreignScope, err := svc.ToolCall(resourceSessionContext(foreign.ID, ""), "resource-source")
	if err != nil {
		t.Fatal(err)
	}
	defer foreignScope.Release()
	if _, err := foreignScope.Publish(ctx, resourceDraft("instance-a", "forged-tool", "")); !errors.Is(err, ErrForbidden) {
		t.Fatalf("reverse tool publication must retain the real caller: %v", err)
	}
	if _, err := svc.Ingest(ctx, model.Event{AppID: "resource-source", ResourceID: "instance-a", Type: "message.received", Data: json.RawMessage(`{}`)}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("public ingestion cannot imitate the App resource capability: %v", err)
	}

	if err := svc.EndSession(ctx, worker.ID); err != nil {
		t.Fatal(err)
	}
	late, err := app.Publish(ctx, resourceDraft("instance-a", "late-worker-reply", "thread.worker"))
	if err != nil {
		t.Fatal(err)
	}
	if late.AudienceMode != model.AudienceModeExplicitSessions || late.AudienceKey != worker.ID {
		t.Fatalf("terminal scope must retain the original exact session: %+v", late)
	}
	if _, err := svc.Detail(resourceSessionContext(worker.ID, "instance-a"), worker.ID, late.ID, false); err != nil {
		t.Fatalf("ended worker keeps exact-session history: %v", err)
	}
	page, err := svc.EventsRetained(resourceSessionContext(replacement.ID, "instance-a"), replacement.ID, "resource-source", "", 100)
	if err != nil || len(page.Events) != 2 {
		t.Fatalf("replacement reads public and owner root history, never worker replies: %+v %v", page, err)
	}
	if _, err := svc.UnbindAppResource(resourceManagementContext(), "resource-source", "instance-a", "hornet"); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.BindAppResource(resourceManagementContext(), "resource-source", "instance-a", "foreign"); err != nil {
		t.Fatal(err)
	}
	retry, err := app.Publish(ctx, resourceDraft("instance-a", "owner-root", "thread.unclaimed"))
	if err != nil || retry.ID != root.ID || retry.AudienceKey != "hornet" || !retry.ReceivedAt.Equal(root.ReceivedAt) {
		t.Fatalf("redelivery must preserve original identity, audience and reception time: %+v %v", retry, err)
	}
	if _, err := svc.Detail(resourceSessionContext(replacement.ID, "instance-a"), replacement.ID, root.ID, false); err != nil {
		t.Fatalf("a new resource owner cannot rewrite the original owner's history: %v", err)
	}
}

func TestResourceAdmissionRecoveryDoesNotRetargetOrLaunchHistory(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	catalog := resourceCatalog(true, "instance-a")
	runtimes := newRuntimeStub()
	svc := openResourceCore(t, dir, catalog, runtimes)
	registerTestAgent(t, svc, "hornet")
	registerTestAgent(t, svc, "foreign")
	owner := registerResourceSession(t, svc, "recovery-owner", "hornet", "/owner")
	foreign := registerResourceSession(t, svc, "recovery-foreign", "foreign", "/foreign")
	if _, err := svc.AppContext("resource-source"); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.BindAppResource(resourceManagementContext(), "resource-source", "instance-a", "hornet"); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.CreateSubscription(resourceManagementContext(), model.Subscription{ID: "durable-root", App: "resource-source", ResourceID: "instance-a", OwnerID: "hornet", Mode: model.SubscriptionModeNewSession, Enabled: true, NewSessionSetup: &model.NewSessionSetup{Instruction: "handle resource event"}}); err != nil {
		t.Fatal(err)
	}
	event := resourceDraft("instance-a", "append-before-index", "")
	event.ID, event.AppID, event.ReceivedAt = "evt-resource-recovery", "resource-source", time.Now().UTC()
	event.OccurredAt = event.ReceivedAt
	var err error
	event, err = svc.resolveResourceAudience(ctx, event)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.ensureResourceAdmission(ctx, event); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	message := nats.NewMsg("amg.events.resource-source.message.received")
	message.Data = raw
	message.Header.Set("Nats-Msg-Id", event.AppID+":"+event.DedupKey)
	if _, err := svc.js.PublishMsg(message); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.UnbindAppResource(resourceManagementContext(), "resource-source", "instance-a", "hornet"); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.BindAppResource(resourceManagementContext(), "resource-source", "instance-a", "foreign"); err != nil {
		t.Fatal(err)
	}
	if err := svc.Close(); err != nil {
		t.Fatal(err)
	}
	reopenedRuntimes := newRuntimeStub()
	reopened := openResourceCore(t, dir, catalog, reopenedRuntimes)
	if len(reopenedRuntimes.creationRequests()) != 0 {
		t.Fatal("startup recovery must never issue historical Runtime creation")
	}
	if _, err := reopened.Detail(resourceSessionContext(owner.ID, "instance-a"), owner.ID, event.ID, false); err != nil {
		t.Fatalf("recovered admission must retain its original owner: %v", err)
	}
	if _, err := reopened.Detail(resourceSessionContext(foreign.ID, "instance-a"), foreign.ID, event.ID, false); !errors.Is(err, ErrNotFound) {
		t.Fatalf("current binding must not reinterpret recovered audience: %v", err)
	}
	resource, err := reopened.AppResourceOwner(resourceManagementContext(), "resource-source", "instance-a")
	if err != nil || resource.OwnerID != "foreign" {
		t.Fatalf("ownership and historical audience persist independently: %+v %v", resource, err)
	}
}

func TestOwnerResourceDeliveryWindowUsesFrozenAudience(t *testing.T) {
	ctx := context.Background()
	runtimes := newRuntimeStub()
	svc := openResourceCore(t, t.TempDir(), resourceCatalog(true, "instance-a"), runtimes)
	registerTestAgent(t, svc, "hornet")
	registerTestAgent(t, svc, "foreign")
	app, err := svc.AppContext("resource-source")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.BindAppResource(resourceManagementContext(), "resource-source", "instance-a", "hornet"); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.CreateSubscription(resourceManagementContext(), model.Subscription{App: "resource-source", ResourceID: "instance-a", OwnerID: "hornet", Mode: model.SubscriptionModeNewSession, Enabled: true, DeliveryPolicy: deliveryPolicy(1), NewSessionSetup: &model.NewSessionSetup{Instruction: "handle window"}}); err != nil {
		t.Fatal(err)
	}
	event, err := app.Publish(ctx, resourceDraft("instance-a", "window-root", ""))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.UnbindAppResource(resourceManagementContext(), "resource-source", "instance-a", "hornet"); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.BindAppResource(resourceManagementContext(), "resource-source", "instance-a", "foreign"); err != nil {
		t.Fatal(err)
	}
	requests := waitCreationRequests(t, runtimes, 1)
	if requests[0].Event.ID != event.ID || requests[0].Event.ResourceID != "instance-a" || requests[0].Runtime != testRuntimeID || requests[0].Harness != "omp" || requests[0].Workspace != "/tmp/hornet" {
		t.Fatalf("window must deliver the original resource event through its frozen rule: %+v", requests)
	}
}

func TestExplicitResourceDoesNotGrantUndeclaredRetainedCapability(t *testing.T) {
	svc := openResourceCore(t, t.TempDir(), resourceCatalog(false, "instance-a"), newRuntimeStub())
	registerTestAgent(t, svc, "hornet")
	session := registerResourceSession(t, svc, "owner", "hornet", "/owner")
	if _, err := svc.AppContext("resource-source"); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.EventsRetained(resourceSessionContext(session.ID, "instance-a"), session.ID, "resource-source", "", 10); !errors.Is(err, ErrForbidden) {
		t.Fatalf("resource declaration must not invent retained history capability: %v", err)
	}
}

func TestResourceStableEventIDRetriesReuseFrozenAdmission(t *testing.T) {
	ctx := context.Background()
	svc := openResourceCore(t, t.TempDir(), resourceCatalog(true, "instance-a"), newRuntimeStub())
	registerTestAgent(t, svc, "hornet")
	registerTestAgent(t, svc, "foreign")
	app, err := svc.AppContext("resource-source")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.BindAppResource(resourceManagementContext(), "resource-source", "instance-a", "hornet"); err != nil {
		t.Fatal(err)
	}
	draft := resourceDraft("instance-a", "stable-id", "")
	draft.ID, draft.DedupKey = "evt-resource-stable-id", ""
	original, err := app.Publish(ctx, draft)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.UnbindAppResource(resourceManagementContext(), "resource-source", "instance-a", "hornet"); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.BindAppResource(resourceManagementContext(), "resource-source", "instance-a", "foreign"); err != nil {
		t.Fatal(err)
	}
	retry, err := app.Publish(ctx, draft)
	if err != nil || retry.ID != original.ID || retry.AudienceKey != "hornet" || !retry.ReceivedAt.Equal(original.ReceivedAt) {
		t.Fatalf("stable Event.ID retry without a dedup key must return its original frozen event: %+v %v", retry, err)
	}
	conflict := draft
	conflict.Data = json.RawMessage(`{"text":"different publisher payload"}`)
	if _, err := app.Publish(ctx, conflict); !errors.Is(err, ErrInvalid) {
		t.Fatalf("stable event id must reject conflicting publisher input: %v", err)
	}
	for _, appended := range []bool{false, true} {
		prepared := resourceDraft("instance-a", "prepared", "")
		prepared.ID = "evt-resource-prepared-before-append"
		if appended {
			prepared.ID = "evt-resource-appended-before-index"
		}
		prepared.DedupKey, prepared.AppID = "", "resource-source"
		prepared.Source.Platform = appSourcePlatform
		prepared.ReceivedAt = time.Now().UTC()
		prepared.OccurredAt = prepared.ReceivedAt
		prepared, err = svc.resolveResourceAudience(ctx, prepared)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := svc.ensureResourceAdmission(ctx, prepared); err != nil {
			t.Fatal(err)
		}
		if appended {
			raw, err := json.Marshal(prepared)
			if err != nil {
				t.Fatal(err)
			}
			message := nats.NewMsg("amg.events.resource-source.message.received")
			message.Data = raw
			message.Header.Set("Nats-Msg-Id", prepared.AppID+":"+prepared.ID)
			if _, err := svc.js.PublishMsg(message); err != nil {
				t.Fatal(err)
			}
		}
		accepted, err := app.Publish(ctx, prepared)
		if err != nil || accepted.ID != prepared.ID || accepted.AudienceKey != prepared.AudienceKey || !accepted.ReceivedAt.Equal(prepared.ReceivedAt) {
			t.Fatalf("retry at resource admission cut point must reconcile the original envelope, appended=%v: %+v %v", appended, accepted, err)
		}
	}
}

func TestResourceSelectorRestrictsAllReadsAndClearWithoutAppAuthorizer(t *testing.T) {
	ctx := context.Background()
	svc := openResourceCore(t, t.TempDir(), resourceCatalog(true, "instance-a", "instance-b"), newRuntimeStub())
	registerTestAgent(t, svc, "hornet")
	session := registerResourceSession(t, svc, "selector-owner", "hornet", "/owner")
	app, err := svc.AppContext("resource-source")
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"instance-a", "instance-b"} {
		if _, err := svc.BindAppResource(resourceManagementContext(), "resource-source", id, "hornet"); err != nil {
			t.Fatal(err)
		}
		if _, err := svc.CreateSubscription(resourceSessionContext(session.ID, id), model.Subscription{App: "resource-source", ResourceID: id, Mode: model.SubscriptionModeInSession, Enabled: true, EnableNotify: true}); err != nil {
			t.Fatal(err)
		}
	}
	a, err := app.Publish(ctx, resourceDraft("instance-a", "source-a", ""))
	if err != nil {
		t.Fatal(err)
	}
	b, err := app.Publish(ctx, resourceDraft("instance-b", "source-b", ""))
	if err != nil {
		t.Fatal(err)
	}
	selected := resourceSessionContext(session.ID, "instance-a")
	page, err := svc.Events(selected, session.ID, "resource-source", "", 100)
	if err != nil || len(page.Events) != 1 || page.Events[0].ID != a.ID {
		t.Fatalf("received history widened selected resource: %+v %v", page, err)
	}
	apps, err := svc.Apps(selected, session.ID)
	if err != nil || len(apps) != 1 || apps[0].UnreadCount != 1 {
		t.Fatalf("App badge must count only selected resource: %+v %v", apps, err)
	}
	notifications, err := svc.Notifications(selected, session.ID)
	if err != nil || len(notifications) != 1 || notifications[0].EventID != a.ID {
		t.Fatalf("notifications widened selected resource: %+v %v", notifications, err)
	}
	if err := svc.Clear(selected, session.ID, model.ClearRequest{Target: "badges"}); err != nil {
		t.Fatal(err)
	}
	detailA, err := svc.Detail(resourceSessionContext(session.ID, ""), session.ID, a.ID, false)
	if err != nil || !detailA.State.Seen {
		t.Fatalf("selected source badge was not cleared: %+v %v", detailA, err)
	}
	detailB, err := svc.Detail(resourceSessionContext(session.ID, ""), session.ID, b.ID, false)
	if err != nil || detailB.State.Seen {
		t.Fatalf("clearing A mutated B's badge: %+v %v", detailB, err)
	}
	if err := svc.Clear(selected, session.ID, model.ClearRequest{Target: "notifications"}); err != nil {
		t.Fatal(err)
	}
	notifications, err = svc.Notifications(resourceSessionContext(session.ID, ""), session.ID)
	if err != nil || len(notifications) != 1 || notifications[0].EventID != b.ID {
		t.Fatalf("clearing selected notifications removed another resource: %+v %v", notifications, err)
	}
	retained, err := svc.EventsRetained(selected, session.ID, "resource-source", "", 1)
	if err != nil || retained.NextCursor == "" {
		t.Fatalf("selected history must provide a scoped cursor: %+v %v", retained, err)
	}
	if _, err := svc.EventsRetained(resourceSessionContext(session.ID, "instance-b"), session.ID, "resource-source", retained.NextCursor, 1); !errors.Is(err, ErrForbidden) {
		t.Fatalf("cursor must never continue another resource's history: %v", err)
	}
}

func TestClaimAppResource(t *testing.T) {
	ctx := context.Background()
	svc := openResourceCore(t, t.TempDir(), resourceCatalog(true, "instance-a", "instance-b"), newRuntimeStub())
	registerTestAgent(t, svc, "hornet")
	owner := registerResourceSession(t, svc, "claim-owner", "hornet", "/owner")
	foreign := registerResourceSession(t, svc, "claim-foreign", "foreign", "/foreign")
	autoDerived, err := svc.RegisterSession(ctx, model.Subscriber{ID: "claim-auto", Harness: "omp", Workspace: "/auto"})
	if err != nil {
		t.Fatal(err)
	}
	if autoDerived.OwnerID == "" {
		t.Fatal("expected RegisterSession to derive an owner_id")
	}

	claimed, err := svc.ClaimAppResource(ctx, owner.ID, "resource-source", "instance-a")
	if err != nil {
		t.Fatalf("claim unbound resource: %v", err)
	}
	if claimed.OwnerID != "hornet" {
		t.Fatalf("claimed owner_id = %q, want hornet", claimed.OwnerID)
	}
	again, err := svc.ClaimAppResource(ctx, owner.ID, "resource-source", "instance-a")
	if err != nil || again.OwnerID != "hornet" {
		t.Fatalf("idempotent re-claim failed: %+v, %v", again, err)
	}
	if _, err := svc.ClaimAppResource(ctx, foreign.ID, "resource-source", "instance-a"); !errors.Is(err, ErrForbidden) {
		t.Fatalf("expected ErrForbidden when claiming resource owned by another owner, got %v", err)
	}

	// Auto-derived owner_id with no prior kind='agent' row should auto-create the agent row and bind.
	claimedAuto, err := svc.ClaimAppResource(ctx, autoDerived.ID, "resource-source", "instance-b")
	if err != nil {
		t.Fatalf("claim with auto-derived owner: %v", err)
	}
	if claimedAuto.OwnerID != autoDerived.OwnerID {
		t.Fatalf("claimedAuto owner_id = %q, want %q", claimedAuto.OwnerID, autoDerived.OwnerID)
	}
	agentRow, err := svc.Subscriber(ctx, autoDerived.OwnerID)
	if err != nil || agentRow.Kind != "agent" {
		t.Fatalf("expected auto-created agent row, got %+v, %v", agentRow, err)
	}

	// Guard error cases.
	if _, err := svc.ClaimAppResource(ctx, "missing-sess", "resource-source", "instance-a"); !errors.Is(err, ErrSessionNotFound) {
		t.Fatalf("expected ErrSessionNotFound, got %v", err)
	}
	if err := svc.EndSession(ctx, owner.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.ClaimAppResource(ctx, owner.ID, "resource-source", "instance-a"); !errors.Is(err, ErrAlreadyEnded) {
		t.Fatalf("expected ErrAlreadyEnded, got %v", err)
	}
	if _, err := svc.ClaimAppResource(ctx, foreign.ID, "resource-source", "missing-resource"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}

	// Legacy App-created worker subscriptions present -> ErrInvalid.
	legacySvc := openResourceCore(t, t.TempDir(), resourceCatalog(true, "instance-c"), newRuntimeStub())
	legacyOwner := registerResourceSession(t, legacySvc, "legacy-owner", "hornet", "/legacy")
	now := time.Now().UTC()
	if _, err := legacySvc.db.ExecContext(ctx, `
		INSERT INTO subscriptions (id, app_id, resource_id, mode, filters_json, behaviors_json, notify, once, enabled, status, created_by_session_id, created_by_app, owner_id, channel, session_scoped, created_at, enabled_at)
		VALUES ('sub_legacy', 'resource-source', '', 'in-session', '[]', '{}', 1, 0, 1, 'active', ?, 'resource-source', ?, 'legacy.chan', 0, ?, ?)
	`, legacyOwner.ID, legacyOwner.ID, now, now); err != nil {
		t.Fatal(err)
	}
	if _, err := legacySvc.ClaimAppResource(ctx, legacyOwner.ID, "resource-source", "instance-c"); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected ErrInvalid when legacy App-created worker subscriptions exist, got %v", err)
	}
}
