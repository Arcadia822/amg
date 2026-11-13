package core

import (
	"context"
	"testing"

	"github.com/arcadia/amg/pkg/model"
)

// ownerInboxCore opens a core with one explicit-owner resource bound to "hornet".
func ownerInboxCore(t *testing.T) *Service {
	t.Helper()
	svc := openResourceCore(t, t.TempDir(), resourceCatalog(true, "bot"), newRuntimeStub())
	registerTestAgent(t, svc, "hornet")
	registerTestAgent(t, svc, "foreign")
	return svc
}

func bindOwnerInbox(t *testing.T, svc *Service) {
	t.Helper()
	if _, err := svc.BindAppResource(resourceManagementContext(), "resource-source", "bot", "hornet"); err != nil {
		t.Fatal(err)
	}
}

func publishOwnerInbox(t *testing.T, svc *Service, key string) model.Event {
	t.Helper()
	return publishOwnerInboxOn(t, svc, key, "")
}

func publishOwnerInboxOn(t *testing.T, svc *Service, key, channel string) model.Event {
	t.Helper()
	app, err := svc.AppContext("resource-source")
	if err != nil {
		t.Fatal(err)
	}
	event, err := app.Publish(context.Background(), resourceDraft("bot", key, channel))
	if err != nil {
		t.Fatal(err)
	}
	return event
}

func notifiedEvents(t *testing.T, svc *Service, sessionID string) map[string]bool {
	t.Helper()
	notifs, err := svc.Notifications(context.Background(), sessionID)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, n := range notifs {
		got[n.EventID] = true
	}
	return got
}

func TestOwnerInboxReachesTheNewestOwnerSessionWithoutASubscription(t *testing.T) {
	svc := ownerInboxCore(t)
	old := registerResourceSession(t, svc, "old-main", "hornet", "/home/hornet")
	foreign := registerResourceSession(t, svc, "foreign-session", "foreign", "/foreign")
	bindOwnerInbox(t, svc)

	first := publishOwnerInbox(t, svc, "first")
	if !notifiedEvents(t, svc, old.ID)[first.ID] {
		t.Fatal("the only session of the owner must receive the bound resource's event without any rule")
	}
	if notifiedEvents(t, svc, foreign.ID)[first.ID] {
		t.Fatal("a session of another owner must never receive an owner inbox event")
	}

	// A session that signs in as the owner takes the inbox over.
	replacement := registerResourceSession(t, svc, "new-main", "hornet", "/home/hornet")
	second := publishOwnerInbox(t, svc, "second")
	if !notifiedEvents(t, svc, replacement.ID)[second.ID] {
		t.Fatal("the newest session of the owner must receive the next inbox event")
	}
	if notifiedEvents(t, svc, old.ID)[second.ID] {
		t.Fatal("the replaced session must not receive inbox events after a newer session signed in")
	}
}

func TestOwnerInboxPrefersALiveSessionOverANewerOfflineOne(t *testing.T) {
	svc := ownerInboxCore(t)
	live := registerResourceSession(t, svc, "live-main", "hornet", "/home/hornet")
	stream, err := svc.AttachEndpoint(context.Background(), live.ID)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.DetachEndpoint(context.Background(), stream) })
	offline := registerResourceSession(t, svc, "offline-newer", "hornet", "/home/hornet")
	bindOwnerInbox(t, svc)

	event := publishOwnerInbox(t, svc, "live")
	if !notifiedEvents(t, svc, live.ID)[event.ID] {
		t.Fatal("a session holding a live endpoint lease must be preferred as the inbox")
	}
	if notifiedEvents(t, svc, offline.ID)[event.ID] {
		t.Fatal("a newer session without a live endpoint must not take the inbox from a live one")
	}
}

func TestOwnerInboxStaysWithTheRunningMainSessionUntilItGoesOffline(t *testing.T) {
	ctx := context.Background()
	svc := ownerInboxCore(t)
	main := registerResourceSession(t, svc, "main", "hornet", "/home/hornet")
	mainStream, err := svc.AttachEndpoint(ctx, main.ID)
	if err != nil {
		t.Fatal(err)
	}
	// A helper started later in the same workspace signs in as the same owner.
	helper := registerResourceSession(t, svc, "helper", "hornet", "/home/hornet")
	helperStream, err := svc.AttachEndpoint(ctx, helper.ID)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.DetachEndpoint(ctx, helperStream) })
	bindOwnerInbox(t, svc)

	during := publishOwnerInbox(t, svc, "during-helper")
	if !notifiedEvents(t, svc, main.ID)[during.ID] || notifiedEvents(t, svc, helper.ID)[during.ID] {
		t.Fatal("a newer helper session must not take the inbox from the running main session")
	}

	if err := svc.DetachEndpoint(ctx, mainStream); err != nil {
		t.Fatal(err)
	}
	after := publishOwnerInbox(t, svc, "after-main-left")
	if !notifiedEvents(t, svc, helper.ID)[after.ID] {
		t.Fatal("once the main session is offline the next live session must take the inbox over")
	}
	if notifiedEvents(t, svc, main.ID)[after.ID] {
		t.Fatal("an offline session must not keep the inbox while another session is live")
	}
}

func TestOwnerInboxYieldsToARuleAnotherOwnerSessionHolds(t *testing.T) {
	ctx := context.Background()
	svc := ownerInboxCore(t)
	group := registerResourceSession(t, svc, "group-session", "hornet", "/home/group")
	main := registerResourceSession(t, svc, "main", "hornet", "/home/hornet")
	bindOwnerInbox(t, svc)

	scope, err := svc.ToolCall(resourceSessionContext(group.ID, ""), "resource-source")
	if err != nil {
		t.Fatal(err)
	}
	defer scope.Release()
	notify := true
	if _, err := scope.Subscribe(ctx, model.SubscriptionRequest{ID: "group-rule", App: "resource-source", ResourceID: "bot",
		Channel: "group.customer", Mode: model.SubscriptionModeInSession, EnableNotify: &notify}); err != nil {
		t.Fatal(err)
	}

	claimed := publishOwnerInboxOn(t, svc, "group", "group.customer")
	if !notifiedEvents(t, svc, group.ID)[claimed.ID] {
		t.Fatal("the session whose rule matches must receive its event")
	}
	if notifiedEvents(t, svc, main.ID)[claimed.ID] {
		t.Fatal("an event claimed by another owner session's rule must not be duplicated into the inbox")
	}

	unclaimed := publishOwnerInboxOn(t, svc, "direct", "p2p.owner")
	if !notifiedEvents(t, svc, main.ID)[unclaimed.ID] {
		t.Fatal("an event no rule claims must still land in the inbox session")
	}
	if notifiedEvents(t, svc, group.ID)[unclaimed.ID] {
		t.Fatal("a session whose rule does not match must not receive the event")
	}
}

func TestUnboundResourceEventsDoNotUseTheOwnerInbox(t *testing.T) {
	svc := ownerInboxCore(t)
	session := registerResourceSession(t, svc, "main", "hornet", "/home/hornet")
	event := publishOwnerInbox(t, svc, "unbound")
	if notifiedEvents(t, svc, session.ID)[event.ID] {
		t.Fatal("an unbound resource keeps subscription-only delivery")
	}
}
