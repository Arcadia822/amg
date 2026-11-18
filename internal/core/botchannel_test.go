package core

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

// botChannelCatalog is the stub organization with one concrete channel resource
// whose provider declares bot_channel: human messages arrive as
// message.received and the platform conversation is data.chat_id. The direct
// declaration is what separates a one-to-one channel from a group.
func botChannelCatalog() *stubCatalog {
	catalog := resourceCatalog(false, "bot")
	catalog.apps[0].Capabilities = []model.AppCapability{botsChannelCapability()}
	return catalog
}

func botsChannelCapability() model.AppCapability {
	return model.AppCapability{
		Name:              model.BotChannelCapability,
		InboundEventTypes: []string{"message.received", "message.mention"},
		ConversationField: "data.chat_id",
		DirectField:       "data.chat_type",
		DirectValues:      []string{"p2p"},
	}
}

// channelDraft is one inbound human message in a concrete platform conversation.
// chatType is the provider's own direct/group word; "p2p" is the only direct one.
func channelDraft(resourceID, key, conversation string) model.Event {
	return channelDraftOfType(resourceID, key, conversation, "p2p")
}

func channelDraftOfType(resourceID, key, conversation, chatType string) model.Event {
	draft := resourceDraft(resourceID, key, "")
	draft.Data = json.RawMessage(`{"text":"hello","chat_id":"` + conversation + `","chat_type":"` + chatType + `"}`)
	return draft
}

// botChannelScope binds one tool call for a concrete resource, so the App and
// resource are the scope's instead of the receipt's.
func botChannelScope(t *testing.T, svc *Service, sessionID, resourceID string) model.ToolCallScope {
	t.Helper()
	ctx := model.WithAccessContext(context.Background(), model.AccessContext{SessionID: sessionID, ResourceID: resourceID})
	scope, err := svc.ToolCall(ctx, "resource-source")
	if err != nil {
		t.Fatalf("bind tool call scope: %v", err)
	}
	return scope
}

// liveWaiter parks one real waiter for a session, so a delivered notification is
// a positive wake receipt instead of a stored row nobody received.
func liveWaiter(t *testing.T, svc *Service, sessionID string) {
	t.Helper()
	ch := make(chan *model.Notification, 8)
	if !svc.addWaiter(sessionID, ch) {
		t.Fatal("register live waiter")
	}
	t.Cleanup(func() { svc.removeWaiter(sessionID, ch) })
}

func channelStatus(t *testing.T, svc *Service, appID, resourceID string) model.BotChannelResource {
	t.Helper()
	channels, err := svc.BotChannels(context.Background())
	if err != nil {
		t.Fatalf("read bot channels: %v", err)
	}
	for _, channel := range channels {
		if channel.AppID != appID {
			continue
		}
		for _, resource := range channel.Resources {
			if resource.ResourceID == resourceID {
				return resource
			}
		}
	}
	t.Fatalf("app %q has no bot channel resource %q: %+v", appID, resourceID, channels)
	return model.BotChannelResource{}
}

// botChannelTool is the full surface a bot-channel tool call gets: the scope,
// the pre-flight and the receipt.
type botChannelTool interface {
	model.ToolCallScope
	model.BotChannelResponder
	model.BotChannelReplier
}

func botChannelReplier(t *testing.T, svc *Service, sessionID string) botChannelTool {
	t.Helper()
	scope := botChannelScope(t, svc, sessionID, "bot")
	tool, ok := scope.(botChannelTool)
	if !ok {
		t.Fatal("a tool call scope must authorize and record bot channel replies")
	}
	return tool
}

func prepareReply(t *testing.T, scope botChannelTool, eventID string) model.BotChannelReplyPlan {
	t.Helper()
	plan, err := scope.PrepareBotChannelReply(context.Background(), model.BotChannelReplyRequest{InboundEventID: eventID})
	if err != nil {
		t.Fatalf("prepare reply for %s: %v", eventID, err)
	}
	return plan
}

// TestBotChannelSeparatesSupportBindingAndVerification is the whole contract in
// one journey: the provider declaration is readable before anything is bound,
// binding alone still proves nothing, an event that never woke the session
// cannot pass, and only a claimed reply in the same conversation recorded by the
// bound owner's live session upgrades the resource.
func TestBotChannelSeparatesSupportBindingAndVerification(t *testing.T) {
	svc := openResourceCore(t, t.TempDir(), botChannelCatalog(), newRuntimeStub())
	registerTestAgent(t, svc, "hornet")
	registerTestAgent(t, svc, "foreign")
	owner := registerResourceSession(t, svc, "owner-session", "hornet", "/home/hornet")
	foreign := registerResourceSession(t, svc, "foreign-session", "foreign", "/foreign")

	channels, err := svc.BotChannels(context.Background())
	if err != nil {
		t.Fatalf("read bot channels: %v", err)
	}
	if len(channels) != 1 || channels[0].AppID != "resource-source" || !channels[0].Supported {
		t.Fatalf("the provider declaration must be discoverable on its own, got %+v", channels)
	}
	if channels[0].ConversationField != "data.chat_id" || channels[0].DirectField != "data.chat_type" || len(channels[0].InboundEventTypes) != 2 {
		t.Fatalf("the declaration must expose how a receipt is judged, got %+v", channels[0])
	}
	if len(channels[0].Resources) != 1 || channels[0].Resources[0].Bound || channels[0].Resources[0].Verified {
		t.Fatalf("an unbound resource must report neither binding nor verification, got %+v", channels[0].Resources)
	}

	app, err := svc.AppContext("resource-source")
	if err != nil {
		t.Fatal(err)
	}
	beforeBinding, err := app.Publish(context.Background(), channelDraft("bot", "before-binding", "oc_dm"))
	if err != nil {
		t.Fatalf("publish pre-binding message: %v", err)
	}

	replier := botChannelReplier(t, svc, owner.ID)
	responder := replier.(model.BotChannelResponder)
	if _, err := responder.PrepareBotChannelReply(context.Background(), model.BotChannelReplyRequest{InboundEventID: beforeBinding.ID}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("an unbound resource cannot authorize a send, got %v", err)
	}

	if _, err := svc.BindAppResource(resourceManagementContext(), "resource-source", "bot", "hornet"); err != nil {
		t.Fatalf("bind resource: %v", err)
	}
	bound := channelStatus(t, svc, "resource-source", "bot")
	if !bound.Bound || bound.Verified || bound.OwnerID != "hornet" {
		t.Fatalf("binding is its own fact and proves no exchange, got %+v", bound)
	}

	// The pre-binding event is still undelivered: binding a resource later does
	// not turn an old event into a wake.
	if _, err := svc.Detail(context.Background(), owner.ID, beforeBinding.ID, true); err != nil {
		t.Fatalf("owner reads the pre-binding event: %v", err)
	}
	if _, err := responder.PrepareBotChannelReply(context.Background(), model.BotChannelReplyRequest{InboundEventID: beforeBinding.ID}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("a manual read is not delivery, got %v", err)
	}

	liveWaiter(t, svc, owner.ID)
	delivered, err := app.Publish(context.Background(), channelDraft("bot", "after-binding", "oc_dm"))
	if err != nil {
		t.Fatalf("publish delivered message: %v", err)
	}
	if notifications := notifiedEvents(t, svc, owner.ID); !notifications[delivered.ID] {
		t.Fatal("the bound resource's event must reach the owner's live session")
	}
	if afterDelivery := channelStatus(t, svc, "resource-source", "bot"); afterDelivery.Verified {
		t.Fatal("delivery without a reply is a one-way notification, not verification")
	}

	foreignReplier := botChannelReplier(t, svc, foreign.ID).(model.BotChannelResponder)
	if _, err := foreignReplier.PrepareBotChannelReply(context.Background(), model.BotChannelReplyRequest{InboundEventID: delivered.ID}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("a session of another owner cannot answer the channel, got %v", err)
	}
	plan := prepareReply(t, replier, delivered.ID)
	if plan.ConversationID != "oc_dm" || plan.IdempotencyKey == "" {
		t.Fatalf("the plan must resolve the event's conversation and a stable key, got %+v", plan)
	}
	if _, err := replier.RecordBotChannelReply(context.Background(), model.BotChannelReply{
		ResourceID: "bot", InboundEventID: delivered.ID, ConversationID: "oc_elsewhere", MessageID: "om_4",
	}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("a reply in another conversation cannot verify the channel, got %v", err)
	}

	verification, err := replier.RecordBotChannelReply(context.Background(), model.BotChannelReply{
		ResourceID: "bot", InboundEventID: delivered.ID, ConversationID: plan.ConversationID, MessageID: "om_5",
	})
	if err != nil {
		t.Fatalf("record the real exchange: %v", err)
	}
	if verification.OwnerID != "hornet" || verification.SessionID != owner.ID || verification.InboundEventID != delivered.ID {
		t.Fatalf("the evidence must name the owner, the session and the inbound event, got %+v", verification)
	}
	verified := channelStatus(t, svc, "resource-source", "bot")
	if !verified.Verified || verified.Verification == nil || verified.Verification.MessageID != "om_5" {
		t.Fatalf("the recorded exchange must surface as verified evidence, got %+v", verified)
	}

	// A second answer to the same event is a duplicate, not new evidence.
	if _, err := replier.RecordBotChannelReply(context.Background(), model.BotChannelReply{
		ResourceID: "bot", InboundEventID: delivered.ID, ConversationID: plan.ConversationID, MessageID: "om_6",
	}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("a second message for one event must be refused, got %v", err)
	}
	replay := prepareReply(t, replier, delivered.ID)
	if !replay.Replay || replay.MessageID != "om_5" || replay.IdempotencyKey != plan.IdempotencyKey {
		t.Fatalf("the answered event must replay its accepted message and key, got %+v", replay)
	}
}

// TestBotChannelRefusesAGroupOrUndeliveredEvent proves the pre-flight rejects
// everything a direct human channel is not: a group conversation and an event
// that was only stored, never woken.
func TestBotChannelRefusesAGroupOrUndeliveredEvent(t *testing.T) {
	svc := openResourceCore(t, t.TempDir(), botChannelCatalog(), newRuntimeStub())
	registerTestAgent(t, svc, "hornet")
	owner := registerResourceSession(t, svc, "owner-session", "hornet", "/home/hornet")
	if _, err := svc.BindAppResource(resourceManagementContext(), "resource-source", "bot", "hornet"); err != nil {
		t.Fatalf("bind resource: %v", err)
	}
	app, err := svc.AppContext("resource-source")
	if err != nil {
		t.Fatal(err)
	}
	responder := botChannelReplier(t, svc, owner.ID).(model.BotChannelResponder)

	// No live waiter: the notification row exists, but no wake reached anyone.
	offline, err := app.Publish(context.Background(), channelDraft("bot", "offline", "oc_dm"))
	if err != nil {
		t.Fatalf("publish offline message: %v", err)
	}
	if _, err := responder.PrepareBotChannelReply(context.Background(), model.BotChannelReplyRequest{InboundEventID: offline.ID}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("a stored notification is not a wake receipt, got %v", err)
	}

	liveWaiter(t, svc, owner.ID)
	group, err := app.Publish(context.Background(), channelDraftOfType("bot", "group", "oc_group", "group"))
	if err != nil {
		t.Fatalf("publish group message: %v", err)
	}
	if _, err := responder.PrepareBotChannelReply(context.Background(), model.BotChannelReplyRequest{InboundEventID: group.ID}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("a group conversation is not a human bot channel, got %v", err)
	}
	direct, err := app.Publish(context.Background(), channelDraft("bot", "direct", "oc_dm"))
	if err != nil {
		t.Fatalf("publish direct message: %v", err)
	}
	if _, err := responder.PrepareBotChannelReply(context.Background(), model.BotChannelReplyRequest{InboundEventID: direct.ID}); err != nil {
		t.Fatalf("a woken direct message must be answerable: %v", err)
	}
}

// TestBotChannelRefusesAnotherAppAndAnotherResource proves both halves of the
// scope: an App that does not implement the channel cannot evidence it, and a
// receipt for a different resource than the tool's is refused.
func TestBotChannelRefusesAnotherAppAndAnotherResource(t *testing.T) {
	catalog := botChannelCatalog()
	catalog.apps = append(catalog.apps, model.App{
		ID: "other-source", Name: "Other source", Enabled: true,
		Delivery:     model.AppDelivery{Modes: []string{model.SubscriptionModeInSession, model.SubscriptionModeNewSession}},
		Capabilities: []model.AppCapability{botsChannelCapability()},
		Resources:    []model.AppResource{{ID: "other-bot", Name: "other-bot", BindingMode: "explicit-owner", Status: "active"}},
	})
	svc := openResourceCore(t, t.TempDir(), catalog, newRuntimeStub())
	registerTestAgent(t, svc, "hornet")
	owner := registerResourceSession(t, svc, "owner-session", "hornet", "/home/hornet")
	liveWaiter(t, svc, owner.ID)
	for _, bind := range []struct{ app, resource string }{{"resource-source", "bot"}, {"other-source", "other-bot"}} {
		if _, err := svc.BindAppResource(resourceManagementContext(), bind.app, bind.resource, "hornet"); err != nil {
			t.Fatalf("bind resource %s: %v", bind.resource, err)
		}
	}
	app, err := svc.AppContext("resource-source")
	if err != nil {
		t.Fatal(err)
	}
	event, err := app.Publish(context.Background(), channelDraft("bot", "cross", "oc_dm"))
	if err != nil {
		t.Fatalf("publish message: %v", err)
	}

	// Another App declares bot_channel, but not this resource or this event.
	foreignScope, err := svc.ToolCall(model.WithAccessContext(context.Background(), model.AccessContext{
		SessionID: owner.ID, ResourceID: "other-bot",
	}), "other-source")
	if err != nil {
		t.Fatalf("bind other app scope: %v", err)
	}
	foreign := foreignScope.(botChannelTool)
	if _, err := foreign.PrepareBotChannelReply(context.Background(), model.BotChannelReplyRequest{InboundEventID: event.ID}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("another app cannot answer this app's event, got %v", err)
	}
	if _, err := foreign.RecordBotChannelReply(context.Background(), model.BotChannelReply{
		ResourceID: "other-bot", InboundEventID: event.ID, ConversationID: "oc_dm", MessageID: "om_x",
	}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("another app cannot record evidence for this app's event, got %v", err)
	}

	// The initiating tool's resource scope cannot be restated by the receipt.
	scope := botChannelReplier(t, svc, owner.ID)
	plan := prepareReply(t, scope, event.ID)
	if _, err := scope.RecordBotChannelReply(context.Background(), model.BotChannelReply{
		ResourceID: "other-bot", InboundEventID: event.ID, ConversationID: plan.ConversationID, MessageID: "om_7",
	}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("a receipt for another resource must be refused, got %v", err)
	}
	// A tool call without a concrete resource has no channel to answer.
	unboundScope, err := svc.ToolCall(model.WithAccessContext(context.Background(), model.AccessContext{SessionID: owner.ID}), "resource-source")
	if err != nil {
		t.Fatalf("bind unbound tool scope: %v", err)
	}
	if _, err := unboundScope.(model.BotChannelResponder).PrepareBotChannelReply(context.Background(), model.BotChannelReplyRequest{InboundEventID: event.ID}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("an app-wide tool has no resource to answer, got %v", err)
	}
	// A tool call cannot even bind another App's resource: the scope itself is
	// refused before any handler runs.
	if _, err := svc.ToolCall(model.WithAccessContext(context.Background(), model.AccessContext{
		SessionID: owner.ID, ResourceID: "other-bot",
	}), "resource-source"); !errors.Is(err, ErrForbidden) {
		t.Fatalf("an app cannot bind another app's resource, got %v", err)
	}
}

// TestBotChannelClaimIsExclusiveAcrossOverlappingSessions proves that two live
// sessions of the same owner cannot both answer one event, and that a vanished
// holder is taken over with the same idempotency key so the platform refuses a
// duplicate even after a restart.
func TestBotChannelClaimIsExclusiveAcrossOverlappingSessions(t *testing.T) {
	svc := openResourceCore(t, t.TempDir(), botChannelCatalog(), newRuntimeStub())
	registerTestAgent(t, svc, "hornet")
	old := registerResourceSession(t, svc, "old-session", "hornet", "/home/hornet")
	if _, err := svc.BindAppResource(resourceManagementContext(), "resource-source", "bot", "hornet"); err != nil {
		t.Fatalf("bind resource: %v", err)
	}
	replacement := registerResourceSession(t, svc, "new-session", "hornet", "/home/hornet")
	// Both sessions hold their own in-session rule and are live before the event,
	// so the same inbound message really wakes both of them.
	for _, session := range []model.Subscriber{old, replacement} {
		liveWaiter(t, svc, session.ID)
		scope := botChannelReplier(t, svc, session.ID)
		notify := true
		if _, err := scope.Subscribe(model.WithAccessContext(context.Background(), model.AccessContext{SessionID: session.ID}), model.SubscriptionRequest{
			App: "resource-source", ResourceID: "bot", Mode: model.SubscriptionModeInSession,
			Filters:      []model.Condition{{Path: "type", Op: "eq", Value: json.RawMessage(`"message.received"`)}},
			EnableNotify: &notify,
		}); err != nil {
			t.Fatalf("subscribe %s: %v", session.ID, err)
		}
	}
	app, err := svc.AppContext("resource-source")
	if err != nil {
		t.Fatal(err)
	}
	event, err := app.Publish(context.Background(), channelDraft("bot", "handoff", "oc_dm"))
	if err != nil {
		t.Fatalf("publish message: %v", err)
	}

	first := prepareReply(t, botChannelReplier(t, svc, old.ID), event.ID)
	overlapping := botChannelReplier(t, svc, replacement.ID)
	if _, err := overlapping.PrepareBotChannelReply(context.Background(), model.BotChannelReplyRequest{InboundEventID: event.ID}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("a live overlapping session must not answer the same event, got %v", err)
	}

	// The old session goes away; the replacement takes the claim over, but the
	// key is the same one, so a platform retry is still the same message.
	if err := svc.EndSession(context.Background(), old.ID); err != nil {
		t.Fatalf("end old session: %v", err)
	}
	taken := prepareReply(t, overlapping, event.ID)
	if taken.IdempotencyKey != first.IdempotencyKey {
		t.Fatalf("a takeover must keep the original idempotency key, got %q vs %q", taken.IdempotencyKey, first.IdempotencyKey)
	}
	if taken.ConversationID != first.ConversationID {
		t.Fatalf("a takeover must keep the event's conversation, got %+v", taken)
	}
	if _, err := overlapping.RecordBotChannelReply(context.Background(), model.BotChannelReply{
		ResourceID: "bot", InboundEventID: event.ID, ConversationID: taken.ConversationID, MessageID: "om_takeover",
	}); err != nil {
		t.Fatalf("the replacement records its answer: %v", err)
	}
	replay := prepareReply(t, overlapping, event.ID)
	if !replay.Replay || replay.MessageID != "om_takeover" {
		t.Fatalf("an answered event must replay instead of sending again, got %+v", replay)
	}
}

// TestBotChannelWakeReceiptIsNotTheNotificationIntent proves the delivery fact
// is written by a real wake only: a quiet (DND) notification records no receipt.
func TestBotChannelWakeReceiptIsNotTheNotificationIntent(t *testing.T) {
	svc := openResourceCore(t, t.TempDir(), botChannelCatalog(), newRuntimeStub())
	registerTestAgent(t, svc, "hornet")
	owner := registerResourceSession(t, svc, "owner-session", "hornet", "/home/hornet")
	if _, err := svc.BindAppResource(resourceManagementContext(), "resource-source", "bot", "hornet"); err != nil {
		t.Fatalf("bind resource: %v", err)
	}
	app, err := svc.AppContext("resource-source")
	if err != nil {
		t.Fatal(err)
	}
	liveWaiter(t, svc, owner.ID)

	ctx := model.WithAccessContext(context.Background(), model.AccessContext{SessionID: owner.ID})
	notify := true
	quiet := &model.DeliveryPolicy{DND: &model.DNDWindow{Start: "00:00", End: "23:59", TZ: "UTC"}}
	subscriber := botChannelReplier(t, svc, owner.ID)
	if _, err := subscriber.Subscribe(ctx, model.SubscriptionRequest{
		App: "resource-source", ResourceID: "bot", Mode: model.SubscriptionModeInSession,
		Filters:      []model.Condition{{Path: "type", Op: "eq", Value: json.RawMessage(`"message.received"`)}},
		EnableNotify: &notify, DeliveryPolicy: quiet,
	}); err != nil {
		t.Fatalf("subscribe quiet: %v", err)
	}
	event, err := app.Publish(context.Background(), channelDraft("bot", "quiet", "oc_dm"))
	if err != nil {
		t.Fatalf("publish quiet event: %v", err)
	}
	responder := botChannelReplier(t, svc, owner.ID).(model.BotChannelResponder)
	if _, err := responder.PrepareBotChannelReply(context.Background(), model.BotChannelReplyRequest{InboundEventID: event.ID}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("a DND-suppressed notification is not a wake, got %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		var delivered int
		if err := svc.db.QueryRow(`SELECT wake_delivered FROM event_states WHERE subscriber_id = ? AND event_id = ?`, owner.ID, event.ID).Scan(&delivered); err == nil && delivered == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("a suppressed notification must never write a wake receipt")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
