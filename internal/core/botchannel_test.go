package core

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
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
		Modes:             []string{model.BotChannelModeCore},
		InboundEventTypes: []string{"message.received", "message.mention"},
		ConversationField: "data.chat_id",
		DirectField:       "data.chat_type",
		DirectValues:      []string{"p2p"},
		// The provider guarantees that one idempotency key cannot create a
		// second message inside this window, which is what makes a resend of an
		// ambiguous attempt safe.
		IdempotencyWindowSeconds: 3600,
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

// liveWaiter parks one real long poll for a session. The long poll is the
// transport: only the call that actually hands a notification over writes the
// wake receipt, so queueing into a raw channel would prove nothing.
func liveWaiter(t *testing.T, svc *Service, sessionID string) {
	t.Helper()
	stop := liveWaiterHandle(t, svc, sessionID)
	t.Cleanup(stop)
}

// liveWaiterHandle is liveWaiter with an explicit stop, so a test can model a
// session that is still registered but no longer reachable.
func liveWaiterHandle(t *testing.T, svc *Service, sessionID string) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			if _, err := svc.Wait(ctx, sessionID, time.Second); err != nil {
				return
			}
		}
	}()
	waitForWaiter(t, svc, sessionID)
	stopped := false
	return func() {
		if stopped {
			return
		}
		stopped = true
		cancel()
		<-done
	}
}

// awaitWakeReceipt waits until every event of one wake carries a written
// receipt. Publishing returns as soon as the frame is queued; the transport
// hands it over afterwards, so a reply prepared before the handoff would race a
// receipt that does not exist yet.
func awaitWakeReceipt(t *testing.T, svc *Service, sessionID string, eventIDs ...string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		missing := false
		for _, eventID := range eventIDs {
			var delivered int
			if err := svc.db.QueryRow(`
				SELECT wake_delivered FROM event_states WHERE subscriber_id = ? AND event_id = ?
			`, sessionID, eventID).Scan(&delivered); err != nil || delivered != 1 {
				missing = true
				break
			}
		}
		if !missing {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("no wake receipt for %v on session %s", eventIDs, sessionID)
		}
		time.Sleep(10 * time.Millisecond)
	}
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
	model.BotChannelReplyAbandoner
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
	plan, err := scope.PrepareBotChannelReply(context.Background(), model.BotChannelReplyRequest{
		InboundEventID: eventID,
		Content:        "acknowledged",
	})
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
	if got := channels[0].Modes; len(got) != 1 || got[0] != model.BotChannelModeCore {
		t.Fatalf("the declared conversation shapes must be reported, got %v", got)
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
	awaitWakeReceipt(t, svc, owner.ID, delivered.ID)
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
	awaitWakeReceipt(t, svc, owner.ID, group.ID)
	if _, err := responder.PrepareBotChannelReply(context.Background(), model.BotChannelReplyRequest{InboundEventID: group.ID}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("a group conversation is not a human bot channel, got %v", err)
	}
	direct, err := app.Publish(context.Background(), channelDraft("bot", "direct", "oc_dm"))
	if err != nil {
		t.Fatalf("publish direct message: %v", err)
	}
	awaitWakeReceipt(t, svc, owner.ID, direct.ID)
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
	awaitWakeReceipt(t, svc, owner.ID, event.ID)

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

	awaitWakeReceipt(t, svc, old.ID, event.ID)
	awaitWakeReceipt(t, svc, replacement.ID, event.ID)
	first := prepareReply(t, botChannelReplier(t, svc, old.ID), event.ID)
	overlapping := botChannelReplier(t, svc, replacement.ID)
	if _, err := overlapping.PrepareBotChannelReply(context.Background(), model.BotChannelReplyRequest{InboundEventID: event.ID}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("a live overlapping session must not answer the same event, got %v", err)
	}

	// Ending the old session does not by itself hand over a send that is still
	// in flight: the replacement is fenced until the attempt lease expires.
	if err := svc.EndSession(context.Background(), old.ID); err != nil {
		t.Fatalf("end old session: %v", err)
	}
	if _, err := overlapping.PrepareBotChannelReply(context.Background(), model.BotChannelReplyRequest{
		InboundEventID: event.ID, Content: "a different wording",
	}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("an in-flight attempt must be fenced even after its session ended, got %v", err)
	}

	// Past the attempt lease the outcome is ambiguous. The provider declares a
	// deduplication window, so a resend is safe - but only of the persisted
	// request, with the same key.
	clock := svc.now
	svc.now = func() time.Time { return clock().Add(botChannelAttemptLease + time.Second) }
	if _, err := overlapping.PrepareBotChannelReply(context.Background(), model.BotChannelReplyRequest{
		InboundEventID: event.ID, Content: "a different wording",
	}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("a retry must resend the persisted request, not new text, got %v", err)
	}
	taken := prepareReply(t, overlapping, event.ID)
	if taken.IdempotencyKey != first.IdempotencyKey {
		t.Fatalf("a takeover must keep the original idempotency key, got %q vs %q", taken.IdempotencyKey, first.IdempotencyKey)
	}
	if taken.ConversationID != first.ConversationID {
		t.Fatalf("a takeover must keep the event's conversation, got %+v", taken)
	}
	if taken.State != model.BotChannelReplyStateResendSafe {
		t.Fatalf("an ambiguous attempt inside the dedup window is a safe resend, got %+v", taken)
	}
	if taken.Content != first.Content || taken.Content == "" {
		t.Fatalf("a resend must carry the persisted request, got %+v vs %+v", taken, first)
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

// deliverChannelEvent publishes one inbound direct message and waits for the
// transport to hand the wake over, so the reply pre-flight has real evidence.
func deliverChannelEvent(t *testing.T, svc *Service, ownerID, key string) model.Event {
	t.Helper()
	app, err := svc.AppContext("resource-source")
	if err != nil {
		t.Fatal(err)
	}
	event, err := app.Publish(context.Background(), channelDraft("bot", key, "oc_dm"))
	if err != nil {
		t.Fatalf("publish %s: %v", key, err)
	}
	awaitWakeReceipt(t, svc, ownerID, event.ID)
	return event
}

// botChannelClaimOf reads one claim's persisted state.
func botChannelClaimOf(t *testing.T, svc *Service, eventID string) (state, content, key string, attempts int) {
	t.Helper()
	err := svc.db.QueryRow(`
		SELECT send_state, content, idempotency_key, attempt_count
		FROM bot_channel_reply_claims
		WHERE app_id = 'resource-source' AND resource_id = 'bot' AND inbound_event_id = ?
	`, eventID).Scan(&state, &content, &key, &attempts)
	if err != nil {
		t.Fatalf("read claim of %s: %v", eventID, err)
	}
	return state, content, key, attempts
}

// TestBotChannelSameSessionOverlapIsFenced proves an unfinished send is not a
// free claim: a second call from the same session while the first is in flight
// is refused instead of sending a second copy.
func TestBotChannelSameSessionOverlapIsFenced(t *testing.T) {
	svc := openResourceCore(t, t.TempDir(), botChannelCatalog(), newRuntimeStub())
	registerTestAgent(t, svc, "hornet")
	owner := registerResourceSession(t, svc, "owner-session", "hornet", "/home/hornet")
	if _, err := svc.BindAppResource(resourceManagementContext(), "resource-source", "bot", "hornet"); err != nil {
		t.Fatalf("bind resource: %v", err)
	}
	liveWaiter(t, svc, owner.ID)
	event := deliverChannelEvent(t, svc, owner.ID, "overlap")
	scope := botChannelReplier(t, svc, owner.ID)

	first := prepareReply(t, scope, event.ID)
	if first.State != model.BotChannelReplyStateInFlight || first.Content != "acknowledged" {
		t.Fatalf("the first pre-flight must claim and persist the request, got %+v", first)
	}
	if _, err := scope.PrepareBotChannelReply(context.Background(), model.BotChannelReplyRequest{
		InboundEventID: event.ID, Content: "acknowledged",
	}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("an overlapping call from the same session must be refused, got %v", err)
	}
	state, content, key, attempts := botChannelClaimOf(t, svc, event.ID)
	if state != model.BotChannelReplyStateInFlight || content != "acknowledged" || key != first.IdempotencyKey || attempts != 1 {
		t.Fatalf("the refused overlap must change nothing, got state=%q content=%q attempts=%d", state, content, attempts)
	}
}

// TestBotChannelAmbiguityOutsideTheDedupWindowIsNeverResent proves Core does not
// resend an attempt whose outcome is unknown once the provider's deduplication
// guarantee has passed: the only safe answer then is to reconcile with the
// platform.
func TestBotChannelAmbiguousOutsideTheDedupWindowIsNeverResent(t *testing.T) {
	catalog := botChannelCatalog()
	capability := botsChannelCapability()
	capability.IdempotencyWindowSeconds = 60
	catalog.apps[0].Capabilities = []model.AppCapability{capability}
	svc := openResourceCore(t, t.TempDir(), catalog, newRuntimeStub())
	registerTestAgent(t, svc, "hornet")
	owner := registerResourceSession(t, svc, "owner-session", "hornet", "/home/hornet")
	if _, err := svc.BindAppResource(resourceManagementContext(), "resource-source", "bot", "hornet"); err != nil {
		t.Fatalf("bind resource: %v", err)
	}
	liveWaiter(t, svc, owner.ID)
	event := deliverChannelEvent(t, svc, owner.ID, "ambiguous")
	scope := botChannelReplier(t, svc, owner.ID)
	prepareReply(t, scope, event.ID)

	// The attempt lease expires without a receipt, and the dedup window has also
	// passed: resending could create a second reply.
	clock := svc.now
	svc.now = func() time.Time { return clock().Add(botChannelAttemptLease + 61*time.Second) }
	if _, err := scope.PrepareBotChannelReply(context.Background(), model.BotChannelReplyRequest{
		InboundEventID: event.ID, Content: "acknowledged",
	}); err == nil || !strings.Contains(err.Error(), "deduplication window") {
		t.Fatalf("an ambiguous attempt outside the dedup window must be refused, got %v", err)
	}
	if state, _, _, _ := botChannelClaimOf(t, svc, event.ID); state != model.BotChannelReplyStateAmbiguous {
		t.Fatalf("the expired attempt must be recorded ambiguous, got %q", state)
	}
}

// TestBotChannelUnsentClaimIsReleased proves a definite non-send releases the
// claim for a safe retry with the identical request, and that a receipt cannot
// be recorded for a send that never happened.
func TestBotChannelUnsentClaimIsReleased(t *testing.T) {
	svc := openResourceCore(t, t.TempDir(), botChannelCatalog(), newRuntimeStub())
	registerTestAgent(t, svc, "hornet")
	owner := registerResourceSession(t, svc, "owner-session", "hornet", "/home/hornet")
	if _, err := svc.BindAppResource(resourceManagementContext(), "resource-source", "bot", "hornet"); err != nil {
		t.Fatalf("bind resource: %v", err)
	}
	liveWaiter(t, svc, owner.ID)
	event := deliverChannelEvent(t, svc, owner.ID, "unsent")
	scope := botChannelReplier(t, svc, owner.ID)

	first := prepareReply(t, scope, event.ID)
	if err := scope.AbandonBotChannelReply(context.Background(), model.BotChannelAbandonment{
		InboundEventID: event.ID, Reason: "platform refused the request before creating anything",
	}); err != nil {
		t.Fatalf("a definite non-send must release the claim: %v", err)
	}
	if state, _, _, _ := botChannelClaimOf(t, svc, event.ID); state != model.BotChannelReplyStateUnsent {
		t.Fatalf("the released claim must be recorded unsent, got %q", state)
	}
	if _, err := scope.RecordBotChannelReply(context.Background(), model.BotChannelReply{
		ResourceID: "bot", InboundEventID: event.ID, ConversationID: first.ConversationID, MessageID: "om_ghost",
	}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("a receipt for a definite non-send is not evidence, got %v", err)
	}

	// The retry is a fresh attempt of the same persisted request and key.
	retry, err := scope.PrepareBotChannelReply(context.Background(), model.BotChannelReplyRequest{
		InboundEventID: event.ID, Content: "acknowledged",
	})
	if err != nil {
		t.Fatalf("a released claim must be claimable again: %v", err)
	}
	if retry.IdempotencyKey != first.IdempotencyKey || retry.Content != first.Content || retry.State != model.BotChannelReplyStateInFlight {
		t.Fatalf("the retry must reuse the persisted request and key, got %+v vs %+v", retry, first)
	}
	if _, err := scope.RecordBotChannelReply(context.Background(), model.BotChannelReply{
		ResourceID: "bot", InboundEventID: event.ID, ConversationID: retry.ConversationID, MessageID: "om_retry",
	}); err != nil {
		t.Fatalf("the retried send records its answer: %v", err)
	}
}

// TestBotChannelUnsentClaimMayBeReworded proves the definite non-send is the
// only state that may adopt new text: nothing was created, so a reworded retry
// cannot duplicate a message and keeps the same idempotency key, while an
// in-flight claim still resends the persisted request verbatim.
func TestBotChannelUnsentClaimMayBeReworded(t *testing.T) {
	svc := openResourceCore(t, t.TempDir(), botChannelCatalog(), newRuntimeStub())
	registerTestAgent(t, svc, "hornet")
	owner := registerResourceSession(t, svc, "owner-session", "hornet", "/home/hornet")
	if _, err := svc.BindAppResource(resourceManagementContext(), "resource-source", "bot", "hornet"); err != nil {
		t.Fatalf("bind resource: %v", err)
	}
	liveWaiter(t, svc, owner.ID)
	event := deliverChannelEvent(t, svc, owner.ID, "reword")
	scope := botChannelReplier(t, svc, owner.ID)

	first := prepareReply(t, scope, event.ID)
	if _, err := scope.PrepareBotChannelReply(context.Background(), model.BotChannelReplyRequest{
		InboundEventID: event.ID, Content: "a different wording while the send may still be running",
	}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("an in-flight claim must not adopt new wording, got %v", err)
	}
	if err := scope.AbandonBotChannelReply(context.Background(), model.BotChannelAbandonment{
		InboundEventID: event.ID, Reason: "the platform rejected the request before creating anything",
	}); err != nil {
		t.Fatalf("a definite non-send must release the claim: %v", err)
	}

	// Nothing was created, so the retry may word the answer anew under the same
	// key; the claim, not the caller, now owns the reworded request.
	reworded := "the platform refused the first attempt, so here is the same answer in clearer words"
	retry, err := scope.PrepareBotChannelReply(context.Background(), model.BotChannelReplyRequest{
		InboundEventID: event.ID, Content: reworded,
	})
	if err != nil {
		t.Fatalf("an unsent claim must accept new wording: %v", err)
	}
	if retry.IdempotencyKey != first.IdempotencyKey {
		t.Fatalf("rewording must keep the idempotency key, got %q vs %q", retry.IdempotencyKey, first.IdempotencyKey)
	}
	if retry.Content != reworded || retry.State != model.BotChannelReplyStateInFlight {
		t.Fatalf("the retry must send the reworded request, got %+v", retry)
	}
	state, content, key, attempts := botChannelClaimOf(t, svc, event.ID)
	if state != model.BotChannelReplyStateInFlight || content != reworded || key != first.IdempotencyKey || attempts != 2 {
		t.Fatalf("the reworded request must be persisted on the same claim, got state=%q content=%q key=%q attempts=%d", state, content, key, attempts)
	}
}

// TestBotChannelTakeoverRequiresAnUnreachableHolder proves the claim is fenced
// on reachability, not on a status flag alone: a holder with a parked long poll
// keeps its claim even after the attempt lease, while a holder that is still
// registered but can no longer be reached does not stall recovery.
func TestBotChannelTakeoverRequiresAnUnreachableHolder(t *testing.T) {
	svc := openResourceCore(t, t.TempDir(), botChannelCatalog(), newRuntimeStub())
	registerTestAgent(t, svc, "hornet")
	holder := registerResourceSession(t, svc, "holder-session", "hornet", "/home/hornet")
	replacement := registerResourceSession(t, svc, "replacement-session", "hornet", "/home/hornet")
	if _, err := svc.BindAppResource(resourceManagementContext(), "resource-source", "bot", "hornet"); err != nil {
		t.Fatalf("bind resource: %v", err)
	}
	stopHolder := liveWaiterHandle(t, svc, holder.ID)
	liveWaiter(t, svc, replacement.ID)
	// Both sessions hold their own in-session rule, so the same inbound message
	// really wakes both of them and each gets its own receipt.
	for _, session := range []model.Subscriber{holder, replacement} {
		notify := true
		scope := botChannelReplier(t, svc, session.ID)
		if _, err := scope.Subscribe(model.WithAccessContext(context.Background(), model.AccessContext{SessionID: session.ID}), model.SubscriptionRequest{
			App: "resource-source", ResourceID: "bot", Mode: model.SubscriptionModeInSession,
			Filters:      []model.Condition{{Path: "type", Op: "eq", Value: json.RawMessage(`"message.received"`)}},
			EnableNotify: &notify,
		}); err != nil {
			t.Fatalf("subscribe %s: %v", session.ID, err)
		}
	}
	event := deliverChannelEvent(t, svc, holder.ID, "reachable-holder")
	awaitWakeReceipt(t, svc, replacement.ID, event.ID)

	claimed := prepareReply(t, botChannelReplier(t, svc, holder.ID), event.ID)
	clock := svc.now
	svc.now = func() time.Time { return clock().Add(botChannelAttemptLease + time.Second) }

	// The holder still has a parked long poll, so it is reachable and keeps the
	// claim even though its attempt lease expired.
	other := botChannelReplier(t, svc, replacement.ID)
	if _, err := other.PrepareBotChannelReply(context.Background(), model.BotChannelReplyRequest{
		InboundEventID: event.ID, Content: claimed.Content,
	}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("a reachable holder must keep its claim, got %v", err)
	}

	// The holder disappears without ending: it is registered but unreachable, so
	// recovery must not stall. The same request is reused.
	stopHolder()
	taken, err := other.PrepareBotChannelReply(context.Background(), model.BotChannelReplyRequest{
		InboundEventID: event.ID, Content: claimed.Content,
	})
	if err != nil {
		t.Fatalf("an unreachable holder must not block recovery: %v", err)
	}
	if taken.IdempotencyKey != claimed.IdempotencyKey || taken.State != "resend_safe" || taken.Content != claimed.Content {
		t.Fatalf("recovery must reuse the persisted request and key, got %+v vs %+v", taken, claimed)
	}
}

// TestBotChannelLostReceiptAcrossRestart proves the claim survives a process
// restart and that an accepted send whose receipt was lost is reconciled, not
// duplicated: inside the provider's window the retry is a documented safe
// resend of the persisted request; outside it, it is refused.
func TestBotChannelLostReceiptAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	catalog := botChannelCatalog()
	first := openResourceCore(t, dir, catalog, newRuntimeStub())
	registerTestAgent(t, first, "hornet")
	owner := registerResourceSession(t, first, "owner-session", "hornet", "/home/hornet")
	if _, err := first.BindAppResource(resourceManagementContext(), "resource-source", "bot", "hornet"); err != nil {
		t.Fatalf("bind resource: %v", err)
	}
	liveWaiter(t, first, owner.ID)
	event := deliverChannelEvent(t, first, owner.ID, "lost-receipt")
	claimed := prepareReply(t, botChannelReplier(t, first, owner.ID), event.ID)

	// The send was accepted by the platform, but the process died before the
	// receipt was recorded. The next process sees an in-flight claim that will
	// turn ambiguous.
	if err := first.Close(); err != nil {
		t.Fatalf("close the first service: %v", err)
	}
	second := openResourceCore(t, dir, catalog, newRuntimeStub())
	clock := func() time.Time { return time.Now().UTC().Add(botChannelAttemptLease + 5*time.Second) }
	second.now = clock
	scope := botChannelReplier(t, second, owner.ID)

	// Inside the provider's deduplication window a resend is safe, and it must be
	// the same request and key - proof that the claim, not new text, drives it.
	resend, err := scope.PrepareBotChannelReply(context.Background(), model.BotChannelReplyRequest{
		InboundEventID: event.ID, Content: "a different wording",
	})
	if err == nil {
		t.Fatalf("a retry with different text must be refused, got %+v", resend)
	}
	resend, err = scope.PrepareBotChannelReply(context.Background(), model.BotChannelReplyRequest{
		InboundEventID: event.ID, Content: claimed.Content,
	})
	if err != nil {
		t.Fatalf("a retry inside the dedup window must be authorized: %v", err)
	}
	if resend.IdempotencyKey != claimed.IdempotencyKey || resend.Content != claimed.Content || resend.State != "resend_safe" {
		t.Fatalf("the resend must reuse the persisted request and key, got %+v", resend)
	}
	// The platform deduplicates by key and answers with the original message id.
	if _, err := scope.RecordBotChannelReply(context.Background(), model.BotChannelReply{
		ResourceID: "bot", InboundEventID: event.ID, ConversationID: resend.ConversationID, MessageID: "om_original",
	}); err != nil {
		t.Fatalf("the reconciled receipt must be recorded: %v", err)
	}
	replay := prepareReply(t, scope, event.ID)
	if !replay.Replay || replay.MessageID != "om_original" {
		t.Fatalf("the reconciled event must replay its accepted message, got %+v", replay)
	}
}

// TestBotChannelWithoutCoreHasNoReplyContract proves Core authorizes a reply
// only for a declaration that includes core: a thread/group-only provider keeps
// its discovery row, but neither a pre-flight nor an evidence row that outlived
// a manifest change can turn it into a proven one-to-one channel.
func TestBotChannelWithoutCoreHasNoReplyContract(t *testing.T) {
	catalog := botChannelCatalog()
	capability := botsChannelCapability()
	capability.Modes = []string{model.BotChannelModeThread, model.BotChannelModeGroupThread}
	capability.ConversationField = ""
	capability.DirectField = ""
	capability.DirectValues = nil
	catalog.apps[0].Capabilities = []model.AppCapability{capability}
	svc := openResourceCore(t, t.TempDir(), catalog, newRuntimeStub())
	registerTestAgent(t, svc, "hornet")
	owner := registerResourceSession(t, svc, "owner-session", "hornet", "/home/hornet")
	if _, err := svc.BindAppResource(resourceManagementContext(), "resource-source", "bot", "hornet"); err != nil {
		t.Fatalf("bind resource: %v", err)
	}
	liveWaiter(t, svc, owner.ID)
	event := deliverChannelEvent(t, svc, owner.ID, "thread-only")
	scope := botChannelReplier(t, svc, owner.ID)
	responder := scope.(model.BotChannelResponder)
	if _, err := responder.PrepareBotChannelReply(context.Background(), model.BotChannelReplyRequest{
		InboundEventID: event.ID, Content: "acknowledged",
	}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("a declaration without core must not authorize a reply, got %v", err)
	}

	if _, err := svc.db.Exec(`
		INSERT INTO bot_channel_replies(app_id, resource_id, owner_id, session_id, inbound_event_id, conversation_id, message_id, verified_at)
		VALUES ('resource-source', 'bot', 'hornet', ?, ?, 'oc_dm', 'om_old', ?)
	`, owner.ID, event.ID, time.Now().UTC()); err != nil {
		t.Fatalf("seed evidence row: %v", err)
	}
	resource := channelStatus(t, svc, "resource-source", "bot")
	if resource.Verified || resource.Verification != nil {
		t.Fatalf("an evidence row cannot keep a non-core declaration verified, got %+v", resource)
	}
}
