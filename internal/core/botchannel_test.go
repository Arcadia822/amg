package core

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/arcadia/amg/pkg/model"
)

// botChannelCatalog is the stub organization with one concrete channel resource
// whose provider declares bot_channel: human messages arrive as
// message.received and the platform conversation is data.chat_id.
func botChannelCatalog() *stubCatalog {
	catalog := resourceCatalog(false, "bot")
	catalog.apps[0].Capabilities = []model.AppCapability{{
		Name:              model.BotChannelCapability,
		InboundEventTypes: []string{"message.received"},
		ConversationField: "data.chat_id",
	}}
	return catalog
}

// channelDraft is one inbound human message in a concrete platform conversation.
func channelDraft(resourceID, key, conversation string) model.Event {
	draft := resourceDraft(resourceID, key, "")
	draft.Data = json.RawMessage(`{"text":"hello","chat_id":"` + conversation + `"}`)
	return draft
}

func botChannelReplier(t *testing.T, svc *Service, sessionID string) model.BotChannelReplier {
	t.Helper()
	ctx := model.WithAccessContext(context.Background(), model.AccessContext{SessionID: sessionID})
	scope, err := svc.ToolCall(ctx, "resource-source")
	if err != nil {
		t.Fatalf("bind tool call scope: %v", err)
	}
	replier, ok := scope.(model.BotChannelReplier)
	if !ok {
		t.Fatal("a tool call scope must record bot channel replies")
	}
	return replier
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

// TestBotChannelSeparatesSupportBindingAndVerification is the whole contract in
// one journey: the provider declaration is readable before anything is bound,
// binding alone still proves nothing, an undelivered event read manually cannot
// pass, and only a reply in the same conversation recorded by the bound owner's
// live session upgrades the resource.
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
	if channels[0].ConversationField != "data.chat_id" || len(channels[0].InboundEventTypes) != 1 {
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
	if _, err := replier.RecordBotChannelReply(context.Background(), model.BotChannelReply{
		ResourceID: "bot", InboundEventID: beforeBinding.ID, ConversationID: "oc_dm", MessageID: "om_1",
	}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("an unbound resource cannot be verified, got %v", err)
	}

	if _, err := svc.BindAppResource(resourceManagementContext(), "resource-source", "bot", "hornet"); err != nil {
		t.Fatalf("bind resource: %v", err)
	}
	bound := channelStatus(t, svc, "resource-source", "bot")
	if !bound.Bound || bound.Verified || bound.OwnerID != "hornet" {
		t.Fatalf("binding is its own fact and proves no exchange, got %+v", bound)
	}

	// A manual read of an undelivered event writes read state, not delivery. It
	// must not be usable as two-way evidence.
	if _, err := svc.Detail(context.Background(), owner.ID, beforeBinding.ID, true); err != nil {
		t.Fatalf("owner reads the pre-binding event: %v", err)
	}
	if _, err := replier.RecordBotChannelReply(context.Background(), model.BotChannelReply{
		ResourceID: "bot", InboundEventID: beforeBinding.ID, ConversationID: "oc_dm", MessageID: "om_2",
	}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("a manual read is not delivery, got %v", err)
	}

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

	foreignReplier := botChannelReplier(t, svc, foreign.ID)
	if _, err := foreignReplier.RecordBotChannelReply(context.Background(), model.BotChannelReply{
		ResourceID: "bot", InboundEventID: delivered.ID, ConversationID: "oc_dm", MessageID: "om_3",
	}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("a session of another owner cannot verify the channel, got %v", err)
	}
	if _, err := replier.RecordBotChannelReply(context.Background(), model.BotChannelReply{
		ResourceID: "bot", InboundEventID: delivered.ID, ConversationID: "oc_elsewhere", MessageID: "om_4",
	}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("a reply in another conversation cannot verify the channel, got %v", err)
	}

	verification, err := replier.RecordBotChannelReply(context.Background(), model.BotChannelReply{
		ResourceID: "bot", InboundEventID: delivered.ID, ConversationID: "oc_dm", MessageID: "om_5",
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
}
