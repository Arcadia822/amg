package plugin

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/arcadia/amg/pkg/model"
)

// botChannelApp compiles a minimal App that declares bot_channel over the two
// message event types and the conversation field its receipts will name.
func botChannelApp(t *testing.T, capabilities []model.AppCapability) (*CompiledApp, error) {
	t.Helper()
	return CompileApp(model.App{
		ID:           "channel_probe",
		Name:         "Channel probe",
		Delivery:     testDelivery(),
		Capabilities: capabilities,
		Schema: json.RawMessage(`{
		  "$schema": "https://json-schema.org/draft/2020-12/schema",
		  "title": "ChannelProbe",
		  "type": "object",
		  "properties": {
		    "type": {"type": "string", "enum": ["message.received", "message.mention"]},
		    "data": {
		      "type": "object",
		      "properties": {
		        "chat_id": {"type": "string"},
		        "text": {"type": "string"}
		      }
		    }
		  }
		}`),
	})
}

func validBotChannel() model.AppCapability {
	return model.AppCapability{
		Name:              model.BotChannelCapability,
		InboundEventTypes: []string{"message.received", "message.mention"},
		ConversationField: "data.chat_id",
	}
}

func TestBotChannelCapabilityCompilesAndSurvivesTheCatalog(t *testing.T) {
	compiled, err := botChannelApp(t, []model.AppCapability{validBotChannel()})
	if err != nil {
		t.Fatalf("a complete bot_channel declaration must compile: %v", err)
	}
	if len(compiled.App.Capabilities) != 1 || compiled.App.Capabilities[0].Name != model.BotChannelCapability {
		t.Fatalf("the compiled app must keep its capability declaration, got %+v", compiled.App.Capabilities)
	}
	if _, ok := compiled.Fields["data.chat_id"]; !ok {
		t.Fatal("the declared conversation field must be a compiled schema path")
	}
}

func TestBotChannelCapabilityRefusesIncompleteDeclarations(t *testing.T) {
	cases := map[string]model.AppCapability{
		"unknown name": {
			Name:              "telepathy",
			InboundEventTypes: []string{"message.received"},
			ConversationField: "data.chat_id",
		},
		"missing inbound types": {
			Name:              model.BotChannelCapability,
			ConversationField: "data.chat_id",
		},
		"undeclared inbound type": {
			Name:              model.BotChannelCapability,
			InboundEventTypes: []string{"message.received", "card.action"},
			ConversationField: "data.chat_id",
		},
		"duplicate inbound type": {
			Name:              model.BotChannelCapability,
			InboundEventTypes: []string{"message.received", "message.received"},
			ConversationField: "data.chat_id",
		},
		"missing conversation field": {
			Name:              model.BotChannelCapability,
			InboundEventTypes: []string{"message.received"},
		},
		"undeclared conversation field": {
			Name:              model.BotChannelCapability,
			InboundEventTypes: []string{"message.received"},
			ConversationField: "data.thread_id",
		},
		"empty name": {},
	}
	for name, capability := range cases {
		if _, err := botChannelApp(t, []model.AppCapability{capability}); err == nil {
			t.Errorf("%s: an incomplete declaration must be refused", name)
		}
	}
}

func TestBotChannelCapabilityRequiresDuplicateDetection(t *testing.T) {
	capability := validBotChannel()
	_, err := botChannelApp(t, []model.AppCapability{capability, capability})
	if err == nil || !strings.Contains(err.Error(), "duplicate capability") {
		t.Fatalf("declaring the same capability twice must be refused, got %v", err)
	}
}

func TestBotChannelCapabilityRequiresInSessionDelivery(t *testing.T) {
	_, err := CompileApp(model.App{
		ID:       "channel_probe",
		Delivery: model.AppDelivery{Modes: []string{model.SubscriptionModeNewSession}, DefaultMode: model.SubscriptionModeNewSession},
		Capabilities: []model.AppCapability{{
			Name:              model.BotChannelCapability,
			InboundEventTypes: []string{"message.received"},
			ConversationField: "data.chat_id",
		}},
		Schema: json.RawMessage(`{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","properties":{"type":{"type":"string","enum":["message.received"]},"data":{"type":"object","properties":{"chat_id":{"type":"string"}}}}}`),
	})
	if err == nil || !strings.Contains(err.Error(), "in-session") {
		t.Fatalf("a channel that cannot reach an active session must not claim bot_channel, got %v", err)
	}
}
