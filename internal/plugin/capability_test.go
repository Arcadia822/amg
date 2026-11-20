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
		        "chat_type": {"type": "string", "enum": ["p2p", "group"]},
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
		Modes:             []string{model.BotChannelModeCore},
		InboundEventTypes: []string{"message.received", "message.mention"},
		ConversationField: "data.chat_id",
		DirectField:       "data.chat_type",
		DirectValues:      []string{"p2p"},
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
			Modes:             []string{model.BotChannelModeCore},
			InboundEventTypes: []string{"message.received"},
			ConversationField: "data.chat_id",
		},
		"missing inbound types": {
			Name:              model.BotChannelCapability,
			Modes:             []string{model.BotChannelModeCore},
			ConversationField: "data.chat_id",
		},
		"undeclared inbound type": {
			Name:              model.BotChannelCapability,
			Modes:             []string{model.BotChannelModeCore},
			InboundEventTypes: []string{"message.received", "card.action"},
			ConversationField: "data.chat_id",
		},
		"duplicate inbound type": {
			Name:              model.BotChannelCapability,
			Modes:             []string{model.BotChannelModeCore},
			InboundEventTypes: []string{"message.received", "message.received"},
			ConversationField: "data.chat_id",
		},
		"missing conversation field": {
			Name:              model.BotChannelCapability,
			Modes:             []string{model.BotChannelModeCore},
			InboundEventTypes: []string{"message.received"},
		},
		"undeclared conversation field": {
			Name:              model.BotChannelCapability,
			Modes:             []string{model.BotChannelModeCore},
			InboundEventTypes: []string{"message.received"},
			ConversationField: "data.thread_id",
		},
		// Without both direct fields no inbound event could ever prove a direct
		// conversation, so discovery would advertise an unusable provider.
		"missing direct declaration": {
			Name:              model.BotChannelCapability,
			Modes:             []string{model.BotChannelModeCore},
			InboundEventTypes: []string{"message.received"},
			ConversationField: "data.chat_id",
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
			Modes:             []string{model.BotChannelModeCore},
			InboundEventTypes: []string{"message.received"},
			ConversationField: "data.chat_id",
		}},
		Schema: json.RawMessage(`{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","properties":{"type":{"type":"string","enum":["message.received"]},"data":{"type":"object","properties":{"chat_id":{"type":"string"}}}}}`),
	})
	if err == nil || !strings.Contains(err.Error(), "in-session") {
		t.Fatalf("a channel that cannot reach an active session must not claim bot_channel, got %v", err)
	}
}

// channelSchemaApp compiles one App with an explicit delivery declaration and a
// schema that really carries a direct/group field, so each negative case differs
// only in the capability it declares.
func channelSchemaApp(t *testing.T, delivery model.AppDelivery, capability model.AppCapability) error {
	t.Helper()
	_, err := CompileApp(model.App{
		ID:           "channel_probe",
		Delivery:     delivery,
		Capabilities: []model.AppCapability{capability},
		Schema: json.RawMessage(`{
		  "$schema": "https://json-schema.org/draft/2020-12/schema",
		  "type": "object",
		  "properties": {
		    "type": {"type": "string", "enum": ["message.received", "message.mention"]},
		    "data": {
		      "type": "object",
		      "properties": {
		        "chat_id": {"type": "string"},
		        "chat_type": {"type": "string", "enum": ["p2p", "group"]},
		        "thread": {"type": "object", "properties": {"id": {"type": "string"}}},
		        "count": {"type": "integer"}
		      }
		    }
		  }
		}`),
	})
	return err
}

func mixedDelivery() model.AppDelivery {
	return model.AppDelivery{
		Modes:       []string{model.SubscriptionModeInSession, model.SubscriptionModeNewSession},
		DefaultMode: model.SubscriptionModeInSession,
	}
}

func TestBotChannelDeclaresADirectConversation(t *testing.T) {
	capability := validBotChannel()
	capability.DirectField = "data.chat_type"
	capability.DirectValues = []string{"p2p"}
	if err := channelSchemaApp(t, mixedDelivery(), capability); err != nil {
		t.Fatalf("a complete direct declaration must compile: %v", err)
	}
}

func TestBotChannelRejectsAnInboundTypeThatCannotWakeASession(t *testing.T) {
	delivery := mixedDelivery()
	delivery.ByEventType = map[string][]string{"message.received": {model.SubscriptionModeNewSession}}
	capability := validBotChannel()
	capability.InboundEventTypes = []string{"message.received"}
	err := channelSchemaApp(t, delivery, capability)
	if err == nil || !strings.Contains(err.Error(), "in-session") {
		t.Fatalf("a type overridden to new-session-only cannot carry bot_channel, got %v", err)
	}
}

func TestBotChannelRejectsAConversationFieldThatCannotBeAString(t *testing.T) {
	cases := map[string]model.AppCapability{}
	object := validBotChannel()
	object.ConversationField = "data.thread"
	cases["object"] = object
	number := validBotChannel()
	number.ConversationField = "data.count"
	cases["integer"] = number
	top := validBotChannel()
	top.ConversationField = "type"
	cases["outside data"] = top
	spaced := validBotChannel()
	spaced.ConversationField = " data.chat_id"
	cases["leading space"] = spaced
	gap := validBotChannel()
	gap.ConversationField = "data..chat_id"
	cases["empty segment"] = gap
	for name, capability := range cases {
		if err := channelSchemaApp(t, mixedDelivery(), capability); err == nil {
			t.Errorf("%s: a conversation field Core cannot read as a string must be refused", name)
		}
	}
}

func TestBotChannelDirectDeclarationMustBeConsistent(t *testing.T) {
	fieldOnly := validBotChannel()
	fieldOnly.DirectField = "data.chat_type"
	fieldOnly.DirectValues = nil
	valuesOnly := validBotChannel()
	valuesOnly.DirectField = ""
	valuesOnly.DirectValues = []string{"p2p"}
	emptyValue := validBotChannel()
	emptyValue.DirectField = "data.chat_type"
	emptyValue.DirectValues = []string{"p2p", " "}
	objectField := validBotChannel()
	objectField.DirectField = "data.thread"
	objectField.DirectValues = []string{"p2p"}
	duplicate := validBotChannel()
	duplicate.DirectField = "data.chat_type"
	duplicate.DirectValues = []string{"p2p", "p2p"}
	for name, capability := range map[string]model.AppCapability{
		"field without values": fieldOnly,
		"values without field": valuesOnly,
		"empty value":          emptyValue,
		"non-string field":     objectField,
		"duplicate value":      duplicate,
	} {
		if err := channelSchemaApp(t, mixedDelivery(), capability); err == nil {
			t.Errorf("%s: an inconsistent direct declaration must be refused", name)
		}
	}
}

// TestBotChannelDeduplicationWindowIsBounded proves the declared deduplication
// window is treated as an authorization rather than a hint: a real window
// compiles and survives into the catalog, while a negative value and a window
// past one day are refused because Core would otherwise resend an ambiguous
// attempt far beyond any provider guarantee.
func TestBotChannelDeduplicationWindowIsBounded(t *testing.T) {
	declared := validBotChannel()
	declared.IdempotencyWindowSeconds = 3600
	compiled, err := botChannelApp(t, []model.AppCapability{declared})
	if err != nil {
		t.Fatalf("a one-hour deduplication window must compile: %v", err)
	}
	if got := compiled.App.Capabilities[0].IdempotencyWindowSeconds; got != 3600 {
		t.Fatalf("the compiled capability must keep the declared window, got %d", got)
	}

	atCap := validBotChannel()
	atCap.IdempotencyWindowSeconds = maxBotChannelIdempotencyWindowSeconds
	if _, err := botChannelApp(t, []model.AppCapability{atCap}); err != nil {
		t.Fatalf("the maximum window must still compile: %v", err)
	}

	for name, window := range map[string]int{
		"negative":       -1,
		"beyond one day": maxBotChannelIdempotencyWindowSeconds + 1,
	} {
		refused := validBotChannel()
		refused.IdempotencyWindowSeconds = window
		_, err := botChannelApp(t, []model.AppCapability{refused})
		if err == nil || !strings.Contains(err.Error(), "idempotency_window_seconds") {
			t.Errorf("%s: an unbounded deduplication window must be refused, got %v", name, err)
		}
	}
}

// TestBotChannelModesAreRequiredAndKnown proves the conversation-shape list is a
// declaration rather than a hint: every provider names at least one shape Core
// knows, and a repeated shape is a mistake rather than a second promise.
func TestBotChannelModesAreRequiredAndKnown(t *testing.T) {
	missing := validBotChannel()
	missing.Modes = nil
	unknown := validBotChannel()
	unknown.Modes = []string{model.BotChannelModeCore, "dm"}
	duplicate := validBotChannel()
	duplicate.Modes = []string{model.BotChannelModeCore, model.BotChannelModeCore}
	blank := validBotChannel()
	blank.Modes = []string{" "}
	for name, capability := range map[string]model.AppCapability{
		"missing modes":  missing,
		"unknown mode":   unknown,
		"duplicate mode": duplicate,
		"blank mode":     blank,
	} {
		if _, err := botChannelApp(t, []model.AppCapability{capability}); err == nil {
			t.Errorf("%s: a capability without a known, declared shape must be refused", name)
		}
	}
}

// TestBotChannelWithoutCoreNeedsNoReplyContract proves that thread, group and
// group_thread are provider facts: Core has no reply contract for them, so it
// does not demand the conversation and direct-conversation fields only core
// reads. A value the provider states anyway must still be real.
func TestBotChannelWithoutCoreNeedsNoReplyContract(t *testing.T) {
	threadOnly := model.AppCapability{
		Name:              model.BotChannelCapability,
		Modes:             []string{model.BotChannelModeThread, model.BotChannelModeGroupThread},
		InboundEventTypes: []string{"message.received"},
	}
	compiled, err := botChannelApp(t, []model.AppCapability{threadOnly})
	if err != nil {
		t.Fatalf("a declaration without core must compile: %v", err)
	}
	if got := compiled.App.Capabilities[0].Modes; len(got) != 2 || got[0] != model.BotChannelModeThread {
		t.Fatalf("the compiled capability must keep its declared shapes, got %v", got)
	}

	// Naming the conversation without a direct-conversation proof is a legal
	// thread/group declaration: Core never judges a reply for those shapes.
	conversationOnly := threadOnly
	conversationOnly.ConversationField = "data.chat_id"
	if _, err := botChannelApp(t, []model.AppCapability{conversationOnly}); err != nil {
		t.Fatalf("a non-core declaration may name only the conversation: %v", err)
	}

	brokenPath := threadOnly
	brokenPath.ConversationField = "data.nope"
	halfDirect := threadOnly
	halfDirect.DirectField = "data.chat_type"
	for name, capability := range map[string]model.AppCapability{
		"unknown conversation path":   brokenPath,
		"direct field without values": halfDirect,
	} {
		if _, err := botChannelApp(t, []model.AppCapability{capability}); err == nil {
			t.Errorf("%s: a stated reply contract field must be real even without core", name)
		}
	}
}

// TestBotChannelGroupOnlyMayBeWokenByANewSession proves the in-session
// requirement is core's: a group provider that reaches a session only through a
// fresh launch is a legal declaration, because Core never answers for it.
func TestBotChannelGroupOnlyMayBeWokenByANewSession(t *testing.T) {
	delivery := model.AppDelivery{
		Modes:       []string{model.SubscriptionModeNewSession},
		DefaultMode: model.SubscriptionModeNewSession,
	}
	capability := model.AppCapability{
		Name:              model.BotChannelCapability,
		Modes:             []string{model.BotChannelModeGroup},
		InboundEventTypes: []string{"message.mention"},
	}
	if err := channelSchemaApp(t, delivery, capability); err != nil {
		t.Fatalf("a group-only declaration must compile over new-session delivery: %v", err)
	}
}
