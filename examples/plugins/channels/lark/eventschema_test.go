package main

import (
	"context"
	"testing"

	"github.com/arcadia/amg/internal/plugin"
	"github.com/arcadia/amg/pkg/model"

	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

// TestPublishedEventsMatchTheShippedSchema validates every envelope this App can
// publish against the schema the gateway compiles from the same plugin.json. The
// gateway refuses an event that fails here, so a field the handlers emit and the
// schema does not admit would otherwise only surface as a refused delivery in
// production - which is exactly how a card callback carrying an empty chat_type was
// caught.
func TestPublishedEventsMatchTheShippedSchema(t *testing.T) {
	app, err := loadApp()
	if err != nil {
		t.Fatalf("load the App: %v", err)
	}
	compiled, err := plugin.CompileApp(app)
	if err != nil {
		t.Fatalf("the gateway cannot compile the shipped schema: %v", err)
	}

	validate := func(stage string, events []model.Event) {
		t.Helper()
		if len(events) == 0 {
			t.Fatalf("%s published nothing", stage)
		}
		for _, event := range events {
			if err := compiled.RootSchema.Validate(plugin.BuildEventInstance(event)); err != nil {
				t.Fatalf("%s: the gateway would refuse this %s event: %v\n%s", stage, event.Type, err, event.Data)
			}
		}
	}

	// A group message with no mention, and one that addresses this App's bot.
	plain := newFakeApp()
	plainBridge := newBridge(t, plain)
	if err := plainBridge.onMessage(context.Background(), messageEnvelope(userSender("ou_alice"), larkim.EventMessage{
		MessageId: new("om_schema_1"), ChatId: new("oc_group"), ChatType: new("group"),
		MessageType: new("text"), Content: textContent("hello"),
	})); err != nil {
		t.Fatalf("onMessage: %v", err)
	}
	validate("a plain message", plain.events())

	mention := newFakeApp()
	mentionBridge := newBridge(t, mention)
	if err := mentionBridge.onMessage(context.Background(), messageEnvelope(userSender("ou_alice"), larkim.EventMessage{
		MessageId: new("om_schema_2"), ChatId: new("oc_group"), ChatType: new("group"),
		MessageType: new("text"), Content: textContent("@_user_1 hello"),
		Mentions: []*larkim.MentionEvent{botMention("ou_bot", "AMG")},
	})); err != nil {
		t.Fatalf("onMessage: %v", err)
	}
	validate("a mention of this bot", mention.events())

	// A threaded message remains a thread reply.
	threaded := newFakeApp()
	threadedBridge := newBridge(t, threaded)
	if err := threadedBridge.onMessage(context.Background(), messageEnvelope(userSender("ou_alice"), larkim.EventMessage{
		MessageId: new("om_schema_3"), ChatId: new("oc_group"), ChatType: new("group"),
		RootId: new("om_root"), MessageType: new("text"), Content: textContent("just a reply"),
	})); err != nil {
		t.Fatalf("onMessage: %v", err)
	}
	validate("a thread reply", threaded.events())

	// A rich-text post carries its rendered body in the same data.text field.
	rich := newFakeApp()
	richBridge := newBridge(t, rich)
	if err := richBridge.onMessage(context.Background(), messageEnvelope(userSender("ou_alice"), larkim.EventMessage{
		MessageId: new("om_schema_4"), ChatId: new("oc_group"), ChatType: new("group"),
		MessageType: new("post"), Content: postContent(map[string]any{
			"zh_cn": map[string]any{
				"title":   "发布检查",
				"content": []any{[]any{map[string]any{"tag": "text", "text": "请确认"}}},
			},
		}),
	})); err != nil {
		t.Fatalf("onMessage: %v", err)
	}
	validate("a rich-text post", rich.events())

	// Card callbacks may omit the conversation kind.
	stray := newFakeApp()
	strayBridge := newBridge(t, stray)
	if _, err := strayBridge.onCardAction(context.Background(),
		cardActionEnvelope("evt_schema_1", "oc_group", "om_card_schema", "ou_carol",
			map[string]any{"amg_cor": "cor_absent", "opt": "yes"})); err != nil {
		t.Fatalf("onCardAction: %v", err)
	}
	validate("an unrelated card click", stray.events())

}
