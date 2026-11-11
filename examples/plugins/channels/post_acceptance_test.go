package channels_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/arcadia/amg/examples/plugins/channels/internal/fakelark"
)

// Exercise the compiled plugin, its SDK WebSocket transport, and persisted
// gateway session readback. The platform is simulated; this is not a live
// Feishu tenant test.
func TestReceivedPostSurvivesPluginTransportAndSessionReadback(t *testing.T) {
	e := newEnv(t)
	listener := e.listener(t)
	for _, field := range []string{"content", "content_v2"} {
		t.Run(field, func(t *testing.T) {
			body, err := json.Marshal(map[string]any{
				"title": "Release @_user_1",
				field: [][]map[string]string{
					{{"tag": "at", "user_id": "@_user_1", "user_name": ""}, {"tag": "text", "text": " review "}, {"tag": "a", "text": "report", "href": "https://example.com/@_user_1/report"}},
					{{"tag": "img", "image_key": "img_@_user_1"}},
					{{"tag": "md", "text": "Use `<at user_id=\"@_user_1\"></at>`\n~~~xml\n<at user_id=\"@_user_1\"></at>\n~~~\nHello <at user_id=\"@_user_1\"></at>"}},
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			messageID := "om_post_transport_" + field
			e.pushMessage(t, fakelark.Message{
				MessageID: messageID, ChatID: "oc_post_transport", ChatType: "group",
				SenderID: "ou_alice", MessageType: "post", RawContent: string(body),
				Mentions: []fakelark.Mention{{Key: "@_user_1", OpenID: botOpenID, Name: "AMG", MentionedType: "bot"}},
			})
			detail := e.waitEventForMessage(t, listener, messageID)
			want := strings.Join([]string{
				"Release @_user_1",
				"@AMG review [report](https://example.com/@_user_1/report)",
				"[图片 image_key=img_@_user_1]",
				"Use `<at user_id=\"@_user_1\"></at>`\n~~~xml\n<at user_id=\"@_user_1\"></at>\n~~~\nHello @AMG",
			}, "\n")
			if got := decodeData(t, detail).Text; got != want {
				t.Fatalf("session readback changed the rich-text body:\n got: %q\nwant: %q", got, want)
			}
			if detail.Event.Type != "message.mention" || !decodeData(t, detail).MentionsBot {
				t.Fatalf("structured mention lost routing: %+v", detail.Event)
			}
			if detail.Event.Summary.Body != want {
				t.Fatalf("notification body differs from stored text: %q", detail.Event.Summary.Body)
			}
			t.Logf("Persisted session event (%s; simulated Feishu): %s", field, detail.Event.Data)
		})
	}
}
