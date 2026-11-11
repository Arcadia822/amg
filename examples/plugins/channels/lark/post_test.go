package main

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/arcadia/amg/examples/plugins/channels/internal/channel"

	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

// postContent serializes one Feishu post content document the way the platform
// delivers it: a JSON string carried in EventMessage.Content. Every fixture here
// is synthetic; no platform call, token or private history is involved.
func postContent(v any) *string {
	raw, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return new(string(raw))
}

// The live event reported message_type=post with a body that never reached the
// session: the summary was only "(post 消息)" and amg_open had no data.text. This
// test pins the whole ingress path with that message's exact identifiers, so the
// readable body, the canonical data.text field, and the unchanged routing all
// have to be true at once.
func TestPostMessageBodyReachesTheSession(t *testing.T) {
	app := newFakeApp()
	b := newBridge(t, app)

	content := postContent(map[string]any{
		"zh_cn": map[string]any{
			"title": "发布检查",
			"content": []any{
				[]any{
					map[string]any{"tag": "text", "text": "请确认 "},
					map[string]any{"tag": "a", "text": "发布单", "href": "https://example.invalid/release"},
					map[string]any{"tag": "text", "text": " 并 "},
					map[string]any{"tag": "at", "user_id": "ou_fixture_user", "user_name": "小李"},
				},
				[]any{map[string]any{"tag": "text", "text": "第二行：附上截图"}},
				[]any{map[string]any{"tag": "img", "image_key": "img_v2_fixture"}},
				[]any{map[string]any{
					"tag": "media", "file_key": "file_v2_fixture",
					"image_key": "img_v2_media", "file_name": "release.pdf",
				}},
			},
		},
	})

	const messageID = "om_x100b607550d98880b093e6cabb9a1e4"
	const threadID = "omt_19918733bf4e5b5e"
	if err := b.onMessage(context.Background(), messageEnvelope(userSender("ou_fixture_sender"), larkim.EventMessage{
		MessageId:   new(messageID),
		ChatId:      new("oc_fixture"),
		ChatType:    new("group"),
		ThreadId:    new(threadID),
		MessageType: new("post"),
		Content:     content,
		Mentions:    []*larkim.MentionEvent{botMention("ou_bot", "AMG")},
	})); err != nil {
		t.Fatalf("onMessage: %v", err)
	}
	if got := len(app.events()); got != 1 {
		t.Fatalf("one platform message must produce one event, got %d", got)
	}
	event := app.last()
	data := app.dataOf(t)

	want := strings.Join([]string{
		"发布检查",
		"请确认 [发布单](https://example.invalid/release) 并 @小李",
		"第二行：附上截图",
		"[图片 image_key=img_v2_fixture]",
		"[文件 file_name=release.pdf file_key=file_v2_fixture image_key=img_v2_media]",
	}, "\n")
	if data.Text != want {
		t.Fatalf("post body was not preserved in data.text:\n got: %q\nwant: %q", data.Text, want)
	}
	if event.Summary.Body != want {
		t.Fatalf("the summary must carry the readable body, got %q", event.Summary.Body)
	}
	if strings.Contains(event.Summary.Body, "(post 消息)") {
		t.Fatalf("the type-only placeholder survived: %q", event.Summary.Body)
	}
	// amg_open reads event.Data. The omitempty field used to be absent entirely.
	if !strings.Contains(string(event.Data), `"text":`) {
		t.Fatalf("data.text is absent from the published payload: %s", event.Data)
	}
	if data.MessageType != "post" {
		t.Fatalf("message_type must still identify a post, got %q", data.MessageType)
	}
	if len(data.Mentions) != 1 || data.Mentions[0].ID != "ou_bot" {
		t.Fatalf("the structured mentions must be retained, got %+v", data.Mentions)
	}

	// Routing, dedup and notification semantics are unchanged by the render.
	if event.Type != channel.TypeMessageMention {
		t.Fatalf("an addressed post is still a mention, got %q", event.Type)
	}
	if event.DedupKey != messageID {
		t.Fatalf("dedup key must remain the platform message id, got %q", event.DedupKey)
	}
	if event.MergeKey != channel.MergeKey(data.ThreadID) {
		t.Fatalf("merge key must still follow the thread root, got %q", event.MergeKey)
	}
	if event.Channel != channel.LaneChannel(threadID) {
		t.Fatalf("a human post in a lane still carries its channel, got %q", event.Channel)
	}
}

// TestTextAndPostPathsShareTheCanonicalTextField compares the working plain-text
// path with the path that used to lose its body. Both must publish a readable
// data.text using the same field; the text path must not change at all.
func TestTextAndPostPathsShareTheCanonicalTextField(t *testing.T) {
	textApp, postApp := newFakeApp(), newFakeApp()
	textBridge, postBridge := newBridge(t, textApp), newBridge(t, postApp)

	if err := textBridge.onMessage(context.Background(), messageEnvelope(userSender("ou_fixture"), larkim.EventMessage{
		MessageId:   new("om_text_path"),
		ChatId:      new("oc_fixture"),
		ChatType:    new("p2p"),
		MessageType: new("text"),
		Content:     textContent("plain works"),
	})); err != nil {
		t.Fatalf("text onMessage: %v", err)
	}
	if err := postBridge.onMessage(context.Background(), messageEnvelope(userSender("ou_fixture"), larkim.EventMessage{
		MessageId:   new("om_post_path"),
		ChatId:      new("oc_fixture"),
		ChatType:    new("p2p"),
		MessageType: new("post"),
		Content: postContent(map[string]any{
			"zh_cn": map[string]any{
				"title":   "标题",
				"content": []any{[]any{map[string]any{"tag": "text", "text": "第一行"}}},
			},
		}),
	})); err != nil {
		t.Fatalf("post onMessage: %v", err)
	}

	if got := textApp.dataOf(t).Text; got != "plain works" {
		t.Fatalf("the working text path changed, got %q", got)
	}
	postData := postApp.dataOf(t)
	if postData.Text != "标题\n第一行" {
		t.Fatalf("the post path must render into the same field, got %q", postData.Text)
	}
	if postData.MessageType != "post" || textApp.dataOf(t).MessageType != "text" {
		t.Fatal("message_type still distinguishes the two paths")
	}
	for name, ev := range map[string]struct{ data string }{
		"text": {data: string(textApp.last().Data)},
		"post": {data: string(postApp.last().Data)},
	} {
		if !strings.Contains(ev.data, `"text":`) {
			t.Fatalf("%s event omitted data.text: %s", name, ev.data)
		}
	}
	if strings.Contains(postApp.last().Summary.Body, "(post 消息)") {
		t.Fatalf("post summary fell back to the type placeholder: %q", postApp.last().Summary.Body)
	}
}

// TestReadableMessageBodyPostShapes pins each supported post shape: locale maps,
// a single received-message body with content_v2, and the
// element types that carry text, mentions, links and reference metadata.
func TestReadableMessageBodyPostShapes(t *testing.T) {
	cases := []struct {
		name     string
		raw      string
		want     string
		contains []string
		reject   []string
	}{
		{
			name: "english locale with styled text and a link",
			raw: string(mustJSONBytes(map[string]any{
				"en_us": map[string]any{
					"title": "Release",
					"content": []any{
						[]any{
							map[string]any{"tag": "text", "text": "See ", "style": []any{"bold"}},
							map[string]any{"tag": "a", "text": "the notes", "href": "https://example.invalid/notes"},
						},
					},
				},
			})),
			want: "Release\nSee [the notes](https://example.invalid/notes)",
		},
		{
			name: "multi-locale post keeps every rendering in a stable order",
			raw: string(mustJSONBytes(map[string]any{
				"zh_cn": map[string]any{"content": []any{[]any{map[string]any{"tag": "text", "text": "中文"}}}},
				"en_us": map[string]any{"content": []any{[]any{map[string]any{"tag": "text", "text": "English"}}}},
			})),
			want: "[zh_cn]\n中文\n[en_us]\nEnglish",
		},
		{
			name: "received content_v2 md and media",
			raw: string(mustJSONBytes(map[string]any{
				"title":   "日报",
				"content": []any{},
				"content_v2": []any{
					[]any{map[string]any{"tag": "md", "text": "第一行:[超链接<at user_id=\"ou_fixture_user\"></at>\n第二行:文本"}},
					[]any{map[string]any{"tag": "media", "file_key": "file_v2_fixture", "image_key": "img_v2_fixture"}},
				},
			})),
			want: strings.Join([]string{
				"日报",
				"第一行:[超链接@ou_fixture_user",
				"第二行:文本",
				"[文件 file_key=file_v2_fixture image_key=img_v2_fixture]",
			}, "\n"),
		},
		{
			name: "received content concatenates inline elements within paragraphs",
			raw:  `{"content":[[{"tag":"text","text":"foo"},{"tag":"text","text":"bar"}],[{"tag":"text","text":"baz"}]]}`,
			want: "foobar\nbaz",
		},
		{
			name: "mention, @all, hr, emotion and code block",
			raw: string(mustJSONBytes(map[string]any{
				"zh_cn": map[string]any{"content": []any{
					[]any{
						map[string]any{"tag": "at", "user_id": "all"},
						map[string]any{"tag": "text", "text": " "},
						map[string]any{"tag": "emotion", "emoji_type": "SMILE"},
					},
					[]any{map[string]any{"tag": "hr"}},
					[]any{map[string]any{"tag": "code_block", "language": "go", "text": "fmt.Println(1)"}},
				}},
			})),
			want: "@所有人 [表情 emoji_type=SMILE]\n---\nfmt.Println(1)",
		},
		{
			name: "unknown element degrades to explicit context",
			raw: string(mustJSONBytes(map[string]any{
				"zh_cn": map[string]any{"content": []any{[]any{
					map[string]any{"tag": "poll", "question": "要发版吗？", "options": []any{"yes", "no"}},
				}}},
			})),
			contains: []string{"未知元素", "tag=poll", "要发版吗？", `"options"`},
			reject:   []string{"(post 消息)"},
		},
		{
			name:     "file tag retains unknown element context",
			raw:      `{"content":[[{"tag":"file","file_key":"file_fixture"}]]}`,
			contains: []string{"未知元素", "tag=file", "file_fixture"},
		},
		{
			name:     "video tag retains unknown element context",
			raw:      `{"content":[[{"tag":"video","file_key":"video_fixture"}]]}`,
			contains: []string{"未知元素", "tag=video", "video_fixture"},
		},
		{
			name: "scalar content retains unknown value context",
			raw:  `{"content":"hello"}`,
			want: `[未知元素 "hello"]`,
		},
		{
			name: "single element content retains unknown value context",
			raw:  `{"content":{"tag":"text","text":"hello"}}`,
			want: `[未知元素 {"tag":"text","text":"hello"}]`,
		},
		{
			name: "string element retains unknown value context",
			raw:  `{"content":[["hello"]]}`,
			want: `[未知元素 "hello"]`,
		},
		{
			name: "nested element array retains unknown value context",
			raw:  `{"content":[[[{"tag":"text","text":"hello"}]]]}`,
			want: `[未知元素 [{"tag":"text","text":"hello"}]]`,
		},
		{
			name: "tagless text retains unknown element context",
			raw:  `{"content_v2":[[{"text":"hello"}]]}`,
			want: `[未知元素 {"text":"hello"}]`,
		},
		{
			name: "locale entry requires a body object",
			raw:  `{"zh_cn":[[{"tag":"text","text":"hello"}]]}`,
			want: "[post 消息：内容为空]",
		},
		{
			name: "emotion uses emoji type despite unsupported text",
			raw:  `{"content":[[{"tag":"emotion","emoji_type":"SMILE","text":"unsupported"}]]}`,
			want: "[表情 emoji_type=SMILE]",
		},
		{
			name:     "missing elements are reported instead of dropping the message",
			raw:      string(mustJSONBytes(map[string]any{"zh_cn": map[string]any{"content": []any{[]any{nil, map[string]any{"tag": "text"}}, []any{}}}})),
			contains: []string{"缺失元素"},
			reject:   []string{"(post 消息)"},
		},
		{
			name:     "unparseable content still reaches the session explicitly",
			raw:      "this-is-not-json",
			contains: []string{"post 消息", "内容无法解析"},
		},
		{
			name:     "empty content object is explicit",
			raw:      "{}",
			contains: []string{"post 消息", "内容为空"},
		},
		{
			name: "plain text path is unchanged",
			raw:  `{"text":"hello"}`,
			want: "hello",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			messageType := "post"
			if tc.name == "plain text path is unchanged" {
				messageType = "text"
			}
			got := readableMessageBody(messageType, tc.raw)
			if got == "" {
				t.Fatal("a post must never render to an empty body")
			}
			if tc.want != "" && got != tc.want {
				t.Fatalf("rendered body:\n got: %q\nwant: %q", got, tc.want)
			}
			for _, part := range tc.contains {
				if !strings.Contains(got, part) {
					t.Fatalf("rendered body %q is missing %q", got, part)
				}
			}
			for _, part := range tc.reject {
				if strings.Contains(got, part) {
					t.Fatalf("rendered body %q unexpectedly contains %q", got, part)
				}
			}
		})
	}
}

// mustJSONBytes is a small fixture helper; post fixtures are always JSON values.
func mustJSONBytes(v any) []byte {
	raw, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return raw
}

// TestReadableMessageBodyLeavesOtherTypesEmpty keeps the existing summary fallback
// for message types this change does not render.
func TestReadableMessageBodyLeavesOtherTypesEmpty(t *testing.T) {
	if got := readableMessageBody("image", `{"image_key":"img_fixture"}`); got != "" {
		t.Fatalf("an unsupported type must not be flattened, got %q", got)
	}
}

// TestPostMessageWithMissingOrUnknownContentDegradesExplicitly drives the full
// ingress path with the failure cases and checks that the type-only placeholder
// never hides the whole message.
func TestPostMessageWithMissingOrUnknownContentDegradesExplicitly(t *testing.T) {
	cases := []struct {
		name    string
		content *string
	}{
		{name: "nil content", content: nil},
		{name: "broken json", content: new("not-json")},
		{name: "empty object", content: postContent(map[string]any{})},
		{name: "unknown elements only", content: postContent(map[string]any{
			"zh_cn": map[string]any{"content": []any{[]any{
				map[string]any{"tag": "poll", "question": "要发版吗？"},
			}}},
		})},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			app := newFakeApp()
			b := newBridge(t, app)
			if err := b.onMessage(context.Background(), messageEnvelope(userSender("ou_fixture"), larkim.EventMessage{
				MessageId:   new("om_degrade_" + strings.ReplaceAll(tc.name, " ", "_")),
				ChatId:      new("oc_fixture"),
				ChatType:    new("p2p"),
				MessageType: new("post"),
				Content:     tc.content,
			})); err != nil {
				t.Fatalf("onMessage: %v", err)
			}
			data := app.dataOf(t)
			if data.Text == "" {
				t.Fatal("the post body was discarded again")
			}
			if strings.Contains(app.last().Summary.Body, "(post 消息)") {
				t.Fatalf("summary fell back to the type placeholder: %q", app.last().Summary.Body)
			}
			if !strings.Contains(string(app.last().Data), `"text":`) {
				t.Fatalf("data.text is absent: %s", app.last().Data)
			}
			if data.MessageType != "post" {
				t.Fatalf("message_type changed, got %q", data.MessageType)
			}
			if app.last().DedupKey != "om_degrade_"+strings.ReplaceAll(tc.name, " ", "_") {
				t.Fatal("dedup key changed")
			}
		})
	}
}

func TestPostMentionsStillRenderPlatformPlaceholders(t *testing.T) {
	app := newFakeApp()
	b := newBridge(t, app)
	content := postContent(map[string]any{
		"zh_cn": map[string]any{"content": []any{[]any{
			map[string]any{"tag": "at", "user_id": "@_user_1", "user_name": ""},
			map[string]any{"tag": "text", "text": " 请看"},
		}}},
	})
	if err := b.onMessage(context.Background(), messageEnvelope(userSender("ou_fixture"), larkim.EventMessage{
		MessageId:   new("om_post_mention"),
		ChatId:      new("oc_group"),
		ChatType:    new("group"),
		MessageType: new("post"),
		Content:     content,
		Mentions:    []*larkim.MentionEvent{botMention("ou_bot", "AMG")},
	})); err != nil {
		t.Fatalf("onMessage: %v", err)
	}
	if got := app.dataOf(t).Text; got != "@AMG 请看" {
		t.Fatalf("platform mention placeholders must still be rendered, got %q", got)
	}
	if got := app.last().Summary.Body; got != "@AMG 请看" {
		t.Fatalf("summary mention must have one prefix, got %q", got)
	}
	post := &larkim.Message{
		MsgType: new("post"),
		Body:    &larkim.MessageBody{Content: content},
	}
	if got := extractMessageText(post); got != "@_user_1 请看" {
		t.Fatalf("catch-up mention must preserve the platform placeholder, got %q", got)
	}
}

// TestPostCatchUpUsesTheSameRenderer covers the second ingress path: messages the
// platform returns from a thread list during catch-up. A post must be flattened
// the same way, while a plain text message keeps its previous behavior.
func TestPostCatchUpUsesTheSameRenderer(t *testing.T) {
	post := &larkim.Message{
		MsgType: new("post"),
		Body: &larkim.MessageBody{Content: postContent(map[string]any{
			"zh_cn": map[string]any{
				"title":   "补发",
				"content": []any{[]any{map[string]any{"tag": "text", "text": "迟到的一行"}}},
			},
		})},
	}
	if got := extractMessageText(post); got != "补发\n迟到的一行" {
		t.Fatalf("catch-up post must use the readable renderer, got %q", got)
	}

	text := &larkim.Message{
		MsgType: new("text"),
		Body:    &larkim.MessageBody{Content: textContent("hi")},
	}
	if got := extractMessageText(text); got != "hi" {
		t.Fatalf("catch-up text behavior changed, got %q", got)
	}
}

func TestPostMarkdownPreservesCode(t *testing.T) {
	const mention = `<at user_id="ou_example"></at>`
	cases := []struct {
		name string
		text string
		want string
	}{
		{"plain mention", "Hello " + mention, "Hello @ou_example"},
		{"inline code", "Use `" + mention + "` then " + mention, "Use `" + mention + "` then @ou_example"},
		{"double backticks", "Use ``a ` " + mention + "`` then " + mention, "Use ``a ` " + mention + "`` then @ou_example"},
		{"multiline span", "Use `example\n" + mention + "` then " + mention, "Use `example\n" + mention + "` then @ou_example"},
		{"backtick fence", "```xml\n" + mention + "\n```\n" + mention, "```xml\n" + mention + "\n```\n@ou_example"},
		{"tilde fence", "~~~xml\n" + mention + "\n~~~\n" + mention, "~~~xml\n" + mention + "\n~~~\n@ou_example"},
		{"indented fence", "   ```xml\n" + mention + "\n   ```\n" + mention, "   ```xml\n" + mention + "\n   ```\n@ou_example"},
		{"longer closing fence", "```xml\n" + mention + "\n````\n" + mention, "```xml\n" + mention + "\n````\n@ou_example"},
		{"short fence stays open", "````xml\n```\n" + mention, "````xml\n```\n" + mention},
		{"unclosed fence", "~~~xml\n" + mention, "~~~xml\n" + mention},
		{"unmatched span", "Use ``" + mention + "`", "Use ``@ou_example`"},
		{"escaped backtick", "Use \\`" + mention, "Use \\`@ou_example"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			content := postContent(map[string]any{
				"content_v2": []any{[]any{map[string]any{"tag": "md", "text": tc.text}}},
			})
			if got := readableMessageBody("post", *content); got != tc.want {
				t.Fatalf("Markdown rendering changed literal code:\n got: %q\nwant: %q", got, tc.want)
			}
		})
	}
}

func TestPostMentionsPreserveLinksReferencesAndCode(t *testing.T) {
	const href = "https://example.com/@_user_1/report"
	const markup = `<at user_id="@_user_1"></at>`
	for _, field := range []string{"content", "content_v2"} {
		t.Run(field, func(t *testing.T) {
			app := newFakeApp()
			b := newBridge(t, app)
			content := postContent(map[string]any{
				"title": "Example @_user_1",
				field: []any{
					[]any{
						map[string]any{"tag": "at", "user_id": "@_user_1", "user_name": ""},
						map[string]any{"tag": "text", "text": " literal @_user_1 "},
						map[string]any{"tag": "a", "text": "report", "href": href},
					},
					[]any{map[string]any{"tag": "img", "image_key": "img_@_user_1"}},
					[]any{map[string]any{"tag": "media", "file_key": "file_@_user_1", "image_key": "img_@_user_1"}},
					[]any{map[string]any{"tag": "code_block", "text": "code @_user_1"}},
					[]any{map[string]any{"tag": "md", "text": markup + " `" + markup + "`\n~~~\n" + markup + "\n~~~"}},
				},
			})
			if err := b.onMessage(context.Background(), messageEnvelope(userSender("ou_fixture"), larkim.EventMessage{
				MessageId:   new("om_post_literals_" + field),
				ChatId:      new("oc_group"),
				ChatType:    new("group"),
				MessageType: new("post"),
				Content:     content,
				Mentions:    []*larkim.MentionEvent{botMention("ou_bot", "AMG")},
			})); err != nil {
				t.Fatalf("onMessage: %v", err)
			}
			want := strings.Join([]string{
				"Example @_user_1",
				"@AMG literal @_user_1 [report](" + href + ")",
				"[图片 image_key=img_@_user_1]",
				"[文件 file_key=file_@_user_1 image_key=img_@_user_1]",
				"code @_user_1",
				"@AMG `" + markup + "`\n~~~\n" + markup + "\n~~~",
			}, "\n")
			if got := app.dataOf(t).Text; got != want {
				t.Fatalf("post mention resolution changed literal content:\n got: %q\nwant: %q", got, want)
			}
			if got := app.last().Summary.Body; got != want {
				t.Fatalf("post summary changed literal content:\n got: %q\nwant: %q", got, want)
			}
		})
	}
}
