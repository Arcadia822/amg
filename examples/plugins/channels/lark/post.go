package main

import (
	"encoding/json"
	"regexp"
	"sort"
	"strings"
)

// msgTypePost is the platform message type of a Feishu rich-text (富文本) message.
// Its content is not a "text" field: it is a JSON document whose readable parts
// live in locale-keyed bodies, paragraphs and tagged elements.
const msgTypePost = "post"

// maxPostEchoRunes caps the diagnostic echo of an element this App cannot render,
// so a single unexpected element cannot flood the event with a huge blob.
const maxPostEchoRunes = 200

// This file deliberately writes only into the canonical data.text string that the
// shipped schema, the notification body_template and amg_open already read. A post
// does not get a second content field or a second event shape: rendering it into
// the same readable body keeps subscriptions, filters, dedup and routing working
// exactly as they do for a plain text message.
//
// Before this renderer, textOf only admitted message_type == "text". A post was
// therefore published with an empty text (omitted from data by omitempty), and
// messageSummary fell back to the "(post 消息)" placeholder: the user's body never
// reached the session and amg_open had nothing to read back.

// isPostType reports whether the platform named this message a rich-text post.
func isPostType(messageType string) bool {
	return strings.EqualFold(strings.TrimSpace(messageType), msgTypePost)
}

// readableMessageBody renders one platform message body into the canonical
// data.text string. A type this App cannot render stays empty; the caller keeps
// message_type so the summary can still name the message.
func readableMessageBody(messageType, raw string) string {
	switch {
	case strings.EqualFold(strings.TrimSpace(messageType), "text"):
		var body struct {
			Text string `json:"text"`
		}
		if err := json.Unmarshal([]byte(raw), &body); err != nil {
			return ""
		}
		return body.Text
	case isPostType(messageType):
		return renderPostBody(raw)
	default:
		return ""
	}
}

// renderPostBody flattens one post content document. It never returns an empty
// string: a post that cannot be rendered must still reach the session as explicit
// context rather than as the "(post 消息)" placeholder that hides the whole body.
func renderPostBody(raw string) string {
	if strings.TrimSpace(raw) == "" {
		return postPlaceholder("内容为空")
	}
	var root any
	if err := json.Unmarshal([]byte(raw), &root); err != nil {
		return postPlaceholder("内容无法解析")
	}
	bodies := postLocaleBodies(root)
	if len(bodies) == 0 {
		return postPlaceholder("内容为空")
	}
	parts := make([]string, 0, len(bodies))
	for _, body := range bodies {
		rendered := renderPostLocale(body)
		if rendered == "" {
			rendered = postPlaceholder("内容为空")
		}
		if len(bodies) > 1 && body.locale != "" {
			rendered = "[" + body.locale + "]\n" + rendered
		}
		parts = append(parts, rendered)
	}
	return strings.Join(parts, "\n")
}

func postPlaceholder(reason string) string {
	return "[post 消息：" + reason + "]"
}

// postLocale is one rendering of a post. Feishu stores alternative renderings
// under locale keys (zh_cn, en_us, ja_jp, ...); a single-language post has one.
type postLocale struct {
	locale  string
	title   string
	content any
}

// postLocaleBodies accepts the post shapes the platform emits:
//
//   - {"zh_cn":{"title":...,"content":[[...]]},"en_us":{...}} (locale map)
//   - {"title":...,"content":[[...]],"content_v2":[...]} (received message)
//   - a bare content array, or a single body object without a locale wrapper
//
// Every locale is kept and rendered in a stable order, so a multi-language post
// never loses one of its renderings.
func postLocaleBodies(root any) []postLocale {
	switch typed := root.(type) {
	case nil:
		return nil
	case []any:
		return []postLocale{{content: typed}}
	case map[string]any:
		// Some delivery shapes wrap the locale map in a single "post" object.
		if inner, ok := typed["post"].(map[string]any); ok && len(typed) == 1 {
			return postLocaleBodies(inner)
		}
		if _, ok := typed["content"]; ok {
			return []postLocale{newPostLocale("", typed)}
		}
		if _, ok := typed["content_v2"]; ok {
			return []postLocale{newPostLocale("", typed)}
		}
		if _, ok := typed["title"]; ok {
			return []postLocale{newPostLocale("", typed)}
		}
		keys := make([]string, 0, len(typed))
		for k := range typed {
			keys = append(keys, k)
		}
		sort.Slice(keys, func(i, j int) bool {
			ri, rj := localeRank(keys[i]), localeRank(keys[j])
			if ri != rj {
				return ri < rj
			}
			return keys[i] < keys[j]
		})
		bodies := make([]postLocale, 0, len(keys))
		for _, k := range keys {
			if inner, ok := typed[k].(map[string]any); ok {
				bodies = append(bodies, newPostLocale(k, inner))
			} else {
				bodies = append(bodies, postLocale{locale: k, content: typed[k]})
			}
		}
		return bodies
	default:
		return []postLocale{{content: root}}
	}
}

// localeRank puts the two most common renderings first; map iteration order is
// otherwise random, which would make the stored text nondeterministic.
func localeRank(locale string) int {
	switch strings.ToLower(strings.ReplaceAll(locale, "-", "_")) {
	case "zh_cn":
		return 0
	case "en_us":
		return 1
	default:
		return 2
	}
}

func newPostLocale(locale string, obj map[string]any) postLocale {
	body := postLocale{locale: locale, title: stringValue(obj["title"])}
	// content_v2 is the received-message rendering and content is the older /
	// outbound one. Prefer the newer rendering when both exist so one message is
	// not flattened twice.
	switch {
	case nonEmptyArray(obj["content_v2"]):
		body.content = obj["content_v2"]
	case obj["content"] != nil:
		body.content = obj["content"]
	default:
		body.content = obj["content_v2"]
	}
	return body
}

func nonEmptyArray(v any) bool {
	arr, ok := v.([]any)
	return ok && len(arr) > 0
}

func renderPostLocale(body postLocale) string {
	var lines []string
	if title := strings.TrimSpace(body.title); title != "" {
		lines = append(lines, title)
	}
	if content := renderPostContent(body.content); content != "" {
		lines = append(lines, content)
	}
	return strings.Join(lines, "\n")
}

// renderPostContent walks paragraphs and inline elements, keeping their order and
// the line boundary between paragraphs.
func renderPostContent(v any) string {
	switch typed := v.(type) {
	case nil:
		return ""
	case string:
		return typed
	case []any:
		return renderPostParagraphs(typed)
	case map[string]any:
		return renderPostElement(typed)
	default:
		return postElementEcho(v)
	}
}

// renderPostParagraphs distinguishes the two array shapes Feishu uses:
//   - [][]element: every inner array is one line (a paragraph);
//   - []element: a flat run, where block elements start their own line.
func renderPostParagraphs(items []any) string {
	if len(items) == 0 {
		return ""
	}
	nested := false
	for _, item := range items {
		if _, ok := item.([]any); ok {
			nested = true
			break
		}
	}
	if !nested {
		return renderFlatElements(items)
	}
	lines := make([]string, 0, len(items))
	for _, paragraph := range items {
		if elements, ok := paragraph.([]any); ok {
			lines = append(lines, renderInlineElements(elements))
		} else {
			lines = append(lines, renderPostElement(paragraph))
		}
	}
	return strings.Join(lines, "\n")
}

func renderInlineElements(elements []any) string {
	var line strings.Builder
	for _, element := range elements {
		line.WriteString(renderPostElement(element))
	}
	return line.String()
}

// renderFlatElements keeps text, links and mentions on the same line while
// giving images, files, code blocks and unknown elements a line of their own.
func renderFlatElements(elements []any) string {
	var lines []string
	var line strings.Builder
	flush := func() {
		if line.Len() > 0 {
			lines = append(lines, line.String())
			line.Reset()
		}
	}
	for _, element := range elements {
		rendered := renderPostElement(element)
		if postElementIsBlock(element) {
			flush()
			if rendered != "" {
				lines = append(lines, rendered)
			}
			continue
		}
		line.WriteString(rendered)
	}
	flush()
	return strings.Join(lines, "\n")
}

// postElementIsBlock reports whether an element stands on its own line. Unknown
// tags are block-level so their explicit context is never hidden inside a run of
// text.
func postElementIsBlock(element any) bool {
	obj, ok := element.(map[string]any)
	if !ok {
		return false
	}
	switch strings.ToLower(stringValue(obj["tag"])) {
	case "text", "a", "at", "emotion":
		return false
	default:
		return true
	}
}

func renderPostElement(element any) string {
	switch typed := element.(type) {
	case nil:
		return "[缺失元素]"
	case string:
		return typed
	case []any:
		return renderInlineElements(typed)
	case map[string]any:
		return renderTaggedElement(typed)
	default:
		return postElementEcho(element)
	}
}

func renderTaggedElement(obj map[string]any) string {
	tag := strings.ToLower(stringValue(obj["tag"]))
	if tag == "" {
		if text := stringValue(obj["text"]); text != "" {
			return text
		}
		return unknownPostElement(obj, tag)
	}
	switch tag {
	case "text":
		return stringValue(obj["text"])
	case "a":
		label := stringValue(obj["text"])
		href := stringValue(obj["href"])
		if href == "" {
			return label
		}
		if label == "" {
			label = href
		}
		return "[" + label + "](" + href + ")"
	case "at":
		return renderPostMention(obj)
	case "img":
		return postRefMarker("图片", obj, "image_key")
	case "media", "file", "video":
		return postRefMarker("文件", obj, "file_name", "file_key", "image_key")
	case "emotion":
		if text := stringValue(obj["text"]); text != "" {
			return text
		}
		return postRefMarker("表情", obj, "emoji_type")
	case "hr":
		return "---"
	case "code_block":
		if text := stringValue(obj["text"]); text != "" {
			return text
		}
		return postRefMarker("代码块", obj, "language")
	case "md":
		return renderPostMarkdown(stringValue(obj["text"]))
	default:
		return unknownPostElement(obj, tag)
	}
}

// renderPostMention keeps the addressee readable. The structured mentions array
// on the event still carries the platform ids and types.
func renderPostMention(obj map[string]any) string {
	name := firstPostString(stringValue(obj["user_name"]), stringValue(obj["name"]))
	id := firstPostString(stringValue(obj["user_id"]), stringValue(obj["id"]))
	if id == "all" {
		return "@所有人"
	}
	if name != "" {
		return "@" + name
	}
	if id != "" {
		return "@" + id
	}
	return "@"
}

func firstPostString(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

// postRefMarker keeps the platform reference keys an agent can act on instead of
// pretending the element carried readable text. If none of the expected keys are
// present, the whole element is echoed so no metadata is silently lost.
func postRefMarker(label string, obj map[string]any, keys ...string) string {
	parts := make([]string, 0, len(keys))
	for _, key := range keys {
		if v := stringValue(obj[key]); v != "" {
			parts = append(parts, key+"="+v)
		}
	}
	if len(parts) == 0 {
		return "[" + label + " " + compactPostValue(obj) + "]"
	}
	return "[" + label + " " + strings.Join(parts, " ") + "]"
}

// postAtTag turns the inline mention markup of a received md element back into a
// readable @handle without calling the platform.
var postAtTag = regexp.MustCompile(`<at\s+user_id="([^"]*)"\s*>\s*</at>`)

func renderPostMarkdown(text string) string {
	if text == "" {
		return ""
	}
	return postAtTag.ReplaceAllString(text, "@$1")
}

func unknownPostElement(obj map[string]any, tag string) string {
	label := "未知元素"
	if tag != "" {
		label += " tag=" + tag
	}
	return "[" + label + " " + compactPostValue(obj) + "]"
}

func postElementEcho(v any) string {
	return "[未知元素 " + compactPostValue(v) + "]"
}

func compactPostValue(v any) string {
	raw, err := json.Marshal(v)
	if err != nil {
		return "内容不可用"
	}
	runes := []rune(string(raw))
	if len(runes) > maxPostEchoRunes {
		return string(runes[:maxPostEchoRunes]) + "…"
	}
	return string(runes)
}
