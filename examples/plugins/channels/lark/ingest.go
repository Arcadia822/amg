package main

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/arcadia/amg/examples/plugins/channels/internal/channel"
	"github.com/arcadia/amg/pkg/model"

	larkcallback "github.com/larksuite/oapi-sdk-go/v3/event/dispatcher/callback"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

// cardDedupSeparator joins the parts of the dedup key a card callback falls back
// to when the platform delivered no event id.
const cardDedupSeparator = "|"

// larkData is the data.* payload of every event this App publishes. The
// subscribable fields come first; the rest is what amg_open reads back and what an
// agent quotes when it answers with lark-cli.
type larkData struct {
	ChatID string `json:"chat_id"`
	// ChatType is omitted when the platform did not name a kind this schema admits:
	// a card callback carries a conversation but no chat type, and claiming one
	// would be a fact the event cannot support. The gateway compiles chat_type as an
	// enum of the two real kinds, so an empty claim would fail admission.
	ChatType       string        `json:"chat_type,omitempty"`
	ThreadID       string        `json:"thread_id"`
	NativeThreadID string        `json:"native_thread_id,omitempty"`
	Sender         string        `json:"sender"`
	SenderType     string        `json:"sender_type"`
	MentionsBot    bool          `json:"mentions_bot"`
	MessageID      string        `json:"message_id,omitempty"`
	RootID         string        `json:"root_id,omitempty"`
	ParentID       string        `json:"parent_id,omitempty"`
	BatchID        string        `json:"batch_id,omitempty"`
	WindowKey      string        `json:"window_key,omitempty"`
	PendingCount   int           `json:"pending_count,omitempty"`
	MessageType    string        `json:"message_type,omitempty"`
	Text           string        `json:"text,omitempty"`
	Mentions       []larkMention `json:"mentions,omitempty"`
	Operator       string        `json:"operator,omitempty"`
	Action         string        `json:"action,omitempty"`
}

// larkMention is one mentioned user or bot. It is kept so a reader can tell who a
// message addresses without calling the platform back.
type larkMention struct {
	ID   string `json:"id,omitempty"`
	Name string `json:"name,omitempty"`
	Type string `json:"type,omitempty"`
}

// built is one normalized event plus the callback acknowledgement it owes.
type built struct {
	event model.Event
	data  larkData
	toast string
}

// onMessage turns one platform message into exactly one AMG event. Returning an
// error makes the SDK acknowledge the frame with a failure code, which is how the
// platform is asked to redeliver: admission is the only thing that proves the
// message was stored, and the message id dedup key absorbs the redelivery when the
// failure was actually a slow acknowledgement.
func (b *bridge) onMessage(ctx context.Context, ev *larkim.P2MessageReceiveV1) error {
	if ev == nil || ev.Event == nil || ev.Event.Message == nil {
		// Nothing to normalize. Acknowledging is correct: a redelivery would add
		// nothing.
		return nil
	}
	app, err := b.scopeOf()
	if err != nil {
		return err
	}
	msg := ev.Event.Message
	chatID := value(msg.ChatId)
	chatType := normChatType(value(msg.ChatType))
	messageID := value(msg.MessageId)
	senderID, senderType := senderOf(ev.Event.Sender)
	// A deployment that declares no group shape serves no group conversation at
	// all: the customer-group path below and the plain observation path both stay
	// closed, so a stored binding from an earlier manifest cannot keep publishing.
	if chatType == channel.ChatTypeGroup && !b.groupMode() {
		b.logger.Warnf("drop group message %q in %q: the manifest declares no group mode", messageID, chatID)
		return nil
	}

	policyActive, bindDoc, err := b.isCustomerGroupPolicyActive(ctx, app.Store())
	if err != nil {
		return err
	}
	binding := bindDoc.Bindings[chatID]
	if chatType == channel.ChatTypeGroup && (policyActive || binding != nil) {
		// Malformed or bot messages in customer-group mode are dropped before storage.
		if messageID == "" || senderType == channel.SenderTypeBot {
			return nil
		}
		// Deny-by-default: unlisted, unbound, unverified, paused, revoked, or removed
		// groups fail closed before storage and emit no reactions.
		if binding == nil || !binding.isActive() {
			return nil
		}
		b.threadMu.RLock()
		out, err := b.messageEventForResource(ctx, app, ev, binding.ResourceID, value(msg.ThreadId))
		b.threadMu.RUnlock()
		if err != nil {
			return err
		}
		accepted, err := b.publishAccepted(ctx, app, out.event)
		if err != nil {
			return err
		}
		if err := b.recordGroupIntake(ctx, app.Store(), binding, accepted, out.data); err != nil {
			return err
		}
		if !binding.PassiveNoReaction {
			if err := b.noteReceipt(ctx, app, accepted, receiptUnread); err != nil {
				b.logger.Warnf("record received message receipt: %v", err)
			}
		}
		return nil
	}

	// channel mode opens exactly one conversation to the outside: the owner's direct
	// one. The session this App wakes answers with the owner's authority, so a tenant
	// member who can message the bot must not reach it at all - no event, no receipt,
	// and nothing rendered as a delivered message. Without a configured owner there is
	// nothing to compare against: that boundary is stated in the README and the thread
	// tool refuses to open a lane.
	if chatType == channel.ChatTypeP2P && senderType == channel.SenderTypeUser {
		if owner := strings.TrimSpace(b.cfg.ownerOpenID); owner != "" && senderID != owner {
			b.logger.Warnf("drop direct message %q from %q: p2p inbound is restricted to the owner declared by lark/owner_open_id", messageID, senderID)
			return nil
		}
	}

	b.threadMu.RLock()
	out, err := b.messageEvent(ctx, app, ev)
	b.threadMu.RUnlock()
	if err != nil {
		return err
	}
	if err := b.publish(ctx, app, out.event); err != nil {
		return err
	}
	if err := b.noteReceipt(ctx, app, out.event, receiptUnread); err != nil {
		b.logger.Warnf("record received message receipt: %v", err)
	}
	return nil
}

// onCardAction turns one card button callback into one event. It carries the raw
// button value and the operator, so a subscriber that watches buttons sees the
// click without this App inferring what any particular button meant.
func (b *bridge) onCardAction(ctx context.Context, ev *larkcallback.CardActionTriggerEvent) (*larkcallback.CardActionTriggerResponse, error) {
	if ev == nil || ev.Event == nil {
		return &larkcallback.CardActionTriggerResponse{}, nil
	}
	app, err := b.scopeOf()
	if err != nil {
		return nil, err
	}
	out, err := b.cardActionEvent(ctx, app, ev)
	if err != nil {
		return nil, err
	}
	if err := b.publish(ctx, app, out.event); err != nil {
		return nil, err
	}
	return &larkcallback.CardActionTriggerResponse{
		Toast: &larkcallback.Toast{Type: "success", Content: out.toast},
	}, nil
}

// publish admits one event through the activated App scope. The budget keeps the
// handler inside the platform's three second acknowledgement window.
func (b *bridge) publish(ctx context.Context, app model.AppContext, event model.Event) error {
	_, err := b.publishAccepted(ctx, app, event)
	return err
}

func (b *bridge) publishAccepted(ctx context.Context, app model.AppContext, event model.Event) (model.Event, error) {
	publishCtx, cancel := context.WithTimeout(ctx, publishBudget)
	defer cancel()
	accepted, err := app.Publish(publishCtx, event)
	if err != nil {
		return model.Event{}, fmt.Errorf("publish feishu %s: %w", event.Type, err)
	}
	return accepted, nil
}

// messageEvent normalizes one platform message.
func (b *bridge) messageEvent(ctx context.Context, app model.AppContext, ev *larkim.P2MessageReceiveV1) (built, error) {
	return b.messageEventForResource(ctx, app, ev, b.resource.ID, "")
}

func (b *bridge) messageEventForResource(ctx context.Context, app model.AppContext, ev *larkim.P2MessageReceiveV1, resourceID, nativeThreadID string) (built, error) {
	msg := ev.Event.Message
	messageID := value(msg.MessageId)
	chatID := value(msg.ChatId)
	chatType := normChatType(value(msg.ChatType))
	rootID := value(msg.RootId)
	parentID := value(msg.ParentId)
	threadRoot := channel.ThreadRoot(value(msg.ThreadId), rootID, messageID)
	sender, senderType := senderOf(ev.Event.Sender)

	data := larkData{
		ChatID:         chatID,
		ChatType:       chatType,
		ThreadID:       threadRoot,
		NativeThreadID: strings.TrimSpace(nativeThreadID),
		Sender:         sender,
		SenderType:     senderType,
		MentionsBot:    chatType == channel.ChatTypeP2P || b.mentionsThisBot(ctx, msg.Mentions),
		MessageID:      messageID,
		RootID:         rootID,
		ParentID:       parentID,
		MessageType:    value(msg.MessageType),
		Text:           textOf(msg),
		Mentions:       mentionsOf(msg.Mentions),
	}

	eventType := channel.Classify(channel.Message{
		MentionsBot: data.MentionsBot,
		ChatType:    chatType,
		Threaded:    channel.IsThreadReply(threadRoot, messageID),
	})

	// A human's message inside a platform thread carries the lane channel, which
	// is what a per-lane subscription matches. A bot message and a message outside
	// any thread carry none: neither is the session's own conversation, and an
	// invented channel would match an unrelated thread.
	eventChannel := ""
	if senderType != channel.SenderTypeBot {
		eventChannel = channel.LaneChannel(value(msg.ThreadId))
	}

	out := built{data: data}
	out.event = model.Event{
		AppID:      b.app.ID,
		ResourceID: resourceID,
		Type:       eventType,
		Channel:    eventChannel,
		DedupKey:   b.messageDedupForResource(resourceID, messageID),
		MergeKey:   resourceID + ":" + channel.MergeKey(threadRoot),
		OccurredAt: occurredAtOf(value(msg.CreateTime)),
		Summary:    messageSummary(eventType, data),
		Data:       mustJSON(data),
		Source:     model.Source{Platform: "lark", Verified: false},
	}
	return out, nil
}

// cardActionEvent normalizes one card button callback.
func (b *bridge) cardActionEvent(ctx context.Context, app model.AppContext, ev *larkcallback.CardActionTriggerEvent) (built, error) {
	req := ev.Event

	chatID, messageID := "", ""
	if req.Context != nil {
		chatID = req.Context.OpenChatID
		messageID = req.Context.OpenMessageID
	}
	operator := ""
	if req.Operator != nil {
		operator = req.Operator.OpenID
	}
	eventID := ""
	if ev.EventV2Base != nil && ev.EventV2Base.Header != nil {
		eventID = ev.EventV2Base.Header.EventID
	}

	data := larkData{
		ChatID:     chatID,
		MessageID:  messageID,
		Sender:     operator,
		SenderType: channel.SenderTypeUser,
		Operator:   operator,
		Action:     actionEcho(req),
	}

	out := built{toast: "已收到"}
	out.event = model.Event{
		AppID:      b.app.ID,
		ResourceID: b.resource.ID,
		Type:       channel.TypeCardAction,
		DedupKey:   b.resource.ID + ":action:" + cardDedupKey(eventID, operator, data.Action),
		OccurredAt: time.Now().UTC(),
		Summary:    messageSummary(channel.TypeCardAction, data),
		Data:       mustJSON(data),
		Source:     model.Source{Platform: "lark", Verified: false},
	}
	return out, nil
}

// ---- platform value helpers ----

func actionValue(req *larkcallback.CardActionTriggerRequest, key string) any {
	if req == nil || req.Action == nil {
		return nil
	}
	return req.Action.Value[key]
}

func stringValue(v any) string {
	switch typed := v.(type) {
	case string:
		return typed
	case nil:
		return ""
	default:
		return fmt.Sprint(typed)
	}
}

// actionEcho renders the button value this App put on the card, so a reader can
// see which question and option a click referred to without any platform lookup.
func actionEcho(req *larkcallback.CardActionTriggerRequest) string {
	if req == nil || req.Action == nil || len(req.Action.Value) == 0 {
		return ""
	}
	raw, err := json.Marshal(req.Action.Value)
	if err != nil {
		return ""
	}
	return string(raw)
}

// cardDedupKey is the dedup key of one card callback. The platform event id is the
// platform's own redelivery identity, so it is used whenever it exists.
func cardDedupKey(eventID, operator, action string) string {
	if eventID != "" {
		return eventID
	}
	return strings.Join([]string{"card", operator, action}, cardDedupSeparator)
}

func value(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

// normChatType maps the platform's conversation kind onto the two the event schema
// declares. A value this App does not recognize is reported as unknown (empty)
// instead of being forwarded verbatim: the gateway compiles chat_type as an enum, so
// an unrecognized kind would fail the whole event's admission over a descriptive
// field, and a claim the platform did not make is worse than an absent one.
func normChatType(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case channel.ChatTypeP2P, "direct", "im":
		return channel.ChatTypeP2P
	case channel.ChatTypeGroup, "topic", "chat":
		return channel.ChatTypeGroup
	default:
		return ""
	}
}

func senderOf(sender *larkim.EventSender) (string, string) {
	if sender == nil {
		return "", ""
	}
	senderType := channel.SenderTypeUser
	if strings.EqualFold(value(sender.SenderType), channel.SenderTypeBot) {
		senderType = channel.SenderTypeBot
	}
	return userIDOf(sender.SenderId), senderType
}

func userIDOf(id *larkim.UserId) string {
	if id == nil {
		return ""
	}
	for _, candidate := range []*string{id.OpenId, id.UnionId, id.UserId} {
		if trimmed := value(candidate); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func mentionsOf(mentions []*larkim.MentionEvent) []larkMention {
	if len(mentions) == 0 {
		return nil
	}
	out := make([]larkMention, 0, len(mentions))
	for _, mention := range mentions {
		if mention == nil {
			continue
		}
		kind := channel.SenderTypeUser
		if strings.EqualFold(strings.TrimSpace(value(mention.MentionedType)), channel.SenderTypeBot) {
			kind = channel.SenderTypeBot
		}
		out = append(out, larkMention{ID: userIDOf(mention.Id), Name: value(mention.Name), Type: kind})
	}
	return out
}

// mentionsThisBot reports whether one message addresses this App's bot. A direct
// message does: the platform only delivers it because the bot is the other party. A
// shared message does only when one of its mentions carries this App's own bot open
// id, which is what the platform's event actually provides.
//
// The platform marks a mentioned bot by kind and never says "this is you", so the
// identity has to come from somewhere else. When it cannot be resolved the answer is
// false rather than "any bot was mentioned": waking a session on another bot's
// mention is a wrong launch, while a missed wake stays visible as an unresolved
// identity in the log and is fixed by declaring lark/bot_open_id.
func (b *bridge) mentionsThisBot(ctx context.Context, mentions []*larkim.MentionEvent) bool {
	if len(mentions) == 0 {
		return false
	}
	openID, err := b.identity.resolve(ctx)
	if err != nil {
		b.logger.Warnf("cannot attribute a mention: %v; this App's bot open id is unresolved", err)
		return false
	}
	return mentionsBot(mentions, openID)
}

// mentionsBot reports whether one of the mentions names the given bot open id. The
// open id is the platform's own evidence: it identifies one user or bot across the
// whole tenant, so a mention of any other bot can never match.
func mentionsBot(mentions []*larkim.MentionEvent, botOpenID string) bool {
	if botOpenID == "" {
		return false
	}
	for _, mention := range mentions {
		if mention == nil || mention.Id == nil {
			continue
		}
		if value(mention.Id.OpenId) == botOpenID {
			return true
		}
	}
	return false
}

// textOf extracts the readable body of one platform message. A rich-text post is
// flattened into the same canonical data.text field as a plain text message; an
// unreadable type keeps its message_type and leaves text empty so the summary can
// still name it. A post with no content at all is reported explicitly instead of
// being silently reduced to a type-only placeholder.
func textOf(msg *larkim.EventMessage) string {
	if msg == nil {
		return ""
	}
	if msg.Content == nil {
		if isPostType(value(msg.MessageType)) {
			return postPlaceholder("平台未提供内容")
		}
		return ""
	}
	if isPostType(value(msg.MessageType)) {
		renderer := postRenderer{mentionNames: make(map[string]string, len(msg.Mentions))}
		for _, mention := range msg.Mentions {
			if mention != nil && value(mention.Key) != "" {
				renderer.mentionNames[value(mention.Key)] = value(mention.Name)
			}
		}
		return renderer.renderPostBody(*msg.Content)
	}
	return renderMentions(readableMessageBody(value(msg.MessageType), *msg.Content), msg.Mentions)
}

// renderMentions replaces the platform's @_user_N placeholders with the names the
// event already carries, so the stored text reads the way the sender wrote it.
func renderMentions(text string, mentions []*larkim.MentionEvent) string {
	if text == "" || len(mentions) == 0 {
		return text
	}
	replacements := make([]string, 0, len(mentions)*2)
	for _, mention := range mentions {
		if mention == nil {
			continue
		}
		key := value(mention.Key)
		if key == "" {
			continue
		}
		name := value(mention.Name)
		if name == "" {
			name = key
		}
		replacements = append(replacements, key, "@"+name)
	}
	if len(replacements) == 0 {
		return text
	}
	return strings.NewReplacer(replacements...).Replace(text)
}

func occurredAtOf(createTime string) time.Time {
	millis, err := strconv.ParseInt(strings.TrimSpace(createTime), 10, 64)
	if err != nil || millis <= 0 {
		return time.Time{}
	}
	return time.UnixMilli(millis).UTC()
}

func mustJSON(v any) json.RawMessage {
	raw, err := json.Marshal(v)
	if err != nil {
		// Every value here is a struct of strings and bools; an error is a
		// programming mistake, and an empty object keeps the event admissible.
		return json.RawMessage(`{}`)
	}
	return raw
}

// eventTypeLabels name each type for the notification summary a human reads.
var eventTypeLabels = map[string]string{
	channel.TypeMessageMention:  "被 @",
	channel.TypeMessageReceived: "新消息",
	channel.TypeThreadReply:     "线程回复",
	channel.TypeCardAction:      "卡片点击",
	groupReconcileEventType:     "客户群对账",
}

func messageSummary(eventType string, data larkData) model.Summary {
	label, ok := eventTypeLabels[eventType]
	if !ok {
		label = eventType
	}
	who := strings.TrimSpace(data.Sender)
	if who == "" {
		who = "有人"
	}
	title := fmt.Sprintf("[飞书] %s · %s", label, who)
	if where := strings.TrimSpace(data.ChatID); where != "" {
		title += " · " + where
	}
	body := strings.TrimSpace(data.Text)
	placeholder := false
	if body == "" && data.MessageType != "" {
		body = fmt.Sprintf("(%s 消息)", data.MessageType)
		placeholder = true
	}
	// A placeholder stands in for content the summary cannot carry (image, file,
	// card...), so readers are told to open the event, as for a cut summary.
	return model.Summary{Title: title, Body: body, Truncated: placeholder}
}
