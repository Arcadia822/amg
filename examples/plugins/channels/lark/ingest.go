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

// The only two keys this App ever puts in a card button value: Core's question
// correlation and the question's own option identifier. Nothing else - no chat
// identity, no credential - travels in a card.
const (
	cardValueCorrelation = "amg_cor"
	cardValueOption      = "opt"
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
	ChatType    string          `json:"chat_type,omitempty"`
	ThreadID    string          `json:"thread_id"`
	Sender      string          `json:"sender"`
	SenderType  string          `json:"sender_type"`
	MentionsBot bool            `json:"mentions_bot"`
	MessageID   string          `json:"message_id,omitempty"`
	RootID      string          `json:"root_id,omitempty"`
	ParentID    string          `json:"parent_id,omitempty"`
	MessageType string          `json:"message_type,omitempty"`
	Text        string          `json:"text,omitempty"`
	Mentions    []larkMention   `json:"mentions,omitempty"`
	Operator    string          `json:"operator,omitempty"`
	Action      string          `json:"action,omitempty"`
	Answer      *channel.Answer `json:"answer,omitempty"`
}

// larkMention is one mentioned user or bot. It is kept so a reader can tell who a
// message addresses without calling the platform back.
type larkMention struct {
	ID   string `json:"id,omitempty"`
	Name string `json:"name,omitempty"`
	Type string `json:"type,omitempty"`
}

// built is one normalized event plus the pending-question side effect it owes.
// Settling happens only after Core admitted the event: a question is marked
// answered once the answer is stored, so a rejected publication leaves the record
// actionable for the platform's redelivery.
type built struct {
	event       model.Event
	correlation string
	settle      bool
	answer      channel.Answer
	toast       string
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
	out, err := b.messageEvent(ctx, app, ev)
	if err != nil {
		return err
	}
	if err := b.publish(ctx, app, out.event); err != nil {
		return err
	}
	b.settleAnswer(ctx, app, out)
	return nil
}

// onCardAction turns one card button callback into one event. A click that
// validates against a question this App asked becomes question.answered with the
// question's correlation id; every other click is a plain card.action, so a
// subscriber that watches buttons still sees it but Core can never resolve a
// question from a click that did not match one.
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
	b.settleAnswer(ctx, app, out)
	return &larkcallback.CardActionTriggerResponse{
		Toast: &larkcallback.Toast{Type: "success", Content: out.toast},
	}, nil
}

// publish admits one event through the activated App scope. The budget keeps the
// handler inside the platform's three second acknowledgement window.
func (b *bridge) publish(ctx context.Context, app model.AppContext, event model.Event) error {
	publishCtx, cancel := context.WithTimeout(ctx, publishBudget)
	defer cancel()
	if _, err := app.Publish(publishCtx, event); err != nil {
		return fmt.Errorf("publish feishu %s: %w", event.Type, err)
	}
	return nil
}

// settleAnswer records the answer against the question that produced it.
func (b *bridge) settleAnswer(ctx context.Context, app model.AppContext, out built) {
	if !out.settle || out.correlation == "" {
		return
	}
	settleCtx, cancel := context.WithTimeout(ctx, publishBudget)
	defer cancel()
	if _, _, err := pendingBook(app).MarkAnswered(settleCtx, out.correlation, channel.AnswerRecord{
		OptionID:  out.answer.OptionID,
		Responder: out.answer.Responder,
		Via:       out.answer.Via,
	}); err != nil {
		// The answer event is already admitted; only this App's own record of it
		// failed. A second click republishes and Core stores it as an ordinary
		// event, so the failure is logged and not retried.
		b.logger.Warnf("record answer for question %s: %v", out.correlation, err)
	}
}

// messageEvent normalizes one platform message.
func (b *bridge) messageEvent(ctx context.Context, app model.AppContext, ev *larkim.P2MessageReceiveV1) (built, error) {
	msg := ev.Event.Message
	messageID := value(msg.MessageId)
	chatID := value(msg.ChatId)
	chatType := normChatType(value(msg.ChatType))
	rootID := value(msg.RootId)
	parentID := value(msg.ParentId)
	threadRoot := channel.ThreadRoot(value(msg.ThreadId), rootID, messageID)
	sender, senderType := senderOf(ev.Event.Sender)

	data := larkData{
		ChatID:      chatID,
		ChatType:    chatType,
		ThreadID:    threadRoot,
		Sender:      sender,
		SenderType:  senderType,
		MentionsBot: chatType == channel.ChatTypeP2P || b.mentionsThisBot(ctx, msg.Mentions),
		MessageID:   messageID,
		RootID:      rootID,
		ParentID:    parentID,
		MessageType: value(msg.MessageType),
		Text:        renderMentions(textOf(msg), msg.Mentions),
		Mentions:    mentionsOf(msg.Mentions),
	}

	out := built{}
	answered := false
	if chatID != "" && senderType != channel.SenderTypeBot {
		// Only a human's thread reply can answer, and only when it matches the
		// question this App recorded for that thread. The roots are ordered: the
		// message this one replies to is the question it answers, and the thread
		// root only names whichever question came first in the thread.
		pending, answer, ok, err := b.matchThreadAnswer(ctx, app, chatID, sender,
			[]string{parentID, rootID, threadRoot}, data.Text)
		if err != nil {
			// The record could not be read, so whether this reply answers a
			// question is unknown. Publishing now would store an answer without
			// its correlation under a dedup key the redelivery reuses, which would
			// lose it for good: ask the platform to deliver again instead.
			return built{}, err
		}
		if ok {
			answered = true
			data.Answer = &answer
			out.correlation = pending.CorrelationID
			out.answer = answer
			out.settle = true
		}
	}

	eventType := channel.Classify(channel.Message{
		Answered:    answered,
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

	out.event = model.Event{
		AppID:         b.app.ID,
		Type:          eventType,
		Channel:       eventChannel,
		DedupKey:      messageID,
		MergeKey:      channel.MergeKey(threadRoot),
		CorrelationID: out.correlation,
		OccurredAt:    occurredAtOf(value(msg.CreateTime)),
		Summary:       messageSummary(eventType, data),
		Data:          mustJSON(data),
		Source:        model.Source{Platform: "lark", Verified: false},
	}
	return out, nil
}

// cardActionEvent normalizes one card button callback.
func (b *bridge) cardActionEvent(ctx context.Context, app model.AppContext, ev *larkcallback.CardActionTriggerEvent) (built, error) {
	req := ev.Event
	correlation := stringValue(actionValue(req, cardValueCorrelation))
	optionID := stringValue(actionValue(req, cardValueOption))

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

	// eventChannel routes a validated answer back into the lane the asking session
	// opened. A question asked outside a lane carries no channel: Core still
	// resolves it through the correlation, and a guessed channel would deliver the
	// answer to an unrelated thread.
	eventChannel := ""
	out := built{toast: "已收到"}
	answered := false
	if correlation != "" {
		pending, option, ok, err := b.matchCardAnswer(ctx, app, correlation, chatID, messageID, optionID)
		if err != nil {
			// An unreadable record means the click's meaning is unknown, so the
			// callback fails: nothing is stored under the click's dedup key, no
			// toast claims success, and the click can be repeated. Publishing a
			// correlation-less event here would burn that key and lose the answer
			// this App is still able to validate.
			return built{}, err
		}
		if ok {
			answered = true
			answer := channel.Answer{
				OptionID:  option.ID,
				Text:      option.Label,
				Responder: operator,
				Via:       channel.AnswerViaCard,
			}
			data.Answer = &answer
			data.MentionsBot = false
			out.correlation = pending.CorrelationID
			out.answer = answer
			out.settle = true
			out.toast = "已记录"
			if lane, found, laneErr := channel.NewLaneBook(app.Store()).OpenFor(ctx, pending.Caller); laneErr != nil {
				// The answer is already validated; only the lane read failed, so it is
				// published without a channel and Core resolves it by correlation.
				b.logger.Warnf("read lane of session %s: %v", pending.Caller, laneErr)
			} else if found {
				eventChannel = lane.Channel
			}
		}
	}

	out.event = model.Event{
		AppID:         b.app.ID,
		Type:          channel.ClassifyCardAction(answered),
		Channel:       eventChannel,
		DedupKey:      cardDedupKey(eventID, correlation, optionID, operator),
		CorrelationID: out.correlation,
		OccurredAt:    time.Now().UTC(),
		Summary:       messageSummary(channel.ClassifyCardAction(answered), data),
		Data:          mustJSON(data),
		Source:        model.Source{Platform: "lark", Verified: false},
	}
	return out, nil
}

// matchThreadAnswer reports whether one thread reply answers an outstanding
// question. All of these must hold: the reply is a reply to the question card, the
// conversation is the one the question was asked in, a human wrote it, and the text
// selects a declared option when the question declared any.
//
// A lookup failure is returned, never reported as "no question matched": the
// caller must fail the frame so the platform redelivers it, otherwise the answer
// would be stored without its correlation and the platform's own redelivery would
// be deduplicated against that stored event.
func (b *bridge) matchThreadAnswer(ctx context.Context, app model.AppContext, chatID, responder string, replyRoots []string, text string) (channel.Pending, channel.Answer, bool, error) {
	pending, ok, err := pendingBook(app).Outstanding(ctx, replyRoots)
	if err != nil {
		return channel.Pending{}, channel.Answer{}, false, fmt.Errorf("look up outstanding question: %w", err)
	}
	if !ok {
		return channel.Pending{}, channel.Answer{}, false, nil
	}
	// The card's message id is the reply's identity, so the conversation is only
	// compared when this App knows it: a thread question whose reply body did not
	// name the conversation stays answerable by the message id alone.
	if pending.ChatID != "" && pending.ChatID != chatID {
		return channel.Pending{}, channel.Answer{}, false, nil
	}
	option, matched := channel.MatchOption(pending.Options, text)
	if !matched {
		return channel.Pending{}, channel.Answer{}, false, nil
	}
	label := strings.TrimSpace(text)
	if len(pending.Options) > 0 {
		label = option.Label
	}
	return pending, channel.Answer{
		OptionID:  option.ID,
		Text:      label,
		Responder: responder,
		Via:       channel.AnswerViaThreadReply,
	}, true, nil
}

// matchCardAnswer reports whether one card click answers an outstanding question.
// The correlation must be recorded, the option must be one this question declared,
// and every part of the card's identity this App knows must be echoed by the
// callback and equal: the conversation when it was recorded, and the card's message
// id once the platform backfilled it.
//
// A callback that omits a known part - no context, no conversation, no message id -
// is not an answer. The SDK lets those fields be absent and Core only checks the
// app, the answer type and the correlation, so accepting a correlation without its
// identity would let any card carrying it settle a question this App never showed
// to that conversation.
//
// A lookup failure is returned for the same reason as in matchThreadAnswer.
func (b *bridge) matchCardAnswer(ctx context.Context, app model.AppContext, correlation, chatID, messageID, optionID string) (channel.Pending, model.AskOption, bool, error) {
	pending, ok, err := pendingBook(app).Get(ctx, correlation)
	if err != nil {
		return channel.Pending{}, model.AskOption{}, false, fmt.Errorf("look up question %s: %w", correlation, err)
	}
	if !ok {
		return channel.Pending{}, model.AskOption{}, false, nil
	}
	if pending.ChatID != "" && (chatID == "" || pending.ChatID != chatID) {
		return channel.Pending{}, model.AskOption{}, false, nil
	}
	if pending.MessageID != "" && (messageID == "" || pending.MessageID != messageID) {
		return channel.Pending{}, model.AskOption{}, false, nil
	}
	option, found := channel.FindOption(pending.Options, optionID)
	if !found {
		// A question with declared options accepts only one of them; a question
		// without options is answered by a thread reply, so a click on it is an
		// ordinary card action.
		return channel.Pending{}, model.AskOption{}, false, nil
	}
	return pending, option, true, nil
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
func cardDedupKey(eventID, correlation, optionID, operator string) string {
	if eventID != "" {
		return eventID
	}
	return strings.Join([]string{"card", correlation, optionID, operator}, cardDedupSeparator)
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

// textOf extracts the readable body of a text message. Other message types have
// their own structured bodies; they keep their type in message_type and leave text
// empty rather than being flattened into something a reader would misread.
func textOf(msg *larkim.EventMessage) string {
	if msg == nil || msg.Content == nil {
		return ""
	}
	if !strings.EqualFold(value(msg.MessageType), "text") {
		return ""
	}
	var body struct {
		Text string `json:"text"`
	}
	if err := json.Unmarshal([]byte(*msg.Content), &body); err != nil {
		return ""
	}
	return body.Text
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
	channel.TypeMessageMention:   "被 @",
	channel.TypeMessageReceived:  "新消息",
	channel.TypeThreadReply:      "线程回复",
	channel.TypeCardAction:       "卡片点击",
	channel.TypeQuestionAnswered: "回答",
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
	if body == "" && data.Answer != nil {
		body = strings.TrimSpace(data.Answer.Text)
	}
	if body == "" && data.MessageType != "" {
		body = fmt.Sprintf("(%s 消息)", data.MessageType)
	}
	return model.Summary{Title: title, Body: body}
}
