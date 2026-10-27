package main

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/arcadia/amg/examples/plugins/channels/internal/channel"
	"github.com/arcadia/amg/pkg/model"

	larkevent "github.com/larksuite/oapi-sdk-go/v3/event"
	larkcallback "github.com/larksuite/oapi-sdk-go/v3/event/dispatcher/callback"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

// textContent is the platform's serialized text body for one message.
func textContent(text string) *string {
	raw, err := json.Marshal(map[string]string{"text": text})
	if err != nil {
		panic(err)
	}
	return new(string(raw))
}

// messageEnvelope builds one platform message.receive payload the way the platform
// sends it: a sender, and a message carrying the identity, conversation and thread
// parts.
func messageEnvelope(sender larkim.EventSender, msg larkim.EventMessage) *larkim.P2MessageReceiveV1 {
	return &larkim.P2MessageReceiveV1{
		Event: &larkim.P2MessageReceiveV1Data{Sender: &sender, Message: &msg},
	}
}

func userSender(openID string) larkim.EventSender {
	return larkim.EventSender{
		SenderId:   &larkim.UserId{OpenId: new(openID)},
		SenderType: new("user"),
	}
}

func botMention(openID, name string) *larkim.MentionEvent {
	return &larkim.MentionEvent{
		Key:           new("@_user_1"),
		Id:            &larkim.UserId{OpenId: new(openID)},
		Name:          new(name),
		MentionedType: new("bot"),
	}
}

// newBridge returns a bridge with an activated fake App scope, so the handlers run
// the real normalization and publication path without a gateway.
func newBridge(t *testing.T, app *fakeApp) *bridge {
	t.Helper()
	if app == nil {
		app = newFakeApp()
	}
	logger := channel.NewLogger(&testWriter{t: t})
	cfg := config{appID: "cli_test", appSecret: "unused", domain: "http://127.0.0.1:1", botOpenID: "ou_bot"}
	b := &bridge{
		logger:   logger,
		cfg:      cfg,
		app:      mustLoadApp(t),
		identity: newBotIdentity(cfg, nil, nil, logger),
	}
	b.bindScope(app)
	t.Cleanup(b.unbindScope)
	return b
}

func mustLoadApp(t *testing.T) model.App {
	t.Helper()
	app, err := loadApp()
	if err != nil {
		t.Fatalf("load the embedded App declaration: %v", err)
	}
	return app
}

// testWriter forwards log lines to the test log so a failed assertion can be read
// next to what the plugin recorded.
type testWriter struct{ t *testing.T }

func (w *testWriter) Write(p []byte) (int, error) {
	w.t.Logf("plugin log: %s", string(p))
	return len(p), nil
}

// TestGroupMentionBecomesOneMentionEvent pins the normalization of an addressed
// group message: one event, the platform message id as dedup key, the thread root as
// merge key, and every subscribable field filled.
func TestGroupMentionBecomesOneMentionEvent(t *testing.T) {
	app := newFakeApp()
	b := newBridge(t, app)

	err := b.onMessage(context.Background(), messageEnvelope(userSender("ou_alice"), larkim.EventMessage{
		MessageId:   new("om_100"),
		ChatId:      new("oc_group"),
		ChatType:    new("group"),
		MessageType: new("text"),
		Content:     textContent("@_user_1 please deploy"),
		CreateTime:  new("1700000000000"),
		Mentions:    []*larkim.MentionEvent{botMention("ou_bot", "AMG")},
	}))
	if err != nil {
		t.Fatalf("onMessage: %v", err)
	}

	events := app.events()
	if len(events) != 1 {
		t.Fatalf("one platform message must produce exactly one event, got %d", len(events))
	}
	event := events[0]
	if event.Type != channel.TypeMessageMention {
		t.Fatalf("expected %q, got %q", channel.TypeMessageMention, event.Type)
	}
	if event.DedupKey != "om_100" {
		t.Fatalf("the dedup key must be the platform message id, got %q", event.DedupKey)
	}
	if event.MergeKey != "thread:om_100" {
		t.Fatalf("a fresh message merges on its own thread, got %q", event.MergeKey)
	}
	if event.CorrelationID != "" {
		t.Fatalf("a message must not carry a correlation id, got %q", event.CorrelationID)
	}
	if event.Source.Verified {
		t.Fatal("a channel event is never verified: the plugin does not counterfeit a signature")
	}
	if event.OccurredAt.UTC() != time.UnixMilli(1700000000000).UTC() {
		t.Fatalf("occurred_at must come from the platform create time, got %v", event.OccurredAt)
	}

	data := app.dataOf(t)
	if data.ChatID != "oc_group" || data.ChatType != channel.ChatTypeGroup {
		t.Fatalf("unexpected conversation fields: %+v", data)
	}
	if data.ThreadID != "om_100" {
		t.Fatalf("thread_id must be the normalized root, got %q", data.ThreadID)
	}
	if data.Sender != "ou_alice" || data.SenderType != channel.SenderTypeUser {
		t.Fatalf("unexpected sender fields: %+v", data)
	}
	if !data.MentionsBot {
		t.Fatal("a bot mention must set mentions_bot")
	}
	if data.Text != "@AMG please deploy" {
		t.Fatalf("mention placeholders must be rendered with names, got %q", data.Text)
	}
	if len(data.Mentions) != 1 || data.Mentions[0].Type != channel.SenderTypeBot || data.Mentions[0].ID != "ou_bot" {
		t.Fatalf("the mention list must record who was addressed, got %+v", data.Mentions)
	}
	if data.MessageID != "om_100" || data.MessageType != "text" {
		t.Fatalf("message identity fields missing: %+v", data)
	}
}

// TestDirectMessageIsAnAddress proves a single conversation needs no mention: the
// platform only delivers it because the bot is the other party.
func TestDirectMessageIsAnAddress(t *testing.T) {
	app := newFakeApp()
	b := newBridge(t, app)

	err := b.onMessage(context.Background(), messageEnvelope(userSender("ou_alice"), larkim.EventMessage{
		MessageId:   new("om_101"),
		ChatId:      new("oc_direct"),
		ChatType:    new("p2p"),
		MessageType: new("text"),
		Content:     textContent("hello"),
		CreateTime:  new("1700000000000"),
	}))
	if err != nil {
		t.Fatalf("onMessage: %v", err)
	}
	if got := app.last().Type; got != channel.TypeMessageMention {
		t.Fatalf("a direct message is addressed to the bot, got %q", got)
	}
	if !app.dataOf(t).MentionsBot {
		t.Fatal("a direct message reports mentions_bot")
	}
}

// TestThreadReplyMergesOnTheRoot proves a thread continues one notification: the
// merge key is the root, not the reply.
func TestThreadReplyMergesOnTheRoot(t *testing.T) {
	app := newFakeApp()
	b := newBridge(t, app)

	err := b.onMessage(context.Background(), messageEnvelope(userSender("ou_alice"), larkim.EventMessage{
		MessageId:   new("om_102"),
		ChatId:      new("oc_group"),
		ChatType:    new("group"),
		RootId:      new("om_root"),
		ParentId:    new("om_root"),
		MessageType: new("text"),
		Content:     textContent("following up"),
		CreateTime:  new("1700000000000"),
	}))
	if err != nil {
		t.Fatalf("onMessage: %v", err)
	}
	event := app.last()
	if event.Type != channel.TypeThreadReply {
		t.Fatalf("expected %q, got %q", channel.TypeThreadReply, event.Type)
	}
	if event.MergeKey != "thread:om_root" {
		t.Fatalf("a reply must merge on the thread root, got %q", event.MergeKey)
	}
	if event.DedupKey != "om_102" {
		t.Fatalf("a reply still dedups on its own message id, got %q", event.DedupKey)
	}
	if data := app.dataOf(t); data.ThreadID != "om_root" {
		t.Fatalf("thread_id must be the reply root, got %q", data.ThreadID)
	}
}

// TestPlainGroupMessage proves a message that neither addresses the bot nor replies
// is the fallback type: it accumulates a red dot and never wakes a session.
func TestPlainGroupMessage(t *testing.T) {
	app := newFakeApp()
	b := newBridge(t, app)

	err := b.onMessage(context.Background(), messageEnvelope(userSender("ou_alice"), larkim.EventMessage{
		MessageId:   new("om_103"),
		ChatId:      new("oc_group"),
		ChatType:    new("group"),
		MessageType: new("text"),
		Content:     textContent("just chatting"),
		CreateTime:  new("1700000000000"),
	}))
	if err != nil {
		t.Fatalf("onMessage: %v", err)
	}
	if got := app.last().Type; got != channel.TypeMessageReceived {
		t.Fatalf("expected %q, got %q", channel.TypeMessageReceived, got)
	}
}

// TestFailedAdmissionAsksForRedelivery proves a rejected publication is reported,
// which is how the platform is told the message was not stored.
func TestFailedAdmissionAsksForRedelivery(t *testing.T) {
	app := newFakeApp()
	app.setPublishErr(errors.New("core is unavailable"))
	b := newBridge(t, app)

	err := b.onMessage(context.Background(), messageEnvelope(userSender("ou_alice"), larkim.EventMessage{
		MessageId:   new("om_104"),
		ChatId:      new("oc_group"),
		ChatType:    new("group"),
		MessageType: new("text"),
		Content:     textContent("hi"),
	}))
	if err == nil {
		t.Fatal("a failed admission must be reported so the platform redelivers")
	}
	if len(app.events()) != 0 {
		t.Fatal("a rejected publication must not be recorded as published")
	}
}

// TestEmptyEventIsAcknowledged proves a frame with nothing to normalize is accepted
// instead of being retried forever.
func TestEmptyEventIsAcknowledged(t *testing.T) {
	app := newFakeApp()
	b := newBridge(t, app)
	if err := b.onMessage(context.Background(), &larkim.P2MessageReceiveV1{}); err != nil {
		t.Fatalf("an empty event must be acknowledged, got %v", err)
	}
	if err := b.onMessage(context.Background(), nil); err != nil {
		t.Fatalf("a nil event must be acknowledged, got %v", err)
	}
	if len(app.events()) != 0 {
		t.Fatal("nothing was published")
	}
}

// seedPending records one sent question so the answer paths have something to match.
func seedPending(t *testing.T, app *fakeApp, correlation, chatID, messageID string, options []model.AskOption) {
	t.Helper()
	book := channel.NewPendingBook(app.Store())
	if err := book.Add(context.Background(), channel.Pending{
		CorrelationID: correlation,
		Caller:        "sess_asker",
		ChatID:        chatID,
		Options:       options,
		Status:        channel.PendingSending,
	}); err != nil {
		t.Fatalf("seed pending question: %v", err)
	}
	if _, err := book.MarkSent(context.Background(), correlation, chatID, messageID, time.Now().UTC()); err != nil {
		t.Fatalf("seed sent question: %v", err)
	}
}

// TestThreadReplyAnswersQuestion proves a reply inside the question's thread, with
// text matching a declared option, becomes the answer event Core resolves.
func TestThreadReplyAnswersQuestion(t *testing.T) {
	app := newFakeApp()
	b := newBridge(t, app)
	seedPending(t, app, "cor_thread_1", "oc_group", "om_card_1", []model.AskOption{
		{ID: "yes", Label: "Yes"},
		{ID: "no", Label: "No"},
	})

	err := b.onMessage(context.Background(), messageEnvelope(userSender("ou_bob"), larkim.EventMessage{
		MessageId:   new("om_200"),
		ChatId:      new("oc_group"),
		ChatType:    new("group"),
		RootId:      new("om_card_1"),
		ParentId:    new("om_card_1"),
		MessageType: new("text"),
		Content:     textContent("YES"),
		CreateTime:  new("1700000000000"),
	}))
	if err != nil {
		t.Fatalf("onMessage: %v", err)
	}

	event := app.last()
	if event.Type != channel.TypeQuestionAnswered {
		t.Fatalf("a validated reply must be %q, got %q", channel.TypeQuestionAnswered, event.Type)
	}
	if event.CorrelationID != "cor_thread_1" {
		t.Fatalf("the answer must carry the question correlation, got %q", event.CorrelationID)
	}
	data := app.dataOf(t)
	if data.Answer == nil {
		t.Fatal("the answer event must carry its answer record")
	}
	if data.Answer.OptionID != "yes" || data.Answer.Text != "Yes" {
		t.Fatalf("the reply text must resolve to the declared option, got %+v", data.Answer)
	}
	if data.Answer.Responder != "ou_bob" || data.Answer.Via != channel.AnswerViaThreadReply {
		t.Fatalf("the answer must record who answered and how, got %+v", data.Answer)
	}

	// The question is settled in this App's own record.
	pending, ok, err := channel.NewPendingBook(app.Store()).Get(context.Background(), "cor_thread_1")
	if err != nil || !ok {
		t.Fatalf("read settled question: %v %v", ok, err)
	}
	if !pending.Settled() || pending.OptionID != "yes" || pending.Responder != "ou_bob" {
		t.Fatalf("the question must be settled with the answer, got %+v", pending)
	}
}

// TestThreadReplyWithUndeclaredOptionIsNotAnAnswer proves a reply that does not
// select a declared option stays an ordinary thread reply: a question cannot be
// answered by something it never offered.
func TestThreadReplyWithUndeclaredOptionIsNotAnAnswer(t *testing.T) {
	app := newFakeApp()
	b := newBridge(t, app)
	seedPending(t, app, "cor_thread_2", "oc_group", "om_card_2", []model.AskOption{{ID: "yes", Label: "Yes"}})

	err := b.onMessage(context.Background(), messageEnvelope(userSender("ou_bob"), larkim.EventMessage{
		MessageId:   new("om_201"),
		ChatId:      new("oc_group"),
		ChatType:    new("group"),
		RootId:      new("om_card_2"),
		MessageType: new("text"),
		Content:     textContent("maybe"),
	}))
	if err != nil {
		t.Fatalf("onMessage: %v", err)
	}
	event := app.last()
	if event.Type != channel.TypeThreadReply {
		t.Fatalf("expected %q, got %q", channel.TypeThreadReply, event.Type)
	}
	if event.CorrelationID != "" {
		t.Fatalf("an unmatched reply must not carry a correlation, got %q", event.CorrelationID)
	}
	pending, _, _ := channel.NewPendingBook(app.Store()).Get(context.Background(), "cor_thread_2")
	if pending.Settled() {
		t.Fatal("an unmatched reply must not settle the question")
	}
}

// TestReplyFromAnotherConversationIsNotAnAnswer proves the conversation is part of
// the validation: a reply that quotes the card message id from a different chat is
// not the answer to that question.
func TestReplyFromAnotherConversationIsNotAnAnswer(t *testing.T) {
	app := newFakeApp()
	b := newBridge(t, app)
	seedPending(t, app, "cor_thread_3", "oc_group", "om_card_3", []model.AskOption{{ID: "yes", Label: "Yes"}})

	err := b.onMessage(context.Background(), messageEnvelope(userSender("ou_bob"), larkim.EventMessage{
		MessageId:   new("om_202"),
		ChatId:      new("oc_other"),
		ChatType:    new("group"),
		RootId:      new("om_card_3"),
		MessageType: new("text"),
		Content:     textContent("yes"),
	}))
	if err != nil {
		t.Fatalf("onMessage: %v", err)
	}
	if app.last().Type != channel.TypeThreadReply {
		t.Fatalf("a reply from another conversation must stay %q, got %q", channel.TypeThreadReply, app.last().Type)
	}
}

// cardActionEnvelope builds one card callback the way the platform delivers it.
func cardActionEnvelope(eventID, chatID, messageID, operator string, value map[string]any) *larkcallback.CardActionTriggerEvent {
	return &larkcallback.CardActionTriggerEvent{
		EventV2Base: &larkevent.EventV2Base{Header: &larkevent.EventHeader{EventID: eventID}},
		Event: &larkcallback.CardActionTriggerRequest{
			Operator: &larkcallback.Operator{OpenID: operator},
			Action:   &larkcallback.CallBackAction{Tag: "button", Value: value},
			Context:  &larkcallback.Context{OpenChatID: chatID, OpenMessageID: messageID},
		},
	}
}

// TestCardClickAnswersQuestion proves a click on the exact card, in the exact
// conversation, for a declared option becomes the answer event with the question's
// correlation and the clicker as responder.
func TestCardClickAnswersQuestion(t *testing.T) {
	app := newFakeApp()
	b := newBridge(t, app)
	seedPending(t, app, "cor_card_1", "oc_group", "om_card_1", []model.AskOption{
		{ID: "yes", Label: "Yes, ship it"},
		{ID: "no", Label: "No"},
	})

	resp, err := b.onCardAction(context.Background(), cardActionEnvelope("evt_1", "oc_group", "om_card_1", "ou_carol",
		map[string]any{"amg_cor": "cor_card_1", "opt": "yes"}))
	if err != nil {
		t.Fatalf("onCardAction: %v", err)
	}
	if resp == nil || resp.Toast == nil || resp.Toast.Content != "已记录" {
		t.Fatalf("a recorded answer must be acknowledged with a toast, got %+v", resp)
	}

	event := app.last()
	if event.Type != channel.TypeQuestionAnswered {
		t.Fatalf("expected %q, got %q", channel.TypeQuestionAnswered, event.Type)
	}
	if event.CorrelationID != "cor_card_1" {
		t.Fatalf("the answer must carry the question correlation, got %q", event.CorrelationID)
	}
	if event.DedupKey != "evt_1" {
		t.Fatalf("a card callback dedups on the platform event id, got %q", event.DedupKey)
	}
	if event.MergeKey != "" {
		t.Fatalf("a card click has no thread to merge on, got %q", event.MergeKey)
	}
	data := app.dataOf(t)
	if data.Answer == nil || data.Answer.OptionID != "yes" || data.Answer.Text != "Yes, ship it" {
		t.Fatalf("the answer must record the declared option and its label, got %+v", data.Answer)
	}
	if data.Answer.Responder != "ou_carol" || data.Answer.Via != channel.AnswerViaCard {
		t.Fatalf("the answer must record who clicked and how, got %+v", data.Answer)
	}
	if data.Operator != "ou_carol" || data.Action == "" {
		t.Fatalf("the click must be readable from the event, got %+v", data)
	}
}

// TestCardClickWithAnUndeclaredOptionIsNotAnAnswer proves the option set is part of
// the validation.
func TestCardClickWithAnUndeclaredOptionIsNotAnAnswer(t *testing.T) {
	app := newFakeApp()
	b := newBridge(t, app)
	seedPending(t, app, "cor_card_2", "oc_group", "om_card_2", []model.AskOption{{ID: "yes", Label: "Yes"}})

	if _, err := b.onCardAction(context.Background(), cardActionEnvelope("evt_2", "oc_group", "om_card_2", "ou_carol",
		map[string]any{"amg_cor": "cor_card_2", "opt": "maybe"})); err != nil {
		t.Fatalf("onCardAction: %v", err)
	}
	event := app.last()
	if event.Type != channel.TypeCardAction || event.CorrelationID != "" {
		t.Fatalf("an undeclared option must stay an unrelated card action, got %+v", event)
	}
}

// TestCardClickFromAnotherCardIsNotAnAnswer proves the platform message id must match
// the card this App sent.
func TestCardClickFromAnotherCardIsNotAnAnswer(t *testing.T) {
	app := newFakeApp()
	b := newBridge(t, app)
	seedPending(t, app, "cor_card_3", "oc_group", "om_card_3", []model.AskOption{{ID: "yes", Label: "Yes"}})

	if _, err := b.onCardAction(context.Background(), cardActionEnvelope("evt_3", "oc_group", "om_other_card", "ou_carol",
		map[string]any{"amg_cor": "cor_card_3", "opt": "yes"})); err != nil {
		t.Fatalf("onCardAction: %v", err)
	}
	if event := app.last(); event.Type != channel.TypeCardAction || event.CorrelationID != "" {
		t.Fatalf("a click on another card must not answer the question, got %+v", event)
	}
}

// TestCardClickWithUnknownCorrelationIsNotAnAnswer proves a forged or stale
// correlation cannot resolve a question.
func TestCardClickWithUnknownCorrelationIsNotAnAnswer(t *testing.T) {
	app := newFakeApp()
	b := newBridge(t, app)

	if _, err := b.onCardAction(context.Background(), cardActionEnvelope("evt_4", "oc_group", "om_card_4", "ou_carol",
		map[string]any{"amg_cor": "cor_forged", "opt": "yes"})); err != nil {
		t.Fatalf("onCardAction: %v", err)
	}
	event := app.last()
	if event.Type != channel.TypeCardAction || event.CorrelationID != "" {
		t.Fatalf("an unknown correlation must not become an answer, got %+v", event)
	}
	if event.DedupKey != "evt_4" {
		t.Fatalf("the click still dedups on its event id, got %q", event.DedupKey)
	}
}

// TestCardCallbackWithoutEventIDStillDedups proves a callback that arrived without a
// platform event id still has a stable identity, so a redelivery does not double
// count.
func TestCardCallbackWithoutEventIDStillDedups(t *testing.T) {
	app := newFakeApp()
	b := newBridge(t, app)

	if _, err := b.onCardAction(context.Background(), cardActionEnvelope("", "oc_group", "om_card_5", "ou_carol",
		map[string]any{"amg_cor": "cor_x", "opt": "yes"})); err != nil {
		t.Fatalf("onCardAction: %v", err)
	}
	first := app.last().DedupKey
	if first == "" {
		t.Fatal("a callback without an event id still needs a dedup key")
	}
	if _, err := b.onCardAction(context.Background(), cardActionEnvelope("", "oc_group", "om_card_5", "ou_carol",
		map[string]any{"amg_cor": "cor_x", "opt": "yes"})); err != nil {
		t.Fatalf("onCardAction: %v", err)
	}
	if got := app.last().DedupKey; got != first {
		t.Fatalf("the same click must dedup identically, got %q and %q", first, got)
	}
}

// TestReplyFromABotIsNotAnAnswer proves an app cannot answer for a human.
func TestReplyFromABotIsNotAnAnswer(t *testing.T) {
	app := newFakeApp()
	b := newBridge(t, app)
	seedPending(t, app, "cor_thread_4", "oc_group", "om_card_4", []model.AskOption{{ID: "yes", Label: "Yes"}})

	botSender := larkim.EventSender{
		SenderId:   &larkim.UserId{OpenId: new("ou_other_bot")},
		SenderType: new("bot"),
	}
	err := b.onMessage(context.Background(), messageEnvelope(botSender, larkim.EventMessage{
		MessageId:   new("om_203"),
		ChatId:      new("oc_group"),
		ChatType:    new("group"),
		RootId:      new("om_card_4"),
		MessageType: new("text"),
		Content:     textContent("yes"),
	}))
	if err != nil {
		t.Fatalf("onMessage: %v", err)
	}
	if app.last().Type != channel.TypeThreadReply {
		t.Fatalf("a bot reply must not answer a question, got %q", app.last().Type)
	}
}
