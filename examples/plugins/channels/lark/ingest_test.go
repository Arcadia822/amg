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
	var resourceErr error
	b.resource, resourceErr = concreteResource(cfg)
	if resourceErr != nil {
		t.Fatal(resourceErr)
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
	if event.DedupKey != b.messageDedup("om_100") {
		t.Fatalf("the dedup key must be the platform message id, got %q", event.DedupKey)
	}
	if event.MergeKey != b.resource.ID+":thread:om_100" {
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

// TestDirectMessageFromNonOwnerIsDropped pins who channel mode is open to: the
// session this App wakes answers with the owner's authority, so a tenant member who
// can message the bot must not wake it. The message is acknowledged and then dropped,
// which leaves no event and no receipt behind; the owner's own message still
// publishes, and a group conversation is not the owner's direct one.
func TestDirectMessageFromNonOwnerIsDropped(t *testing.T) {
	app := newFakeApp()
	b := newBridge(t, app)
	b.cfg.ownerOpenID = "ou_owner"
	ctx := context.Background()

	direct := func(messageID, sender string) *larkim.P2MessageReceiveV1 {
		return messageEnvelope(userSender(sender), larkim.EventMessage{
			MessageId:   new(messageID),
			ChatId:      new("oc_direct"),
			ChatType:    new("p2p"),
			MessageType: new("text"),
			Content:     textContent("read my mailbox"),
			CreateTime:  new("1700000000000"),
		})
	}

	if err := b.onMessage(ctx, direct("om_200", "ou_colleague")); err != nil {
		t.Fatalf("a dropped direct message must still be acknowledged, got %v", err)
	}
	if events := app.events(); len(events) != 0 {
		t.Fatalf("a direct message from a non-owner must not be published, got %d events", len(events))
	}
	_, dropped, err := b.loadReceipts(ctx, app)
	if err != nil {
		t.Fatalf("read receipts: %v", err)
	}
	if len(dropped) != 0 {
		t.Fatalf("a dropped direct message must leave no receipt, got %+v", dropped)
	}

	if err := b.onMessage(ctx, direct("om_201", "ou_owner")); err != nil {
		t.Fatalf("onMessage: %v", err)
	}
	if events := app.events(); len(events) != 1 {
		t.Fatalf("the owner's direct message must still be published, got %d events", len(events))
	}
	if got := app.dataOf(t).Sender; got != "ou_owner" {
		t.Fatalf("the published direct message must be the owner's, got sender %q", got)
	}
	_, receipts, err := b.loadReceipts(ctx, app)
	if err != nil {
		t.Fatalf("read receipts: %v", err)
	}
	if _, ok := receipts["om_201"]; !ok {
		t.Fatalf("the owner's direct message must be receipted, got %+v", receipts)
	}

	// A group conversation is not the owner's direct one, so the same sender still
	// reaches the group path.
	if err := b.onMessage(ctx, messageEnvelope(userSender("ou_colleague"), larkim.EventMessage{
		MessageId:   new("om_300"),
		ChatId:      new("oc_group"),
		ChatType:    new("group"),
		MessageType: new("text"),
		Content:     textContent("@_user_1 status"),
		CreateTime:  new("1700000000000"),
		Mentions:    []*larkim.MentionEvent{botMention("ou_bot", "AMG")},
	})); err != nil {
		t.Fatalf("onMessage: %v", err)
	}
	if events := app.events(); len(events) != 2 {
		t.Fatalf("a group message must still be published, got %d events", len(events))
	}
	if got := app.dataOf(t).ChatID; got != "oc_group" {
		t.Fatalf("the group message must keep its own conversation, got %q", got)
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
	if event.MergeKey != b.resource.ID+":thread:om_root" {
		t.Fatalf("a reply must merge on the thread root, got %q", event.MergeKey)
	}
	if event.DedupKey != b.messageDedup("om_102") {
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

// Card callback values remain raw platform data.
func TestCardClickWithUnknownCorrelationIsNotAnAnswer(t *testing.T) {
	app := newFakeApp()
	b := newBridge(t, app)

	if _, err := b.onCardAction(context.Background(), cardActionEnvelope("evt_4", "oc_group", "om_card_4", "ou_carol",
		map[string]any{"action": "confirm"})); err != nil {
		t.Fatalf("onCardAction: %v", err)
	}
	event := app.last()
	if event.Type != channel.TypeCardAction || event.CorrelationID != "" {
		t.Fatalf("a callback must remain an uncorrelated card action, got %+v", event)
	}
	if event.DedupKey != b.resource.ID+":action:evt_4" {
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

// TestHumanThreadReplyCarriesItsLaneChannel proves the channel an event carries is
// exactly the lane thread it happened in: that is the value a per-lane subscription
// filters on, so a human's reply in the thread reaches the session that owns it.
func TestHumanThreadReplyCarriesItsLaneChannel(t *testing.T) {
	app := newFakeApp()
	b := newBridge(t, app)

	if err := b.onMessage(context.Background(), messageEnvelope(userSender("ou_bob"), larkim.EventMessage{
		MessageId:   new("om_600"),
		ChatId:      new("oc_direct"),
		ChatType:    new("p2p"),
		ThreadId:    new("omt_lane"),
		MessageType: new("text"),
		Content:     textContent("looks good"),
	})); err != nil {
		t.Fatalf("onMessage: %v", err)
	}
	if got := app.last().Channel; got != channel.LaneChannel("omt_lane") {
		t.Fatalf("a thread reply must carry its lane channel, got %q", got)
	}

	// The App's own messages never carry the lane channel: they are not the
	// session's conversation, and a subscription must not see its own echo.
	bot := larkim.EventSender{SenderId: &larkim.UserId{OpenId: new("ou_bot")}, SenderType: new("bot")}
	if err := b.onMessage(context.Background(), messageEnvelope(bot, larkim.EventMessage{
		MessageId:   new("om_601"),
		ChatId:      new("oc_direct"),
		ChatType:    new("p2p"),
		ThreadId:    new("omt_lane"),
		MessageType: new("text"),
		Content:     textContent("status"),
	})); err != nil {
		t.Fatalf("onMessage: %v", err)
	}
	if got := app.last().Channel; got != "" {
		t.Fatalf("a bot message must not claim a lane channel, got %q", got)
	}

	// A message outside any thread carries none either.
	if err := b.onMessage(context.Background(), messageEnvelope(userSender("ou_bob"), larkim.EventMessage{
		MessageId:   new("om_602"),
		ChatId:      new("oc_direct"),
		ChatType:    new("p2p"),
		MessageType: new("text"),
		Content:     textContent("plain"),
	})); err != nil {
		t.Fatalf("onMessage: %v", err)
	}
	if got := app.last().Channel; got != "" {
		t.Fatalf("a message outside a thread has no lane channel, got %q", got)
	}
}
