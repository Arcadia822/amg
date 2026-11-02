package main

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/arcadia/amg/examples/plugins/channels/internal/channel"
	"github.com/arcadia/amg/examples/plugins/channels/internal/fakelark"
	"github.com/arcadia/amg/pkg/model"

	lark "github.com/larksuite/oapi-sdk-go/v3"
	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
)

// newDeliveringBridge wires the bridge the way run() does, but against the fake
// platform: the real SDK client, the real credential path and the real App document
// store, with only the platform simulated.
func newDeliveringBridge(t *testing.T, platform *fakelark.Server, app *fakeApp) *bridge {
	t.Helper()
	if app == nil {
		app = newFakeApp()
	}
	b := &bridge{
		logger: channel.NewLogger(&testWriter{t: t}),
		cfg:    config{appID: "cli_test", appSecret: "fake-app-secret", domain: platform.URL()},
		app:    mustLoadApp(t),
	}
	b.api = lark.NewClient(b.cfg.appID, b.cfg.appSecret,
		lark.WithOpenBaseUrl(b.cfg.domain),
		lark.WithLogger(b.logger),
		lark.WithLogLevel(larkcore.LogLevelInfo),
		lark.WithReqTimeout(askBudget),
	)
	b.tokens = newTokenSource(&http.Client{Timeout: askBudget}, b.cfg.domain, b.cfg.appID, b.cfg.appSecret)
	b.bindScope(app)
	t.Cleanup(b.unbindScope)
	return b
}

func askRequest(correlation, target string, options ...model.AskOption) model.AskRequest {
	return model.AskRequest{
		CorrelationID: correlation,
		Target:        target,
		Question:      "Ship the release?",
		Options:       options,
	}
}

// TestDeliverQuestionSendsOneCardWithTheCorrelationAsIdempotencyKey proves the happy
// path: one interactive card, the platform idempotency key set to the correlation so
// the platform can dedup a retry, and the receipt carrying the platform message id.
func TestDeliverQuestionSendsOneCardWithTheCorrelationAsIdempotencyKey(t *testing.T) {
	platform := fakelark.New(t)
	app := newFakeApp()
	b := newDeliveringBridge(t, platform, app)

	receipt, err := b.deliverQuestion(context.Background(), app, "sess_asker",
		askRequest("cor_send_1", "chat:oc_group", model.AskOption{ID: "yes", Label: "Yes"}))
	if err != nil {
		t.Fatalf("deliverQuestion: %v", err)
	}
	if receipt.MessageID == "" || receipt.SentAt.IsZero() {
		t.Fatalf("a sent question must return its platform id and send time, got %+v", receipt)
	}

	sends := platform.Sends()
	if len(sends) != 1 {
		t.Fatalf("one question must be one platform send, got %d", len(sends))
	}
	send := sends[0]
	if send.Kind != "create" || send.ReceiveType != receiveIDTypeChat || send.ReceiveID != "oc_group" {
		t.Fatalf("unexpected send target: %+v", send)
	}
	if send.MsgType != msgTypeInteractive {
		t.Fatalf("a question must be an interactive card, got %q", send.MsgType)
	}
	if send.UUID != "cor_send_1" {
		t.Fatalf("the platform idempotency key must be the correlation, got %q", send.UUID)
	}
	if send.Content == "" {
		t.Fatal("the card content must not be empty")
	}

	entry, ok, err := channel.NewPendingBook(app.Store()).Get(context.Background(), "cor_send_1")
	if err != nil || !ok {
		t.Fatalf("read recorded question: %v %v", ok, err)
	}
	if entry.Status != channel.PendingSent || entry.MessageID != receipt.MessageID || entry.SentAt == nil {
		t.Fatalf("the question must be recorded as sent with its platform id, got %+v", entry)
	}
	if entry.ChatID != "oc_group" {
		t.Fatalf("the record must keep the conversation so an answer can be validated, got %q", entry.ChatID)
	}
}

// TestDeliverQuestionToAUserUsesTheOpenID proves a user target is addressed as a
// person, not as a conversation.
func TestDeliverQuestionToAUserUsesTheOpenID(t *testing.T) {
	platform := fakelark.New(t)
	app := newFakeApp()
	b := newDeliveringBridge(t, platform, app)

	if _, err := b.deliverQuestion(context.Background(), app, "sess_asker",
		askRequest("cor_send_2", "user:ou_alice")); err != nil {
		t.Fatalf("deliverQuestion: %v", err)
	}
	sends := platform.Sends()
	if len(sends) != 1 || sends[0].ReceiveType != receiveIDTypeOpen || sends[0].ReceiveID != "ou_alice" {
		t.Fatalf("a user question must be created against the open id, got %+v", sends)
	}
	// A user target names no conversation, so the target itself supplies none; the
	// platform answers with the direct conversation the card landed in, and that is
	// what the record keeps so a later answer can be validated against it.
	entry, ok, err := channel.NewPendingBook(app.Store()).Get(context.Background(), "cor_send_2")
	if err != nil || !ok {
		t.Fatalf("read recorded question: %v %v", ok, err)
	}
	if entry.ChatID != "oc_fake_chat" {
		t.Fatalf("the record must keep the conversation the platform reported, got %q", entry.ChatID)
	}
}

// TestDeliverQuestionToAThreadRepliesInThread proves a thread target replies inside
// that thread instead of creating a new message, which is what makes the answer
// reachable by a thread reply.
func TestDeliverQuestionToAThreadRepliesInThread(t *testing.T) {
	platform := fakelark.New(t)
	app := newFakeApp()
	b := newDeliveringBridge(t, platform, app)

	if _, err := b.deliverQuestion(context.Background(), app, "sess_asker",
		askRequest("cor_send_3", "thread:om_root", model.AskOption{ID: "yes", Label: "Yes"})); err != nil {
		t.Fatalf("deliverQuestion: %v", err)
	}
	sends := platform.Sends()
	if len(sends) != 1 || sends[0].Kind != "reply" || sends[0].MessageID != "om_root" {
		t.Fatalf("a thread question must reply to the thread message, got %+v", sends)
	}
	if !sends[0].InThread {
		t.Fatal("a thread question must set reply_in_thread so its answers stay in the thread")
	}
	if sends[0].UUID != "cor_send_3" {
		t.Fatalf("a reply must also carry the idempotency key, got %q", sends[0].UUID)
	}
}

// TestDeliverQuestionInvalidTargetIsADefiniteRefusal proves an unparseable target
// never reaches the platform and never leaves a record behind.
func TestDeliverQuestionInvalidTargetIsADefiniteRefusal(t *testing.T) {
	platform := fakelark.New(t)
	app := newFakeApp()
	b := newDeliveringBridge(t, platform, app)

	_, err := b.deliverQuestion(context.Background(), app, "sess_asker", askRequest("cor_bad", "channel:oc_1"))
	assertDispatched(t, err, false)
	if len(platform.Sends()) != 0 {
		t.Fatal("a refused target must never reach the platform")
	}
	if _, ok, _ := channel.NewPendingBook(app.Store()).Get(context.Background(), "cor_bad"); ok {
		t.Fatal("a refused target must leave no question record")
	}
}

// TestDeliverQuestionWithoutCredentialIsADefiniteRefusal proves a credential failure
// is a provable non-send: the message endpoint is never called, and the record is
// dropped so a later click cannot validate a card that does not exist.
func TestDeliverQuestionWithoutCredentialIsADefiniteRefusal(t *testing.T) {
	platform := fakelark.New(t)
	platform.SetTokenMode(fakelark.SendBusinessRefusal)
	app := newFakeApp()
	b := newDeliveringBridge(t, platform, app)

	_, err := b.deliverQuestion(context.Background(), app, "sess_asker",
		askRequest("cor_nocred", "chat:oc_group"))
	assertDispatched(t, err, false)
	if len(platform.Sends()) != 0 {
		t.Fatal("without a credential no message request may be written")
	}
	if platform.TokenCalls() == 0 {
		t.Fatal("the credential endpoint must have been attempted")
	}
	if _, ok, _ := channel.NewPendingBook(app.Store()).Get(context.Background(), "cor_nocred"); ok {
		t.Fatal("an unsent question must leave no record: a click could otherwise validate it")
	}
}

// TestDeliverQuestionBusinessRefusalIsADefiniteRefusal proves the platform saying no
// is a refusal Core may clean up after, and that the record is dropped.
func TestDeliverQuestionBusinessRefusalIsADefiniteRefusal(t *testing.T) {
	platform := fakelark.New(t)
	platform.SetSendMode(fakelark.SendBusinessRefusal)
	app := newFakeApp()
	b := newDeliveringBridge(t, platform, app)

	_, err := b.deliverQuestion(context.Background(), app, "sess_asker",
		askRequest("cor_refused", "chat:oc_group"))
	assertDispatched(t, err, false)
	if len(platform.Sends()) != 1 {
		t.Fatalf("the send must have been attempted exactly once, got %d", len(platform.Sends()))
	}
	if _, ok, _ := channel.NewPendingBook(app.Store()).Get(context.Background(), "cor_refused"); ok {
		t.Fatal("a refused question must leave no record")
	}
}

// TestDeliverQuestionServerErrorIsAnUnknownOutcome proves a 5xx is never treated as
// proof of non-delivery: Core must not resend a question the platform may already
// have delivered.
func TestDeliverQuestionServerErrorIsAnUnknownOutcome(t *testing.T) {
	platform := fakelark.New(t)
	platform.SetSendMode(fakelark.SendServerError)
	app := newFakeApp()
	b := newDeliveringBridge(t, platform, app)

	_, err := b.deliverQuestion(context.Background(), app, "sess_asker",
		askRequest("cor_500", "chat:oc_group"))
	assertDispatched(t, err, true)
	if len(platform.Sends()) != 1 {
		t.Fatalf("the send must have been attempted exactly once, got %d", len(platform.Sends()))
	}
	entry, ok, _ := channel.NewPendingBook(app.Store()).Get(context.Background(), "cor_500")
	if !ok || entry.Settled() {
		t.Fatalf("an unknown outcome must keep the record actionable, got %+v", entry)
	}
}

// TestDeliverQuestionBrokenConnectionIsAnUnknownOutcome proves a connection dropped
// after the request was written is unknown, not a refusal: the platform read the
// request and only the answer was lost.
func TestDeliverQuestionBrokenConnectionIsAnUnknownOutcome(t *testing.T) {
	platform := fakelark.New(t)
	platform.SetSendMode(fakelark.SendDropAfterRead)
	app := newFakeApp()
	b := newDeliveringBridge(t, platform, app)

	_, err := b.deliverQuestion(context.Background(), app, "sess_asker",
		askRequest("cor_drop", "chat:oc_group"))
	assertDispatched(t, err, true)
	if len(platform.Sends()) != 1 {
		t.Fatalf("the platform must have read exactly one request, got %d", len(platform.Sends()))
	}
}

// TestDeliverQuestionWithoutMessageIDIsAnUnknownOutcome proves a successful send that
// returned no identifier is never resent: the question may exist.
func TestDeliverQuestionWithoutMessageIDIsAnUnknownOutcome(t *testing.T) {
	platform := fakelark.New(t)
	platform.SetSendMode(fakelark.SendNoMessageID)
	app := newFakeApp()
	b := newDeliveringBridge(t, platform, app)

	_, err := b.deliverQuestion(context.Background(), app, "sess_asker",
		askRequest("cor_noid", "chat:oc_group"))
	assertDispatched(t, err, true)
	var askErr *model.AskError
	if !errors.As(err, &askErr) || askErr.Code != "invalid_receipt" {
		t.Fatalf("expected an invalid receipt refusal, got %v", err)
	}
}

// TestDeliverQuestionUnrecordableIsRefusedBeforeSending proves a question this App
// cannot durably record is never sent: without the record a click could not be
// validated, so the question would be unanswerable.
func TestDeliverQuestionUnrecordableIsRefusedBeforeSending(t *testing.T) {
	platform := fakelark.New(t)
	app := newFakeApp()
	b := newDeliveringBridge(t, platform, app)
	app.store.failRead = errors.New("document store unavailable")

	_, err := b.deliverQuestion(context.Background(), app, "sess_asker",
		askRequest("cor_unrecordable", "chat:oc_group"))
	assertDispatched(t, err, false)
	if len(platform.Sends()) != 0 {
		t.Fatal("a question that could not be recorded must not be sent")
	}
}

// TestDeliverQuestionReturnsTheReceiptWhenTheRecordCannotBeUpdated proves the receipt
// wins over the App's own bookkeeping: the question already exists on the platform, so
// Core must learn its id. Only the thread-reply form of the answer is lost, which is a
// warning, not a reason to report an unknown outcome.
func TestDeliverQuestionReturnsTheReceiptWhenTheRecordCannotBeUpdated(t *testing.T) {
	platform := fakelark.New(t)
	app := newFakeApp()
	b := newDeliveringBridge(t, platform, app)
	// The pre-send record commits once; the post-send backfill is then refused.
	app.store.failCommitAfter = 1

	receipt, err := b.deliverQuestion(context.Background(), app, "sess_asker",
		askRequest("cor_late_record", "chat:oc_group", model.AskOption{ID: "yes", Label: "Yes"}))
	if err != nil {
		t.Fatalf("a send that happened must return its receipt, got %v", err)
	}
	if receipt.MessageID == "" {
		t.Fatalf("the receipt must carry the platform id, got %+v", receipt)
	}
	if len(platform.Sends()) != 1 {
		t.Fatalf("the question must have been sent exactly once, got %d", len(platform.Sends()))
	}
}

// TestDeliverQuestionRejectsBadOptionsBeforeSending proves an unanswerable option set
// is refused without touching the network.
func TestDeliverQuestionRejectsBadOptionsBeforeSending(t *testing.T) {
	platform := fakelark.New(t)
	app := newFakeApp()
	b := newDeliveringBridge(t, platform, app)

	_, err := b.deliverQuestion(context.Background(), app, "sess_asker",
		askRequest("cor_dup", "chat:oc_group",
			model.AskOption{ID: "yes", Label: "Yes"},
			model.AskOption{ID: "yes", Label: "Yes again"}))
	assertDispatched(t, err, false)
	if len(platform.Sends()) != 0 || platform.TokenCalls() != 0 {
		t.Fatal("an unanswerable question must be refused before any network call")
	}
}

// TestTenantTokenIsCachedAndInvalidated proves the credential is fetched once and
// reused, so a question does not pay a second round trip, and that a rejected token
// is dropped for the next attempt.
func TestTenantTokenIsCachedAndInvalidated(t *testing.T) {
	platform := fakelark.New(t)
	app := newFakeApp()
	b := newDeliveringBridge(t, platform, app)

	first, err := b.tokens.get(context.Background())
	if err != nil {
		t.Fatalf("fetch token: %v", err)
	}
	if platform.TokenCalls() != 1 {
		t.Fatalf("expected exactly one credential call, got %d", platform.TokenCalls())
	}
	second, err := b.tokens.get(context.Background())
	if err != nil {
		t.Fatalf("cached token: %v", err)
	}
	if first != second || platform.TokenCalls() != 1 {
		t.Fatalf("a cached token must be reused (calls=%d)", platform.TokenCalls())
	}

	b.tokens.invalidate()
	if _, err := b.tokens.get(context.Background()); err != nil {
		t.Fatalf("fetch token after invalidate: %v", err)
	}
	if platform.TokenCalls() != 2 {
		t.Fatalf("an invalidated token must be fetched again, calls=%d", platform.TokenCalls())
	}
}

// TestTenantTokenRefusalIsNotASend proves a rejected credential cannot be mistaken
// for a delivered question.
func TestTenantTokenRefusalIsNotASend(t *testing.T) {
	platform := fakelark.New(t)
	platform.SetTokenMode(fakelark.SendBusinessRefusal)
	b := newDeliveringBridge(t, platform, newFakeApp())

	_, err := b.tokens.get(context.Background())
	if err == nil {
		t.Fatal("a refused credential must be an error")
	}
	if len(platform.Sends()) != 0 {
		t.Fatal("a credential failure must not produce a message request")
	}
}

// assertDispatched asserts the Dispatched classification of an ask failure, which is
// the one fact Core branches on: false may be cleaned up, true must never be resent.
func assertDispatched(t *testing.T, err error, want bool) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected a failure with dispatched=%v, got success", want)
	}
	var askErr *model.AskError
	if !errors.As(err, &askErr) {
		t.Fatalf("expected a structured AskError, got %T: %v", err, err)
	}
	if askErr.Dispatched != want {
		t.Fatalf("expected dispatched=%v, got %+v", want, askErr)
	}
	if askErr.Code == "" {
		t.Fatalf("a refusal must name its reason, got %+v", askErr)
	}
}
