package main

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/arcadia/amg/examples/plugins/channels/internal/fakelark"
	"github.com/arcadia/amg/pkg/model"
)

const fakeDirectChatID = "oc_fake_chat"

// replyRecorder is the fake tool scope's bot-channel surface. It records every
// receipt so a test can assert exactly what the App asked Core to verify, and
// can refuse the submission to drive the "sent but not evidenced" path.
type replyRecorder struct {
	replies []model.BotChannelReply
	err     error
}

func (r *replyRecorder) record(receipt model.BotChannelReply) (model.BotChannelVerification, error) {
	r.replies = append(r.replies, receipt)
	if r.err != nil {
		return model.BotChannelVerification{}, r.err
	}
	return model.BotChannelVerification{
		AppID:          "lark",
		ResourceID:     receipt.ResourceID,
		OwnerID:        "ou_owner",
		SessionID:      "sess_worker",
		InboundEventID: receipt.InboundEventID,
		ConversationID: receipt.ConversationID,
		MessageID:      receipt.MessageID,
	}, nil
}

func callReplyTool(t *testing.T, b *bridge, scope model.ToolCallScope, args replyArgs) (replyReceipt, error) {
	t.Helper()
	raw, err := json.Marshal(args)
	if err != nil {
		t.Fatalf("marshal reply args: %v", err)
	}
	result, err := b.replyTool().Handler(context.Background(), scope, raw)
	if err != nil {
		return replyReceipt{}, err
	}
	receipt, ok := result.(replyReceipt)
	if !ok {
		t.Fatalf("the reply tool must report a receipt, got %T", result)
	}
	return receipt, nil
}

// TestReplyToolAnswersTheDirectConversationAndRecordsIt proves the two facts a
// bot channel needs: the platform accepted a plain message in the owner's direct
// conversation with this bot, and Core was handed a receipt naming that exact
// conversation and the inbound event.
func TestReplyToolAnswersTheDirectConversationAndRecordsIt(t *testing.T) {
	platform := fakelark.New(t)
	app := newFakeApp()
	b := newThreadBridge(t, platform, app)
	scope := newFakeToolCall(app, "sess_worker")
	recorder := &replyRecorder{}
	scope.recorder = recorder

	receipt, err := callReplyTool(t, b, scope, replyArgs{EventID: "evt_inbound_1", Content: "收到，正在处理"})
	if err != nil {
		t.Fatalf("reply: %v", err)
	}
	sends := platform.Sends()
	if len(sends) != 1 {
		t.Fatalf("one reply is one platform send, got %d: %+v", len(sends), sends)
	}
	send := sends[0]
	if send.Kind != "create" || send.ReceiveType != receiveIDTypeOpen || send.ReceiveID != "ou_owner" {
		t.Fatalf("the answer must go to the owner's direct conversation with this bot, got %+v", send)
	}
	if send.MsgType != msgTypeText || send.InThread {
		t.Fatalf("the answer must be a plain message, not a thread, got %+v", send)
	}
	if send.UUID == "" {
		t.Fatal("a retried reply needs a stable platform idempotency key")
	}
	if !receipt.Verified || receipt.MessageID == "" || receipt.ConversationID != fakeDirectChatID {
		t.Fatalf("a recorded exchange must report its message and conversation, got %+v", receipt)
	}
	if len(recorder.replies) != 1 {
		t.Fatalf("exactly one receipt must be submitted, got %+v", recorder.replies)
	}
	got := recorder.replies[0]
	if got.ResourceID != b.resource.ID || got.InboundEventID != "evt_inbound_1" || got.ConversationID != fakeDirectChatID || got.MessageID != receipt.MessageID {
		t.Fatalf("the receipt must name the resource, event, conversation and message, got %+v", got)
	}
}

// TestReplyToolReportsASentMessageWithoutEvidence keeps the two outcomes
// separate: the human really received the message even when Core refuses the
// verification, so the receipt says so instead of failing the call and inviting
// a duplicate answer.
func TestReplyToolReportsASentMessageWithoutEvidence(t *testing.T) {
	platform := fakelark.New(t)
	app := newFakeApp()
	b := newThreadBridge(t, platform, app)
	scope := newFakeToolCall(app, "sess_worker")
	scope.recorder = &replyRecorder{err: errors.New("event was never delivered to this session")}

	receipt, err := callReplyTool(t, b, scope, replyArgs{EventID: "evt_inbound_2", Content: "在的"})
	if err != nil {
		t.Fatalf("a delivered message must not be reported as a failure: %v", err)
	}
	if receipt.MessageID == "" {
		t.Fatal("the platform message id must still be returned")
	}
	if receipt.Verified || receipt.VerificationProblem == "" {
		t.Fatalf("a refused verification must be reported as unverified with its reason, got %+v", receipt)
	}
	if len(platform.Sends()) != 1 {
		t.Fatalf("the message was sent exactly once, got %+v", platform.Sends())
	}
}

func TestReplyToolRefusesWithoutAConfiguredHuman(t *testing.T) {
	platform := fakelark.New(t)
	app := newFakeApp()
	b := newDeliveringBridge(t, platform, app)
	scope := newFakeToolCall(app, "sess_worker")
	if _, err := callReplyTool(t, b, scope, replyArgs{EventID: "evt_inbound_3", Content: "hi"}); err == nil {
		t.Fatal("without owner_open_id there is no direct conversation to answer")
	}
	if sends := platform.Sends(); len(sends) != 0 {
		t.Fatalf("a refused call must not touch the platform, got %+v", sends)
	}
}

// RecordBotChannelReply is the fake tool scope's bot-channel surface.
func (c *fakeToolCall) RecordBotChannelReply(_ context.Context, receipt model.BotChannelReply) (model.BotChannelVerification, error) {
	if c.recorder == nil {
		return model.BotChannelVerification{}, errors.New("this gateway does not record bot channel replies")
	}
	return c.recorder.record(receipt)
}
