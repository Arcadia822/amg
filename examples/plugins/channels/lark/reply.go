package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/arcadia/amg/pkg/model"
	plugin "github.com/arcadia/amg/pkg/plugin"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

// replyToolName is the direct-conversation answer tool. It is deliberately not
// the thread tool: a thread is a temporary working lane, while this tool answers
// the exact conversation the human already wrote in - the fact a bot channel
// verification is judged from.
const replyToolName = "lark_reply"

// replyArgs is the tool input. The event identity is the inbound message the
// answer belongs to; the platform conversation is never taken from the caller.
type replyArgs struct {
	EventID string `json:"event_id"`
	Content string `json:"content"`
}

// replyReceipt tells the caller what the platform accepted and whether Core
// recorded the exchange as verified. A send that succeeded but could not be
// recorded says so instead of pretending the channel is proven.
type replyReceipt struct {
	MessageID           string `json:"message_id"`
	ConversationID      string `json:"conversation_id,omitempty"`
	Verified            bool   `json:"verified"`
	VerificationProblem string `json:"verification_problem,omitempty"`
}

func (b *bridge) replyTool() plugin.Tool {
	return plugin.Tool{
		Name:       replyToolName,
		ResourceID: b.resource.ID,
		Description: "Reply in the direct conversation the inbound Feishu message came from, using this same bot. " +
			"Pass the event_id of the message being answered; the platform conversation and message identity are " +
			"resolved by the App, never by the caller. A successful send is reported with its message id; " +
			"when Core can also match the event's delivery and conversation, the exchange is recorded as verified.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"event_id": map[string]any{
					"type":        "string",
					"description": "被回复的入站事件 ID（来自 amg_app/amg_open 的真实事件）",
				},
				"content": map[string]any{
					"type":        "string",
					"description": "回复正文",
				},
			},
			"required": []string{"event_id", "content"},
		},
		Handler: b.handleReply,
	}
}

// handleReply sends one plain text answer into the owner's direct conversation
// and submits the resulting receipt. The send happens first: a delivery that
// already occurred is reported even when verification is refused, because
// hiding it would invite a duplicate reply.
func (b *bridge) handleReply(ctx context.Context, scope model.ToolCallScope, input json.RawMessage) (any, error) {
	var args replyArgs
	if err := json.Unmarshal(input, &args); err != nil {
		return nil, fmt.Errorf("%s: invalid arguments: %w", replyToolName, err)
	}
	eventID := strings.TrimSpace(args.EventID)
	content := strings.TrimSpace(args.Content)
	if eventID == "" {
		return nil, fmt.Errorf("%s: event_id is required: it names the message this answer belongs to", replyToolName)
	}
	if content == "" {
		return nil, fmt.Errorf("%s: content is required", replyToolName)
	}
	owner := strings.TrimSpace(b.cfg.ownerOpenID)
	if !userIDPattern.MatchString(owner) {
		return nil, fmt.Errorf("%s: lark/owner_open_id is not configured, so there is no direct conversation to answer", replyToolName)
	}
	token, err := b.tokens.get(ctx)
	if err != nil {
		return nil, fmt.Errorf("%s: credential unavailable, nothing was sent: %w", replyToolName, err)
	}
	sendCtx, cancel := context.WithTimeout(ctx, sendBudget)
	defer cancel()
	resp, err := b.api.Im.Message.Create(sendCtx,
		larkim.NewCreateMessageReqBuilder().
			ReceiveIdType(receiveIDTypeOpen).
			Body(larkim.NewCreateMessageReqBodyBuilder().
				ReceiveId(owner).
				MsgType(msgTypeText).
				Content(textMessageContent(content)).
				Uuid(replyKey(eventID, content)).
				Build()).
			Build(),
		tenantTokenOption(token),
	)
	if err != nil {
		return nil, laneSendError("reply in the direct conversation", failedSend(err))
	}
	if resp == nil || resp.ApiResp == nil {
		return nil, laneSendError("reply in the direct conversation", unreadableSend("create"))
	}
	result := classifyAnswer(resp.StatusCode, resp.CodeError.Code, resp.CodeError.Msg,
		messageIDOf(resp.Data), createdChatIDOf(resp.Data))
	if tokenRejectedCodes[result.facts.BusinessCode] {
		b.tokens.invalidate()
	}
	if err := laneSendError("reply in the direct conversation", result); err != nil {
		return nil, err
	}
	if result.messageID == "" {
		return nil, missingReceipt("reply in the direct conversation")
	}
	receipt := replyReceipt{MessageID: result.messageID, ConversationID: result.chatID}
	if result.chatID == "" {
		receipt.VerificationProblem = "the platform accepted the message without returning its conversation, so the exchange cannot be matched to the inbound event"
		return receipt, nil
	}
	replier, ok := scope.(model.BotChannelReplier)
	if !ok {
		receipt.VerificationProblem = "this gateway does not record bot channel replies"
		return receipt, nil
	}
	verification, err := replier.RecordBotChannelReply(ctx, model.BotChannelReply{
		ResourceID:     b.resource.ID,
		InboundEventID: eventID,
		ConversationID: result.chatID,
		MessageID:      result.messageID,
	})
	if err != nil {
		// The message exists on the platform; only the evidence was refused.
		receipt.VerificationProblem = err.Error()
		return receipt, nil
	}
	receipt.Verified = true
	receipt.ConversationID = verification.ConversationID
	return receipt, nil
}

// replyKey is the platform idempotency key of one direct reply. It is derived
// from the answered event and the body, so a retried call reuses the message the
// platform already accepted instead of sending a second answer.
func replyKey(eventID, content string) string {
	sum := sha256.Sum256([]byte(eventID + "\x00" + content))
	return "channel-reply-" + hex.EncodeToString(sum[:])[:32]
}
