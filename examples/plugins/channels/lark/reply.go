package main

import (
	"context"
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

// handleReply answers the exact direct message the human wrote, using the
// conversation Core resolved from the inbound event. Nothing is sent before
// Core authorizes that event: the tool call's App and concrete resource, the
// bound owner, the caller's real wake receipt and the direct conversation are
// all checked first, and the event is claimed exclusively so a second session
// cannot answer it twice. The send happens before the receipt: a delivery that
// already occurred is reported even when recording the evidence is refused,
// because hiding it would invite a duplicate reply.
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
	responder, ok := scope.(model.BotChannelResponder)
	if !ok {
		return nil, fmt.Errorf("%s: this gateway cannot authorize a bot channel answer before sending: %w", replyToolName, model.ErrForbidden)
	}
	plan, err := responder.PrepareBotChannelReply(ctx, model.BotChannelReplyRequest{InboundEventID: eventID})
	if err != nil {
		return nil, fmt.Errorf("%s: nothing was sent: %w", replyToolName, err)
	}
	if plan.Replay {
		// This event was already answered; report the accepted message instead of
		// sending a second copy, however this session would have worded it.
		return replyReceipt{MessageID: plan.MessageID, ConversationID: plan.ConversationID, Verified: plan.MessageID != ""}, nil
	}
	token, err := b.tokens.get(ctx)
	if err != nil {
		return nil, fmt.Errorf("%s: credential unavailable, nothing was sent: %w", replyToolName, err)
	}
	sendCtx, cancel := context.WithTimeout(ctx, sendBudget)
	defer cancel()
	resp, err := b.api.Im.Message.Create(sendCtx,
		larkim.NewCreateMessageReqBuilder().
			ReceiveIdType(receiveIDTypeChat).
			Body(larkim.NewCreateMessageReqBodyBuilder().
				ReceiveId(plan.ConversationID).
				MsgType(msgTypeText).
				Content(textMessageContent(content)).
				Uuid(plan.IdempotencyKey).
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
	receipt := replyReceipt{MessageID: result.messageID, ConversationID: plan.ConversationID}
	if result.chatID != "" && result.chatID != plan.ConversationID {
		receipt.VerificationProblem = "the platform accepted the message in a different conversation than the inbound event's, so the exchange cannot be recorded as verified"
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
		ConversationID: plan.ConversationID,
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
