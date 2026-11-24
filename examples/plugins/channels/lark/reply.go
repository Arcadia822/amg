package main

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/arcadia/amg/examples/plugins/channels/internal/channel"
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
// cannot answer it twice. The claim also persists the exact outbound text, so
// every retry - after a restart or from a replacement session - sends the same
// request with the same idempotency key.
//
// A platform refusal (4xx or a business code) proves nothing was created, so the
// claim is released as unsent and a later attempt starts clean. A transport
// failure, an unreadable answer or a 5xx does not: the message may already
// exist, so the claim is left in flight and Core turns it ambiguous after the
// attempt lease instead of allowing a blind resend. The send still happens
// before the receipt: a delivery that already occurred is reported even when
// recording the evidence is refused, because hiding it would invite a duplicate
// reply.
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
	outcome, err := b.executeBotChannelReply(ctx, scope, replyToolName, eventID, content, replyPayloadSpec{
		MsgType:    msgTypeText,
		Content:    textMessageContent(content),
		RenderMode: "text",
	}, content)
	if err != nil {
		return nil, err
	}
	return replyReceipt{
		MessageID:           outcome.MessageID,
		ConversationID:      outcome.ConversationID,
		Verified:            outcome.Verified,
		VerificationProblem: outcome.VerificationProblem,
	}, nil
}

type botChannelReplyOutcome struct {
	MessageID           string
	ConversationID      string
	ThreadID            string
	RenderMode          string
	Replay              bool
	Verified            bool
	VerificationProblem string
}

func (b *bridge) executeBotChannelReply(
	ctx context.Context,
	scope model.ToolCallScope,
	callerName string,
	eventID string,
	claimContent string,
	defaultSpec replyPayloadSpec,
	rawPlainTextFallback string,
) (botChannelReplyOutcome, error) {
	owner := strings.TrimSpace(b.cfg.ownerOpenID)
	if !userIDPattern.MatchString(owner) {
		return botChannelReplyOutcome{}, fmt.Errorf("%s: lark/owner_open_id is not configured, so there is no direct conversation to answer", callerName)
	}
	responder, ok := scope.(model.BotChannelResponder)
	if !ok {
		return botChannelReplyOutcome{}, fmt.Errorf("%s: this gateway cannot authorize a bot channel answer before sending: %w", callerName, model.ErrForbidden)
	}
	plan, err := responder.PrepareBotChannelReply(ctx, model.BotChannelReplyRequest{InboundEventID: eventID, Content: claimContent})
	if err != nil {
		return botChannelReplyOutcome{}, fmt.Errorf("%s: nothing was sent: %w", callerName, err)
	}
	if plan.Replay {
		// This event was already answered; report the accepted message instead of
		// sending a second copy, however this session would have worded it.
		return botChannelReplyOutcome{
			MessageID:      plan.MessageID,
			ConversationID: plan.ConversationID,
			RenderMode:     defaultSpec.RenderMode,
			Replay:         true,
			Verified:       plan.MessageID != "",
		}, nil
	}

	// The persisted request wins: a retry or a takeover must resend the answer
	// Core already claimed, not text supplied for this attempt.
	spec := defaultSpec
	if plan.Content != "" {
		if decoded, isSpec, decErr := decodeReplyPayloadSpec(plan.Content); decErr != nil {
			abandonReply(ctx, scope, eventID, "invalid persisted reply specification")
			return botChannelReplyOutcome{}, fmt.Errorf("%s: %w", callerName, decErr)
		} else if isSpec {
			spec = decoded
		} else {
			spec = replyPayloadSpec{
				MsgType:    msgTypeText,
				Content:    textMessageContent(plan.Content),
				RenderMode: "text",
			}
		}
	} else if spec.Content == "" && rawPlainTextFallback != "" {
		spec.Content = textMessageContent(rawPlainTextFallback)
	}

	if spec.ReplyInThread && strings.TrimSpace(plan.InboundMessageID) == "" {
		abandonReply(ctx, scope, eventID, "inbound event has no message_id for reply_in_thread")
		return botChannelReplyOutcome{}, fmt.Errorf("%s: inbound event %s carries no platform message_id for reply_in_thread", callerName, eventID)
	}

	token, err := b.tokens.get(ctx)
	if err != nil {
		// A missing credential is a definite non-send: the claim can be released.
		abandonReply(ctx, scope, eventID, "credential unavailable")
		return botChannelReplyOutcome{}, fmt.Errorf("%s: credential unavailable, nothing was sent: %w", callerName, err)
	}

	sendCtx, cancel := context.WithTimeout(ctx, sendBudget)
	defer cancel()

	var result sendResult
	var threadID string
	if spec.ReplyInThread {
		resp, sendErr := b.api.Im.Message.Reply(sendCtx,
			larkim.NewReplyMessageReqBuilder().
				MessageId(plan.InboundMessageID).
				Body(larkim.NewReplyMessageReqBodyBuilder().
					MsgType(spec.MsgType).
					Content(spec.Content).
					ReplyInThread(true).
					Uuid(plan.IdempotencyKey).
					Build()).
				Build(),
			tenantTokenOption(token),
		)
		if sendErr != nil {
			result = failedSend(sendErr)
			releaseRefused(ctx, scope, eventID, result)
			return botChannelReplyOutcome{}, laneSendError("reply in the direct conversation thread", result)
		}
		if resp == nil || resp.ApiResp == nil {
			// No readable answer: the message may exist. Never release this claim.
			return botChannelReplyOutcome{}, laneSendError("reply in the direct conversation thread", unreadableSend("reply"))
		}
		result = classifyAnswer(resp.StatusCode, resp.CodeError.Code, resp.CodeError.Msg,
			replyMessageIDOf(resp.Data), replyChatIDOf(resp.Data))
		threadID = replyThreadIDOf(resp.Data)
	} else {
		resp, sendErr := b.api.Im.Message.Create(sendCtx,
			larkim.NewCreateMessageReqBuilder().
				ReceiveIdType(receiveIDTypeChat).
				Body(larkim.NewCreateMessageReqBodyBuilder().
					ReceiveId(plan.ConversationID).
					MsgType(spec.MsgType).
					Content(spec.Content).
					Uuid(plan.IdempotencyKey).
					Build()).
				Build(),
			tenantTokenOption(token),
		)
		if sendErr != nil {
			result = failedSend(sendErr)
			releaseRefused(ctx, scope, eventID, result)
			return botChannelReplyOutcome{}, laneSendError("reply in the direct conversation", result)
		}
		if resp == nil || resp.ApiResp == nil {
			// No readable answer: the message may exist. Never release this claim.
			return botChannelReplyOutcome{}, laneSendError("reply in the direct conversation", unreadableSend("create"))
		}
		result = classifyAnswer(resp.StatusCode, resp.CodeError.Code, resp.CodeError.Msg,
			messageIDOf(resp.Data), createdChatIDOf(resp.Data))
	}

	if tokenRejectedCodes[result.facts.BusinessCode] {
		b.tokens.invalidate()
	}
	if err := laneSendError("reply in the direct conversation", result); err != nil {
		releaseRefused(ctx, scope, eventID, result)
		return botChannelReplyOutcome{}, err
	}
	if result.messageID == "" {
		return botChannelReplyOutcome{}, missingReceipt("reply in the direct conversation")
	}

	outcome := botChannelReplyOutcome{
		MessageID:      result.messageID,
		ConversationID: plan.ConversationID,
		ThreadID:       threadID,
		RenderMode:     spec.RenderMode,
	}
	if result.chatID != "" && result.chatID != plan.ConversationID {
		outcome.VerificationProblem = "the platform accepted the message in a different conversation than the inbound event's, so the exchange cannot be recorded as verified"
		return outcome, nil
	}
	replier, ok := scope.(model.BotChannelReplier)
	if !ok {
		outcome.VerificationProblem = "this gateway does not record bot channel replies"
		return outcome, nil
	}
	verification, err := replier.RecordBotChannelReply(ctx, model.BotChannelReply{
		ResourceID:     b.resource.ID,
		InboundEventID: eventID,
		ConversationID: plan.ConversationID,
		MessageID:      result.messageID,
	})
	if err != nil {
		// The message exists on the platform; only the evidence was refused.
		outcome.VerificationProblem = err.Error()
		return outcome, nil
	}
	outcome.Verified = true
	outcome.ConversationID = verification.ConversationID
	return outcome, nil
}

// releaseRefused releases a claim only when the platform's own answer proves
// nothing was created. An unknown outcome keeps the claim in flight so Core can
// reconcile it instead of permitting a duplicate send.
func releaseRefused(ctx context.Context, scope model.ToolCallScope, eventID string, result sendResult) {
	if channel.Judge(result.facts) != channel.OutcomeRefused {
		return
	}
	abandonReply(ctx, scope, eventID, result.detail)
}

// abandonReply reports a definite non-send to Core. A gateway that cannot
// release claims simply leaves the attempt in flight; it never guesses.
func abandonReply(ctx context.Context, scope model.ToolCallScope, eventID, reason string) {
	abandoner, ok := scope.(model.BotChannelReplyAbandoner)
	if !ok {
		return
	}
	_ = abandoner.AbandonBotChannelReply(ctx, model.BotChannelAbandonment{InboundEventID: eventID, Reason: reason})
}
