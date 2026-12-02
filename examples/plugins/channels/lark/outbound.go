package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/arcadia/amg/pkg/model"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

const (
	sendModeProactive = "send"
	sendModeReply     = "reply"
	sendModeUpdate    = "update"

	renderModeCard = "card"
	renderModeText = "text"

	replySpecPrefix = "amg.lark.reply.v1:"
)

type replyPayloadSpec struct {
	MsgType       string `json:"msg_type"`
	Content       string `json:"content"`
	ReplyInThread bool   `json:"reply_in_thread,omitempty"`
	RenderMode    string `json:"render_mode,omitempty"`
}

func encodeReplyPayloadSpec(spec replyPayloadSpec) (string, error) {
	raw, err := json.Marshal(spec)
	if err != nil {
		return "", fmt.Errorf("encode reply specification: %w", err)
	}
	return replySpecPrefix + string(raw), nil
}

func decodeReplyPayloadSpec(raw string) (replyPayloadSpec, bool, error) {
	if !strings.HasPrefix(raw, replySpecPrefix) {
		return replyPayloadSpec{}, false, nil
	}
	var spec replyPayloadSpec
	if err := json.Unmarshal([]byte(strings.TrimPrefix(raw, replySpecPrefix)), &spec); err != nil {
		return replyPayloadSpec{}, true, fmt.Errorf("corrupt persisted reply specification: %w", err)
	}
	return spec, true, nil
}

// outboundReceipt is the platform delivery receipt returned by amg_send for the
// lark plugin across both proactive outbound and reply modes.
type outboundReceipt struct {
	Delivered           bool   `json:"delivered"`
	AppID               string `json:"app_id"`
	ResourceID          string `json:"resource_id"`
	Mode                string `json:"mode"`
	RenderMode          string `json:"render_mode"`
	MessageID           string `json:"message_id"`
	ConversationID      string `json:"conversation_id,omitempty"`
	ThreadID            string `json:"thread_id,omitempty"`
	ReplyToEventID      string `json:"reply_to_event_id,omitempty"`
	Replay              bool   `json:"replay,omitempty"`
	Verified            bool   `json:"verified"`
	VerificationProblem string `json:"verification_problem,omitempty"`
}

func (b *bridge) handleSend(ctx context.Context, scope model.ToolCallScope, req model.AppSendRequest) (any, error) {
	if strings.TrimSpace(req.AppID) != b.app.ID {
		return nil, fmt.Errorf("%w: app %q cannot send for %q", model.ErrForbidden, b.app.ID, req.AppID)
	}
	resourceID := strings.TrimSpace(req.ResourceID)
	if resourceID != b.resource.ID {
		return nil, fmt.Errorf("%w: amg_send targets resource %q, which is not the owner direct-channel resource %q", model.ErrForbidden, resourceID, b.resource.ID)
	}
	if isGrp, err := b.isCustomerGroupOwner(ctx, scope.Store(), scope.Caller().OwnerID); err == nil && isGrp {
		return nil, fmt.Errorf("%w: amg_send is unavailable to customer-group actors", model.ErrForbidden)
	}

	mode := strings.TrimSpace(req.Request.Mode)
	messageID := strings.TrimSpace(req.Request.MessageID)
	replyEventID := strings.TrimSpace(req.Request.ReplyToEventID)
	switch mode {
	case "":
		switch {
		case replyEventID != "" && messageID != "":
			return nil, fmt.Errorf("amg_send: reply_to_event_id and message_id cannot be combined")
		case replyEventID != "":
			mode = sendModeReply
		case messageID != "":
			mode = sendModeUpdate
		default:
			mode = sendModeProactive
		}
	case sendModeProactive:
		if replyEventID != "" {
			return nil, fmt.Errorf("amg_send: reply_to_event_id cannot be set when mode is %q", sendModeProactive)
		}
		if messageID != "" {
			return nil, fmt.Errorf("amg_send: message_id cannot be set when mode is %q", sendModeProactive)
		}
	case sendModeReply:
		if replyEventID == "" {
			return nil, fmt.Errorf("amg_send: reply_to_event_id is required when mode is %q", sendModeReply)
		}
		if messageID != "" {
			return nil, fmt.Errorf("amg_send: message_id cannot be set when mode is %q", sendModeReply)
		}
	case sendModeUpdate:
		if messageID == "" {
			return nil, fmt.Errorf("amg_send: message_id is required when mode is %q", sendModeUpdate)
		}
		if replyEventID != "" {
			return nil, fmt.Errorf("amg_send: reply_to_event_id cannot be set when mode is %q", sendModeUpdate)
		}
	default:
		return nil, fmt.Errorf("amg_send: unsupported mode %q, must be %q, %q, or %q", mode, sendModeProactive, sendModeReply, sendModeUpdate)
	}

	if mode == sendModeUpdate && !messageIDPattern.MatchString(messageID) {
		return nil, fmt.Errorf("amg_send: invalid message_id %q", messageID)
	}
	if req.Request.ReplyInThread && mode != sendModeReply {
		return nil, fmt.Errorf("amg_send: reply_in_thread is only supported when mode is %q", sendModeReply)
	}
	if mode == sendModeUpdate && strings.TrimSpace(req.Request.RenderMode) == renderModeText {
		return nil, fmt.Errorf("amg_send: render_mode %q is not supported when mode is %q", renderModeText, sendModeUpdate)
	}

	spec, plainText, err := buildOutboundPayload(req.Request)
	if err != nil {
		return nil, fmt.Errorf("amg_send: %w", err)
	}

	if mode == sendModeUpdate {
		return b.updateMessageCard(ctx, messageID, spec.Content)
	}

	if mode == sendModeReply {
		if !b.modeDeclared(model.BotChannelModeCore) {
			return nil, fmt.Errorf("%w: lark plugin does not declare bot_channel mode %q", model.ErrForbidden, model.BotChannelModeCore)
		}
		claimContent := plainText
		if spec.MsgType != msgTypeText || spec.ReplyInThread {
			claimContent, err = encodeReplyPayloadSpec(spec)
			if err != nil {
				return nil, fmt.Errorf("amg_send: %w", err)
			}
		}
		outcome, err := b.executeBotChannelReply(ctx, scope, "amg_send", replyEventID, claimContent, spec, plainText)
		if err != nil {
			return nil, err
		}
		return outboundReceipt{
			Delivered:           true,
			AppID:               b.app.ID,
			ResourceID:          b.resource.ID,
			Mode:                sendModeReply,
			RenderMode:          outcome.RenderMode,
			MessageID:           outcome.MessageID,
			ConversationID:      outcome.ConversationID,
			ThreadID:            outcome.ThreadID,
			ReplyToEventID:      replyEventID,
			Replay:              outcome.Replay,
			Verified:            outcome.Verified,
			VerificationProblem: outcome.VerificationProblem,
		}, nil
	}

	owner := strings.TrimSpace(b.cfg.ownerOpenID)
	if !userIDPattern.MatchString(owner) {
		return nil, fmt.Errorf("amg_send: lark/owner_open_id (%s) is not configured, so there is no owner direct conversation to send to", ownerOpenIDEnv)
	}

	return b.sendProactiveDirectMessage(ctx, scope, owner, spec)
}

func buildOutboundPayload(req model.SendRequest) (replyPayloadSpec, string, error) {
	renderMode := strings.TrimSpace(req.RenderMode)
	rawCard := strings.TrimSpace(string(req.Card))
	if rawCard == "null" {
		rawCard = ""
	}
	rawCardSpec := strings.TrimSpace(string(req.CardSpec))
	if rawCardSpec == "null" {
		rawCardSpec = ""
	}
	if rawCard != "" && rawCardSpec != "" {
		return replyPayloadSpec{}, "", fmt.Errorf("card_spec cannot be combined with card")
	}

	switch renderMode {
	case "", renderModeCard:
		if rawCardSpec != "" {
			cardJSON, err := compileCardSpecJSON(rawCardSpec, time.Now())
			if err != nil {
				return replyPayloadSpec{}, "", err
			}
			return replyPayloadSpec{
				MsgType:       msgTypeInteractive,
				Content:       cardJSON,
				ReplyInThread: req.ReplyInThread,
				RenderMode:    renderModeCard,
			}, "", nil
		}
		if rawCard != "" {
			normalized, err := normalizeSchema2Card(rawCard)
			if err != nil {
				return replyPayloadSpec{}, "", err
			}
			return replyPayloadSpec{
				MsgType:       msgTypeInteractive,
				Content:       normalized,
				ReplyInThread: req.ReplyInThread,
				RenderMode:    renderModeCard,
			}, "", nil
		}
		return replyPayloadSpec{}, "", fmt.Errorf("%s",
			`Feishu card sends require "card_spec" (recommended) or a Schema 2.0 "card" object; flat markdown fallback is disabled. `+
				`Example: card_spec={"title":"进展汇报","epics":[{"title":"模块A","progress":85,"summary":"验收通过"}],"tasks":[{"issue":"FAC-1","title":"任务","state":"running","progress":"85%"}]}. `+
				`For a brief one-line plain-text ack (send/reply only), set render_mode:"text"`,
		)

	case renderModeText:
		if rawCardSpec != "" {
			return replyPayloadSpec{}, "", fmt.Errorf("card_spec cannot be combined with render_mode %q", renderModeText)
		}
		if rawCard != "" {
			return replyPayloadSpec{}, "", fmt.Errorf("card cannot be combined with render_mode %q", renderModeText)
		}
		if strings.TrimSpace(req.Content) == "" {
			return replyPayloadSpec{}, "", fmt.Errorf("content is required")
		}
		text := req.Content
		if trimmedTitle := strings.TrimSpace(req.Title); trimmedTitle != "" {
			text = trimmedTitle + "\n\n" + req.Content
		}
		return replyPayloadSpec{
			MsgType:       msgTypeText,
			Content:       textMessageContent(text),
			ReplyInThread: req.ReplyInThread,
			RenderMode:    renderModeText,
		}, text, nil

	default:
		return replyPayloadSpec{}, "", fmt.Errorf("unsupported render_mode %q, must be %q or %q", renderMode, renderModeCard, renderModeText)
	}
}

func (b *bridge) sendProactiveDirectMessage(ctx context.Context, scope model.ToolCallScope, ownerOpenID string, spec replyPayloadSpec) (outboundReceipt, error) {
	uuid, err := proactiveSendUUID(b.resource.ID, scope.Caller())
	if err != nil {
		return outboundReceipt{}, fmt.Errorf("amg_send: %w", err)
	}
	token, err := b.tokens.get(ctx)
	if err != nil {
		return outboundReceipt{}, fmt.Errorf("amg_send: credential unavailable, nothing was sent: %w", err)
	}

	sendCtx, cancel := context.WithTimeout(ctx, sendBudget)
	defer cancel()
	resp, err := b.api.Im.Message.Create(sendCtx,
		larkim.NewCreateMessageReqBuilder().
			ReceiveIdType(receiveIDTypeOpen).
			Body(larkim.NewCreateMessageReqBodyBuilder().
				ReceiveId(ownerOpenID).
				MsgType(spec.MsgType).
				Content(spec.Content).
				Uuid(uuid).
				Build()).
			Build(),
		tenantTokenOption(token),
	)
	if err != nil {
		return outboundReceipt{}, laneSendError("send direct message", failedSend(err))
	}
	if resp == nil || resp.ApiResp == nil {
		return outboundReceipt{}, laneSendError("send direct message", unreadableSend("create"))
	}
	result := classifyAnswer(resp.StatusCode, resp.CodeError.Code, resp.CodeError.Msg,
		messageIDOf(resp.Data), createdChatIDOf(resp.Data))
	if tokenRejectedCodes[result.facts.BusinessCode] {
		b.tokens.invalidate()
	}
	if err := laneSendError("send direct message", result); err != nil {
		return outboundReceipt{}, err
	}
	if result.messageID == "" {
		return outboundReceipt{}, missingReceipt("send direct message")
	}
	return outboundReceipt{
		Delivered:      true,
		AppID:          b.app.ID,
		ResourceID:     b.resource.ID,
		Mode:           sendModeProactive,
		RenderMode:     spec.RenderMode,
		MessageID:      result.messageID,
		ConversationID: result.chatID,
		Verified:       false,
	}, nil
}

func (b *bridge) updateMessageCard(ctx context.Context, messageID, cardContent string) (outboundReceipt, error) {
	token, err := b.tokens.get(ctx)
	if err != nil {
		return outboundReceipt{}, fmt.Errorf("amg_send: credential unavailable, nothing was updated: %w", err)
	}
	if err := b.patchMessageCard(ctx, token, messageID, cardContent); err != nil {
		return outboundReceipt{}, fmt.Errorf("amg_send: update card %q: %w", messageID, err)
	}
	return outboundReceipt{
		Delivered:  true,
		AppID:      b.app.ID,
		ResourceID: b.resource.ID,
		Mode:       sendModeUpdate,
		RenderMode: renderModeCard,
		MessageID:  messageID,
		Verified:   false,
	}, nil
}

func proactiveSendUUID(resourceID string, caller model.CallerRef) (string, error) {
	if opID := strings.TrimSpace(caller.OperationID); opID != "" {
		sum := sha256.Sum256([]byte(resourceID + "\x00" + strings.TrimSpace(caller.SessionID) + "\x00" + opID))
		// Feishu bounds uuid to 50 chars: "send-" (5) + 44 hex chars = 49 chars.
		return "send-" + hex.EncodeToString(sum[:])[:44], nil
	}
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("mint outbound uuid: %w", err)
	}
	return "send-" + hex.EncodeToString(raw[:]), nil
}
