package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/arcadia/amg/examples/plugins/channels/internal/channel"
	"github.com/arcadia/amg/pkg/model"

	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

const (
	receiveIDTypeChat  = "chat_id"
	receiveIDTypeOpen  = "open_id"
	msgTypeInteractive = "interactive"
)

// tokenRejectedCodes are the platform's "your credential is no longer usable"
// business codes. Seeing one means the cached token is dead, so the next attempt
// has to fetch a fresh one instead of failing the same way again.
var tokenRejectedCodes = map[int]bool{
	99991661: true, // app_access_token invalid
	99991663: true, // tenant_access_token invalid
	99991664: true, // tenant key missing
	99991668: true, // token expired
}

// sendResult is one platform send attempt: the message id and conversation the
// platform returned, the facts the delivery verdict is judged from, and a redacted
// description for the human reading the failure. A thread send names a message, so
// the conversation it landed in is only knowable from this answer; a card click has
// to be validated against it like any other.
type sendResult struct {
	messageID string
	chatID    string
	facts     channel.SendFacts
	detail    string
}

// deliverQuestion is the whole channel side of one question.
//
// The order is the contract: the question is recorded before the platform is asked,
// the credential is obtained before the message is written, and the record is
// dropped only when the send is disproved. A question Core marked as possibly
// delivered is never sent again, so the one thing this path must never do is claim a
// definite failure it cannot prove.
func (b *bridge) deliverQuestion(ctx context.Context, app model.AppContext, caller string, req model.AskRequest) (model.AskReceipt, error) {
	target, err := parseTarget(req.Target)
	if err != nil {
		return model.AskReceipt{}, channel.Refusal("invalid_target", err.Error())
	}
	if err := validateQuestion(req); err != nil {
		return model.AskReceipt{}, channel.Refusal("invalid_question", err.Error())
	}
	card, err := questionCard(req)
	if err != nil {
		return model.AskReceipt{}, channel.Refusal("invalid_question", err.Error())
	}

	book := pendingBook(app)
	if err := book.Add(ctx, channel.Pending{
		CorrelationID: req.CorrelationID,
		Caller:        caller,
		Target:        req.Target,
		ChatID:        target.chatID(),
		Options:       req.Options,
		Deadline:      req.Deadline,
		Status:        channel.PendingSending,
	}); err != nil {
		// Without a durable record a click could never be validated, and the
		// question would be unanswerable: refuse instead of sending it. A full
		// record is the one refusal Core may retry after the channel has reclaimed
		// the records that outlived their own answers, so it names its own reason.
		if errors.Is(err, channel.ErrPendingFull) {
			return model.AskReceipt{}, channel.Refusal("pending_full", err.Error())
		}
		return model.AskReceipt{}, channel.Refusal("state_unavailable", err.Error())
	}

	token, err := b.tokens.get(ctx)
	if err != nil {
		// No message request was written with this credential, so nothing was sent.
		b.forgetQuestion(ctx, book, req.CorrelationID)
		return model.AskReceipt{}, channel.Refusal("credential_unavailable", err.Error())
	}

	sendCtx, cancel := context.WithTimeout(ctx, askBudget)
	defer cancel()
	result := b.sendCard(sendCtx, target, req, card, token)
	if tokenRejectedCodes[result.facts.BusinessCode] {
		b.tokens.invalidate()
	}

	switch channel.Judge(result.facts) {
	case channel.OutcomeSent:
	case channel.OutcomeRefused:
		b.forgetQuestion(ctx, book, req.CorrelationID)
		return model.AskReceipt{}, channel.Refusal("send_failed", result.detail)
	default:
		return model.AskReceipt{}, channel.Unknown("send_failed", result.detail)
	}

	if result.messageID == "" {
		return model.AskReceipt{}, channel.MissingReceipt()
	}

	sentAt := time.Now().UTC()
	if ok, err := book.MarkSent(ctx, req.CorrelationID, result.chatID, result.messageID, sentAt); err != nil || !ok {
		// The question already exists on the platform and Core needs the receipt to
		// reconcile it. Only this App's own record is incomplete: a card click still
		// validates by correlation and conversation, a thread reply does not.
		b.logger.Warnf("question %s reached the platform as %s but this App could not record it: %v",
			req.CorrelationID, result.messageID, err)
	}
	return model.AskReceipt{MessageID: result.messageID, SentAt: sentAt}, nil
}

// forgetQuestion drops an unsent question's record. It exists so a card that was
// never delivered cannot later validate a click that references it.
func (b *bridge) forgetQuestion(ctx context.Context, book *channel.PendingBook, correlationID string) {
	if err := book.Remove(ctx, correlationID); err != nil {
		b.logger.Warnf("drop unsent question %s: %v", correlationID, err)
	}
}

// sendCard delivers the question card. A thread target replies inside the thread of
// the message it names; a chat or user target creates a new message. Both carry the
// correlation as the platform idempotency key, so a duplicate delivery inside the
// platform's window yields the original message instead of a second question.
func (b *bridge) sendCard(ctx context.Context, target questionTarget, req model.AskRequest, card, token string) sendResult {
	tokenOption := larkcore.WithTenantAccessToken(token)

	if target.scheme == targetSchemeThread {
		resp, err := b.api.Im.Message.Reply(ctx,
			larkim.NewReplyMessageReqBuilder().
				MessageId(target.id).
				Body(larkim.NewReplyMessageReqBodyBuilder().
					MsgType(msgTypeInteractive).
					Content(card).
					ReplyInThread(true).
					Uuid(req.CorrelationID).
					Build()).
				Build(),
			tokenOption,
		)
		if err != nil {
			return failedSend(err)
		}
		if resp == nil || resp.ApiResp == nil {
			return unreadableSend("reply")
		}
		return classifyAnswer(resp.StatusCode, resp.CodeError.Code, resp.CodeError.Msg, replyMessageIDOf(resp.Data), replyChatIDOf(resp.Data))
	}

	receiveIDType := receiveIDTypeChat
	if target.scheme == targetSchemeUser {
		receiveIDType = receiveIDTypeOpen
	}
	resp, err := b.api.Im.Message.Create(ctx,
		larkim.NewCreateMessageReqBuilder().
			ReceiveIdType(receiveIDType).
			Body(larkim.NewCreateMessageReqBodyBuilder().
				ReceiveId(target.id).
				MsgType(msgTypeInteractive).
				Content(card).
				Uuid(req.CorrelationID).
				Build()).
			Build(),
		tokenOption,
	)
	if err != nil {
		return failedSend(err)
	}
	if resp == nil || resp.ApiResp == nil {
		return unreadableSend("create")
	}
	return classifyAnswer(resp.StatusCode, resp.CodeError.Code, resp.CodeError.Msg, messageIDOf(resp.Data), createdChatIDOf(resp.Data))
}

func replyMessageIDOf(data *larkim.ReplyMessageRespData) string {
	if data == nil || data.MessageId == nil {
		return ""
	}
	return *data.MessageId
}

func messageIDOf(data *larkim.CreateMessageRespData) string {
	if data == nil || data.MessageId == nil {
		return ""
	}
	return *data.MessageId
}

func replyChatIDOf(data *larkim.ReplyMessageRespData) string {
	if data == nil || data.ChatId == nil {
		return ""
	}
	return *data.ChatId
}

// tenantTokenOption carries the credential this process fetched itself. Every
// platform write passes it explicitly so a token failure is always a provable
// non-send instead of an opaque error from inside the client.
func tenantTokenOption(token string) larkcore.RequestOptionFunc {
	return larkcore.WithTenantAccessToken(token)
}

// replyThreadIDOf is the thread a threaded reply landed in. The platform only
// reports it for a reply that opened or joined a thread, which is what makes the
// channel of a lane knowable at all.
func replyThreadIDOf(data *larkim.ReplyMessageRespData) string {
	if data == nil || data.ThreadId == nil {
		return ""
	}
	return *data.ThreadId
}

func createdChatIDOf(data *larkim.CreateMessageRespData) string {
	if data == nil || data.ChatId == nil {
		return ""
	}
	return *data.ChatId
}

// classifyAnswer turns one platform answer into the facts the verdict is judged
// from. The status and the business code are recorded separately on purpose: a 5xx
// is never treated as proof of non-delivery even when it carries a code.
func classifyAnswer(status, code int, codeMsg, messageID, chatID string) sendResult {
	facts := channel.SendFacts{
		StatusCode:     status,
		RequestWritten: true,
	}
	if code != 0 {
		facts.HasBusinessCode = true
		facts.BusinessCode = code
	}
	detail := ""
	switch {
	case status >= http.StatusInternalServerError:
		detail = fmt.Sprintf("the platform answered status %d", status)
	case code != 0:
		detail = fmt.Sprintf("the platform refused the message (code %d: %s)", code, codeMsg)
	case messageID == "":
		detail = "the platform accepted the message without returning an id"
	}
	return sendResult{messageID: messageID, chatID: chatID, facts: facts, detail: detail}
}

func unreadableSend(kind string) sendResult {
	return sendResult{
		facts:  channel.SendFacts{RequestWritten: true, Unreadable: true},
		detail: fmt.Sprintf("the platform %s request produced no readable answer", kind),
	}
}

// failedSend classifies a transport-level failure. The only failure that proves
// nothing was sent is a dial failure: the request never reached a connection. A
// timeout or a broken connection happened after the request was written, so the
// question may already exist.
func failedSend(err error) sendResult {
	detail := err.Error()

	var dial *larkcore.DialFailedError
	if errors.As(err, &dial) {
		return sendResult{facts: channel.SendFacts{}, detail: detail}
	}
	var illegal *larkcore.IllegalParamError
	if errors.As(err, &illegal) {
		return sendResult{facts: channel.SendFacts{ValidationRefused: true}, detail: detail}
	}
	var codeErr *larkcore.CodeError
	if errors.As(err, &codeErr) {
		return sendResult{
			facts: channel.SendFacts{
				RequestWritten:  true,
				HasBusinessCode: true,
				BusinessCode:    codeErr.Code,
			},
			detail: detail,
		}
	}
	var serverTimeout *larkcore.ServerTimeoutError
	if errors.As(err, &serverTimeout) {
		return sendResult{
			facts: channel.SendFacts{
				StatusCode:      http.StatusGatewayTimeout,
				RequestWritten:  true,
				TransportFailed: true,
			},
			detail: detail,
		}
	}
	return sendResult{
		facts:  channel.SendFacts{RequestWritten: true, TransportFailed: true},
		detail: detail,
	}
}
