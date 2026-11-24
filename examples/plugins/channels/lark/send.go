package main

import (
	"errors"
	"fmt"
	"net/http"
	"regexp"

	"github.com/arcadia/amg/examples/plugins/channels/internal/channel"

	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

// userIDPattern is the platform's open-id shape. An owner setting that is not one
// cannot name a person, so the thread tool refuses it before any platform write.
var userIDPattern = regexp.MustCompile(`^ou_[A-Za-z0-9_-]+$`)

// messageIDPattern ensures caller-supplied platform message IDs cannot carry
// path separators, query markers, or whitespace into Im.Message.Patch URLs.
var messageIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

const (
	receiveIDTypeOpen  = "open_id"
	receiveIDTypeChat  = "chat_id"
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
// the conversation it landed in is only knowable from this answer.
type sendResult struct {
	messageID string
	chatID    string
	facts     channel.SendFacts
	detail    string
}

// missingReceipt is the failure of a send the platform accepted without returning
// the identifier the lane is addressed by. The message may exist, so it is reported
// as an unknown outcome instead of being retried as a fresh thread.
func missingReceipt(action string) error {
	return fmt.Errorf("%s: the platform accepted the message but returned no message id, it may already exist", action)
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
// message may already exist.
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
