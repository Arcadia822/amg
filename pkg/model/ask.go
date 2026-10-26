package model

import (
	"context"
	"fmt"
	"time"
)

// Question lifecycle states. An ask is durable before the channel confirms the
// platform send, so AskStatusSending is a real stored state rather than a
// transient one: a crash there stays reconcilable, and a lost send response
// becomes AskStatusUnknown instead of a reason to send the question twice.
const (
	AskStatusSending  = "sending"
	AskStatusSent     = "sent"
	AskStatusUnknown  = "unknown"
	AskStatusAnswered = "answered"
	AskStatusExpired  = "expired"
	AskStatusEnded    = "ended"
)

// AskStatusUnresolved reports whether a question is still waiting for an answer,
// an expiry or its asking session ending. Only these states may still move.
func AskStatusUnresolved(status string) bool {
	switch status {
	case AskStatusSending, AskStatusSent, AskStatusUnknown:
		return true
	default:
		return false
	}
}

// AskOption is one selectable answer of a question: ID is the value an answer
// carries and Label is what the platform shows.
type AskOption struct {
	ID    string `json:"id"`
	Label string `json:"label"`
}

// AskQuestion is one system-tool request: the App is the channel that relays the
// question, and Target stays in that channel's own addressing scheme. Core mints
// the question identity itself and hands the channel an AskRequest.
type AskQuestion struct {
	App      string      `json:"app"`
	Target   string      `json:"target"`
	Question string      `json:"question"`
	Options  []AskOption `json:"options,omitempty"`
	Deadline *time.Time  `json:"deadline,omitempty"`
}

// AskRequest is one question Core hands to a channel App that declared the ask
// capability. CorrelationID is minted by Core and is the identity the channel
// stamps on the answer event; Options and Deadline are the question's own facts.
type AskRequest struct {
	CorrelationID string      `json:"correlation_id"`
	Target        string      `json:"target"`
	Question      string      `json:"question"`
	Options       []AskOption `json:"options,omitempty"`
	Deadline      *time.Time  `json:"deadline,omitempty"`
}

// AskReceipt is the durable platform-send fact one channel returns. MessageID is
// the platform's own identifier for the sent question: it is what a caller
// reconciles a lost response against, so Core never resends a question that may
// already have reached the platform. SentAt is when the channel handed it over.
type AskReceipt struct {
	MessageID string    `json:"message_id"`
	SentAt    time.Time `json:"sent_at"`
}

// AskError is the structured shape of a channel refusal or failure. Dispatched
// reports whether the question may already have reached the platform: false is a
// definitive refusal Core may clean up and report, true or unknown is an outcome
// Core must never resend.
type AskError struct {
	Code       string `json:"code"`
	Message    string `json:"message"`
	Dispatched bool   `json:"dispatched"`
}

func (e *AskError) Error() string {
	switch {
	case e.Code == "":
		return e.Message
	case e.Message == "":
		return e.Code
	default:
		return fmt.Sprintf("%s: %s", e.Code, e.Message)
	}
}

// AppAsker is the capability a channel App declares to receive questions from
// Core and deliver them to a human on its own platform. Core calls Ask only
// after the asking session's forced subscription and the question's request
// state are durable, and it never retries a call whose outcome is unknown.
// Caller is the asking session, so the channel can attribute the question.
type AppAsker interface {
	Ask(ctx context.Context, app, caller string, req AskRequest) (AskReceipt, error)
}

// AppAsk declares a channel App's ask capability. AnswerType is the one event
// type this App emits for answers: Core resolves a question only through an
// event of that App, of that type, carrying the question's correlation id.
type AppAsk struct {
	AnswerType string `json:"answer_type"`
}

// AskState is one question's durable request state as its asking session may
// read it. It describes the question, never the answer: the answer is the
// channel's own stored event, referenced here by id once it resolved the ask.
type AskState struct {
	ID             string      `json:"id"`
	CorrelationID  string      `json:"correlation_id"`
	App            string      `json:"app"`
	Target         string      `json:"target"`
	Question       string      `json:"question"`
	Options        []AskOption `json:"options,omitempty"`
	Deadline       *time.Time  `json:"deadline,omitempty"`
	Status         string      `json:"status"`
	MessageID      string      `json:"message_id,omitempty"`
	SentAt         *time.Time  `json:"sent_at,omitempty"`
	SubscriptionID string      `json:"subscription_id,omitempty"`
	AnswerEventID  string      `json:"answer_event_id,omitempty"`
	CreatedAt      time.Time   `json:"created_at"`
	ResolvedAt     *time.Time  `json:"resolved_at,omitempty"`
}
