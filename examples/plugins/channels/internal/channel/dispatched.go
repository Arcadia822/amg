package channel

import "github.com/arcadia/amg/pkg/model"

// Outcome is what one platform send attempt proved about whether the question
// could already have reached a human. Core's rule is that a question whose
// delivery is not disproved is never sent twice, so the only outcome that lets
// Core clean up is a definite refusal.
type Outcome int

const (
	// OutcomeSent means the platform confirmed the send with its own message id.
	OutcomeSent Outcome = iota
	// OutcomeRefused means the question certainly never reached the platform.
	OutcomeRefused
	// OutcomeUnknown means the question may have reached the platform.
	OutcomeUnknown
)

// SendFacts is the smallest set of facts a channel's transport can report about
// one send attempt. Every field is a fact the transport observed, never a guess:
// a platform that cannot prove a request was written reports RequestWritten=false
// only when it knows the connection was never established.
type SendFacts struct {
	// ValidationRefused: the request was rejected before any network work - an
	// unparseable target, an out-of-range option set, a message that cannot be
	// built. Nothing was attempted.
	ValidationRefused bool
	// CredentialUnavailable: the token needed to send could not be obtained, so no
	// message request was written.
	CredentialUnavailable bool
	// RequestWritten: the platform-facing request was fully written to the
	// connection. From this moment a failure may still have reached the platform.
	RequestWritten bool
	// StatusCode is the HTTP status the platform answered with, or 0 when no
	// response arrived.
	StatusCode int
	// BusinessCode is the platform's own refusal code, meaningful only when
	// HasBusinessCode is true.
	BusinessCode    int
	HasBusinessCode bool
	// Unreadable: a response arrived but its body could not be parsed, so the
	// platform's verdict is unknown.
	Unreadable bool
	// TransportFailed: the request failed after it was written (timeout, reset,
	// truncated connection).
	TransportFailed bool
}

// Judge classifies one send attempt. The table is the contract, and it is the
// same table for every channel:
//
//	validation or credential refusal         -> refused  (nothing was sent)
//	request never written, no response       -> refused  (dial failed)
//	business refusal on a 2xx/4xx answer     -> refused  (platform said no)
//	written then broken, or 5xx, or garbage  -> unknown  (may have been delivered)
//	successful answer                        -> sent
//
// A 5xx is never treated as proof of non-delivery even when it carries a code:
// the platform already accepted the request, and Core's cost of resending a
// question a human already answered is higher than the cost of an unknown.
func Judge(f SendFacts) Outcome {
	switch {
	case f.ValidationRefused, f.CredentialUnavailable:
		return OutcomeRefused
	case f.TransportFailed && !f.RequestWritten:
		return OutcomeRefused
	case f.Unreadable:
		return OutcomeUnknown
	case f.StatusCode >= 500:
		// The platform already accepted the request; a 5xx is not proof it was not
		// created.
		return OutcomeUnknown
	case f.HasBusinessCode && f.BusinessCode != 0:
		return OutcomeRefused
	case f.StatusCode == 0:
		// No status was observed: delivered only if the request was written.
		if f.RequestWritten {
			return OutcomeUnknown
		}
		return OutcomeRefused
	case f.StatusCode >= 400:
		// A 4xx without a parseable business code is still the platform refusing
		// the request: nothing was created.
		return OutcomeRefused
	default:
		return OutcomeSent
	}
}

// Refusal builds the definite-failure answer Core may clean up after.
func Refusal(code, message string) *model.AskError {
	return &model.AskError{Code: code, Message: message, Dispatched: false}
}

// Unknown builds the answer Core must never resend after: the channel cannot
// prove the question did not reach a human.
func Unknown(code, message string) *model.AskError {
	return &model.AskError{Code: code, Message: message, Dispatched: true}
}

// MissingReceipt is the failure of a send the platform accepted without returning
// the identifier Core reconciles against. The question may exist, so it is never
// resent.
func MissingReceipt() error {
	return Unknown("invalid_receipt", "the platform accepted the question but returned no message id")
}
