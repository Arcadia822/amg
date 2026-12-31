package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/pkg/model"
)

// ErrorDetail is the structured machine-readable error metadata attached under
// "error_detail" on every gateway JSON error response while preserving the
// top-level "error" string for backward compatibility.
type ErrorDetail struct {
	Code           string   `json:"code"`
	Message        string   `json:"message"`
	Retryable      bool     `json:"retryable"`
	Hint           string   `json:"hint,omitempty"`
	TargetResource string   `json:"target_resource,omitempty"`
	Candidates     []string `json:"candidates,omitempty"`
}

type errorEnvelope struct {
	Error       string      `json:"error"`
	ErrorDetail ErrorDetail `json:"error_detail"`
}

// classifyAPIError maps domain and transport errors to an HTTP status code and
// structured errorEnvelope. Legacy status codes are preserved for compatibility
// with existing routes and callers.
func classifyAPIError(err error) (int, errorEnvelope) {
	msg := err.Error()
	detail := ErrorDetail{
		Code:      "invalid_request",
		Message:   msg,
		Retryable: false,
	}
	status := http.StatusBadRequest

	var ambErr *model.AmbiguousError
	switch {
	case errors.As(err, &ambErr):
		status = http.StatusConflict
		detail.Code = "ambiguous"
		detail.Hint = "Specify an exact resource ID from candidates."
		detail.TargetResource = ambErr.Query
		if len(ambErr.Candidates) > 0 {
			detail.Candidates = append([]string(nil), ambErr.Candidates...)
		}
	case errors.Is(err, model.ErrAmbiguous):
		status = http.StatusConflict
		detail.Code = "ambiguous"
		detail.Hint = "Specify an exact resource ID."
	case errors.Is(err, model.ErrUnauthorized):
		status = http.StatusUnauthorized
		detail.Code = "unauthorized"
		detail.Hint = "Provide valid authentication credentials or bearer token."
	case errors.Is(err, model.ErrForbidden), errors.Is(err, model.ErrVaultForbidden):
		status = http.StatusForbidden
		detail.Code = "forbidden"
		detail.Hint = "Verify caller session scope and ownership permissions."
	case errors.Is(err, model.ErrHistoryGap):
		status = http.StatusGone
		detail.Code = "history_gap"
		detail.Hint = "Requested events have expired from retention; resync from retained state."
	case errors.Is(err, model.ErrVaultConflict), errors.Is(err, core.ErrConflict), errors.Is(err, core.ErrScheduleConflict), errors.Is(err, model.ErrDocConflict):
		status = http.StatusConflict
		detail.Code = "conflict"
		detail.Hint = "Check for duplicate IDs, mismatched idempotency payloads, or active ownership conflicts."
	case errors.Is(err, model.ErrVaultUnknown):
		status = http.StatusNotFound
		detail.Code = "not_found"
		detail.Hint = "Check the requested resource identifier."
	case errors.Is(err, model.ErrVaultSealed):
		status = http.StatusServiceUnavailable
		detail.Code = "vault_sealed"
		detail.Hint = "Unseal or unlock the vault before retrying."
	case errors.Is(err, model.ErrVaultCorrupt):
		status = http.StatusServiceUnavailable
		detail.Code = "vault_corrupt"
		detail.Hint = "Inspect vault integrity with `amg doctor --only storage`."
	case errors.Is(err, core.ErrClosed):
		status = http.StatusServiceUnavailable
		detail.Code = "service_unavailable"
		detail.Retryable = true
		detail.Hint = "Retry after the gateway finishes starting."
	case errors.Is(err, core.ErrNotFound), errors.Is(err, core.ErrSessionNotFound), errors.Is(err, core.ErrAgentNotFound):
		// Keep legacy HTTP 400 status on older routes that assert it, while
		// providing the accurate machine-readable code in error_detail.
		detail.Code = "not_found"
		detail.Hint = "Check the requested identifier."
	case errors.Is(err, model.ErrVaultOutcomeUnknown), errors.Is(err, model.ErrDocUnknown):
		detail.Code = "outcome_unknown"
		detail.Retryable = true
		detail.Hint = "Verify persisted state before repeating the mutation."
	case errors.Is(err, core.ErrDuplicate):
		detail.Code = "duplicate"
	case errors.Is(err, core.ErrAlreadyEnded):
		detail.Code = "session_ended"
	case errors.Is(err, core.ErrScheduleLimit):
		detail.Code = "schedule_limit"
	case errors.Is(err, core.ErrAdmissionRejected):
		detail.Code = "admission_rejected"
	}

	return status, errorEnvelope{
		Error:       msg,
		ErrorDetail: detail,
	}
}

func newCSRFErrorEnvelope(status int, msg string) errorEnvelope {
	code := "csrf_blocked"
	hint := "Send the request from the same origin or without cross-site browser metadata."
	if status == http.StatusUnsupportedMediaType {
		code = "unsupported_media_type"
		hint = "Set Content-Type: application/json."
	}
	return errorEnvelope{
		Error: msg,
		ErrorDetail: ErrorDetail{
			Code:      code,
			Message:   msg,
			Retryable: false,
			Hint:      hint,
		},
	}
}

func replyErrorWithStatus(w http.ResponseWriter, r *http.Request, status int, code string, retryable bool, hint string, err error) {
	msg := err.Error()
	env := errorEnvelope{
		Error: msg,
		ErrorDetail: ErrorDetail{
			Code:      code,
			Message:   msg,
			Retryable: retryable,
			Hint:      hint,
		},
	}
	var raw bytes.Buffer
	if encodeErr := json.NewEncoder(&raw).Encode(env); encodeErr != nil {
		return
	}
	writeJSONBytes(w, r, status, raw.Bytes())
}
