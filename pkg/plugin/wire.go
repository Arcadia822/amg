// Package plugin is the public AMG Plugin SDK. A plugin is an external process
// that speaks line-delimited JSON-RPC 2.0 with the gateway over stdin/stdout.
// Serve owns the transport, the scope lifecycle and the error mapping; an App
// implements handlers and receives authoritative model contexts.
package plugin

import (
	"context"
	"errors"
	"fmt"

	"github.com/arcadia/amg/pkg/model"
)

// ProtocolVersion is the wire protocol version this SDK speaks.
const ProtocolVersion = 1

// MaxFrameBytes bounds one single-line frame in either direction. It matches
// the Runtime session-creation envelope the gateway already permits, so the
// SDK never truncates a legal payload.
const MaxFrameBytes = 32 << 20

// JSON-RPC 2.0 protocol error codes.
const (
	CodeParseError     = -32700
	CodeInvalidRequest = -32600
	CodeMethodNotFound = -32601
	CodeInvalidParams  = -32602
	CodeInternalError  = -32603
)

// Domain failure kinds ride in data.kind so both sides map one stable string
// back to the typed error an App compares against.
const (
	KindUnauthorized     = "unauthorized"
	KindForbidden        = "forbidden"
	KindScopeExpired     = "scope_expired"
	KindCancelled        = "cancelled"
	KindProcessExited    = "process_exited"
	KindResultUnknown    = "result_unknown"
	KindStateConflict    = "state_conflict"
	KindStateCorrupt     = "state_corrupt"
	KindStateUnknown     = "state_unknown"
	KindStateUnavailable = "state_unavailable"
	KindInvalid          = "invalid"
	KindBusy             = "busy"
	KindScheduleAbsent   = "schedule_absent"
	KindApp              = "app"
	KindAsk              = "ask"
)

// Domain error codes pair with the kinds above.
const (
	CodeUnauthorized     = -32001
	CodeForbidden        = -32002
	CodeScopeExpired     = -32003
	CodeCancelled        = -32004
	CodeProcessExited    = -32005
	CodeResultUnknown    = -32006
	CodeStateConflict    = -32007
	CodeStateCorrupt     = -32008
	CodeStateUnknown     = -32009
	CodeStateUnavailable = -32010
	CodeInvalid          = -32011
	CodeBusy             = -32012
	CodeScheduleAbsent   = -32013
	CodeAppError         = -32099
)

// WireError is one JSON-RPC error object.
type WireError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}

func (e *WireError) Error() string {
	return fmt.Sprintf("rpc error %d: %s", e.Code, e.Message)
}

// errProcessGone and errResultUnknown are transport-level failures an SDK user
// can compare against with errors.Is.
var (
	// ErrProcessExited reports that the peer process ended before an answer
	// arrived. The request may or may not have been executed.
	ErrProcessExited = errors.New("plugin process exited")
	// ErrResultUnknown reports that a complete request frame was written but
	// no answer arrived, so the outcome of the operation is unknown.
	ErrResultUnknown = errors.New("result unknown")
	// ErrScopeExpired reports a capability used after its scope ended.
	ErrScopeExpired = model.ErrToolCallEnded
	// ErrBusy reports that the peer refused a request because its handler
	// lanes were saturated. Nothing was executed.
	ErrBusy = errors.New("plugin busy")
)

// WireError builds the wire error for one domain failure kind.
func wireError(code int, kind, message string, data any) *WireError {
	return &WireError{Code: code, Message: message, Data: map[string]any{"kind": kind, "detail": data}}
}

// WireErrorFrom maps a Go error onto the stable wire representation. Domain
// sentinels keep their identity through data.kind, so the peer reconstructs
// the same typed error instead of parsing messages.
func WireErrorFrom(err error) *WireError {
	var askErr *model.AskError
	if errors.As(err, &askErr) {
		return wireError(CodeAppError, KindAsk, askErr.Message, map[string]any{
			"code":       askErr.Code,
			"dispatched": askErr.Dispatched,
		})
	}
	switch {
	case err == nil:
		return nil
	case errors.Is(err, model.ErrUnauthorized):
		return wireError(CodeUnauthorized, KindUnauthorized, err.Error(), nil)
	case errors.Is(err, model.ErrForbidden):
		return wireError(CodeForbidden, KindForbidden, err.Error(), nil)
	case errors.Is(err, model.ErrToolCallEnded):
		return wireError(CodeScopeExpired, KindScopeExpired, err.Error(), nil)
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return wireError(CodeCancelled, KindCancelled, err.Error(), nil)
	case errors.Is(err, ErrProcessExited):
		return wireError(CodeProcessExited, KindProcessExited, err.Error(), nil)
	case errors.Is(err, ErrResultUnknown):
		return wireError(CodeResultUnknown, KindResultUnknown, err.Error(), nil)
	case errors.Is(err, model.ErrDocConflict):
		var conflict *model.DocConflictError
		detail := any(nil)
		if errors.As(err, &conflict) {
			detail = map[string]any{
				"doc":      string(conflict.Doc),
				"expected": fmt.Sprintf("%d", conflict.Expected),
				"actual":   fmt.Sprintf("%d", conflict.Actual),
			}
		}
		return wireError(CodeStateConflict, KindStateConflict, err.Error(), detail)
	case errors.Is(err, model.ErrDocCorrupt):
		return wireError(CodeStateCorrupt, KindStateCorrupt, err.Error(), nil)
	case errors.Is(err, model.ErrDocUnknown):
		return wireError(CodeStateUnknown, KindStateUnknown, err.Error(), nil)
	case errors.Is(err, model.ErrDocUnavailable):
		return wireError(CodeStateUnavailable, KindStateUnavailable, err.Error(), nil)
	case errors.Is(err, model.ErrDocInvalid):
		return wireError(CodeInvalid, KindInvalid, err.Error(), nil)
	case errors.Is(err, model.ErrScheduleAbsent):
		return wireError(CodeScheduleAbsent, KindScheduleAbsent, err.Error(), nil)
	case errors.Is(err, ErrBusy):
		return wireError(CodeBusy, KindBusy, err.Error(), nil)
	default:
		return wireError(CodeAppError, KindApp, err.Error(), nil)
	}
}

// ErrFromWire maps a wire error back onto the typed error surface. Unknown
// kinds stay distinguishable through the WireError wrapper.
func ErrFromWire(e *WireError) error {
	if e == nil {
		return nil
	}
	kind := ""
	if data, ok := e.Data.(map[string]any); ok {
		kind, _ = data["kind"].(string)
	}
	switch kind {
	case KindUnauthorized:
		return fmt.Errorf("%s: %w", e.Message, model.ErrUnauthorized)
	case KindForbidden:
		return fmt.Errorf("%s: %w", e.Message, model.ErrForbidden)
	case KindScopeExpired:
		return fmt.Errorf("%s: %w", e.Message, model.ErrToolCallEnded)
	case KindCancelled:
		if e.Message == context.DeadlineExceeded.Error() {
			return fmt.Errorf("%s: %w", e.Message, context.DeadlineExceeded)
		}
		return fmt.Errorf("%s: %w", e.Message, context.Canceled)
	case KindProcessExited:
		return fmt.Errorf("%s: %w", e.Message, ErrProcessExited)
	case KindResultUnknown:
		return fmt.Errorf("%s: %w", e.Message, ErrResultUnknown)
	case KindStateConflict:
		conflict := &model.DocConflictError{}
		if outer, ok := e.Data.(map[string]any); ok {
			if detail, ok := outer["detail"].(map[string]any); ok {
				conflict.Doc = model.DocName(stringFromAny(detail["doc"]))
				conflict.Expected = model.DocRevision(uint64FromAny(detail["expected"]))
				conflict.Actual = model.DocRevision(uint64FromAny(detail["actual"]))
			}
		}
		return conflict
	case KindStateCorrupt:
		return fmt.Errorf("%s: %w", e.Message, model.ErrDocCorrupt)
	case KindStateUnknown:
		return fmt.Errorf("%s: %w", e.Message, model.ErrDocUnknown)
	case KindStateUnavailable:
		return fmt.Errorf("%s: %w", e.Message, model.ErrDocUnavailable)
	case KindInvalid:
		return fmt.Errorf("%s: %w", e.Message, model.ErrDocInvalid)
	case KindScheduleAbsent:
		// Cancellation converges on "no future occurrence": the caller can branch
		// on the same sentinel Core returns in-process.
		return fmt.Errorf("%s: %w", e.Message, model.ErrScheduleAbsent)
	case KindAsk:
		askErr := &model.AskError{Message: e.Message}
		if outer, ok := e.Data.(map[string]any); ok {
			if detail, ok := outer["detail"].(map[string]any); ok {
				askErr.Code = stringFromAny(detail["code"])
				askErr.Dispatched, _ = detail["dispatched"].(bool)
			}
		}
		return askErr
	case KindBusy:
		return fmt.Errorf("%s: %w", e.Message, ErrBusy)
	default:
		return e
	}
}

func stringFromAny(v any) string {
	s, _ := v.(string)
	return s
}

func uint64FromAny(v any) uint64 {
	switch n := v.(type) {
	case string:
		var out uint64
		_, _ = fmt.Sscanf(n, "%d", &out)
		return out
	case float64:
		return uint64(n)
	default:
		return 0
	}
}
