package model

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/url"
	"strconv"
	"strings"
)

// HostTransportVersion is the single version of the reverse Runtime transport.
// A host registration, its command stream and its result channel form one
// versioned surface and are only meaningful together.
const HostTransportVersion = 1

// HostRegistration is the whole-batch declaration one outbound host presents to
// a Hub. The batch is validated atomically: any conflicting runtime id rejects
// the whole registration instead of partially attaching it.
type HostRegistration struct {
	Version  int           `json:"version"`
	HostID   string        `json:"host_id"`
	Runtimes []RuntimeSpec `json:"runtimes"`
}

// HostRegistrationResult is the Hub's acceptance of one registration. The
// generation separates one registration, its stream, its waiters and its late
// answers from every other; it is not a lease and carries no fencing authority.
type HostRegistrationResult struct {
	Version    int   `json:"version"`
	Generation int64 `json:"generation"`
}

// HostReady is the first frame of a host command stream. A host that has not
// received it has no routable stream, so a new creation is refused instead of
// being queued behind a stream that may never open.
type HostReady struct {
	Version    int   `json:"version"`
	Generation int64 `json:"generation"`
}

// HostRPC is one JSON-RPC 2.0 call or answer crossing the host transport. The
// envelope is the stdio plugin protocol's own, so a command is forwarded to the
// local plugin that declared the runtime id unchanged.
type HostRPC struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      int64           `json:"id"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *HostRPCError   `json:"error,omitempty"`
}

// HostRPCError is the failure half of one host transport answer.
type HostRPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// HostCommandFrame is one command delivered over a host's SSE stream. It carries
// no SSE id and no resumable position: the stream is not a replay log, and a
// host recovers by registering again, never by resuming old commands.
type HostCommandFrame struct {
	Generation int64   `json:"generation"`
	RPC        HostRPC `json:"rpc"`
}

// HostResultFrame is one answer a host posts back for a command it received.
type HostResultFrame struct {
	Generation int64   `json:"generation"`
	RPC        HostRPC `json:"rpc"`
}

// HostRPCMethods is the closed set of Runtime methods the host transport may
// carry. The SDK's App-context request path stays in the local plugin host and
// is never published to a Hub.
var HostRPCMethods = map[string]bool{
	"runtime.status":         true,
	"runtime.create_session": true,
	"runtime.request_status": true,
}

// ValidateRuntimeCreateResult applies the one rule every creation answer is
// judged by, whichever backend produced it: a created receipt must name the
// runtime's own session and a well-formed interaction entry, a rejection must
// carry a reason, and any other status is an error the caller records as
// unknown. A receipt is a creation fact and never a started session.
func ValidateRuntimeCreateResult(runtimeID string, result RuntimeCreateResult) (RuntimeCreateResult, error) {
	switch result.Status {
	case RuntimeStatusCreated:
		if strings.TrimSpace(result.SessionRef) == "" {
			return result, errors.New("runtime " + runtimeID + " reported a created session without a session reference")
		}
		if err := ValidateRuntimeEntry(result.Entry); err != nil {
			return result, errors.New("runtime " + runtimeID + " returned invalid entry: " + err.Error())
		}
	case RuntimeStatusRejected:
		if strings.TrimSpace(result.Error) == "" {
			result.Error = "runtime " + runtimeID + " rejected the request"
		}
	case RuntimeStatusUnknown:
	default:
		return RuntimeCreateResult{}, errors.New("runtime " + runtimeID + " returned unknown creation status " + strconv.Quote(result.Status))
	}
	return result, nil
}

// ValidateRuntimeEntry checks the interaction entry a receipt names: a well
// formed URL or argv describing what a user opens. The gateway never executes
// it.
func ValidateRuntimeEntry(raw json.RawMessage) error {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return errors.New("runtime entry is required")
	}
	var entry RuntimeEntry
	if err := json.Unmarshal(trimmed, &entry); err != nil {
		return errors.New("unmarshal runtime entry: " + err.Error())
	}
	switch entry.Kind {
	case "url":
		u := strings.TrimSpace(entry.URL)
		if u == "" {
			return errors.New("url entry requires non-empty url")
		}
		parsed, err := url.Parse(u)
		if err != nil || parsed.Scheme == "" || parsed.Host == "" {
			return errors.New("url entry requires valid absolute URL, got " + strconv.Quote(u))
		}
		return nil
	case "command":
		if len(entry.Command) == 0 {
			return errors.New("command entry requires non-empty command argv")
		}
		for i, arg := range entry.Command {
			if strings.TrimSpace(arg) == "" {
				return errors.New("command entry argv[" + strconv.Itoa(i) + "] is empty")
			}
		}
		return nil
	default:
		return errors.New("invalid runtime entry kind " + strconv.Quote(entry.Kind) + `, must be "url" or "command"`)
	}
}
