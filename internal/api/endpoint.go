package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/pkg/model"
)

const (
	// endpointKeepaliveInterval is how often an otherwise idle endpoint stream
	// proves it is still writable. It matches the host command stream's
	// heartbeat, so one client-side idle rule covers both.
	endpointChallengeInterval = 15 * time.Second
	// endpointWriteDeadline bounds one frame write: a peer that stopped reading
	// must not pin the handler forever.
	endpointWriteDeadline = 15 * time.Second
	// endpointDetachTimeout bounds the detach a handler performs after its own
	// request context is already gone.
	endpointDetachTimeout = 5 * time.Second
)

// sessionEndpoint serves the one notification endpoint of a session. It is a
// live signal, not a replayed log: the stream starts with a ready frame and then
// carries only notifications that arrive while this process holds it. A
// reconnect replaces the previous stream (whose handler exits), a disconnect is
// never an end, and nothing already delivered is sent again.
func (s *Server) sessionEndpoint(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	// The caller must present the identity it is attaching as. A missing or
	// different header is refused before any stream exists, so one session can
	// never attach, or be silenced by, another session's endpoint.
	if id == "" || strings.TrimSpace(r.Header.Get("X-AMG-Session-ID")) != id {
		reply(w, r, nil, errors.New("X-AMG-Session-ID must equal the endpoint's session id"))
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		reply(w, r, nil, errors.New("streaming unavailable"))
		return
	}

	generation := strings.TrimSpace(r.Header.Get("X-AMG-Endpoint-Generation"))
	claim := strings.TrimSpace(r.Header.Get("X-AMG-Endpoint-Claim"))
	if generation == "" && claim == "" {
		reply(w, r, nil, errors.New("X-AMG-Endpoint-Claim is required for initial attachment"))
		return
	}
	stream, err := s.Core.AttachEndpointOwnership(r.Context(), id, generation, claim)
	if err != nil {
		reply(w, r, nil, err)
		return
	}
	// The detach must run after this request's own context is canceled, so it
	// gets an uncancelled context of its own; it is generation-scoped, so a
	// replacement's detach is a no-op and never clears the newer stream. The
	// timeout is created here, when the handler exits, not when it starts: a
	// healthy stream may outlive any fixed budget.
	defer func() {
		detachCtx, cancelDetach := context.WithTimeout(context.WithoutCancel(r.Context()), endpointDetachTimeout)
		defer cancelDetach()
		_ = s.Core.DetachEndpoint(detachCtx, stream)
	}()

	rc := http.NewResponseController(w)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	w.Header().Set("X-AMG-Endpoint-Generation", stream.Generation)
	if err := writeEndpointFrame(w, flusher, rc, "ready", nil); err != nil {
		return
	}

	heartbeat := time.NewTicker(endpointChallengeInterval)
	defer heartbeat.Stop()
	if err := writeHeartbeatFrame(w, flusher, rc, r, s, stream); err != nil {
		return
	}
	for {
		// Termination wins over a queued frame: a replaced or ended stream must
		// not write one last notification before it exits.
		select {
		case <-stream.Done:
			return
		default:
		}
		select {
		case <-r.Context().Done():
			// The caller disconnected: its endpoint is released by the detach
			// above, and the session is left exactly as it was.
			return
		case <-stream.Done:
			// Replaced, ended, or the service is shutting down. The handler that
			// lost the endpoint stops without writing a frame of its own.
			return
		case <-heartbeat.C:
			if err := writeHeartbeatFrame(w, flusher, rc, r, s, stream); err != nil {
				return
			}
		case frame := <-stream.Frames:
			select {
			case <-stream.Done:
				// Replaced before the frame could be written: the generation that
				// owns delivery now never saw it, so no receipt is claimed.
				return
			default:
			}
			event, payload, ok := endpointFramePayload(frame)
			if !ok {
				continue
			}
			// The receipt is claimed before the bytes reach the consumer, so an
			// immediate reply finds it, and abandoned when the write fails: a
			// queued or undelivered frame never becomes delivery evidence.
			receipt, err := s.Core.ClaimEndpointWake(r.Context(), stream, frame.DeliveryEventIDs)
			if err != nil {
				return
			}
			if err := writeEndpointFrame(w, flusher, rc, event, payload); err != nil {
				s.Core.AbandonEndpointWake(receipt)
				return
			}
		}
	}
}

// writeEndpointFrame writes one SSE frame and flushes it, the same shape the
// host command stream uses: an event with optional data, or a bare comment line
// when both are absent (the keepalive). Every write carries a deadline so a
// stalled reader cannot hold the handler open.
func writeEndpointFrame(w http.ResponseWriter, flusher http.Flusher, rc *http.ResponseController, event string, data []byte) error {
	_ = rc.SetWriteDeadline(time.Now().Add(endpointWriteDeadline))
	var b strings.Builder
	if event == "" && data == nil {
		b.WriteString(": keepalive\n\n")
	} else {
		if event != "" {
			b.WriteString("event: ")
			b.WriteString(event)
			b.WriteByte('\n')
		}
		if data != nil {
			b.WriteString("data: ")
			b.Write(data)
			b.WriteByte('\n')
		}
		b.WriteByte('\n')
	}
	if _, err := io.WriteString(w, b.String()); err != nil {
		return err
	}
	flusher.Flush()
	return nil
}

// writeHeartbeatFrame emits the current generation and outstanding one-use
// challenge. Emitting it never renews the lease; the Harness acknowledges it on
// a separate request.
func writeHeartbeatFrame(w http.ResponseWriter, flusher http.Flusher, rc *http.ResponseController, r *http.Request, s *Server, stream *core.EndpointStream) error {
	hb, err := s.Core.EndpointHeartbeat(r.Context(), stream.SessionID, stream.Generation)
	if err != nil {
		// A lease that cannot be read is a dead endpoint: the handler exits and the
		// deferred detach releases exactly this generation.
		return err
	}
	// An unacknowledged lease expires while the SSE connection stays open. The
	// stream ends here so the current owner can reattach and renew its lease;
	// leaving it open would keep the session unreachable for Task messages.
	if hb.ExpiresAt.IsZero() || !time.Now().UTC().Before(hb.ExpiresAt) {
		return fmt.Errorf("endpoint lease for %s expired without an acknowledgement", stream.SessionID)
	}
	payload, err := json.Marshal(hb)
	if err != nil {
		return err
	}
	return writeEndpointFrame(w, flusher, rc, model.EndpointFrameHeartbeat, payload)
}

// endpointFramePayload maps one typed frame to its SSE event and payload.
func endpointFramePayload(frame model.EndpointFrame) (string, []byte, bool) {
	switch frame.Kind {
	case model.EndpointFrameNotification:
		if frame.Notification == nil {
			return "", nil, false
		}
		payload, err := json.Marshal(frame.Notification)
		return model.EndpointFrameNotification, payload, err == nil
	case model.EndpointFrameTaskMessage:
		if frame.TaskMessage == nil {
			return "", nil, false
		}
		payload, err := json.Marshal(frame.TaskMessage)
		return model.EndpointFrameTaskMessage, payload, err == nil
	case model.EndpointFrameControl:
		if frame.Control == nil {
			return "", nil, false
		}
		payload, err := json.Marshal(frame.Control)
		return model.EndpointFrameControl, payload, err == nil
	default:
		return "", nil, false
	}
}

// sessionEndpointHeartbeat acknowledges one outstanding endpoint challenge. Only
// the session that holds the stream may acknowledge it, and only the current
// generation's one-use challenge is accepted.
func (s *Server) sessionEndpointHeartbeat(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == "" || strings.TrimSpace(r.Header.Get("X-AMG-Session-ID")) != id {
		reply(w, r, nil, errors.New("X-AMG-Session-ID must equal the endpoint's session id"))
		return
	}
	var p struct {
		Generation  string `json:"generation"`
		ChallengeID string `json:"challenge_id"`
	}
	if err := decode(w, r, &p); err != nil {
		reply(w, r, nil, err)
		return
	}
	if strings.TrimSpace(p.Generation) == "" || strings.TrimSpace(p.ChallengeID) == "" {
		reply(w, r, nil, errors.New("generation and challenge_id are required"))
		return
	}
	if err := s.Core.AcknowledgeEndpointHeartbeat(r.Context(), id, p.Generation, p.ChallengeID); err != nil {
		reply(w, r, nil, err)
		return
	}
	reply(w, r, map[string]any{"ok": true}, nil)
}
