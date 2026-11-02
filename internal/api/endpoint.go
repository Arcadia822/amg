package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"
)

const (
	// endpointKeepaliveInterval is how often an otherwise idle endpoint stream
	// proves it is still writable. It matches the host command stream's
	// heartbeat, so one client-side idle rule covers both.
	endpointKeepaliveInterval = 15 * time.Second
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
		reply(w, nil, errors.New("X-AMG-Session-ID must equal the endpoint's session id"))
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		reply(w, nil, errors.New("streaming unavailable"))
		return
	}

	stream, err := s.Core.AttachEndpoint(r.Context(), id)
	if err != nil {
		reply(w, nil, err)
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
	if err := writeEndpointFrame(w, flusher, rc, "ready", nil); err != nil {
		return
	}

	keepalive := time.NewTicker(endpointKeepaliveInterval)
	defer keepalive.Stop()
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
		case <-keepalive.C:
			if err := writeEndpointFrame(w, flusher, rc, "", nil); err != nil {
				return
			}
		case notif := <-stream.Notifications:
			if notif == nil {
				continue
			}
			select {
			case <-stream.Done:
				return
			default:
			}
			payload, err := json.Marshal(notif)
			if err != nil {
				// One unencodable notification is dropped; the row stays durable
				// and the stream keeps serving later ones.
				continue
			}
			if err := writeEndpointFrame(w, flusher, rc, "notification", payload); err != nil {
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
