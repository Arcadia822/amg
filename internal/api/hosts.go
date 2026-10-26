package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"

	"github.com/arcadia/amg/internal/model"
	"github.com/arcadia/amg/internal/runtime"
)

// replyHost answers one host-transport request. Ownership and generation
// failures are 409 so a host can tell a retryable state from a malformed
// request.
func replyHost(w http.ResponseWriter, value any, err error) {
	w.Header().Set("Content-Type", "application/json")
	if err != nil {
		status := http.StatusBadRequest
		switch {
		case errors.Is(err, runtime.ErrHostAlreadyConnected),
			errors.Is(err, runtime.ErrRuntimeConflict),
			errors.Is(err, runtime.ErrGenerationGone):
			status = http.StatusConflict
		}
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": err.Error()})
		return
	}
	_ = json.NewEncoder(w).Encode(value)
}

// hostRegister accepts one whole-batch host declaration and returns its
// generation. A batch with any conflicting runtime id is rejected in full.
func (s *Server) hostRegister(w http.ResponseWriter, r *http.Request) {
	var reg model.HostRegistration
	if err := decode(w, r, &reg); err != nil {
		replyHost(w, nil, err)
		return
	}
	result, err := s.Hosts.Register(r.Context(), reg)
	if err != nil {
		replyHost(w, nil, err)
		return
	}
	replyHost(w, result, nil)
}

// hostCommands opens the command stream of one registration generation. The
// stream is not resumable: a host that lost it registers again instead of
// replaying commands from a positional cursor.
func (s *Server) hostCommands(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Last-Event-ID") != "" {
		replyHost(w, nil, fmt.Errorf("%w: the command stream is not resumable; register again", runtime.ErrGenerationGone))
		return
	}
	generation, err := strconv.ParseInt(r.URL.Query().Get("generation"), 10, 64)
	if err != nil {
		replyHost(w, nil, errors.New("a valid generation query parameter is required"))
		return
	}
	conn, err := s.Hosts.Connection(r.PathValue("host_id"), generation)
	if err != nil {
		replyHost(w, nil, err)
		return
	}
	if err := conn.Serve(w, r); err != nil {
		replyHost(w, nil, err)
	}
}

// hostResults accepts one answer a host posts for a command it received. A
// duplicate answer is idempotent; an unknown or expired generation is refused.
func (s *Server) hostResults(w http.ResponseWriter, r *http.Request) {
	var frame model.HostResultFrame
	if err := decode(w, r, &frame); err != nil {
		replyHost(w, nil, err)
		return
	}
	if err := s.Hosts.Deliver(r.PathValue("host_id"), frame); err != nil {
		replyHost(w, nil, err)
		return
	}
	replyHost(w, map[string]any{"ok": true}, nil)
}
