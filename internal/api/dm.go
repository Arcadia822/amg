package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/pkg/model"
)

func (s *Server) registerDMRoutes() {
	s.mux.HandleFunc("GET /api/v1/dms", s.handleListDMs)
	s.mux.HandleFunc("POST /api/v1/dms", s.handleOpenDM)
	s.mux.HandleFunc("GET /api/v1/dms/{id}", s.handleGetDM)
	s.mux.HandleFunc("DELETE /api/v1/dms/{id}", s.handleDeleteDM)
	s.mux.HandleFunc("GET /api/v1/dms/{id}/messages", s.handleListDMMessages)
	s.mux.HandleFunc("POST /api/v1/dms/{id}/messages", s.handleSendDMMessage)
	s.mux.HandleFunc("POST /api/v1/dms/{id}/stop", s.handleStopDM)
	s.mux.HandleFunc("POST /api/v1/dms/{id}/close", s.handleCloseDM)
}

func replyDMError(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(err, core.ErrNotFound) || errors.Is(err, core.ErrSessionNotFound) {
		replyErrorWithStatus(w, r, http.StatusNotFound, "not_found", false, "Check the DM ID or peer identifier and try again.", err)
		return
	}
	reply(w, r, nil, err)
}

func decodeOptional(w http.ResponseWriter, r *http.Request, v any) error {
	if r.Body == nil || r.Body == http.NoBody {
		return nil
	}
	r.Body = http.MaxBytesReader(w, r.Body, 8<<20)
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		return err
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil
	}
	d := json.NewDecoder(bytes.NewReader(trimmed))
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		return err
	}
	var extra any
	if err := d.Decode(&extra); err != io.EOF {
		return errors.New("body must contain one JSON value")
	}
	return nil
}

func callerDMPeer(sessionID string, sub model.Subscriber) model.DMPeer {
	ownerID := strings.TrimSpace(sub.OwnerID)
	if sub.Status == "active" && ownerID != "" && !strings.HasPrefix(strings.ToLower(ownerID), "superseded:") {
		return model.DMPeer{Kind: model.DMPeerKindOwner, ID: ownerID}
	}
	return model.DMPeer{Kind: model.DMPeerKindSession, ID: sessionID}
}

func (s *Server) parseDMPeerField(ctx context.Context, name string, raw json.RawMessage) (model.DMPeer, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return model.DMPeer{}, fmt.Errorf("%w: %s is required", core.ErrInvalid, name)
	}
	if trimmed[0] == '"' {
		var str string
		if err := json.Unmarshal(trimmed, &str); err != nil {
			return model.DMPeer{}, fmt.Errorf("%w: invalid %s: %v", core.ErrInvalid, name, err)
		}
		return s.Core.ResolveDMPeer(ctx, str)
	}
	if trimmed[0] == '{' {
		var peer model.DMPeer
		dec := json.NewDecoder(bytes.NewReader(trimmed))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&peer); err != nil {
			return model.DMPeer{}, fmt.Errorf("%w: invalid %s: %v", core.ErrInvalid, name, err)
		}
		var extra any
		if err := dec.Decode(&extra); err != io.EOF {
			return model.DMPeer{}, fmt.Errorf("%w: invalid %s: must be a single JSON object", core.ErrInvalid, name)
		}
		return peer, nil
	}
	return model.DMPeer{}, fmt.Errorf("%w: %s must be a peer string or {\"kind\",\"id\"} object", core.ErrInvalid, name)
}

func (s *Server) handleListDMs(w http.ResponseWriter, r *http.Request) {
	callerSessionID := strings.TrimSpace(model.AccessContextFrom(r.Context()).SessionID)
	dms, err := s.Core.ListDMs(r.Context(), callerSessionID, model.DMListFilter{
		Status: r.URL.Query().Get("status"),
		Peer:   r.URL.Query().Get("peer"),
	})
	if err != nil {
		replyDMError(w, r, err)
		return
	}
	if dms == nil {
		dms = []model.DM{}
	}
	reply(w, r, map[string]any{"dms": dms}, nil)
}

func (s *Server) handleOpenDM(w http.ResponseWriter, r *http.Request) {
	var p struct {
		ID       string          `json:"id"`
		Peer     string          `json:"peer"`
		PeerA    json.RawMessage `json:"peer_a"`
		PeerB    json.RawMessage `json:"peer_b"`
		Title    string          `json:"title"`
		Metadata map[string]any  `json:"metadata"`
	}
	if err := decode(w, r, &p); err != nil {
		reply(w, r, nil, err)
		return
	}

	callerSessionID := strings.TrimSpace(model.AccessContextFrom(r.Context()).SessionID)
	hasPeer := strings.TrimSpace(p.Peer) != ""
	hasPeerA := len(bytes.TrimSpace(p.PeerA)) > 0 && !bytes.Equal(bytes.TrimSpace(p.PeerA), []byte("null"))
	hasPeerB := len(bytes.TrimSpace(p.PeerB)) > 0 && !bytes.Equal(bytes.TrimSpace(p.PeerB), []byte("null"))

	var peerA, peerB model.DMPeer
	var err error
	switch {
	case hasPeer && (hasPeerA || hasPeerB):
		reply(w, r, nil, fmt.Errorf("%w: peer cannot be combined with peer_a or peer_b", core.ErrInvalid))
		return
	case hasPeer:
		if callerSessionID == "" {
			reply(w, r, nil, fmt.Errorf("%w: peer requires X-AMG-Session-ID; management callers must provide peer_a and peer_b", core.ErrInvalid))
			return
		}
		sub, subErr := s.Core.Subscriber(r.Context(), callerSessionID)
		if subErr != nil {
			if errors.Is(subErr, core.ErrNotFound) {
				replyDMError(w, r, core.ErrSessionNotFound)
				return
			}
			replyDMError(w, r, subErr)
			return
		}
		if sub.Kind != "session" {
			reply(w, r, nil, fmt.Errorf("%w: subscriber %s is a %s, not a session", core.ErrInvalid, callerSessionID, sub.Kind))
			return
		}
		peerA = callerDMPeer(callerSessionID, sub)
		peerB, err = s.Core.ResolveDMPeer(r.Context(), p.Peer)
		if err != nil {
			replyDMError(w, r, err)
			return
		}
	case hasPeerA && hasPeerB:
		peerA, err = s.parseDMPeerField(r.Context(), "peer_a", p.PeerA)
		if err != nil {
			replyDMError(w, r, err)
			return
		}
		peerB, err = s.parseDMPeerField(r.Context(), "peer_b", p.PeerB)
		if err != nil {
			replyDMError(w, r, err)
			return
		}
	default:
		reply(w, r, nil, fmt.Errorf("%w: provide peer (session-scoped) or both peer_a and peer_b", core.ErrInvalid))
		return
	}

	dm, err := s.Core.OpenDM(r.Context(), callerSessionID, model.DMOpenRequest{
		ID:       p.ID,
		PeerA:    peerA,
		PeerB:    peerB,
		Title:    p.Title,
		Metadata: p.Metadata,
	})
	if err != nil {
		replyDMError(w, r, err)
		return
	}
	reply(w, r, dm, nil)
}

func (s *Server) handleGetDM(w http.ResponseWriter, r *http.Request) {
	callerSessionID := strings.TrimSpace(model.AccessContextFrom(r.Context()).SessionID)
	dm, err := s.Core.GetDM(r.Context(), callerSessionID, r.PathValue("id"))
	if err != nil {
		replyDMError(w, r, err)
		return
	}
	reply(w, r, dm, nil)
}

func (s *Server) handleDeleteDM(w http.ResponseWriter, r *http.Request) {
	callerSessionID := strings.TrimSpace(model.AccessContextFrom(r.Context()).SessionID)
	if err := s.Core.DeleteDM(r.Context(), callerSessionID, r.PathValue("id")); err != nil {
		replyDMError(w, r, err)
		return
	}
	reply(w, r, map[string]any{"deleted": true}, nil)
}

func (s *Server) handleListDMMessages(w http.ResponseWriter, r *http.Request) {
	afterSeq := int64(0)
	if raw := r.URL.Query().Get("after_seq"); raw != "" {
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || n < 0 {
			reply(w, r, nil, errors.New("invalid after_seq"))
			return
		}
		afterSeq = n
	}
	limit := 50
	if raw := r.URL.Query().Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > 200 {
			reply(w, r, nil, errors.New("invalid limit"))
			return
		}
		limit = n
	}
	callerSessionID := strings.TrimSpace(model.AccessContextFrom(r.Context()).SessionID)
	res, err := s.Core.ListDMMessages(r.Context(), callerSessionID, r.PathValue("id"), afterSeq, limit)
	if err != nil {
		replyDMError(w, r, err)
		return
	}
	if res.Messages == nil {
		res.Messages = []model.DMMessage{}
	}
	reply(w, r, res, nil)
}

func (s *Server) handleSendDMMessage(w http.ResponseWriter, r *http.Request) {
	var p struct {
		Body        string         `json:"body"`
		Metadata    map[string]any `json:"metadata"`
		OperationID string         `json:"operation_id"`
	}
	if err := decode(w, r, &p); err != nil {
		reply(w, r, nil, err)
		return
	}
	access := model.AccessContextFrom(r.Context())
	callerSessionID := strings.TrimSpace(access.SessionID)
	opID := strings.TrimSpace(p.OperationID)
	if opID == "" {
		opID = strings.TrimSpace(access.OperationID)
	}

	target := r.PathValue("id")
	req := model.DMSendRequest{
		Body:        p.Body,
		Metadata:    p.Metadata,
		OperationID: opID,
	}
	if callerSessionID != "" {
		// SendDMMessage checks exact dm_id first and auto-opens if target is a readable peer.
		req.Peer = target
	} else {
		req.DMID = target
		req.SenderKind = "human"
	}

	msg, err := s.Core.SendDMMessage(r.Context(), callerSessionID, req)
	if err != nil {
		replyDMError(w, r, err)
		return
	}
	reply(w, r, msg, nil)
}

func (s *Server) handleStopDM(w http.ResponseWriter, r *http.Request) {
	var p struct {
		Stopped *bool  `json:"stopped"`
		By      string `json:"by"`
	}
	if err := decodeOptional(w, r, &p); err != nil {
		reply(w, r, nil, err)
		return
	}
	stopped := true
	if p.Stopped != nil {
		stopped = *p.Stopped
	}
	callerSessionID := strings.TrimSpace(model.AccessContextFrom(r.Context()).SessionID)
	dm, err := s.Core.SetDMStopped(r.Context(), callerSessionID, r.PathValue("id"), stopped, p.By)
	if err != nil {
		replyDMError(w, r, err)
		return
	}
	reply(w, r, dm, nil)
}

func (s *Server) handleCloseDM(w http.ResponseWriter, r *http.Request) {
	var p struct {
		Reason string `json:"reason"`
		By     string `json:"by"`
	}
	if err := decodeOptional(w, r, &p); err != nil {
		reply(w, r, nil, err)
		return
	}
	callerSessionID := strings.TrimSpace(model.AccessContextFrom(r.Context()).SessionID)
	dm, err := s.Core.CloseDM(r.Context(), callerSessionID, r.PathValue("id"), p.By, p.Reason)
	if err != nil {
		replyDMError(w, r, err)
		return
	}
	reply(w, r, dm, nil)
}
