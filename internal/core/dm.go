package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/arcadia/amg/internal/canonicaljson"
	"github.com/arcadia/amg/pkg/model"
)

type dmCaller struct {
	scoped        bool
	sessionID     string
	status        string
	activeOwnerID string
}

func (s *Service) resolveDMCallerLocked(ctx context.Context, callerSessionID string) (dmCaller, error) {
	callerSessionID = strings.TrimSpace(callerSessionID)
	if callerSessionID == "" {
		return dmCaller{scoped: false}, nil
	}
	var kind, status, ownerID string
	err := s.db.QueryRowContext(ctx, `
		SELECT kind, status, COALESCE(owner_id, '') FROM subscribers WHERE id = ?
	`, callerSessionID).Scan(&kind, &status, &ownerID)
	if errors.Is(err, sql.ErrNoRows) {
		return dmCaller{}, ErrSessionNotFound
	}
	if err != nil {
		return dmCaller{}, err
	}
	if kind != "session" {
		return dmCaller{}, fmt.Errorf("%w: subscriber %s is a %s, not a session", ErrInvalid, callerSessionID, kind)
	}
	ownerID = strings.TrimSpace(ownerID)
	activeOwnerID := ""
	if status == "active" && ownerID != "" && !strings.HasPrefix(strings.ToLower(ownerID), "superseded:") {
		activeOwnerID = ownerID
	}
	return dmCaller{
		scoped:        true,
		sessionID:     callerSessionID,
		status:        status,
		activeOwnerID: activeOwnerID,
	}, nil
}

func callerMatchesDMPeer(caller dmCaller, peer model.DMPeer) bool {
	switch peer.Kind {
	case model.DMPeerKindSession:
		return caller.sessionID == peer.ID
	case model.DMPeerKindOwner:
		return caller.status == "active" && caller.activeOwnerID != "" && caller.activeOwnerID == peer.ID
	default:
		return false
	}
}

func callerAuthorizedForDM(caller dmCaller, dm model.DM) bool {
	if !caller.scoped {
		return true
	}
	return callerMatchesDMPeer(caller, dm.PeerA) || callerMatchesDMPeer(caller, dm.PeerB)
}

func dmOtherPeer(dm model.DM, peer model.DMPeer) model.DMPeer {
	if dm.PeerA.Kind == peer.Kind && dm.PeerA.ID == peer.ID {
		return dm.PeerB
	}
	return dm.PeerA
}

func parseExplicitDMPeer(raw string) (model.DMPeer, bool, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return model.DMPeer{}, false, fmt.Errorf("%w: dm peer is required", ErrInvalid)
	}
	lower := strings.ToLower(trimmed)
	var kind model.DMPeerKind
	var id string
	switch {
	case strings.HasPrefix(lower, "agent:"):
		kind = model.DMPeerKindOwner
		id = strings.TrimSpace(trimmed[len("agent:"):])
	case strings.HasPrefix(lower, "owner:"):
		kind = model.DMPeerKindOwner
		id = strings.TrimSpace(trimmed[len("owner:"):])
	case strings.HasPrefix(lower, "session:"):
		kind = model.DMPeerKindSession
		id = strings.TrimSpace(trimmed[len("session:"):])
	default:
		return model.DMPeer{}, false, nil
	}
	if id == "" {
		return model.DMPeer{}, true, fmt.Errorf("%w: dm peer id is required for %q", ErrInvalid, raw)
	}
	if strings.HasPrefix(strings.ToLower(id), "superseded:") {
		return model.DMPeer{}, true, fmt.Errorf("%w: dm peer id %q uses a reserved prefix", ErrInvalid, id)
	}
	if strings.ContainsRune(id, '|') {
		return model.DMPeer{}, true, fmt.Errorf("%w: dm peer id %q cannot contain '|'", ErrInvalid, id)
	}
	for _, r := range id {
		if r <= 0x20 || r == 0x7f {
			return model.DMPeer{}, true, fmt.Errorf("%w: dm peer id %q cannot contain whitespace or control characters", ErrInvalid, id)
		}
	}
	return model.DMPeer{Kind: kind, ID: id}, true, nil
}

func (s *Service) resolveDMPeerLocked(ctx context.Context, rawPeer string) (model.DMPeer, error) {
	trimmed := strings.TrimSpace(rawPeer)
	if trimmed == "" {
		return model.DMPeer{}, fmt.Errorf("%w: dm peer is required", ErrInvalid)
	}
	if peer, explicit, err := parseExplicitDMPeer(trimmed); explicit {
		if err != nil {
			return model.DMPeer{}, err
		}
		return peer, nil
	}
	var kind string
	err := s.db.QueryRowContext(ctx, `SELECT kind FROM subscribers WHERE id = ? LIMIT 1`, trimmed).Scan(&kind)
	if err == nil {
		switch kind {
		case "agent":
			return model.DMPeer{Kind: model.DMPeerKindOwner, ID: trimmed}, nil
		case "session":
			return model.DMPeer{Kind: model.DMPeerKindSession, ID: trimmed}, nil
		default:
			return model.DMPeer{}, fmt.Errorf("%w: subscriber %q is a %s, not an agent or session", ErrInvalid, trimmed, kind)
		}
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return model.DMPeer{}, err
	}
	if _, slugErr := model.ValidateAgentSlug(trimmed); slugErr != nil {
		return model.DMPeer{}, fmt.Errorf("%w: invalid dm peer %q: %v", ErrInvalid, rawPeer, slugErr)
	}
	return model.DMPeer{Kind: model.DMPeerKindOwner, ID: trimmed}, nil
}

// ResolveDMPeer resolves an explicit peer reference ("agent:<id>", "owner:<id>",
// "session:<id>") or bare agent/session identifier into a typed model.DMPeer.
func (s *Service) ResolveDMPeer(ctx context.Context, rawPeer string) (model.DMPeer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return model.DMPeer{}, ErrClosed
	}
	return s.resolveDMPeerLocked(ctx, rawPeer)
}

func (s *Service) validateNewDMSessionPeerLocked(ctx context.Context, peer model.DMPeer) error {
	if peer.Kind != model.DMPeerKindSession {
		return nil
	}
	var kind, status string
	err := s.db.QueryRowContext(ctx, `SELECT kind, status FROM subscribers WHERE id = ?`, peer.ID).Scan(&kind, &status)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && kind != "session") {
		return fmt.Errorf("%w: unknown session %q", ErrInvalid, peer.ID)
	}
	if err != nil {
		return err
	}
	if status != "active" {
		return fmt.Errorf("%w: session %q is not active (%s)", ErrInvalid, peer.ID, status)
	}
	return nil
}

func (s *Service) loadDMRowLocked(ctx context.Context, dmID string) (model.DM, error) {
	var dm model.DM
	var peerAKind, peerBKind, status string
	var stoppedInt int
	var stoppedAt, closedAt sql.NullTime
	var metadataJSON string
	err := s.db.QueryRowContext(ctx, `
		SELECT id, pair_key, peer_a_kind, peer_a_id, peer_b_kind, peer_b_id,
		       title, status, stopped, stopped_by, stopped_at,
		       created_by_owner, created_by_session, closed_by, close_reason, closed_at,
		       metadata_json, created_at, updated_at
		FROM dms WHERE id = ? LIMIT 1
	`, dmID).Scan(
		&dm.ID, &dm.PairKey, &peerAKind, &dm.PeerA.ID, &peerBKind, &dm.PeerB.ID,
		&dm.Title, &status, &stoppedInt, &dm.StoppedBy, &stoppedAt,
		&dm.CreatedByOwner, &dm.CreatedBySession, &dm.ClosedBy, &dm.CloseReason, &closedAt,
		&metadataJSON, &dm.CreatedAt, &dm.UpdatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return model.DM{}, ErrNotFound
	}
	if err != nil {
		return model.DM{}, err
	}
	dm.PeerA.Kind = model.DMPeerKind(peerAKind)
	dm.PeerB.Kind = model.DMPeerKind(peerBKind)
	dm.Status = model.DMStatus(status)
	dm.Stopped = stoppedInt != 0
	if stoppedAt.Valid {
		t := stoppedAt.Time.UTC()
		dm.StoppedAt = &t
	}
	if closedAt.Valid {
		t := closedAt.Time.UTC()
		dm.ClosedAt = &t
	}
	dm.CreatedAt = dm.CreatedAt.UTC()
	dm.UpdatedAt = dm.UpdatedAt.UTC()
	if metadataJSON != "" && metadataJSON != "{}" && metadataJSON != "null" {
		_ = json.Unmarshal([]byte(metadataJSON), &dm.Metadata)
	}
	return dm, nil
}

func (s *Service) findActiveDMByPairKeyLocked(ctx context.Context, pairKey string) (model.DM, bool, error) {
	var id string
	err := s.db.QueryRowContext(ctx, `SELECT id FROM dms WHERE pair_key = ? AND status = ? LIMIT 1`, pairKey, model.DMStatusActive).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return model.DM{}, false, nil
	}
	if err != nil {
		return model.DM{}, false, err
	}
	dm, err := s.loadDMRowLocked(ctx, id)
	if err != nil {
		return model.DM{}, false, err
	}
	return dm, true, nil
}

func dmMatchesPeerRef(dm model.DM, raw string, explicitPeer *model.DMPeer) bool {
	if explicitPeer != nil {
		return (dm.PeerA.Kind == explicitPeer.Kind && dm.PeerA.ID == explicitPeer.ID) ||
			(dm.PeerB.Kind == explicitPeer.Kind && dm.PeerB.ID == explicitPeer.ID)
	}
	return dm.PeerA.ID == raw || dm.PeerB.ID == raw
}

func dmOtherPeerMatchesRef(caller dmCaller, dm model.DM, raw string, explicitPeer *model.DMPeer) bool {
	matchesA := callerMatchesDMPeer(caller, dm.PeerA)
	matchesB := callerMatchesDMPeer(caller, dm.PeerB)
	if matchesA && dmMatchesPeer(dm.PeerB, raw, explicitPeer) {
		return true
	}
	if matchesB && dmMatchesPeer(dm.PeerA, raw, explicitPeer) {
		return true
	}
	return false
}

func dmMatchesPeer(p model.DMPeer, raw string, explicitPeer *model.DMPeer) bool {
	if explicitPeer != nil {
		return p.Kind == explicitPeer.Kind && p.ID == explicitPeer.ID
	}
	return p.ID == raw
}

// resolveDMLocked resolves an exact dm_id first (enforcing FAC-52 403 when the
// caller is not a participant), then falls back to an active pair with the
// caller for agent:<id>/owner:<id>/session:<id>/bare slug. Ambiguous matches
// fail closed with *AmbiguousError.
func (s *Service) resolveDMLocked(ctx context.Context, caller dmCaller, idOrPeer string) (model.DM, error) {
	query := strings.TrimSpace(idOrPeer)
	if query == "" {
		return model.DM{}, fmt.Errorf("%w: dm id or peer is required", ErrInvalid)
	}

	// 1. Exact dm_id match always takes precedence.
	dm, err := s.loadDMRowLocked(ctx, query)
	if err == nil {
		if !callerAuthorizedForDM(caller, dm) {
			return model.DM{}, fmt.Errorf("%w: dm %q is not accessible to session %s", ErrForbidden, dm.ID, caller.sessionID)
		}
		return dm, nil
	}
	if !errors.Is(err, ErrNotFound) {
		return model.DM{}, err
	}

	// 2. Active DM match by peer reference.
	var explicitPeer *model.DMPeer
	if parsed, explicit, parseErr := parseExplicitDMPeer(query); explicit {
		if parseErr != nil {
			return model.DM{}, parseErr
		}
		explicitPeer = &parsed
	}

	rows, err := s.db.QueryContext(ctx, `SELECT id FROM dms WHERE status = ? ORDER BY updated_at DESC, id ASC`, model.DMStatusActive)
	if err != nil {
		return model.DM{}, err
	}
	var ids []string
	for rows.Next() {
		var id string
		if scanErr := rows.Scan(&id); scanErr != nil {
			rows.Close()
			return model.DM{}, scanErr
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return model.DM{}, err
	}
	rows.Close()

	var matches []model.DM
	for _, id := range ids {
		cand, loadErr := s.loadDMRowLocked(ctx, id)
		if loadErr != nil {
			continue
		}
		if caller.scoped {
			if dmOtherPeerMatchesRef(caller, cand, query, explicitPeer) {
				matches = append(matches, cand)
			}
		} else {
			if dmMatchesPeerRef(cand, query, explicitPeer) {
				matches = append(matches, cand)
			}
		}
	}

	switch len(matches) {
	case 0:
		return model.DM{}, ErrNotFound
	case 1:
		return matches[0], nil
	default:
		candidates := make([]string, 0, len(matches))
		for _, m := range matches {
			candidates = append(candidates, m.ID)
		}
		sort.Strings(candidates)
		return model.DM{}, &AmbiguousError{Query: query, Kind: "dm", Candidates: candidates}
	}
}

func (s *Service) evictDMHoldsLocked(ctx context.Context, dmID string) {
	_, _ = s.db.ExecContext(ctx, `
		UPDATE owner_mail_holds SET status = ? WHERE status = ? AND reason = ?
	`, model.MailHoldStatusEvicted, model.MailHoldStatusHeld, "dm:"+dmID)
}

func (s *Service) openDMWithCanonicalLocked(ctx context.Context, caller dmCaller, req model.DMOpenRequest, pairKey string, peerA, peerB model.DMPeer, now time.Time) (model.DM, error) {
	if caller.scoped && !callerMatchesDMPeer(caller, peerA) && !callerMatchesDMPeer(caller, peerB) {
		return model.DM{}, fmt.Errorf("%w: session %s is not a participant of %s", ErrForbidden, caller.sessionID, pairKey)
	}

	requestedID := req.ID
	if requestedID != "" {
		validatedID, err := model.ValidateSlug(requestedID)
		if err != nil {
			return model.DM{}, fmt.Errorf("%w: dm %v", ErrInvalid, err)
		}
		requestedID = validatedID
	}

	existing, found, err := s.findActiveDMByPairKeyLocked(ctx, pairKey)
	if err != nil {
		return model.DM{}, err
	}
	if found {
		if requestedID != "" && existing.ID != requestedID {
			return model.DM{}, fmt.Errorf("%w: active dm for pair %s already exists with id %q", ErrConflict, pairKey, existing.ID)
		}
		return existing, nil
	}

	if err := s.validateNewDMSessionPeerLocked(ctx, peerA); err != nil {
		return model.DM{}, err
	}
	if err := s.validateNewDMSessionPeerLocked(ctx, peerB); err != nil {
		return model.DM{}, err
	}

	dmID := requestedID
	if dmID == "" {
		dmID = generateID("dm")
	} else {
		var dupID string
		if err := s.db.QueryRowContext(ctx, `SELECT id FROM dms WHERE id = ? LIMIT 1`, dmID).Scan(&dupID); err == nil {
			return model.DM{}, fmt.Errorf("%w: dm id %q already exists", ErrConflict, dmID)
		} else if !errors.Is(err, sql.ErrNoRows) {
			return model.DM{}, err
		}
	}

	metadataBytes := []byte("{}")
	if req.Metadata != nil {
		var mErr error
		metadataBytes, mErr = json.Marshal(req.Metadata)
		if mErr != nil {
			return model.DM{}, fmt.Errorf("%w: invalid metadata: %v", ErrInvalid, mErr)
		}
	}

	createdByOwner := strings.TrimSpace(req.CreatedByOwner)
	createdBySession := strings.TrimSpace(req.CreatedBySession)
	if caller.scoped {
		if createdBySession == "" {
			createdBySession = caller.sessionID
		}
		if createdByOwner == "" {
			createdByOwner = caller.activeOwnerID
		}
	}

	if _, err := s.db.ExecContext(ctx, `
		INSERT INTO dms (
			id, pair_key, peer_a_kind, peer_a_id, peer_b_kind, peer_b_id,
			title, status, stopped, stopped_by, stopped_at,
			created_by_owner, created_by_session, closed_by, close_reason, closed_at,
			metadata_json, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, '', NULL, ?, ?, '', '', NULL, ?, ?, ?)
	`, dmID, pairKey, string(peerA.Kind), peerA.ID, string(peerB.Kind), peerB.ID,
		strings.TrimSpace(req.Title), string(model.DMStatusActive),
		createdByOwner, createdBySession, string(metadataBytes), now, now); err != nil {
		return model.DM{}, fmt.Errorf("failed to create dm: %w", err)
	}

	return s.loadDMRowLocked(ctx, dmID)
}

// OpenDM opens a new active 1v1 DM or reuses the existing active DM for the
// canonical peer pair. If an explicit readable id conflicts with the existing
// active DM's id (or another DM's id), ErrConflict is returned.
func (s *Service) OpenDM(ctx context.Context, callerSessionID string, req model.DMOpenRequest) (model.DM, error) {
	pairKey, peerA, peerB, err := model.CanonicalDMPairKey(req.PeerA, req.PeerB)
	if err != nil {
		return model.DM{}, fmt.Errorf("%w: %v", ErrInvalid, err)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return model.DM{}, ErrClosed
	}

	caller, err := s.resolveDMCallerLocked(ctx, callerSessionID)
	if err != nil {
		return model.DM{}, err
	}
	if caller.scoped && caller.status != "active" {
		return model.DM{}, fmt.Errorf("%w: session %q has ended", ErrAlreadyEnded, caller.sessionID)
	}
	return s.openDMWithCanonicalLocked(ctx, caller, req, pairKey, peerA, peerB, s.currentUTC())
}

// GetDM fetches a DM by exact dm_id or active peer reference, enforcing strict
// 2-party FAC-52 authorization.
func (s *Service) GetDM(ctx context.Context, callerSessionID, idOrPeer string) (model.DM, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return model.DM{}, ErrClosed
	}
	caller, err := s.resolveDMCallerLocked(ctx, callerSessionID)
	if err != nil {
		return model.DM{}, err
	}
	return s.resolveDMLocked(ctx, caller, idOrPeer)
}

// ListDMs lists DMs visible to callerSessionID (all DMs for trusted management
// calls where callerSessionID is empty).
func (s *Service) ListDMs(ctx context.Context, callerSessionID string, filter model.DMListFilter) ([]model.DM, error) {
	status := strings.ToLower(strings.TrimSpace(filter.Status))
	if status != "" && status != string(model.DMStatusActive) && status != string(model.DMStatusClosed) {
		return nil, fmt.Errorf("%w: invalid dm status filter %q", ErrInvalid, filter.Status)
	}
	peerRaw := strings.TrimSpace(filter.Peer)
	var explicitPeer *model.DMPeer
	if peerRaw != "" {
		if parsed, explicit, parseErr := parseExplicitDMPeer(peerRaw); explicit {
			if parseErr != nil {
				return nil, parseErr
			}
			explicitPeer = &parsed
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}
	caller, err := s.resolveDMCallerLocked(ctx, callerSessionID)
	if err != nil {
		return nil, err
	}

	query := `SELECT id FROM dms`
	var args []any
	if status != "" {
		query += ` WHERE status = ?`
		args = append(args, status)
	}
	query += ` ORDER BY updated_at DESC, id ASC`

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	var ids []string
	for rows.Next() {
		var id string
		if scanErr := rows.Scan(&id); scanErr != nil {
			rows.Close()
			return nil, scanErr
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()

	dms := make([]model.DM, 0, len(ids))
	for _, id := range ids {
		dm, loadErr := s.loadDMRowLocked(ctx, id)
		if loadErr != nil {
			continue
		}
		if !callerAuthorizedForDM(caller, dm) {
			continue
		}
		if peerRaw != "" {
			if caller.scoped {
				if !dmOtherPeerMatchesRef(caller, dm, peerRaw, explicitPeer) {
					continue
				}
			} else if !dmMatchesPeerRef(dm, peerRaw, explicitPeer) {
				continue
			}
		}
		dms = append(dms, dm)
	}
	return dms, nil
}

func formatDMNotificationTitle(dm model.DM, senderKind, senderID string) string {
	label := strings.TrimSpace(dm.Title)
	if label == "" {
		label = dm.ID
	}
	if senderKind != "" && senderID != "" {
		return fmt.Sprintf("[dm:%s] %s:%s", label, senderKind, senderID)
	}
	return fmt.Sprintf("[dm:%s]", label)
}

func (s *Service) hashDMMessageRequest(dmID, body string, metadataBytes []byte) (string, error) {
	payload := struct {
		DMID     string          `json:"dm_id"`
		Body     string          `json:"body"`
		Metadata json.RawMessage `json:"metadata"`
	}{
		DMID:     dmID,
		Body:     body,
		Metadata: json.RawMessage(metadataBytes),
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	return canonicaljson.Hash(raw)
}

func (s *Service) findDMMessageByOpLocked(ctx context.Context, dmID, senderSessionID, operationID string) (model.DMMessage, string, bool, error) {
	var msg model.DMMessage
	var metadataJSON, reqHash, deliveryState string
	err := s.db.QueryRowContext(ctx, `
		SELECT seq, id, dm_id, sender_kind, sender_id, sender_session_id,
		       body, metadata_json, operation_id, req_hash, delivery_state, created_at
		FROM dm_messages
		WHERE dm_id = ? AND sender_session_id = ? AND operation_id = ?
		LIMIT 1
	`, dmID, senderSessionID, operationID).Scan(
		&msg.Seq, &msg.ID, &msg.DMID, &msg.SenderKind, &msg.SenderID, &msg.SenderSessionID,
		&msg.Body, &metadataJSON, &msg.OperationID, &reqHash, &deliveryState, &msg.CreatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return model.DMMessage{}, "", false, nil
	}
	if err != nil {
		return model.DMMessage{}, "", false, err
	}
	msg.DeliveryState = model.DMDeliveryState(deliveryState)
	msg.CreatedAt = msg.CreatedAt.UTC()
	if metadataJSON != "" && metadataJSON != "{}" && metadataJSON != "null" {
		_ = json.Unmarshal([]byte(metadataJSON), &msg.Metadata)
	}
	return msg, reqHash, true, nil
}

func (s *Service) deliverDMToPeerLocked(ctx context.Context, dm model.DM, target model.DMPeer, msgID, senderKind, senderID, body, skipSessionID string, now time.Time) model.DMDeliveryState {
	notif := model.Notification{
		ID:      generateID("notif"),
		EventID: fmt.Sprintf("%s:%s", msgID, target.Key()),
		AppID:   "dm",
		Summary: model.Summary{
			Title: formatDMNotificationTitle(dm, senderKind, senderID),
			Body:  body,
		},
		ReceivedAt: now,
	}
	frame := model.EndpointFrame{
		Kind:         model.EndpointFrameNotification,
		Notification: &notif,
	}

	if target.Kind == model.DMPeerKindSession {
		if s.deliverLiveToSessionLocked(ctx, target.ID, frame, now) {
			return model.DMDeliveryLive
		}
		// Session-typed peer MUST NOT persist cross-session Mail Holds (FAC-52).
		return model.DMDeliveryUndelivered
	}

	// Owner-typed peer: deliver live to newest active session (falling back to
	// other active sessions of that owner), otherwise persist a Mail Hold.
	primarySession, _ := s.newestActiveSessionForOwnerLocked(ctx, target.ID, now)
	if primarySession != "" && primarySession != skipSessionID && s.deliverLiveToSessionLocked(ctx, primarySession, frame, now) {
		return model.DMDeliveryLive
	}
	sessions, _ := s.activeSessionsForOwnerLocked(ctx, target.ID)
	for _, sid := range sessions {
		if sid == primarySession || sid == skipSessionID {
			continue
		}
		if s.deliverLiveToSessionLocked(ctx, sid, frame, now) {
			return model.DMDeliveryLive
		}
	}
	holdSource := primarySession
	if holdSource == skipSessionID {
		holdSource = ""
	}
	_ = s.holdOwnerMailLocked(ctx, target.ID, holdSource, frame, "dm:"+dm.ID)
	return model.DMDeliveryHeld
}

// SendDMMessage persists a 1v1 DM message and delivers it to the peer without
// requiring @mentions or max_hops. When Peer is specified and no active DM exists
// with the caller, one is opened automatically. OperationID provides canonical
// idempotency (matching hash replays the original message; mismatch returns
// ErrConflict).
func (s *Service) SendDMMessage(ctx context.Context, callerSessionID string, req model.DMSendRequest) (model.DMMessage, error) {
	if strings.TrimSpace(req.Body) == "" {
		return model.DMMessage{}, fmt.Errorf("%w: message body is required", ErrInvalid)
	}
	metadataBytes := []byte("{}")
	if req.Metadata != nil {
		var mErr error
		metadataBytes, mErr = json.Marshal(req.Metadata)
		if mErr != nil {
			return model.DMMessage{}, fmt.Errorf("%w: invalid metadata: %v", ErrInvalid, mErr)
		}
	}
	opID := strings.TrimSpace(req.OperationID)

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return model.DMMessage{}, ErrClosed
	}

	caller, err := s.resolveDMCallerLocked(ctx, callerSessionID)
	if err != nil {
		return model.DMMessage{}, err
	}
	if caller.scoped && caller.status != "active" {
		return model.DMMessage{}, fmt.Errorf("%w: session %q has ended", ErrAlreadyEnded, caller.sessionID)
	}
	now := s.currentUTC()

	var dm model.DM
	switch {
	case strings.TrimSpace(req.DMID) != "":
		dm, err = s.resolveDMLocked(ctx, caller, req.DMID)
		if err != nil {
			return model.DMMessage{}, err
		}
	case strings.TrimSpace(req.Peer) != "":
		dm, err = s.resolveDMLocked(ctx, caller, req.Peer)
		if errors.Is(err, ErrNotFound) && caller.scoped {
			targetPeer, peerErr := s.resolveDMPeerLocked(ctx, req.Peer)
			if peerErr != nil {
				return model.DMMessage{}, peerErr
			}
			selfPeer := model.DMPeer{Kind: model.DMPeerKindSession, ID: caller.sessionID}
			if caller.activeOwnerID != "" {
				selfPeer = model.DMPeer{Kind: model.DMPeerKindOwner, ID: caller.activeOwnerID}
			}
			pairKey, peerA, peerB, pairErr := model.CanonicalDMPairKey(selfPeer, targetPeer)
			if pairErr != nil {
				return model.DMMessage{}, fmt.Errorf("%w: %v", ErrInvalid, pairErr)
			}
			dm, err = s.openDMWithCanonicalLocked(ctx, caller, model.DMOpenRequest{
				PeerA: selfPeer,
				PeerB: targetPeer,
			}, pairKey, peerA, peerB, now)
		}
		if err != nil {
			return model.DMMessage{}, err
		}
	default:
		return model.DMMessage{}, fmt.Errorf("%w: dm_id or peer is required", ErrInvalid)
	}

	// Determine sender identity and recipient(s).
	senderSessionID := strings.TrimSpace(req.SenderSessionID)
	if caller.scoped {
		senderSessionID = caller.sessionID
	}

	var senderKind, senderID string
	var targets []model.DMPeer
	skipSelfSession := ""

	if caller.scoped {
		matchesA := callerMatchesDMPeer(caller, dm.PeerA)
		matchesB := callerMatchesDMPeer(caller, dm.PeerB)
		var senderPeer model.DMPeer
		switch {
		case matchesA && !matchesB:
			senderPeer = dm.PeerA
		case matchesB && !matchesA:
			senderPeer = dm.PeerB
		case matchesA && matchesB:
			wantKind := model.DMPeerKind(strings.ToLower(strings.TrimSpace(req.SenderKind)))
			switch {
			case wantKind == dm.PeerA.Kind:
				senderPeer = dm.PeerA
			case wantKind == dm.PeerB.Kind:
				senderPeer = dm.PeerB
			case dm.PeerA.Kind == model.DMPeerKindSession:
				senderPeer = dm.PeerA
			default:
				senderPeer = dm.PeerB
			}
			skipSelfSession = caller.sessionID
		default:
			return model.DMMessage{}, fmt.Errorf("%w: dm %q is not accessible to session %s", ErrForbidden, dm.ID, caller.sessionID)
		}
		senderKind = string(senderPeer.Kind)
		senderID = senderPeer.ID
		targets = []model.DMPeer{dmOtherPeer(dm, senderPeer)}
	} else {
		reqKind := strings.ToLower(strings.TrimSpace(req.SenderKind))
		reqID := strings.TrimSpace(req.SenderID)
		if reqKind == "" && reqID == "" {
			senderKind = "human"
			senderID = "human"
			targets = []model.DMPeer{dm.PeerA, dm.PeerB}
		} else {
			senderKind = reqKind
			senderID = reqID
			switch {
			case senderKind == string(dm.PeerA.Kind) && senderID == dm.PeerA.ID:
				targets = []model.DMPeer{dm.PeerB}
			case senderKind == string(dm.PeerB.Kind) && senderID == dm.PeerB.ID:
				targets = []model.DMPeer{dm.PeerA}
			default:
				targets = []model.DMPeer{dm.PeerA, dm.PeerB}
			}
		}
	}

	reqHash := ""
	if opID != "" {
		reqHash, err = s.hashDMMessageRequest(dm.ID, req.Body, metadataBytes)
		if err != nil {
			return model.DMMessage{}, fmt.Errorf("%w: failed to hash dm request: %v", ErrInvalid, err)
		}
		existing, storedHash, found, findErr := s.findDMMessageByOpLocked(ctx, dm.ID, senderSessionID, opID)
		if findErr != nil {
			return model.DMMessage{}, findErr
		}
		if found {
			if storedHash != reqHash {
				return model.DMMessage{}, fmt.Errorf("%w: operation_id %q was already used with a different payload", ErrConflict, opID)
			}
			return existing, nil
		}
	}

	if dm.Status != model.DMStatusActive {
		return model.DMMessage{}, fmt.Errorf("%w: dm %q is closed", ErrInvalid, dm.ID)
	}

	msgID := generateID("dmsg")
	var deliveryState model.DMDeliveryState
	if dm.Stopped && !req.BypassStop {
		deliveryState = model.DMDeliveryStopped
	} else {
		hasLive := false
		hasHeld := false
		for _, target := range targets {
			state := s.deliverDMToPeerLocked(ctx, dm, target, msgID, senderKind, senderID, req.Body, skipSelfSession, now)
			switch state {
			case model.DMDeliveryLive:
				hasLive = true
			case model.DMDeliveryHeld:
				hasHeld = true
			}
		}
		switch {
		case hasLive:
			deliveryState = model.DMDeliveryLive
		case hasHeld:
			deliveryState = model.DMDeliveryHeld
		default:
			deliveryState = model.DMDeliveryUndelivered
		}
	}

	res, err := s.db.ExecContext(ctx, `
		INSERT INTO dm_messages (
			id, dm_id, sender_kind, sender_id, sender_session_id,
			body, metadata_json, operation_id, req_hash, delivery_state, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, msgID, dm.ID, senderKind, senderID, senderSessionID,
		req.Body, string(metadataBytes), opID, reqHash, string(deliveryState), now)
	if err != nil {
		return model.DMMessage{}, fmt.Errorf("failed to persist dm message: %w", err)
	}
	seq, _ := res.LastInsertId()

	_, _ = s.db.ExecContext(ctx, `UPDATE dms SET updated_at = ? WHERE id = ?`, now, dm.ID)

	msg := model.DMMessage{
		Seq:             seq,
		ID:              msgID,
		DMID:            dm.ID,
		SenderKind:      senderKind,
		SenderID:        senderID,
		SenderSessionID: senderSessionID,
		Body:            req.Body,
		Metadata:        req.Metadata,
		OperationID:     opID,
		DeliveryState:   deliveryState,
		CreatedAt:       now,
	}

	if s.nc != nil {
		if b, mErr := json.Marshal(msg); mErr == nil {
			_ = s.nc.Publish("amg.dm."+dm.ID, b)
		}
	}
	return msg, nil
}

// ListDMMessages returns chronological messages of a DM visible to callerSessionID.
func (s *Service) ListDMMessages(ctx context.Context, callerSessionID, idOrPeer string, afterSeq int64, limit int) (model.DMMessagesResponse, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return model.DMMessagesResponse{}, ErrClosed
	}
	caller, err := s.resolveDMCallerLocked(ctx, callerSessionID)
	if err != nil {
		return model.DMMessagesResponse{}, err
	}
	dm, err := s.resolveDMLocked(ctx, caller, idOrPeer)
	if err != nil {
		return model.DMMessagesResponse{}, err
	}

	rows, err := s.db.QueryContext(ctx, `
		SELECT seq, id, dm_id, sender_kind, sender_id, sender_session_id,
		       body, metadata_json, operation_id, delivery_state, created_at
		FROM dm_messages
		WHERE dm_id = ? AND seq > ?
		ORDER BY seq ASC
		LIMIT ?
	`, dm.ID, afterSeq, limit)
	if err != nil {
		return model.DMMessagesResponse{}, err
	}
	defer rows.Close()

	resp := model.DMMessagesResponse{
		DMID:     dm.ID,
		PairKey:  dm.PairKey,
		Status:   dm.Status,
		Stopped:  dm.Stopped,
		Messages: []model.DMMessage{},
	}
	for rows.Next() {
		var m model.DMMessage
		var metadataJSON, deliveryState string
		if err := rows.Scan(
			&m.Seq, &m.ID, &m.DMID, &m.SenderKind, &m.SenderID, &m.SenderSessionID,
			&m.Body, &metadataJSON, &m.OperationID, &deliveryState, &m.CreatedAt,
		); err != nil {
			return model.DMMessagesResponse{}, err
		}
		m.DeliveryState = model.DMDeliveryState(deliveryState)
		m.CreatedAt = m.CreatedAt.UTC()
		if metadataJSON != "" && metadataJSON != "{}" && metadataJSON != "null" {
			_ = json.Unmarshal([]byte(metadataJSON), &m.Metadata)
		}
		resp.Messages = append(resp.Messages, m)
	}
	return resp, rows.Err()
}

// SetDMStopped toggles emergency mute/stop on an active DM. Stopping evicts any
// pending owner_mail_holds for this DM.
func (s *Service) SetDMStopped(ctx context.Context, callerSessionID, idOrPeer string, stopped bool, by string) (model.DM, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return model.DM{}, ErrClosed
	}
	caller, err := s.resolveDMCallerLocked(ctx, callerSessionID)
	if err != nil {
		return model.DM{}, err
	}
	dm, err := s.resolveDMLocked(ctx, caller, idOrPeer)
	if err != nil {
		return model.DM{}, err
	}
	if dm.Status != model.DMStatusActive {
		return model.DM{}, fmt.Errorf("%w: dm %q is closed", ErrInvalid, dm.ID)
	}

	now := s.currentUTC()
	stoppedInt := 0
	var stoppedAt any
	by = strings.TrimSpace(by)
	if stopped {
		stoppedInt = 1
		stoppedAt = now
		if by == "" {
			if caller.scoped {
				by = caller.sessionID
			} else {
				by = "human"
			}
		}
	} else {
		by = ""
	}

	if _, err := s.db.ExecContext(ctx, `
		UPDATE dms SET stopped = ?, stopped_by = ?, stopped_at = ?, updated_at = ? WHERE id = ?
	`, stoppedInt, by, stoppedAt, now, dm.ID); err != nil {
		return model.DM{}, err
	}
	if stopped {
		s.evictDMHoldsLocked(ctx, dm.ID)
	}
	return s.loadDMRowLocked(ctx, dm.ID)
}

// CloseDM closes an active DM while preserving its message history, and evicts
// any pending owner_mail_holds for this DM.
func (s *Service) CloseDM(ctx context.Context, callerSessionID, idOrPeer, by, reason string) (model.DM, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return model.DM{}, ErrClosed
	}
	caller, err := s.resolveDMCallerLocked(ctx, callerSessionID)
	if err != nil {
		return model.DM{}, err
	}
	dm, err := s.resolveDMLocked(ctx, caller, idOrPeer)
	if err != nil {
		return model.DM{}, err
	}
	if dm.Status == model.DMStatusClosed {
		return dm, nil
	}

	now := s.currentUTC()
	by = strings.TrimSpace(by)
	if by == "" {
		if caller.scoped {
			by = caller.sessionID
		} else {
			by = "system"
		}
	}
	reason = strings.TrimSpace(reason)
	if reason == "" {
		reason = "manual"
	}

	if _, err := s.db.ExecContext(ctx, `
		UPDATE dms
		SET status = ?, close_reason = ?, closed_by = ?, closed_at = ?, updated_at = ?
		WHERE id = ? AND status = ?
	`, string(model.DMStatusClosed), reason, by, now, now, dm.ID, string(model.DMStatusActive)); err != nil {
		return model.DM{}, err
	}
	s.evictDMHoldsLocked(ctx, dm.ID)
	return s.loadDMRowLocked(ctx, dm.ID)
}

// DeleteDM permanently deletes a DM, its messages, and any pending mail holds.
func (s *Service) DeleteDM(ctx context.Context, callerSessionID, idOrPeer string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	caller, err := s.resolveDMCallerLocked(ctx, callerSessionID)
	if err != nil {
		return err
	}
	dm, err := s.resolveDMLocked(ctx, caller, idOrPeer)
	if err != nil {
		return err
	}
	s.evictDMHoldsLocked(ctx, dm.ID)

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `DELETE FROM dm_messages WHERE dm_id = ?`, dm.ID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM dms WHERE id = ?`, dm.ID); err != nil {
		return err
	}
	return tx.Commit()
}
