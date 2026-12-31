package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/arcadia/amg/pkg/model"
)

const maxGroupHopsCap = 100

var (
	reGroupHandle  = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)
	reFenceOpen    = regexp.MustCompile("^\\s{0,3}(`{3,}|~{3,})")
	reBlockquote   = regexp.MustCompile(`^\s{0,3}>`)
	reIndentCode   = regexp.MustCompile(`^(?:\t| {4})\S`)
	reHTMLComment  = regexp.MustCompile(`<!--[\s\S]*?-->`)
	reInlineCode   = regexp.MustCompile("`+[^`]+`+")
	reURLPattern   = regexp.MustCompile(`https?://[^\s)>'"]+`)
	reEmailPattern = regexp.MustCompile(`[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}`)
	reMentionToken = regexp.MustCompile(`@([A-Za-z0-9][A-Za-z0-9_-]*)`)
)

// NormalizeGroupHandle validates and normalizes a group member handle.
// Handles are lowercase ASCII identifiers (letters, digits, '-' or '_'); "all"
// is reserved for broadcast mentions.
func NormalizeGroupHandle(raw string) (string, error) {
	norm := strings.ToLower(strings.TrimSpace(raw))
	if norm == "" {
		return "", fmt.Errorf("%w: group handle is required", ErrInvalid)
	}
	if norm == "all" {
		return "", fmt.Errorf("%w: group handle %q is reserved", ErrInvalid, norm)
	}
	if !reGroupHandle.MatchString(norm) {
		return "", fmt.Errorf("%w: invalid group handle %q (must match ^[a-z0-9][a-z0-9_-]{0,63}$)", ErrInvalid, raw)
	}
	return norm, nil
}

// MaskMarkdownUnaddressed strips fenced code blocks, indented code, blockquotes,
// inline code spans, HTML comments, URLs, and emails so @handle mentions only
// fire in conversational prose.
func MaskMarkdownUnaddressed(text string) string {
	if text == "" {
		return ""
	}
	lines := strings.Split(text, "\n")
	outLines := make([]string, 0, len(lines))
	fenceChar := byte(0)
	fenceLen := 0
	prevBlank := true

	for _, line := range lines {
		if fenceChar != 0 {
			trimmed := strings.TrimSpace(line)
			if len(trimmed) >= fenceLen && strings.Trim(trimmed, string(fenceChar)) == "" {
				fenceChar = 0
				fenceLen = 0
			}
			outLines = append(outLines, "")
			prevBlank = false
			continue
		}
		if m := reFenceOpen.FindStringSubmatch(line); len(m) > 1 {
			fenceChar = m[1][0]
			fenceLen = len(m[1])
			outLines = append(outLines, "")
			prevBlank = false
			continue
		}
		if reBlockquote.MatchString(line) || (prevBlank && reIndentCode.MatchString(line)) {
			outLines = append(outLines, "")
			prevBlank = false
			continue
		}
		cleaned := reHTMLComment.ReplaceAllString(line, " ")
		cleaned = reInlineCode.ReplaceAllString(cleaned, " ")
		cleaned = reURLPattern.ReplaceAllString(cleaned, " ")
		cleaned = reEmailPattern.ReplaceAllString(cleaned, " ")
		outLines = append(outLines, cleaned)
		prevBlank = strings.TrimSpace(line) == ""
	}
	return strings.Join(outLines, "\n")
}

func isMentionBoundaryPrev(r rune) bool {
	return !(unicode.IsLetter(r) && r <= unicode.MaxASCII) &&
		!(r >= '0' && r <= '9') &&
		r != '.' && r != '_' && r != '%' && r != '+' && r != '-' && r != '/' && r != '\\'
}

// ExtractGroupMentions returns ordered deduplicated member handles mentioned in
// Markdown prose, whether @all appeared, and any unknown @tokens.
func ExtractGroupMentions(text string, memberHandles map[string]bool) (mentions []string, mentionAll bool, unknown []string) {
	masked := MaskMarkdownUnaddressed(text)
	seen := map[string]bool{}
	mentions = []string{}
	unknown = []string{}

	locs := reMentionToken.FindAllStringSubmatchIndex(masked, -1)
	for _, loc := range locs {
		start := loc[0]
		if start > 0 {
			prevRune, _ := utf8.DecodeLastRuneInString(masked[:start])
			if !isMentionBoundaryPrev(prevRune) {
				continue
			}
		}
		token := strings.ToLower(masked[loc[2]:loc[3]])
		if seen[token] {
			continue
		}
		seen[token] = true
		switch {
		case token == "all":
			mentionAll = true
		case memberHandles[token]:
			mentions = append(mentions, token)
		default:
			unknown = append(unknown, token)
		}
	}
	return mentions, mentionAll, unknown
}

func (s *Service) sessionLiveLocked(ctx context.Context, sessionID string, now time.Time) (bool, error) {
	var kind, status, generation string
	var online int
	var expires sql.NullTime
	err := s.db.QueryRowContext(ctx, `
		SELECT kind, status, endpoint_online, endpoint_generation, endpoint_lease_expires_at
		FROM subscribers WHERE id = ?
	`, sessionID).Scan(&kind, &status, &online, &generation, &expires)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return kind == "session" &&
		status == "active" &&
		online != 0 &&
		generation != "" &&
		expires.Valid &&
		now.Before(expires.Time), nil
}

func (s *Service) normalizeGroupMembersLocked(ctx context.Context, members []model.GroupMember, requireLiveLease bool, now time.Time) ([]model.GroupMember, error) {
	seenHandles := make(map[string]bool, len(members))
	seenOwners := make(map[string]bool, len(members))
	seenSessions := make(map[string]bool, len(members))
	out := make([]model.GroupMember, 0, len(members))

	for _, raw := range members {
		ownerID := strings.TrimSpace(raw.OwnerID)
		sessionID := strings.TrimSpace(raw.SessionID)
		if (ownerID == "" && sessionID == "") || (ownerID != "" && sessionID != "") {
			return nil, fmt.Errorf("%w: group member must set exactly one of owner_id or session_id", ErrInvalid)
		}

		handleCandidate := strings.TrimSpace(raw.Handle)
		if handleCandidate == "" {
			if ownerID != "" {
				handleCandidate = ownerID
			} else {
				handleCandidate = sessionID
			}
		}
		handle, err := NormalizeGroupHandle(handleCandidate)
		if err != nil {
			return nil, err
		}
		if seenHandles[handle] {
			return nil, fmt.Errorf("%w: duplicate group handle %q", ErrInvalid, handle)
		}
		seenHandles[handle] = true

		if ownerID != "" {
			if seenOwners[ownerID] {
				return nil, fmt.Errorf("%w: duplicate group member owner_id %q", ErrInvalid, ownerID)
			}
			seenOwners[ownerID] = true
		}
		if sessionID != "" {
			if seenSessions[sessionID] {
				return nil, fmt.Errorf("%w: duplicate group member session_id %q", ErrInvalid, sessionID)
			}
			seenSessions[sessionID] = true

			var kind, status string
			err := s.db.QueryRowContext(ctx, `SELECT kind, status FROM subscribers WHERE id = ?`, sessionID).Scan(&kind, &status)
			if errors.Is(err, sql.ErrNoRows) || err == nil && kind != "session" {
				return nil, fmt.Errorf("%w: unknown session %q", ErrInvalid, sessionID)
			}
			if err != nil {
				return nil, err
			}
			if status != "active" {
				return nil, fmt.Errorf("%w: session %q is not active (%s)", ErrInvalid, sessionID, status)
			}
			if requireLiveLease {
				live, err := s.sessionLiveLocked(ctx, sessionID, now)
				if err != nil {
					return nil, err
				}
				if !live {
					return nil, fmt.Errorf("%w: session %q has no active live endpoint lease", ErrInvalid, sessionID)
				}
			}
		}

		joinedAt := raw.JoinedAt
		if joinedAt.IsZero() {
			joinedAt = now
		} else {
			joinedAt = joinedAt.UTC()
		}
		out = append(out, model.GroupMember{
			Handle:    handle,
			OwnerID:   ownerID,
			SessionID: sessionID,
			JoinedAt:  joinedAt,
		})
	}
	return out, nil
}

// CreateGroup creates a persistent or temporary discussion group with
// caller-chosen member handles and zero hardcoded role restrictions.
func (s *Service) CreateGroup(ctx context.Context, req model.GroupCreateRequest) (model.Group, error) {
	kind := strings.ToLower(strings.TrimSpace(req.Kind))
	if kind == "" {
		kind = model.GroupKindPersistent
	}
	if kind != model.GroupKindPersistent && kind != model.GroupKindTemporary {
		return model.Group{}, fmt.Errorf("%w: unsupported group kind %q (expected persistent|temporary)", ErrInvalid, req.Kind)
	}

	maxHops := model.DefaultMaxGroupHops
	if req.MaxHops != nil {
		if *req.MaxHops < 0 || *req.MaxHops > maxGroupHopsCap {
			return model.Group{}, fmt.Errorf("%w: max_hops must be between 0 and %d", ErrInvalid, maxGroupHopsCap)
		}
		maxHops = *req.MaxHops
	}

	closePolicy := strings.ToLower(strings.TrimSpace(req.ClosePolicy))
	if req.TTLSeconds < 0 {
		return model.Group{}, fmt.Errorf("%w: ttl_seconds must be >= 0", ErrInvalid)
	}
	expiresRaw := strings.TrimSpace(req.ExpiresAt)
	if req.TTLSeconds > 0 && expiresRaw != "" {
		return model.Group{}, fmt.Errorf("%w: ttl_seconds and expires_at are mutually exclusive", ErrInvalid)
	}

	if kind == model.GroupKindPersistent {
		if closePolicy != "" || req.TTLSeconds > 0 || expiresRaw != "" {
			return model.Group{}, fmt.Errorf("%w: close_policy, ttl_seconds, and expires_at are only valid for temporary groups", ErrInvalid)
		}
	} else {
		if closePolicy == "" {
			closePolicy = model.GroupClosePolicyAllMembersEnded
		}
		switch closePolicy {
		case model.GroupClosePolicyAllMembersEnded, model.GroupClosePolicyAnyMemberOffline, model.GroupClosePolicyManual:
		default:
			return model.Group{}, fmt.Errorf("%w: unsupported close_policy %q", ErrInvalid, req.ClosePolicy)
		}
	}

	metadataBytes := []byte("{}")
	if req.Metadata != nil {
		var mErr error
		metadataBytes, mErr = json.Marshal(req.Metadata)
		if mErr != nil {
			return model.Group{}, fmt.Errorf("%w: invalid metadata: %v", ErrInvalid, mErr)
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return model.Group{}, ErrClosed
	}

	now := s.currentUTC()
	var expiresAt *time.Time
	if kind == model.GroupKindTemporary {
		if req.TTLSeconds > 0 {
			t := now.Add(time.Duration(req.TTLSeconds) * time.Second)
			expiresAt = &t
		} else if expiresRaw != "" {
			parsed, err := time.Parse(time.RFC3339, expiresRaw)
			if err != nil {
				return model.Group{}, fmt.Errorf("%w: invalid RFC3339 expires_at: %v", ErrInvalid, err)
			}
			utc := parsed.UTC()
			if !utc.After(now) {
				return model.Group{}, fmt.Errorf("%w: expires_at must be in the future", ErrInvalid)
			}
			expiresAt = &utc
		}
	}

	requireLiveLease := kind == model.GroupKindTemporary && closePolicy == model.GroupClosePolicyAnyMemberOffline
	members, err := s.normalizeGroupMembersLocked(ctx, req.Members, requireLiveLease, now)
	if err != nil {
		return model.Group{}, err
	}
	if requireLiveLease {
		hasSession := false
		for _, m := range members {
			if m.SessionID != "" {
				hasSession = true
				break
			}
		}
		if !hasSession {
			return model.Group{}, fmt.Errorf("%w: close_policy %q requires at least one session_id member", ErrInvalid, closePolicy)
		}
	}

	groupID := req.ID
	if groupID == "" {
		groupID = generateID("grp")
	} else {
		validatedID, err := model.ValidateSlug(groupID)
		if err != nil {
			return model.Group{}, fmt.Errorf("%w: group %v", ErrInvalid, err)
		}
		groupID = validatedID
	}
	groupKey := strings.TrimSpace(req.Key)

	if groupKey != "" {
		var existingID string
		err := s.db.QueryRowContext(ctx, `SELECT id FROM groups WHERE group_key = ? AND status = 'active' LIMIT 1`, groupKey).Scan(&existingID)
		if err == nil {
			// If an existing active group holds this key, check whether a temporary
			// group with that key already expired/closed so an active key can be reused.
			_, _ = s.getGroupLocked(ctx, existingID, now)
			var stillActive string
			if err2 := s.db.QueryRowContext(ctx, `SELECT id FROM groups WHERE group_key = ? AND status = 'active' LIMIT 1`, groupKey).Scan(&stillActive); err2 == nil {
				return model.Group{}, fmt.Errorf("%w: active group with key %q already exists (%s)", ErrInvalid, groupKey, stillActive)
			}
		} else if !errors.Is(err, sql.ErrNoRows) {
			return model.Group{}, err
		}
	}

	var dupID string
	if err := s.db.QueryRowContext(ctx, `SELECT id FROM groups WHERE id = ? LIMIT 1`, groupID).Scan(&dupID); err == nil {
		return model.Group{}, fmt.Errorf("%w: group %q already exists", ErrConflict, groupID)
	} else if !errors.Is(err, sql.ErrNoRows) {
		return model.Group{}, err
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.Group{}, err
	}
	defer func() { _ = tx.Rollback() }()

	var expiresParam any
	if expiresAt != nil {
		expiresParam = *expiresAt
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO groups (
			id, group_key, kind, title, status, close_policy, close_reason, closed_by, closed_at,
			expires_at, max_hops, created_by_owner, created_by_session,
			stopped, stopped_by, metadata_json, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, '', '', NULL, ?, ?, ?, ?, 0, '', ?, ?, ?)
	`, groupID, groupKey, kind, strings.TrimSpace(req.Title), model.GroupStatusActive, closePolicy,
		expiresParam, maxHops, strings.TrimSpace(req.CreatedByOwner), strings.TrimSpace(req.CreatedBySession),
		string(metadataBytes), now, now); err != nil {
		return model.Group{}, fmt.Errorf("failed to create group: %w", err)
	}

	for _, m := range members {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO group_members (group_id, handle, owner_id, session_id, joined_at)
			VALUES (?, ?, ?, ?, ?)
		`, groupID, m.Handle, m.OwnerID, m.SessionID, m.JoinedAt); err != nil {
			return model.Group{}, fmt.Errorf("failed to add group member %q: %w", m.Handle, err)
		}
	}

	if err := tx.Commit(); err != nil {
		return model.Group{}, err
	}
	return s.getGroupLocked(ctx, groupID, now)
}

func (s *Service) resolveGroupIDLocked(ctx context.Context, idOrKey string) (string, error) {
	idOrKey = strings.TrimSpace(idOrKey)
	if idOrKey == "" {
		return "", ErrNotFound
	}
	var id string
	if err := s.db.QueryRowContext(ctx, `SELECT id FROM groups WHERE id = ? LIMIT 1`, idOrKey).Scan(&id); err == nil {
		return id, nil
	} else if !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}
	if err := s.db.QueryRowContext(ctx, `SELECT id FROM groups WHERE group_key = ? AND status = 'active' LIMIT 1`, idOrKey).Scan(&id); err == nil {
		return id, nil
	} else if !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT id FROM groups WHERE group_key = ? ORDER BY updated_at DESC, created_at DESC`, idOrKey)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	var candidates []string
	for rows.Next() {
		var cand string
		if scanErr := rows.Scan(&cand); scanErr != nil {
			return "", scanErr
		}
		candidates = append(candidates, cand)
	}
	if err := rows.Err(); err != nil {
		return "", err
	}
	switch len(candidates) {
	case 0:
		return "", ErrNotFound
	case 1:
		return candidates[0], nil
	default:
		return "", &AmbiguousError{Query: idOrKey, Kind: "group", Candidates: candidates}
	}
}

func (s *Service) loadGroupRowLocked(ctx context.Context, groupID string) (model.Group, error) {
	var g model.Group
	var stoppedInt int
	var closedAt, expiresAt, stoppedAt sql.NullTime
	var metadataJSON string
	err := s.db.QueryRowContext(ctx, `
		SELECT id, group_key, kind, title, status, close_policy, close_reason, closed_by, closed_at,
		       expires_at, max_hops, created_by_owner, created_by_session,
		       stopped, stopped_by, stopped_at, metadata_json, created_at, updated_at
		FROM groups WHERE id = ? LIMIT 1
	`, groupID).Scan(
		&g.ID, &g.Key, &g.Kind, &g.Title, &g.Status, &g.ClosePolicy, &g.CloseReason, &g.ClosedBy, &closedAt,
		&expiresAt, &g.MaxHops, &g.CreatedByOwner, &g.CreatedBySession,
		&stoppedInt, &g.StoppedBy, &stoppedAt, &metadataJSON, &g.CreatedAt, &g.UpdatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return model.Group{}, ErrNotFound
	}
	if err != nil {
		return model.Group{}, err
	}
	g.Stopped = stoppedInt != 0
	if closedAt.Valid {
		t := closedAt.Time.UTC()
		g.ClosedAt = &t
	}
	if expiresAt.Valid {
		t := expiresAt.Time.UTC()
		g.ExpiresAt = &t
	}
	if stoppedAt.Valid {
		t := stoppedAt.Time.UTC()
		g.StoppedAt = &t
	}
	g.CreatedAt = g.CreatedAt.UTC()
	g.UpdatedAt = g.UpdatedAt.UTC()
	if metadataJSON != "" && metadataJSON != "{}" && metadataJSON != "null" {
		_ = json.Unmarshal([]byte(metadataJSON), &g.Metadata)
	}

	rows, err := s.db.QueryContext(ctx, `
		SELECT handle, owner_id, session_id, joined_at
		FROM group_members WHERE group_id = ? ORDER BY joined_at ASC, handle ASC
	`, g.ID)
	if err != nil {
		return model.Group{}, err
	}
	defer rows.Close()
	g.Members = []model.GroupMember{}
	for rows.Next() {
		var m model.GroupMember
		if err := rows.Scan(&m.Handle, &m.OwnerID, &m.SessionID, &m.JoinedAt); err != nil {
			return model.Group{}, err
		}
		m.JoinedAt = m.JoinedAt.UTC()
		g.Members = append(g.Members, m)
	}
	if err := rows.Err(); err != nil {
		return model.Group{}, err
	}
	return g, nil
}

func (s *Service) closeGroupLocked(ctx context.Context, groupID, by, reason string, now time.Time) (model.Group, error) {
	by = strings.TrimSpace(by)
	if by == "" {
		by = "system"
	}
	reason = strings.TrimSpace(reason)
	if _, err := s.db.ExecContext(ctx, `
		UPDATE groups
		SET status = ?, close_reason = ?, closed_by = ?, closed_at = ?, updated_at = ?
		WHERE id = ? AND status = ?
	`, model.GroupStatusClosed, reason, by, now, now, groupID, model.GroupStatusActive); err != nil {
		return model.Group{}, err
	}
	_, _ = s.db.ExecContext(ctx, `
		UPDATE owner_mail_holds SET status = ? WHERE status = ? AND reason = ?
	`, model.MailHoldStatusEvicted, model.MailHoldStatusHeld, "group:"+groupID)
	return s.loadGroupRowLocked(ctx, groupID)
}

func (s *Service) memberEndedLocked(ctx context.Context, m model.GroupMember) (bool, error) {
	if m.SessionID != "" {
		var status string
		err := s.db.QueryRowContext(ctx, `SELECT status FROM subscribers WHERE id = ? AND kind = 'session'`, m.SessionID).Scan(&status)
		if errors.Is(err, sql.ErrNoRows) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		return status != "active", nil
	}
	if m.OwnerID != "" {
		var activeCount, endedAfterJoin int
		if err := s.db.QueryRowContext(ctx, `
			SELECT COALESCE(SUM(CASE WHEN status = 'active' THEN 1 ELSE 0 END), 0),
			       COALESCE(SUM(CASE WHEN status = 'ended' AND (ended_at IS NULL OR ended_at >= ?) THEN 1 ELSE 0 END), 0)
			FROM subscribers WHERE kind = 'session' AND owner_id = ?
		`, m.JoinedAt, m.OwnerID).Scan(&activeCount, &endedAfterJoin); err != nil {
			return false, err
		}
		return activeCount == 0 && endedAfterJoin > 0, nil
	}
	return false, nil
}

func (s *Service) reconcileTemporaryGroupLocked(ctx context.Context, g *model.Group, now time.Time) error {
	if g == nil || g.Status != model.GroupStatusActive || g.Kind != model.GroupKindTemporary {
		return nil
	}
	if g.ExpiresAt != nil && !now.Before(*g.ExpiresAt) {
		closed, err := s.closeGroupLocked(ctx, g.ID, "system", "expired", now)
		if err != nil {
			return err
		}
		*g = closed
		return nil
	}
	switch g.ClosePolicy {
	case model.GroupClosePolicyAnyMemberOffline:
		sessionCount := 0
		anyOffline := false
		for _, m := range g.Members {
			if m.SessionID == "" {
				continue
			}
			sessionCount++
			live, err := s.sessionLiveLocked(ctx, m.SessionID, now)
			if err != nil {
				return err
			}
			if !live {
				anyOffline = true
				break
			}
		}
		if sessionCount == 0 || anyOffline {
			closed, err := s.closeGroupLocked(ctx, g.ID, "system", "member_offline", now)
			if err != nil {
				return err
			}
			*g = closed
		}
	case model.GroupClosePolicyAllMembersEnded, "":
		if len(g.Members) == 0 {
			return nil
		}
		allEnded := true
		for _, m := range g.Members {
			ended, err := s.memberEndedLocked(ctx, m)
			if err != nil {
				return err
			}
			if !ended {
				allEnded = false
				break
			}
		}
		if allEnded {
			closed, err := s.closeGroupLocked(ctx, g.ID, "system", "all_members_ended", now)
			if err != nil {
				return err
			}
			*g = closed
		}
	}
	return nil
}

func (s *Service) getGroupLocked(ctx context.Context, idOrKey string, now time.Time) (model.Group, error) {
	groupID, err := s.resolveGroupIDLocked(ctx, idOrKey)
	if err != nil {
		return model.Group{}, err
	}
	g, err := s.loadGroupRowLocked(ctx, groupID)
	if err != nil {
		return model.Group{}, err
	}
	if err := s.reconcileTemporaryGroupLocked(ctx, &g, now); err != nil {
		return model.Group{}, err
	}
	return g, nil
}

func (s *Service) reconcileActiveTemporaryGroupsLocked(ctx context.Context, now time.Time) error {
	rows, err := s.db.QueryContext(ctx, `SELECT id FROM groups WHERE kind = ? AND status = ?`, model.GroupKindTemporary, model.GroupStatusActive)
	if err != nil {
		return err
	}
	var ids []string
	for rows.Next() {
		var id string
		if scanErr := rows.Scan(&id); scanErr != nil {
			rows.Close()
			return scanErr
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()

	for _, id := range ids {
		g, err := s.loadGroupRowLocked(ctx, id)
		if err != nil {
			continue
		}
		if err := s.reconcileTemporaryGroupLocked(ctx, &g, now); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) reconcileTemporaryGroupsForSessionLocked(ctx context.Context, sessionID string, now time.Time) error {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return nil
	}
	var ownerNull sql.NullString
	_ = s.db.QueryRowContext(ctx, `SELECT owner_id FROM subscribers WHERE id = ?`, sessionID).Scan(&ownerNull)
	ownerID := strings.TrimSpace(ownerNull.String)

	var (
		rows *sql.Rows
		err  error
	)
	if ownerID != "" {
		rows, err = s.db.QueryContext(ctx, `
			SELECT DISTINCT g.id
			FROM groups g
			JOIN group_members gm ON gm.group_id = g.id
			WHERE g.kind = ? AND g.status = ? AND (gm.session_id = ? OR gm.owner_id = ?)
		`, model.GroupKindTemporary, model.GroupStatusActive, sessionID, ownerID)
	} else {
		rows, err = s.db.QueryContext(ctx, `
			SELECT DISTINCT g.id
			FROM groups g
			JOIN group_members gm ON gm.group_id = g.id
			WHERE g.kind = ? AND g.status = ? AND gm.session_id = ?
		`, model.GroupKindTemporary, model.GroupStatusActive, sessionID)
	}
	if err != nil {
		return err
	}
	var ids []string
	for rows.Next() {
		var id string
		if scanErr := rows.Scan(&id); scanErr != nil {
			rows.Close()
			return scanErr
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()

	for _, id := range ids {
		g, err := s.loadGroupRowLocked(ctx, id)
		if err != nil {
			continue
		}
		if err := s.reconcileTemporaryGroupLocked(ctx, &g, now); err != nil {
			return err
		}
	}
	return nil
}

// GetGroup fetches a group by id or key after reconciling temporary lifecycle state.
func (s *Service) GetGroup(ctx context.Context, idOrKey string) (model.Group, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return model.Group{}, ErrClosed
	}
	return s.getGroupLocked(ctx, idOrKey, s.currentUTC())
}

// ListGroups returns groups matching the filter, keeping temporary groups' closed state accurate.
func (s *Service) ListGroups(ctx context.Context, filter model.GroupListFilter) ([]model.Group, error) {
	kind := strings.ToLower(strings.TrimSpace(filter.Kind))
	if kind != "" && kind != model.GroupKindPersistent && kind != model.GroupKindTemporary {
		return nil, fmt.Errorf("%w: invalid group kind filter %q", ErrInvalid, filter.Kind)
	}
	status := strings.ToLower(strings.TrimSpace(filter.Status))
	if status != "" && status != model.GroupStatusActive && status != model.GroupStatusClosed {
		return nil, fmt.Errorf("%w: invalid group status filter %q", ErrInvalid, filter.Status)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}

	now := s.currentUTC()
	if err := s.reconcileActiveTemporaryGroupsLocked(ctx, now); err != nil {
		return nil, err
	}

	var where []string
	var args []any
	if kind != "" {
		where = append(where, `kind = ?`)
		args = append(args, kind)
	}
	if status != "" {
		where = append(where, `status = ?`)
		args = append(args, status)
	}

	query := `SELECT id FROM groups`
	if len(where) > 0 {
		query += ` WHERE ` + strings.Join(where, ` AND `)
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

	memberOwner := strings.TrimSpace(filter.MemberOwnerID)
	memberSession := strings.TrimSpace(filter.MemberSessionID)
	filterByCaller := memberOwner != "" || memberSession != ""

	groups := make([]model.Group, 0, len(ids))
	for _, id := range ids {
		g, err := s.loadGroupRowLocked(ctx, id)
		if err != nil {
			continue
		}
		if filterByCaller && !callerCanSeeGroup(g, memberSession, memberOwner) {
			continue
		}
		groups = append(groups, g)
	}
	return groups, nil
}

func callerCanSeeGroup(g model.Group, sessionID, ownerID string) bool {
	if sessionID != "" && g.CreatedBySession == sessionID {
		return true
	}
	if ownerID != "" && g.CreatedByOwner == ownerID {
		return true
	}
	for _, m := range g.Members {
		if sessionID != "" && m.SessionID == sessionID {
			return true
		}
		if ownerID != "" && m.OwnerID == ownerID {
			return true
		}
	}
	return false
}

// UpdateGroupMembers adds, removes, or replaces members on an active group.
func (s *Service) UpdateGroupMembers(ctx context.Context, req model.GroupMembersUpdateRequest) (model.Group, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return model.Group{}, ErrClosed
	}

	now := s.currentUTC()
	g, err := s.getGroupLocked(ctx, req.GroupID, now)
	if err != nil {
		return model.Group{}, err
	}
	if g.Status != model.GroupStatusActive {
		return model.Group{}, fmt.Errorf("%w: group %q is closed", ErrInvalid, g.ID)
	}

	requireLiveLease := g.Kind == model.GroupKindTemporary && g.ClosePolicy == model.GroupClosePolicyAnyMemberOffline

	var nextMembers []model.GroupMember
	if req.Replace {
		nextMembers, err = s.normalizeGroupMembersLocked(ctx, req.Members, requireLiveLease, now)
		if err != nil {
			return model.Group{}, err
		}
	} else {
		removeSet := make(map[string]bool, len(req.Remove))
		for _, r := range req.Remove {
			norm, normErr := NormalizeGroupHandle(r)
			if normErr != nil {
				return model.Group{}, normErr
			}
			removeSet[norm] = true
		}

		kept := make([]model.GroupMember, 0, len(g.Members))
		usedHandles := make(map[string]bool, len(g.Members))
		usedOwners := make(map[string]bool, len(g.Members))
		usedSessions := make(map[string]bool, len(g.Members))
		for _, existing := range g.Members {
			if removeSet[existing.Handle] {
				continue
			}
			kept = append(kept, existing)
			usedHandles[existing.Handle] = true
			if existing.OwnerID != "" {
				usedOwners[existing.OwnerID] = true
			}
			if existing.SessionID != "" {
				usedSessions[existing.SessionID] = true
			}
		}

		added, addErr := s.normalizeGroupMembersLocked(ctx, req.Add, requireLiveLease, now)
		if addErr != nil {
			return model.Group{}, addErr
		}
		for _, m := range added {
			if usedHandles[m.Handle] {
				return model.Group{}, fmt.Errorf("%w: group handle %q already exists", ErrInvalid, m.Handle)
			}
			if m.OwnerID != "" && usedOwners[m.OwnerID] {
				return model.Group{}, fmt.Errorf("%w: owner_id %q is already a member of group %q", ErrInvalid, m.OwnerID, g.ID)
			}
			if m.SessionID != "" && usedSessions[m.SessionID] {
				return model.Group{}, fmt.Errorf("%w: session_id %q is already a member of group %q", ErrInvalid, m.SessionID, g.ID)
			}
			usedHandles[m.Handle] = true
			if m.OwnerID != "" {
				usedOwners[m.OwnerID] = true
			}
			if m.SessionID != "" {
				usedSessions[m.SessionID] = true
			}
			kept = append(kept, m)
		}
		nextMembers = kept
	}

	if requireLiveLease {
		hasSession := false
		for _, m := range nextMembers {
			if m.SessionID != "" {
				hasSession = true
				break
			}
		}
		if !hasSession {
			return model.Group{}, fmt.Errorf("%w: close_policy %q requires at least one session_id member", ErrInvalid, g.ClosePolicy)
		}
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.Group{}, err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, `DELETE FROM group_members WHERE group_id = ?`, g.ID); err != nil {
		return model.Group{}, err
	}
	for _, m := range nextMembers {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO group_members (group_id, handle, owner_id, session_id, joined_at)
			VALUES (?, ?, ?, ?, ?)
		`, g.ID, m.Handle, m.OwnerID, m.SessionID, m.JoinedAt); err != nil {
			return model.Group{}, fmt.Errorf("failed to persist member %q: %w", m.Handle, err)
		}
	}
	if _, err := tx.ExecContext(ctx, `UPDATE groups SET updated_at = ? WHERE id = ?`, now, g.ID); err != nil {
		return model.Group{}, err
	}
	if err := tx.Commit(); err != nil {
		return model.Group{}, err
	}

	return s.getGroupLocked(ctx, g.ID, now)
}

// CloseGroup manually closes an active group while preserving all messages and sessions.
func (s *Service) CloseGroup(ctx context.Context, idOrKey, by, reason string) (model.Group, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return model.Group{}, ErrClosed
	}
	now := s.currentUTC()
	g, err := s.getGroupLocked(ctx, idOrKey, now)
	if err != nil {
		return model.Group{}, err
	}
	if g.Status == model.GroupStatusClosed {
		return g, nil
	}
	if strings.TrimSpace(reason) == "" {
		reason = "manual"
	}
	return s.closeGroupLocked(ctx, g.ID, by, reason, now)
}

// DeleteGroup permanently removes a group and its messages (management API).
func (s *Service) DeleteGroup(ctx context.Context, idOrKey string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	groupID, err := s.resolveGroupIDLocked(ctx, idOrKey)
	if err != nil {
		return err
	}
	_, _ = s.db.ExecContext(ctx, `
		UPDATE owner_mail_holds SET status = ? WHERE status = ? AND reason = ?
	`, model.MailHoldStatusEvicted, model.MailHoldStatusHeld, "group:"+groupID)
	_, err = s.db.ExecContext(ctx, `DELETE FROM groups WHERE id = ?`, groupID)
	return err
}

// SetGroupStopped toggles emergency stop on an active group, halting automated
// agent mention dispatches and evicting pending held doorbells when stopped.
func (s *Service) SetGroupStopped(ctx context.Context, idOrKey string, stopped bool, by string) (model.Group, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return model.Group{}, ErrClosed
	}
	now := s.currentUTC()
	g, err := s.getGroupLocked(ctx, idOrKey, now)
	if err != nil {
		return model.Group{}, err
	}
	if g.Status != model.GroupStatusActive {
		return model.Group{}, fmt.Errorf("%w: group %q is closed", ErrInvalid, g.ID)
	}
	stoppedInt := 0
	var stoppedAt any
	if stopped {
		stoppedInt = 1
		stoppedAt = now
	}
	by = strings.TrimSpace(by)
	if stopped && by == "" {
		by = "human"
	}
	if !stopped {
		by = ""
	}
	if _, err := s.db.ExecContext(ctx, `
		UPDATE groups SET stopped = ?, stopped_by = ?, stopped_at = ?, updated_at = ? WHERE id = ?
	`, stoppedInt, by, stoppedAt, now, g.ID); err != nil {
		return model.Group{}, err
	}
	if stopped {
		_, _ = s.db.ExecContext(ctx, `
			UPDATE owner_mail_holds SET status = ? WHERE status = ? AND reason = ?
		`, model.MailHoldStatusEvicted, model.MailHoldStatusHeld, "group:"+g.ID)
	}
	return s.loadGroupRowLocked(ctx, g.ID)
}

func (s *Service) newestActiveSessionForOwnerLocked(ctx context.Context, ownerID string, now time.Time) (string, error) {
	var sessionID string
	err := s.db.QueryRowContext(ctx, `
		SELECT id FROM (
			SELECT id, created_at,
			       (endpoint_online = 1 AND endpoint_lease_expires_at IS NOT NULL AND endpoint_lease_expires_at > ?) AS live
			FROM subscribers
			WHERE kind = 'session' AND status = 'active' AND owner_id = ?
		)
		ORDER BY live DESC, created_at DESC, id DESC
		LIMIT 1
	`, now, ownerID).Scan(&sessionID)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return sessionID, err
}

func (s *Service) activeSessionsForOwnerLocked(ctx context.Context, ownerID string) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT id FROM subscribers
		WHERE kind = 'session' AND status = 'active' AND owner_id = ?
		ORDER BY created_at DESC, id DESC
	`, ownerID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

func (s *Service) pushWaiter(sessionID string, wake notificationWake) bool {
	accepted := false
	s.waitersMu.Lock()
	for _, ch := range s.waiters[sessionID] {
		select {
		case ch <- wake:
			accepted = true
		default:
		}
	}
	s.waitersMu.Unlock()
	return accepted
}

func (s *Service) deliverLiveToSessionLocked(ctx context.Context, sessionID string, frame model.EndpointFrame, now time.Time) bool {
	if sessionID == "" {
		return false
	}
	delivered := false
	live, err := s.sessionLiveLocked(ctx, sessionID, now)
	if err == nil && live && s.pushEndpoint(sessionID, frame) {
		delivered = true
	}
	if frame.Notification != nil {
		var status string
		if qErr := s.db.QueryRowContext(ctx, `SELECT status FROM subscribers WHERE id = ? AND kind = 'session'`, sessionID).Scan(&status); qErr == nil && status == "active" {
			if s.pushWaiter(sessionID, notificationWake{Notification: frame.Notification}) {
				delivered = true
			}
		}
	}
	return delivered
}

func formatGroupNotificationTitle(g model.Group, senderHandle string) string {
	label := strings.TrimSpace(g.Key)
	if label == "" {
		label = strings.TrimSpace(g.Title)
	}
	if label == "" {
		label = g.ID
	}
	return fmt.Sprintf("[%s] %s", label, senderHandle)
}

// PostGroupMessage persists a message in an active group, extracts Markdown-masked
// @handle / @all mentions, enforces hop limits and stop, and delivers notifications
// or persistent-group Mail Holds according to each member's binding and group kind.
func (s *Service) PostGroupMessage(ctx context.Context, req model.GroupPostRequest) (model.GroupPostResult, error) {
	if req.Hop < 0 {
		return model.GroupPostResult{}, fmt.Errorf("%w: hop must be >= 0", ErrInvalid)
	}
	if strings.TrimSpace(req.Body) == "" {
		return model.GroupPostResult{}, fmt.Errorf("%w: message body is required", ErrInvalid)
	}
	metadataBytes := []byte("{}")
	if req.Metadata != nil {
		var mErr error
		metadataBytes, mErr = json.Marshal(req.Metadata)
		if mErr != nil {
			return model.GroupPostResult{}, fmt.Errorf("%w: invalid metadata: %v", ErrInvalid, mErr)
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return model.GroupPostResult{}, ErrClosed
	}

	now := s.currentUTC()
	g, err := s.getGroupLocked(ctx, req.GroupID, now)
	if err != nil {
		return model.GroupPostResult{}, err
	}
	if g.Status != model.GroupStatusActive {
		return model.GroupPostResult{}, fmt.Errorf("%w: group %q is closed", ErrInvalid, g.ID)
	}

	membersByHandle := make(map[string]model.GroupMember, len(g.Members))
	memberHandles := make(map[string]bool, len(g.Members))
	sortedHandles := make([]string, 0, len(g.Members))
	for _, m := range g.Members {
		membersByHandle[m.Handle] = m
		memberHandles[m.Handle] = true
		sortedHandles = append(sortedHandles, m.Handle)
	}
	sort.Strings(sortedHandles)

	senderHandle := strings.ToLower(strings.TrimSpace(req.SenderHandle))
	bypassStop := req.BypassStop
	if req.TrustedManagement {
		if senderHandle == "" {
			senderHandle = "human"
		}
		if senderHandle == "human" || !memberHandles[senderHandle] {
			bypassStop = true
		}
	} else {
		if senderHandle == "" {
			return model.GroupPostResult{}, fmt.Errorf("%w: sender_handle is required", ErrForbidden)
		}
		if !memberHandles[senderHandle] {
			return model.GroupPostResult{}, fmt.Errorf("%w: handle %q is not a member of group %q", ErrForbidden, senderHandle, g.ID)
		}
	}

	explicitTo := make([]string, 0, len(req.To))
	explicitAll := false
	seenTo := make(map[string]bool, len(req.To))
	for _, rawTarget := range req.To {
		target := strings.ToLower(strings.TrimSpace(rawTarget))
		if target == "" {
			continue
		}
		if target == "all" {
			explicitAll = true
			if !seenTo[target] {
				seenTo[target] = true
				explicitTo = append(explicitTo, target)
			}
			continue
		}
		if !memberHandles[target] {
			return model.GroupPostResult{}, fmt.Errorf("%w: target handle %q is not a member of group %q", ErrInvalid, rawTarget, g.ID)
		}
		if !seenTo[target] {
			seenTo[target] = true
			explicitTo = append(explicitTo, target)
		}
	}

	bodyMentions, bodyMentionAll, unknown := ExtractGroupMentions(req.Body, memberHandles)
	mentionAll := explicitAll || bodyMentionAll

	mentions := make([]string, 0, len(explicitTo)+len(bodyMentions))
	seenMentions := make(map[string]bool)
	for _, t := range explicitTo {
		if t != "all" && !seenMentions[t] {
			seenMentions[t] = true
			mentions = append(mentions, t)
		}
	}
	for _, m := range bodyMentions {
		if !seenMentions[m] {
			seenMentions[m] = true
			mentions = append(mentions, m)
		}
	}

	targets := make([]string, 0, len(g.Members))
	seenTargets := make(map[string]bool)
	for _, m := range mentions {
		if m != senderHandle && !seenTargets[m] {
			seenTargets[m] = true
			targets = append(targets, m)
		}
	}
	if mentionAll {
		for _, h := range sortedHandles {
			if h != senderHandle && !seenTargets[h] {
				seenTargets[h] = true
				targets = append(targets, h)
			}
		}
	}

	halted := false
	haltReason := ""
	nextHop := req.Hop
	var dispatched []string

	switch {
	case g.Stopped && !bypassStop:
		halted = true
		haltReason = "stopped"
		dispatched = []string{}
	case len(targets) > 0 && g.MaxHops > 0 && req.Hop >= g.MaxHops:
		halted = true
		haltReason = "hop_limit_reached"
		dispatched = []string{}
	default:
		dispatched = targets
		if len(dispatched) > 0 {
			nextHop = req.Hop + 1
		}
	}

	msgID := generateID("gmsg")
	toJSON, _ := json.Marshal(explicitTo)
	mentionsJSON, _ := json.Marshal(mentions)
	dispatchedJSON, _ := json.Marshal(dispatched)
	haltedInt := 0
	if halted {
		haltedInt = 1
	}

	res, err := s.db.ExecContext(ctx, `
		INSERT INTO group_messages (
			id, group_id, sender_handle, sender_owner_id, sender_session_id,
			to_json, body, metadata_json, mentions_json, dispatched_json,
			hop, next_hop, halted, halt_reason, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, msgID, g.ID, senderHandle, strings.TrimSpace(req.SenderOwnerID), strings.TrimSpace(req.SenderSessionID),
		string(toJSON), req.Body, string(metadataBytes), string(mentionsJSON), string(dispatchedJSON),
		req.Hop, nextHop, haltedInt, haltReason, now)
	if err != nil {
		return model.GroupPostResult{}, fmt.Errorf("failed to persist group message: %w", err)
	}
	seq, _ := res.LastInsertId()

	msg := model.GroupMessage{
		Seq:             seq,
		ID:              msgID,
		GroupID:         g.ID,
		SenderHandle:    senderHandle,
		SenderOwnerID:   strings.TrimSpace(req.SenderOwnerID),
		SenderSessionID: strings.TrimSpace(req.SenderSessionID),
		To:              explicitTo,
		Body:            req.Body,
		Metadata:        req.Metadata,
		Mentions:        mentions,
		Dispatched:      dispatched,
		Hop:             req.Hop,
		NextHop:         nextHop,
		Halted:          halted,
		HaltReason:      haltReason,
		CreatedAt:       now,
	}

	if s.nc != nil {
		if b, mErr := json.Marshal(msg); mErr == nil {
			_ = s.nc.Publish("amg.group."+g.ID, b)
		}
	}

	var deliveredLive, heldOffline, undelivered []string
	for _, targetHandle := range dispatched {
		member := membersByHandle[targetHandle]
		notif := model.Notification{
			ID:      generateID("notif"),
			EventID: fmt.Sprintf("%s:%s", msgID, targetHandle),
			AppID:   "group",
			Summary: model.Summary{
				Title: formatGroupNotificationTitle(g, senderHandle),
				Body:  req.Body,
			},
			ReceivedAt: now,
		}
		frame := model.EndpointFrame{
			Kind:         model.EndpointFrameNotification,
			Notification: &notif,
		}

		if member.SessionID != "" {
			if s.deliverLiveToSessionLocked(ctx, member.SessionID, frame, now) {
				deliveredLive = append(deliveredLive, targetHandle)
			} else {
				undelivered = append(undelivered, targetHandle)
			}
			continue
		}

		primarySession, _ := s.newestActiveSessionForOwnerLocked(ctx, member.OwnerID, now)
		sentLive := false
		if primarySession != "" && s.deliverLiveToSessionLocked(ctx, primarySession, frame, now) {
			sentLive = true
		} else {
			sessions, _ := s.activeSessionsForOwnerLocked(ctx, member.OwnerID)
			for _, sid := range sessions {
				if sid == primarySession {
					continue
				}
				if s.deliverLiveToSessionLocked(ctx, sid, frame, now) {
					sentLive = true
					break
				}
			}
		}

		if sentLive {
			deliveredLive = append(deliveredLive, targetHandle)
		} else if g.Kind == model.GroupKindPersistent {
			_ = s.holdOwnerMailLocked(ctx, member.OwnerID, primarySession, frame, "group:"+g.ID)
			heldOffline = append(heldOffline, targetHandle)
		} else {
			undelivered = append(undelivered, targetHandle)
		}
	}

	return model.GroupPostResult{
		Message:         msg,
		UnknownMentions: unknown,
		DeliveredLive:   deliveredLive,
		HeldOffline:     heldOffline,
		Undelivered:     undelivered,
	}, nil
}

// ListGroupMessages returns chronological messages of an active or closed group,
// optionally split into addressed vs context for targetHandle.
func (s *Service) ListGroupMessages(ctx context.Context, idOrKey, targetHandle string, afterSeq int64, limit int) (model.GroupMessagesResponse, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	targetNorm := strings.ToLower(strings.TrimSpace(targetHandle))
	if targetNorm != "" {
		var err error
		targetNorm, err = NormalizeGroupHandle(targetNorm)
		if err != nil {
			return model.GroupMessagesResponse{}, err
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return model.GroupMessagesResponse{}, ErrClosed
	}

	g, err := s.getGroupLocked(ctx, idOrKey, s.currentUTC())
	if err != nil {
		return model.GroupMessagesResponse{}, err
	}

	rows, err := s.db.QueryContext(ctx, `
		SELECT seq, id, group_id, sender_handle, sender_owner_id, sender_session_id,
		       to_json, body, metadata_json, mentions_json, dispatched_json,
		       hop, next_hop, halted, halt_reason, created_at
		FROM group_messages
		WHERE group_id = ? AND seq > ?
		ORDER BY seq ASC
		LIMIT ?
	`, g.ID, afterSeq, limit)
	if err != nil {
		return model.GroupMessagesResponse{}, err
	}
	defer rows.Close()

	resp := model.GroupMessagesResponse{
		GroupID:   g.ID,
		Key:       g.Key,
		Kind:      g.Kind,
		Status:    g.Status,
		Stopped:   g.Stopped,
		Messages:  []model.GroupMessage{},
		Addressed: []model.GroupMessage{},
		Context:   []model.GroupMessage{},
	}

	for rows.Next() {
		var m model.GroupMessage
		var toJSON, metadataJSON, mentionsJSON, dispatchedJSON string
		var haltedInt int
		if err := rows.Scan(
			&m.Seq, &m.ID, &m.GroupID, &m.SenderHandle, &m.SenderOwnerID, &m.SenderSessionID,
			&toJSON, &m.Body, &metadataJSON, &mentionsJSON, &dispatchedJSON,
			&m.Hop, &m.NextHop, &haltedInt, &m.HaltReason, &m.CreatedAt,
		); err != nil {
			return model.GroupMessagesResponse{}, err
		}
		m.Halted = haltedInt != 0
		m.CreatedAt = m.CreatedAt.UTC()
		_ = json.Unmarshal([]byte(toJSON), &m.To)
		if metadataJSON != "" && metadataJSON != "{}" && metadataJSON != "null" {
			_ = json.Unmarshal([]byte(metadataJSON), &m.Metadata)
		}
		_ = json.Unmarshal([]byte(mentionsJSON), &m.Mentions)
		_ = json.Unmarshal([]byte(dispatchedJSON), &m.Dispatched)
		if m.Mentions == nil {
			m.Mentions = []string{}
		}
		if m.Dispatched == nil {
			m.Dispatched = []string{}
		}
		resp.Messages = append(resp.Messages, m)
		if targetNorm != "" {
			if messageAddressedTo(m, targetNorm) {
				resp.Addressed = append(resp.Addressed, m)
			} else {
				resp.Context = append(resp.Context, m)
			}
		}
	}
	return resp, rows.Err()
}

func messageAddressedTo(m model.GroupMessage, targetHandle string) bool {
	for _, t := range m.To {
		if t == targetHandle || t == "all" {
			return true
		}
	}
	for _, h := range m.Mentions {
		if h == targetHandle {
			return true
		}
	}
	for _, h := range m.Dispatched {
		if h == targetHandle {
			return true
		}
	}
	return false
}
