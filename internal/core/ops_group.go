package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode"

	"github.com/arcadia/amg/pkg/model"
)

var (
	opsGroupRoles = map[string]bool{
		"luna":     true,
		"hornet":   true,
		"operator": true,
		"watcher":  true,
	}
	opsGroupPurposes = map[string]bool{
		model.OpsGroupPurposeStatus:   true,
		model.OpsGroupPurposeQuestion: true,
		model.OpsGroupPurposeHandoff:  true,
	}
	reFenceOpen     = regexp.MustCompile("^\\s{0,3}(`{3,}|~{3,})")
	reBlockquote    = regexp.MustCompile(`^\s{0,3}>`)
	reIndentCode    = regexp.MustCompile(`^(?:\t| {4})\S`)
	reHTMLComment   = regexp.MustCompile(`<!--[\s\S]*?-->`)
	reInlineCode    = regexp.MustCompile("`+[^`]+`+")
	reURLPattern    = regexp.MustCompile(`https?://[^\s)>'"]+`)
	reEmailPattern  = regexp.MustCompile(`[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}`)
	reMentionToken  = regexp.MustCompile(`@([A-Za-z][A-Za-z0-9_-]*)`)
)

// IsValidOpsGroupRole reports whether role is one of the 4 persistent roles.
// task-owner / worker / subagent identities are explicitly excluded from ops_group.
func IsValidOpsGroupRole(role string) (string, bool) {
	norm := strings.ToLower(strings.TrimSpace(role))
	return norm, opsGroupRoles[norm]
}

// MaskMarkdownUnaddressed strips fenced code blocks, indented code, blockquotes,
// inline code spans, HTML comments, URLs, and emails so @Name mentions only fire
// in conversational prose.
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

// ExtractOpsGroupMentions returns ordered deduplicated persistent roles
// mentioned in Markdown prose, plus any unrecognized @tokens.
func ExtractOpsGroupMentions(text string) (mentions []string, unknown []string) {
	masked := MaskMarkdownUnaddressed(text)
	seen := map[string]bool{}
	mentions = []string{}
	unknown = []string{}

	locs := reMentionToken.FindAllStringSubmatchIndex(masked, -1)
	for _, loc := range locs {
		start := loc[0]
		if start > 0 {
			prevRune := rune(0)
			for _, r := range masked[:start] {
				prevRune = r
			}
			if !isMentionBoundaryPrev(prevRune) {
				continue
			}
		}
		role := strings.ToLower(masked[loc[2]:loc[3]])
		if seen[role] {
			continue
		}
		seen[role] = true
		if opsGroupRoles[role] {
			mentions = append(mentions, role)
		} else {
			unknown = append(unknown, role)
		}
	}
	return mentions, unknown
}

// UpsertOpsGroup creates or updates a project-scoped persistent ops group.
func (s *Service) UpsertOpsGroup(ctx context.Context, req model.OpsGroupUpsertRequest) (model.OpsGroup, error) {
	projectKey := strings.TrimSpace(req.ProjectKey)
	if projectKey == "" {
		return model.OpsGroup{}, fmt.Errorf("%w: project_key is required", ErrInvalid)
	}
	if len(req.Members) == 0 {
		return model.OpsGroup{}, fmt.Errorf("%w: at least one persistent role member is required", ErrInvalid)
	}
	seenRoles := map[string]bool{}
	normalized := make([]model.OpsGroupMember, 0, len(req.Members))
	for _, m := range req.Members {
		role, ok := IsValidOpsGroupRole(m.Role)
		if !ok {
			return model.OpsGroup{}, fmt.Errorf("%w: ops_group forbids role %q (only luna, hornet, operator, watcher allowed)", ErrInvalid, m.Role)
		}
		ownerID := strings.TrimSpace(m.OwnerID)
		if ownerID == "" {
			return model.OpsGroup{}, fmt.Errorf("%w: member %q requires non-empty owner_id", ErrInvalid, role)
		}
		if seenRoles[role] {
			return model.OpsGroup{}, fmt.Errorf("%w: duplicate ops_group role %q", ErrInvalid, role)
		}
		seenRoles[role] = true
		normalized = append(normalized, model.OpsGroupMember{Role: role, OwnerID: ownerID})
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return model.OpsGroup{}, ErrClosed
	}

	now := s.currentUTC()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.OpsGroup{}, err
	}
	defer func() { _ = tx.Rollback() }()

	groupID := strings.TrimSpace(req.ID)
	if groupID == "" {
		var existingID string
		if err := tx.QueryRowContext(ctx, `SELECT id FROM ops_groups WHERE project_key = ?`, projectKey).Scan(&existingID); err == nil {
			groupID = existingID
		} else {
			groupID = generateID("grp")
		}
	}

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO ops_groups (id, project_key, title, stopped, stopped_by, created_at, updated_at)
		VALUES (?, ?, ?, 0, '', ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			project_key = excluded.project_key,
			title = excluded.title,
			updated_at = excluded.updated_at
	`, groupID, projectKey, strings.TrimSpace(req.Title), now, now); err != nil {
		return model.OpsGroup{}, fmt.Errorf("failed to upsert ops group: %w", err)
	}

	if _, err := tx.ExecContext(ctx, `DELETE FROM ops_group_members WHERE group_id = ?`, groupID); err != nil {
		return model.OpsGroup{}, err
	}
	for _, m := range normalized {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO ops_group_members (group_id, role, owner_id) VALUES (?, ?, ?)
		`, groupID, m.Role, m.OwnerID); err != nil {
			return model.OpsGroup{}, err
		}
	}
	if err := tx.Commit(); err != nil {
		return model.OpsGroup{}, err
	}
	return s.getOpsGroupLocked(ctx, groupID)
}

func (s *Service) getOpsGroupLocked(ctx context.Context, groupID string) (model.OpsGroup, error) {
	var g model.OpsGroup
	var stoppedInt int
	var stoppedAt sql.NullTime
	err := s.db.QueryRowContext(ctx, `
		SELECT id, project_key, title, stopped, stopped_by, stopped_at, created_at, updated_at
		FROM ops_groups WHERE id = ? OR project_key = ? LIMIT 1
	`, groupID, groupID).Scan(&g.ID, &g.ProjectKey, &g.Title, &stoppedInt, &g.StoppedBy, &stoppedAt, &g.CreatedAt, &g.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return model.OpsGroup{}, ErrNotFound
	}
	if err != nil {
		return model.OpsGroup{}, err
	}
	g.Stopped = stoppedInt != 0
	if stoppedAt.Valid {
		t := stoppedAt.Time.UTC()
		g.StoppedAt = &t
	}
	g.CreatedAt = g.CreatedAt.UTC()
	g.UpdatedAt = g.UpdatedAt.UTC()

	rows, err := s.db.QueryContext(ctx, `SELECT role, owner_id FROM ops_group_members WHERE group_id = ? ORDER BY role`, g.ID)
	if err != nil {
		return model.OpsGroup{}, err
	}
	defer rows.Close()
	g.Members = []model.OpsGroupMember{}
	for rows.Next() {
		var m model.OpsGroupMember
		if err := rows.Scan(&m.Role, &m.OwnerID); err != nil {
			return model.OpsGroup{}, err
		}
		g.Members = append(g.Members, m)
	}
	return g, rows.Err()
}

// GetOpsGroup fetches an ops group by id or project_key.
func (s *Service) GetOpsGroup(ctx context.Context, idOrProject string) (model.OpsGroup, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return model.OpsGroup{}, ErrClosed
	}
	return s.getOpsGroupLocked(ctx, strings.TrimSpace(idOrProject))
}

// ListOpsGroups lists all registered project ops groups.
func (s *Service) ListOpsGroups(ctx context.Context) ([]model.OpsGroup, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}
	rows, err := s.db.QueryContext(ctx, `SELECT id FROM ops_groups ORDER BY updated_at DESC, id ASC`)
	if err != nil {
		return nil, err
	}
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, err
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()

	groups := make([]model.OpsGroup, 0, len(ids))
	for _, id := range ids {
		g, err := s.getOpsGroupLocked(ctx, id)
		if err == nil {
			groups = append(groups, g)
		}
	}
	return groups, nil
}

// SetOpsGroupStopped toggles human emergency stop on an ops group, truncating any
// subsequent automated handoff chain and cancelling pending ops-group doorbells.
func (s *Service) SetOpsGroupStopped(ctx context.Context, groupID string, stopped bool, by string) (model.OpsGroup, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return model.OpsGroup{}, ErrClosed
	}
	g, err := s.getOpsGroupLocked(ctx, strings.TrimSpace(groupID))
	if err != nil {
		return model.OpsGroup{}, err
	}
	now := s.currentUTC()
	stoppedInt := 0
	var stoppedAt any
	if stopped {
		stoppedInt = 1
		stoppedAt = now
	}
	by = strings.TrimSpace(by)
	if by == "" {
		by = "human"
	}
	if _, err := s.db.ExecContext(ctx, `
		UPDATE ops_groups SET stopped = ?, stopped_by = ?, stopped_at = ?, updated_at = ? WHERE id = ?
	`, stoppedInt, by, stoppedAt, now, g.ID); err != nil {
		return model.OpsGroup{}, err
	}
	if stopped {
		_, _ = s.db.ExecContext(ctx, `
			UPDATE owner_mail_holds SET status = ? WHERE status = ? AND reason = ?
		`, model.MailHoldStatusEvicted, model.MailHoldStatusHeld, "ops_group:"+g.ID)
	}
	return s.getOpsGroupLocked(ctx, g.ID)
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

// PostOpsGroupMessage persists a typed peer message inside a persistent ops group,
// delivers Markdown-masked @Name doorbells (capped at MaxOpsGroupHops=4 and truncated
// when Stopped), and holds doorbells for offline persistent roles.
func (s *Service) PostOpsGroupMessage(ctx context.Context, req model.OpsGroupPostRequest) (model.OpsGroupPostResult, error) {
	purpose := strings.ToLower(strings.TrimSpace(req.Purpose))
	if !opsGroupPurposes[purpose] {
		return model.OpsGroupPostResult{}, fmt.Errorf("%w: unsupported ops_group purpose %q (expected status|question|handoff)", ErrInvalid, req.Purpose)
	}
	if req.Hop < 0 {
		return model.OpsGroupPostResult{}, fmt.Errorf("%w: hop must be >= 0", ErrInvalid)
	}
	senderRaw := strings.ToLower(strings.TrimSpace(req.SenderRole))
	if senderRaw != "human" {
		if _, ok := opsGroupRoles[senderRaw]; !ok {
			return model.OpsGroupPostResult{}, fmt.Errorf("%w: sender_role %q cannot post in ops_group", ErrForbidden, req.SenderRole)
		}
	}
	toRole := strings.ToLower(strings.TrimSpace(req.ToRole))
	if toRole != "" && !opsGroupRoles[toRole] {
		return model.OpsGroupPostResult{}, fmt.Errorf("%w: to_role %q is not a valid persistent role", ErrInvalid, req.ToRole)
	}
	if strings.TrimSpace(req.Body) == "" {
		return model.OpsGroupPostResult{}, fmt.Errorf("%w: message body is required", ErrInvalid)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return model.OpsGroupPostResult{}, ErrClosed
	}

	g, err := s.getOpsGroupLocked(ctx, strings.TrimSpace(req.GroupID))
	if err != nil {
		return model.OpsGroupPostResult{}, err
	}
	memberOwners := make(map[string]string, len(g.Members))
	for _, m := range g.Members {
		memberOwners[m.Role] = m.OwnerID
	}
	if senderRaw != "human" {
		if _, ok := memberOwners[senderRaw]; !ok {
			return model.OpsGroupPostResult{}, fmt.Errorf("%w: role %q is not a member of group %q", ErrForbidden, senderRaw, g.ID)
		}
	}

	mentions, unknown := ExtractOpsGroupMentions(req.Body)
	if toRole != "" {
		hasExplicit := false
		for _, m := range mentions {
			if m == toRole {
				hasExplicit = true
				break
			}
		}
		if !hasExplicit {
			mentions = append([]string{toRole}, mentions...)
		}
	}

	targets := make([]string, 0, len(mentions))
	for _, role := range mentions {
		if role == senderRaw {
			continue
		}
		if _, isMember := memberOwners[role]; isMember {
			targets = append(targets, role)
		}
	}

	halted := false
	haltReason := ""
	nextHop := req.Hop
	var dispatched []string

	if g.Stopped && senderRaw != "human" {
		halted = true
		haltReason = "stopped_by_human"
		dispatched = []string{}
	} else if len(targets) > 0 && req.Hop >= model.MaxOpsGroupHops {
		halted = true
		haltReason = "hop_limit_reached"
		dispatched = []string{}
	} else {
		dispatched = targets
		if len(dispatched) > 0 {
			nextHop = req.Hop + 1
		}
	}

	now := s.currentUTC()
	msgID := generateID("ogm")
	mentionsJSON, _ := json.Marshal(mentions)
	dispatchedJSON, _ := json.Marshal(dispatched)
	haltedInt := 0
	if halted {
		haltedInt = 1
	}

	res, err := s.db.ExecContext(ctx, `
		INSERT INTO ops_group_messages (
			id, group_id, sender_role, to_role, purpose, body,
			mentions_json, dispatched_roles_json, hop, next_hop, halted, halt_reason, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, msgID, g.ID, senderRaw, toRole, purpose, req.Body, string(mentionsJSON), string(dispatchedJSON),
		req.Hop, nextHop, haltedInt, haltReason, now)
	if err != nil {
		return model.OpsGroupPostResult{}, fmt.Errorf("failed to persist ops group message: %w", err)
	}
	seq, _ := res.LastInsertId()

	msg := model.OpsGroupMessage{
		Seq:             seq,
		ID:              msgID,
		GroupID:         g.ID,
		SenderRole:      senderRaw,
		ToRole:          toRole,
		Purpose:         purpose,
		Body:            req.Body,
		Mentions:        mentions,
		DispatchedRoles: dispatched,
		Hop:             req.Hop,
		NextHop:         nextHop,
		Halted:          halted,
		HaltReason:      haltReason,
		CreatedAt:       now,
	}

	if s.nc != nil {
		if b, mErr := json.Marshal(msg); mErr == nil {
			_ = s.nc.Publish("amg.ops_group."+g.ID, b)
		}
	}

	var deliveredLive, heldOffline []string
	for _, targetRole := range dispatched {
		ownerID := memberOwners[targetRole]
		sessionID, _ := s.newestActiveSessionForOwnerLocked(ctx, ownerID, now)
		notif := model.Notification{
			ID:      generateID("notif"),
			EventID: fmt.Sprintf("%s:%s", msgID, targetRole),
			AppID:   "ops_group",
			Summary: model.Summary{
				Title: fmt.Sprintf("[%s] %s (%s)", g.ProjectKey, senderRaw, purpose),
				Body:  req.Body,
			},
			ReceivedAt: now,
		}
		frame := model.EndpointFrame{
			Kind:         model.EndpointFrameNotification,
			Notification: &notif,
		}
		if sessionID != "" && s.pushEndpoint(sessionID, frame) {
			deliveredLive = append(deliveredLive, targetRole)
		} else {
			_ = s.holdOwnerMailLocked(ctx, ownerID, sessionID, frame, "ops_group:"+g.ID)
			heldOffline = append(heldOffline, targetRole)
		}
	}

	return model.OpsGroupPostResult{
		Message:         msg,
		UnknownMentions: unknown,
		DeliveredLive:   deliveredLive,
		HeldOffline:     heldOffline,
	}, nil
}

// ListOpsGroupMessages returns chronological group messages partitioned into
// `Addressed` (for targetRole) and `Context` (all other messages).
func (s *Service) ListOpsGroupMessages(ctx context.Context, groupID, targetRole string, afterSeq int64, limit int) (model.OpsGroupMessagesResponse, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	targetNorm := strings.ToLower(strings.TrimSpace(targetRole))
	if targetNorm != "" && !opsGroupRoles[targetNorm] {
		return model.OpsGroupMessagesResponse{}, fmt.Errorf("%w: invalid target role %q", ErrInvalid, targetRole)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return model.OpsGroupMessagesResponse{}, ErrClosed
	}

	g, err := s.getOpsGroupLocked(ctx, strings.TrimSpace(groupID))
	if err != nil {
		return model.OpsGroupMessagesResponse{}, err
	}

	rows, err := s.db.QueryContext(ctx, `
		SELECT seq, id, group_id, sender_role, to_role, purpose, body,
		       mentions_json, dispatched_roles_json, hop, next_hop, halted, halt_reason, created_at
		FROM ops_group_messages
		WHERE group_id = ? AND seq > ?
		ORDER BY seq ASC
		LIMIT ?
	`, g.ID, afterSeq, limit)
	if err != nil {
		return model.OpsGroupMessagesResponse{}, err
	}
	defer rows.Close()

	resp := model.OpsGroupMessagesResponse{
		GroupID:    g.ID,
		ProjectKey: g.ProjectKey,
		Stopped:    g.Stopped,
		Messages:   []model.OpsGroupMessage{},
		Addressed:  []model.OpsGroupMessage{},
		Context:    []model.OpsGroupMessage{},
	}

	for rows.Next() {
		var m model.OpsGroupMessage
		var mentionsJSON, dispatchedJSON string
		var haltedInt int
		if err := rows.Scan(
			&m.Seq, &m.ID, &m.GroupID, &m.SenderRole, &m.ToRole, &m.Purpose, &m.Body,
			&mentionsJSON, &dispatchedJSON, &m.Hop, &m.NextHop, &haltedInt, &m.HaltReason, &m.CreatedAt,
		); err != nil {
			return model.OpsGroupMessagesResponse{}, err
		}
		m.Halted = haltedInt != 0
		m.CreatedAt = m.CreatedAt.UTC()
		_ = json.Unmarshal([]byte(mentionsJSON), &m.Mentions)
		_ = json.Unmarshal([]byte(dispatchedJSON), &m.DispatchedRoles)
		if m.Mentions == nil {
			m.Mentions = []string{}
		}
		if m.DispatchedRoles == nil {
			m.DispatchedRoles = []string{}
		}
		resp.Messages = append(resp.Messages, m)
		if targetNorm != "" {
			isAddressed := m.ToRole == targetNorm
			if !isAddressed {
				for _, r := range m.Mentions {
					if r == targetNorm {
						isAddressed = true
						break
					}
				}
			}
			if isAddressed {
				resp.Addressed = append(resp.Addressed, m)
			} else {
				resp.Context = append(resp.Context, m)
			}
		}
	}
	return resp, rows.Err()
}
