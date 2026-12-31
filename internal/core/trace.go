package core

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

// TraceSchemaV1 is the stable schema identifier for TraceReport responses.
const TraceSchemaV1 = "amg.trace.v1"

// TraceTimelineEntry is one chronological fact observed while tracing an ID
// across Core tables and optional domain hooks.
type TraceTimelineEntry struct {
	At     time.Time `json:"at"`
	Stage  string    `json:"stage"`
	Status string    `json:"status,omitempty"`
	Actor  string    `json:"actor,omitempty"`
	Target string    `json:"target,omitempty"`
	RefID  string    `json:"ref_id,omitempty"`
	Detail string    `json:"detail,omitempty"`
}

// TraceReport is the read-only amg.trace.v1 payload returned by Trace.
type TraceReport struct {
	Schema      string               `json:"schema"`
	Query       string               `json:"query"`
	MatchedKind string               `json:"matched_kind"`
	Summary     map[string]any       `json:"summary"`
	Timeline    []TraceTimelineEntry `json:"timeline"`
	RelatedIDs  map[string][]string  `json:"related_ids"`
}

// TaskTraceSnapshot is the read-only task view an outer layer (such as
// internal/api) may provide to TraceWithOptions without introducing a package
// cycle between core and taskapp.
type TaskTraceSnapshot struct {
	ID              string               `json:"id"`
	Key             string               `json:"key,omitempty"`
	Status          string               `json:"status"`
	CallerSessionID string               `json:"caller_session_id,omitempty"`
	CallerOwnerID   string               `json:"caller_owner_id,omitempty"`
	AssigneeKind    string               `json:"assignee_kind,omitempty"`
	AssigneeID      string               `json:"assignee_id,omitempty"`
	AcceptSessionID string               `json:"accept_session_id,omitempty"`
	Title           string               `json:"title,omitempty"`
	CreatedAt       time.Time            `json:"created_at"`
	UpdatedAt       time.Time            `json:"updated_at"`
	TerminalAt      *time.Time           `json:"terminal_at,omitempty"`
	Timeline        []TraceTimelineEntry `json:"timeline,omitempty"`
}

// TaskLookupFunc optionally resolves a task snapshot by ID or key.
type TaskLookupFunc func(ctx context.Context, taskID string) (*TaskTraceSnapshot, bool, error)

// TraceOptions carries optional read-only domain hooks for TraceWithOptions.
type TraceOptions struct {
	LookupTask TaskLookupFunc
}

type traceEventRow struct {
	ID            string
	AppID         string
	Type          string
	Channel       string
	ResourceID    string
	CorrelationID string
	DedupKey      string
	AudienceMode  string
	OccurredAt    time.Time
	ReceivedAt    time.Time
}

type traceTriggerRow struct {
	ID        string
	EventID   string
	RuleID    string
	AgentID   string
	SessionID string
	Status    string
	Error     string
	CreatedAt time.Time
}

type traceNotificationRow struct {
	ID           string
	SubscriberID string
	EventID      string
	AppID        string
	ReceivedAt   time.Time
}

type traceBehaviorRow struct {
	ID             string
	EventID        string
	SubscriberID   string
	SubscriptionID string
	BehaviorID     string
	Point          string
	Status         string
	Error          string
	CreatedAt      time.Time
	CompletedAt    *time.Time
}

type traceAdmissionRow struct {
	OperationID       string
	EventID           string
	AppID             string
	EventType         string
	DispatchKind      string
	TaskID            string
	EffectID          string
	InboxID           string
	ReceiverSessionID string
	AdmissionState    string
	LiveDeliveryState string
	Result            string
	Reason            string
	CreatedAt         time.Time
	UpdatedAt         time.Time
}

type traceGrantRow struct {
	ID              string
	TaskID          string
	ParentSessionID string
	ChildSessionID  string
	State           string
	CreatedAt       time.Time
	ClosedAt        *time.Time
}

type traceMailHoldRow struct {
	ID                 string
	OwnerID            string
	SourceSessionID    string
	EventID            string
	AppID              string
	FrameKind          string
	Reason             string
	Status             string
	HeldAt             time.Time
	DeliveredSessionID string
	DeliveredAt        *time.Time
}

type traceReplyClaimRow struct {
	AppID          string
	ResourceID     string
	InboundEventID string
	OwnerID        string
	SessionID      string
	ConversationID string
	SendState      string
	AbandonReason  string
	MessageID      string
	ClaimedAt      time.Time
	SentAt         *time.Time
}

type traceGroupMsgRow struct {
	ID              string
	GroupID         string
	SenderHandle    string
	SenderOwnerID   string
	SenderSessionID string
	Hop             int
	Halted          bool
	HaltReason      string
	CreatedAt       time.Time
}

type traceDMMsgRow struct {
	ID              string
	DMID            string
	SenderKind      string
	SenderID        string
	SenderSessionID string
	OperationID     string
	DeliveryState   string
	CreatedAt       time.Time
}

// Trace performs a read-only cross-table lookup for id. When callerSessionID is
// non-empty, only records authorized for that session (or its stable owner_id)
// are returned; matching private records fail closed with ErrForbidden.
func (s *Service) Trace(ctx context.Context, callerSessionID, id string) (TraceReport, error) {
	return s.TraceWithOptions(ctx, callerSessionID, id, TraceOptions{})
}

// TraceWithOptions performs Trace with optional domain hooks (such as taskapp
// lookup supplied by the API layer).
func (s *Service) TraceWithOptions(ctx context.Context, callerSessionID, id string, opts TraceOptions) (TraceReport, error) {
	callerSessionID = strings.TrimSpace(callerSessionID)
	query := strings.TrimSpace(id)
	if query == "" {
		return TraceReport{}, fmt.Errorf("%w: trace id is required", ErrInvalid)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return TraceReport{}, ErrClosed
	}

	scoped := callerSessionID != ""
	callerOwnerID := ""
	callerStatus := ""
	if scoped {
		var kind string
		err := s.db.QueryRowContext(ctx, `SELECT kind, status, COALESCE(owner_id, '') FROM subscribers WHERE id = ?`, callerSessionID).Scan(&kind, &callerStatus, &callerOwnerID)
		if errors.Is(err, sql.ErrNoRows) {
			return TraceReport{}, ErrSessionNotFound
		}
		if err != nil {
			return TraceReport{}, err
		}
		if kind != "session" {
			return TraceReport{}, fmt.Errorf("%w: subscriber %s is a %s, not a session", ErrInvalid, callerSessionID, kind)
		}
		callerOwnerID = strings.TrimSpace(callerOwnerID)
	}
	callerActiveOwnerID := ""
	if callerStatus == "active" && callerOwnerID != "" && !strings.HasPrefix(strings.ToLower(callerOwnerID), "superseded:") {
		callerActiveOwnerID = callerOwnerID
	}
	dmTraceCaller := dmCaller{
		scoped:        scoped,
		sessionID:     callerSessionID,
		status:        callerStatus,
		activeOwnerID: callerActiveOwnerID,
	}

	report := TraceReport{
		Schema:     TraceSchemaV1,
		Query:      query,
		Summary:    map[string]any{},
		Timeline:   []TraceTimelineEntry{},
		RelatedIDs: map[string][]string{},
	}

	eventSet := map[string]traceEventRow{}
	triggerSet := map[string]traceTriggerRow{}
	notifSet := map[string]traceNotificationRow{}
	behaviorSet := map[string]traceBehaviorRow{}
	admissionSet := map[string]traceAdmissionRow{}
	grantSet := map[string]traceGrantRow{}
	holdSet := map[string]traceMailHoldRow{}
	replySet := map[string]traceReplyClaimRow{}
	groupMsgSet := map[string]traceGroupMsgRow{}
	groupSet := map[string]model.Group{}
	dmMsgSet := map[string]traceDMMsgRow{}
	dmSet := map[string]model.DM{}
	taskIDs := map[string]struct{}{}
	eventIDs := map[string]struct{}{}
	seenAnyMatch := false
	seenForbiddenMatch := false

	// Seed direct matches across all Core tables.
	if rows, err := s.queryTraceEventsLocked(ctx, `SELECT id, app_id, type, COALESCE(channel, ''), COALESCE(resource_id, ''), COALESCE(correlation_id, ''), COALESCE(dedup_key, ''), COALESCE(audience_mode, ''), occurred_at, received_at FROM events WHERE id = ? OR correlation_id = ? OR dedup_key = ?`, query, query, query); err != nil {
		return TraceReport{}, err
	} else if len(rows) > 0 {
		seenAnyMatch = true
		if report.MatchedKind == "" {
			report.MatchedKind = "event"
		}
		for _, r := range rows {
			eventIDs[r.ID] = struct{}{}
			eventSet[r.ID] = r
		}
	}

	if rows, err := s.queryTraceTriggersLocked(ctx, `SELECT id, event_id, rule_id, agent_id, COALESCE(session_id, ''), status, COALESCE(error, ''), created_at FROM triggers WHERE id = ? OR event_id = ? OR session_id = ?`, query, query, query); err != nil {
		return TraceReport{}, err
	} else if len(rows) > 0 {
		seenAnyMatch = true
		if report.MatchedKind == "" {
			report.MatchedKind = "trigger"
		}
		for _, r := range rows {
			triggerSet[r.ID] = r
			if r.EventID != "" {
				eventIDs[r.EventID] = struct{}{}
			}
		}
	}

	if rows, err := s.queryTraceNotificationsLocked(ctx, `SELECT id, subscriber_id, event_id, app_id, received_at FROM notifications WHERE id = ? OR event_id = ?`, query, query); err != nil {
		return TraceReport{}, err
	} else if len(rows) > 0 {
		seenAnyMatch = true
		if report.MatchedKind == "" {
			report.MatchedKind = "notification"
		}
		for _, r := range rows {
			notifSet[r.ID] = r
			if r.EventID != "" {
				eventIDs[r.EventID] = struct{}{}
			}
		}
	}

	if rows, err := s.queryTraceBehaviorsLocked(ctx, `SELECT id, event_id, subscriber_id, COALESCE(subscription_id, ''), behavior_id, point, status, COALESCE(error, ''), created_at, completed_at FROM behavior_results WHERE id = ? OR event_id = ?`, query, query); err != nil {
		return TraceReport{}, err
	} else if len(rows) > 0 {
		seenAnyMatch = true
		if report.MatchedKind == "" {
			report.MatchedKind = "behavior"
		}
		for _, r := range rows {
			behaviorSet[r.ID] = r
			if r.EventID != "" {
				eventIDs[r.EventID] = struct{}{}
			}
		}
	}

	if rows, err := s.queryTraceAdmissionsLocked(ctx, `SELECT operation_id, event_id, app_id, event_type, dispatch_kind, task_id, effect_id, inbox_id, receiver_session_id, admission_state, live_delivery_state, result, reason, created_at, updated_at FROM targeted_event_admissions WHERE operation_id = ? OR event_id = ? OR task_id = ? OR effect_id = ?`, query, query, query, query); err != nil {
		return TraceReport{}, err
	} else if len(rows) > 0 {
		seenAnyMatch = true
		if report.MatchedKind == "" {
			if rows[0].TaskID == query {
				report.MatchedKind = "task"
			} else {
				report.MatchedKind = "admission"
			}
		}
		for _, r := range rows {
			admissionSet[r.OperationID] = r
			if r.EventID != "" {
				eventIDs[r.EventID] = struct{}{}
			}
			if r.TaskID != "" {
				taskIDs[r.TaskID] = struct{}{}
			}
		}
	}

	if rows, err := s.queryTraceGrantsLocked(ctx, `SELECT id, task_id, parent_session_id, child_session_id, state, created_at, closed_at FROM task_participant_grants WHERE id = ? OR task_id = ?`, query, query); err != nil {
		return TraceReport{}, err
	} else if len(rows) > 0 {
		seenAnyMatch = true
		if report.MatchedKind == "" {
			if rows[0].TaskID == query {
				report.MatchedKind = "task"
			} else {
				report.MatchedKind = "grant"
			}
		}
		for _, r := range rows {
			grantSet[r.ID] = r
			if r.TaskID != "" {
				taskIDs[r.TaskID] = struct{}{}
			}
		}
	}

	if rows, err := s.queryTraceMailHoldsLocked(ctx, `SELECT id, owner_id, source_session_id, event_id, app_id, frame_kind, reason, status, held_at, delivered_session_id, delivered_at FROM owner_mail_holds WHERE id = ? OR event_id = ?`, query, query); err != nil {
		return TraceReport{}, err
	} else if len(rows) > 0 {
		seenAnyMatch = true
		if report.MatchedKind == "" {
			report.MatchedKind = "hold"
		}
		for _, r := range rows {
			holdSet[r.ID] = r
			if r.EventID != "" {
				eventIDs[r.EventID] = struct{}{}
			}
		}
	}

	if rows, err := s.queryTraceReplyClaimsLocked(ctx, `SELECT app_id, resource_id, inbound_event_id, owner_id, session_id, conversation_id, send_state, abandon_reason, message_id, claimed_at, sent_at FROM bot_channel_reply_claims WHERE inbound_event_id = ? OR message_id = ?`, query, query); err != nil {
		return TraceReport{}, err
	} else if len(rows) > 0 {
		seenAnyMatch = true
		if report.MatchedKind == "" {
			report.MatchedKind = "reply_claim"
		}
		for _, r := range rows {
			key := r.AppID + ":" + r.ResourceID + ":" + r.InboundEventID
			replySet[key] = r
			if r.InboundEventID != "" {
				eventIDs[r.InboundEventID] = struct{}{}
			}
		}
	}

	// Groups (id or group_key) and group_messages (id).
	if groupID, err := s.resolveGroupIDLocked(ctx, query); err == nil {
		if g, gErr := s.getGroupLocked(ctx, groupID, s.currentUTC()); gErr == nil {
			seenAnyMatch = true
			if report.MatchedKind == "" {
				report.MatchedKind = "group"
			}
			groupSet[g.ID] = g
			if msgs, mErr := s.queryTraceGroupMessagesLocked(ctx, `SELECT id, group_id, sender_handle, sender_owner_id, sender_session_id, hop, halted, halt_reason, created_at FROM group_messages WHERE group_id = ? ORDER BY seq ASC`, g.ID); mErr == nil {
				for _, m := range msgs {
					groupMsgSet[m.ID] = m
				}
			}
		}
	} else if errors.Is(err, ErrAmbiguous) {
		return TraceReport{}, err
	} else if !errors.Is(err, ErrNotFound) {
		return TraceReport{}, err
	}
	if msgs, err := s.queryTraceGroupMessagesLocked(ctx, `SELECT id, group_id, sender_handle, sender_owner_id, sender_session_id, hop, halted, halt_reason, created_at FROM group_messages WHERE id = ?`, query); err != nil {
		return TraceReport{}, err
	} else if len(msgs) > 0 {
		seenAnyMatch = true
		if report.MatchedKind == "" {
			report.MatchedKind = "group_message"
		}
		for _, m := range msgs {
			groupMsgSet[m.ID] = m
			if _, ok := groupSet[m.GroupID]; !ok {
				if g, gErr := s.getGroupLocked(ctx, m.GroupID, s.currentUTC()); gErr == nil {
					groupSet[g.ID] = g
				}
			}
		}
	}

	// DMs (id or pair_key) and dm_messages (id or operation_id).
	if dmIDs, err := s.queryTraceDMIDsLocked(ctx, `SELECT id FROM dms WHERE id = ? OR pair_key = ? ORDER BY updated_at DESC, created_at DESC`, query, query); err != nil {
		return TraceReport{}, err
	} else if len(dmIDs) > 0 {
		seenAnyMatch = true
		if report.MatchedKind == "" {
			report.MatchedKind = "dm"
		}
		for _, dmID := range dmIDs {
			if dm, dErr := s.loadDMRowLocked(ctx, dmID); dErr == nil {
				dmSet[dm.ID] = dm
				if msgs, mErr := s.queryTraceDMMessagesLocked(ctx, `SELECT id, dm_id, sender_kind, sender_id, sender_session_id, operation_id, delivery_state, created_at FROM dm_messages WHERE dm_id = ? ORDER BY seq ASC`, dm.ID); mErr == nil {
					for _, m := range msgs {
						dmMsgSet[m.ID] = m
					}
				}
			}
		}
	}
	if msgs, err := s.queryTraceDMMessagesLocked(ctx, `SELECT id, dm_id, sender_kind, sender_id, sender_session_id, operation_id, delivery_state, created_at FROM dm_messages WHERE id = ? OR (operation_id != '' AND operation_id = ?)`, query, query); err != nil {
		return TraceReport{}, err
	} else if len(msgs) > 0 {
		seenAnyMatch = true
		if report.MatchedKind == "" {
			report.MatchedKind = "dm_message"
		}
		for _, m := range msgs {
			dmMsgSet[m.ID] = m
			if _, ok := dmSet[m.DMID]; !ok {
				if dm, dErr := s.loadDMRowLocked(ctx, m.DMID); dErr == nil {
					dmSet[dm.ID] = dm
				}
			}
		}
	}

	// Optional taskapp lookup for the query itself and any referenced task IDs.
	taskSnapshots := map[string]*TaskTraceSnapshot{}
	if opts.LookupTask != nil {
		taskIDsToCheck := map[string]struct{}{query: {}}
		for tid := range taskIDs {
			taskIDsToCheck[tid] = struct{}{}
		}
		for tid := range taskIDsToCheck {
			snap, ok, err := opts.LookupTask(ctx, tid)
			if err != nil {
				return TraceReport{}, err
			}
			if ok && snap != nil {
				seenAnyMatch = true
				taskSnapshots[snap.ID] = snap
				taskIDs[snap.ID] = struct{}{}
				if tid == query && report.MatchedKind == "" {
					report.MatchedKind = "task"
				}
			}
		}
	}

	if !seenAnyMatch {
		return TraceReport{}, fmt.Errorf("%w: no trace record found for %q", ErrNotFound, query)
	}

	// Expand related rows for every collected event ID and task ID.
	for eid := range eventIDs {
		if _, ok := eventSet[eid]; !ok {
			if rows, err := s.queryTraceEventsLocked(ctx, `SELECT id, app_id, type, COALESCE(channel, ''), COALESCE(resource_id, ''), COALESCE(correlation_id, ''), COALESCE(dedup_key, ''), COALESCE(audience_mode, ''), occurred_at, received_at FROM events WHERE id = ?`, eid); err == nil {
				for _, r := range rows {
					eventSet[r.ID] = r
				}
			}
		}
		if rows, err := s.queryTraceTriggersLocked(ctx, `SELECT id, event_id, rule_id, agent_id, COALESCE(session_id, ''), status, COALESCE(error, ''), created_at FROM triggers WHERE event_id = ?`, eid); err == nil {
			for _, r := range rows {
				triggerSet[r.ID] = r
			}
		}
		if rows, err := s.queryTraceNotificationsLocked(ctx, `SELECT id, subscriber_id, event_id, app_id, received_at FROM notifications WHERE event_id = ?`, eid); err == nil {
			for _, r := range rows {
				notifSet[r.ID] = r
			}
		}
		if rows, err := s.queryTraceBehaviorsLocked(ctx, `SELECT id, event_id, subscriber_id, COALESCE(subscription_id, ''), behavior_id, point, status, COALESCE(error, ''), created_at, completed_at FROM behavior_results WHERE event_id = ?`, eid); err == nil {
			for _, r := range rows {
				behaviorSet[r.ID] = r
			}
		}
		if rows, err := s.queryTraceAdmissionsLocked(ctx, `SELECT operation_id, event_id, app_id, event_type, dispatch_kind, task_id, effect_id, inbox_id, receiver_session_id, admission_state, live_delivery_state, result, reason, created_at, updated_at FROM targeted_event_admissions WHERE event_id = ?`, eid); err == nil {
			for _, r := range rows {
				admissionSet[r.OperationID] = r
				if r.TaskID != "" {
					taskIDs[r.TaskID] = struct{}{}
				}
			}
		}
		if rows, err := s.queryTraceMailHoldsLocked(ctx, `SELECT id, owner_id, source_session_id, event_id, app_id, frame_kind, reason, status, held_at, delivered_session_id, delivered_at FROM owner_mail_holds WHERE event_id = ?`, eid); err == nil {
			for _, r := range rows {
				holdSet[r.ID] = r
			}
		}
		if rows, err := s.queryTraceReplyClaimsLocked(ctx, `SELECT app_id, resource_id, inbound_event_id, owner_id, session_id, conversation_id, send_state, abandon_reason, message_id, claimed_at, sent_at FROM bot_channel_reply_claims WHERE inbound_event_id = ?`, eid); err == nil {
			for _, r := range rows {
				replySet[r.AppID+":"+r.ResourceID+":"+r.InboundEventID] = r
			}
		}
	}
	for tid := range taskIDs {
		if rows, err := s.queryTraceGrantsLocked(ctx, `SELECT id, task_id, parent_session_id, child_session_id, state, created_at, closed_at FROM task_participant_grants WHERE task_id = ?`, tid); err == nil {
			for _, r := range rows {
				grantSet[r.ID] = r
			}
		}
		if rows, err := s.queryTraceAdmissionsLocked(ctx, `SELECT operation_id, event_id, app_id, event_type, dispatch_kind, task_id, effect_id, inbox_id, receiver_session_id, admission_state, live_delivery_state, result, reason, created_at, updated_at FROM targeted_event_admissions WHERE task_id = ?`, tid); err == nil {
			for _, r := range rows {
				admissionSet[r.OperationID] = r
				if r.EventID != "" {
					eventIDs[r.EventID] = struct{}{}
				}
			}
		}
		if opts.LookupTask != nil {
			if _, ok := taskSnapshots[tid]; !ok {
				if snap, found, err := opts.LookupTask(ctx, tid); err == nil && found && snap != nil {
					taskSnapshots[snap.ID] = snap
				}
			}
		}
	}

	// Build authorization checks when scoped to a caller session.
	authorizedTask := func(taskID string) bool {
		if !scoped {
			return true
		}
		if snap, ok := taskSnapshots[taskID]; ok {
			if snap.CallerSessionID == callerSessionID || snap.AcceptSessionID == callerSessionID {
				return true
			}
		}
		for _, g := range grantSet {
			if g.TaskID == taskID && (g.ParentSessionID == callerSessionID || g.ChildSessionID == callerSessionID) {
				return true
			}
		}
		for _, a := range admissionSet {
			if a.TaskID == taskID && a.ReceiverSessionID == callerSessionID {
				return true
			}
		}
		return false
	}

	authorizedEvent := func(eventID string) bool {
		if !scoped {
			return true
		}
		for _, n := range notifSet {
			if n.EventID == eventID && (n.SubscriberID == callerSessionID || (callerOwnerID != "" && n.SubscriberID == callerOwnerID)) {
				return true
			}
		}
		for _, tr := range triggerSet {
			if tr.EventID == eventID && (tr.SessionID == callerSessionID || (callerOwnerID != "" && tr.AgentID == callerOwnerID)) {
				return true
			}
		}
		for _, h := range holdSet {
			if h.EventID == eventID && (h.SourceSessionID == callerSessionID || h.DeliveredSessionID == callerSessionID || (callerOwnerID != "" && h.OwnerID == callerOwnerID)) {
				return true
			}
		}
		for _, a := range admissionSet {
			if a.EventID == eventID && (a.ReceiverSessionID == callerSessionID || (a.TaskID != "" && authorizedTask(a.TaskID))) {
				return true
			}
		}
		for _, rc := range replySet {
			if rc.InboundEventID == eventID && (rc.SessionID == callerSessionID || (callerOwnerID != "" && rc.OwnerID == callerOwnerID)) {
				return true
			}
		}
		var exists int
		if err := s.db.QueryRowContext(ctx, `SELECT 1 FROM event_audience WHERE event_id = ? AND session_id = ? LIMIT 1`, eventID, callerSessionID).Scan(&exists); err == nil {
			return true
		}
		if err := s.db.QueryRowContext(ctx, `SELECT 1 FROM event_states WHERE event_id = ? AND subscriber_id = ? LIMIT 1`, eventID, callerSessionID).Scan(&exists); err == nil {
			return true
		}
		return false
	}

	authorizedGroup := func(g model.Group) bool {
		if !scoped {
			return true
		}
		if g.CreatedBySession == callerSessionID || (callerOwnerID != "" && g.CreatedByOwner == callerOwnerID) {
			return true
		}
		for _, m := range g.Members {
			if m.SessionID == callerSessionID || (callerOwnerID != "" && m.OwnerID == callerOwnerID) {
				return true
			}
		}
		return false
	}

	addRelated := func(bucket, value string) {
		value = strings.TrimSpace(value)
		if value == "" {
			return
		}
		report.RelatedIDs[bucket] = append(report.RelatedIDs[bucket], value)
	}

	// Emit authorized timeline entries and related IDs.
	for _, ev := range eventSet {
		if !authorizedEvent(ev.ID) {
			seenForbiddenMatch = true
			continue
		}
		addRelated("event_ids", ev.ID)
		if ev.CorrelationID != "" {
			addRelated("correlation_ids", ev.CorrelationID)
		}
		report.Timeline = append(report.Timeline, TraceTimelineEntry{
			At:     ev.ReceivedAt.UTC(),
			Stage:  "admitted",
			Status: "ok",
			Actor:  ev.AppID,
			Target: ev.Channel,
			RefID:  ev.ID,
			Detail: ev.Type,
		})
	}
	for _, tr := range triggerSet {
		if scoped && tr.SessionID != callerSessionID && (callerOwnerID == "" || tr.AgentID != callerOwnerID) {
			seenForbiddenMatch = true
			continue
		}
		addRelated("trigger_ids", tr.ID)
		addRelated("event_ids", tr.EventID)
		if tr.SessionID != "" {
			addRelated("session_ids", tr.SessionID)
		}
		detail := tr.RuleID
		if tr.Error != "" {
			detail = strings.TrimSpace(detail + ": " + tr.Error)
		}
		report.Timeline = append(report.Timeline, TraceTimelineEntry{
			At:     tr.CreatedAt.UTC(),
			Stage:  "triggered",
			Status: tr.Status,
			Actor:  tr.AgentID,
			Target: tr.SessionID,
			RefID:  tr.ID,
			Detail: detail,
		})
	}
	for _, n := range notifSet {
		if scoped && n.SubscriberID != callerSessionID && (callerOwnerID == "" || n.SubscriberID != callerOwnerID) {
			seenForbiddenMatch = true
			continue
		}
		addRelated("notification_ids", n.ID)
		addRelated("event_ids", n.EventID)
		report.Timeline = append(report.Timeline, TraceTimelineEntry{
			At:     n.ReceivedAt.UTC(),
			Stage:  "notified",
			Status: "queued",
			Actor:  n.AppID,
			Target: n.SubscriberID,
			RefID:  n.ID,
			Detail: "event=" + n.EventID,
		})
		var wakeDelivered int
		if err := s.db.QueryRowContext(ctx, `SELECT wake_delivered FROM event_states WHERE subscriber_id = ? AND event_id = ?`, n.SubscriberID, n.EventID).Scan(&wakeDelivered); err == nil && wakeDelivered == 1 {
			report.Timeline = append(report.Timeline, TraceTimelineEntry{
				At:     n.ReceivedAt.UTC(),
				Stage:  "woke",
				Status: "delivered",
				Actor:  n.AppID,
				Target: n.SubscriberID,
				RefID:  n.EventID,
				Detail: "wake_delivered=1",
			})
		}
	}
	for _, br := range behaviorSet {
		if scoped && br.SubscriberID != callerSessionID && (callerOwnerID == "" || br.SubscriberID != callerOwnerID) {
			seenForbiddenMatch = true
			continue
		}
		addRelated("behavior_result_ids", br.ID)
		addRelated("event_ids", br.EventID)
		at := br.CreatedAt.UTC()
		if br.CompletedAt != nil && !br.CompletedAt.IsZero() {
			at = br.CompletedAt.UTC()
		}
		detail := br.BehaviorID
		if br.Error != "" {
			detail = strings.TrimSpace(detail + ": " + br.Error)
		}
		report.Timeline = append(report.Timeline, TraceTimelineEntry{
			At:     at,
			Stage:  "behavior",
			Status: br.Status,
			Actor:  br.SubscriberID,
			Target: br.BehaviorID,
			RefID:  br.ID,
			Detail: detail,
		})
	}
	for _, a := range admissionSet {
		if scoped && a.ReceiverSessionID != callerSessionID && (a.TaskID == "" || !authorizedTask(a.TaskID)) {
			seenForbiddenMatch = true
			continue
		}
		addRelated("operation_ids", a.OperationID)
		addRelated("event_ids", a.EventID)
		if a.TaskID != "" {
			addRelated("task_ids", a.TaskID)
		}
		if a.EffectID != "" {
			addRelated("effect_ids", a.EffectID)
		}
		if a.InboxID != "" {
			addRelated("inbox_ids", a.InboxID)
		}
		detail := strings.TrimSpace(a.DispatchKind + " " + a.EventType + " " + a.Reason)
		report.Timeline = append(report.Timeline, TraceTimelineEntry{
			At:     a.UpdatedAt.UTC(),
			Stage:  "dispatched",
			Status: a.AdmissionState,
			Actor:  a.AppID,
			Target: a.ReceiverSessionID,
			RefID:  a.OperationID,
			Detail: detail,
		})
	}
	for _, g := range grantSet {
		if scoped && g.ParentSessionID != callerSessionID && g.ChildSessionID != callerSessionID {
			seenForbiddenMatch = true
			continue
		}
		addRelated("grant_ids", g.ID)
		addRelated("task_ids", g.TaskID)
		at := g.CreatedAt.UTC()
		if g.ClosedAt != nil && !g.ClosedAt.IsZero() {
			at = g.ClosedAt.UTC()
		}
		report.Timeline = append(report.Timeline, TraceTimelineEntry{
			At:     at,
			Stage:  "task_state",
			Status: g.State,
			Actor:  g.ParentSessionID,
			Target: g.ChildSessionID,
			RefID:  g.ID,
			Detail: "participant_grant task=" + g.TaskID,
		})
	}
	for _, h := range holdSet {
		if scoped && h.SourceSessionID != callerSessionID && h.DeliveredSessionID != callerSessionID && (callerOwnerID == "" || h.OwnerID != callerOwnerID) {
			seenForbiddenMatch = true
			continue
		}
		addRelated("hold_ids", h.ID)
		addRelated("event_ids", h.EventID)
		report.Timeline = append(report.Timeline, TraceTimelineEntry{
			At:     h.HeldAt.UTC(),
			Stage:  "held",
			Status: h.Status,
			Actor:  h.AppID,
			Target: h.OwnerID,
			RefID:  h.ID,
			Detail: h.Reason,
		})
		if h.DeliveredAt != nil && !h.DeliveredAt.IsZero() {
			report.Timeline = append(report.Timeline, TraceTimelineEntry{
				At:     h.DeliveredAt.UTC(),
				Stage:  "woke",
				Status: "drained",
				Actor:  h.OwnerID,
				Target: h.DeliveredSessionID,
				RefID:  h.ID,
				Detail: "mail_hold_delivered",
			})
		}
	}
	for _, rc := range replySet {
		if scoped && rc.SessionID != callerSessionID && (callerOwnerID == "" || rc.OwnerID != callerOwnerID) {
			seenForbiddenMatch = true
			continue
		}
		addRelated("event_ids", rc.InboundEventID)
		if rc.MessageID != "" {
			addRelated("message_ids", rc.MessageID)
		}
		at := rc.ClaimedAt.UTC()
		if rc.SentAt != nil && !rc.SentAt.IsZero() {
			at = rc.SentAt.UTC()
		}
		detail := rc.SendState
		if rc.AbandonReason != "" {
			detail += ": " + rc.AbandonReason
		}
		report.Timeline = append(report.Timeline, TraceTimelineEntry{
			At:     at,
			Stage:  "reply_claimed",
			Status: rc.SendState,
			Actor:  rc.SessionID,
			Target: rc.ResourceID,
			RefID:  rc.InboundEventID,
			Detail: detail,
		})
	}
	for _, g := range groupSet {
		if !authorizedGroup(g) {
			seenForbiddenMatch = true
			continue
		}
		addRelated("group_ids", g.ID)
		report.Summary["group_id"] = g.ID
		report.Summary["group_status"] = g.Status
		if g.Key != "" {
			report.Summary["group_key"] = g.Key
		}
	}
	for _, m := range groupMsgSet {
		g, ok := groupSet[m.GroupID]
		if scoped && (!ok || !authorizedGroup(g)) {
			seenForbiddenMatch = true
			continue
		}
		addRelated("group_ids", m.GroupID)
		addRelated("group_message_ids", m.ID)
		status := "sent"
		detail := fmt.Sprintf("hop=%d", m.Hop)
		if m.Halted {
			status = "halted"
			if m.HaltReason != "" {
				detail += " reason=" + m.HaltReason
			}
		}
		report.Timeline = append(report.Timeline, TraceTimelineEntry{
			At:     m.CreatedAt.UTC(),
			Stage:  "group_msg",
			Status: status,
			Actor:  m.SenderHandle,
			Target: m.GroupID,
			RefID:  m.ID,
			Detail: detail,
		})
	}
	for _, dm := range dmSet {
		if !callerAuthorizedForDM(dmTraceCaller, dm) {
			seenForbiddenMatch = true
			continue
		}
		addRelated("dm_ids", dm.ID)
		report.Summary["dm_id"] = dm.ID
		report.Summary["dm_status"] = string(dm.Status)
		report.Summary["dm_pair_key"] = dm.PairKey
	}
	for _, m := range dmMsgSet {
		dm, ok := dmSet[m.DMID]
		if scoped && (!ok || !callerAuthorizedForDM(dmTraceCaller, dm)) {
			seenForbiddenMatch = true
			continue
		}
		addRelated("dm_ids", m.DMID)
		addRelated("dm_message_ids", m.ID)
		if m.OperationID != "" {
			addRelated("operation_ids", m.OperationID)
		}
		status := m.DeliveryState
		if status == "" {
			status = "sent"
		}
		detail := ""
		if m.OperationID != "" {
			detail = "op=" + m.OperationID
		}
		report.Timeline = append(report.Timeline, TraceTimelineEntry{
			At:     m.CreatedAt.UTC(),
			Stage:  "dm_msg",
			Status: status,
			Actor:  m.SenderKind + ":" + m.SenderID,
			Target: m.DMID,
			RefID:  m.ID,
			Detail: detail,
		})
	}
	for _, snap := range taskSnapshots {
		if !authorizedTask(snap.ID) {
			seenForbiddenMatch = true
			continue
		}
		addRelated("task_ids", snap.ID)
		report.Summary["task_id"] = snap.ID
		report.Summary["task_status"] = snap.Status
		if snap.Key != "" {
			report.Summary["task_key"] = snap.Key
		}
		if len(snap.Timeline) > 0 {
			report.Timeline = append(report.Timeline, snap.Timeline...)
		} else {
			report.Timeline = append(report.Timeline, TraceTimelineEntry{
				At:     snap.UpdatedAt.UTC(),
				Stage:  "task_state",
				Status: snap.Status,
				Actor:  snap.CallerSessionID,
				Target: snap.AssigneeID,
				RefID:  snap.ID,
				Detail: snap.Title,
			})
		}
	}

	if len(report.Timeline) == 0 && len(report.RelatedIDs) == 0 {
		if seenForbiddenMatch {
			return TraceReport{}, fmt.Errorf("%w: trace record %q is not accessible to session %s", ErrForbidden, query, callerSessionID)
		}
		return TraceReport{}, fmt.Errorf("%w: no trace record found for %q", ErrNotFound, query)
	}

	sort.Slice(report.Timeline, func(i, j int) bool {
		if !report.Timeline[i].At.Equal(report.Timeline[j].At) {
			return report.Timeline[i].At.Before(report.Timeline[j].At)
		}
		if report.Timeline[i].Stage != report.Timeline[j].Stage {
			return report.Timeline[i].Stage < report.Timeline[j].Stage
		}
		return report.Timeline[i].RefID < report.Timeline[j].RefID
	})
	for k, vals := range report.RelatedIDs {
		report.RelatedIDs[k] = dedupAndSortStrings(vals)
	}
	report.Summary["entries"] = len(report.Timeline)
	if report.MatchedKind == "" {
		report.MatchedKind = "unknown"
	}
	return report, nil
}

func dedupAndSortStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, s := range in {
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}

func (s *Service) queryTraceEventsLocked(ctx context.Context, query string, args ...any) ([]traceEventRow, error) {
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []traceEventRow
	for rows.Next() {
		var r traceEventRow
		if err := rows.Scan(&r.ID, &r.AppID, &r.Type, &r.Channel, &r.ResourceID, &r.CorrelationID, &r.DedupKey, &r.AudienceMode, &r.OccurredAt, &r.ReceivedAt); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *Service) queryTraceTriggersLocked(ctx context.Context, query string, args ...any) ([]traceTriggerRow, error) {
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []traceTriggerRow
	for rows.Next() {
		var r traceTriggerRow
		if err := rows.Scan(&r.ID, &r.EventID, &r.RuleID, &r.AgentID, &r.SessionID, &r.Status, &r.Error, &r.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *Service) queryTraceNotificationsLocked(ctx context.Context, query string, args ...any) ([]traceNotificationRow, error) {
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []traceNotificationRow
	for rows.Next() {
		var r traceNotificationRow
		if err := rows.Scan(&r.ID, &r.SubscriberID, &r.EventID, &r.AppID, &r.ReceivedAt); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *Service) queryTraceBehaviorsLocked(ctx context.Context, query string, args ...any) ([]traceBehaviorRow, error) {
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []traceBehaviorRow
	for rows.Next() {
		var r traceBehaviorRow
		var completed sql.NullTime
		if err := rows.Scan(&r.ID, &r.EventID, &r.SubscriberID, &r.SubscriptionID, &r.BehaviorID, &r.Point, &r.Status, &r.Error, &r.CreatedAt, &completed); err != nil {
			return nil, err
		}
		if completed.Valid {
			t := completed.Time
			r.CompletedAt = &t
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *Service) queryTraceAdmissionsLocked(ctx context.Context, query string, args ...any) ([]traceAdmissionRow, error) {
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []traceAdmissionRow
	for rows.Next() {
		var r traceAdmissionRow
		if err := rows.Scan(&r.OperationID, &r.EventID, &r.AppID, &r.EventType, &r.DispatchKind, &r.TaskID, &r.EffectID, &r.InboxID, &r.ReceiverSessionID, &r.AdmissionState, &r.LiveDeliveryState, &r.Result, &r.Reason, &r.CreatedAt, &r.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *Service) queryTraceGrantsLocked(ctx context.Context, query string, args ...any) ([]traceGrantRow, error) {
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []traceGrantRow
	for rows.Next() {
		var r traceGrantRow
		var closed sql.NullTime
		if err := rows.Scan(&r.ID, &r.TaskID, &r.ParentSessionID, &r.ChildSessionID, &r.State, &r.CreatedAt, &closed); err != nil {
			return nil, err
		}
		if closed.Valid {
			t := closed.Time
			r.ClosedAt = &t
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *Service) queryTraceMailHoldsLocked(ctx context.Context, query string, args ...any) ([]traceMailHoldRow, error) {
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []traceMailHoldRow
	for rows.Next() {
		var r traceMailHoldRow
		var delivered sql.NullTime
		if err := rows.Scan(&r.ID, &r.OwnerID, &r.SourceSessionID, &r.EventID, &r.AppID, &r.FrameKind, &r.Reason, &r.Status, &r.HeldAt, &r.DeliveredSessionID, &delivered); err != nil {
			return nil, err
		}
		if delivered.Valid {
			t := delivered.Time
			r.DeliveredAt = &t
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *Service) queryTraceReplyClaimsLocked(ctx context.Context, query string, args ...any) ([]traceReplyClaimRow, error) {
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []traceReplyClaimRow
	for rows.Next() {
		var r traceReplyClaimRow
		var sent sql.NullTime
		if err := rows.Scan(&r.AppID, &r.ResourceID, &r.InboundEventID, &r.OwnerID, &r.SessionID, &r.ConversationID, &r.SendState, &r.AbandonReason, &r.MessageID, &r.ClaimedAt, &sent); err != nil {
			return nil, err
		}
		if sent.Valid {
			t := sent.Time
			r.SentAt = &t
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *Service) queryTraceGroupMessagesLocked(ctx context.Context, query string, args ...any) ([]traceGroupMsgRow, error) {
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []traceGroupMsgRow
	for rows.Next() {
		var r traceGroupMsgRow
		var halted int
		if err := rows.Scan(&r.ID, &r.GroupID, &r.SenderHandle, &r.SenderOwnerID, &r.SenderSessionID, &r.Hop, &halted, &r.HaltReason, &r.CreatedAt); err != nil {
			return nil, err
		}
		r.Halted = halted != 0
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *Service) queryTraceDMIDsLocked(ctx context.Context, query string, args ...any) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

func (s *Service) queryTraceDMMessagesLocked(ctx context.Context, query string, args ...any) ([]traceDMMsgRow, error) {
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []traceDMMsgRow
	for rows.Next() {
		var r traceDMMsgRow
		if err := rows.Scan(&r.ID, &r.DMID, &r.SenderKind, &r.SenderID, &r.SenderSessionID, &r.OperationID, &r.DeliveryState, &r.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
