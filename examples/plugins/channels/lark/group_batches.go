package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/arcadia/amg/examples/plugins/channels/internal/channel"
	"github.com/arcadia/amg/pkg/model"
	plugin "github.com/arcadia/amg/pkg/plugin"
)

const (
	batchFetchToolName  = "lark_group_batch_fetch"
	batchDecideToolName = "lark_group_batch_decide"
	batchClaimLease     = 5 * time.Minute
	maxStoredBatches    = 200
)

type GroupEventRef struct {
	EventID        string    `json:"event_id"`
	MessageID      string    `json:"message_id"`
	ChatID         string    `json:"chat_id"`
	Sender         string    `json:"sender"`
	MentionsBot    bool      `json:"mentions_bot"`
	Type           string    `json:"type"`
	ThreadRoot     string    `json:"thread_root"`
	NativeThreadID string    `json:"native_thread_id,omitempty"`
	RootID         string    `json:"root_id,omitempty"`
	ParentID       string    `json:"parent_id,omitempty"`
	Text           string    `json:"text"`
	ReceivedAt     time.Time `json:"received_at"`
	OccurredAt     time.Time `json:"occurred_at"`
	WindowKey      string    `json:"window_key"`
	WindowStart    time.Time `json:"window_start"`
	WindowEnd      time.Time `json:"window_end"`
	Truncated      bool      `json:"truncated,omitempty"`
	OriginalBytes  int       `json:"original_bytes,omitempty"`
}

const (
	BatchStatePending = "pending"
	BatchStateClaimed = "claimed"
	BatchStateDecided = "decided"
	BatchStateFenced  = "fenced"
)

type EscalationDraft struct {
	EscalationKey   string `json:"escalation_key"`
	Synopsis        string `json:"synopsis"`
	Severity        string `json:"severity"`
	Confidence      string `json:"confidence"`
	RequestedHelp   string `json:"requested_help"`
	PrivateSecurity bool   `json:"private_security,omitempty"`
}

type TopicDecision struct {
	Decision        string           `json:"decision"`
	ReasonCodes     []string         `json:"reason_codes"`
	EvidenceIDs     []string         `json:"evidence_ids"`
	TopicRootID     string           `json:"topic_root_id,omitempty"`
	AnchorMessageID string           `json:"anchor_message_id,omitempty"`
	ReplyText       string           `json:"reply_text,omitempty"`
	ActionRevision  uint64           `json:"action_revision,omitempty"`
	UrgentException bool             `json:"urgent_exception,omitempty"`
	UrgentReason    string           `json:"urgent_reason,omitempty"`
	Escalation      *EscalationDraft `json:"escalation,omitempty"`
	OutboxActionID  string           `json:"outbox_action_id,omitempty"`
}

type GroupBatchRecord struct {
	BatchID           string          `json:"batch_id"`
	GroupResourceID   string          `json:"group_resource_id"`
	ChatID            string          `json:"chat_id"`
	PolicyRevision    uint64          `json:"policy_revision"`
	WindowKey         string          `json:"window_key"`
	WindowStart       time.Time       `json:"window_start"`
	WindowEnd         time.Time       `json:"window_end"`
	SliceIndex        int             `json:"slice_index"`
	State             string          `json:"state"`
	EventIDs          []string        `json:"event_ids"`
	Events            []GroupEventRef `json:"events"`
	HasMore           bool            `json:"has_more"`
	RemainingCount    int             `json:"remaining_count"`
	GapCount          int             `json:"gap_count"`
	LastGapReason     string          `json:"last_gap_reason,omitempty"`
	RetentionDays     int             `json:"retention_days"`
	ClaimedBySession  string          `json:"claimed_by_session,omitempty"`
	ClaimedGeneration uint64          `json:"claimed_generation,omitempty"`
	ClaimLeaseUntil   time.Time       `json:"claim_lease_until,omitempty"`
	Decisions         []TopicDecision `json:"decisions,omitempty"`
	DecidedAt         time.Time       `json:"decided_at,omitempty"`
	DecidedBySession  string          `json:"decided_by_session,omitempty"`
	UpdatedAt         time.Time       `json:"updated_at"`
}

type groupBatchDoc struct {
	Version           int                          `json:"version"`
	GroupResourceID   string                       `json:"group_resource_id"`
	ProcessedCursor   time.Time                    `json:"processed_cursor,omitempty"`
	GapCount          int                          `json:"gap_count"`
	LastGapReason     string                       `json:"last_gap_reason,omitempty"`
	Pending           []GroupEventRef              `json:"pending"`
	Batches           map[string]*GroupBatchRecord `json:"batches"`
	BatchOrder        []string                     `json:"batch_order,omitempty"`
	ActiveBatchID     string                       `json:"active_batch_id,omitempty"`
	WindowSliceCount  map[string]int               `json:"window_slice_count,omitempty"`
	TopicLastReplyAt  map[string]time.Time         `json:"topic_last_reply_at,omitempty"`
	LastWakeWindowKey string                       `json:"last_wake_window_key,omitempty"`
	LastWakeCount     int                          `json:"last_wake_count,omitempty"`
}

func groupBatchDocName(resourceID string) model.DocName {
	return model.DocName("group.batches." + resourceID)
}

func groupDeliveryWindow(receivedAt time.Time, windowSeconds int) (time.Time, time.Time, string) {
	if windowSeconds <= 0 {
		windowSeconds = defaultWakeWindowSeconds
	}
	if receivedAt.IsZero() {
		receivedAt = time.Now().UTC()
	}
	window := time.Duration(windowSeconds) * time.Second
	nanos := int64(window)
	index := receivedAt.UTC().UnixNano() / nanos
	start := time.Unix(0, index*nanos).UTC()
	return start, start.Add(window), strconv.FormatInt(index, 10)
}

func (b *bridge) loadGroupBatches(ctx context.Context, store model.DocumentStore, resourceID string) (model.DocRevision, groupBatchDoc, error) {
	rev, raw, err := store.Read(ctx, groupBatchDocName(resourceID))
	if err != nil {
		return rev, groupBatchDoc{}, err
	}
	doc := groupBatchDoc{
		Version:          1,
		GroupResourceID:  resourceID,
		Batches:          map[string]*GroupBatchRecord{},
		WindowSliceCount: map[string]int{},
		TopicLastReplyAt: map[string]time.Time{},
	}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &doc); err != nil {
			return rev, groupBatchDoc{}, err
		}
		if doc.Batches == nil {
			doc.Batches = map[string]*GroupBatchRecord{}
		}
		if doc.WindowSliceCount == nil {
			doc.WindowSliceCount = map[string]int{}
		}
		if doc.TopicLastReplyAt == nil {
			doc.TopicLastReplyAt = map[string]time.Time{}
		}
		if doc.GroupResourceID == "" {
			doc.GroupResourceID = resourceID
		}
		if doc.Version == 0 {
			doc.Version = 1
		}
	}
	return rev, doc, nil
}

func (b *bridge) editGroupBatches(ctx context.Context, store model.DocumentStore, resourceID string, edit func(*groupBatchDoc) error) (groupBatchDoc, error) {
	b.batchMu.Lock()
	defer b.batchMu.Unlock()
	for range 5 {
		rev, doc, err := b.loadGroupBatches(ctx, store, resourceID)
		if err != nil {
			return doc, err
		}
		if err := edit(&doc); err != nil {
			return doc, err
		}
		trimStoredBatches(&doc)
		raw, err := json.Marshal(doc)
		if err != nil {
			return doc, err
		}
		if _, err := store.Commit(ctx, groupBatchDocName(resourceID), rev, raw); err == nil {
			return doc, nil
		} else if !errors.Is(err, model.ErrDocConflict) {
			return doc, err
		}
	}
	return groupBatchDoc{}, fmt.Errorf("group batches for %s changed during five commits", resourceID)
}

func trimStoredBatches(doc *groupBatchDoc) {
	for len(doc.BatchOrder) > maxStoredBatches {
		oldest := doc.BatchOrder[0]
		if oldest == doc.ActiveBatchID {
			break
		}
		if batch := doc.Batches[oldest]; batch != nil && batch.State != BatchStateDecided && batch.State != BatchStateFenced {
			break
		}
		delete(doc.Batches, oldest)
		doc.BatchOrder = doc.BatchOrder[1:]
	}
}

func (b *bridge) recordGroupIntake(ctx context.Context, store model.DocumentStore, binding *GroupBinding, accepted model.Event, data larkData) error {
	if binding == nil || !binding.isActive() {
		return fmt.Errorf("%w: group binding is not armed", model.ErrForbidden)
	}
	bounds := binding.Bounds.withDefaults()
	receivedAt := accepted.ReceivedAt
	if receivedAt.IsZero() {
		receivedAt = time.Now().UTC()
	}
	wStart, wEnd, wKey := groupDeliveryWindow(receivedAt, bounds.WakeWindowSeconds)

	ref := GroupEventRef{
		EventID:        accepted.ID,
		MessageID:      data.MessageID,
		ChatID:         data.ChatID,
		Sender:         data.Sender,
		MentionsBot:    data.MentionsBot,
		Type:           accepted.Type,
		ThreadRoot:     data.ThreadID,
		NativeThreadID: data.NativeThreadID,
		RootID:         data.RootID,
		ParentID:       data.ParentID,
		Text:           data.Text,
		ReceivedAt:     receivedAt.UTC(),
		OccurredAt:     accepted.OccurredAt.UTC(),
		WindowKey:      wKey,
		WindowStart:    wStart,
		WindowEnd:      wEnd,
	}

	if err := b.recordGroupMessageProvenance(ctx, store, binding, data, accepted.ID); err != nil {
		return err
	}

	_, err := b.editGroupBatches(ctx, store, binding.ResourceID, func(doc *groupBatchDoc) error {
		for _, p := range doc.Pending {
			if (p.EventID != "" && p.EventID == ref.EventID) || (p.MessageID != "" && p.MessageID == ref.MessageID) {
				return nil
			}
		}
		for _, batch := range doc.Batches {
			for _, e := range batch.Events {
				if (e.EventID != "" && e.EventID == ref.EventID) || (e.MessageID != "" && e.MessageID == ref.MessageID) {
					return nil
				}
			}
		}
		if len(doc.Pending) >= bounds.MaxPendingEvents {
			doc.GapCount++
			doc.LastGapReason = fmt.Sprintf("pending_backlog_limit(%d)", bounds.MaxPendingEvents)
			return nil
		}
		doc.Pending = append(doc.Pending, ref)
		return nil
	})
	return err
}

func (b *bridge) fenceGroupBatchesBeforeRevision(ctx context.Context, store model.DocumentStore, resourceID string, revision uint64) error {
	if resourceID == "" {
		return nil
	}
	_, err := b.editGroupBatches(ctx, store, resourceID, func(doc *groupBatchDoc) error {
		now := time.Now().UTC()
		for _, batch := range doc.Batches {
			if batch.PolicyRevision < revision && (batch.State == BatchStatePending || batch.State == BatchStateClaimed) {
				batch.State = BatchStateFenced
				batch.UpdatedAt = now
			}
		}
		if doc.ActiveBatchID != "" {
			if active := doc.Batches[doc.ActiveBatchID]; active == nil || active.State == BatchStateFenced || active.State == BatchStateDecided {
				doc.ActiveBatchID = ""
			}
		}
		return nil
	})
	return err
}

func (b *bridge) fenceGroupWork(ctx context.Context, store model.DocumentStore, resourceID string, revision uint64, reason string) error {
	if resourceID == "" {
		return nil
	}
	if err := b.fenceGroupBatchesBeforeRevision(ctx, store, resourceID, revision); err != nil {
		return err
	}
	return b.fenceGroupOutbox(ctx, store, resourceID, revision, reason)
}

func (b *bridge) groupBatchFetchTool() plugin.Tool {
	return plugin.Tool{
		Name: batchFetchToolName,
		Description: "Fetch and claim the next bounded batch slice of customer-group messages for the caller's bound group. " +
			"Authority derives solely from the caller's bound group session.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"window_key": map[string]any{
					"type":        "string",
					"description": "Optional specific window key to inspect if matching the next pending slice.",
				},
			},
		},
		Handler: b.handleGroupBatchFetch,
	}
}

func (b *bridge) handleGroupBatchFetch(ctx context.Context, scope model.ToolCallScope, input json.RawMessage) (any, error) {
	binding, err := b.resolveGroupCaller(ctx, scope)
	if err != nil {
		return nil, err
	}
	var args struct {
		WindowKey string `json:"window_key"`
	}
	if len(input) > 0 {
		if err := json.Unmarshal(input, &args); err != nil {
			return nil, fmt.Errorf("%s: invalid arguments: %w", batchFetchToolName, err)
		}
	}

	bounds := binding.Bounds.withDefaults()
	caller := scope.Caller()
	now := time.Now().UTC()

	var result *GroupBatchRecord
	_, err = b.editGroupBatches(ctx, scope.Store(), binding.ResourceID, func(doc *groupBatchDoc) error {
		if doc.ActiveBatchID != "" {
			if existing := doc.Batches[doc.ActiveBatchID]; existing != nil {
				if existing.State == BatchStateClaimed && existing.PolicyRevision == binding.PolicyRevision {
					// Return existing active claim idempotently if lease is valid or owned by same session/generation.
					if existing.ClaimedBySession == caller.SessionID || now.Before(existing.ClaimLeaseUntil) {
						cp := *existing
						result = &cp
						return nil
					}
					// Lease expired: reassign claim to current active session/generation.
					existing.ClaimedBySession = caller.SessionID
					existing.ClaimedGeneration = binding.ActiveGeneration
					existing.ClaimLeaseUntil = now.Add(batchClaimLease)
					existing.UpdatedAt = now
					cp := *existing
					result = &cp
					return nil
				}
			}
			doc.ActiveBatchID = ""
		}

		if len(doc.Pending) == 0 {
			wStart, wEnd, wKey := groupDeliveryWindow(now, bounds.WakeWindowSeconds)
			result = &GroupBatchRecord{
				GroupResourceID: binding.ResourceID,
				ChatID:          binding.ChatID,
				PolicyRevision:  binding.PolicyRevision,
				WindowKey:       wKey,
				WindowStart:     wStart,
				WindowEnd:       wEnd,
				State:           "empty",
				EventIDs:        []string{},
				Events:          []GroupEventRef{},
				GapCount:        doc.GapCount,
				LastGapReason:   doc.LastGapReason,
				RetentionDays:   bounds.RetentionDays,
				UpdatedAt:       now,
			}
			return nil
		}

		// Collect ordered slice from the earliest pending window.
		targetWindow := doc.Pending[0].WindowKey
		if strings.TrimSpace(args.WindowKey) != "" && args.WindowKey != targetWindow {
			return fmt.Errorf("%w: earliest pending window is %s, not %s", model.ErrForbidden, targetWindow, args.WindowKey)
		}
		var windowEvents []GroupEventRef
		for _, ev := range doc.Pending {
			if ev.WindowKey == targetWindow {
				windowEvents = append(windowEvents, ev)
			}
		}

		slice := make([]GroupEventRef, 0, min(len(windowEvents), bounds.MaxMessagesPerSlice))
		eventIDs := make([]string, 0, cap(slice))
		usedBytes := 0
		for i, ev := range windowEvents {
			if len(slice) >= bounds.MaxMessagesPerSlice {
				break
			}
			evBytes := len(ev.Text)
			if i == 0 && evBytes > bounds.MaxBytesPerSlice {
				ev.OriginalBytes = evBytes
				ev.Text = truncateUTF8Bytes(ev.Text, bounds.MaxBytesPerSlice)
				ev.Truncated = true
				evBytes = len(ev.Text)
			} else if usedBytes+evBytes > bounds.MaxBytesPerSlice {
				break
			}
			usedBytes += evBytes
			slice = append(slice, ev)
			eventIDs = append(eventIDs, ev.EventID)
		}

		remaining := len(doc.Pending) - len(slice)
		sliceIdx := doc.WindowSliceCount[targetWindow]
		doc.WindowSliceCount[targetWindow] = sliceIdx + 1

		batchID := makeBatchID(binding.ResourceID, binding.PolicyRevision, targetWindow, sliceIdx)
		batch := &GroupBatchRecord{
			BatchID:           batchID,
			GroupResourceID:   binding.ResourceID,
			ChatID:            binding.ChatID,
			PolicyRevision:    binding.PolicyRevision,
			WindowKey:         targetWindow,
			WindowStart:       slice[0].WindowStart,
			WindowEnd:         slice[0].WindowEnd,
			SliceIndex:        sliceIdx,
			State:             BatchStateClaimed,
			EventIDs:          eventIDs,
			Events:            slice,
			HasMore:           remaining > 0,
			RemainingCount:    remaining,
			GapCount:          doc.GapCount,
			LastGapReason:     doc.LastGapReason,
			RetentionDays:     bounds.RetentionDays,
			ClaimedBySession:  caller.SessionID,
			ClaimedGeneration: binding.ActiveGeneration,
			ClaimLeaseUntil:   now.Add(batchClaimLease),
			UpdatedAt:         now,
		}
		doc.Batches[batchID] = batch
		doc.BatchOrder = append(doc.BatchOrder, batchID)
		doc.ActiveBatchID = batchID
		cp := *batch
		result = &cp
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

func (b *bridge) groupBatchDecideTool() plugin.Tool {
	return plugin.Tool{
		Name: batchDecideToolName,
		Description: "Record typed selective-response decisions (ignore/reply/escalate/defer) with evidence IDs for a claimed group batch, " +
			"validating policy/anchors and preparing durable outbox actions before advancing the batch cursor.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"batch_id": map[string]any{"type": "string"},
				"decisions": map[string]any{
					"type": "array",
					"items": map[string]any{
						"type": "object",
						"properties": map[string]any{
							"decision":          map[string]any{"type": "string", "enum": []string{"ignore", "reply", "escalate", "defer"}},
							"reason_codes":      map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
							"evidence_ids":      map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
							"topic_root_id":     map[string]any{"type": "string"},
							"anchor_message_id": map[string]any{"type": "string"},
							"reply_text":        map[string]any{"type": "string"},
							"action_revision":   map[string]any{"type": "integer"},
							"urgent_exception":  map[string]any{"type": "boolean"},
							"urgent_reason":     map[string]any{"type": "string"},
							"escalation":        map[string]any{"type": "object"},
						},
						"required": []string{"decision", "evidence_ids"},
					},
				},
			},
			"required": []string{"batch_id", "decisions"},
		},
		Handler: b.handleGroupBatchDecide,
	}
}

func (b *bridge) handleGroupBatchDecide(ctx context.Context, scope model.ToolCallScope, input json.RawMessage) (any, error) {
	binding, err := b.resolveGroupCaller(ctx, scope)
	if err != nil {
		return nil, err
	}
	var args struct {
		BatchID   string          `json:"batch_id"`
		Decisions []TopicDecision `json:"decisions"`
	}
	if err := json.Unmarshal(input, &args); err != nil {
		return nil, fmt.Errorf("%s: invalid arguments: %w", batchDecideToolName, err)
	}
	args.BatchID = strings.TrimSpace(args.BatchID)
	if args.BatchID == "" || len(args.Decisions) == 0 {
		return nil, fmt.Errorf("%s: batch_id and non-empty decisions are required", batchDecideToolName)
	}

	bounds := binding.Bounds.withDefaults()
	caller := scope.Caller()
	now := time.Now().UTC()

	// Pre-read batch and thread provenance before preparing outbox intents.
	_, docSnap, err := b.loadGroupBatches(ctx, scope.Store(), binding.ResourceID)
	if err != nil {
		return nil, err
	}
	batch := docSnap.Batches[args.BatchID]
	if batch == nil {
		return nil, fmt.Errorf("%w: unknown batch %q for this group", model.ErrForbidden, args.BatchID)
	}
	if batch.State == BatchStateFenced || batch.PolicyRevision != binding.PolicyRevision {
		return nil, fmt.Errorf("%w: batch %s is fenced by policy revision %d", model.ErrForbidden, args.BatchID, binding.PolicyRevision)
	}
	if batch.State == BatchStateDecided {
		if decisionsMatch(batch.Decisions, args.Decisions) {
			return batch, nil
		}
		return nil, fmt.Errorf("batch %s is already decided with different decisions", args.BatchID)
	}
	if batch.State != BatchStateClaimed {
		return nil, fmt.Errorf("batch %s is in state %s, expected claimed", args.BatchID, batch.State)
	}

	validEvidence := make(map[string]GroupEventRef, len(batch.Events))
	for _, ev := range batch.Events {
		if ev.EventID != "" {
			validEvidence[ev.EventID] = ev
		}
		if ev.MessageID != "" {
			validEvidence[ev.MessageID] = ev
		}
	}

	_, threadDoc, err := b.loadGroupThreads(ctx, scope.Store(), binding.ResourceID)
	if err != nil {
		return nil, err
	}

	preparedDecisions := make([]TopicDecision, len(args.Decisions))
	for i, d := range args.Decisions {
		d.Decision = strings.TrimSpace(d.Decision)
		switch d.Decision {
		case "ignore", "reply", "escalate", "defer":
		default:
			return nil, fmt.Errorf("invalid decision %q", d.Decision)
		}
		if len(d.EvidenceIDs) == 0 {
			return nil, fmt.Errorf("decision[%d] (%s) requires evidence_ids", i, d.Decision)
		}
		for _, eid := range d.EvidenceIDs {
			if _, ok := validEvidence[eid]; !ok {
				return nil, fmt.Errorf("%w: evidence_id %q does not belong to batch %s", model.ErrForbidden, eid, args.BatchID)
			}
		}
		if d.Decision == "reply" {
			if strings.TrimSpace(d.ReplyText) == "" {
				return nil, fmt.Errorf("decision[%d] (reply) requires non-empty reply_text", i)
			}
			anchor := strings.TrimSpace(d.AnchorMessageID)
			if anchor == "" {
				return nil, fmt.Errorf("decision[%d] (reply) requires anchor_message_id", i)
			}
			if !threadDoc.ownsMessage(anchor) {
				return nil, fmt.Errorf("%w: anchor_message_id %q is not proven to belong to group %s", model.ErrForbidden, anchor, binding.ChatID)
			}
			if threadDoc.RecalledMessages[anchor] {
				return nil, fmt.Errorf("%w: anchor_message_id %q was recalled", model.ErrForbidden, anchor)
			}
			topicKey := strings.TrimSpace(d.TopicRootID)
			if topicKey == "" {
				topicKey = threadDoc.topicKeyForMessage(anchor)
			}
			if lastReply, ok := docSnap.TopicLastReplyAt[topicKey]; ok && now.Sub(lastReply) < time.Duration(bounds.ReplyCooldownSec)*time.Second {
				if !d.UrgentException || strings.TrimSpace(d.UrgentReason) == "" {
					return nil, fmt.Errorf("%w: topic %s is within reply cooldown (%ds); defer or provide urgent_exception with urgent_reason", model.ErrForbidden, topicKey, bounds.ReplyCooldownSec)
				}
			}
			if d.ActionRevision == 0 {
				d.ActionRevision = 1
			}
			action, err := b.prepareGroupOutboxAction(ctx, scope.Store(), binding, batch.BatchID, topicKey, anchor, d.ReplyText, d.ActionRevision)
			if err != nil {
				return nil, err
			}
			d.OutboxActionID = action.ActionID
			d.TopicRootID = topicKey
		}
		if d.Decision == "escalate" {
			if d.Escalation == nil || strings.TrimSpace(d.Escalation.Synopsis) == "" {
				return nil, fmt.Errorf("decision[%d] (escalate) requires escalation.synopsis", i)
			}
		}
		preparedDecisions[i] = d
	}

	var committed *GroupBatchRecord
	_, err = b.editGroupBatches(ctx, scope.Store(), binding.ResourceID, func(doc *groupBatchDoc) error {
		cur := doc.Batches[args.BatchID]
		if cur == nil {
			return fmt.Errorf("batch %s disappeared", args.BatchID)
		}
		if cur.State == BatchStateFenced || cur.PolicyRevision != binding.PolicyRevision {
			return fmt.Errorf("%w: batch %s was fenced before commit", model.ErrForbidden, args.BatchID)
		}
		if cur.State == BatchStateDecided {
			cp := *cur
			committed = &cp
			return nil
		}
		decidedIDs := make(map[string]bool, len(cur.EventIDs))
		var maxReceived time.Time
		for _, ev := range cur.Events {
			decidedIDs[ev.EventID] = true
			if ev.ReceivedAt.After(maxReceived) {
				maxReceived = ev.ReceivedAt
			}
		}
		kept := make([]GroupEventRef, 0, len(doc.Pending))
		for _, p := range doc.Pending {
			if !decidedIDs[p.EventID] {
				kept = append(kept, p)
			}
		}
		doc.Pending = kept
		if maxReceived.After(doc.ProcessedCursor) {
			doc.ProcessedCursor = maxReceived
		}
		if doc.ActiveBatchID == args.BatchID {
			doc.ActiveBatchID = ""
		}
		for _, d := range preparedDecisions {
			if d.Decision == "reply" && d.TopicRootID != "" {
				doc.TopicLastReplyAt[d.TopicRootID] = now
			}
		}
		cur.Decisions = preparedDecisions
		cur.State = BatchStateDecided
		cur.DecidedAt = now
		cur.DecidedBySession = caller.SessionID
		cur.UpdatedAt = now
		cp := *cur
		committed = &cp
		return nil
	})
	if err != nil {
		return nil, err
	}
	return committed, nil
}

func decisionsMatch(a, b []TopicDecision) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Decision != b[i].Decision || a[i].TopicRootID != b[i].TopicRootID || a[i].AnchorMessageID != b[i].AnchorMessageID || a[i].ReplyText != b[i].ReplyText {
			return false
		}
	}
	return true
}

func (b *bridge) reconcileGroupBatches(ctx context.Context, app model.AppContext, now time.Time) (int, error) {
	_, doc, err := b.loadGroupBindings(ctx, app.Store())
	if err != nil {
		return 0, err
	}
	woken := 0
	for _, binding := range doc.Bindings {
		if !binding.isActive() {
			continue
		}
		_, batchDoc, err := b.loadGroupBatches(ctx, app.Store(), binding.ResourceID)
		if err != nil {
			b.logger.Warnf("reconcile group %s batches: %v", binding.ChatID, err)
			continue
		}
		if len(batchDoc.Pending) == 0 {
			continue
		}
		if batchDoc.ActiveBatchID != "" {
			if active := batchDoc.Batches[batchDoc.ActiveBatchID]; active != nil && active.State == BatchStateClaimed && now.Before(active.ClaimLeaseUntil) {
				continue
			}
		}
		earliest := batchDoc.Pending[0]
		if now.Before(earliest.WindowEnd) {
			continue
		}
		attempt := 1
		if batchDoc.LastWakeWindowKey == earliest.WindowKey {
			attempt = batchDoc.LastWakeCount + 1
		}
		data := larkData{
			ChatID:       binding.ChatID,
			ChatType:     channel.ChatTypeGroup,
			ThreadID:     earliest.ThreadRoot,
			Sender:       "system",
			SenderType:   channel.SenderTypeBot,
			WindowKey:    earliest.WindowKey,
			PendingCount: len(batchDoc.Pending),
			Text:         fmt.Sprintf("reconcile pending group window %s (%d events)", earliest.WindowKey, len(batchDoc.Pending)),
		}
		ev := model.Event{
			AppID:      b.app.ID,
			ResourceID: binding.ResourceID,
			Type:       groupReconcileEventType,
			DedupKey:   fmt.Sprintf("%s:reconcile:%s:%d", binding.ResourceID, earliest.WindowKey, attempt),
			OccurredAt: now.UTC(),
			Summary:    model.Summary{Title: fmt.Sprintf("[飞书] 客户群批量对账 · %s", binding.ChatID), Body: data.Text},
			Data:       mustJSON(data),
			Source:     model.Source{Platform: "lark", Verified: false},
		}
		if _, err := app.Publish(ctx, ev); err != nil {
			b.logger.Warnf("publish reconcile reminder for %s: %v", binding.ChatID, err)
			continue
		}
		_, _ = b.editGroupBatches(ctx, app.Store(), binding.ResourceID, func(d *groupBatchDoc) error {
			d.LastWakeWindowKey = earliest.WindowKey
			d.LastWakeCount = attempt
			return nil
		})
		woken++
	}
	return woken, nil
}

func makeBatchID(resourceID string, policyRev uint64, windowKey string, sliceIdx int) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s|%d|%s|%d", resourceID, policyRev, windowKey, sliceIdx)))
	return "gbat_" + hex.EncodeToString(sum[:])[:20]
}

func truncateUTF8Bytes(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}
