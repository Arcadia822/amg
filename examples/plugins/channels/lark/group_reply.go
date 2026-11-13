package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/arcadia/amg/examples/plugins/channels/internal/channel"
	"github.com/arcadia/amg/pkg/model"
	plugin "github.com/arcadia/amg/pkg/plugin"

	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

const (
	groupReplyToolName    = "lark_group_reply"
	groupEscalateToolName = "lark_group_escalate"
	providerUUIDWindow    = 55 * time.Minute
	maxEscalationRunes    = 1000
)

type OutboxState string

const (
	OutboxPrepared         OutboxState = "prepared"
	OutboxSending          OutboxState = "sending"
	OutboxSent             OutboxState = "sent"
	OutboxDefinitelyUnsent OutboxState = "definitely_unsent"
	OutboxUnknown          OutboxState = "unknown"
	OutboxFenced           OutboxState = "fenced"
)

type groupMessageProvenance struct {
	ChatID         string `json:"chat_id"`
	RootMessageID  string `json:"root_message_id"`
	NativeThreadID string `json:"native_thread_id,omitempty"`
	EventID        string `json:"event_id,omitempty"`
}

type GroupThreadBinding struct {
	GroupResourceID  string    `json:"group_resource_id"`
	ChatID           string    `json:"chat_id"`
	NativeThreadID   string    `json:"native_thread_id,omitempty"`
	RootMessageID    string    `json:"root_message_id"`
	RelevantEventIDs []string  `json:"relevant_event_ids,omitempty"`
	LastBotMessageID string    `json:"last_bot_message_id,omitempty"`
	LastBotReplyAt   time.Time `json:"last_bot_reply_at,omitempty"`
	State            string    `json:"state"`
	PolicyRevision   uint64    `json:"policy_revision"`
	UpdatedAt        time.Time `json:"updated_at"`
}

type groupThreadDoc struct {
	Version          int                               `json:"version"`
	GroupResourceID  string                            `json:"group_resource_id"`
	ChatID           string                            `json:"chat_id"`
	Threads          map[string]*GroupThreadBinding    `json:"threads"`
	KnownMessages    map[string]groupMessageProvenance `json:"known_messages"`
	RecalledMessages map[string]bool                   `json:"recalled_messages,omitempty"`
}

func (d *groupThreadDoc) ownsMessage(messageID string) bool {
	if d == nil || messageID == "" {
		return false
	}
	prov, ok := d.KnownMessages[messageID]
	return ok && prov.ChatID == d.ChatID
}

func (d *groupThreadDoc) topicKeyForMessage(messageID string) string {
	if d == nil || messageID == "" {
		return ""
	}
	prov, ok := d.KnownMessages[messageID]
	if !ok {
		return messageID
	}
	if prov.NativeThreadID != "" {
		return prov.NativeThreadID
	}
	if prov.RootMessageID != "" {
		return prov.RootMessageID
	}
	return messageID
}

type GroupOutboxAction struct {
	ActionID          string      `json:"action_id"`
	GroupResourceID   string      `json:"group_resource_id"`
	ChatID            string      `json:"chat_id"`
	DecisionID        string      `json:"decision_id"`
	TopicKey          string      `json:"topic_key"`
	AnchorMessageID   string      `json:"anchor_message_id"`
	Body              string      `json:"body"`
	BodyHash          string      `json:"body_hash"`
	ActionRevision    uint64      `json:"action_revision"`
	PolicyRevision    uint64      `json:"policy_revision"`
	UUID              string      `json:"uuid"`
	State             OutboxState `json:"state"`
	ProviderMessageID string      `json:"provider_message_id,omitempty"`
	ProviderThreadID  string      `json:"provider_thread_id,omitempty"`
	ProviderChatID    string      `json:"provider_chat_id,omitempty"`
	FirstAttemptAt    time.Time   `json:"first_attempt_at,omitempty"`
	LastAttemptAt     time.Time   `json:"last_attempt_at,omitempty"`
	LastError         string      `json:"last_error,omitempty"`
	UpdatedAt         time.Time   `json:"updated_at"`
}

type groupOutboxDoc struct {
	Version         int                           `json:"version"`
	GroupResourceID string                        `json:"group_resource_id"`
	Actions         map[string]*GroupOutboxAction `json:"actions"`
}

type GroupEscalationCase struct {
	CaseID          string    `json:"case_id"`
	EscalationKey   string    `json:"escalation_key"`
	GroupResourceID string    `json:"group_resource_id"`
	ChatID          string    `json:"chat_id"`
	TopicRootID     string    `json:"topic_root_id,omitempty"`
	EvidenceIDs     []string  `json:"evidence_ids"`
	Synopsis        string    `json:"synopsis"`
	Severity        string    `json:"severity"`
	Confidence      string    `json:"confidence"`
	RequestedHelp   string    `json:"requested_help"`
	PrivateOnly     bool      `json:"private_only"`
	HornetReceiver  string    `json:"hornet_receiver"`
	TaskID          string    `json:"task_id,omitempty"`
	CreatedAt       time.Time `json:"created_at"`
	UpdatedAt       time.Time `json:"updated_at"`
}

type groupEscalationDoc struct {
	Version         int                             `json:"version"`
	GroupResourceID string                          `json:"group_resource_id"`
	CasesByKey      map[string]*GroupEscalationCase `json:"cases_by_key"`
}

func groupThreadDocName(resourceID string) model.DocName {
	return model.DocName("group.threads." + resourceID)
}

func groupOutboxDocName(resourceID string) model.DocName {
	return model.DocName("group.outbox." + resourceID)
}

func groupEscalationDocName(resourceID string) model.DocName {
	return model.DocName("group.escalations." + resourceID)
}

func (b *bridge) loadGroupThreads(ctx context.Context, store model.DocumentStore, resourceID string) (model.DocRevision, groupThreadDoc, error) {
	rev, raw, err := store.Read(ctx, groupThreadDocName(resourceID))
	if err != nil {
		return rev, groupThreadDoc{}, err
	}
	doc := groupThreadDoc{
		Version:          1,
		GroupResourceID:  resourceID,
		Threads:          map[string]*GroupThreadBinding{},
		KnownMessages:    map[string]groupMessageProvenance{},
		RecalledMessages: map[string]bool{},
	}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &doc); err != nil {
			return rev, groupThreadDoc{}, err
		}
		if doc.Threads == nil {
			doc.Threads = map[string]*GroupThreadBinding{}
		}
		if doc.KnownMessages == nil {
			doc.KnownMessages = map[string]groupMessageProvenance{}
		}
		if doc.RecalledMessages == nil {
			doc.RecalledMessages = map[string]bool{}
		}
		if doc.Version == 0 {
			doc.Version = 1
		}
	}
	return rev, doc, nil
}

func (b *bridge) editGroupThreads(ctx context.Context, store model.DocumentStore, resourceID string, edit func(*groupThreadDoc) error) (groupThreadDoc, error) {
	b.groupThreadMu.Lock()
	defer b.groupThreadMu.Unlock()
	for range 5 {
		rev, doc, err := b.loadGroupThreads(ctx, store, resourceID)
		if err != nil {
			return doc, err
		}
		if err := edit(&doc); err != nil {
			return doc, err
		}
		raw, err := json.Marshal(doc)
		if err != nil {
			return doc, err
		}
		if _, err := store.Commit(ctx, groupThreadDocName(resourceID), rev, raw); err == nil {
			return doc, nil
		} else if !errors.Is(err, model.ErrDocConflict) {
			return doc, err
		}
	}
	return groupThreadDoc{}, fmt.Errorf("group threads for %s changed during five commits", resourceID)
}

func (b *bridge) recordGroupMessageProvenance(ctx context.Context, store model.DocumentStore, binding *GroupBinding, data larkData, eventID string) error {
	if data.MessageID == "" {
		return nil
	}
	rootID := strings.TrimSpace(data.RootID)
	if rootID == "" {
		rootID = data.MessageID
	}
	nativeThread := strings.TrimSpace(data.NativeThreadID)
	topicKey := nativeThread
	if topicKey == "" {
		topicKey = rootID
	}
	now := time.Now().UTC()
	_, err := b.editGroupThreads(ctx, store, binding.ResourceID, func(doc *groupThreadDoc) error {
		doc.ChatID = binding.ChatID
		doc.KnownMessages[data.MessageID] = groupMessageProvenance{
			ChatID:         binding.ChatID,
			RootMessageID:  rootID,
			NativeThreadID: nativeThread,
			EventID:        eventID,
		}
		tb := doc.Threads[topicKey]
		if tb == nil {
			tb = &GroupThreadBinding{
				GroupResourceID: binding.ResourceID,
				ChatID:          binding.ChatID,
				NativeThreadID:  nativeThread,
				RootMessageID:   rootID,
				State:           "active",
				PolicyRevision:  binding.PolicyRevision,
			}
			doc.Threads[topicKey] = tb
		}
		if nativeThread != "" && tb.NativeThreadID == "" {
			tb.NativeThreadID = nativeThread
		}
		if eventID != "" && !containsStringValue(tb.RelevantEventIDs, eventID) {
			tb.RelevantEventIDs = append(tb.RelevantEventIDs, eventID)
		}
		tb.PolicyRevision = binding.PolicyRevision
		tb.UpdatedAt = now
		return nil
	})
	return err
}

func (b *bridge) markGroupMessageRecalled(ctx context.Context, store model.DocumentStore, resourceID, messageID string) error {
	_, err := b.editGroupThreads(ctx, store, resourceID, func(doc *groupThreadDoc) error {
		doc.RecalledMessages[messageID] = true
		for _, tb := range doc.Threads {
			if tb.RootMessageID == messageID {
				tb.State = "deleted"
				tb.UpdatedAt = time.Now().UTC()
			}
		}
		return nil
	})
	return err
}

func (b *bridge) loadGroupOutbox(ctx context.Context, store model.DocumentStore, resourceID string) (model.DocRevision, groupOutboxDoc, error) {
	rev, raw, err := store.Read(ctx, groupOutboxDocName(resourceID))
	if err != nil {
		return rev, groupOutboxDoc{}, err
	}
	doc := groupOutboxDoc{
		Version:         1,
		GroupResourceID: resourceID,
		Actions:         map[string]*GroupOutboxAction{},
	}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &doc); err != nil {
			return rev, groupOutboxDoc{}, err
		}
		if doc.Actions == nil {
			doc.Actions = map[string]*GroupOutboxAction{}
		}
		if doc.Version == 0 {
			doc.Version = 1
		}
	}
	return rev, doc, nil
}

func (b *bridge) editGroupOutbox(ctx context.Context, store model.DocumentStore, resourceID string, edit func(*groupOutboxDoc) error) (groupOutboxDoc, error) {
	b.outboxMu.Lock()
	defer b.outboxMu.Unlock()
	for range 5 {
		rev, doc, err := b.loadGroupOutbox(ctx, store, resourceID)
		if err != nil {
			return doc, err
		}
		if err := edit(&doc); err != nil {
			return doc, err
		}
		raw, err := json.Marshal(doc)
		if err != nil {
			return doc, err
		}
		if _, err := store.Commit(ctx, groupOutboxDocName(resourceID), rev, raw); err == nil {
			return doc, nil
		} else if !errors.Is(err, model.ErrDocConflict) {
			return doc, err
		}
	}
	return groupOutboxDoc{}, fmt.Errorf("group outbox for %s changed during five commits", resourceID)
}

func outboxActionID(resourceID, decisionID, topicKey string, actionRevision uint64) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s|%s|%s|%d", resourceID, decisionID, topicKey, actionRevision)))
	return "gout_" + hex.EncodeToString(sum[:])[:24]
}

func outboxProviderUUID(resourceID, decisionID, topicKey string, actionRevision uint64) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("uuid|%s|%s|%s|%d", resourceID, decisionID, topicKey, actionRevision)))
	// Platform bounds UUID to 50 chars: "grp-" (4) + 44 hex chars = 48 chars.
	return "grp-" + hex.EncodeToString(sum[:])[:44]
}

func bodyDigest(body string) string {
	sum := sha256.Sum256([]byte(strings.TrimSpace(body)))
	return hex.EncodeToString(sum[:])
}

func (b *bridge) prepareGroupOutboxAction(ctx context.Context, store model.DocumentStore, binding *GroupBinding, decisionID, topicKey, anchorMessageID, body string, actionRevision uint64) (*GroupOutboxAction, error) {
	if actionRevision == 0 {
		actionRevision = 1
	}
	id := outboxActionID(binding.ResourceID, decisionID, topicKey, actionRevision)
	uuid := outboxProviderUUID(binding.ResourceID, decisionID, topicKey, actionRevision)
	hash := bodyDigest(body)
	now := time.Now().UTC()

	var out *GroupOutboxAction
	_, err := b.editGroupOutbox(ctx, store, binding.ResourceID, func(doc *groupOutboxDoc) error {
		if existing := doc.Actions[id]; existing != nil {
			if existing.BodyHash != hash {
				return fmt.Errorf("%w: outbox action %s body differs without incrementing action_revision", model.ErrForbidden, id)
			}
			cp := *existing
			out = &cp
			return nil
		}
		act := &GroupOutboxAction{
			ActionID:        id,
			GroupResourceID: binding.ResourceID,
			ChatID:          binding.ChatID,
			DecisionID:      decisionID,
			TopicKey:        topicKey,
			AnchorMessageID: anchorMessageID,
			Body:            strings.TrimSpace(body),
			BodyHash:        hash,
			ActionRevision:  actionRevision,
			PolicyRevision:  binding.PolicyRevision,
			UUID:            uuid,
			State:           OutboxPrepared,
			UpdatedAt:       now,
		}
		doc.Actions[id] = act
		cp := *act
		out = &cp
		return nil
	})
	return out, err
}

func (b *bridge) fenceGroupOutbox(ctx context.Context, store model.DocumentStore, resourceID string, revision uint64, reason string) error {
	_, err := b.editGroupOutbox(ctx, store, resourceID, func(doc *groupOutboxDoc) error {
		now := time.Now().UTC()
		for _, act := range doc.Actions {
			if act.PolicyRevision < revision && (act.State == OutboxPrepared || act.State == OutboxDefinitelyUnsent) {
				act.State = OutboxFenced
				act.LastError = "fenced: " + reason
				act.UpdatedAt = now
			}
		}
		return nil
	})
	return err
}

func (b *bridge) groupReplyTool() plugin.Tool {
	return plugin.Tool{
		Name: groupReplyToolName,
		Description: "Execute one approved customer-group reply inside a Feishu thread (reply_in_thread=true) using a durable UUID outbox. " +
			"Requires an approved action_id from lark_group_batch_decide; never posts to main feed or owner DM.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"action_id": map[string]any{
					"type":        "string",
					"description": "Approved outbox_action_id returned by lark_group_batch_decide",
				},
			},
			"required": []string{"action_id"},
		},
		Handler: b.handleGroupReply,
	}
}

func (b *bridge) verifyProviderAnchor(ctx context.Context, binding *GroupBinding, anchorID string) error {
	token, err := b.tokens.get(ctx)
	if err != nil {
		return fmt.Errorf("credential unavailable before send: %w", err)
	}
	checkCtx, cancel := context.WithTimeout(ctx, sendBudget)
	defer cancel()
	resp, err := b.api.Im.Message.Get(checkCtx,
		larkim.NewGetMessageReqBuilder().MessageId(anchorID).Build(),
		tenantTokenOption(token),
	)
	if err != nil {
		return fmt.Errorf("verify anchor message %s: %w", anchorID, err)
	}
	if resp == nil || resp.ApiResp == nil {
		return fmt.Errorf("verify anchor message %s: unreadable platform response", anchorID)
	}
	if tokenRejectedCodes[resp.CodeError.Code] {
		b.tokens.invalidate()
	}
	if resp.StatusCode >= 400 || resp.CodeError.Code != 0 {
		return fmt.Errorf("%w: anchor message %s verification refused (status %d, code %d: %s)", model.ErrForbidden, anchorID, resp.StatusCode, resp.CodeError.Code, resp.CodeError.Msg)
	}
	if resp.Data == nil || len(resp.Data.Items) == 0 || resp.Data.Items[0] == nil {
		return fmt.Errorf("%w: anchor message %s not found on platform", model.ErrForbidden, anchorID)
	}
	msg := resp.Data.Items[0]
	if msg.Deleted != nil && *msg.Deleted {
		return fmt.Errorf("%w: anchor message %s was deleted", model.ErrForbidden, anchorID)
	}
	if chatID := value(msg.ChatId); chatID != "" && chatID != binding.ChatID {
		return fmt.Errorf("%w: anchor message %s belongs to chat %s, not %s", model.ErrForbidden, anchorID, chatID, binding.ChatID)
	}
	return nil
}

func (b *bridge) handleGroupReply(ctx context.Context, scope model.ToolCallScope, input json.RawMessage) (any, error) {
	binding, err := b.resolveGroupCaller(ctx, scope)
	if err != nil {
		return nil, err
	}
	var args struct {
		ActionID string `json:"action_id"`
	}
	if err := json.Unmarshal(input, &args); err != nil {
		return nil, fmt.Errorf("%s: invalid arguments: %w", groupReplyToolName, err)
	}
	args.ActionID = strings.TrimSpace(args.ActionID)
	if args.ActionID == "" {
		return nil, fmt.Errorf("%s: action_id is required", groupReplyToolName)
	}

	now := time.Now().UTC()
	var actionSnap *GroupOutboxAction
	var earlyReturn bool
	_, err = b.editGroupOutbox(ctx, scope.Store(), binding.ResourceID, func(doc *groupOutboxDoc) error {
		act := doc.Actions[args.ActionID]
		if act == nil {
			return fmt.Errorf("%w: unknown outbox action %q for group %s", model.ErrForbidden, args.ActionID, binding.ChatID)
		}
		if act.GroupResourceID != binding.ResourceID || act.ChatID != binding.ChatID {
			return fmt.Errorf("%w: outbox action %s does not belong to group %s", model.ErrForbidden, args.ActionID, binding.ChatID)
		}
		if act.State == OutboxFenced || act.PolicyRevision != binding.PolicyRevision {
			return fmt.Errorf("%w: outbox action %s is fenced by policy revision %d", model.ErrForbidden, args.ActionID, binding.PolicyRevision)
		}
		switch act.State {
		case OutboxSent:
			cp := *act
			actionSnap = &cp
			earlyReturn = true
			return nil
		case OutboxUnknown:
			return fmt.Errorf("outbox action %s has unknown outcome; reconcile before retrying and do not blind-resend", args.ActionID)
		case OutboxSending:
			act.State = OutboxUnknown
			act.LastError = "interrupted while sending; outcome unknown"
			act.UpdatedAt = now
			return fmt.Errorf("outbox action %s was interrupted mid-send; marked unknown", args.ActionID)
		case OutboxDefinitelyUnsent:
			if !act.FirstAttemptAt.IsZero() && now.Sub(act.FirstAttemptAt) >= providerUUIDWindow {
				return fmt.Errorf("outbox action %s exceeded the 1-hour provider UUID retry window", args.ActionID)
			}
		case OutboxPrepared:
		default:
			return fmt.Errorf("outbox action %s in unexpected state %s", args.ActionID, act.State)
		}
		cp := *act
		actionSnap = &cp
		return nil
	})
	if err != nil {
		return nil, err
	}
	if earlyReturn {
		return actionSnap, nil
	}

	// Verify local thread provenance + recall state.
	_, threadDoc, err := b.loadGroupThreads(ctx, scope.Store(), binding.ResourceID)
	if err != nil {
		return nil, err
	}
	if !threadDoc.ownsMessage(actionSnap.AnchorMessageID) {
		return nil, fmt.Errorf("%w: anchor message %s is not owned by group %s", model.ErrForbidden, actionSnap.AnchorMessageID, binding.ChatID)
	}
	if threadDoc.RecalledMessages[actionSnap.AnchorMessageID] {
		return nil, fmt.Errorf("%w: anchor message %s was recalled", model.ErrForbidden, actionSnap.AnchorMessageID)
	}
	if tb := threadDoc.Threads[actionSnap.TopicKey]; tb != nil && tb.State == "deleted" {
		return nil, fmt.Errorf("%w: topic %s root was deleted", model.ErrForbidden, actionSnap.TopicKey)
	}

	// Verify anchor on platform before sending.
	if err := b.verifyProviderAnchor(ctx, binding, actionSnap.AnchorMessageID); err != nil {
		if errors.Is(err, model.ErrForbidden) {
			_ = b.markGroupMessageRecalled(ctx, scope.Store(), binding.ResourceID, actionSnap.AnchorMessageID)
		}
		return nil, err
	}

	token, err := b.tokens.get(ctx)
	if err != nil {
		return nil, fmt.Errorf("%s: credential unavailable, nothing was sent: %w", groupReplyToolName, err)
	}

	// Transition to OutboxSending durably before network dispatch.
	_, err = b.editGroupOutbox(ctx, scope.Store(), binding.ResourceID, func(doc *groupOutboxDoc) error {
		act := doc.Actions[args.ActionID]
		if act == nil || act.PolicyRevision != binding.PolicyRevision {
			return fmt.Errorf("%w: outbox action fenced before send", model.ErrForbidden)
		}
		if act.State == OutboxSent {
			cp := *act
			actionSnap = &cp
			earlyReturn = true
			return nil
		}
		if act.State != OutboxPrepared && act.State != OutboxDefinitelyUnsent {
			return fmt.Errorf("outbox action state changed to %s", act.State)
		}
		act.State = OutboxSending
		if act.FirstAttemptAt.IsZero() {
			act.FirstAttemptAt = now
		}
		act.LastAttemptAt = now
		act.UpdatedAt = now
		return nil
	})
	if err != nil {
		return nil, err
	}
	if earlyReturn {
		return actionSnap, nil
	}

	sendCtx, cancel := context.WithTimeout(ctx, sendBudget)
	defer cancel()
	resp, sendErr := b.api.Im.Message.Reply(sendCtx,
		larkim.NewReplyMessageReqBuilder().
			MessageId(actionSnap.AnchorMessageID).
			Body(larkim.NewReplyMessageReqBodyBuilder().
				MsgType(msgTypeText).
				Content(textMessageContent(actionSnap.Body)).
				ReplyInThread(true).
				Uuid(actionSnap.UUID).
				Build()).
			Build(),
		tenantTokenOption(token),
	)

	var result sendResult
	var nativeThreadID string
	switch {
	case sendErr != nil:
		result = failedSend(sendErr)
	case resp == nil || resp.ApiResp == nil:
		result = unreadableSend("reply")
	default:
		result = classifyAnswer(resp.StatusCode, resp.CodeError.Code, resp.CodeError.Msg,
			replyMessageIDOf(resp.Data), replyChatIDOf(resp.Data))
		nativeThreadID = replyThreadIDOf(resp.Data)
		if tokenRejectedCodes[result.facts.BusinessCode] {
			b.tokens.invalidate()
		}
	}

	verdict := channel.Judge(result.facts)
	var finalAction *GroupOutboxAction
	_, commitErr := b.editGroupOutbox(ctx, scope.Store(), binding.ResourceID, func(doc *groupOutboxDoc) error {
		act := doc.Actions[args.ActionID]
		if act == nil {
			return fmt.Errorf("outbox action %s missing after send", args.ActionID)
		}
		act.UpdatedAt = time.Now().UTC()
		switch verdict {
		case channel.OutcomeSent:
			if result.chatID != "" && result.chatID != binding.ChatID {
				act.State = OutboxUnknown
				act.LastError = fmt.Sprintf("reply landed in unexpected chat %s (expected %s)", result.chatID, binding.ChatID)
			} else {
				act.State = OutboxSent
				act.ProviderMessageID = result.messageID
				act.ProviderThreadID = nativeThreadID
				act.ProviderChatID = result.chatID
				act.LastError = ""
			}
		case channel.OutcomeRefused:
			act.State = OutboxDefinitelyUnsent
			act.LastError = result.detail
		default:
			act.State = OutboxUnknown
			act.LastError = result.detail
		}
		cp := *act
		finalAction = &cp
		return nil
	})
	if commitErr != nil {
		return nil, commitErr
	}

	if finalAction.State == OutboxSent {
		_, _ = b.editGroupThreads(ctx, scope.Store(), binding.ResourceID, func(doc *groupThreadDoc) error {
			topicKey := actionSnap.TopicKey
			if nativeThreadID != "" {
				topicKey = nativeThreadID
			}
			tb := doc.Threads[topicKey]
			if tb == nil {
				tb = doc.Threads[actionSnap.TopicKey]
			}
			if tb == nil {
				tb = &GroupThreadBinding{
					GroupResourceID: binding.ResourceID,
					ChatID:          binding.ChatID,
					RootMessageID:   actionSnap.AnchorMessageID,
					State:           "active",
					PolicyRevision:  binding.PolicyRevision,
				}
			}
			if nativeThreadID != "" {
				tb.NativeThreadID = nativeThreadID
			}
			tb.LastBotMessageID = finalAction.ProviderMessageID
			tb.LastBotReplyAt = finalAction.UpdatedAt
			tb.PolicyRevision = binding.PolicyRevision
			tb.UpdatedAt = finalAction.UpdatedAt
			doc.Threads[topicKey] = tb
			if finalAction.ProviderMessageID != "" {
				doc.KnownMessages[finalAction.ProviderMessageID] = groupMessageProvenance{
					ChatID:         binding.ChatID,
					RootMessageID:  tb.RootMessageID,
					NativeThreadID: tb.NativeThreadID,
				}
			}
			return nil
		})
		return finalAction, nil
	}

	if verdict == channel.OutcomeRefused {
		if result.facts.StatusCode == http.StatusForbidden || result.facts.BusinessCode == 230002 {
			_ = b.markGroupMembershipLost(ctx, scope.Store(), binding.ChatID, GroupStateRemoved, "platform refused group reply: "+result.detail)
		}
		return finalAction, fmt.Errorf("%s refused (definitely unsent): %s", groupReplyToolName, result.detail)
	}
	return finalAction, fmt.Errorf("%s outcome unknown (do not blind-resend): %s", groupReplyToolName, result.detail)
}

func (b *bridge) loadGroupEscalations(ctx context.Context, store model.DocumentStore, resourceID string) (model.DocRevision, groupEscalationDoc, error) {
	rev, raw, err := store.Read(ctx, groupEscalationDocName(resourceID))
	if err != nil {
		return rev, groupEscalationDoc{}, err
	}
	doc := groupEscalationDoc{
		Version:         1,
		GroupResourceID: resourceID,
		CasesByKey:      map[string]*GroupEscalationCase{},
	}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &doc); err != nil {
			return rev, groupEscalationDoc{}, err
		}
		if doc.CasesByKey == nil {
			doc.CasesByKey = map[string]*GroupEscalationCase{}
		}
		if doc.Version == 0 {
			doc.Version = 1
		}
	}
	return rev, doc, nil
}

func (b *bridge) editGroupEscalations(ctx context.Context, store model.DocumentStore, resourceID string, edit func(*groupEscalationDoc) error) (groupEscalationDoc, error) {
	b.escalateMu.Lock()
	defer b.escalateMu.Unlock()
	for range 5 {
		rev, doc, err := b.loadGroupEscalations(ctx, store, resourceID)
		if err != nil {
			return doc, err
		}
		if err := edit(&doc); err != nil {
			return doc, err
		}
		raw, err := json.Marshal(doc)
		if err != nil {
			return doc, err
		}
		if _, err := store.Commit(ctx, groupEscalationDocName(resourceID), rev, raw); err == nil {
			return doc, nil
		} else if !errors.Is(err, model.ErrDocConflict) {
			return doc, err
		}
	}
	return groupEscalationDoc{}, fmt.Errorf("group escalations for %s changed during five commits", resourceID)
}

func (b *bridge) groupEscalateTool() plugin.Tool {
	return plugin.Tool{
		Name: groupEscalateToolName,
		Description: "Prepare or deduplicate one bounded, redacted escalation case to the configured Hornet identity for participant-scoped Task App dispatch. " +
			"Suspected security/privacy reports are marked private_only and must not be posted back in detail to customer threads.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"escalation_key":   map[string]any{"type": "string"},
				"topic_root_id":    map[string]any{"type": "string"},
				"evidence_ids":     map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
				"synopsis":         map[string]any{"type": "string"},
				"severity":         map[string]any{"type": "string", "enum": []string{"low", "medium", "high", "critical"}},
				"confidence":       map[string]any{"type": "string", "enum": []string{"low", "medium", "high"}},
				"requested_help":   map[string]any{"type": "string"},
				"private_security": map[string]any{"type": "boolean"},
				"task_id":          map[string]any{"type": "string"},
			},
			"required": []string{"escalation_key", "evidence_ids", "synopsis", "severity", "confidence", "requested_help"},
		},
		Handler: b.handleGroupEscalate,
	}
}

func (b *bridge) handleGroupEscalate(ctx context.Context, scope model.ToolCallScope, input json.RawMessage) (any, error) {
	binding, err := b.resolveGroupCaller(ctx, scope)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(binding.HornetOwnerID) == "" {
		return nil, fmt.Errorf("%w: group %s has no configured hornet_owner_id for escalation", model.ErrForbidden, binding.ChatID)
	}
	var args struct {
		EscalationKey   string   `json:"escalation_key"`
		TopicRootID     string   `json:"topic_root_id"`
		EvidenceIDs     []string `json:"evidence_ids"`
		Synopsis        string   `json:"synopsis"`
		Severity        string   `json:"severity"`
		Confidence      string   `json:"confidence"`
		RequestedHelp   string   `json:"requested_help"`
		PrivateSecurity bool     `json:"private_security"`
		TaskID          string   `json:"task_id"`
	}
	if err := json.Unmarshal(input, &args); err != nil {
		return nil, fmt.Errorf("%s: invalid arguments: %w", groupEscalateToolName, err)
	}
	key := strings.TrimSpace(args.EscalationKey)
	if key == "" || len(args.EvidenceIDs) == 0 || strings.TrimSpace(args.Synopsis) == "" {
		return nil, fmt.Errorf("%s: escalation_key, evidence_ids, and synopsis are required", groupEscalateToolName)
	}

	// Verify every evidence_id belongs to THIS group.
	_, threadDoc, err := b.loadGroupThreads(ctx, scope.Store(), binding.ResourceID)
	if err != nil {
		return nil, err
	}
	_, batchDoc, err := b.loadGroupBatches(ctx, scope.Store(), binding.ResourceID)
	if err != nil {
		return nil, err
	}
	ownedEvents := map[string]bool{}
	for msgID, prov := range threadDoc.KnownMessages {
		if prov.ChatID == binding.ChatID {
			ownedEvents[msgID] = true
			if prov.EventID != "" {
				ownedEvents[prov.EventID] = true
			}
		}
	}
	for _, ev := range batchDoc.Pending {
		if ev.ChatID == binding.ChatID {
			ownedEvents[ev.EventID] = true
			ownedEvents[ev.MessageID] = true
		}
	}
	for _, eid := range args.EvidenceIDs {
		if !ownedEvents[eid] {
			return nil, fmt.Errorf("%w: evidence_id %q does not belong to group %s", model.ErrForbidden, eid, binding.ChatID)
		}
	}

	redactedSynopsis := redactEscalationText(args.Synopsis, maxEscalationRunes)
	redactedHelp := redactEscalationText(args.RequestedHelp, 400)
	receiver := "agent:" + strings.TrimSpace(binding.HornetOwnerID)
	now := time.Now().UTC()

	var resultCase *GroupEscalationCase
	deduped := false
	_, err = b.editGroupEscalations(ctx, scope.Store(), binding.ResourceID, func(doc *groupEscalationDoc) error {
		if existing := doc.CasesByKey[key]; existing != nil {
			deduped = true
			if strings.TrimSpace(args.TaskID) != "" && existing.TaskID == "" {
				existing.TaskID = strings.TrimSpace(args.TaskID)
				existing.UpdatedAt = now
			}
			cp := *existing
			resultCase = &cp
			return nil
		}
		sum := sha256.Sum256([]byte(binding.ResourceID + "|" + key))
		caseID := "gcas_" + hex.EncodeToString(sum[:])[:20]
		c := &GroupEscalationCase{
			CaseID:          caseID,
			EscalationKey:   key,
			GroupResourceID: binding.ResourceID,
			ChatID:          binding.ChatID,
			TopicRootID:     strings.TrimSpace(args.TopicRootID),
			EvidenceIDs:     append([]string(nil), args.EvidenceIDs...),
			Synopsis:        redactedSynopsis,
			Severity:        strings.TrimSpace(args.Severity),
			Confidence:      strings.TrimSpace(args.Confidence),
			RequestedHelp:   redactedHelp,
			PrivateOnly:     args.PrivateSecurity,
			HornetReceiver:  receiver,
			TaskID:          strings.TrimSpace(args.TaskID),
			CreatedAt:       now,
			UpdatedAt:       now,
		}
		doc.CasesByKey[key] = c
		cp := *c
		resultCase = &cp
		return nil
	})
	if err != nil {
		return nil, err
	}

	return map[string]any{
		"case":            resultCase,
		"deduped":         deduped,
		"hornet_receiver": receiver,
		"task_request": map[string]any{
			"receiver":    receiver,
			"title":       fmt.Sprintf("[%s] Group escalation %s", strings.ToUpper(resultCase.Severity), resultCase.CaseID),
			"instruction": fmt.Sprintf("Investigate escalated customer-group case %s (%s). Requested help: %s", resultCase.CaseID, resultCase.Severity, resultCase.RequestedHelp),
			"data": map[string]any{
				"case_id":           resultCase.CaseID,
				"escalation_key":    resultCase.EscalationKey,
				"group_resource_id": resultCase.GroupResourceID,
				"chat_id":           resultCase.ChatID,
				"topic_root_id":     resultCase.TopicRootID,
				"evidence_ids":      resultCase.EvidenceIDs,
				"synopsis":          resultCase.Synopsis,
				"severity":          resultCase.Severity,
				"confidence":        resultCase.Confidence,
				"private_only":      resultCase.PrivateOnly,
			},
		},
	}, nil
}

var (
	secretBearerPattern = regexp.MustCompile(`(?i)(bearer\s+)[A-Za-z0-9._~+/=-]{8,}`)
	secretTokenPattern  = regexp.MustCompile(`\b(?:sk-[A-Za-z0-9]{10,}|t-[A-Za-z0-9._-]{10,}|gh[pousr]_[A-Za-z0-9]{10,}|cli_[A-Za-z0-9]{10,})\b`)
	emailPattern        = regexp.MustCompile(`[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}`)
)

func redactEscalationText(raw string, maxRunes int) string {
	s := strings.TrimSpace(raw)
	s = secretBearerPattern.ReplaceAllString(s, "${1}[REDACTED]")
	s = secretTokenPattern.ReplaceAllString(s, "[REDACTED_TOKEN]")
	s = emailPattern.ReplaceAllString(s, "[REDACTED_EMAIL]")
	runes := []rune(s)
	if maxRunes > 0 && len(runes) > maxRunes {
		return string(runes[:maxRunes]) + "…"
	}
	return s
}

func containsStringValue(list []string, target string) bool {
	for _, item := range list {
		if item == target {
			return true
		}
	}
	return false
}
