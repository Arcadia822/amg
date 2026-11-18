package core

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	nats "github.com/nats-io/nats.go"

	"github.com/arcadia/amg/pkg/model"
)

// targetedAdmission is one durable targeted admission row. It is read and
// written only by Core; an App never sees it.
type targetedAdmission struct {
	OperationID            string
	PayloadHash            string
	EventID                string
	AppID                  string
	EventType              string
	DispatchKind           string
	TaskID                 string
	EffectID               string
	InboxID                string
	ReceiverSubscriptionID string
	ReceiverRevision       uint64
	ReceiverProfileGen     string
	ReceiverSessionID      string
	ReceiptSubscriptionID  string
	AudienceMode           string
	AudienceKey            string
	AudienceJSON           string
	EnvelopeJSON           string
	JetStreamSequence      uint64
	AdmissionState         string
	LiveDeliveryState      string
	Result                 string
	Reason                 string
}

const targetedAdmissionColumns = `operation_id, payload_hash, event_id, app_id, event_type, dispatch_kind, task_id, effect_id,
	inbox_id, receiver_subscription_id, receiver_revision, receiver_profile_generation, receiver_session_id,
	receipt_subscription_id, audience_mode, audience_key, audience_json, envelope_json, js_sequence,
	admission_state, live_delivery_state, result, reason`

func scanTargetedAdmission(row interface{ Scan(...any) error }) (targetedAdmission, error) {
	var a targetedAdmission
	err := row.Scan(&a.OperationID, &a.PayloadHash, &a.EventID, &a.AppID, &a.EventType, &a.DispatchKind,
		&a.TaskID, &a.EffectID, &a.InboxID, &a.ReceiverSubscriptionID, &a.ReceiverRevision,
		&a.ReceiverProfileGen, &a.ReceiverSessionID, &a.ReceiptSubscriptionID, &a.AudienceMode,
		&a.AudienceKey, &a.AudienceJSON, &a.EnvelopeJSON, &a.JetStreamSequence, &a.AdmissionState,
		&a.LiveDeliveryState, &a.Result, &a.Reason)
	return a, err
}

func (s *Service) targetedAdmission(ctx context.Context, operationID string) (*targetedAdmission, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+targetedAdmissionColumns+` FROM targeted_event_admissions WHERE operation_id = ?`, operationID)
	admission, err := scanTargetedAdmission(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to read targeted admission: %w", err)
	}
	return &admission, nil
}

// targetedPayloadHash identifies one admission request by what the caller
// controls. Reception and occurrence times are stamped by the gateway on every
// attempt, so they can never be part of an idempotency identity: including them
// would turn a transport retry into a spurious payload conflict.
func targetedPayloadHash(req model.TargetedPublishRequest) string {
	event := req.Event
	event.OccurredAt = time.Time{}
	event.ReceivedAt = time.Time{}
	raw, _ := json.Marshal(struct {
		Kind      string               `json:"kind"`
		Event     model.Event          `json:"event"`
		Receiver  *model.ReceiverRoute `json:"receiver,omitempty"`
		Receipt   string               `json:"receipt,omitempty"`
		Audience  []string             `json:"audience,omitempty"`
		Recipient string               `json:"recipient,omitempty"`
	}{
		Kind:      req.Kind,
		Event:     event,
		Receiver:  req.Receiver,
		Receipt:   req.ReceiptSubscriptionID,
		Audience:  req.Audience,
		Recipient: req.RecipientSessionID,
	})
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func (s *Service) insertTargetedAdmission(ctx context.Context, req model.TargetedPublishRequest, hash string) error {
	envelope, err := json.Marshal(req.Event)
	if err != nil {
		return fmt.Errorf("failed to encode targeted event: %w", err)
	}
	audienceJSON, _ := json.Marshal(req.Audience)
	var receiverID, profileGen, receiverSessionID string
	var revision uint64
	if req.Receiver != nil {
		receiverID = req.Receiver.SubscriptionID
		revision = req.Receiver.Revision
		profileGen = req.Receiver.ProfileGeneration
		receiverSessionID = req.Receiver.TargetSessionID
	}
	audienceMode := req.Event.AudienceMode
	audienceKey := req.Event.AudienceKey
	if isTaskTargetedKind(req.Kind) {
		// Every Task Event is private: its stored audience is the exact session
		// list recovery restores, so an empty one is never written.
		audienceMode = model.AudienceModeExplicitSessions
		audienceKey = ""
	}
	now := time.Now().UTC()
	_, err = s.db.ExecContext(ctx, `
		INSERT INTO targeted_event_admissions (
			operation_id, payload_hash, event_id, app_id, event_type, dispatch_kind, task_id, effect_id, inbox_id,
			receiver_subscription_id, receiver_revision, receiver_profile_generation, receiver_session_id,
			receipt_subscription_id, audience_mode, audience_key, audience_json, envelope_json, js_sequence,
			admission_state, live_delivery_state, result, reason, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, '', ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, '', '', ?, ?)
	`, req.OperationID, hash, req.Event.ID, req.Event.AppID, req.Event.Type, req.Kind, req.TaskID, req.EffectID,
		receiverID, revision, profileGen, receiverSessionID, req.ReceiptSubscriptionID, audienceMode, audienceKey,
		string(audienceJSON), string(envelope), model.TargetedAdmissionPrepared, model.TargetedLiveNotAttempted, now, now)
	if err != nil {
		return fmt.Errorf("failed to prepare targeted admission: %w", err)
	}
	return nil
}

func (s *Service) finishTargetedAdmission(ctx context.Context, operationID string, seq uint64, state, result, reason string) error {
	now := time.Now().UTC()
	_, err := s.db.ExecContext(ctx, `
		UPDATE targeted_event_admissions
		SET js_sequence = CASE WHEN ? > 0 THEN ? ELSE js_sequence END,
		    admission_state = ?, result = ?, reason = ?, updated_at = ?
		WHERE operation_id = ?
	`, seq, seq, state, result, reason, now, operationID)
	if err != nil {
		return fmt.Errorf("failed to finish targeted admission: %w", err)
	}
	return nil
}

func (s *Service) setTargetedLiveState(ctx context.Context, operationID, state, result, reason string) error {
	now := time.Now().UTC()
	_, err := s.db.ExecContext(ctx, `
		UPDATE targeted_event_admissions
		SET live_delivery_state = ?, result = CASE WHEN ? != '' THEN ? ELSE result END,
		    reason = CASE WHEN ? != '' THEN ? ELSE reason END, updated_at = ?
		WHERE operation_id = ?
	`, state, result, result, reason, reason, now, operationID)
	if err != nil {
		return fmt.Errorf("failed to record targeted live state: %w", err)
	}
	return nil
}

// PublishToReceivers admits one Task-App-scoped targeted event. Receipt
// subscription routing is exact; an assigned event is dispatched only to the
// pinned receiver fact after Core revalidates the same enabled new-session rule
// and its revision/profile generation in this transaction. Any mismatch fails
// visibly: Core never falls back to another rule or to App-wide matching.
func (s *Service) PublishToReceivers(ctx context.Context, req model.TargetedPublishRequest) (model.TargetedPublishResult, error) {
	if strings.TrimSpace(req.OperationID) == "" {
		return model.TargetedPublishResult{}, fmt.Errorf("%w: operation id is required", ErrInvalid)
	}
	if strings.TrimSpace(req.Event.ID) == "" {
		return model.TargetedPublishResult{}, fmt.Errorf("%w: a stable event id is required", ErrInvalid)
	}
	switch req.Kind {
	case model.TargetedKindTaskAssigned, model.TargetedKindTaskLifecycle, model.TargetedKindTaskMessage:
	default:
		return model.TargetedPublishResult{}, fmt.Errorf("%w: unsupported targeted kind %q", ErrInvalid, req.Kind)
	}

	hash := targetedPayloadHash(req)
	// The pipeline lock keeps every append in stream order. The service lock is
	// held across the same span because subscription edits, disables and cancels
	// mutate under it: a receiver rule validated here can never change between the
	// admission decision and the dispatch that decision selects.
	s.pipelineMu.Lock()
	s.mu.Lock()
	serviceLocked := true
	releaseServiceLock := func() {
		if serviceLocked {
			serviceLocked = false
			s.mu.Unlock()
		}
	}
	defer func() {
		releaseServiceLock()
		s.pipelineMu.Unlock()
	}()

	if existing, err := s.targetedAdmission(ctx, req.OperationID); err != nil {
		return model.TargetedPublishResult{}, err
	} else if existing != nil {
		if existing.PayloadHash != hash {
			return model.TargetedPublishResult{}, fmt.Errorf("%w: operation %q was already used with a different request", ErrInvalid, req.OperationID)
		}
		switch existing.AdmissionState {
		case model.TargetedAdmissionCommitted:
			live := existing.LiveDeliveryState
			if req.Kind == model.TargetedKindTaskMessage && live != model.TargetedLiveEnqueued {
				return model.TargetedPublishResult{Status: model.TargetedResultUnknown, EventID: existing.EventID, LiveDelivery: live, Reason: "live delivery is not durably recorded"}, nil
			}
			return model.TargetedPublishResult{Status: model.TargetedResultConfirmed, EventID: existing.EventID, LiveDelivery: live}, nil
		case model.TargetedAdmissionRejected:
			return model.TargetedPublishResult{Status: model.TargetedResultRejected, EventID: existing.EventID, Reason: existing.Reason}, nil
		case model.TargetedAdmissionUnknown:
			return model.TargetedPublishResult{Status: model.TargetedResultUnknown, EventID: existing.EventID, LiveDelivery: existing.LiveDeliveryState, Reason: existing.Reason}, nil
		}
		// prepared: a previous attempt may have appended. Continue with the same
		// Event ID and admission row.
	}

	// A live message reserves the recipient endpoint before any Event is
	// appended: an offline, expired or full endpoint commits nothing.
	var reserved *sessionEndpoint
	if req.Kind == model.TargetedKindTaskMessage {
		ep, err := s.reserveEndpointFrame(ctx, req.RecipientSessionID)
		if err != nil {
			return model.TargetedPublishResult{Status: model.TargetedResultRejected, Reason: err.Error()}, nil
		}
		reserved = ep
		defer func() {
			if reserved != nil {
				s.releaseEndpointReservation(reserved)
			}
		}()
	}

	event := req.Event
	now := time.Now().UTC()
	event.ReceivedAt = now
	if event.OccurredAt.IsZero() || event.OccurredAt.After(now) {
		event.OccurredAt = now
	}
	req.Event = event

	// Validation and the exact audience resolve in one read transaction, before
	// any admission row or Event exists. A refusal here therefore creates neither.
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.TargetedPublishResult{}, fmt.Errorf("failed to begin targeted admission tx: %w", err)
	}
	route, audience, err := s.validateTargetedTx(ctx, tx, req)
	if err != nil {
		_ = tx.Rollback()
		return model.TargetedPublishResult{Status: model.TargetedResultRejected, EventID: event.ID, Reason: err.Error()}, nil
	}
	if err := tx.Commit(); err != nil {
		return model.TargetedPublishResult{}, fmt.Errorf("failed to commit targeted validation: %w", err)
	}
	// Every targeted Task Event is private: the exact session audience is the only
	// way to read it, and an Event with no audience would be App-wide.
	event.AudienceMode = model.AudienceModeExplicitSessions
	event.AudienceKey = ""
	req.Event = event
	req.Audience = audience
	envelope, err := json.Marshal(event)
	if err != nil {
		return model.TargetedPublishResult{}, fmt.Errorf("failed to encode targeted event: %w", err)
	}
	// The admission row is written before the append: recovery reconciles the
	// Event by this row's stored audience, never by ordinary matching.
	if existing, _ := s.targetedAdmission(ctx, req.OperationID); existing == nil {
		if err := s.insertTargetedAdmission(ctx, req, hash); err != nil {
			return model.TargetedPublishResult{}, err
		}
	}

	msg := nats.NewMsg(fmt.Sprintf("amg.events.%s.%s", event.AppID, event.Type))
	msg.Data = envelope
	msg.Header.Set("Nats-Msg-Id", "targeted:"+event.ID)
	ack, publishErr := s.js.PublishMsg(msg)
	if publishErr != nil {
		_ = s.finishTargetedAdmission(context.WithoutCancel(ctx), req.OperationID, 0, model.TargetedAdmissionUnknown, model.TargetedResultUnknown, "targeted append outcome is not durably known")
		return model.TargetedPublishResult{Status: model.TargetedResultUnknown, EventID: event.ID, Reason: publishErr.Error()}, nil
	}
	seq := ack.Sequence

	cutoff := s.retentionCutoff()
	var catchUp []dispatchBatch
	if seq > 1 {
		gapBatches, catchUpErr := s.catchUpToSeq(ctx, seq-1, cutoff, modeAdmission)
		if catchUpErr != nil {
			_ = s.finishTargetedAdmission(context.WithoutCancel(ctx), req.OperationID, 0, model.TargetedAdmissionUnknown, model.TargetedResultUnknown, catchUpErr.Error())
			return model.TargetedPublishResult{Status: model.TargetedResultUnknown, EventID: event.ID, Reason: catchUpErr.Error()}, nil
		}
		catchUp = gapBatches
	}

	// If the duplicate ack names an already indexed event, the committed row is
	// the authority: never re-index or re-dispatch it.
	alreadyIndexed, err := s.eventIndexed(ctx, event.ID)
	if err != nil {
		return model.TargetedPublishResult{}, err
	}
	var launchTask *runtimeTask
	var notif *targetedNotification
	if !alreadyIndexed {
		index, err := s.targetedIndexTx(ctx, seq, event, req, route, audience)
		if err != nil {
			_ = s.finishTargetedAdmission(context.WithoutCancel(ctx), req.OperationID, seq, model.TargetedAdmissionUnknown, model.TargetedResultUnknown, err.Error())
			return model.TargetedPublishResult{Status: model.TargetedResultUnknown, EventID: event.ID, Reason: err.Error()}, nil
		}
		launchTask = index.runtimeTask
		notif = index.notification
	}

	if err := s.finishTargetedAdmission(ctx, req.OperationID, seq, model.TargetedAdmissionCommitted, model.TargetedResultConfirmed, ""); err != nil {
		return model.TargetedPublishResult{}, err
	}
	releaseServiceLock()

	// Gap sequences were committed before this Event, so their external work runs
	// first and in stream order: an ordinary admission never drops it either.
	if len(catchUp) > 0 {
		s.deliveryWG.Add(dispatchRuntimeCount(catchUp))
		s.dispatchBatches(dispatchContext{values: ctx, lifetime: s.ctx}, catchUp)
	}
	if launchTask != nil {
		s.deliveryWG.Add(1)
		s.deliverRuntimeRequests([]runtimeTask{*launchTask})
	}
	if notif != nil {
		if s.notifyWaiters(notif.SubscriberID, &notif.Notification) {
			s.markWakeDelivered(notif.SubscriberID, []string{notif.Notification.EventID})
		}
	}

	result := model.TargetedPublishResult{Status: model.TargetedResultConfirmed, EventID: event.ID}
	if req.Kind == model.TargetedKindTaskMessage {
		// Once the durable Event and audience exist, the live frame is a one-shot
		// attempt. A failed enqueue stays unknown and is never replayed.
		if err := s.setTargetedLiveState(ctx, req.OperationID, model.TargetedLiveAttempted, "", ""); err != nil {
			return model.TargetedPublishResult{Status: model.TargetedResultUnknown, EventID: event.ID, Reason: err.Error()}, nil
		}
		frame := model.EndpointFrame{Kind: model.EndpointFrameTaskMessage, TaskMessage: req.Message}
		if frame.TaskMessage == nil {
			frame.TaskMessage = &model.TaskMessageFrame{
				Format:  model.TaskMessageFormat,
				EventID: event.ID,
				TaskID:  req.TaskID,
				From:    event.ReplyTo,
				ReplyTo: event.ReplyTo,
			}
		}
		if s.enqueueEndpointFrame(reserved, frame) {
			reserved = nil
			// The frame is in the buffer, but the durable record of that enqueue is
			// what a retry and a restart read. If it cannot be written the answer is
			// unknown, not confirmed: the caller must not be told a delivery is
			// recorded when it is not. The frame is never attempted again either way.
			if err := s.setTargetedLiveState(ctx, req.OperationID, model.TargetedLiveEnqueued, model.TargetedResultConfirmed, ""); err != nil {
				return model.TargetedPublishResult{Status: model.TargetedResultUnknown, EventID: event.ID, LiveDelivery: model.TargetedLiveAttempted, Reason: err.Error()}, nil
			}
			result.LiveDelivery = model.TargetedLiveEnqueued
		} else {
			if err := s.setTargetedLiveState(ctx, req.OperationID, model.TargetedLiveUnknown, model.TargetedResultUnknown, "endpoint buffer did not accept the frame"); err != nil {
				return model.TargetedPublishResult{Status: model.TargetedResultUnknown, EventID: event.ID, LiveDelivery: model.TargetedLiveUnknown, Reason: err.Error()}, nil
			}
			result.Status = model.TargetedResultUnknown
			result.LiveDelivery = model.TargetedLiveUnknown
			result.Reason = "the Event is durable but live delivery is not durably known"
		}
	}
	return result, nil
}

// targetedIndex is the durable work one targeted Event selected.
type targetedIndex struct {
	runtimeTask  *runtimeTask
	notification *targetedNotification
}

type targetedNotification struct {
	SubscriberID string
	Notification model.Notification
}

func (s *Service) eventIndexed(ctx context.Context, eventID string) (bool, error) {
	var one int
	err := s.db.QueryRowContext(ctx, `SELECT 1 FROM events WHERE id = ?`, eventID).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// validateTargetedTx revalidates the pinned route, receipt and participant
// grant before anything is appended, and resolves the exact session audience
// the Event carries. A route edit, disable, revision bump or profile rebind
// before admission fails here without fallback; an Event that cannot name its
// exact audience is refused rather than admitted App-wide.
func (s *Service) validateTargetedTx(ctx context.Context, tx *sql.Tx, req model.TargetedPublishRequest) (*resolvedReceiver, []string, error) {
	parentSession, err := taskParentSession(req)
	if err != nil {
		return nil, nil, err
	}
	if parentSession == "" && req.ReceiptSubscriptionID != "" {
		// Lifecycle transition payloads do not repeat the caller block; the exact
		// receipt subscription's owner is the initiating Session fact.
		if err := tx.QueryRowContext(ctx, `SELECT owner_id FROM subscriptions WHERE id = ?`, req.ReceiptSubscriptionID).Scan(&parentSession); err != nil && !errors.Is(err, sql.ErrNoRows) {
			return nil, nil, fmt.Errorf("failed to resolve receipt owner: %w", err)
		}
	}
	var route *resolvedReceiver
	if req.Kind == model.TargetedKindTaskAssigned {
		if req.Receiver == nil {
			return nil, nil, fmt.Errorf("%w: an assigned event requires a pinned receiver", ErrInvalid)
		}
		resolved, err := s.validateReceiverRouteTx(ctx, tx, *req.Receiver, req.Event)
		if err != nil {
			return nil, nil, err
		}
		route = resolved
	}
	if req.ReceiptSubscriptionID != "" {
		if err := validateReceiptSubscriptionTx(ctx, tx, req.ReceiptSubscriptionID, parentSession, req.Event.AppID); err != nil {
			return nil, nil, err
		}
	}
	if req.Kind == model.TargetedKindTaskLifecycle && req.ReceiptSubscriptionID == "" {
		return nil, nil, fmt.Errorf("%w: a lifecycle event requires the exact parent receipt", ErrInvalid)
	}
	var audience []string
	switch req.Kind {
	case model.TargetedKindTaskMessage:
		grant, err := validateParticipantGrantTx(ctx, tx, req)
		if err != nil {
			return nil, nil, err
		}
		audience = []string{grant.ParentSessionID, grant.ChildSessionID}
	case model.TargetedKindTaskAssigned:
		if parentSession == "" {
			return nil, nil, fmt.Errorf("%w: an assigned event requires its initiating session", ErrAdmissionRejected)
		}
		// The initiating Session sees the assigned state; a session target is the
		// one receiver that reads it, while a launched child is added when Core
		// links the trigger to the Session it created.
		audience = []string{parentSession}
		if route != nil && route.TargetSessionID != "" {
			audience = append(audience, route.TargetSessionID)
		}
	case model.TargetedKindTaskLifecycle:
		if parentSession == "" {
			return nil, nil, fmt.Errorf("%w: a lifecycle event requires its initiating session", ErrAdmissionRejected)
		}
		audience = []string{parentSession}
	default:
		return nil, nil, fmt.Errorf("%w: unsupported targeted kind %q", ErrInvalid, req.Kind)
	}
	audience = uniqueStrings(audience)
	if len(audience) == 0 {
		return nil, nil, fmt.Errorf("%w: a targeted event needs an exact audience", ErrAdmissionRejected)
	}
	return route, audience, nil
}

// targetedAdmissionByEventTx reads the admission row of one Event inside the
// recovery transaction. A nil row means the Event was never admitted by the
// targeted path.
func (s *Service) targetedAdmissionByEventTx(ctx context.Context, tx *sql.Tx, eventID string) (*targetedAdmission, error) {
	row := tx.QueryRowContext(ctx, `SELECT `+targetedAdmissionColumns+` FROM targeted_event_admissions WHERE event_id = ?`, eventID)
	admission, err := scanTargetedAdmission(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to read targeted admission for event %s: %w", eventID, err)
	}
	return &admission, nil
}

// recoverTargetedIndexTx restores the local state of one already-appended
// targeted Event from its stored admission: the exact audience, the delivered
// read state of every participant and the parent receipt notification. It never
// re-runs matching, never launches a Runtime and never wakes a waiter, because
// the original admission already owned those external effects.
func (s *Service) recoverTargetedIndexTx(ctx context.Context, tx *sql.Tx, seq uint64, event model.Event, admission *targetedAdmission) error {
	var audience []string
	if strings.TrimSpace(admission.AudienceJSON) != "" {
		_ = json.Unmarshal([]byte(admission.AudienceJSON), &audience)
	}
	for _, sessionID := range uniqueStrings(audience) {
		if _, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO event_audience (event_id, session_id) VALUES (?, ?)`, event.ID, sessionID); err != nil {
			return fmt.Errorf("failed to restore targeted audience: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT OR IGNORE INTO event_states (subscriber_id, event_id, seen, notification_cleared, notification_replaced, notify)
			VALUES (?, ?, 0, 0, 0, 0)
		`, sessionID, event.ID); err != nil {
			return fmt.Errorf("failed to restore targeted read state: %w", err)
		}
	}
	if admission.DispatchKind == model.TargetedKindTaskLifecycle && admission.ReceiptSubscriptionID != "" {
		summaryBytes, err := json.Marshal(event.Summary)
		if err != nil {
			return fmt.Errorf("failed to marshal recovered summary: %w", err)
		}
		var owner string
		if err := tx.QueryRowContext(ctx, `SELECT owner_id FROM subscriptions WHERE id = ?`, admission.ReceiptSubscriptionID).Scan(&owner); err != nil && !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("failed to resolve recovered receipt owner: %w", err)
		}
		if owner != "" {
			if _, err := insertNotificationTx(ctx, tx, owner, event.ID, event.AppID, string(summaryBytes), event.ReceivedAt, event.MergeKey); err != nil {
				return err
			}
		}
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE targeted_event_admissions
		SET admission_state = ?, js_sequence = CASE WHEN ? > 0 THEN ? ELSE js_sequence END
		WHERE event_id = ?
	`, model.TargetedAdmissionCommitted, seq, seq, event.ID); err != nil {
		return fmt.Errorf("failed to record recovered targeted admission: %w", err)
	}
	return nil
}

// uniqueStrings drops empty and repeated entries while preserving order.
func uniqueStrings(values []string) []string {
	seen := make(map[string]bool, len(values))
	out := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" || seen[value] {
			continue
		}
		seen[value] = true
		out = append(out, value)
	}
	return out
}

// isTaskTargetedKind reports whether one internal kind is a Task Event kind.
func isTaskTargetedKind(kind string) bool {
	switch kind {
	case model.TargetedKindTaskAssigned, model.TargetedKindTaskLifecycle, model.TargetedKindTaskMessage:
		return true
	default:
		return false
	}
}

type resolvedReceiver struct {
	SubscriptionID  string
	Revision        uint64
	OwnerID         string
	Mode            string
	TargetSessionID string
	Setup           model.NewSessionSetup
	Instruction     string
	BudgetJSON      string
	Notify          bool
	Once            bool
}

type participantGrant struct {
	ID              string
	TaskID          string
	ParentSessionID string
	ChildSessionID  string
}

// validateReceiverRouteTx pins the one rule and checks every immutable fact the
// Task stored: the current revision, the enabled rule, its mode, the matching
// task.assigned filter, the exact resolved profile generation of a launch, and
// the session a session rule delivers into. A rule whose wake policy Core cannot
// honour for an immediate assignment is refused before anything is appended.
func (s *Service) validateReceiverRouteTx(ctx context.Context, tx *sql.Tx, route model.ReceiverRoute, event model.Event) (*resolvedReceiver, error) {
	var (
		mode, status, owner, appID, filtersJSON, setupJSON, instruction, budgetJSON string
		enabled, notify, currentRevision, onceInt                                   int
		channel, deliveryJSON                                                       sql.NullString
	)
	err := tx.QueryRowContext(ctx, `
		SELECT s.mode, s.status, rv.owner_id, rv.app_id, rv.filters_json, rv.enabled, rv.revision,
		       COALESCE(rv.setup_json, ''), COALESCE(rv.instruction, ''), COALESCE(rv.budget_json, ''),
		       rv.notify, rv.channel, rv.once, rv.delivery_json
		FROM subscriptions s
		JOIN subscription_revisions rv ON rv.subscription_id = s.id
		WHERE s.id = ? AND rv.revision = (
			SELECT MAX(r2.revision) FROM subscription_revisions r2 WHERE r2.subscription_id = s.id
		)
	`, route.SubscriptionID).Scan(&mode, &status, &owner, &appID, &filtersJSON, &enabled, &currentRevision,
		&setupJSON, &instruction, &budgetJSON, &notify, &channel, &onceInt, &deliveryJSON)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("%w: pinned receiver %s no longer exists", ErrAdmissionRejected, route.SubscriptionID)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to read pinned receiver: %w", err)
	}
	if status != model.SubscriptionStatusActive || enabled == 0 {
		return nil, fmt.Errorf("%w: pinned receiver %s is no longer enabled and active", ErrAdmissionRejected, route.SubscriptionID)
	}
	if uint64(currentRevision) != route.Revision {
		return nil, fmt.Errorf("%w: pinned receiver %s revision changed (%d != %d)", ErrAdmissionRejected, route.SubscriptionID, currentRevision, route.Revision)
	}
	if appID != event.AppID || event.Type != "task.assigned" {
		return nil, fmt.Errorf("%w: pinned receiver does not admit %s", ErrAdmissionRejected, event.Type)
	}
	if !matchChannel(channel.String, event.Channel) {
		return nil, fmt.Errorf("%w: pinned receiver channel no longer matches", ErrAdmissionRejected)
	}
	var filters []model.Condition
	if filtersJSON != "" {
		_ = json.Unmarshal([]byte(filtersJSON), &filters)
	}
	if matched, matchErr := MatchesConditions(event, filters); matchErr != nil || !matched {
		return nil, fmt.Errorf("%w: pinned receiver filter no longer matches", ErrAdmissionRejected)
	}
	// A Task assignment is immediate. A window or a quiet period belongs to the
	// receiver's own wake policy, which the targeted path never applies, so the
	// admission is refused instead of silently delivering around it.
	if deliveryJSON.Valid && strings.TrimSpace(deliveryJSON.String) != "" {
		var policy model.DeliveryPolicy
		if json.Unmarshal([]byte(deliveryJSON.String), &policy) != nil || deliveryWindowed(&policy) || policy.DND != nil {
			return nil, fmt.Errorf("%w: pinned receiver %s carries a delivery policy this Task dispatch cannot honour", ErrAdmissionRejected, route.SubscriptionID)
		}
	}
	resolved := &resolvedReceiver{
		SubscriptionID: route.SubscriptionID,
		Revision:       route.Revision,
		OwnerID:        owner,
		Mode:           mode,
		Instruction:    instruction,
		BudgetJSON:     budgetJSON,
		Notify:         notify != 0,
		Once:           onceInt != 0,
	}
	switch mode {
	case model.SubscriptionModeInSession:
		// A session target delivers into the named session itself, so the pinned
		// rule must belong to it and the route must name exactly that session.
		target := strings.TrimSpace(route.TargetSessionID)
		if target == "" || owner != target {
			return nil, fmt.Errorf("%w: pinned receiver %s is not the target session's own rule", ErrAdmissionRejected, route.SubscriptionID)
		}
		resolved.TargetSessionID = target
		return resolved, nil
	case model.SubscriptionModeNewSession:
		if strings.TrimSpace(route.TargetSessionID) != "" {
			return nil, fmt.Errorf("%w: pinned receiver %s is a launch rule and carries no target session", ErrAdmissionRejected, route.SubscriptionID)
		}
	default:
		return nil, fmt.Errorf("%w: pinned receiver %s has an unsupported mode", ErrAdmissionRejected, route.SubscriptionID)
	}
	var setup model.NewSessionSetup
	if setupJSON != "" {
		if err := json.Unmarshal([]byte(setupJSON), &setup); err != nil {
			return nil, fmt.Errorf("%w: pinned receiver setup is unreadable", ErrAdmissionRejected)
		}
	}
	var budget *model.LaunchBudget
	if budgetJSON != "" {
		var parsed model.LaunchBudget
		if json.Unmarshal([]byte(budgetJSON), &parsed) == nil {
			budget = &parsed
		}
	}
	generation := receiverProfileGeneration(owner, setup, budget, s.runtimeRegistrationRevision(setup.Runtime))
	if route.ProfileGeneration != "" && generation != route.ProfileGeneration {
		return nil, fmt.Errorf("%w: pinned receiver profile generation changed", ErrAdmissionRejected)
	}
	resolved.Setup = setup
	return resolved, nil
}

func validateReceiptSubscriptionTx(ctx context.Context, tx *sql.Tx, subscriptionID, parentSession, appID string) error {
	var owner, mode, status, subApp string
	err := tx.QueryRowContext(ctx, `
		SELECT owner_id, mode, status, app_id FROM subscriptions WHERE id = ?
	`, subscriptionID).Scan(&owner, &mode, &status, &subApp)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: parent receipt subscription %s no longer exists", ErrAdmissionRejected, subscriptionID)
	}
	if err != nil {
		return fmt.Errorf("failed to read parent receipt: %w", err)
	}
	if owner != parentSession || mode != model.SubscriptionModeInSession || status != model.SubscriptionStatusActive || subApp != appID {
		return fmt.Errorf("%w: parent receipt subscription %s is not the exact initiating-session receipt", ErrAdmissionRejected, subscriptionID)
	}
	return nil
}

func validateParticipantGrantTx(ctx context.Context, tx *sql.Tx, req model.TargetedPublishRequest) (participantGrant, error) {
	var grant participantGrant
	var state string
	err := tx.QueryRowContext(ctx, `
		SELECT id, task_id, parent_session_id, child_session_id, state
		FROM task_participant_grants WHERE task_id = ?
	`, req.TaskID).Scan(&grant.ID, &grant.TaskID, &grant.ParentSessionID, &grant.ChildSessionID, &state)
	if errors.Is(err, sql.ErrNoRows) {
		return grant, fmt.Errorf("%w: task %s has no participant grant", ErrAdmissionRejected, req.TaskID)
	}
	if err != nil {
		return grant, fmt.Errorf("failed to read participant grant: %w", err)
	}
	if state != "active" || grant.TaskID != req.TaskID {
		return grant, fmt.Errorf("%w: task %s participant grant is not active", ErrAdmissionRejected, req.TaskID)
	}
	if req.GrantID != "" && req.GrantID != grant.ID {
		return grant, fmt.Errorf("%w: task %s participant grant does not match", ErrAdmissionRejected, req.TaskID)
	}
	caller := req.CallerSessionID
	recipient := req.RecipientSessionID
	expectedRecipient := ""
	switch caller {
	case grant.ParentSessionID:
		expectedRecipient = grant.ChildSessionID
	case grant.ChildSessionID:
		expectedRecipient = grant.ParentSessionID
	default:
		return grant, fmt.Errorf("%w: caller is not a task participant", ErrAdmissionRejected)
	}
	if recipient != expectedRecipient {
		return grant, fmt.Errorf("%w: recipient is not the other task participant", ErrAdmissionRejected)
	}
	return grant, nil
}

func taskParentSession(req model.TargetedPublishRequest) (string, error) {
	if len(req.Event.Data) == 0 {
		return "", nil
	}
	var data struct {
		Caller struct {
			SessionID string `json:"session_id"`
		} `json:"caller"`
	}
	if err := json.Unmarshal(req.Event.Data, &data); err != nil {
		return "", nil
	}
	return data.Caller.SessionID, nil
}

func (s *Service) buildTargetedRuntimeTaskTx(ctx context.Context, tx *sql.Tx, req model.TargetedPublishRequest, route *resolvedReceiver) (*runtimeTask, error) {
	setup := route.Setup
	settings := model.AgentSettings{Runtime: setup.Runtime, Harness: setup.Harness, Workspace: setup.Workspace, Args: setup.Args}
	settingsBytes, _ := json.Marshal(settings)
	notifyInt := 0
	if route.Notify {
		notifyInt = 1
	}
	status := "launching"
	statusError := ""
	var charge *launchBudgetCharge
	if targetErr := s.verifyRuntimeTarget(setup); targetErr != nil {
		status = "failed"
		statusError = targetErr.Error()
	} else {
		refusal, charged, budgetErr := consumeLaunchBudgetTx(ctx, tx, route.SubscriptionID, route.BudgetJSON)
		if budgetErr != nil {
			return nil, budgetErr
		}
		if refusal != "" {
			status = "failed"
			statusError = refusal
		}
		charge = charged
	}
	summaryBytes, _ := json.Marshal(req.Event.Summary)
	trgID := generateID("trg")
	reqID := generateID("rtreq")
	createdAt := time.Now().UTC()
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO triggers (id, event_id, rule_id, agent_id, settings_json, summary_json, instruction, status, error, runtime, runtime_request_id, notify, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(event_id, rule_id) DO NOTHING
	`, trgID, req.Event.ID, route.SubscriptionID, route.OwnerID, string(settingsBytes), string(summaryBytes),
		route.Instruction, status, statusError, setup.Runtime, reqID, notifyInt, createdAt); err != nil {
		return nil, fmt.Errorf("failed to insert targeted trigger: %w", err)
	}
	if status != "launching" || charge == nil {
		return nil, nil
	}
	return &runtimeTask{
		charge: *charge,
		trigger: model.Trigger{
			ID:               trgID,
			EventID:          req.Event.ID,
			SubscriptionID:   route.SubscriptionID,
			AgentID:          route.OwnerID,
			Runtime:          setup.Runtime,
			RuntimeRequestID: reqID,
			Settings:         settings,
			Summary:          req.Event.Summary,
			Instruction:      route.Instruction,
			Status:           "launching",
			CreatedAt:        createdAt,
		},
		req: model.RuntimeCreateRequest{
			RequestID:   reqID,
			TriggerID:   trgID,
			Runtime:     setup.Runtime,
			Harness:     setup.Harness,
			Workspace:   setup.Workspace,
			Args:        setup.Args,
			Instruction: route.Instruction,
			GatewayURL:  s.gatewayURL,
			Event: model.RuntimeEvent{
				ID:         req.Event.ID,
				AppID:      req.Event.AppID,
				Type:       req.Event.Type,
				Channel:    req.Event.Channel,
				Summary:    req.Event.Summary,
				ReceivedAt: req.Event.ReceivedAt,
			},
		},
	}, nil
}

// targetedIndexTx indexes one already-appended targeted Event, stores its
// audience and exact delivery facts, and selects at most the one pinned
// receiver dispatch. It never runs ordinary App-wide matching.
func (s *Service) targetedIndexTx(ctx context.Context, seq uint64, event model.Event, req model.TargetedPublishRequest, route *resolvedReceiver, audience []string) (*targetedIndex, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to begin targeted index tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	summaryBytes, _ := json.Marshal(event.Summary)
	sourceBytes, _ := json.Marshal(event.Source)
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO events (js_seq, id, app_id, type, channel, dedup_key, merge_key, occurred_at, received_at, summary_json, source_json, audience_mode, audience_key, correlation_id)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id) DO NOTHING
	`, seq, event.ID, event.AppID, event.Type, event.Channel, event.DedupKey, event.MergeKey,
		event.OccurredAt, event.ReceivedAt, string(summaryBytes), string(sourceBytes), event.AudienceMode, event.AudienceKey, event.CorrelationID); err != nil {
		return nil, fmt.Errorf("failed to insert targeted event: %w", err)
	}
	for _, sessionID := range audience {
		if _, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO event_audience (event_id, session_id) VALUES (?, ?)`, event.ID, sessionID); err != nil {
			return nil, fmt.Errorf("failed to store event audience: %w", err)
		}
		// A participant holds the Event as delivered, so it appears in its own
		// received listing exactly once.
		if _, err := tx.ExecContext(ctx, `
			INSERT OR IGNORE INTO event_states (subscriber_id, event_id, seen, notification_cleared, notification_replaced, notify)
			VALUES (?, ?, 0, 0, 0, 0)
		`, sessionID, event.ID); err != nil {
			return nil, fmt.Errorf("failed to record targeted read state: %w", err)
		}
	}
	if err := advanceCheckpoint(ctx, tx, seq); err != nil {
		return nil, fmt.Errorf("failed to advance checkpoint: %w", err)
	}

	var index targetedIndex
	switch req.Kind {
	case model.TargetedKindTaskAssigned:
		if route == nil {
			break
		}
		if route.Mode == model.SubscriptionModeInSession {
			// A session target receives the assignment itself, exactly like an
			// in-session subscription would, and no Runtime is asked to launch.
			if route.Notify {
				notif, err := insertNotificationTx(ctx, tx, route.TargetSessionID, event.ID, event.AppID, string(summaryBytes), event.ReceivedAt, event.MergeKey)
				if err != nil {
					return nil, err
				}
				index.notification = &targetedNotification{SubscriberID: route.TargetSessionID, Notification: notif}
			}
			if err := s.consumeTargetedOnceTx(ctx, tx, route, event.ID); err != nil {
				return nil, err
			}
			break
		}
		runtimeTask, err := s.buildTargetedRuntimeTaskTx(ctx, tx, req, route)
		if err != nil {
			return nil, err
		}
		index.runtimeTask = runtimeTask
		// A once rule is consumed by the event it selected, in the same
		// transaction that records the launch it authorized.
		if err := s.consumeTargetedOnceTx(ctx, tx, route, event.ID); err != nil {
			return nil, err
		}

	case model.TargetedKindTaskLifecycle:
		notif, err := s.insertReceiptNotificationTx(ctx, tx, req.ReceiptSubscriptionID, event, summaryBytes)
		if err != nil {
			return nil, err
		}
		index.notification = notif

	case model.TargetedKindTaskMessage:
		// A live message is delivered as its full frame, not a summary wake, so the
		// recipient gets no notification row for it.
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("failed to commit targeted index: %w", err)
	}
	return &index, nil
}

// consumeTargetedOnceTx ends a once receiver rule in the transaction that
// admitted the event it selected. A rule that is not once stays active.
func (s *Service) consumeTargetedOnceTx(ctx context.Context, tx *sql.Tx, route *resolvedReceiver, eventID string) error {
	if route == nil || !route.Once {
		return nil
	}
	if _, err := consumeSubscriptionTx(ctx, tx, route.SubscriptionID, eventID, time.Now().UTC()); err != nil {
		return err
	}
	return nil
}

func (s *Service) insertReceiptNotificationTx(ctx context.Context, tx *sql.Tx, receiptID string, event model.Event, summaryJSON []byte) (*targetedNotification, error) {
	var owner string
	if err := tx.QueryRowContext(ctx, `SELECT owner_id FROM subscriptions WHERE id = ?`, receiptID).Scan(&owner); err != nil {
		return nil, fmt.Errorf("failed to resolve receipt owner: %w", err)
	}
	notif, err := insertNotificationTx(ctx, tx, owner, event.ID, event.AppID, string(summaryJSON), event.ReceivedAt, event.MergeKey)
	if err != nil {
		return nil, err
	}
	return &targetedNotification{SubscriberID: owner, Notification: notif}, nil
}

func (s *Service) insertRecipientNotificationTx(ctx context.Context, tx *sql.Tx, sessionID string, event model.Event, summaryJSON []byte) (*targetedNotification, error) {
	notif, err := insertNotificationTx(ctx, tx, sessionID, event.ID, event.AppID, string(summaryJSON), event.ReceivedAt, event.MergeKey)
	if err != nil {
		return nil, err
	}
	return &targetedNotification{SubscriberID: sessionID, Notification: notif}, nil
}

// IssueTaskParticipantGrant binds one Task's exact parent receipt Session and
// accepted child Session. Repeating the same binding returns the same grant;
// a different binding for the same Task is refused.
func (s *Service) IssueTaskParticipantGrant(ctx context.Context, req model.TaskParticipantGrantRequest) (string, error) {
	taskID := strings.TrimSpace(req.TaskID)
	parent := strings.TrimSpace(req.ParentSessionID)
	child := strings.TrimSpace(req.ChildSessionID)
	if taskID == "" || parent == "" || child == "" || parent == child {
		return "", fmt.Errorf("%w: a grant needs one task and two distinct sessions", ErrInvalid)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return "", ErrClosed
	}
	var existing participantGrant
	err := s.db.QueryRowContext(ctx, `
		SELECT id, task_id, parent_session_id, child_session_id FROM task_participant_grants WHERE task_id = ?
	`, taskID).Scan(&existing.ID, &existing.TaskID, &existing.ParentSessionID, &existing.ChildSessionID)
	if err == nil {
		if existing.ParentSessionID == parent && existing.ChildSessionID == child {
			return existing.ID, nil
		}
		return "", fmt.Errorf("%w: task %s already has a different participant binding", ErrInvalid, taskID)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return "", fmt.Errorf("failed to read participant grant: %w", err)
	}
	id := generateID("grant")
	now := time.Now().UTC()
	if _, err := s.db.ExecContext(ctx, `
		INSERT INTO task_participant_grants (id, task_id, parent_session_id, child_session_id, state, created_at)
		VALUES (?, ?, ?, ?, 'active', ?)
	`, id, taskID, parent, child, now); err != nil {
		return "", fmt.Errorf("failed to issue participant grant: %w", err)
	}
	return id, nil
}

// CloseTaskParticipantGrant closes one grant. It is idempotent: a closed or
// unknown grant converges on "not active".
func (s *Service) CloseTaskParticipantGrant(ctx context.Context, grantID string) error {
	if strings.TrimSpace(grantID) == "" {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	if _, err := s.db.ExecContext(ctx, `
		UPDATE task_participant_grants SET state = 'closed', closed_at = ? WHERE id = ? AND state = 'active'
	`, time.Now().UTC(), grantID); err != nil {
		return fmt.Errorf("failed to close participant grant: %w", err)
	}
	return nil
}

// SendTaskMessage admits one explicit-audience Task message and attempts its
// one live frame. The caller, recipient and grant binding are revalidated here;
// the Task App's tool arguments never supply them.
func (s *Service) SendTaskMessage(ctx context.Context, req model.TaskMessageRequest) (model.TargetedPublishResult, error) {
	caller := strings.TrimSpace(req.CallerSessionID)
	recipient := strings.TrimSpace(req.RecipientSessionID)
	if caller == "" || recipient == "" || caller == recipient {
		return model.TargetedPublishResult{}, fmt.Errorf("%w: a task message needs two distinct participants", ErrInvalid)
	}
	from := model.SessionAddress(caller)
	data, err := json.Marshal(map[string]any{
		"format":   model.TaskMessageFormat,
		"task_id":  req.TaskID,
		"from":     from,
		"reply_to": "agent://@amg/" + req.TaskID,
		"content":  req.Content,
		"data":     req.Data,
	})
	if err != nil {
		return model.TargetedPublishResult{}, fmt.Errorf("failed to encode task message: %w", err)
	}
	event := model.Event{
		ID:            req.EventID,
		AppID:         "task",
		Type:          "task.message",
		ReplyTo:       "agent://@amg/" + req.TaskID,
		OccurredAt:    time.Now().UTC(),
		Summary:       model.Summary{Title: "Task message", Body: req.Content},
		Data:          data,
		Source:        model.Source{Platform: "app"},
		CorrelationID: req.TaskID,
		AudienceMode:  model.AudienceModeExplicitSessions,
	}
	publish := model.TargetedPublishRequest{
		OperationID:        req.GrantID + ":" + req.EventID,
		Kind:               model.TargetedKindTaskMessage,
		TaskID:             req.TaskID,
		Event:              event,
		GrantID:            req.GrantID,
		CallerSessionID:    caller,
		RecipientSessionID: recipient,
	}
	publish.Audience = []string{req.ParentSessionID, req.ChildSessionID}
	publish.Message = &model.TaskMessageFrame{
		Format:  model.TaskMessageFormat,
		EventID: req.EventID,
		TaskID:  req.TaskID,
		From:    from,
		ReplyTo: "agent://@amg/" + req.TaskID,
		Content: req.Content,
		Data:    req.Data,
	}
	return s.PublishToReceivers(ctx, publish)
}

// SendTaskControl attempts exactly one ephemeral cooperative-cancellation frame
// to the accepted child's live endpoint. It is never stored or replayed.
func (s *Service) SendTaskControl(ctx context.Context, frame model.TaskControlFrame) error {
	fresh, err := s.endpointLeaseFresh(ctx, frame.SessionID)
	if err != nil {
		return err
	}
	if !fresh {
		return fmt.Errorf("%w: child endpoint is offline or its lease expired", ErrInvalid)
	}
	payload := model.EndpointFrame{
		Kind: model.EndpointFrameControl,
		Control: &model.TaskControlPayload{
			Format: "amg.task.control.v1",
			TaskID: frame.TaskID,
			Kind:   frame.Kind,
		},
	}
	// A control frame is not reserved, so it never consumes the capacity a
	// concurrent message admission already promised to its own live frame.
	if !s.pushEndpoint(frame.SessionID, payload) {
		return fmt.Errorf("%w: child endpoint is detached or has no capacity for the control frame", ErrInvalid)
	}
	return nil
}
