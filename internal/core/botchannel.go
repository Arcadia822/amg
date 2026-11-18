package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

// botChannelEntries returns every capability declared by an enabled App with the
// given name. Order follows the catalog, so a caller sees one stable list.
func (s *Service) botChannelEntriesLocked() []struct {
	App        model.App
	Capability model.AppCapability
} {
	if s.catalog == nil {
		return nil
	}
	var out []struct {
		App        model.App
		Capability model.AppCapability
	}
	for _, app := range s.catalog.Apps() {
		if !app.Enabled {
			continue
		}
		for _, capability := range app.Capabilities {
			if capability.Name != model.BotChannelCapability {
				continue
			}
			out = append(out, struct {
				App        model.App
				Capability model.AppCapability
			}{App: app, Capability: capability})
			break
		}
	}
	return out
}

// BotChannels reports each App's bot-channel provider declaration with every
// concrete resource's binding and verification facts. The three levels are
// deliberately separate: Supported comes from the manifest, Bound from the
// explicit-owner record, Verified only from a recorded two-way exchange. Reading
// this answer binds nothing, creates no subscription and selects no runtime.
func (s *Service) BotChannels(ctx context.Context) ([]model.BotChannel, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}
	apps, err := s.catalogAppsLocked(ctx)
	if err != nil {
		return nil, err
	}
	entries := s.botChannelEntriesLocked()
	result := make([]model.BotChannel, 0, len(entries))
	for _, entry := range entries {
		channel := model.BotChannel{
			AppID:             entry.App.ID,
			AppName:           entry.App.Name,
			Supported:         true,
			InboundEventTypes: append([]string(nil), entry.Capability.InboundEventTypes...),
			ConversationField: entry.Capability.ConversationField,
			Resources:         []model.BotChannelResource{},
		}
		var resources []model.AppResource
		for _, app := range apps {
			if app.ID == entry.App.ID {
				resources = app.Resources
				break
			}
		}
		for _, resource := range resources {
			if resource.BindingMode != explicitOwnerBinding {
				continue
			}
			row := model.BotChannelResource{
				ResourceID: resource.ID,
				Name:       resource.Name,
				OwnerID:    resource.OwnerID,
				Bound:      resource.OwnerID != "",
			}
			verification, verifyErr := s.botChannelVerificationLocked(ctx, entry.App.ID, resource.ID)
			if verifyErr != nil {
				return nil, verifyErr
			}
			// Evidence of another owner's exchange is not this resource's current
			// fact: a rebound resource must be exercised again before it counts.
			if verification != nil && row.Bound && verification.OwnerID == resource.OwnerID {
				row.Verified = true
				row.Verification = verification
			}
			channel.Resources = append(channel.Resources, row)
		}
		result = append(result, channel)
	}
	return result, nil
}

func (s *Service) botChannelVerificationLocked(ctx context.Context, appID, resourceID string) (*model.BotChannelVerification, error) {
	var verification model.BotChannelVerification
	err := s.db.QueryRowContext(ctx, `
		SELECT owner_id, session_id, inbound_event_id, conversation_id, message_id, verified_at
		FROM bot_channel_replies
		WHERE app_id = ? AND resource_id = ?
	`, appID, resourceID).Scan(
		&verification.OwnerID, &verification.SessionID, &verification.InboundEventID,
		&verification.ConversationID, &verification.MessageID, &verification.VerifiedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read bot channel verification: %w", err)
	}
	verification.AppID = appID
	verification.ResourceID = resourceID
	return &verification, nil
}

// RecordBotChannelReply records the one fact Core cannot derive on its own: the
// platform accepted a message that answered a delivered inbound event in the
// conversation that event came from. Everything else is checked, not trusted:
// the caller must be the bound owner's live session, the event must be a
// declared inbound type of this App and resource, it must have actually been
// delivered to that session, and the receipt's conversation must equal the
// event's declared conversation field. A one-way notification, a temporary
// thread or a manual retained read cannot satisfy these checks.
func (s *Service) RecordBotChannelReply(ctx context.Context, receipt model.BotChannelReply) (model.BotChannelVerification, error) {
	receipt.ResourceID = strings.TrimSpace(receipt.ResourceID)
	receipt.InboundEventID = strings.TrimSpace(receipt.InboundEventID)
	receipt.ConversationID = strings.TrimSpace(receipt.ConversationID)
	receipt.MessageID = strings.TrimSpace(receipt.MessageID)
	if receipt.ResourceID == "" || receipt.InboundEventID == "" || receipt.ConversationID == "" || receipt.MessageID == "" {
		return model.BotChannelVerification{}, fmt.Errorf("%w: resource_id, inbound_event_id, conversation_id and message_id are required", ErrInvalid)
	}

	access := model.AccessContextFrom(ctx)
	sessionID := strings.TrimSpace(access.SessionID)
	if sessionID == "" {
		return model.BotChannelVerification{}, fmt.Errorf("%w: a bot channel reply requires the calling session", ErrInvalid)
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return model.BotChannelVerification{}, ErrClosed
	}
	session, err := s.subscriberLocked(ctx, sessionID)
	if err != nil {
		s.mu.Unlock()
		return model.BotChannelVerification{}, err
	}
	if session.Kind != "session" {
		s.mu.Unlock()
		return model.BotChannelVerification{}, fmt.Errorf("%w: %s is a %s, not a session", ErrInvalid, sessionID, session.Kind)
	}
	if session.Status == "ended" {
		s.mu.Unlock()
		return model.BotChannelVerification{}, fmt.Errorf("%w: session %s has ended", ErrAlreadyEnded, sessionID)
	}

	app, capability, err := s.botChannelForResourceLocked(receipt.ResourceID)
	if err != nil {
		s.mu.Unlock()
		return model.BotChannelVerification{}, err
	}
	if err := s.reconcileResourcesLocked(ctx, app.ID); err != nil {
		s.mu.Unlock()
		return model.BotChannelVerification{}, err
	}
	resource, err := s.resourceLocked(ctx, app.ID, receipt.ResourceID)
	if err != nil {
		s.mu.Unlock()
		return model.BotChannelVerification{}, err
	}
	ownerID := strings.TrimSpace(resource.OwnerID)
	if ownerID == "" {
		s.mu.Unlock()
		return model.BotChannelVerification{}, fmt.Errorf("%w: resource %q is not bound to an owner; binding is a separate authorized action", ErrForbidden, receipt.ResourceID)
	}
	if strings.TrimSpace(session.OwnerID) != ownerID {
		s.mu.Unlock()
		return model.BotChannelVerification{}, fmt.Errorf("%w: only the bound owner may verify resource %q", ErrForbidden, receipt.ResourceID)
	}

	event, err := s.botChannelEventLocked(ctx, receipt.InboundEventID)
	if err != nil {
		s.mu.Unlock()
		return model.BotChannelVerification{}, err
	}
	if event.AppID != app.ID || event.ResourceID != receipt.ResourceID {
		s.mu.Unlock()
		return model.BotChannelVerification{}, fmt.Errorf("%w: event %s does not belong to resource %q", ErrForbidden, event.ID, receipt.ResourceID)
	}
	if !containsString(capability.InboundEventTypes, event.Type) {
		s.mu.Unlock()
		return model.BotChannelVerification{}, fmt.Errorf("%w: event type %q is not a declared inbound type of %q", ErrInvalid, event.Type, app.ID)
	}
	delivered, err := s.eventDeliveredLocked(ctx, sessionID, event.ID)
	if err != nil {
		s.mu.Unlock()
		return model.BotChannelVerification{}, err
	}
	if !delivered {
		s.mu.Unlock()
		return model.BotChannelVerification{}, fmt.Errorf("%w: event %s was never delivered to session %s; a manual read is not delivery", ErrForbidden, event.ID, sessionID)
	}
	conversation, err := conversationValue(event.Data, capability.ConversationField)
	if err != nil {
		s.mu.Unlock()
		return model.BotChannelVerification{}, err
	}
	if conversation == "" || conversation != receipt.ConversationID {
		s.mu.Unlock()
		return model.BotChannelVerification{}, fmt.Errorf("%w: reply conversation %q is not the conversation of event %s", ErrForbidden, receipt.ConversationID, event.ID)
	}

	verification := model.BotChannelVerification{
		AppID:          app.ID,
		ResourceID:     receipt.ResourceID,
		OwnerID:        ownerID,
		SessionID:      sessionID,
		InboundEventID: event.ID,
		ConversationID: receipt.ConversationID,
		MessageID:      receipt.MessageID,
		VerifiedAt:     time.Now().UTC(),
	}
	_, err = s.db.ExecContext(ctx, `
		INSERT INTO bot_channel_replies(app_id, resource_id, owner_id, session_id, inbound_event_id, conversation_id, message_id, verified_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(app_id, resource_id) DO UPDATE SET
			owner_id = excluded.owner_id,
			session_id = excluded.session_id,
			inbound_event_id = excluded.inbound_event_id,
			conversation_id = excluded.conversation_id,
			message_id = excluded.message_id,
			verified_at = excluded.verified_at
	`, verification.AppID, verification.ResourceID, verification.OwnerID, verification.SessionID,
		verification.InboundEventID, verification.ConversationID, verification.MessageID, verification.VerifiedAt)
	s.mu.Unlock()
	if err != nil {
		return model.BotChannelVerification{}, fmt.Errorf("record bot channel reply: %w", err)
	}
	return verification, nil
}

// botChannelForResourceLocked finds the App that declares both the capability
// and the concrete resource. The lookup is by resource id because a receipt is
// always about one concrete channel.
func (s *Service) botChannelForResourceLocked(resourceID string) (model.App, model.AppCapability, error) {
	if s.catalog == nil {
		return model.App{}, model.AppCapability{}, fmt.Errorf("%w: no app catalog is bound", ErrInvalid)
	}
	for _, app := range s.catalog.Apps() {
		if !app.Enabled {
			continue
		}
		declared := false
		for _, capability := range app.Capabilities {
			if capability.Name == model.BotChannelCapability {
				declared = true
				break
			}
		}
		if !declared {
			continue
		}
		for _, resource := range app.Resources {
			if resource.ID == resourceID && resource.BindingMode == explicitOwnerBinding {
				for _, capability := range app.Capabilities {
					if capability.Name == model.BotChannelCapability {
						return app, capability, nil
					}
				}
			}
		}
	}
	return model.App{}, model.AppCapability{}, fmt.Errorf("%w: no bot_channel resource %q is declared by an enabled app", ErrNotFound, resourceID)
}

// botChannelEventLocked reads the event identity Core needs plus its payload
// from the event log. Payload bytes live in JetStream, so the row alone is not
// enough; the retention window still applies.
func (s *Service) botChannelEventLocked(ctx context.Context, eventID string) (model.Event, error) {
	var event model.Event
	var jsSeq uint64
	err := s.db.QueryRowContext(ctx, `
		SELECT js_seq, id, app_id, type, COALESCE(channel, ''), COALESCE(resource_id, ''), received_at
		FROM events WHERE id = ? AND received_at >= ?
	`, eventID, s.retentionCutoff()).Scan(&jsSeq, &event.ID, &event.AppID, &event.Type, &event.Channel, &event.ResourceID, &event.ReceivedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return model.Event{}, ErrNotFound
	}
	if err != nil {
		return model.Event{}, fmt.Errorf("read inbound event: %w", err)
	}
	rawMsg, err := s.js.GetMsg("AMG_EVENTS", jsSeq)
	if err != nil {
		return model.Event{}, fmt.Errorf("read inbound event payload: %w", err)
	}
	var full model.Event
	if err := json.Unmarshal(rawMsg.Data, &full); err != nil {
		return model.Event{}, fmt.Errorf("decode inbound event payload: %w", err)
	}
	event.Data = full.Data
	return event, nil
}

// eventDeliveredLocked reports whether the event was actually delivered to the
// session. notify=1 is written only by the delivery path; a manual Detail read
// inserts its own state with notify=0, so a retained manual read cannot pass.
func (s *Service) eventDeliveredLocked(ctx context.Context, sessionID, eventID string) (bool, error) {
	var notify int
	err := s.db.QueryRowContext(ctx, `
		SELECT notify FROM event_states WHERE subscriber_id = ? AND event_id = ?
	`, sessionID, eventID).Scan(&notify)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read event delivery: %w", err)
	}
	return notify == 1, nil
}

// conversationValue reads the provider-declared conversation path out of the
// event payload. The declaration is a dotted path under "data" (for example
// "data.chat_id"); Core never interprets provider payloads otherwise.
func conversationValue(data json.RawMessage, field string) (string, error) {
	path := strings.TrimSpace(field)
	path = strings.TrimPrefix(path, "data.")
	if path == "" {
		return "", nil
	}
	if len(data) == 0 {
		return "", nil
	}
	var payload map[string]any
	if err := json.Unmarshal(data, &payload); err != nil {
		return "", fmt.Errorf("%w: event payload is not an object", ErrInvalid)
	}
	var current any = payload
	for _, part := range strings.Split(path, ".") {
		object, ok := current.(map[string]any)
		if !ok {
			return "", nil
		}
		current, ok = object[part]
		if !ok {
			return "", nil
		}
	}
	value, _ := current.(string)
	return strings.TrimSpace(value), nil
}
