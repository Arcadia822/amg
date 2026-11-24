package core

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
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
// concrete resource's binding and verification facts. The levels are
// deliberately separate: Supported and Modes come from the manifest, Bound from
// the explicit-owner record, Verified only from a recorded two-way exchange and
// only when the declaration contains core, the one shape with a reply contract
// Core can prove. Reading this answer binds nothing, creates no subscription
// and selects no runtime.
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
			Modes:             append([]string(nil), entry.Capability.Modes...),
			InboundEventTypes: append([]string(nil), entry.Capability.InboundEventTypes...),
			ConversationField: entry.Capability.ConversationField,
			DirectField:       entry.Capability.DirectField,
			DirectValues:      append([]string(nil), entry.Capability.DirectValues...),
			Resources:         []model.BotChannelResource{},
		}
		verifiable := botChannelHasMode(entry.Capability, model.BotChannelModeCore)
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
			// A declaration without core has no reply contract, so an old row
			// cannot keep a resource looking verified after the modes changed.
			if verifiable && verification != nil && row.Bound && verification.OwnerID == resource.OwnerID {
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

// botChannelTarget is everything Core can prove about one inbound event and the
// calling session before any outbound effect: the App that declares the
// capability, the concrete resource bound to the caller's owner, the event and
// the direct conversation it came from.
type botChannelTarget struct {
	app          model.App
	capability   model.AppCapability
	resource     model.AppResource
	event        model.Event
	conversation string
}

// botChannelCapabilityOf returns the App's bot_channel declaration.
func botChannelCapabilityOf(app model.App) (model.AppCapability, bool) {
	for _, capability := range app.Capabilities {
		if capability.Name == model.BotChannelCapability {
			return capability, true
		}
	}
	return model.AppCapability{}, false
}

// botChannelHasMode reports whether one declaration implements a conversation
// shape. CompileApp normalizes the list, so a compiled App never carries an
// empty one; an uncompiled declaration simply has no mode to match.
func botChannelHasMode(capability model.AppCapability, mode string) bool {
	return slices.Contains(capability.Modes, mode)
}

// botChannelReplyKey is the platform idempotency key of one answer. It is
// derived from the App, the concrete resource and the inbound event only: two
// sessions answering the same event - or a replacement session that words the
// answer differently - produce the same key, so the platform refuses the
// duplicate instead of trusting comparable text.
func botChannelReplyKey(appID, resourceID, eventID string) string {
	sum := sha256.Sum256([]byte(appID + "\x00" + resourceID + "\x00" + eventID))
	return "channel-reply-" + hex.EncodeToString(sum[:])[:32]
}

// resolveBotChannelTargetLocked validates one reply against the authenticated
// App and resource. The App identity and resource are the scope's, never the
// receipt's: another App cannot record evidence for a channel it does not
// implement, and a receipt for a different resource is refused before any
// effect. The caller must hold s.mu.
func (s *Service) resolveBotChannelTargetLocked(ctx context.Context, appID, resourceID, eventID, sessionID string) (botChannelTarget, error) {
	var target botChannelTarget
	app, ok := s.catalogAppLocked(appID)
	if !ok || !app.Enabled {
		return target, fmt.Errorf("%w: app %q is not an enabled App", ErrForbidden, appID)
	}
	capability, ok := botChannelCapabilityOf(app)
	if !ok {
		return target, fmt.Errorf("%w: app %q does not declare %q", ErrForbidden, appID, model.BotChannelCapability)
	}
	// Only core has a reply contract Core can prove: the event must be a direct
	// conversation, the caller must be its bound owner, and the answer is
	// claimed and verified here. Thread, group and group-thread answers are the
	// App's own composition and never pass through this path.
	if !botChannelHasMode(capability, model.BotChannelModeCore) {
		return target, fmt.Errorf("%w: app %q declares %q without the %q mode, so it has no reply contract Core can authorize", ErrForbidden, appID, model.BotChannelCapability, model.BotChannelModeCore)
	}
	session, err := s.subscriberLocked(ctx, sessionID)
	if err != nil {
		return target, err
	}
	if session.Kind != "session" {
		return target, fmt.Errorf("%w: %s is a %s, not a session", ErrInvalid, sessionID, session.Kind)
	}
	if session.Status == "ended" {
		return target, fmt.Errorf("%w: session %s has ended", ErrAlreadyEnded, sessionID)
	}
	if err := s.reconcileResourcesLocked(ctx, appID); err != nil {
		return target, err
	}
	resource, err := s.resourceLocked(ctx, appID, resourceID)
	if err != nil {
		return target, err
	}
	ownerID := strings.TrimSpace(resource.OwnerID)
	if ownerID == "" {
		return target, fmt.Errorf("%w: resource %q is not bound to an owner; binding is a separate authorized action", ErrForbidden, resourceID)
	}
	if strings.TrimSpace(session.OwnerID) != ownerID {
		return target, fmt.Errorf("%w: only the bound owner may answer resource %q", ErrForbidden, resourceID)
	}
	event, err := s.botChannelEventLocked(ctx, eventID)
	if err != nil {
		return target, err
	}
	if event.AppID != appID || event.ResourceID != resourceID {
		return target, fmt.Errorf("%w: event %s does not belong to resource %q", ErrForbidden, event.ID, resourceID)
	}
	if !containsString(capability.InboundEventTypes, event.Type) {
		return target, fmt.Errorf("%w: event type %q is not a declared inbound type of %q", ErrInvalid, event.Type, appID)
	}
	// Only a positive wake receipt counts: a stored notification or a manual
	// retained read is not evidence that this session was reached.
	delivered, err := s.eventDeliveredLocked(ctx, sessionID, event.ID)
	if err != nil {
		return target, err
	}
	if !delivered {
		return target, fmt.Errorf("%w: event %s was never delivered to session %s; a manual read is not delivery", ErrForbidden, event.ID, sessionID)
	}
	conversation, err := conversationValue(event.Data, capability.ConversationField)
	if err != nil {
		return target, err
	}
	if conversation == "" {
		return target, fmt.Errorf("%w: event %s carries no conversation at %q", ErrInvalid, event.ID, capability.ConversationField)
	}
	direct, err := botChannelDirectConversation(event.Data, capability)
	if err != nil {
		return target, err
	}
	if !direct {
		return target, fmt.Errorf("%w: event %s is not a direct conversation, so a bot channel cannot answer it", ErrForbidden, event.ID)
	}
	target.app = app
	target.capability = capability
	target.resource = resource
	target.event = event
	target.conversation = conversation
	return target, nil
}

// botChannelDirectConversation reports whether the inbound event declares the
// capability's direct-conversation value. A group or unknown conversation can
// never be the one-to-one channel a bot channel is verified on.
func botChannelDirectConversation(data json.RawMessage, capability model.AppCapability) (bool, error) {
	field := strings.TrimSpace(capability.DirectField)
	if field == "" || len(capability.DirectValues) == 0 {
		return false, fmt.Errorf("%w: %q does not declare direct_field and direct_values, so a direct conversation cannot be proven", ErrInvalid, model.BotChannelCapability)
	}
	value, err := conversationValue(data, field)
	if err != nil {
		return false, err
	}
	if value == "" {
		return false, nil
	}
	for _, allowed := range capability.DirectValues {
		if strings.TrimSpace(allowed) == value {
			return true, nil
		}
	}
	return false, nil
}

// botChannelAttemptLease bounds one provider send as far as Core can observe it.
// A claim whose attempt is older than this never recorded a receipt, so its
// outcome is ambiguous instead of still in flight.
const botChannelAttemptLease = 2 * time.Minute

// botChannelClaim is the persisted state of one outbound answer.
type botChannelClaim struct {
	sessionID      string
	conversationID string
	idempotencyKey string
	content        string
	requestDigest  string
	sendState      string
	messageID      string
	attemptAt      sql.NullTime
	attemptCount   int
	abandonReason  string
}

// botChannelRequestDigest identifies the exact outbound request a claim owns:
// the conversation and the text, never the session that would send it. An
// in-flight, ambiguous or completed claim only ever changes hands, not text; an
// unsent claim may adopt new text because nothing was created to duplicate.
func botChannelRequestDigest(conversationID, content string) string {
	sum := sha256.Sum256([]byte(conversationID + "\x00" + content))
	return hex.EncodeToString(sum[:])[:32]
}

// readBotChannelClaimLocked reads one claim. The caller must hold s.mu.
func (s *Service) readBotChannelClaimLocked(ctx context.Context, appID, resourceID, eventID string) (botChannelClaim, bool, error) {
	var claim botChannelClaim
	err := s.db.QueryRowContext(ctx, `
		SELECT session_id, conversation_id, idempotency_key, content, request_digest,
		       send_state, message_id, attempt_at, attempt_count, abandon_reason
		FROM bot_channel_reply_claims
		WHERE app_id = ? AND resource_id = ? AND inbound_event_id = ?
	`, appID, resourceID, eventID).Scan(
		&claim.sessionID, &claim.conversationID, &claim.idempotencyKey, &claim.content,
		&claim.requestDigest, &claim.sendState, &claim.messageID, &claim.attemptAt,
		&claim.attemptCount, &claim.abandonReason,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return botChannelClaim{}, false, nil
	}
	if err != nil {
		return botChannelClaim{}, false, fmt.Errorf("read bot channel claim: %w", err)
	}
	return claim, true, nil
}

// PrepareBotChannelReply is the pre-flight a provider must pass before it sends
// anything. It validates and claims the inbound event exclusively for this
// session, persists the exact outbound request, and returns the conversation,
// key and text the one send must use. A refused call leaves zero platform
// effects.
//
// The claim is a small state machine, because an unfinished send is not a free
// claim: in_flight means "an attempt is running now" and fences every other
// session, unsent means "the provider proved nothing was created" and may be
// claimed again with newly worded text under the same key, ambiguous means "an
// attempt ended without a receipt" and resends the persisted request verbatim
// only inside the provider's own deduplication window, and completed replays the
// accepted message. Takeover of another session's claim requires that session to
// be unreachable by AMG, not merely still present.
func (s *Service) PrepareBotChannelReply(ctx context.Context, appID, resourceID string, req model.BotChannelReplyRequest) (model.BotChannelReplyPlan, error) {
	appID = strings.TrimSpace(appID)
	resourceID = strings.TrimSpace(resourceID)
	eventID := strings.TrimSpace(req.InboundEventID)
	if appID == "" || resourceID == "" {
		return model.BotChannelReplyPlan{}, fmt.Errorf("%w: a bot channel reply requires the tool's App and concrete resource", ErrForbidden)
	}
	if eventID == "" {
		return model.BotChannelReplyPlan{}, fmt.Errorf("%w: inbound_event_id is required", ErrInvalid)
	}
	sessionID := strings.TrimSpace(model.AccessContextFrom(ctx).SessionID)
	if sessionID == "" {
		return model.BotChannelReplyPlan{}, fmt.Errorf("%w: a bot channel reply requires the calling session", ErrInvalid)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return model.BotChannelReplyPlan{}, ErrClosed
	}
	target, err := s.resolveBotChannelTargetLocked(ctx, appID, resourceID, eventID, sessionID)
	if err != nil {
		return model.BotChannelReplyPlan{}, err
	}
	key := botChannelReplyKey(appID, resourceID, eventID)
	now := s.now()
	inboundMessageID, _ := conversationValue(target.event.Data, "data.message_id")
	plan := model.BotChannelReplyPlan{
		AppID:            appID,
		ResourceID:       resourceID,
		InboundEventID:   eventID,
		InboundMessageID: inboundMessageID,
		ConversationID:   target.conversation,
		IdempotencyKey:   key,
	}
	content := req.Content
	digest := botChannelRequestDigest(target.conversation, content)

	claim, found, err := s.readBotChannelClaimLocked(ctx, appID, resourceID, eventID)
	if err != nil {
		return model.BotChannelReplyPlan{}, err
	}
	if !found {
		if _, err := s.db.ExecContext(ctx, `
			INSERT INTO bot_channel_reply_claims(
				app_id, resource_id, inbound_event_id, owner_id, session_id, conversation_id,
				idempotency_key, content, request_digest, send_state, attempt_at, attempt_count, message_id, claimed_at
			)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, '', ?)
		`, appID, resourceID, eventID, strings.TrimSpace(target.resource.OwnerID), sessionID,
			target.conversation, key, content, digest, model.BotChannelReplyStateInFlight, now, now); err != nil {
			return model.BotChannelReplyPlan{}, fmt.Errorf("claim bot channel reply: %w", err)
		}
		plan.Content = content
		plan.State = model.BotChannelReplyStateInFlight
		return plan, nil
	}
	if claim.conversationID != target.conversation {
		return model.BotChannelReplyPlan{}, fmt.Errorf("%w: event %s was claimed in conversation %q, not the event's %q", ErrForbidden, eventID, claim.conversationID, target.conversation)
	}
	// The persisted request is the answer for every claim the platform may
	// already hold: an in-flight, ambiguous or completed retry resends it
	// verbatim. An abandoned claim is the one exception, because the provider
	// proved nothing was created: the next attempt may word the answer anew and
	// adopts that text under the same key. A claim written before the request was
	// persisted adopts one once.
	switch {
	case claim.requestDigest == "":
		if _, err := s.db.ExecContext(ctx, `
			UPDATE bot_channel_reply_claims SET content = ?, request_digest = ?
			WHERE app_id = ? AND resource_id = ? AND inbound_event_id = ?
		`, content, digest, appID, resourceID, eventID); err != nil {
			return model.BotChannelReplyPlan{}, fmt.Errorf("persist bot channel request: %w", err)
		}
		claim.content, claim.requestDigest = content, digest
	case claim.messageID == "" && claim.sendState == model.BotChannelReplyStateUnsent && content != "" && digest != claim.requestDigest:
		// Nothing was ever created for this claim, so new wording cannot
		// duplicate a message; the key and the claim stay the same.
		if _, err := s.db.ExecContext(ctx, `
			UPDATE bot_channel_reply_claims SET content = ?, request_digest = ?
			WHERE app_id = ? AND resource_id = ? AND inbound_event_id = ?
		`, content, digest, appID, resourceID, eventID); err != nil {
			return model.BotChannelReplyPlan{}, fmt.Errorf("rewrite bot channel request: %w", err)
		}
		claim.content, claim.requestDigest = content, digest
	case content != "" && digest != claim.requestDigest:
		return model.BotChannelReplyPlan{}, fmt.Errorf("%w: event %s already has a claimed answer; only an unsent claim may be reworded, every other retry must resend that request", ErrForbidden, eventID)
	}
	plan.Content = claim.content

	// An accepted message is the end of the story: no second send, whatever the
	// caller would word now.
	if claim.messageID != "" {
		plan.Replay = true
		plan.MessageID = claim.messageID
		plan.State = model.BotChannelReplyStateCompleted
		return plan, nil
	}

	attemptAt := now
	if claim.attemptAt.Valid {
		attemptAt = claim.attemptAt.Time
	}
	for {
		switch claim.sendState {
		case model.BotChannelReplyStateInFlight:
			if now.Sub(attemptAt) < botChannelAttemptLease {
				if claim.sessionID == sessionID {
					return model.BotChannelReplyPlan{}, fmt.Errorf("%w: this session's answer to event %s is still in flight; wait for its receipt instead of sending a second copy", ErrForbidden, eventID)
				}
				return model.BotChannelReplyPlan{}, fmt.Errorf("%w: event %s has an answer in flight from session %s", ErrForbidden, eventID, claim.sessionID)
			}
			// The lease expired without a receipt: the outcome is unknown, never
			// "still sending". Recording that fact is what lets a safe resend or a
			// deliberate refusal follow.
			if _, err := s.db.ExecContext(ctx, `
				UPDATE bot_channel_reply_claims SET send_state = ? WHERE app_id = ? AND resource_id = ? AND inbound_event_id = ?
			`, model.BotChannelReplyStateAmbiguous, appID, resourceID, eventID); err != nil {
				return model.BotChannelReplyPlan{}, fmt.Errorf("mark bot channel claim ambiguous: %w", err)
			}
			claim.sendState = model.BotChannelReplyStateAmbiguous
			continue
		case model.BotChannelReplyStateAmbiguous:
			window := time.Duration(target.capability.IdempotencyWindowSeconds) * time.Second
			if window <= 0 || now.Sub(attemptAt) > window {
				return model.BotChannelReplyPlan{}, fmt.Errorf("%w: the send for event %s ended without a receipt and the provider's deduplication window has passed (%s); do not resend, resolve it with the platform instead", ErrForbidden, eventID, attemptAt.UTC())
			}
			if claim.sessionID != sessionID {
				usable, err := s.botChannelClaimHolderUsableLocked(ctx, claim.sessionID)
				if err != nil {
					return model.BotChannelReplyPlan{}, err
				}
				if usable {
					return model.BotChannelReplyPlan{}, fmt.Errorf("%w: event %s is claimed by reachable session %s", ErrForbidden, eventID, claim.sessionID)
				}
			}
			if err := s.startBotChannelAttempt(ctx, appID, resourceID, eventID, sessionID); err != nil {
				return model.BotChannelReplyPlan{}, err
			}
			plan.State = model.BotChannelReplyStateResendSafe
			return plan, nil
		case model.BotChannelReplyStateUnsent:
			// The provider proved nothing was created: any authorized session may
			// send the claim's request now, with the same key, and an abandoned
			// claim carries whatever wording its last pre-flight adopted.
			if _, err := s.db.ExecContext(ctx, `
				UPDATE bot_channel_reply_claims
				SET session_id = ?, send_state = ?, attempt_at = ?, attempt_count = attempt_count + 1, abandon_reason = ''
				WHERE app_id = ? AND resource_id = ? AND inbound_event_id = ?
			`, sessionID, model.BotChannelReplyStateInFlight, now, appID, resourceID, eventID); err != nil {
				return model.BotChannelReplyPlan{}, fmt.Errorf("claim unsent bot channel reply: %w", err)
			}
			plan.State = model.BotChannelReplyStateInFlight
			return plan, nil
		default:
			// A legacy row without a recorded state: treat it like an expired
			// in-flight attempt so it is reconciled instead of resent blindly.
			claim.sendState = model.BotChannelReplyStateInFlight
			continue
		}
	}
}

// startBotChannelAttempt fences the claim to a new in-flight attempt.
func (s *Service) startBotChannelAttempt(ctx context.Context, appID, resourceID, eventID, sessionID string) error {
	_, err := s.db.ExecContext(ctx, `
		UPDATE bot_channel_reply_claims
		SET session_id = ?, send_state = ?, attempt_at = ?, attempt_count = attempt_count + 1
		WHERE app_id = ? AND resource_id = ? AND inbound_event_id = ?
	`, sessionID, model.BotChannelReplyStateInFlight, s.now(), appID, resourceID, eventID)
	if err != nil {
		return fmt.Errorf("start bot channel attempt: %w", err)
	}
	return nil
}

// botChannelClaimHolderUsableLocked reports whether the session holding a claim
// can still be reached by AMG: it exists, has not ended, and either holds a
// fresh endpoint lease or has a parked long poll. A session that merely has a
// row is not usable - a disconnected holder must not stall recovery. The caller
// must hold s.mu.
func (s *Service) botChannelClaimHolderUsableLocked(ctx context.Context, sessionID string) (bool, error) {
	session, err := s.subscriberLocked(ctx, sessionID)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if session.Kind != "session" || session.Status == "ended" {
		return false, nil
	}
	fresh, err := s.endpointLeaseFresh(ctx, sessionID)
	if err != nil {
		return false, err
	}
	if fresh {
		return true, nil
	}
	s.waitersMu.Lock()
	parked := len(s.waiters[sessionID])
	s.waitersMu.Unlock()
	return parked > 0, nil
}

// RecordBotChannelReply records the one fact Core cannot derive on its own: the
// platform accepted a message that answered a claimed inbound event in the
// conversation that event came from. The App and resource are the scope's, the
// event must have been wake-delivered to this exact session, and a prior claim
// with a different message is a duplicate rather than fresh evidence.
func (s *Service) RecordBotChannelReply(ctx context.Context, appID, resourceID string, receipt model.BotChannelReply) (model.BotChannelVerification, error) {
	appID = strings.TrimSpace(appID)
	scopeResource := strings.TrimSpace(resourceID)
	receipt.ResourceID = strings.TrimSpace(receipt.ResourceID)
	receipt.InboundEventID = strings.TrimSpace(receipt.InboundEventID)
	receipt.ConversationID = strings.TrimSpace(receipt.ConversationID)
	receipt.MessageID = strings.TrimSpace(receipt.MessageID)
	if appID == "" || scopeResource == "" {
		return model.BotChannelVerification{}, fmt.Errorf("%w: a bot channel reply requires the tool's App and concrete resource", ErrForbidden)
	}
	if receipt.ResourceID != "" && receipt.ResourceID != scopeResource {
		return model.BotChannelVerification{}, fmt.Errorf("%w: the receipt names resource %q, not the tool's %q", ErrForbidden, receipt.ResourceID, scopeResource)
	}
	receipt.ResourceID = scopeResource
	if receipt.InboundEventID == "" || receipt.ConversationID == "" || receipt.MessageID == "" {
		return model.BotChannelVerification{}, fmt.Errorf("%w: inbound_event_id, conversation_id and message_id are required", ErrInvalid)
	}
	sessionID := strings.TrimSpace(model.AccessContextFrom(ctx).SessionID)
	if sessionID == "" {
		return model.BotChannelVerification{}, fmt.Errorf("%w: a bot channel reply requires the calling session", ErrInvalid)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return model.BotChannelVerification{}, ErrClosed
	}
	target, err := s.resolveBotChannelTargetLocked(ctx, appID, scopeResource, receipt.InboundEventID, sessionID)
	if err != nil {
		return model.BotChannelVerification{}, err
	}
	if target.conversation != receipt.ConversationID {
		return model.BotChannelVerification{}, fmt.Errorf("%w: reply conversation %q is not the conversation of event %s", ErrForbidden, receipt.ConversationID, target.event.ID)
	}

	claim, found, err := s.readBotChannelClaimLocked(ctx, appID, scopeResource, receipt.InboundEventID)
	if err != nil {
		return model.BotChannelVerification{}, err
	}
	if !found {
		return model.BotChannelVerification{}, fmt.Errorf("%w: event %s was never claimed; a receipt needs the authorized pre-flight before the send", ErrForbidden, receipt.InboundEventID)
	}
	if claim.conversationID != receipt.ConversationID {
		return model.BotChannelVerification{}, fmt.Errorf("%w: the claim's conversation is not the receipt's", ErrForbidden)
	}
	if claim.messageID != "" && claim.messageID != receipt.MessageID {
		return model.BotChannelVerification{}, fmt.Errorf("%w: event %s was already answered by message %s; recording a different one would hide the duplicate", ErrForbidden, receipt.InboundEventID, claim.messageID)
	}
	if claim.sendState == model.BotChannelReplyStateUnsent {
		return model.BotChannelVerification{}, fmt.Errorf("%w: event %s was reported unsent; a receipt for a send that never happened is not evidence", ErrForbidden, receipt.InboundEventID)
	}

	ownerID := strings.TrimSpace(target.resource.OwnerID)
	verification := model.BotChannelVerification{
		AppID:          appID,
		ResourceID:     scopeResource,
		OwnerID:        ownerID,
		SessionID:      sessionID,
		InboundEventID: target.event.ID,
		ConversationID: receipt.ConversationID,
		MessageID:      receipt.MessageID,
		VerifiedAt:     time.Now().UTC(),
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.BotChannelVerification{}, fmt.Errorf("record bot channel reply: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `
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
		verification.InboundEventID, verification.ConversationID, verification.MessageID, verification.VerifiedAt); err != nil {
		return model.BotChannelVerification{}, fmt.Errorf("record bot channel reply: %w", err)
	}
	// The receipt closes the claim: the state becomes completed in the same
	// transaction that records the evidence, so a crash cannot leave an
	// ambiguous claim beside a verified exchange.
	if _, err := tx.ExecContext(ctx, `
		UPDATE bot_channel_reply_claims SET message_id = ?, sent_at = ?, send_state = ?
		WHERE app_id = ? AND resource_id = ? AND inbound_event_id = ?
	`, receipt.MessageID, verification.VerifiedAt, model.BotChannelReplyStateCompleted, appID, scopeResource, receipt.InboundEventID); err != nil {
		return model.BotChannelVerification{}, fmt.Errorf("record bot channel claim: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return model.BotChannelVerification{}, fmt.Errorf("record bot channel reply: %w", err)
	}
	return verification, nil
}

// AbandonBotChannelReply records the one fact only the provider knows: a claimed
// send definitely never reached the platform. The claim is released as unsent
// with the same key, so the next attempt - from this session, a replacement, or
// after a restart - is still the same answer, and because nothing was created it
// may adopt newly worded text at its next pre-flight. It is refused once a
// message was accepted, and it is never the right report for a transport failure
// whose outcome is unknown: that case stays in flight until Core's attempt lease
// turns it ambiguous.
func (s *Service) AbandonBotChannelReply(ctx context.Context, appID, resourceID string, abandonment model.BotChannelAbandonment) error {
	appID = strings.TrimSpace(appID)
	resourceID = strings.TrimSpace(resourceID)
	eventID := strings.TrimSpace(abandonment.InboundEventID)
	if appID == "" || resourceID == "" {
		return fmt.Errorf("%w: a bot channel abandonment requires the tool's App and concrete resource", ErrForbidden)
	}
	if eventID == "" {
		return fmt.Errorf("%w: inbound_event_id is required", ErrInvalid)
	}
	sessionID := strings.TrimSpace(model.AccessContextFrom(ctx).SessionID)
	if sessionID == "" {
		return fmt.Errorf("%w: a bot channel abandonment requires the calling session", ErrInvalid)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	if _, err := s.resolveBotChannelTargetLocked(ctx, appID, resourceID, eventID, sessionID); err != nil {
		return err
	}
	claim, found, err := s.readBotChannelClaimLocked(ctx, appID, resourceID, eventID)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("%w: event %s was never claimed", ErrForbidden, eventID)
	}
	if claim.sessionID != sessionID {
		return fmt.Errorf("%w: only the claiming session may report its own send as unsent", ErrForbidden)
	}
	if claim.messageID != "" {
		return fmt.Errorf("%w: event %s already has an accepted message; a definite non-send cannot be reported", ErrForbidden, eventID)
	}
	if claim.sendState == model.BotChannelReplyStateUnsent {
		return nil
	}
	if claim.sendState == model.BotChannelReplyStateAmbiguous {
		return fmt.Errorf("%w: the outcome of event %s is unknown; only the send attempt that owns it can report a definite non-send", ErrForbidden, eventID)
	}
	reason := strings.TrimSpace(abandonment.Reason)
	if len(reason) > 200 {
		reason = reason[:200]
	}
	if _, err := s.db.ExecContext(ctx, `
		UPDATE bot_channel_reply_claims
		SET send_state = ?, attempt_at = NULL, abandon_reason = ?
		WHERE app_id = ? AND resource_id = ? AND inbound_event_id = ?
	`, model.BotChannelReplyStateUnsent, reason, appID, resourceID, eventID); err != nil {
		return fmt.Errorf("abandon bot channel claim: %w", err)
	}
	return nil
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

// eventDeliveredLocked reports whether a live wake carrying this event actually
// reached the session. Only wake_delivered=1 counts: notification intent, a DND
// suppression, an unflushed window or a manual retained read all leave it 0, so
// a session that was never woken cannot answer as if it had been.
func (s *Service) eventDeliveredLocked(ctx context.Context, sessionID, eventID string) (bool, error) {
	var delivered int
	err := s.db.QueryRowContext(ctx, `
		SELECT wake_delivered FROM event_states WHERE subscriber_id = ? AND event_id = ?
	`, sessionID, eventID).Scan(&delivered)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read event delivery: %w", err)
	}
	return delivered == 1, nil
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
