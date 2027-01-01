package core

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/arcadia/amg/internal/canonicaljson"
	"github.com/arcadia/amg/pkg/model"
)

// Send publishes one message on behalf of a session. The target determines the
// destination App: the Inbox App owns every live message address, and the App
// owns its payload shape and message composition, while Core admits and ingests
// the composed event. A target no App resolves - a bare session id, a
// channel:<name> broadcast, or anything else - is refused here instead of being
// reinterpreted locally: the old agent_message paths were cut over, and channel
// broadcast is not part of this contract. Deduplication is scoped to session +
// operation ID when an operation ID is present.
func (s *Service) Send(ctx context.Context, sessionID string, req model.SendRequest) (model.Event, error) {
	outcome, err := s.sendMessage(ctx, sessionID, req, false)
	if err != nil {
		return model.Event{}, err
	}
	if outcome.Event == nil {
		return model.Event{}, fmt.Errorf("%w: target resolved to outbound delivery without an internal event", ErrInvalid)
	}
	return *outcome.Event, nil
}

// SendWithOutcome publishes or delivers one message on behalf of a session.
// For event-composing Apps (such as Inbox), it admits an Event and returns
// outcome.Event; for Apps implementing AppOutboundSender (such as the Feishu
// channel plugin), it authorizes the bound resource owner, opens a ToolCallScope,
// delivers through the App, and returns outcome.Receipt.
func (s *Service) SendWithOutcome(ctx context.Context, sessionID string, req model.SendRequest) (model.SendOutcome, error) {
	return s.sendMessage(ctx, sessionID, req, true)
}

func (s *Service) sendMessage(ctx context.Context, sessionID string, req model.SendRequest, allowOutbound bool) (model.SendOutcome, error) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return model.SendOutcome{}, fmt.Errorf("%w: session ID is required", ErrInvalid)
	}
	sub, err := s.Subscriber(ctx, sessionID)
	if err != nil {
		return model.SendOutcome{}, fmt.Errorf("%w: session %q: %v", ErrInvalid, sessionID, err)
	}
	if sub.Kind != "session" {
		return model.SendOutcome{}, fmt.Errorf("%w: %s is a %s, not a session", ErrInvalid, sessionID, sub.Kind)
	}
	if sub.Status == "ended" {
		return model.SendOutcome{}, fmt.Errorf("%w: session %q has ended", ErrInvalid, sessionID)
	}
	target, err := normalizeAndValidateSendRequest(&req)
	if err != nil {
		return model.SendOutcome{}, err
	}

	app, resourceID := s.resolveSendTarget(target)
	if app == "" {
		// A bare session id was the removed agent_message direct path. Default
		// addresses are retired Inbox routes too, so a registered session or owner
		// id is not a destination by itself: it is reached through a named Inbox it
		// subscribed to, or through the Task message API.
		hint := ""
		if direct, subErr := s.Subscriber(ctx, target); subErr == nil && direct.Kind == "session" {
			hint = fmt.Sprintf("; %q is a registered session, which is reached through a named Inbox it subscribed to", target)
		}
		return model.SendOutcome{}, fmt.Errorf("%w: target %q does not resolve to an App: use a named inbox.<id> or a registered app resource%s", ErrInvalid, target, hint)
	}

	s.mu.Lock()
	composer := s.composer
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return model.SendOutcome{}, ErrClosed
	}
	if composer == nil {
		return model.SendOutcome{}, fmt.Errorf("%w: app %q does not compose messages", ErrInvalid, app)
	}

	if allowOutbound {
		if outbound, ok := composer.(model.AppOutboundSender); ok && outbound.SupportsOutboundSend(app) {
			return s.sendOutboundAppMessage(ctx, outbound, sub, app, resourceID, req)
		}
	}

	if hasSendExtensions(req) {
		return model.SendOutcome{}, fmt.Errorf("%w: app %q does not support reply or card rendering extensions", ErrInvalid, app)
	}

	composed, err := composer.ComposeMessage(ctx, app, sessionID, req)
	if err != nil {
		return model.SendOutcome{}, err
	}

	// A send is one-way: the retired default addresses provide no routable reply
	// target, so reply_to stays empty for every App. Task messages are the only
	// route with an explicit reply address, and they use agent://@amg/<task_id>
	// through the participant-checked Task message API.

	accessCtx := model.AccessContextFrom(ctx)
	if opID := strings.TrimSpace(accessCtx.OperationID); opID != "" && composed.DedupKey == "" {
		composed.DedupKey = operationDedupKey(sessionID, opID)
	}

	admitted, err := s.Ingest(ctx, composed)
	if err != nil {
		return model.SendOutcome{}, err
	}
	return model.SendOutcome{Event: &admitted}, nil
}

func normalizeAndValidateSendRequest(req *model.SendRequest) (string, error) {
	if req.Format == "" {
		req.Format = "amg.message.v1"
	} else if req.Format != "amg.message.v1" {
		return "", fmt.Errorf("%w: unsupported format %q, must be amg.message.v1", ErrInvalid, req.Format)
	}

	target := strings.TrimSpace(req.Target)
	if target == "" {
		return "", fmt.Errorf("%w: target is required", ErrInvalid)
	}
	if strings.HasPrefix(target, "channel:") {
		return "", fmt.Errorf("%w: channel broadcast was removed with the agent_message App; send to a named Inbox or a registered app resource", ErrInvalid)
	}

	req.Mode = strings.TrimSpace(req.Mode)
	req.MessageID = strings.TrimSpace(req.MessageID)
	req.ReplyToEventID = strings.TrimSpace(req.ReplyToEventID)
	req.RenderMode = strings.TrimSpace(req.RenderMode)

	switch req.Mode {
	case "":
		switch {
		case req.ReplyToEventID != "" && req.MessageID != "":
			return "", fmt.Errorf("%w: reply_to_event_id and message_id cannot be combined", ErrInvalid)
		case req.ReplyToEventID != "":
			req.Mode = "reply"
		case req.MessageID != "":
			req.Mode = "update"
		default:
			req.Mode = "send"
		}
	case "send":
		if req.ReplyToEventID != "" {
			return "", fmt.Errorf("%w: reply_to_event_id cannot be set when mode is send", ErrInvalid)
		}
		if req.MessageID != "" {
			return "", fmt.Errorf("%w: message_id cannot be set when mode is send", ErrInvalid)
		}
	case "reply":
		if req.ReplyToEventID == "" {
			return "", fmt.Errorf("%w: reply_to_event_id is required when mode is reply", ErrInvalid)
		}
		if req.MessageID != "" {
			return "", fmt.Errorf("%w: message_id cannot be set when mode is reply", ErrInvalid)
		}
	case "update":
		if req.MessageID == "" {
			return "", fmt.Errorf("%w: message_id is required when mode is update", ErrInvalid)
		}
		if req.ReplyToEventID != "" {
			return "", fmt.Errorf("%w: reply_to_event_id cannot be set when mode is update", ErrInvalid)
		}
	default:
		return "", fmt.Errorf("%w: unsupported mode %q, must be send, reply, or update", ErrInvalid, req.Mode)
	}

	if req.ReplyInThread && req.Mode != "reply" {
		return "", fmt.Errorf("%w: reply_in_thread is only supported when mode is reply", ErrInvalid)
	}

	if req.RenderMode != "" && req.RenderMode != "card" && req.RenderMode != "text" {
		return "", fmt.Errorf("%w: unsupported render_mode %q, must be card or text", ErrInvalid, req.RenderMode)
	}

	trimmedCard := bytes.TrimSpace(req.Card)
	if len(trimmedCard) > 0 && !bytes.Equal(trimmedCard, []byte("null")) {
		if !bytes.HasPrefix(trimmedCard, []byte("{")) || !bytes.HasSuffix(trimmedCard, []byte("}")) {
			return "", fmt.Errorf("%w: card must be a JSON object", ErrInvalid)
		}
		var obj map[string]any
		if err := json.Unmarshal(trimmedCard, &obj); err != nil || obj == nil {
			return "", fmt.Errorf("%w: card must be a JSON object", ErrInvalid)
		}
		req.Card = json.RawMessage(trimmedCard)
		if req.RenderMode == "text" {
			return "", fmt.Errorf("%w: card cannot be combined with render_mode \"text\"", ErrInvalid)
		}
	} else {
		req.Card = nil
	}

	trimmedCardSpec := bytes.TrimSpace(req.CardSpec)
	if len(trimmedCardSpec) > 0 && !bytes.Equal(trimmedCardSpec, []byte("null")) {
		if !bytes.HasPrefix(trimmedCardSpec, []byte("{")) || !bytes.HasSuffix(trimmedCardSpec, []byte("}")) {
			return "", fmt.Errorf("%w: card_spec must be a JSON object", ErrInvalid)
		}
		var obj map[string]any
		if err := json.Unmarshal(trimmedCardSpec, &obj); err != nil || obj == nil {
			return "", fmt.Errorf("%w: card_spec must be a JSON object", ErrInvalid)
		}
		req.CardSpec = json.RawMessage(trimmedCardSpec)
		if req.RenderMode == "text" {
			return "", fmt.Errorf("%w: card_spec cannot be combined with render_mode \"text\"", ErrInvalid)
		}
	} else {
		req.CardSpec = nil
	}

	if len(req.Card) > 0 && len(req.CardSpec) > 0 {
		return "", fmt.Errorf("%w: card_spec cannot be combined with card", ErrInvalid)
	}

	if req.Mode == "update" {
		if req.RenderMode == "text" {
			return "", fmt.Errorf("%w: render_mode \"text\" is not supported when mode is update", ErrInvalid)
		}
		if len(req.CardSpec) == 0 && len(req.Card) == 0 {
			return "", fmt.Errorf("%w: card_spec or card is required when mode is update", ErrInvalid)
		}
	}

	return target, nil
}

func hasSendExtensions(req model.SendRequest) bool {
	return req.Mode == "reply" || req.Mode == "update" || req.MessageID != "" || req.ReplyToEventID != "" || req.ReplyInThread || req.RenderMode != "" || len(req.Card) > 0 || len(req.CardSpec) > 0
}

func (s *Service) resolveSendTarget(target string) (string, string) {
	var app, resourceID string
	if resolver, ok := s.composer.(model.AppTargetResourceResolver); ok && resolver != nil {
		app, resourceID = resolver.ResolveTarget(target)
	} else if resolver, ok := s.catalog.(model.AppTargetResourceResolver); ok && resolver != nil {
		app, resourceID = resolver.ResolveTarget(target)
	} else if resolver, ok := s.composer.(model.AppTargetResolver); ok && resolver != nil {
		app = resolver.ResolveTargetApp(target)
	} else if resolver, ok := s.catalog.(model.AppTargetResolver); ok && resolver != nil {
		app = resolver.ResolveTargetApp(target)
	} else if s.catalog != nil {
		for _, a := range s.catalog.Apps() {
			for _, res := range a.Resources {
				if res.ID == target || res.Channel == target {
					app, resourceID = a.ID, res.ID
					break
				}
			}
			if app != "" {
				break
			}
		}
	}
	// The Inbox App's own address spelling stays routable even for a catalog that
	// answers no target resolver: an explicit inbox.<id> names that App, while the
	// removed agent_message spellings (a bare session id, channel:<name>) do not.
	if app == "" && (strings.HasPrefix(target, "inbox.") || strings.HasPrefix(target, "inb_")) {
		app = "inbox"
		resourceID = strings.TrimPrefix(target, "inbox.")
	}
	return app, resourceID
}

func (s *Service) sendOutboundAppMessage(ctx context.Context, outbound model.AppOutboundSender, sub model.Subscriber, appID, resourceID string, req model.SendRequest) (model.SendOutcome, error) {
	if resourceID == "" {
		return model.SendOutcome{}, fmt.Errorf("%w: outbound send to app %q requires a concrete resource target", ErrForbidden, appID)
	}
	gate := s.resourceGate(appID, resourceID)
	gate.RLock()
	defer gate.RUnlock()

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return model.SendOutcome{}, ErrClosed
	}
	catalogApp, appOK := s.catalogAppLocked(appID)
	if !appOK || !catalogApp.Enabled {
		s.mu.Unlock()
		return model.SendOutcome{}, fmt.Errorf("%w: app %q is disabled", ErrForbidden, appID)
	}
	if _, declared := s.declaredResourceLocked(appID, resourceID); !declared {
		s.mu.Unlock()
		return model.SendOutcome{}, fmt.Errorf("%w: resource %q is not declared by enabled app %q", ErrForbidden, resourceID, appID)
	}
	if err := s.reconcileResourcesLocked(ctx, appID); err != nil {
		s.mu.Unlock()
		return model.SendOutcome{}, err
	}
	resource, err := s.resourceLocked(ctx, appID, resourceID)
	s.mu.Unlock()
	if err != nil {
		return model.SendOutcome{}, fmt.Errorf("%w: resource %q is unavailable: %v", ErrForbidden, resourceID, err)
	}
	if resource.BindingMode == explicitOwnerBinding {
		boundOwner := strings.TrimSpace(resource.OwnerID)
		if boundOwner == "" {
			return model.SendOutcome{}, fmt.Errorf("%w: resource %q is not bound to an owner; binding is a separate authorized action", ErrForbidden, resourceID)
		}
		if strings.TrimSpace(sub.OwnerID) != boundOwner {
			return model.SendOutcome{}, fmt.Errorf("%w: only the bound owner may send to resource %q", ErrForbidden, resourceID)
		}
	}

	callAccess := model.AccessContextFrom(ctx)
	callAccess.SessionID = sub.ID
	callAccess.ResourceID = resourceID
	callCtx := model.WithAccessContext(ctx, callAccess)
	scope, err := s.ToolCall(callCtx, appID)
	if err != nil {
		return model.SendOutcome{}, err
	}
	defer scope.Release()

	receipt, err := outbound.SendAppMessage(callCtx, scope, model.AppSendRequest{
		AppID:           appID,
		ResourceID:      resourceID,
		SenderSessionID: sub.ID,
		SenderOwnerID:   sub.OwnerID,
		Request:         req,
	})
	if err != nil {
		return model.SendOutcome{}, err
	}
	return model.SendOutcome{Receipt: receipt}, nil
}

// operationDedupKey is the one derivation of a transport operation's persistent
// identity. It is scoped to the calling session, so two sessions may use the same
// operation ID without colliding, and one session + one ID always names the same
// admitted event for the whole retention window.
func operationDedupKey(sessionID, operationID string) string {
	tuple, _ := json.Marshal([]string{sessionID, operationID})
	hash := sha256.Sum256(tuple)
	return fmt.Sprintf("op_%x", hash)
}

func isOpHashToken(s string) bool {
	if len(s) != 3+64 || !strings.HasPrefix(s, "op_") {
		return false
	}
	for i := 3; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func isOperationDedupKey(key string) bool {
	if strings.HasPrefix(key, "op_") {
		return true
	}
	if _, rest, ok := strings.Cut(key, ":"); ok && isOpHashToken(rest) {
		return true
	}
	return false
}

func dedupEventPayloadConflict(existing, incoming model.Event, opID string) error {
	if !isOperationDedupKey(incoming.DedupKey) {
		return nil
	}
	label := strings.TrimSpace(opID)
	if label == "" {
		label = incoming.DedupKey
	}
	if existing.Channel != incoming.Channel || existing.Type != incoming.Type || existing.ResourceID != incoming.ResourceID {
		return fmt.Errorf("%w: operation %q was already used with a different message target or type", ErrConflict, label)
	}
	existingCanon, err := canonicaljson.Marshal(existing.Data)
	if err != nil {
		return fmt.Errorf("%w: operation %q existing payload cannot be canonicalized: %v", ErrConflict, label, err)
	}
	incomingCanon, err := canonicaljson.Marshal(incoming.Data)
	if err != nil {
		return fmt.Errorf("%w: operation %q incoming payload cannot be canonicalized: %v", ErrConflict, label, err)
	}
	if !bytes.Equal(existingCanon, incomingCanon) {
		return fmt.Errorf("%w: operation %q was already used with a different message payload", ErrConflict, label)
	}
	return nil
}
