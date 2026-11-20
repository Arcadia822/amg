package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/arcadia/amg/pkg/model"

	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

const (
	customerGroupsEnv           = "LARK_CUSTOMER_GROUPS"
	customerGroupOptInOnlyEnv   = "LARK_CUSTOMER_GROUP_OPT_IN_ONLY"
	groupBindingsDoc            = model.DocName("group.bindings")
	groupResourcePrefix         = "feishu_grp_"
	groupReconcileEventType     = "group.reconcile"
	groupReconcileScheduleOpID  = "lark.group.reconcile.v1"
	groupReconcileTickInterval  = 15 * time.Second
	defaultWakeWindowSeconds    = 60
	defaultMaxMessagesPerSlice  = 50
	defaultMaxBytesPerSlice     = 32 * 1024
	defaultMaxPendingEvents     = 500
	defaultReplyCooldownSeconds = 300
	defaultRetentionDays        = 7
)

type GroupBindingState string

const (
	GroupStateDeclared  GroupBindingState = "declared"
	GroupStateBound     GroupBindingState = "bound"
	GroupStateVerified  GroupBindingState = "verified"
	GroupStateArmed     GroupBindingState = "armed"
	GroupStatePaused    GroupBindingState = "paused"
	GroupStateRevoked   GroupBindingState = "revoked"
	GroupStateRemoved   GroupBindingState = "removed"
	GroupStateDisbanded GroupBindingState = "disbanded"
)

type GroupBounds struct {
	WakeWindowSeconds   int `json:"wake_window_seconds"`
	MaxMessagesPerSlice int `json:"max_messages_per_slice"`
	MaxBytesPerSlice    int `json:"max_bytes_per_slice"`
	MaxPendingEvents    int `json:"max_pending_events"`
	ReplyCooldownSec    int `json:"reply_cooldown_seconds"`
	RetentionDays       int `json:"retention_days"`
}

func (b GroupBounds) withDefaults() GroupBounds {
	if b.WakeWindowSeconds <= 0 {
		b.WakeWindowSeconds = defaultWakeWindowSeconds
	}
	if b.MaxMessagesPerSlice <= 0 {
		b.MaxMessagesPerSlice = defaultMaxMessagesPerSlice
	}
	if b.MaxBytesPerSlice <= 0 {
		b.MaxBytesPerSlice = defaultMaxBytesPerSlice
	}
	if b.MaxPendingEvents <= 0 {
		b.MaxPendingEvents = defaultMaxPendingEvents
	}
	if b.ReplyCooldownSec <= 0 {
		b.ReplyCooldownSec = defaultReplyCooldownSeconds
	}
	if b.RetentionDays <= 0 {
		b.RetentionDays = defaultRetentionDays
	}
	return b
}

type GroupBinding struct {
	PlatformOrigin      string            `json:"platform_origin"`
	BotAppID            string            `json:"bot_app_id"`
	TenantKey           string            `json:"tenant_key,omitempty"`
	ChatID              string            `json:"chat_id"`
	Name                string            `json:"name,omitempty"`
	ResourceID          string            `json:"resource_id"`
	OwnerID             string            `json:"owner_id,omitempty"`
	State               GroupBindingState `json:"state"`
	PolicyRevision      uint64            `json:"policy_revision"`
	FeedbackConsent     bool              `json:"feedback_consent"`
	AnnouncementConsent bool              `json:"announcement_consent"`
	OperatorID          string            `json:"operator_id,omitempty"`
	Runtime             string            `json:"runtime,omitempty"`
	Harness             string            `json:"harness,omitempty"`
	Workspace           string            `json:"workspace,omitempty"`
	HornetOwnerID       string            `json:"hornet_owner_id,omitempty"`
	PassiveNoReaction   bool              `json:"passive_no_reaction"`
	BotPresent          bool              `json:"bot_present"`
	MembershipVerified  bool              `json:"membership_verified"`
	CapabilityVerified  bool              `json:"capability_verified"`
	ActiveGeneration    uint64            `json:"active_generation"`
	ActiveSessionID     string            `json:"active_session_id,omitempty"`
	PendingRequestID    string            `json:"pending_request_id,omitempty"`
	PendingTriggerID    string            `json:"pending_trigger_id,omitempty"`
	NativeTernSessionID string            `json:"native_tern_session_id,omitempty"`
	NativeTernBlockID   string            `json:"native_tern_block_id,omitempty"`
	OMPRegistrationID   string            `json:"omp_registration_id,omitempty"`
	BootstrapSubID      string            `json:"bootstrap_sub_id,omitempty"`
	SteadySubID         string            `json:"steady_sub_id,omitempty"`
	Bounds              GroupBounds       `json:"bounds"`
	LastVerifiedAt      time.Time         `json:"last_verified_at,omitempty"`
	RevokedAt           time.Time         `json:"revoked_at,omitempty"`
	RevokeReason        string            `json:"revoke_reason,omitempty"`
	UpdatedAt           time.Time         `json:"updated_at"`
}

func (g *GroupBinding) isActive() bool {
	return g != nil && g.State == GroupStateArmed && g.FeedbackConsent && g.OwnerID != "" && g.RevokedAt.IsZero()
}

type groupBindingDoc struct {
	Version   int                      `json:"version"`
	OptInOnly bool                     `json:"opt_in_only"`
	Bindings  map[string]*GroupBinding `json:"bindings"`
}

type customerGroupSeed struct {
	ChatID              string       `json:"chat_id"`
	Name                string       `json:"name,omitempty"`
	TenantKey           string       `json:"tenant_key,omitempty"`
	OwnerID             string       `json:"owner_id,omitempty"`
	FeedbackConsent     *bool        `json:"feedback_consent,omitempty"`
	AnnouncementConsent bool         `json:"announcement_consent,omitempty"`
	OperatorID          string       `json:"operator_id,omitempty"`
	Runtime             string       `json:"runtime,omitempty"`
	Harness             string       `json:"harness,omitempty"`
	Workspace           string       `json:"workspace,omitempty"`
	HornetOwnerID       string       `json:"hornet_owner_id,omitempty"`
	PassiveNoReaction   *bool        `json:"passive_no_reaction,omitempty"`
	Bounds              *GroupBounds `json:"bounds,omitempty"`
}

func loadCustomerGroupSeeds(raw string) ([]customerGroupSeed, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	if strings.HasPrefix(trimmed, "[") {
		var seeds []customerGroupSeed
		if err := json.Unmarshal([]byte(trimmed), &seeds); err == nil {
			out := make([]customerGroupSeed, 0, len(seeds))
			for _, s := range seeds {
				s.ChatID = strings.TrimSpace(s.ChatID)
				if s.ChatID != "" {
					out = append(out, s)
				}
			}
			return out, nil
		}
		var chatIDs []string
		if err := json.Unmarshal([]byte(trimmed), &chatIDs); err != nil {
			return nil, fmt.Errorf("invalid %s JSON: %w", customerGroupsEnv, err)
		}
		out := make([]customerGroupSeed, 0, len(chatIDs))
		for _, id := range chatIDs {
			id = strings.TrimSpace(id)
			if id != "" {
				out = append(out, customerGroupSeed{ChatID: id})
			}
		}
		return out, nil
	}
	parts := strings.Split(trimmed, ",")
	out := make([]customerGroupSeed, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, customerGroupSeed{ChatID: p})
		}
	}
	return out, nil
}

func normalizedPlatformOrigin(domain string) (string, error) {
	d := strings.TrimSpace(domain)
	if d == "" {
		d = defaultDomain
	}
	parsed, err := url.Parse(d)
	if err != nil || parsed.Host == "" || (parsed.Scheme != "https" && parsed.Scheme != "http") || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return "", fmt.Errorf("lark/domain must be an HTTP platform origin without credentials or query")
	}
	parsed.Host = strings.ToLower(parsed.Host)
	parsed.Path = strings.TrimRight(parsed.Path, "/")
	return parsed.String(), nil
}

func groupResourceID(parentResourceID, chatID string) string {
	sum := sha256.Sum256([]byte(parentResourceID + "\x00" + strings.TrimSpace(chatID)))
	return groupResourcePrefix + hex.EncodeToString(sum[:])[:24]
}

func groupResources(cfg config, parent model.AppResource) []model.AppResource {
	if len(cfg.customerGroups) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(cfg.customerGroups))
	out := make([]model.AppResource, 0, len(cfg.customerGroups))
	for _, seed := range cfg.customerGroups {
		chatID := strings.TrimSpace(seed.ChatID)
		if chatID == "" || seen[chatID] {
			continue
		}
		seen[chatID] = true
		id := groupResourceID(parent.ID, chatID)
		name := strings.TrimSpace(seed.Name)
		if name == "" {
			name = chatID
		}
		out = append(out, model.AppResource{
			ID:          id,
			Name:        "Feishu Group " + name,
			Channel:     "group." + id,
			BindingMode: "explicit-owner",
			Status:      "active",
		})
	}
	return out
}

func (b *bridge) allResources() []model.AppResource {
	resources := make([]model.AppResource, 0, 1+len(b.groupResources))
	resources = append(resources, b.resource)
	if b.groupMode() {
		resources = append(resources, b.groupResources...)
	}
	return resources
}

func (b *bridge) isDeclaredGroupResource(resourceID string) bool {
	if !b.groupMode() || resourceID == "" || resourceID == b.resource.ID {
		return false
	}
	for _, r := range b.groupResources {
		if r.ID == resourceID {
			return true
		}
	}
	return false
}

func (b *bridge) validateGroupResourceBinding(ctx context.Context, resourceID string) error {
	if !b.isDeclaredGroupResource(resourceID) {
		return model.ErrForbidden
	}
	app, err := b.scopeOf()
	if err != nil {
		return err
	}
	_, doc, err := b.loadGroupBindings(ctx, app.Store())
	if err != nil {
		return err
	}
	for _, binding := range doc.Bindings {
		if binding.ResourceID == resourceID {
			if binding.State == GroupStateRevoked || binding.State == GroupStateDisbanded {
				return fmt.Errorf("%w: group binding %s is %s", model.ErrForbidden, binding.ChatID, binding.State)
			}
			return nil
		}
	}
	return nil
}

func (b *bridge) loadGroupBindings(ctx context.Context, store model.DocumentStore) (model.DocRevision, groupBindingDoc, error) {
	rev, raw, err := store.Read(ctx, groupBindingsDoc)
	if err != nil {
		return rev, groupBindingDoc{}, err
	}
	doc := groupBindingDoc{Version: 1, Bindings: map[string]*GroupBinding{}}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &doc); err != nil {
			return rev, groupBindingDoc{}, err
		}
		if doc.Bindings == nil {
			doc.Bindings = map[string]*GroupBinding{}
		}
		if doc.Version == 0 {
			doc.Version = 1
		}
	}
	return rev, doc, nil
}

func (b *bridge) editGroupBindings(ctx context.Context, store model.DocumentStore, edit func(*groupBindingDoc) error) (groupBindingDoc, error) {
	b.groupMu.Lock()
	defer b.groupMu.Unlock()
	for range 5 {
		rev, doc, err := b.loadGroupBindings(ctx, store)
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
		if _, err := store.Commit(ctx, groupBindingsDoc, rev, raw); err == nil {
			return doc, nil
		} else if !errors.Is(err, model.ErrDocConflict) {
			return doc, err
		}
	}
	return groupBindingDoc{}, fmt.Errorf("group bindings changed during five commits")
}

func (b *bridge) isCustomerGroupPolicyActive(ctx context.Context, store model.DocumentStore) (bool, groupBindingDoc, error) {
	_, doc, err := b.loadGroupBindings(ctx, store)
	if err != nil {
		return false, doc, err
	}
	active := b.cfg.groupOptInOnly || len(b.cfg.customerGroups) > 0 || doc.OptInOnly || len(doc.Bindings) > 0
	return active, doc, nil
}

func (b *bridge) reconcileGroupSeeds(ctx context.Context, app model.AppContext) error {
	if !b.cfg.groupOptInOnly && len(b.cfg.customerGroups) == 0 {
		return nil
	}
	origin, err := normalizedPlatformOrigin(b.cfg.domain)
	if err != nil {
		return err
	}
	now := time.Now().UTC()
	_, err = b.editGroupBindings(ctx, app.Store(), func(doc *groupBindingDoc) error {
		if b.cfg.groupOptInOnly || len(b.cfg.customerGroups) > 0 {
			doc.OptInOnly = true
		}
		for _, seed := range b.cfg.customerGroups {
			chatID := strings.TrimSpace(seed.ChatID)
			if chatID == "" {
				continue
			}
			if _, exists := doc.Bindings[chatID]; exists {
				continue
			}
			feedbackConsent := true
			if seed.FeedbackConsent != nil {
				feedbackConsent = *seed.FeedbackConsent
			}
			passive := true
			if seed.PassiveNoReaction != nil {
				passive = *seed.PassiveNoReaction
			}
			bounds := GroupBounds{}
			if seed.Bounds != nil {
				bounds = *seed.Bounds
			}
			bounds = bounds.withDefaults()
			harness := strings.TrimSpace(seed.Harness)
			if harness == "" {
				harness = "omp"
			}
			state := GroupStateDeclared
			if strings.TrimSpace(seed.OwnerID) != "" {
				state = GroupStateBound
			}
			doc.Bindings[chatID] = &GroupBinding{
				PlatformOrigin:      origin,
				BotAppID:            b.cfg.appID,
				TenantKey:           strings.TrimSpace(seed.TenantKey),
				ChatID:              chatID,
				Name:                strings.TrimSpace(seed.Name),
				ResourceID:          groupResourceID(b.resource.ID, chatID),
				OwnerID:             strings.TrimSpace(seed.OwnerID),
				State:               state,
				PolicyRevision:      1,
				FeedbackConsent:     feedbackConsent,
				AnnouncementConsent: seed.AnnouncementConsent,
				OperatorID:          strings.TrimSpace(seed.OperatorID),
				Runtime:             strings.TrimSpace(seed.Runtime),
				Harness:             harness,
				Workspace:           strings.TrimSpace(seed.Workspace),
				HornetOwnerID:       strings.TrimSpace(seed.HornetOwnerID),
				PassiveNoReaction:   passive,
				Bounds:              bounds,
				UpdatedAt:           now,
			}
		}
		return nil
	})
	return err
}

type declareGroupRequest struct {
	ChatID              string       `json:"chat_id"`
	Name                string       `json:"name,omitempty"`
	TenantKey           string       `json:"tenant_key,omitempty"`
	OwnerID             string       `json:"owner_id,omitempty"`
	FeedbackConsent     *bool        `json:"feedback_consent,omitempty"`
	AnnouncementConsent *bool        `json:"announcement_consent,omitempty"`
	OperatorID          string       `json:"operator_id,omitempty"`
	Runtime             string       `json:"runtime,omitempty"`
	Harness             string       `json:"harness,omitempty"`
	Workspace           string       `json:"workspace,omitempty"`
	HornetOwnerID       string       `json:"hornet_owner_id,omitempty"`
	PassiveNoReaction   *bool        `json:"passive_no_reaction,omitempty"`
	Bounds              *GroupBounds `json:"bounds,omitempty"`
}

func (b *bridge) declareGroup(ctx context.Context, store model.DocumentStore, req declareGroupRequest) (*GroupBinding, error) {
	chatID := strings.TrimSpace(req.ChatID)
	if chatID == "" {
		return nil, fmt.Errorf("chat_id is required")
	}
	origin, err := normalizedPlatformOrigin(b.cfg.domain)
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	var out *GroupBinding
	_, err = b.editGroupBindings(ctx, store, func(doc *groupBindingDoc) error {
		doc.OptInOnly = true
		ownerID := strings.TrimSpace(req.OwnerID)
		if ownerID != "" {
			for otherChat, other := range doc.Bindings {
				if otherChat != chatID && other.OwnerID == ownerID {
					return fmt.Errorf("%w: owner_id %q is already dedicated to group %s", model.ErrForbidden, ownerID, otherChat)
				}
			}
		}
		existing := doc.Bindings[chatID]
		if existing == nil {
			feedbackConsent := true
			if req.FeedbackConsent != nil {
				feedbackConsent = *req.FeedbackConsent
			}
			announcementConsent := false
			if req.AnnouncementConsent != nil {
				announcementConsent = *req.AnnouncementConsent
			}
			passive := true
			if req.PassiveNoReaction != nil {
				passive = *req.PassiveNoReaction
			}
			bounds := GroupBounds{}
			if req.Bounds != nil {
				bounds = *req.Bounds
			}
			bounds = bounds.withDefaults()
			harness := strings.TrimSpace(req.Harness)
			if harness == "" {
				harness = "omp"
			}
			state := GroupStateDeclared
			if ownerID != "" {
				state = GroupStateBound
			}
			existing = &GroupBinding{
				PlatformOrigin:      origin,
				BotAppID:            b.cfg.appID,
				TenantKey:           strings.TrimSpace(req.TenantKey),
				ChatID:              chatID,
				Name:                strings.TrimSpace(req.Name),
				ResourceID:          groupResourceID(b.resource.ID, chatID),
				OwnerID:             ownerID,
				State:               state,
				PolicyRevision:      1,
				FeedbackConsent:     feedbackConsent,
				AnnouncementConsent: announcementConsent,
				OperatorID:          strings.TrimSpace(req.OperatorID),
				Runtime:             strings.TrimSpace(req.Runtime),
				Harness:             harness,
				Workspace:           strings.TrimSpace(req.Workspace),
				HornetOwnerID:       strings.TrimSpace(req.HornetOwnerID),
				PassiveNoReaction:   passive,
				Bounds:              bounds,
				UpdatedAt:           now,
			}
			doc.Bindings[chatID] = existing
		} else {
			if req.Name != "" {
				existing.Name = strings.TrimSpace(req.Name)
			}
			if req.TenantKey != "" {
				existing.TenantKey = strings.TrimSpace(req.TenantKey)
			}
			if ownerID != "" {
				if existing.OwnerID != "" && existing.OwnerID != ownerID {
					return fmt.Errorf("%w: group %s already bound to owner %s", model.ErrForbidden, chatID, existing.OwnerID)
				}
				existing.OwnerID = ownerID
				if existing.State == GroupStateDeclared {
					existing.State = GroupStateBound
				}
			}
			if req.FeedbackConsent != nil {
				existing.FeedbackConsent = *req.FeedbackConsent
			}
			if req.AnnouncementConsent != nil {
				existing.AnnouncementConsent = *req.AnnouncementConsent
			}
			if req.OperatorID != "" {
				existing.OperatorID = strings.TrimSpace(req.OperatorID)
			}
			if req.Runtime != "" {
				existing.Runtime = strings.TrimSpace(req.Runtime)
			}
			if req.Harness != "" {
				existing.Harness = strings.TrimSpace(req.Harness)
			}
			if req.Workspace != "" {
				existing.Workspace = strings.TrimSpace(req.Workspace)
			}
			if req.HornetOwnerID != "" {
				existing.HornetOwnerID = strings.TrimSpace(req.HornetOwnerID)
			}
			if req.PassiveNoReaction != nil {
				existing.PassiveNoReaction = *req.PassiveNoReaction
			}
			if req.Bounds != nil {
				existing.Bounds = req.Bounds.withDefaults()
			}
			existing.PolicyRevision++
			existing.UpdatedAt = now
		}
		copyBinding := *existing
		out = &copyBinding
		return nil
	})
	return out, err
}

func (b *bridge) bindGroupOwner(ctx context.Context, store model.DocumentStore, chatID, ownerID string) (*GroupBinding, error) {
	chatID = strings.TrimSpace(chatID)
	ownerID = strings.TrimSpace(ownerID)
	if chatID == "" || ownerID == "" {
		return nil, fmt.Errorf("chat_id and owner_id are required")
	}
	var out *GroupBinding
	_, err := b.editGroupBindings(ctx, store, func(doc *groupBindingDoc) error {
		binding := doc.Bindings[chatID]
		if binding == nil {
			return fmt.Errorf("group %s is not declared", chatID)
		}
		if binding.State == GroupStateRevoked || binding.State == GroupStateDisbanded {
			return fmt.Errorf("%w: group %s is %s", model.ErrForbidden, chatID, binding.State)
		}
		for otherChat, other := range doc.Bindings {
			if otherChat != chatID && other.OwnerID == ownerID {
				return fmt.Errorf("%w: owner_id %q is already dedicated to group %s", model.ErrForbidden, ownerID, otherChat)
			}
		}
		if binding.OwnerID != "" && binding.OwnerID != ownerID {
			return fmt.Errorf("%w: group %s already bound to owner %s", model.ErrForbidden, chatID, binding.OwnerID)
		}
		binding.OwnerID = ownerID
		if binding.State == GroupStateDeclared {
			binding.State = GroupStateBound
		}
		binding.UpdatedAt = time.Now().UTC()
		cp := *binding
		out = &cp
		return nil
	})
	return out, err
}

func (b *bridge) verifyGroupMembership(ctx context.Context, chatID string) (bool, string, error) {
	token, err := b.tokens.get(ctx)
	if err != nil {
		return false, "", err
	}
	checkCtx, cancel := context.WithTimeout(ctx, sendBudget)
	defer cancel()
	resp, err := b.api.Im.ChatMembers.IsInChat(checkCtx,
		larkim.NewIsInChatChatMembersReqBuilder().ChatId(chatID).Build(),
		tenantTokenOption(token),
	)
	if err != nil {
		return false, "", fmt.Errorf("verify membership in %s: %w", chatID, err)
	}
	if resp == nil || resp.ApiResp == nil {
		return false, "", fmt.Errorf("verify membership in %s: unreadable response", chatID)
	}
	if tokenRejectedCodes[resp.CodeError.Code] {
		b.tokens.invalidate()
	}
	if resp.StatusCode >= 400 || resp.CodeError.Code != 0 {
		return false, "", fmt.Errorf("verify membership in %s refused (status %d, code %d: %s)", chatID, resp.StatusCode, resp.CodeError.Code, resp.CodeError.Msg)
	}
	inChat := resp.Data != nil && resp.Data.IsInChat != nil && *resp.Data.IsInChat
	if !inChat {
		return false, "", nil
	}
	chatMode := "group"
	chatResp, chatErr := b.api.Im.Chat.Get(checkCtx,
		larkim.NewGetChatReqBuilder().ChatId(chatID).Build(),
		tenantTokenOption(token),
	)
	if chatErr == nil && chatResp != nil && chatResp.CodeError.Code == 0 && chatResp.Data != nil && chatResp.Data.ChatMode != nil {
		chatMode = strings.TrimSpace(*chatResp.Data.ChatMode)
	}
	return true, chatMode, nil
}

func (b *bridge) verifyGroup(ctx context.Context, store model.DocumentStore, chatID string) (*GroupBinding, error) {
	chatID = strings.TrimSpace(chatID)
	if chatID == "" {
		return nil, fmt.Errorf("chat_id is required")
	}
	inChat, chatMode, verifyErr := b.verifyGroupMembership(ctx, chatID)
	now := time.Now().UTC()
	var out *GroupBinding
	_, err := b.editGroupBindings(ctx, store, func(doc *groupBindingDoc) error {
		binding := doc.Bindings[chatID]
		if binding == nil {
			return fmt.Errorf("group %s is not declared", chatID)
		}
		if verifyErr != nil {
			return verifyErr
		}
		if !inChat {
			binding.BotPresent = false
			binding.MembershipVerified = false
			binding.CapabilityVerified = false
			if binding.State == GroupStateArmed {
				binding.State = GroupStateRemoved
				binding.PolicyRevision++
			}
			binding.UpdatedAt = now
			cp := *binding
			out = &cp
			return fmt.Errorf("%w: bot is not a member of group %s", model.ErrForbidden, chatID)
		}
		if chatMode != "" && chatMode != "group" && chatMode != "topic" {
			return fmt.Errorf("%w: chat %s has mode %q, expected group", model.ErrForbidden, chatID, chatMode)
		}
		binding.BotPresent = true
		binding.MembershipVerified = true
		binding.CapabilityVerified = true
		binding.LastVerifiedAt = now
		if binding.State == GroupStateDeclared || binding.State == GroupStateBound || binding.State == GroupStateRemoved {
			binding.State = GroupStateVerified
		}
		binding.UpdatedAt = now
		cp := *binding
		out = &cp
		return nil
	})
	return out, err
}

func (b *bridge) armGroup(ctx context.Context, store model.DocumentStore, chatID, ownerID string) (*GroupBinding, error) {
	chatID = strings.TrimSpace(chatID)
	ownerID = strings.TrimSpace(ownerID)
	if chatID == "" {
		return nil, fmt.Errorf("chat_id is required")
	}
	now := time.Now().UTC()
	var out *GroupBinding
	var armedRevision uint64
	var armedResource string
	_, err := b.editGroupBindings(ctx, store, func(doc *groupBindingDoc) error {
		binding := doc.Bindings[chatID]
		if binding == nil {
			return fmt.Errorf("group %s is not declared", chatID)
		}
		if binding.State == GroupStateRevoked || binding.State == GroupStateDisbanded || binding.State == GroupStateRemoved {
			return fmt.Errorf("%w: group %s cannot be armed from state %s", model.ErrForbidden, chatID, binding.State)
		}
		if ownerID != "" {
			for otherChat, other := range doc.Bindings {
				if otherChat != chatID && other.OwnerID == ownerID {
					return fmt.Errorf("%w: owner_id %q is already dedicated to group %s", model.ErrForbidden, ownerID, otherChat)
				}
			}
			if binding.OwnerID != "" && binding.OwnerID != ownerID {
				return fmt.Errorf("%w: group %s already bound to owner %s", model.ErrForbidden, chatID, binding.OwnerID)
			}
			binding.OwnerID = ownerID
		}
		if binding.OwnerID == "" {
			return fmt.Errorf("%w: group %s has no dedicated owner_id bound", model.ErrForbidden, chatID)
		}
		if !binding.FeedbackConsent {
			return fmt.Errorf("%w: group %s has no feedback consent", model.ErrForbidden, chatID)
		}
		if !binding.MembershipVerified {
			return fmt.Errorf("%w: group %s membership is not verified", model.ErrForbidden, chatID)
		}
		binding.State = GroupStateArmed
		binding.PolicyRevision++
		if binding.ActiveGeneration == 0 {
			binding.ActiveGeneration = 1
		}
		binding.UpdatedAt = now
		armedRevision = binding.PolicyRevision
		armedResource = binding.ResourceID
		cp := *binding
		out = &cp
		return nil
	})
	if err != nil {
		return nil, err
	}
	_ = b.fenceGroupBatchesBeforeRevision(ctx, store, armedResource, armedRevision)
	return out, nil
}

func (b *bridge) pauseGroup(ctx context.Context, store model.DocumentStore, chatID, reason string) (*GroupBinding, error) {
	return b.transitionGroupStop(ctx, store, chatID, GroupStatePaused, reason)
}

func (b *bridge) revokeGroup(ctx context.Context, store model.DocumentStore, chatID, reason string) (*GroupBinding, error) {
	return b.transitionGroupStop(ctx, store, chatID, GroupStateRevoked, reason)
}

func (b *bridge) transitionGroupStop(ctx context.Context, store model.DocumentStore, chatID string, target GroupBindingState, reason string) (*GroupBinding, error) {
	chatID = strings.TrimSpace(chatID)
	if chatID == "" {
		return nil, fmt.Errorf("chat_id is required")
	}
	now := time.Now().UTC()
	var out *GroupBinding
	var newRev uint64
	var resID string
	_, err := b.editGroupBindings(ctx, store, func(doc *groupBindingDoc) error {
		binding := doc.Bindings[chatID]
		if binding == nil {
			return fmt.Errorf("group %s is not declared", chatID)
		}
		binding.State = target
		binding.PolicyRevision++
		if target == GroupStateRevoked || target == GroupStateDisbanded {
			binding.RevokedAt = now
		}
		if strings.TrimSpace(reason) != "" {
			binding.RevokeReason = strings.TrimSpace(reason)
		}
		binding.UpdatedAt = now
		newRev = binding.PolicyRevision
		resID = binding.ResourceID
		cp := *binding
		out = &cp
		return nil
	})
	if err != nil {
		return nil, err
	}
	_ = b.fenceGroupWork(ctx, store, resID, newRev, string(target))
	return out, nil
}

type recordGroupSessionRequest struct {
	ChatID              string `json:"chat_id"`
	Generation          uint64 `json:"generation,omitempty"`
	SessionID           string `json:"session_id,omitempty"`
	PendingRequestID    string `json:"pending_request_id,omitempty"`
	PendingTriggerID    string `json:"pending_trigger_id,omitempty"`
	NativeTernSessionID string `json:"native_tern_session_id,omitempty"`
	NativeTernBlockID   string `json:"native_tern_block_id,omitempty"`
	OMPRegistrationID   string `json:"omp_registration_id,omitempty"`
	BootstrapSubID      string `json:"bootstrap_sub_id,omitempty"`
	SteadySubID         string `json:"steady_sub_id,omitempty"`
}

func (b *bridge) recordGroupSession(ctx context.Context, store model.DocumentStore, req recordGroupSessionRequest) (*GroupBinding, error) {
	chatID := strings.TrimSpace(req.ChatID)
	if chatID == "" {
		return nil, fmt.Errorf("chat_id is required")
	}
	var out *GroupBinding
	_, err := b.editGroupBindings(ctx, store, func(doc *groupBindingDoc) error {
		binding := doc.Bindings[chatID]
		if binding == nil {
			return fmt.Errorf("group %s is not declared", chatID)
		}
		if req.Generation != 0 {
			if req.Generation < binding.ActiveGeneration {
				return fmt.Errorf("%w: stale generation %d < %d", model.ErrForbidden, req.Generation, binding.ActiveGeneration)
			}
			if req.Generation > binding.ActiveGeneration {
				binding.ActiveGeneration = req.Generation
				binding.ActiveSessionID = ""
			}
		} else if binding.ActiveGeneration == 0 {
			binding.ActiveGeneration = 1
		}
		if req.SessionID != "" {
			if binding.ActiveSessionID != "" && binding.ActiveSessionID != req.SessionID {
				return fmt.Errorf("%w: generation %d already has active session %s", model.ErrForbidden, binding.ActiveGeneration, binding.ActiveSessionID)
			}
			binding.ActiveSessionID = strings.TrimSpace(req.SessionID)
			binding.PendingRequestID = ""
			binding.PendingTriggerID = ""
		}
		if req.PendingRequestID != "" {
			binding.PendingRequestID = strings.TrimSpace(req.PendingRequestID)
		}
		if req.PendingTriggerID != "" {
			binding.PendingTriggerID = strings.TrimSpace(req.PendingTriggerID)
		}
		if req.NativeTernSessionID != "" {
			binding.NativeTernSessionID = strings.TrimSpace(req.NativeTernSessionID)
		}
		if req.NativeTernBlockID != "" {
			binding.NativeTernBlockID = strings.TrimSpace(req.NativeTernBlockID)
		}
		if req.OMPRegistrationID != "" {
			binding.OMPRegistrationID = strings.TrimSpace(req.OMPRegistrationID)
		}
		if req.BootstrapSubID != "" {
			binding.BootstrapSubID = strings.TrimSpace(req.BootstrapSubID)
		}
		if req.SteadySubID != "" {
			binding.SteadySubID = strings.TrimSpace(req.SteadySubID)
		}
		binding.UpdatedAt = time.Now().UTC()
		cp := *binding
		out = &cp
		return nil
	})
	return out, err
}

func (b *bridge) reconcileGroupGenerations(ctx context.Context, app model.AppContext) error {
	_, doc, err := b.loadGroupBindings(ctx, app.Store())
	if err != nil || len(doc.Bindings) == 0 {
		return err
	}
	var sessionIDs []string
	for _, binding := range doc.Bindings {
		if binding.ActiveSessionID != "" {
			sessionIDs = append(sessionIDs, binding.ActiveSessionID)
		}
	}
	if len(sessionIDs) == 0 {
		return nil
	}
	facts, err := app.SessionFacts(ctx, sessionIDs)
	if err != nil {
		return err
	}
	byID := make(map[string]model.SessionFact, len(facts))
	for _, f := range facts {
		byID[f.SessionID] = f
	}
	_, err = b.editGroupBindings(ctx, app.Store(), func(cur *groupBindingDoc) error {
		now := time.Now().UTC()
		for _, binding := range cur.Bindings {
			if binding.ActiveSessionID == "" {
				continue
			}
			fact, ok := byID[binding.ActiveSessionID]
			if ok && fact.Status == "ended" {
				binding.ActiveSessionID = ""
				binding.ActiveGeneration++
				binding.PendingRequestID = ""
				binding.PendingTriggerID = ""
				binding.UpdatedAt = now
			}
		}
		return nil
	})
	return err
}

func (b *bridge) resolveGroupCaller(ctx context.Context, scope model.ToolCallScope) (*GroupBinding, error) {
	caller := scope.Caller()
	sessionID := strings.TrimSpace(caller.SessionID)
	ownerID := strings.TrimSpace(caller.OwnerID)
	if sessionID == "" || ownerID == "" {
		return nil, fmt.Errorf("%w: group tool requires a registered session with a dedicated owner", model.ErrForbidden)
	}
	facts, err := scope.SessionFacts(ctx, []string{sessionID})
	if err != nil {
		return nil, fmt.Errorf("%w: unable to verify caller session facts: %v", model.ErrForbidden, err)
	}
	var callerFact *model.SessionFact
	for i := range facts {
		if facts[i].SessionID == sessionID {
			callerFact = &facts[i]
			break
		}
	}
	if callerFact == nil || callerFact.Status == "ended" || (callerFact.OwnerID != "" && callerFact.OwnerID != ownerID) {
		return nil, fmt.Errorf("%w: caller session %s is not active for owner %s", model.ErrForbidden, sessionID, ownerID)
	}

	_, doc, err := b.loadGroupBindings(ctx, scope.Store())
	if err != nil {
		return nil, err
	}
	var matched *GroupBinding
	for _, binding := range doc.Bindings {
		if binding.OwnerID == ownerID {
			if matched != nil {
				return nil, fmt.Errorf("%w: owner_id %s is not uniquely bound to one group", model.ErrForbidden, ownerID)
			}
			cp := *binding
			matched = &cp
		}
	}
	if matched == nil {
		return nil, fmt.Errorf("%w: caller owner %s has no customer group binding", model.ErrForbidden, ownerID)
	}
	if !matched.isActive() {
		return nil, fmt.Errorf("%w: group %s binding is %s (consent=%v)", model.ErrForbidden, matched.ChatID, matched.State, matched.FeedbackConsent)
	}

	if matched.ActiveSessionID == sessionID {
		return matched, nil
	}

	// Check whether an existing bound session is still active.
	if matched.ActiveSessionID != "" {
		activeFacts, err := scope.SessionFacts(ctx, []string{matched.ActiveSessionID})
		if err != nil {
			return nil, fmt.Errorf("%w: cannot verify active group session: %v", model.ErrForbidden, err)
		}
		existingEnded := false
		for _, f := range activeFacts {
			if f.SessionID == matched.ActiveSessionID && f.Status == "ended" {
				existingEnded = true
				break
			}
		}
		if !existingEnded {
			return nil, fmt.Errorf("%w: group %s already has an active session %s; concurrent group actors are forbidden", model.ErrForbidden, matched.ChatID, matched.ActiveSessionID)
		}
	}

	// Atomically bind caller session to the current (or next after ended) generation.
	var bound *GroupBinding
	if _, err := b.editGroupBindings(ctx, scope.Store(), func(cur *groupBindingDoc) error {
		bEntry := cur.Bindings[matched.ChatID]
		if bEntry == nil || !bEntry.isActive() || bEntry.OwnerID != ownerID {
			return fmt.Errorf("%w: group binding changed", model.ErrForbidden)
		}
		if bEntry.ActiveSessionID == sessionID {
			cp := *bEntry
			bound = &cp
			return nil
		}
		if bEntry.ActiveSessionID != "" && bEntry.ActiveSessionID != matched.ActiveSessionID {
			return fmt.Errorf("%w: group %s bound concurrently to another session", model.ErrForbidden, matched.ChatID)
		}
		if bEntry.ActiveSessionID != "" {
			bEntry.ActiveGeneration++
		} else if bEntry.ActiveGeneration == 0 {
			bEntry.ActiveGeneration = 1
		}
		bEntry.ActiveSessionID = sessionID
		bEntry.PendingRequestID = ""
		bEntry.PendingTriggerID = ""
		bEntry.UpdatedAt = time.Now().UTC()
		cp := *bEntry
		bound = &cp
		return nil
	}); err != nil {
		return nil, err
	}
	return bound, nil
}

func (b *bridge) isCustomerGroupOwner(ctx context.Context, store model.DocumentStore, ownerID string) (bool, error) {
	if strings.TrimSpace(ownerID) == "" {
		return false, nil
	}
	_, doc, err := b.loadGroupBindings(ctx, store)
	if err != nil {
		return false, err
	}
	for _, binding := range doc.Bindings {
		if binding.OwnerID == ownerID {
			return true, nil
		}
	}
	return false, nil
}

func (b *bridge) onChatBotAdded(ctx context.Context, ev *larkim.P2ChatMemberBotAddedV1) error {
	if !b.groupMode() {
		return nil
	}
	if ev == nil || ev.Event == nil {
		return nil
	}
	chatID := value(ev.Event.ChatId)
	if chatID == "" {
		return nil
	}
	app, err := b.scopeOf()
	if err != nil {
		return err
	}
	// Membership alone NEVER arms observation or creates consent.
	_, err = b.editGroupBindings(ctx, app.Store(), func(doc *groupBindingDoc) error {
		binding := doc.Bindings[chatID]
		if binding == nil {
			return nil
		}
		binding.BotPresent = true
		binding.UpdatedAt = time.Now().UTC()
		return nil
	})
	return err
}

func (b *bridge) onChatBotDeleted(ctx context.Context, ev *larkim.P2ChatMemberBotDeletedV1) error {
	if !b.groupMode() {
		return nil
	}
	if ev == nil || ev.Event == nil {
		return nil
	}
	chatID := value(ev.Event.ChatId)
	if chatID == "" {
		return nil
	}
	app, err := b.scopeOf()
	if err != nil {
		return err
	}
	return b.markGroupMembershipLost(ctx, app.Store(), chatID, GroupStateRemoved, "bot removed from group")
}

func (b *bridge) onChatDisbanded(ctx context.Context, ev *larkim.P2ChatDisbandedV1) error {
	if !b.groupMode() {
		return nil
	}
	if ev == nil || ev.Event == nil {
		return nil
	}
	chatID := value(ev.Event.ChatId)
	if chatID == "" {
		return nil
	}
	app, err := b.scopeOf()
	if err != nil {
		return err
	}
	return b.markGroupMembershipLost(ctx, app.Store(), chatID, GroupStateDisbanded, "group disbanded")
}

func (b *bridge) markGroupMembershipLost(ctx context.Context, store model.DocumentStore, chatID string, state GroupBindingState, reason string) error {
	var resID string
	var newRev uint64
	_, err := b.editGroupBindings(ctx, store, func(doc *groupBindingDoc) error {
		binding := doc.Bindings[chatID]
		if binding == nil {
			return nil
		}
		binding.BotPresent = false
		binding.MembershipVerified = false
		binding.CapabilityVerified = false
		binding.State = state
		binding.PolicyRevision++
		binding.RevokeReason = reason
		binding.UpdatedAt = time.Now().UTC()
		resID = binding.ResourceID
		newRev = binding.PolicyRevision
		return nil
	})
	if err != nil {
		return err
	}
	if resID != "" {
		_ = b.fenceGroupWork(ctx, store, resID, newRev, reason)
	}
	return nil
}

func (b *bridge) onMessageRecalled(ctx context.Context, ev *larkim.P2MessageRecalledV1) error {
	if !b.groupMode() {
		return nil
	}
	if ev == nil || ev.Event == nil {
		return nil
	}
	chatID := value(ev.Event.ChatId)
	messageID := value(ev.Event.MessageId)
	if chatID == "" || messageID == "" {
		return nil
	}
	app, err := b.scopeOf()
	if err != nil {
		return err
	}
	_, doc, err := b.loadGroupBindings(ctx, app.Store())
	if err != nil {
		return err
	}
	binding := doc.Bindings[chatID]
	if binding == nil {
		return nil
	}
	return b.markGroupMessageRecalled(ctx, app.Store(), binding.ResourceID, messageID)
}

// Every management action below belongs to the group surface. A deployment that
// declares no group shape cannot arm or announce into one, so the refusal comes
// before any document or platform effect.
func (b *bridge) requireGroupMode() error {
	if b.groupMode() {
		return nil
	}
	return fmt.Errorf("%w: the manifest declares no group mode, so group management is unavailable", model.ErrForbidden)
}

func (b *bridge) handleManage(ctx context.Context, app model.AppContext, action string, input json.RawMessage) (any, error) {
	if err := b.requireGroupMode(); err != nil {
		return nil, err
	}
	switch strings.TrimSpace(action) {
	case "group.declare":
		var req declareGroupRequest
		if err := json.Unmarshal(input, &req); err != nil {
			return nil, fmt.Errorf("invalid group.declare input: %w", err)
		}
		return b.declareGroup(ctx, app.Store(), req)
	case "group.bind":
		var req struct {
			ChatID  string `json:"chat_id"`
			OwnerID string `json:"owner_id"`
		}
		if err := json.Unmarshal(input, &req); err != nil {
			return nil, fmt.Errorf("invalid group.bind input: %w", err)
		}
		return b.bindGroupOwner(ctx, app.Store(), req.ChatID, req.OwnerID)
	case "group.verify":
		var req struct {
			ChatID string `json:"chat_id"`
		}
		if err := json.Unmarshal(input, &req); err != nil {
			return nil, fmt.Errorf("invalid group.verify input: %w", err)
		}
		return b.verifyGroup(ctx, app.Store(), req.ChatID)
	case "group.arm":
		var req struct {
			ChatID  string `json:"chat_id"`
			OwnerID string `json:"owner_id"`
		}
		if err := json.Unmarshal(input, &req); err != nil {
			return nil, fmt.Errorf("invalid group.arm input: %w", err)
		}
		return b.armGroup(ctx, app.Store(), req.ChatID, req.OwnerID)
	case "group.pause":
		var req struct {
			ChatID string `json:"chat_id"`
			Reason string `json:"reason"`
		}
		if err := json.Unmarshal(input, &req); err != nil {
			return nil, fmt.Errorf("invalid group.pause input: %w", err)
		}
		return b.pauseGroup(ctx, app.Store(), req.ChatID, req.Reason)
	case "group.revoke":
		var req struct {
			ChatID string `json:"chat_id"`
			Reason string `json:"reason"`
		}
		if err := json.Unmarshal(input, &req); err != nil {
			return nil, fmt.Errorf("invalid group.revoke input: %w", err)
		}
		return b.revokeGroup(ctx, app.Store(), req.ChatID, req.Reason)
	case "group.session":
		var req recordGroupSessionRequest
		if err := json.Unmarshal(input, &req); err != nil {
			return nil, fmt.Errorf("invalid group.session input: %w", err)
		}
		return b.recordGroupSession(ctx, app.Store(), req)
	case "group.status":
		var req struct {
			ChatID string `json:"chat_id"`
		}
		if len(input) > 0 {
			_ = json.Unmarshal(input, &req)
		}
		_, doc, err := b.loadGroupBindings(ctx, app.Store())
		if err != nil {
			return nil, err
		}
		if strings.TrimSpace(req.ChatID) != "" {
			binding := doc.Bindings[strings.TrimSpace(req.ChatID)]
			if binding == nil {
				return nil, fmt.Errorf("group %s not found", req.ChatID)
			}
			return binding, nil
		}
		return doc, nil
	case "group.reconcile":
		if err := b.reconcileGroupGenerations(ctx, app); err != nil {
			return nil, err
		}
		woken, err := b.reconcileGroupBatches(ctx, app, time.Now().UTC())
		if err != nil {
			return nil, err
		}
		return map[string]any{"reconciled_groups": woken}, nil
	case "announcement.create":
		var req createAnnouncementRequest
		if err := json.Unmarshal(input, &req); err != nil {
			return nil, fmt.Errorf("invalid announcement.create input: %w", err)
		}
		return b.createAnnouncementPlan(ctx, app, req)
	case "announcement.cancel":
		var req struct {
			PlanID string `json:"plan_id"`
			Reason string `json:"reason"`
		}
		if err := json.Unmarshal(input, &req); err != nil {
			return nil, fmt.Errorf("invalid announcement.cancel input: %w", err)
		}
		return b.cancelAnnouncementPlan(ctx, app, req.PlanID, req.Reason)
	case "announcement.list", "announcement.status":
		var req struct {
			PlanID string `json:"plan_id"`
		}
		if len(input) > 0 {
			_ = json.Unmarshal(input, &req)
		}
		return b.getAnnouncementStatus(ctx, app.Store(), req.PlanID)
	case "announcement.reconcile":
		if err := b.reconcileAnnouncements(ctx, app, time.Now().UTC()); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true}, nil
	default:
		return nil, fmt.Errorf("unknown lark management action %q", action)
	}
}

func (b *bridge) handleScheduleFire(ctx context.Context, app model.AppContext, fire model.ScheduleFire) error {
	if !b.groupMode() {
		return nil
	}
	var payload struct {
		Kind   string `json:"kind"`
		PlanID string `json:"plan_id,omitempty"`
	}
	if len(fire.Payload) > 0 {
		_ = json.Unmarshal(fire.Payload, &payload)
	}
	switch payload.Kind {
	case "announcement":
		return b.handleAnnouncementFire(ctx, app, fire, payload.PlanID)
	default:
		if err := b.reconcileGroupGenerations(ctx, app); err != nil {
			b.logger.Warnf("reconcile group generations: %v", err)
		}
		if _, err := b.reconcileGroupBatches(ctx, app, time.Now().UTC()); err != nil {
			b.logger.Warnf("reconcile group batches: %v", err)
		}
		return nil
	}
}

func (b *bridge) ensureGroupReconcileSchedule(ctx context.Context, app model.AppContext) {
	payload, _ := json.Marshal(map[string]string{"kind": "group.reconcile"})
	if _, err := app.Schedule(ctx, model.ScheduleRequest{
		Kind:        model.ScheduleKindInterval,
		Every:       groupReconcileTickInterval,
		Payload:     payload,
		OperationID: groupReconcileScheduleOpID,
	}); err != nil {
		b.logger.Warnf("register group reconcile schedule: %v", err)
	}
}
