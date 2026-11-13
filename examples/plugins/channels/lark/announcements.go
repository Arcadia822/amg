package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/arcadia/amg/examples/plugins/channels/internal/channel"
	"github.com/arcadia/amg/pkg/model"

	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

const (
	announcementPlansDoc      = model.DocName("announcement.plans")
	announcementDeliveriesDoc = model.DocName("announcement.deliveries")

	AnnouncementStatusScheduled = "scheduled"
	AnnouncementStatusCancelled = "cancelled"
	AnnouncementStatusCompleted = "completed"
	AnnouncementStatusExpired   = "expired"
	AnnouncementStatusCollapsed = "collapsed"

	LatePolicyCollapseLatest = "skip_expired_collapse_latest"
	LatePolicyDeliverAll     = "deliver_all"

	DeliveryStatePending          = "pending"
	DeliveryStateSending          = "sending"
	DeliveryStateSent             = "sent"
	DeliveryStateSkippedNoConsent = "skipped_no_consent"
	DeliveryStateSkippedExpired   = "skipped_expired"
	DeliveryStateSkippedCollapsed = "skipped_collapsed"
	DeliveryStateDefinitelyUnsent = "definitely_unsent"
	DeliveryStateUnknown          = "unknown"
	DeliveryStateCancelled        = "cancelled"
)

type AnnouncementPlan struct {
	PlanID         string     `json:"plan_id"`
	Revision       uint64     `json:"revision"`
	ReleaseVersion string     `json:"release_version"`
	Title          string     `json:"title,omitempty"`
	Body           string     `json:"body"`
	BodyHash       string     `json:"body_hash"`
	TargetChats    []string   `json:"target_chats"`
	Timezone       string     `json:"timezone"`
	ScheduledLocal string     `json:"scheduled_local"`
	DueAtUTC       time.Time  `json:"due_at_utc"`
	ExpiresAtUTC   time.Time  `json:"expires_at_utc,omitempty"`
	LatePolicy     string     `json:"late_policy"`
	Status         string     `json:"status"`
	ScheduleID     string     `json:"schedule_id,omitempty"`
	OperationID    string     `json:"operation_id,omitempty"`
	CancelReason   string     `json:"cancel_reason,omitempty"`
	CancelledAt    *time.Time `json:"cancelled_at,omitempty"`
	CreatedAt      time.Time  `json:"created_at"`
	UpdatedAt      time.Time  `json:"updated_at"`
}

type AnnouncementDelivery struct {
	Key               string    `json:"key"`
	PlanID            string    `json:"plan_id"`
	Revision          uint64    `json:"revision"`
	DueAtUTC          time.Time `json:"due_at_utc"`
	ChatID            string    `json:"chat_id"`
	GroupResourceID   string    `json:"group_resource_id,omitempty"`
	UUID              string    `json:"uuid"`
	State             string    `json:"state"`
	ProviderMessageID string    `json:"provider_message_id,omitempty"`
	LastError         string    `json:"last_error,omitempty"`
	AttemptAt         time.Time `json:"attempt_at,omitempty"`
	UpdatedAt         time.Time `json:"updated_at"`
}

type announcementPlanDoc struct {
	Version int                          `json:"version"`
	Plans   map[string]*AnnouncementPlan `json:"plans"`
}

type announcementDeliveryDoc struct {
	Version    int                              `json:"version"`
	Deliveries map[string]*AnnouncementDelivery `json:"deliveries"`
}

type createAnnouncementRequest struct {
	PlanID         string   `json:"plan_id,omitempty"`
	ReleaseVersion string   `json:"release_version"`
	Title          string   `json:"title,omitempty"`
	Body           string   `json:"body"`
	TargetChats    []string `json:"target_chats"`
	Timezone       string   `json:"timezone"`
	ScheduledLocal string   `json:"scheduled_local"`
	ExpiresLocal   string   `json:"expires_local,omitempty"`
	LatePolicy     string   `json:"late_policy,omitempty"`
}

func resolveNamedZoneTime(timezone, raw string) (time.Time, error) {
	tz := strings.TrimSpace(timezone)
	if tz == "" {
		return time.Time{}, fmt.Errorf("timezone is required")
	}
	loc, err := time.LoadLocation(tz)
	if err != nil {
		return time.Time{}, fmt.Errorf("invalid timezone %q: %w", tz, err)
	}
	val := strings.TrimSpace(raw)
	if val == "" {
		return time.Time{}, fmt.Errorf("scheduled time is required")
	}
	if parsed, err := time.Parse(time.RFC3339Nano, val); err == nil {
		return parsed.UTC(), nil
	}
	for _, layout := range []string{"2006-01-02T15:04:05", "2006-01-02 15:04:05", "2006-01-02T15:04", "2006-01-02 15:04"} {
		if parsed, err := time.ParseInLocation(layout, val, loc); err == nil {
			return parsed.UTC(), nil
		}
	}
	return time.Time{}, fmt.Errorf("invalid local timestamp %q for timezone %s", val, tz)
}

func (b *bridge) loadAnnouncementPlans(ctx context.Context, store model.DocumentStore) (model.DocRevision, announcementPlanDoc, error) {
	rev, raw, err := store.Read(ctx, announcementPlansDoc)
	if err != nil {
		return rev, announcementPlanDoc{}, err
	}
	doc := announcementPlanDoc{Version: 1, Plans: map[string]*AnnouncementPlan{}}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &doc); err != nil {
			return rev, announcementPlanDoc{}, err
		}
		if doc.Plans == nil {
			doc.Plans = map[string]*AnnouncementPlan{}
		}
		if doc.Version == 0 {
			doc.Version = 1
		}
	}
	return rev, doc, nil
}

func (b *bridge) editAnnouncementPlans(ctx context.Context, store model.DocumentStore, edit func(*announcementPlanDoc) error) (announcementPlanDoc, error) {
	b.announceMu.Lock()
	defer b.announceMu.Unlock()
	for range 5 {
		rev, doc, err := b.loadAnnouncementPlans(ctx, store)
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
		if _, err := store.Commit(ctx, announcementPlansDoc, rev, raw); err == nil {
			return doc, nil
		} else if !errors.Is(err, model.ErrDocConflict) {
			return doc, err
		}
	}
	return announcementPlanDoc{}, fmt.Errorf("announcement plans changed during five commits")
}

func (b *bridge) loadAnnouncementDeliveries(ctx context.Context, store model.DocumentStore) (model.DocRevision, announcementDeliveryDoc, error) {
	rev, raw, err := store.Read(ctx, announcementDeliveriesDoc)
	if err != nil {
		return rev, announcementDeliveryDoc{}, err
	}
	doc := announcementDeliveryDoc{Version: 1, Deliveries: map[string]*AnnouncementDelivery{}}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &doc); err != nil {
			return rev, announcementDeliveryDoc{}, err
		}
		if doc.Deliveries == nil {
			doc.Deliveries = map[string]*AnnouncementDelivery{}
		}
		if doc.Version == 0 {
			doc.Version = 1
		}
	}
	return rev, doc, nil
}

func (b *bridge) editAnnouncementDeliveries(ctx context.Context, store model.DocumentStore, edit func(*announcementDeliveryDoc) error) (announcementDeliveryDoc, error) {
	b.announceMu.Lock()
	defer b.announceMu.Unlock()
	for range 5 {
		rev, doc, err := b.loadAnnouncementDeliveries(ctx, store)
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
		if _, err := store.Commit(ctx, announcementDeliveriesDoc, rev, raw); err == nil {
			return doc, nil
		} else if !errors.Is(err, model.ErrDocConflict) {
			return doc, err
		}
	}
	return announcementDeliveryDoc{}, fmt.Errorf("announcement deliveries changed during five commits")
}

func announcementDeliveryKey(planID string, rev uint64, due time.Time, chatID string) string {
	return fmt.Sprintf("%s|%d|%s|%s", planID, rev, due.UTC().Format(time.RFC3339Nano), chatID)
}

func announcementProviderUUID(planID string, rev uint64, due time.Time, chatID string) string {
	sum := sha256.Sum256([]byte("ann|" + announcementDeliveryKey(planID, rev, due, chatID)))
	// "ann-" (4) + 44 hex chars = 48 chars (<= 50 platform limit).
	return "ann-" + hex.EncodeToString(sum[:])[:44]
}

func (b *bridge) createAnnouncementPlan(ctx context.Context, app model.AppContext, req createAnnouncementRequest) (*AnnouncementPlan, error) {
	release := strings.TrimSpace(req.ReleaseVersion)
	body := strings.TrimSpace(req.Body)
	if release == "" || body == "" || len(req.TargetChats) == 0 {
		return nil, fmt.Errorf("release_version, body, and target_chats are required")
	}
	dueUTC, err := resolveNamedZoneTime(req.Timezone, req.ScheduledLocal)
	if err != nil {
		return nil, err
	}
	var expiresUTC time.Time
	if strings.TrimSpace(req.ExpiresLocal) != "" {
		expiresUTC, err = resolveNamedZoneTime(req.Timezone, req.ExpiresLocal)
		if err != nil {
			return nil, fmt.Errorf("expires_local: %w", err)
		}
	}
	latePolicy := strings.TrimSpace(req.LatePolicy)
	if latePolicy == "" {
		latePolicy = LatePolicyCollapseLatest
	}
	if latePolicy != LatePolicyCollapseLatest && latePolicy != LatePolicyDeliverAll {
		return nil, fmt.Errorf("invalid late_policy %q", latePolicy)
	}

	planID := strings.TrimSpace(req.PlanID)
	if planID == "" {
		sum := sha256.Sum256([]byte(release + "|" + body + "|" + dueUTC.Format(time.RFC3339Nano)))
		planID = "ann_" + hex.EncodeToString(sum[:])[:16]
	}
	targets := dedupStrings(req.TargetChats)
	bodyHash := bodyDigest(body)
	now := time.Now().UTC()

	var created *AnnouncementPlan
	_, err = b.editAnnouncementPlans(ctx, app.Store(), func(doc *announcementPlanDoc) error {
		rev := uint64(1)
		if prev := doc.Plans[planID]; prev != nil {
			if prev.BodyHash == bodyHash && prev.DueAtUTC.Equal(dueUTC) && prev.Status == AnnouncementStatusScheduled {
				cp := *prev
				created = &cp
				return nil
			}
			rev = prev.Revision + 1
		}
		opID := fmt.Sprintf("ann.%s.r%d", planID, rev)
		p := &AnnouncementPlan{
			PlanID:         planID,
			Revision:       rev,
			ReleaseVersion: release,
			Title:          strings.TrimSpace(req.Title),
			Body:           body,
			BodyHash:       bodyHash,
			TargetChats:    targets,
			Timezone:       strings.TrimSpace(req.Timezone),
			ScheduledLocal: strings.TrimSpace(req.ScheduledLocal),
			DueAtUTC:       dueUTC,
			ExpiresAtUTC:   expiresUTC,
			LatePolicy:     latePolicy,
			Status:         AnnouncementStatusScheduled,
			OperationID:    opID,
			CreatedAt:      now,
			UpdatedAt:      now,
		}
		doc.Plans[planID] = p
		cp := *p
		created = &cp
		return nil
	})
	if err != nil {
		return nil, err
	}

	payload, _ := json.Marshal(map[string]any{
		"kind":     "announcement",
		"plan_id":  created.PlanID,
		"revision": created.Revision,
	})
	receipt, schedErr := app.Schedule(ctx, model.ScheduleRequest{
		Kind:        model.ScheduleKindAt,
		At:          created.DueAtUTC,
		Payload:     payload,
		OperationID: created.OperationID,
	})
	if schedErr != nil {
		return nil, fmt.Errorf("schedule announcement %s: %w", created.PlanID, schedErr)
	}

	_, err = b.editAnnouncementPlans(ctx, app.Store(), func(doc *announcementPlanDoc) error {
		p := doc.Plans[created.PlanID]
		if p != nil && p.Revision == created.Revision {
			p.ScheduleID = receipt.ID
			p.UpdatedAt = time.Now().UTC()
			cp := *p
			created = &cp
		}
		return nil
	})
	return created, err
}

func (b *bridge) cancelAnnouncementPlan(ctx context.Context, app model.AppContext, planID, reason string) (*AnnouncementPlan, error) {
	planID = strings.TrimSpace(planID)
	if planID == "" {
		return nil, fmt.Errorf("plan_id is required")
	}
	now := time.Now().UTC()
	var cancelled *AnnouncementPlan
	var scheduleID string
	_, err := b.editAnnouncementPlans(ctx, app.Store(), func(doc *announcementPlanDoc) error {
		p := doc.Plans[planID]
		if p == nil {
			return fmt.Errorf("announcement plan %q not found", planID)
		}
		scheduleID = p.ScheduleID
		if p.Status != AnnouncementStatusCancelled {
			p.Status = AnnouncementStatusCancelled
			p.CancelReason = strings.TrimSpace(reason)
			p.CancelledAt = &now
			p.UpdatedAt = now
		}
		cp := *p
		cancelled = &cp
		return nil
	})
	if err != nil {
		return nil, err
	}
	if scheduleID != "" {
		if err := app.CancelSchedule(ctx, scheduleID); err != nil && !errors.Is(err, model.ErrScheduleAbsent) {
			return nil, fmt.Errorf("cancel schedule %s: %w", scheduleID, err)
		}
	}
	_, _ = b.editAnnouncementDeliveries(ctx, app.Store(), func(doc *announcementDeliveryDoc) error {
		for _, d := range doc.Deliveries {
			if d.PlanID == planID && d.State == DeliveryStatePending {
				d.State = DeliveryStateCancelled
				d.UpdatedAt = now
			}
		}
		return nil
	})
	return cancelled, nil
}

func (b *bridge) getAnnouncementStatus(ctx context.Context, store model.DocumentStore, planID string) (any, error) {
	_, plans, err := b.loadAnnouncementPlans(ctx, store)
	if err != nil {
		return nil, err
	}
	_, deliveries, err := b.loadAnnouncementDeliveries(ctx, store)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(planID) == "" {
		return map[string]any{"plans": plans.Plans, "deliveries": deliveries.Deliveries}, nil
	}
	plan := plans.Plans[strings.TrimSpace(planID)]
	if plan == nil {
		return nil, fmt.Errorf("announcement plan %q not found", planID)
	}
	matched := []*AnnouncementDelivery{}
	for _, d := range deliveries.Deliveries {
		if d.PlanID == plan.PlanID {
			matched = append(matched, d)
		}
	}
	return map[string]any{"plan": plan, "deliveries": matched}, nil
}

func (b *bridge) handleAnnouncementFire(ctx context.Context, app model.AppContext, fire model.ScheduleFire, planID string) error {
	now := time.Now().UTC()
	if fire.DueAt.After(now) {
		now = fire.DueAt.UTC()
	}
	return b.reconcileAnnouncements(ctx, app, now)
}

func (b *bridge) reconcileAnnouncements(ctx context.Context, app model.AppContext, now time.Time) error {
	b.announceRunMu.Lock()
	defer b.announceRunMu.Unlock()

	_, planDoc, err := b.loadAnnouncementPlans(ctx, app.Store())
	if err != nil || len(planDoc.Plans) == 0 {
		return err
	}

	var dueEligible []*AnnouncementPlan
	var expiredIDs []string
	for _, p := range planDoc.Plans {
		if p.Status != AnnouncementStatusScheduled {
			continue
		}
		if p.DueAtUTC.After(now) {
			continue
		}
		if !p.ExpiresAtUTC.IsZero() && now.After(p.ExpiresAtUTC) {
			expiredIDs = append(expiredIDs, p.PlanID)
			continue
		}
		cp := *p
		dueEligible = append(dueEligible, &cp)
	}

	if len(expiredIDs) > 0 {
		_, _ = b.editAnnouncementPlans(ctx, app.Store(), func(doc *announcementPlanDoc) error {
			for _, id := range expiredIDs {
				if p := doc.Plans[id]; p != nil && p.Status == AnnouncementStatusScheduled {
					p.Status = AnnouncementStatusExpired
					p.UpdatedAt = now
				}
			}
			return nil
		})
		for _, id := range expiredIDs {
			b.recordSkippedAnnouncement(ctx, app.Store(), planDoc.Plans[id], DeliveryStateSkippedExpired, "announcement expired before delivery", now)
		}
	}

	if len(dueEligible) == 0 {
		return nil
	}

	sort.Slice(dueEligible, func(i, j int) bool {
		if dueEligible[i].DueAtUTC.Equal(dueEligible[j].DueAtUTC) {
			return dueEligible[i].CreatedAt.Before(dueEligible[j].CreatedAt)
		}
		return dueEligible[i].DueAtUTC.Before(dueEligible[j].DueAtUTC)
	})

	// Collapse accumulated backlog to the newest eligible release unless deliver_all is explicitly configured.
	var toExecute []*AnnouncementPlan
	newestIdx := len(dueEligible) - 1
	for i, p := range dueEligible {
		if i < newestIdx && p.LatePolicy != LatePolicyDeliverAll {
			_, _ = b.editAnnouncementPlans(ctx, app.Store(), func(doc *announcementPlanDoc) error {
				if cur := doc.Plans[p.PlanID]; cur != nil && cur.Status == AnnouncementStatusScheduled {
					cur.Status = AnnouncementStatusCollapsed
					cur.UpdatedAt = now
				}
				return nil
			})
			b.recordSkippedAnnouncement(ctx, app.Store(), p, DeliveryStateSkippedCollapsed, "collapsed to newer eligible release", now)
			continue
		}
		toExecute = append(toExecute, p)
	}

	for _, plan := range toExecute {
		if err := b.executeAnnouncementPlan(ctx, app, plan, now); err != nil {
			b.logger.Warnf("execute announcement plan %s: %v", plan.PlanID, err)
		}
	}
	return nil
}

func (b *bridge) recordSkippedAnnouncement(ctx context.Context, store model.DocumentStore, plan *AnnouncementPlan, state, reason string, now time.Time) {
	if plan == nil {
		return
	}
	_, _ = b.editAnnouncementDeliveries(ctx, store, func(doc *announcementDeliveryDoc) error {
		for _, chatID := range plan.TargetChats {
			key := announcementDeliveryKey(plan.PlanID, plan.Revision, plan.DueAtUTC, chatID)
			if existing := doc.Deliveries[key]; existing != nil && existing.State == DeliveryStateSent {
				continue
			}
			doc.Deliveries[key] = &AnnouncementDelivery{
				Key:       key,
				PlanID:    plan.PlanID,
				Revision:  plan.Revision,
				DueAtUTC:  plan.DueAtUTC,
				ChatID:    chatID,
				UUID:      announcementProviderUUID(plan.PlanID, plan.Revision, plan.DueAtUTC, chatID),
				State:     state,
				LastError: reason,
				UpdatedAt: now,
			}
		}
		return nil
	})
}

func (b *bridge) executeAnnouncementPlan(ctx context.Context, app model.AppContext, plan *AnnouncementPlan, now time.Time) error {
	renderedText := plan.Body
	if strings.TrimSpace(plan.Title) != "" {
		renderedText = fmt.Sprintf("[%s] %s\n\n%s", plan.ReleaseVersion, plan.Title, plan.Body)
	}
	for i, chatID := range plan.TargetChats {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// Re-check plan cancellation/expiry and group consent immediately before each target send.
		_, planDoc, err := b.loadAnnouncementPlans(ctx, app.Store())
		if err != nil {
			return err
		}
		curPlan := planDoc.Plans[plan.PlanID]
		if curPlan == nil || curPlan.Status == AnnouncementStatusCancelled || curPlan.Revision != plan.Revision {
			b.recordSkippedAnnouncement(ctx, app.Store(), plan, DeliveryStateCancelled, "cancelled before send", time.Now().UTC())
			return nil
		}
		if !curPlan.ExpiresAtUTC.IsZero() && time.Now().UTC().After(curPlan.ExpiresAtUTC) {
			_, _ = b.editAnnouncementPlans(ctx, app.Store(), func(d *announcementPlanDoc) error {
				if p := d.Plans[plan.PlanID]; p != nil && p.Status == AnnouncementStatusScheduled {
					p.Status = AnnouncementStatusExpired
					p.UpdatedAt = time.Now().UTC()
				}
				return nil
			})
			b.recordSkippedAnnouncement(ctx, app.Store(), plan, DeliveryStateSkippedExpired, "expired during fan-out", time.Now().UTC())
			return nil
		}

		_, bindDoc, err := b.loadGroupBindings(ctx, app.Store())
		if err != nil {
			return err
		}
		binding := bindDoc.Bindings[chatID]
		key := announcementDeliveryKey(plan.PlanID, plan.Revision, plan.DueAtUTC, chatID)
		uuid := announcementProviderUUID(plan.PlanID, plan.Revision, plan.DueAtUTC, chatID)

		if binding == nil || !binding.isActive() || !binding.AnnouncementConsent {
			_, _ = b.editAnnouncementDeliveries(ctx, app.Store(), func(d *announcementDeliveryDoc) error {
				if existing := d.Deliveries[key]; existing != nil && existing.State == DeliveryStateSent {
					return nil
				}
				reason := "group has no announcement consent"
				resID := ""
				if binding == nil {
					reason = "group is not registered"
				} else {
					resID = binding.ResourceID
					if !binding.isActive() {
						reason = fmt.Sprintf("group binding state is %s", binding.State)
					}
				}
				d.Deliveries[key] = &AnnouncementDelivery{
					Key:             key,
					PlanID:          plan.PlanID,
					Revision:        plan.Revision,
					DueAtUTC:        plan.DueAtUTC,
					ChatID:          chatID,
					GroupResourceID: resID,
					UUID:            uuid,
					State:           DeliveryStateSkippedNoConsent,
					LastError:       reason,
					UpdatedAt:       time.Now().UTC(),
				}
				return nil
			})
			continue
		}

		var proceed bool
		_, err = b.editAnnouncementDeliveries(ctx, app.Store(), func(d *announcementDeliveryDoc) error {
			existing := d.Deliveries[key]
			if existing != nil {
				switch existing.State {
				case DeliveryStateSent, DeliveryStateUnknown, DeliveryStateCancelled, DeliveryStateSkippedExpired, DeliveryStateSkippedCollapsed:
					return nil
				case DeliveryStateSending:
					existing.State = DeliveryStateUnknown
					existing.LastError = "interrupted mid-send; outcome unknown"
					existing.UpdatedAt = time.Now().UTC()
					return nil
				case DeliveryStateDefinitelyUnsent:
					if !existing.AttemptAt.IsZero() && time.Since(existing.AttemptAt) >= providerUUIDWindow {
						return nil
					}
				}
			}
			d.Deliveries[key] = &AnnouncementDelivery{
				Key:             key,
				PlanID:          plan.PlanID,
				Revision:        plan.Revision,
				DueAtUTC:        plan.DueAtUTC,
				ChatID:          chatID,
				GroupResourceID: binding.ResourceID,
				UUID:            uuid,
				State:           DeliveryStateSending,
				AttemptAt:       time.Now().UTC(),
				UpdatedAt:       time.Now().UTC(),
			}
			proceed = true
			return nil
		})
		if err != nil || !proceed {
			continue
		}

		if i > 0 && b.announceFanOutDelay > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(b.announceFanOutDelay):
			}
		}

		token, tokErr := b.tokens.get(ctx)
		if tokErr != nil {
			_, _ = b.editAnnouncementDeliveries(ctx, app.Store(), func(d *announcementDeliveryDoc) error {
				if rec := d.Deliveries[key]; rec != nil {
					rec.State = DeliveryStateDefinitelyUnsent
					rec.LastError = "credential unavailable: " + tokErr.Error()
					rec.UpdatedAt = time.Now().UTC()
				}
				return nil
			})
			continue
		}

		sendCtx, cancel := context.WithTimeout(ctx, sendBudget)
		resp, sendErr := b.api.Im.Message.Create(sendCtx,
			larkim.NewCreateMessageReqBuilder().
				ReceiveIdType("chat_id").
				Body(larkim.NewCreateMessageReqBodyBuilder().
					ReceiveId(chatID).
					MsgType(msgTypeText).
					Content(textMessageContent(renderedText)).
					Uuid(uuid).
					Build()).
				Build(),
			tenantTokenOption(token),
		)
		cancel()

		var result sendResult
		switch {
		case sendErr != nil:
			result = failedSend(sendErr)
		case resp == nil || resp.ApiResp == nil:
			result = unreadableSend("create")
		default:
			result = classifyAnswer(resp.StatusCode, resp.CodeError.Code, resp.CodeError.Msg,
				messageIDOf(resp.Data), createdChatIDOf(resp.Data))
			if tokenRejectedCodes[result.facts.BusinessCode] {
				b.tokens.invalidate()
			}
		}
		verdict := channel.Judge(result.facts)
		_, _ = b.editAnnouncementDeliveries(ctx, app.Store(), func(d *announcementDeliveryDoc) error {
			rec := d.Deliveries[key]
			if rec == nil {
				return nil
			}
			rec.UpdatedAt = time.Now().UTC()
			switch verdict {
			case channel.OutcomeSent:
				rec.State = DeliveryStateSent
				rec.ProviderMessageID = result.messageID
				rec.LastError = ""
			case channel.OutcomeRefused:
				rec.State = DeliveryStateDefinitelyUnsent
				rec.LastError = result.detail
			default:
				rec.State = DeliveryStateUnknown
				rec.LastError = result.detail
			}
			return nil
		})
	}

	_, _ = b.editAnnouncementPlans(ctx, app.Store(), func(d *announcementPlanDoc) error {
		if p := d.Plans[plan.PlanID]; p != nil && p.Status == AnnouncementStatusScheduled && p.Revision == plan.Revision {
			p.Status = AnnouncementStatusCompleted
			p.UpdatedAt = time.Now().UTC()
		}
		return nil
	})
	return nil
}

func dedupStrings(in []string) []string {
	seen := make(map[string]bool, len(in))
	out := make([]string, 0, len(in))
	for _, s := range in {
		s = strings.TrimSpace(s)
		if s == "" || seen[s] {
			continue
		}
		seen[s] = true
		out = append(out, s)
	}
	return out
}
