package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	_ "time/tzdata"

	"github.com/arcadia/amg/pkg/model"
)

// Delivery protection constants. Core owns the sweep as one ordinary interval
// schedule on the persistent scheduler, so no delivery component runs its own
// loop: the scheduler claims the tick at most once, and the persistent batches
// are the business facts that reconcile whatever a claim could not guarantee.
const (
	// deliverySchedulerOwner is the internal App identity Core registers delivery
	// schedules under. It is never a catalog App, so no caller can bind or cancel it.
	deliverySchedulerOwner = "amg.core.delivery"
	deliverySweepOperation = "delivery-window-sweep"
	deliverySweepInterval  = time.Second
	deliverySweepLimit     = 100
	// deliverySummaryIDLimit bounds how many event ids one wake spells out inline.
	// The remainder keeps an explicit count and the window bounds, so the events are
	// always reachable through history pagination and never dropped silently.
	deliverySummaryIDLimit = 100
	// maxDeliveryWindowSeconds keeps a window inside one day, matching the daily
	// quiet-period model.
	maxDeliveryWindowSeconds = 24 * 60 * 60
)

const (
	deliveryCancelledReason = "订阅已取消或已禁用：该窗口不再唤醒（事件保留为红点）"
	deliveryEndedReason     = "归属会话已结束：该窗口不再唤醒（事件保留为红点）"
	deliveryQuietReason     = "免打扰时段内到期：不唤醒、不启动新会话，也不在时段结束后自动补发（事件保留为红点）"
	deliveryRecoveredReason = "重启恢复：该窗口含未完成索引的事件，原唤醒可能已交付，按至多一次不再补发（事件保留为红点）"
	deliveryExpiredReason   = "窗口内原始事件已过保留期：不唤醒"
)

// deliverySubscription is one matched subscription revision reduced to the facts
// a window batch needs. PolicyJSON is the frozen policy the batch stores, so a
// later revision can never change how an open window is judged.
type deliverySubscription struct {
	ID       string
	Revision int
	// Generation distinguishes a re-created subscription that reuses the same ID:
	// cancellation removes the revision history, so (ID, revision) alone would let
	// a new subscription inherit the blocked window of the one before it.
	Generation string
	Mode       string
	OwnerID    string
	AppID      string
	Notify     bool
	Policy     *model.DeliveryPolicy
	PolicyJSON string
}

// deliveryBatch is one persisted aggregation window.
type deliveryBatch struct {
	ID             string
	SubscriptionID string
	Revision       int
	Mode           string
	WindowKey      string
	State          string
	EventIDs       []string
	Policy         *model.DeliveryPolicy
	WindowStartsAt time.Time
	WindowEndsAt   time.Time
	TriggerID      string
	NotificationID string
	BlockedReason  string
}

// deliveryEventFact is one original event as a wake summary needs it.
type deliveryEventFact struct {
	ID           string
	AppID        string
	Type         string
	Channel      string
	Summary      model.Summary
	ReceivedAt   time.Time
	AudienceMode string
	AudienceKey  string
	ResourceID   string
}

// normalizeDeliveryPolicy validates one requested policy and canonicalizes what
// it stores: an invalid quiet period or a window outside the supported range is
// refused instead of being clamped, and "nothing stated" stays nil so the
// subscription keeps exactly its previous behavior.
func normalizeDeliveryPolicy(raw *model.DeliveryPolicy) (*model.DeliveryPolicy, error) {
	if raw == nil {
		return nil, nil
	}
	out := &model.DeliveryPolicy{}
	if raw.WindowSeconds < 0 || raw.WindowSeconds > maxDeliveryWindowSeconds {
		return nil, fmt.Errorf("%w: delivery-policy.window-seconds must be between 0 and %d, got %d",
			ErrInvalid, maxDeliveryWindowSeconds, raw.WindowSeconds)
	}
	out.WindowSeconds = raw.WindowSeconds
	if raw.DND != nil {
		start, err := parseDeliveryClock(raw.DND.Start)
		if err != nil {
			return nil, fmt.Errorf("%w: delivery-policy.dnd.start %q: %v", ErrInvalid, raw.DND.Start, err)
		}
		end, err := parseDeliveryClock(raw.DND.End)
		if err != nil {
			return nil, fmt.Errorf("%w: delivery-policy.dnd.end %q: %v", ErrInvalid, raw.DND.End, err)
		}
		if start == end {
			return nil, fmt.Errorf("%w: delivery-policy.dnd.start and delivery-policy.dnd.end must differ", ErrInvalid)
		}
		zone := strings.TrimSpace(raw.DND.TZ)
		if zone == "" {
			return nil, fmt.Errorf("%w: delivery-policy.dnd.tz is required and must name an IANA zone", ErrInvalid)
		}
		// "Local" resolves to whatever zone the host happens to run in, so two
		// gateways with identical configuration would judge the same window
		// differently after a move. Only an explicit IANA name is portable.
		if strings.EqualFold(zone, "Local") {
			return nil, fmt.Errorf("%w: delivery-policy.dnd.tz %q must name an explicit IANA zone, not the host-local zone", ErrInvalid, zone)
		}
		loc, err := time.LoadLocation(zone)
		if err != nil {
			return nil, fmt.Errorf("%w: delivery-policy.dnd.tz %q is not an IANA zone: %v", ErrInvalid, zone, err)
		}
		out.DND = &model.DNDWindow{
			Start: formatDeliveryClock(start),
			End:   formatDeliveryClock(end),
			TZ:    loc.String(),
		}
	}
	if out.WindowSeconds == 0 && out.DND == nil {
		return nil, nil
	}
	return out, nil
}

// parseDeliveryClock reads one wall-clock HH:MM value as minutes since midnight.
// Exactly two digits per field are required: a signed or padded variant such as
// "+1:00" or "-0:00" is a different string and is refused instead of reinterpreted.
func parseDeliveryClock(raw string) (int, error) {
	value := strings.TrimSpace(raw)
	if len(value) != 5 || value[2] != ':' {
		return 0, errors.New("must be HH:MM")
	}
	if !isClockDigits(value[0:2]) || !isClockDigits(value[3:5]) {
		return 0, errors.New("hour and minute must be two digits each")
	}
	hour := int(value[0]-'0')*10 + int(value[1]-'0')
	if hour > 23 {
		return 0, errors.New("hour must be two digits from 00 to 23")
	}
	minute := int(value[3]-'0')*10 + int(value[4]-'0')
	if minute > 59 {
		return 0, errors.New("minute must be two digits from 00 to 59")
	}
	return hour*60 + minute, nil
}

func isClockDigits(value string) bool {
	for _, ch := range value {
		if ch < '0' || ch > '9' {
			return false
		}
	}
	return true
}

// formatDeliveryClock renders minutes since midnight as canonical HH:MM.
func formatDeliveryClock(minutes int) string {
	return fmt.Sprintf("%02d:%02d", minutes/60, minutes%60)
}

// deliveryWindowed reports whether one policy aggregates wakes into a window.
func deliveryWindowed(policy *model.DeliveryPolicy) bool {
	return policy != nil && policy.WindowSeconds > 0
}

// deliveryQuiet reports whether one instant falls inside the policy's quiet
// period. The period is evaluated on the zone's wall clock, so a start after an
// end crosses midnight; the interval is half-open, so the end instant is awake.
func deliveryQuiet(policy *model.DeliveryPolicy, at time.Time) bool {
	if policy == nil || policy.DND == nil {
		return false
	}
	loc, err := time.LoadLocation(policy.DND.TZ)
	if err != nil {
		return false
	}
	local := at.In(loc)
	minute := local.Hour()*60 + local.Minute()
	start, err := parseDeliveryClock(policy.DND.Start)
	if err != nil {
		return false
	}
	end, err := parseDeliveryClock(policy.DND.End)
	if err != nil {
		return false
	}
	if start < end {
		return minute >= start && minute < end
	}
	return minute >= start || minute < end
}

// deliveryWindow maps one instant to the tumbling window it belongs to. Windows
// are aligned to the Unix epoch in UTC, so the same instant always maps to the
// same window, before and after a restart.
func deliveryWindow(receivedAt time.Time, window time.Duration) (time.Time, time.Time, string) {
	nanos := int64(window)
	index := receivedAt.UTC().UnixNano() / nanos
	start := time.Unix(0, index*nanos).UTC()
	return start, start.Add(window), strconv.FormatInt(index, 10)
}

// appendDeliveryEventTx adds one matching event to the window it belongs to and
// returns the batch id. Admissions are serialized by pipelineMu, so the
// read-modify-write of the collected ids cannot interleave with another append.
//
// A recovered admission - an event that was published before a crash but never
// indexed - is represented in its window but blocks the batch: the original
// wake may already have been handed over, and nothing here can prove it was not.
func appendDeliveryEventTx(ctx context.Context, tx *sql.Tx, sub deliverySubscription, event model.Event, recovery bool) (string, error) {
	if !deliveryWindowed(sub.Policy) {
		return "", nil
	}
	window := time.Duration(sub.Policy.WindowSeconds) * time.Second
	start, end, key := deliveryWindow(event.ReceivedAt, window)
	key = key + ":" + sub.Generation
	now := time.Now().UTC()

	var batchID, state, idsJSON string
	err := tx.QueryRowContext(ctx, `
		SELECT id, state, event_ids_json
		FROM delivery_batches
		WHERE subscription_id = ? AND revision = ? AND window_key = ?
	`, sub.ID, sub.Revision, key).Scan(&batchID, &state, &idsJSON)

	if errors.Is(err, sql.ErrNoRows) {
		batchID = generateID("dbat")
		initialState := model.DeliveryBatchCollecting
		reason := ""
		if recovery {
			initialState = model.DeliveryBatchBlocked
			reason = deliveryRecoveredReason
		}
		idsJSON, err = encodeDeliveryIDs([]string{event.ID})
		if err != nil {
			return "", err
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO delivery_batches
				(id, subscription_id, revision, mode, window_key, state, event_ids_json, policy_json,
				 window_starts_at, window_ends_at, blocked_reason, created_at, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		`, batchID, sub.ID, sub.Revision, sub.Mode, key, initialState, idsJSON, sub.PolicyJSON,
			start, end, reason, now, now); err != nil {
			return "", fmt.Errorf("failed to open delivery window: %w", err)
		}
		return batchID, nil
	}
	if err != nil {
		return "", fmt.Errorf("failed to read delivery window: %w", err)
	}

	var ids []string
	_ = json.Unmarshal([]byte(idsJSON), &ids)
	if !containsString(ids, event.ID) {
		ids = append(ids, event.ID)
	}
	idsJSON, err = encodeDeliveryIDs(ids)
	if err != nil {
		return "", err
	}
	if recovery {
		_, err = tx.ExecContext(ctx, `
			UPDATE delivery_batches
			SET event_ids_json = ?, state = ?, blocked_reason = ?, updated_at = ?
			WHERE id = ? AND state IN (?, ?)
		`, idsJSON, model.DeliveryBatchBlocked, deliveryRecoveredReason, now, batchID,
			model.DeliveryBatchCollecting, model.DeliveryBatchDue)
	} else {
		_, err = tx.ExecContext(ctx, `
			UPDATE delivery_batches SET event_ids_json = ?, updated_at = ?
			WHERE id = ? AND state = ?
		`, idsJSON, now, batchID, model.DeliveryBatchCollecting)
	}
	if err != nil {
		return "", fmt.Errorf("failed to extend delivery window: %w", err)
	}
	return batchID, nil
}

func encodeDeliveryIDs(ids []string) (string, error) {
	encoded, err := json.Marshal(ids)
	if err != nil {
		return "", fmt.Errorf("failed to encode collected event ids: %w", err)
	}
	return string(encoded), nil
}

// aggregateDeliverySummary builds the deterministic wake summary of one window.
// It never calls a model: the window bounds, the count and the collected event
// ids are the whole content.
func aggregateDeliverySummary(policy *model.DeliveryPolicy, start, end time.Time, events []deliveryEventFact) model.Summary {
	n := len(events)
	title := strings.TrimSpace(events[0].Summary.Title)
	if title == "" {
		title = events[0].AppID
	}
	if n > 1 {
		title = fmt.Sprintf("%s 等 %d 条事件", title, n)
	}
	ids, note := deliveryInlineIDs(events)
	body := fmt.Sprintf("汇总窗口 %d 秒（%s 至 %s）内 %d 条事件：%s%s",
		policy.WindowSeconds, start.Format(time.RFC3339), end.Format(time.RFC3339), n,
		strings.Join(ids, ", "), note)
	return model.Summary{Title: title, Body: body}
}

// deliveryInlineIDs lists what one wake spells out and how it names the rest.
func deliveryInlineIDs(events []deliveryEventFact) ([]string, string) {
	ids := make([]string, 0, len(events))
	for _, event := range events {
		ids = append(ids, event.ID)
	}
	if len(ids) <= deliverySummaryIDLimit {
		return ids, ""
	}
	return ids[:deliverySummaryIDLimit], fmt.Sprintf("；其余 %d 条（共 %d 条）按应用历史分页查看",
		len(ids)-deliverySummaryIDLimit, len(ids))
}

// aggregateDeliveryInstruction appends the deterministic window context to the
// frozen subscription instruction, so the launched session knows every event the
// wake stands for.
func aggregateDeliveryInstruction(instruction string, events []deliveryEventFact, start, end time.Time) string {
	ids, note := deliveryInlineIDs(events)
	return fmt.Sprintf("%s\n\n[AMG 汇总投递] 本窗口（%s 至 %s）合并了 %d 条事件，逐条用 amg_open 查看原始事件：%s%s",
		instruction, start.Format(time.RFC3339), end.Format(time.RFC3339), len(events),
		strings.Join(ids, ", "), note)
}

// registerDeliverySweep binds the delivery tick and makes sure exactly one sweep
// schedule exists. The tick is the only clock the windows have; a row left
// disabled by an earlier shutdown starts again here.
func (s *Service) registerDeliverySweep(ctx context.Context) error {
	sweepCtx := withCoreScope(ctx, deliverySchedulerOwner)
	if err := s.SetScheduleHandler(sweepCtx, func(fireCtx context.Context, _ ScheduleFire) {
		s.sweepDeliveryBatches(fireCtx)
	}); err != nil {
		return fmt.Errorf("failed to bind the delivery sweep: %w", err)
	}
	every := deliverySweepInterval
	if s.scheduleMinInterval > every {
		every = s.scheduleMinInterval
	}
	if _, err := s.Schedule(sweepCtx, ScheduleSpec{Kind: ScheduleKindInterval, Every: every}, deliverySweepOperation); err != nil {
		return fmt.Errorf("failed to register the delivery sweep schedule: %w", err)
	}
	if _, err := s.db.ExecContext(ctx, `
		UPDATE app_schedules SET enabled = 1, updated_at = ?
		WHERE owner_id = ? AND operation_id = ?
	`, time.Now().UTC(), deliverySchedulerOwner, deliverySweepOperation); err != nil {
		return fmt.Errorf("failed to re-arm the delivery sweep schedule: %w", err)
	}
	return nil
}

// handleDeliverySweep is the scheduler callback for one tick.
func (s *Service) sweepDeliveryBatches(ctx context.Context) {
	now := time.Now().UTC()
	ids, err := s.deliveryBatchIDs(ctx, `
		SELECT id FROM delivery_batches
		WHERE state IN (?, ?) AND window_ends_at <= ?
		ORDER BY window_ends_at
		LIMIT ?
	`, model.DeliveryBatchCollecting, model.DeliveryBatchDue, now, deliverySweepLimit)
	if err != nil {
		return
	}
	for _, id := range ids {
		s.dispatchDeliveryBatch(ctx, id)
	}
}

// reconcileDeliveryBatches finishes what a restart left owed: a batch claimed
// before the crash has no decision yet, and every window that ended while
// nothing was running is delivered once, with its original event ids.
func (s *Service) reconcileDeliveryBatches(ctx context.Context) {
	claimed, err := s.deliveryBatchIDs(ctx, `
		SELECT id FROM delivery_batches WHERE state = ? ORDER BY window_ends_at
	`, model.DeliveryBatchDispatching)
	if err == nil {
		for _, id := range claimed {
			s.finishDeliveryBatch(ctx, id)
		}
	}
	expired, err := s.deliveryBatchIDs(ctx, `
		SELECT id FROM delivery_batches
		WHERE state IN (?, ?) AND window_ends_at <= ?
		ORDER BY window_ends_at
	`, model.DeliveryBatchCollecting, model.DeliveryBatchDue, time.Now().UTC())
	if err != nil {
		return
	}
	for _, id := range expired {
		s.dispatchDeliveryBatch(ctx, id)
	}
}

// deliveryBatchIDs runs one read of batch ids. It never runs inside a
// transaction: the database is limited to one connection.
func (s *Service) deliveryBatchIDs(ctx context.Context, query string, args ...any) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// claimDeliveryBatch commits the claim of one expired window as its own fact, so
// a crash between the claim and the decision leaves a visible dispatching batch
// that startup reconciliation finishes. The claim is at most once, but it is not
// the business commit.
func (s *Service) claimDeliveryBatch(ctx context.Context, batchID string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false, ErrClosed
	}
	now := time.Now().UTC()
	result, err := s.db.ExecContext(ctx, `
		UPDATE delivery_batches SET state = ?, updated_at = ?
		WHERE id = ? AND state IN (?, ?) AND window_ends_at <= ?
	`, model.DeliveryBatchDispatching, now, batchID,
		model.DeliveryBatchCollecting, model.DeliveryBatchDue, now)
	if err != nil {
		return false, err
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, err
	}
	return affected > 0, nil
}

// dispatchDeliveryBatch claims one due window and records its single wake
// decision.
func (s *Service) dispatchDeliveryBatch(ctx context.Context, batchID string) {
	claimed, err := s.claimDeliveryBatch(ctx, batchID)
	if err != nil || !claimed {
		return
	}
	s.finishDeliveryBatch(ctx, batchID)
}

// finishDeliveryBatch decides one claimed batch in a single transaction: the
// facts it records and its terminal state commit together, so a repeated attempt
// can never wake twice.
func (s *Service) finishDeliveryBatch(ctx context.Context, batchID string) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		s.mu.Unlock()
		return
	}
	wake, err := s.finishDeliveryBatchTx(ctx, tx, batchID)
	if err != nil {
		_ = tx.Rollback()
		s.mu.Unlock()
		return
	}
	if err := tx.Commit(); err != nil {
		_ = tx.Rollback()
		s.mu.Unlock()
		return
	}
	s.mu.Unlock()
	if wake != nil {
		wake()
	}
}

func (s *Service) finishDeliveryBatchTx(ctx context.Context, tx *sql.Tx, batchID string) (func(), error) {
	batch, err := loadDeliveryBatchTx(ctx, tx, batchID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if batch.State != model.DeliveryBatchDispatching {
		return nil, nil
	}
	now := time.Now().UTC()

	var ownerID, appID, mode, subscriptionStatus string
	var enabledInt int
	err = tx.QueryRowContext(ctx, `
		SELECT owner_id, app_id, mode, enabled, status FROM subscriptions WHERE id = ?
	`, batch.SubscriptionID).Scan(&ownerID, &appID, &mode, &enabledInt, &subscriptionStatus)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, blockDeliveryBatchTx(ctx, tx, batchID, deliveryCancelledReason, now)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to read the subscription of batch %s: %w", batchID, err)
	}
	// A cancelled or consumed record is terminal: its open windows stay visibly
	// blocked instead of waking a plan that already ended. A disabled record does
	// the same, so re-enabling can never revive a collected window.
	if enabledInt == 0 || subscriptionStatus != model.SubscriptionStatusActive {
		return nil, blockDeliveryBatchTx(ctx, tx, batchID, deliveryCancelledReason, now)
	}
	if batch.Mode == model.SubscriptionModeInSession {
		var kind, status string
		err = tx.QueryRowContext(ctx, `SELECT kind, status FROM subscribers WHERE id = ?`, ownerID).Scan(&kind, &status)
		if errors.Is(err, sql.ErrNoRows) || (err == nil && kind != "session") {
			return nil, blockDeliveryBatchTx(ctx, tx, batchID, deliveryEndedReason, now)
		}
		if err != nil {
			return nil, fmt.Errorf("failed to read the owner of batch %s: %w", batchID, err)
		}
		if status == "ended" {
			return nil, blockDeliveryBatchTx(ctx, tx, batchID, deliveryEndedReason, now)
		}
	}

	var instruction, setupJSON, budgetJSON string
	var notifyInt int
	var resourceID string
	var sessionScoped bool
	err = tx.QueryRowContext(ctx, `
		SELECT instruction, COALESCE(setup_json, ''), COALESCE(budget_json, ''), notify, resource_id, session_scoped
		FROM subscription_revisions
		WHERE subscription_id = ? AND revision = ?
	`, batch.SubscriptionID, batch.Revision).Scan(&instruction, &setupJSON, &budgetJSON, &notifyInt, &resourceID, &sessionScoped)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, blockDeliveryBatchTx(ctx, tx, batchID, deliveryCancelledReason, now)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to read the revision of batch %s: %w", batchID, err)
	}

	// The quiet period is judged on the instant the window came due, not on when
	// this sweep noticed it, so a late tick can never turn a quiet window awake.
	if deliveryQuiet(batch.Policy, batch.WindowEndsAt) {
		if batch.Mode == model.SubscriptionModeNewSession {
			if err := s.recordDeliveryTriggerTx(ctx, tx, batch, ownerID, appID, instruction, setupJSON, notifyInt, TriggerStatusFailed, deliveryQuietReason, now); err != nil {
				return nil, err
			}
		}
		return nil, blockDeliveryBatchTx(ctx, tx, batchID, deliveryQuietReason, now)
	}

	events, err := deliveryBatchEventsTx(ctx, tx, batch.EventIDs)
	if err != nil {
		return nil, err
	}
	eligible := events[:0]
	for _, event := range events {
		if resourceSubscriptionMatches(model.Event{ResourceID: event.ResourceID, AudienceMode: event.AudienceMode, AudienceKey: event.AudienceKey}, resourceID, sessionScoped, ownerID) {
			eligible = append(eligible, event)
		}
	}
	events = eligible
	// A profile binding may land while a window is still collecting. The binding
	// removes the reader's EventState and notification for that Inbox, so the
	// aggregate that closes the window must not recreate either for an Event the
	// reader no longer authorizes: it drops those Events and blocks the window when
	// nothing authorized is left. The remaining Events keep aggregate order.
	events, err = audienceVisibleEventsTx(ctx, tx, ownerID, events)
	if err != nil {
		return nil, err
	}
	if len(events) == 0 {
		return nil, blockDeliveryBatchTx(ctx, tx, batchID, deliveryExpiredReason, now)
	}
	summary := aggregateDeliverySummary(batch.Policy, batch.WindowStartsAt, batch.WindowEndsAt, events)

	if batch.Mode == model.SubscriptionModeInSession {
		last := events[len(events)-1]
		summaryJSON, err := json.Marshal(summary)
		if err != nil {
			return nil, fmt.Errorf("failed to marshal the window summary: %w", err)
		}
		notif, err := insertNotificationTx(ctx, tx, ownerID, last.ID, last.AppID, string(summaryJSON), last.ReceivedAt, "")
		if err != nil {
			return nil, err
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE delivery_batches SET state = ?, notification_id = ?, updated_at = ? WHERE id = ?
		`, model.DeliveryBatchDispatched, notif.ID, now, batchID); err != nil {
			return nil, fmt.Errorf("failed to close delivery batch: %w", err)
		}
		// The closed window is one wake that carries every member of the batch,
		// so a real delivery receipts each event, not only the representative.
		eventIDs := make([]string, 0, len(events))
		for _, event := range events {
			eventIDs = append(eventIDs, event.ID)
		}
		// Queueing the frame is not delivery: the endpoint handler and the
		// long-poll each write the receipt for the generation they actually hand
		// the wake to, and cover every member, not only the representative.
		return func() {
			s.notifyWaiters(ownerID, &notif, eventIDs)
		}, nil
	}

	return s.dispatchBatchLaunchTx(ctx, tx, batch, ownerID, appID, instruction, setupJSON, budgetJSON, notifyInt, events, summary, now)
}

// dispatchBatchLaunchTx records the one creation request a new-session window
// owes: one trigger, one budget charge and at most one Runtime create.
func (s *Service) dispatchBatchLaunchTx(
	ctx context.Context,
	tx *sql.Tx,
	batch *deliveryBatch,
	ownerID, appID, instruction, setupJSON, budgetJSON string,
	notifyInt int,
	events []deliveryEventFact,
	summary model.Summary,
	now time.Time,
) (func(), error) {
	setup := model.NewSessionSetup{}
	if setupJSON != "" {
		_ = json.Unmarshal([]byte(setupJSON), &setup)
	}
	if err := s.verifyRuntimeTarget(setup); err != nil {
		if terr := s.recordDeliveryTriggerTx(ctx, tx, batch, ownerID, appID, instruction, setupJSON, notifyInt, TriggerStatusFailed, err.Error(), now); terr != nil {
			return nil, terr
		}
		return nil, blockDeliveryBatchTx(ctx, tx, batch.ID, err.Error(), now)
	}

	refusal, charge, budgetErr := consumeLaunchBudgetTx(ctx, tx, batch.SubscriptionID, budgetJSON)
	if budgetErr != nil {
		return nil, budgetErr
	}
	if refusal != "" {
		if terr := s.recordDeliveryTriggerTx(ctx, tx, batch, ownerID, appID, instruction, setupJSON, notifyInt, TriggerStatusFailed, refusal, now); terr != nil {
			return nil, terr
		}
		return nil, blockDeliveryBatchTx(ctx, tx, batch.ID, refusal, now)
	}

	var existingTrigger string
	err := tx.QueryRowContext(ctx, `SELECT id FROM triggers WHERE batch_id = ?`, batch.ID).Scan(&existingTrigger)
	switch {
	case err == nil && existingTrigger != "":
		// The facts of this window were already recorded; a repeated attempt
		// finalizes without issuing a second creation request.
		if _, err := tx.ExecContext(ctx, `
			UPDATE delivery_batches SET state = ?, trigger_id = ?, updated_at = ? WHERE id = ?
		`, model.DeliveryBatchDispatched, existingTrigger, now, batch.ID); err != nil {
			return nil, fmt.Errorf("failed to close delivery batch: %w", err)
		}
		return nil, nil
	case err != nil && !errors.Is(err, sql.ErrNoRows):
		return nil, fmt.Errorf("failed to read the trigger of batch %s: %w", batch.ID, err)
	}

	last := events[len(events)-1]
	settings := model.AgentSettings{
		Runtime:   setup.Runtime,
		Harness:   setup.Harness,
		Workspace: setup.Workspace,
		Args:      setup.Args,
	}
	settingsBytes, err := json.Marshal(settings)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal launch settings: %w", err)
	}
	summaryJSON, err := json.Marshal(summary)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal the window summary: %w", err)
	}
	batchInstruction := aggregateDeliveryInstruction(instruction, events, batch.WindowStartsAt, batch.WindowEndsAt)
	trgID := generateID("trg")
	reqID := generateID("rtreq")
	createdAt := now
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO triggers
			(id, event_id, rule_id, agent_id, settings_json, summary_json, instruction, status, error,
			 runtime, runtime_request_id, notify, batch_id, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, trgID, last.ID, batch.SubscriptionID, ownerID, string(settingsBytes), string(summaryJSON),
		batchInstruction, TriggerStatusLaunching, "", setup.Runtime, reqID, notifyInt, batch.ID, createdAt); err != nil {
		return nil, fmt.Errorf("failed to record the window trigger: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE delivery_batches SET state = ?, trigger_id = ?, updated_at = ? WHERE id = ?
	`, model.DeliveryBatchDispatched, trgID, now, batch.ID); err != nil {
		return nil, fmt.Errorf("failed to close delivery batch: %w", err)
	}

	task := runtimeTask{
		trigger: model.Trigger{
			ID:               trgID,
			EventID:          last.ID,
			SubscriptionID:   batch.SubscriptionID,
			AgentID:          ownerID,
			Runtime:          setup.Runtime,
			RuntimeRequestID: reqID,
			Settings:         settings,
			Summary:          summary,
			Instruction:      batchInstruction,
			Status:           TriggerStatusLaunching,
			CreatedAt:        createdAt,
		},
		req: model.RuntimeCreateRequest{
			RequestID:   reqID,
			TriggerID:   trgID,
			Runtime:     setup.Runtime,
			Harness:     setup.Harness,
			Workspace:   setup.Workspace,
			Args:        setup.Args,
			Instruction: batchInstruction,
			GatewayURL:  s.gatewayURL,
			Event: model.RuntimeEvent{
				ID:         last.ID,
				AppID:      last.AppID,
				ResourceID: last.ResourceID,
				Type:       last.Type,
				Channel:    last.Channel,
				Summary:    summary,
				ReceivedAt: last.ReceivedAt,
			},
		},
	}
	if charge != nil {
		task.charge = *charge
	}
	// The wake delivers this window's single creation request, so it takes that
	// delivery's credit itself: the window path has no admission to pre-register it.
	return func() { s.deliverWindowCreation(task) }, nil
}

// recordDeliveryTriggerTx records why a window started nothing on the same
// trigger surface a launch failure uses, so the reason is visible where the
// listener already looks.
func (s *Service) recordDeliveryTriggerTx(
	ctx context.Context,
	tx *sql.Tx,
	batch *deliveryBatch,
	ownerID, appID, instruction, setupJSON string,
	notifyInt int,
	status, reason string,
	now time.Time,
) error {
	var existing string
	err := tx.QueryRowContext(ctx, `SELECT id FROM triggers WHERE batch_id = ?`, batch.ID).Scan(&existing)
	if err == nil && existing != "" {
		return nil
	}
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("failed to read the trigger of batch %s: %w", batch.ID, err)
	}
	setup := model.NewSessionSetup{}
	if setupJSON != "" {
		_ = json.Unmarshal([]byte(setupJSON), &setup)
	}
	settings := model.AgentSettings{
		Runtime:   setup.Runtime,
		Harness:   setup.Harness,
		Workspace: setup.Workspace,
		Args:      setup.Args,
	}
	settingsBytes, err := json.Marshal(settings)
	if err != nil {
		return fmt.Errorf("failed to marshal launch settings: %w", err)
	}
	summaryJSON, err := json.Marshal(model.Summary{
		Title: fmt.Sprintf("汇总窗口未唤醒（%d 条事件）", len(batch.EventIDs)),
		Body:  reason,
	})
	if err != nil {
		return fmt.Errorf("failed to marshal the window summary: %w", err)
	}
	eventID := ""
	if len(batch.EventIDs) > 0 {
		eventID = batch.EventIDs[len(batch.EventIDs)-1]
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO triggers
			(id, event_id, rule_id, agent_id, settings_json, summary_json, instruction, status, error,
			 runtime, runtime_request_id, notify, batch_id, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, generateID("trg"), eventID, batch.SubscriptionID, ownerID, string(settingsBytes), string(summaryJSON),
		instruction, status, reason, setup.Runtime, "", notifyInt, batch.ID, now); err != nil {
		return fmt.Errorf("failed to record the blocked window trigger: %w", err)
	}
	return nil
}

func blockDeliveryBatchTx(ctx context.Context, tx *sql.Tx, batchID, reason string, now time.Time) error {
	_, err := tx.ExecContext(ctx, `
		UPDATE delivery_batches SET state = ?, blocked_reason = ?, updated_at = ? WHERE id = ?
	`, model.DeliveryBatchBlocked, reason, now, batchID)
	if err != nil {
		return fmt.Errorf("failed to block delivery batch: %w", err)
	}
	return nil
}

// loadDeliveryBatchTx reads one batch. Delivery policy JSON is decoded back into
// the frozen policy, so a dispatch never consults the subscription's current
// configuration.
func loadDeliveryBatchTx(ctx context.Context, tx *sql.Tx, batchID string) (*deliveryBatch, error) {
	var batch deliveryBatch
	var idsJSON, policyJSON, triggerID, notificationID sql.NullString
	var blockedReason string
	err := tx.QueryRowContext(ctx, `
		SELECT id, subscription_id, revision, mode, window_key, state, event_ids_json, policy_json,
		       window_starts_at, window_ends_at, trigger_id, notification_id, blocked_reason
		FROM delivery_batches WHERE id = ?
	`, batchID).Scan(&batch.ID, &batch.SubscriptionID, &batch.Revision, &batch.Mode, &batch.WindowKey,
		&batch.State, &idsJSON, &policyJSON, &batch.WindowStartsAt, &batch.WindowEndsAt,
		&triggerID, &notificationID, &blockedReason)
	if err != nil {
		return nil, err
	}
	_ = json.Unmarshal([]byte(idsJSON.String), &batch.EventIDs)
	_ = json.Unmarshal([]byte(policyJSON.String), &batch.Policy)
	// The stored policy was validated when it was frozen, but a hand-edited row
	// must not panic a sweep: an undecodable policy simply aggregates nothing.
	if batch.Policy == nil {
		batch.Policy = &model.DeliveryPolicy{}
	}
	batch.TriggerID = triggerID.String
	batch.NotificationID = notificationID.String
	batch.BlockedReason = blockedReason
	return &batch, nil
}

// deliveryBatchEventsTx loads the original events of one window in the order
// they were collected, so the wake summary is deterministic.
func deliveryBatchEventsTx(ctx context.Context, tx *sql.Tx, ids []string) ([]deliveryEventFact, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	placeholders := strings.TrimSuffix(strings.Repeat("?,", len(ids)), ",")
	args := make([]any, 0, len(ids))
	for _, id := range ids {
		args = append(args, id)
	}
	rows, err := tx.QueryContext(ctx, `
		SELECT id, app_id, type, COALESCE(channel, ''), summary_json, received_at, audience_mode, audience_key, resource_id
		FROM events WHERE id IN (`+placeholders+`)
	`, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to read window events: %w", err)
	}
	defer rows.Close()
	byID := make(map[string]deliveryEventFact, len(ids))
	for rows.Next() {
		var fact deliveryEventFact
		var summaryJSON string
		if err := rows.Scan(&fact.ID, &fact.AppID, &fact.Type, &fact.Channel, &summaryJSON, &fact.ReceivedAt, &fact.AudienceMode, &fact.AudienceKey, &fact.ResourceID); err != nil {
			return nil, fmt.Errorf("failed to scan window event: %w", err)
		}
		_ = json.Unmarshal([]byte(summaryJSON), &fact.Summary)
		byID[fact.ID] = fact
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("window event rows error: %w", err)
	}
	ordered := make([]deliveryEventFact, 0, len(ids))
	for _, id := range ids {
		if fact, ok := byID[id]; ok {
			ordered = append(ordered, fact)
		}
	}
	return ordered, nil
}

// blockSubscriptionDeliveryTx stops the open windows of one subscription without
// touching what was already dispatched. It runs in the same transaction that
// removes the subscription, so a cancelled subscription can never dispatch a
// window afterwards.
func blockSubscriptionDeliveryTx(ctx context.Context, tx *sql.Tx, subscriptionID, reason string, now time.Time) error {
	_, err := tx.ExecContext(ctx, `
		UPDATE delivery_batches
		SET state = ?, blocked_reason = ?, updated_at = ?
		WHERE subscription_id = ? AND state IN (?, ?, ?)
	`, model.DeliveryBatchBlocked, reason, now, subscriptionID,
		model.DeliveryBatchCollecting, model.DeliveryBatchDue, model.DeliveryBatchDispatching)
	if err != nil {
		return fmt.Errorf("failed to block delivery windows: %w", err)
	}
	return nil
}

// attachDeliverySummaries fills the read-only delivery state of a listing: the
// latest window of each subscription, what it collected and why it did not wake.
func (s *Service) attachDeliverySummaries(ctx context.Context, subs []model.Subscription) error {
	if len(subs) == 0 {
		return nil
	}
	placeholders := strings.TrimSuffix(strings.Repeat("?,", len(subs)), ",")
	args := make([]any, 0, len(subs))
	byID := make(map[string]*model.Subscription, len(subs))
	for i := range subs {
		args = append(args, subs[i].ID)
		byID[subs[i].ID] = &subs[i]
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT subscription_id, id, state, window_ends_at, event_ids_json, blocked_reason
		FROM delivery_batches
		WHERE subscription_id IN (`+placeholders+`)
		ORDER BY created_at DESC, id DESC
	`, args...)
	if err != nil {
		return fmt.Errorf("failed to read delivery state: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var subscriptionID string
		var summary model.DeliveryBatchSummary
		var idsJSON string
		if err := rows.Scan(&subscriptionID, &summary.ID, &summary.State, &summary.WindowEndsAt, &idsJSON, &summary.BlockedReason); err != nil {
			return fmt.Errorf("failed to scan delivery state: %w", err)
		}
		target, ok := byID[subscriptionID]
		if !ok || target.Delivery != nil {
			continue
		}
		var ids []string
		_ = json.Unmarshal([]byte(idsJSON), &ids)
		summary.EventCount = len(ids)
		target.Delivery = &summary
	}
	return rows.Err()
}

// deliveryBatchEventIDsTx returns the collected event ids of one window in
// collection order.
func deliveryBatchEventIDsTx(ctx context.Context, tx *sql.Tx, batchID string) ([]string, error) {
	var idsJSON string
	if err := tx.QueryRowContext(ctx, `SELECT event_ids_json FROM delivery_batches WHERE id = ?`, batchID).Scan(&idsJSON); err != nil {
		return nil, err
	}
	var ids []string
	if err := json.Unmarshal([]byte(idsJSON), &ids); err != nil {
		return nil, err
	}
	return ids, nil
}
