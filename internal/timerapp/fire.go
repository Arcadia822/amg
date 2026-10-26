package timerapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/arcadia/amg/internal/model"
)

// eventFormat stamps the fired event's data.
const eventFormat = "amg.timer.v1"

// firedEnvelope is what a due occurrence publishes. Data carries the caller's
// payload byte for byte, so a large integer survives the round trip exactly.
type firedEnvelope struct {
	Format       string          `json:"format"`
	TimerID      string          `json:"timer_id"`
	Kind         string          `json:"kind"`
	ScheduledDue string          `json:"scheduled_due"`
	FiredAt      string          `json:"fired_at"`
	Late         bool            `json:"late"`
	Note         string          `json:"note,omitempty"`
	Data         json.RawMessage `json:"data,omitempty"`
}

// dedupKey is the occurrence identity: the same timer due at the same instant is
// the same event, whether it was published by the due handler or by recovery.
func dedupKey(timerID string, due time.Time) string {
	return EventType + ":" + timerID + ":" + due.UTC().Format(time.RFC3339Nano)
}

// handleFire is the scheduler callback. Delivery is at most once, so the handler
// commits the occurrence before publishing and leaves a failed publish pending
// for the next reconciliation instead of assuming a redelivery.
func (a *App) handleFire(ctx context.Context, fire model.ScheduleFire) {
	record := a.recordForFire(ctx, fire)
	if record == nil {
		return
	}
	if record.Fire.State == firePending && record.Fire.DueAt.Before(fire.DueAt) {
		_ = a.deliverDue(ctx, record.ID, record.Fire.DueAt, record.Fire.Late)
		record = a.recordByID(ctx, record.ID)
		if record == nil {
			return
		}
	}
	_ = a.deliverDue(ctx, record.ID, fire.DueAt, fire.Late)
}

// deliverDue commits one occurrence as pending, publishes it under the stable
// dedup key and then commits it as confirmed. A failure at any point leaves the
// pending fact behind, which is what recovery resends.
func (a *App) deliverDue(ctx context.Context, timerID string, due time.Time, late bool) error {
	now := time.Now().UTC()
	var record *Record
	proceed := false
	if _, err := a.transact(ctx, func(doc *document) (bool, error) {
		current := findTimer(doc, timerID)
		if current == nil {
			return false, fmt.Errorf("%w: timer %s is no longer stored", ErrNotFound, timerID)
		}
		snapshot := *current
		record = &snapshot
		switch {
		case current.Fire.State == fireConfirmed && !current.Fire.DueAt.Before(due):
			// This occurrence is already committed.
			return false, nil
		case current.Fire.State == firePending && !current.Fire.DueAt.Equal(due):
			// A different occurrence is pending; never overwrite that fact.
			return false, nil
		case current.Fire.State == firePending:
			proceed = true
			return false, nil
		}
		current.Fire = Fire{DueAt: due.UTC(), FiredAt: now, Late: late, State: firePending}
		current.UpdatedAt = now
		current.Rev++
		proceed = true
		return true, nil
	}); err != nil {
		return err
	}
	if !proceed {
		return nil
	}

	envelope, err := json.Marshal(firedEnvelope{
		Format:       eventFormat,
		TimerID:      record.ID,
		Kind:         string(record.Kind),
		ScheduledDue: due.UTC().Format(time.RFC3339Nano),
		FiredAt:      now.Format(time.RFC3339Nano),
		Late:         late,
		Note:         record.Note,
		Data:         record.Data,
	})
	if err != nil {
		a.recordFireError(ctx, timerID, due, "encode: "+err.Error())
		return err
	}
	scope, err := a.boundScope()
	if err != nil {
		a.recordFireError(ctx, timerID, due, "publish: "+err.Error())
		return err
	}
	if _, err := scope.Publish(ctx, model.Event{
		Type:       EventType,
		OccurredAt: due.UTC(),
		DedupKey:   dedupKey(record.ID, due),
		Data:       envelope,
		Summary:    model.Summary{Title: summaryTitle(record), Body: summaryBody(record, due)},
	}); err != nil {
		a.recordFireError(ctx, timerID, due, "publish: "+err.Error())
		return err
	}

	next, advanceErr := a.nextOccurrence(ctx, record, due)
	confirmedAt := time.Now().UTC()
	_, err = a.transact(ctx, func(doc *document) (bool, error) {
		current := findTimer(doc, timerID)
		if current == nil {
			return false, nil
		}
		if current.Fire.State != firePending || !current.Fire.DueAt.Equal(due) {
			return false, nil
		}
		current.Fire.State = fireConfirmed
		current.Fire.LastError = ""
		current.UpdatedAt = confirmedAt
		if !next.IsZero() {
			current.DueAt = next.UTC()
		}
		if current.Kind == model.ScheduleKindAt && current.Status != StatusCancelled {
			current.Status = StatusFired
			current.TerminalAt = confirmedAt
		}
		if advanceErr != nil {
			current.Prepare.LastError = "advance: " + advanceErr.Error()
		}
		current.Rev++
		return true, nil
	})
	return err
}

// nextOccurrence asks the scheduler what it will claim next. Only a registration
// with a transport operation id can be replayed; without one the schedule was
// deliberately non-idempotent and the Timer keeps its own arithmetic for
// intervals instead of arming a second schedule.
func (a *App) nextOccurrence(ctx context.Context, record *Record, due time.Time) (time.Time, error) {
	if record.Kind == model.ScheduleKindAt {
		return time.Time{}, nil
	}
	if record.Prepare.OperationID != "" {
		scope, err := a.boundScope()
		if err != nil {
			return time.Time{}, err
		}
		receipt, err := scope.Schedule(ctx, scheduleRequestFor(record))
		if err != nil {
			return time.Time{}, err
		}
		return receipt.NextFireAt.UTC(), nil
	}
	if record.Kind == model.ScheduleKindInterval && record.Spec.Every > 0 {
		return advanceInterval(due, record.Spec.Every, time.Now().UTC()), nil
	}
	return time.Time{}, errors.New("the timer has no operation identity to reconcile")
}

func advanceInterval(dueAt time.Time, every time.Duration, now time.Time) time.Time {
	next := dueAt.Add(every)
	if next.After(now) {
		return next
	}
	missed := now.Sub(dueAt)/every + 1
	return dueAt.Add(missed * every)
}

func scheduleRequestFor(record *Record) model.ScheduleRequest {
	return model.ScheduleRequest{
		Kind:        record.Kind,
		At:          record.Spec.At,
		In:          record.Spec.In,
		Every:       record.Spec.Every,
		Cron:        record.Spec.Cron,
		Payload:     payloadFor(record.ID),
		OperationID: record.Prepare.OperationID,
	}
}

// Recover reconciles the durable timers against the scheduler after a restart.
// The scheduler's claim proves only that an occurrence was handed over, so a
// fire claimed just before a crash is not redelivered: where the scheduler has
// already moved past the Timer's next due, the Timer itself publishes that one
// late occurrence. Missed occurrences collapse into one, and an unknown schedule
// is never matched by guessing.
func (a *App) Recover(ctx context.Context) error {
	var records []*Record
	if _, err := a.transact(ctx, func(doc *document) (bool, error) {
		for _, record := range doc.Timers {
			snapshot := *record
			records = append(records, &snapshot)
		}
		return false, nil
	}); err != nil {
		return err
	}
	for _, record := range records {
		if err := a.reconcile(ctx, record); err != nil {
			return err
		}
	}
	return nil
}

func (a *App) reconcile(ctx context.Context, record *Record) error {
	if record.Status == StatusPreparing {
		// Only the original caller's retry may finish a preparation: the
		// background scope cannot create a subscription on someone's behalf.
		return nil
	}
	if record.Status == StatusCancelled || record.Status == StatusFired {
		if record.Fire.State == firePending {
			return a.deliverDue(ctx, record.ID, record.Fire.DueAt, record.Fire.Late)
		}
		return nil
	}
	if record.Fire.State == firePending {
		if err := a.deliverDue(ctx, record.ID, record.Fire.DueAt, record.Fire.Late); err != nil {
			return err
		}
		refreshed := a.recordByID(ctx, record.ID)
		if refreshed == nil {
			return nil
		}
		record = refreshed
	}
	if record.Kind == model.ScheduleKindAt {
		if record.DueAt.IsZero() || record.DueAt.After(time.Now().UTC()) || confirmedDue(record, record.DueAt) {
			return nil
		}
		return a.deliverDue(ctx, record.ID, record.DueAt, record.DueAt.Before(a.startedAt))
	}
	next, known := a.scheduledNext(ctx, record)
	if !known {
		return nil
	}
	switch {
	case next.After(record.DueAt):
		if confirmedDue(record, record.DueAt) {
			return a.advanceDue(ctx, record.ID, next)
		}
		// The scheduler claimed this occurrence and will not call again; the
		// Timer publishes it here, once, however many periods were missed.
		if err := a.deliverDue(ctx, record.ID, record.DueAt, record.DueAt.Before(a.startedAt)); err != nil {
			return err
		}
		return a.advanceDue(ctx, record.ID, next)
	case next.Before(record.DueAt):
		// The scheduler's own clock moved the occurrence; follow it instead of
		// publishing a due the scheduler never claimed.
		return a.advanceDue(ctx, record.ID, next)
	}
	return nil
}

// scheduledNext replays the registration to read the scheduler's current next
// occurrence. Only an operation identity makes that replay safe: a registration
// without one would arm a second schedule.
func (a *App) scheduledNext(ctx context.Context, record *Record) (time.Time, bool) {
	if record.Prepare.OperationID == "" {
		return time.Time{}, false
	}
	scope, err := a.boundScope()
	if err != nil {
		return time.Time{}, false
	}
	receipt, err := scope.Schedule(ctx, scheduleRequestFor(record))
	if err != nil {
		return time.Time{}, false
	}
	return receipt.NextFireAt.UTC(), true
}

func (a *App) advanceDue(ctx context.Context, timerID string, next time.Time) error {
	_, err := a.transact(ctx, func(doc *document) (bool, error) {
		record := findTimer(doc, timerID)
		if record == nil || record.Status != StatusArmed {
			return false, nil
		}
		if record.DueAt.Equal(next) {
			return false, nil
		}
		record.DueAt = next.UTC()
		record.UpdatedAt = time.Now().UTC()
		record.Rev++
		return true, nil
	})
	return err
}

func confirmedDue(record *Record, due time.Time) bool {
	return record.Fire.State == fireConfirmed && record.Fire.DueAt.Equal(due)
}

func (a *App) recordByID(ctx context.Context, timerID string) *Record {
	var record *Record
	if _, err := a.transact(ctx, func(doc *document) (bool, error) {
		if current := findTimer(doc, timerID); current != nil {
			snapshot := *current
			record = &snapshot
		}
		return false, nil
	}); err != nil {
		return nil
	}
	return record
}

// recordForFire matches one claim to its timer through the registration payload,
// then verifies the schedule id. A timer whose preparation crashed between the
// registration and recording its id still owns the claim: the payload names it,
// so the id is adopted instead of dropping the occurrence. A claim the Timer
// cannot attribute is left alone and no event is fabricated for it.
func (a *App) recordForFire(ctx context.Context, fire model.ScheduleFire) *Record {
	var record *Record
	if _, err := a.transact(ctx, func(doc *document) (bool, error) {
		var payload struct {
			TimerID string `json:"timer_id"`
		}
		timerID := ""
		if len(fire.Payload) > 0 && json.Unmarshal(fire.Payload, &payload) == nil {
			timerID = payload.TimerID
		}
		candidate := findTimer(doc, timerID)
		changed := false
		if candidate != nil && candidate.Prepare.ScheduleID == "" && candidate.Prepare.Step != stepArmed {
			candidate.Prepare.ScheduleID = fire.ScheduleID
			candidate.UpdatedAt = time.Now().UTC()
			candidate.Rev++
			changed = true
		}
		if candidate == nil || candidate.Prepare.ScheduleID != fire.ScheduleID {
			candidate = findTimerBySchedule(doc, fire.ScheduleID)
		}
		if candidate != nil {
			snapshot := *candidate
			record = &snapshot
		}
		return changed, nil
	}); err != nil {
		return nil
	}
	if record == nil || record.Prepare.ScheduleID != fire.ScheduleID {
		return nil
	}
	return record
}

func (a *App) recordFireError(ctx context.Context, timerID string, due time.Time, message string) {
	_, _ = a.transact(ctx, func(doc *document) (bool, error) {
		record := findTimer(doc, timerID)
		if record == nil || record.Fire.State != firePending || !record.Fire.DueAt.Equal(due) {
			return false, nil
		}
		record.Fire.LastError = message
		record.UpdatedAt = time.Now().UTC()
		record.Rev++
		return true, nil
	})
}

// summaryTitle keeps the event list readable without any model call: the note is
// the timer's own words, otherwise the App name.
func summaryTitle(record *Record) string {
	if record.Note != "" {
		return truncate(record.Note, 80)
	}
	return "Timer"
}

func summaryBody(record *Record, due time.Time) string {
	if record.Note != "" {
		return fmt.Sprintf("%s timer %s due %s", record.Kind, record.ID, due.UTC().Format(time.RFC3339))
	}
	return fmt.Sprintf("%s timer %s fired for %s", record.Kind, record.ID, due.UTC().Format(time.RFC3339))
}

func truncate(value string, limit int) string {
	if len(value) <= limit {
		return value
	}
	return value[:limit]
}

// NormalizeEvent fills the summary of a timer event deterministically. It never
// consults a model, and it never rewrites the data payload.
func NormalizeEvent(event model.Event) (model.Event, error) {
	event.AppID = AppID
	if event.Type == "" {
		event.Type = EventType
	}
	if event.Type != EventType {
		return event, fmt.Errorf("unexpected timer event type %q", event.Type)
	}
	var envelope firedEnvelope
	if len(event.Data) > 0 {
		_ = json.Unmarshal(event.Data, &envelope)
	}
	if event.Summary.Title == "" {
		event.Summary.Title = "Timer"
		if envelope.Note != "" {
			event.Summary.Title = truncate(envelope.Note, 80)
		}
	}
	if event.Summary.Body == "" {
		event.Summary.Body = fmt.Sprintf("%s timer %s due %s", envelope.Kind, envelope.TimerID, envelope.ScheduledDue)
	}
	return event, nil
}
