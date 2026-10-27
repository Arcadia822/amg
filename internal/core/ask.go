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

	"github.com/arcadia/amg/pkg/model"
)

const (
	// askScheduleOwner owns every question deadline Core registers. It is a
	// Core-internal owner identity, never an App: the scheduler's per-owner quota
	// and minimum lead bound questions exactly as they bound an App's own
	// registrations, and Core touches only the schedules it created under it.
	askScheduleOwner = "amg.ask"
	// askSendTimeout bounds one channel send. A timeout is an unknown outcome and
	// is recorded as such instead of being retried.
	askSendTimeout = 15 * time.Second
	// askMaxOptions bounds one question's selectable answers.
	askMaxOptions = 20
)

const askColumns = `id, correlation_id, app_id, caller_session_id, target, question, options_json, deadline_at, status, message_id, sent_at, subscription_id, schedule_id, answer_event_id, operation_id, request_hash, created_at, resolved_at`

// askRow is one persisted question. Caller and operation identity never leave
// Core: they are the ownership and idempotency facts, while AskState is the
// projection the asking session may read.
type askRow struct {
	id            string
	correlationID string
	app           string
	caller        string
	target        string
	question      string
	optionsJSON   string
	deadline      sql.NullTime
	status        string
	messageID     sql.NullString
	sentAt        sql.NullTime
	subscription  sql.NullString
	schedule      sql.NullString
	answerEvent   sql.NullString
	operationID   string
	requestHash   string
	createdAt     time.Time
	resolvedAt    sql.NullTime
}

type askScanner interface {
	Scan(dest ...any) error
}

func scanAskRow(scanner askScanner) (askRow, error) {
	var row askRow
	err := scanner.Scan(
		&row.id, &row.correlationID, &row.app, &row.caller, &row.target, &row.question,
		&row.optionsJSON, &row.deadline, &row.status, &row.messageID, &row.sentAt,
		&row.subscription, &row.schedule, &row.answerEvent, &row.operationID,
		&row.requestHash, &row.createdAt, &row.resolvedAt,
	)
	if err != nil {
		return askRow{}, err
	}
	return row, nil
}

func (r askRow) state() model.AskState {
	options := []model.AskOption{}
	if r.optionsJSON != "" {
		_ = json.Unmarshal([]byte(r.optionsJSON), &options)
	}
	state := model.AskState{
		ID:            r.id,
		CorrelationID: r.correlationID,
		App:           r.app,
		Target:        r.target,
		Question:      r.question,
		Options:       options,
		Status:        r.status,
		CreatedAt:     r.createdAt.UTC(),
	}
	if r.deadline.Valid {
		at := r.deadline.Time.UTC()
		state.Deadline = &at
	}
	if r.messageID.Valid {
		state.MessageID = r.messageID.String
	}
	if r.sentAt.Valid {
		at := r.sentAt.Time.UTC()
		state.SentAt = &at
	}
	if r.subscription.Valid {
		state.SubscriptionID = r.subscription.String
	}
	if r.answerEvent.Valid {
		state.AnswerEventID = r.answerEvent.String
	}
	if r.resolvedAt.Valid {
		at := r.resolvedAt.Time.UTC()
		state.ResolvedAt = &at
	}
	return state
}

// normalizeAskQuestion checks the one question a caller may ask. The shape rules
// are Core's, not the channel's: a question with no body or with an ambiguous
// option set would reach a human who cannot answer it unambiguously.
func normalizeAskQuestion(q model.AskQuestion) (model.AskQuestion, error) {
	q.App = strings.TrimSpace(q.App)
	q.Target = strings.TrimSpace(q.Target)
	q.Question = strings.TrimSpace(q.Question)
	if q.App == "" {
		return q, fmt.Errorf("%w: app is required", ErrInvalid)
	}
	if q.Target == "" {
		return q, fmt.Errorf("%w: target is required", ErrInvalid)
	}
	if q.Question == "" {
		return q, fmt.Errorf("%w: question is required", ErrInvalid)
	}
	if len(q.Options) > askMaxOptions {
		return q, fmt.Errorf("%w: at most %d options are accepted", ErrInvalid, askMaxOptions)
	}
	seen := make(map[string]bool, len(q.Options))
	for i := range q.Options {
		q.Options[i].ID = strings.TrimSpace(q.Options[i].ID)
		q.Options[i].Label = strings.TrimSpace(q.Options[i].Label)
		if q.Options[i].ID == "" || q.Options[i].Label == "" {
			return q, fmt.Errorf("%w: option %d needs a non-empty id and label", ErrInvalid, i)
		}
		if seen[q.Options[i].ID] {
			return q, fmt.Errorf("%w: duplicate option id %q", ErrInvalid, q.Options[i].ID)
		}
		seen[q.Options[i].ID] = true
	}
	if q.Deadline != nil {
		// Whether the instant is still ahead is checked only when a new question
		// is created: a replay of an existing operation must recover its original
		// state even though that question's deadline has since passed.
		at := q.Deadline.UTC()
		q.Deadline = &at
	}
	return q, nil
}

// askRequestHash is the identity one operation id may describe only once. It
// covers everything the caller asked for, never the caller or the generated ids,
// so a transport retry of the same question recovers the original state.
func askRequestHash(q model.AskQuestion) string {
	identity := struct {
		App      string            `json:"app"`
		Target   string            `json:"target"`
		Question string            `json:"question"`
		Options  []model.AskOption `json:"options,omitempty"`
		Deadline *time.Time        `json:"deadline,omitempty"`
	}{q.App, q.Target, q.Question, q.Options, q.Deadline}
	raw, err := json.Marshal(identity)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// askFilterConditions selects exactly one question's answer: the channel's own
// answer event type carrying the correlation id Core minted for it.
func askFilterConditions(answerType, correlationID string) ([]model.Condition, error) {
	typeValue, err := json.Marshal(answerType)
	if err != nil {
		return nil, err
	}
	correlationValue, err := json.Marshal(correlationID)
	if err != nil {
		return nil, err
	}
	return []model.Condition{
		{Path: "type", Op: "eq", Value: typeValue},
		{Path: "correlation_id", Op: "eq", Value: correlationValue},
	}, nil
}

// Ask asks a human one question through the channel App that declared the ask
// capability.
//
// The order is the contract, not an implementation detail: the question's state
// and the asking session's forced notify subscription are durable before the
// channel is asked to send, so an answer can never arrive for a session that has
// no way to receive it. The send is never retried. A definitive refusal cleans up
// everything this call created; an unknown outcome is recorded as such and left
// for the answer, the deadline or the session's end to settle.
func (s *Service) Ask(ctx context.Context, sessionID string, q model.AskQuestion) (model.AskState, error) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return model.AskState{}, fmt.Errorf("%w: session is required", ErrInvalid)
	}
	question, err := normalizeAskQuestion(q)
	if err != nil {
		return model.AskState{}, err
	}
	requestHash := askRequestHash(question)
	opID := strings.TrimSpace(model.AccessContextFrom(ctx).OperationID)

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return model.AskState{}, ErrClosed
	}
	session, err := s.subscriberLocked(ctx, sessionID)
	if err != nil {
		s.mu.Unlock()
		return model.AskState{}, err
	}
	if session.Kind != "session" {
		s.mu.Unlock()
		return model.AskState{}, fmt.Errorf("%w: %s is a %s, not a session", ErrInvalid, sessionID, session.Kind)
	}
	if session.Status == "ended" {
		s.mu.Unlock()
		return model.AskState{}, fmt.Errorf("%w: session %s has ended and can no longer ask", ErrAlreadyEnded, sessionID)
	}
	app, known := s.catalogAppLocked(question.App)
	if !known || !app.Enabled {
		s.mu.Unlock()
		return model.AskState{}, fmt.Errorf("%w: unknown app %q", ErrInvalid, question.App)
	}
	if app.Ask == nil || strings.TrimSpace(app.Ask.AnswerType) == "" {
		s.mu.Unlock()
		return model.AskState{}, fmt.Errorf("%w: app %q does not accept questions", ErrInvalid, question.App)
	}

	// One operation id describes one question: a retry of the same request gets
	// the stored state back, and the same id with a different question is a
	// conflict rather than a second send.
	if opID != "" {
		existing, lookupErr := s.askByOperationLocked(ctx, sessionID, opID)
		switch {
		case lookupErr == nil:
			if existing.requestHash != "" && existing.requestHash != requestHash {
				s.mu.Unlock()
				return model.AskState{}, fmt.Errorf("%w: operation %q is already registered with a different question", ErrAskConflict, opID)
			}
			state, stateErr := s.settleAskReadLocked(ctx, existing)
			s.mu.Unlock()
			return state, stateErr
		case !errors.Is(lookupErr, sql.ErrNoRows):
			s.mu.Unlock()
			return model.AskState{}, lookupErr
		}
	}

	// A session waits on one question at a time: the forced subscription is how it
	// hears the answer, so a second outstanding question would make the session's
	// next notification ambiguous.
	if pending, pendingErr := s.pendingAskLocked(ctx, sessionID); pendingErr != nil {
		s.mu.Unlock()
		return model.AskState{}, pendingErr
	} else if pending != "" {
		s.mu.Unlock()
		return model.AskState{}, fmt.Errorf("%w: question %s is still waiting for an answer", ErrAskPending, pending)
	}

	// Only a new question must still have a future deadline. An operation replay
	// never reaches this point: it returns the stored state above.
	if question.Deadline != nil && !question.Deadline.After(time.Now().UTC()) {
		s.mu.Unlock()
		return model.AskState{}, fmt.Errorf("%w: deadline must be in the future", ErrInvalid)
	}

	optionsJSON := "[]"
	if len(question.Options) > 0 {
		encoded, err := json.Marshal(question.Options)
		if err != nil {
			s.mu.Unlock()
			return model.AskState{}, fmt.Errorf("failed to encode the question options: %w", err)
		}
		optionsJSON = string(encoded)
	}
	now := time.Now().UTC()
	row := askRow{
		id:            generateID("ask"),
		correlationID: generateID("cor"),
		app:           question.App,
		caller:        sessionID,
		target:        question.Target,
		question:      question.Question,
		optionsJSON:   optionsJSON,
		status:        model.AskStatusSending,
		operationID:   opID,
		requestHash:   requestHash,
		createdAt:     now,
	}
	if question.Deadline != nil {
		row.deadline = sql.NullTime{Time: *question.Deadline, Valid: true}
	}
	if err := s.insertAskLocked(ctx, row); err != nil {
		// A concurrent retry of the same operation may have won the insert; the
		// unique operation identity is what settles it.
		if opID != "" {
			if existing, lookupErr := s.askByOperationLocked(ctx, sessionID, opID); lookupErr == nil {
				state, stateErr := s.settleAskReadLocked(ctx, existing)
				s.mu.Unlock()
				return state, stateErr
			}
		}
		s.mu.Unlock()
		return model.AskState{}, err
	}

	conditions, err := askFilterConditions(app.Ask.AnswerType, row.correlationID)
	if err != nil {
		_ = s.deleteAskLocked(ctx, row.id)
		s.mu.Unlock()
		return model.AskState{}, err
	}
	forced := true
	subscription, err := s.createSubscriptionLocked(ctx, model.Subscription{
		App:                question.App,
		Mode:               model.SubscriptionModeInSession,
		OwnerID:            sessionID,
		CreatedBySessionID: sessionID,
		Filters:            conditions,
		Enabled:            true,
		EnableNotify:       true,
		ExplicitNotify:     &forced,
	}, nil)
	if err != nil {
		_ = s.deleteAskLocked(ctx, row.id)
		s.mu.Unlock()
		return model.AskState{}, err
	}
	row.subscription = sql.NullString{String: subscription.ID, Valid: true}
	if err := s.setAskSubscriptionLocked(ctx, row.id, subscription.ID, now); err != nil {
		_ = s.deleteSubscriptionRowsLocked(ctx, subscription.ID)
		_ = s.deleteAskLocked(ctx, row.id)
		s.mu.Unlock()
		return model.AskState{}, err
	}
	s.mu.Unlock()

	// The deadline is registered only after the subscription exists, and it is a
	// Core-owned one-shot: the same per-owner quota and minimum lead an App gets.
	var scheduleID string
	if question.Deadline != nil {
		payload, err := json.Marshal(map[string]string{"ask_id": row.id, "correlation_id": row.correlationID})
		if err != nil {
			return s.abandonAsk(ctx, row.id, subscription.ID, "", fmt.Errorf("failed to encode the deadline payload: %w", err))
		}
		receipt, err := s.Schedule(withCoreScope(ctx, askScheduleOwner), ScheduleSpec{
			Kind:    ScheduleKindAt,
			At:      *question.Deadline,
			Payload: payload,
		}, row.id)
		if err != nil {
			return s.abandonAsk(ctx, row.id, subscription.ID, "", err)
		}
		scheduleID = receipt.ID
		row.schedule = sql.NullString{String: scheduleID, Valid: true}
		s.mu.Lock()
		err = s.setAskScheduleLocked(ctx, row.id, scheduleID, time.Now().UTC())
		s.mu.Unlock()
		if err != nil {
			return s.abandonAsk(ctx, row.id, subscription.ID, scheduleID, err)
		}
	}

	s.mu.Lock()
	asker := s.asker
	s.mu.Unlock()
	if asker == nil {
		return s.abandonAsk(ctx, row.id, subscription.ID, scheduleID, &model.AskError{
			Code:    "channel_unavailable",
			Message: fmt.Sprintf("app %q has no question transport", question.App),
		})
	}

	sendCtx, cancel := context.WithTimeout(ctx, askSendTimeout)
	receipt, sendErr := asker.Ask(sendCtx, question.App, sessionID, model.AskRequest{
		CorrelationID: row.correlationID,
		Target:        question.Target,
		Question:      question.Question,
		Options:       question.Options,
		Deadline:      question.Deadline,
	})
	cancel()
	return s.recordAskSend(ctx, row, receipt, sendErr)
}

// recordAskSend turns one channel answer into the question's next state. A
// definitive refusal is the only outcome that removes what this call created; an
// unknown outcome keeps the question alive because the channel may already have
// delivered it, and a retry must never send it twice.
func (s *Service) recordAskSend(ctx context.Context, row askRow, receipt model.AskReceipt, sendErr error) (model.AskState, error) {
	if sendErr != nil {
		var askErr *model.AskError
		if errors.As(sendErr, &askErr) && !askErr.Dispatched {
			return s.abandonAsk(ctx, row.id, row.subscription.String, row.schedule.String, askErr)
		}
		cleanup := context.WithoutCancel(ctx)
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return model.AskState{}, ErrClosed
		}
		// The send outcome only advances a question that is still waiting: a
		// concurrent answer, expiry or session end already settled this row, and
		// its terminal state is what the caller must read back.
		_, err := s.setAskStatusLocked(cleanup, row.id, model.AskStatusUnknown, time.Now().UTC())
		s.mu.Unlock()
		if err != nil {
			return model.AskState{}, err
		}
		return s.askState(cleanup, row.id)
	}
	sentAt := receipt.SentAt.UTC()
	if sentAt.IsZero() {
		sentAt = time.Now().UTC()
	}
	cleanup := context.WithoutCancel(ctx)
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return model.AskState{}, ErrClosed
	}
	_, err := s.setAskSentLocked(cleanup, row.id, strings.TrimSpace(receipt.MessageID), sentAt)
	s.mu.Unlock()
	if err != nil {
		return model.AskState{}, err
	}
	return s.askState(cleanup, row.id)
}

// abandonAsk removes everything one ask created after a definitive failure. Only
// the rows this call owns are touched: its own subscription, its own schedule and
// its own question state.
func (s *Service) abandonAsk(ctx context.Context, askID, subscriptionID, scheduleID string, cause error) (model.AskState, error) {
	cleanup := context.WithoutCancel(ctx)
	s.mu.Lock()
	if !s.closed {
		if subscriptionID != "" {
			_ = s.deleteSubscriptionRowsLocked(cleanup, subscriptionID)
		}
		if scheduleID != "" {
			_, _ = s.db.ExecContext(cleanup, `DELETE FROM app_schedules WHERE id = ? AND owner_id = ?`, scheduleID, askScheduleOwner)
		}
		_ = s.deleteAskLocked(cleanup, askID)
	}
	s.mu.Unlock()
	return model.AskState{}, cause
}

// AskState returns one question's durable state as its asking session may read
// it, named by the Core ask id or by the correlation id.
func (s *Service) AskState(ctx context.Context, sessionID, ref string) (model.AskState, error) {
	ref = strings.TrimSpace(ref)
	if ref == "" {
		return model.AskState{}, fmt.Errorf("%w: ask id or correlation id is required", ErrInvalid)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return model.AskState{}, ErrClosed
	}
	row, err := s.askByRefLocked(ctx, sessionID, ref)
	if err != nil {
		return model.AskState{}, err
	}
	return s.settleAskReadLocked(ctx, row)
}

// settleAskReadLocked turns a question whose deadline already passed into its
// expired state. The scheduler delivers a fire at most once, so a restart, a lost
// claim or a crash inside the callback leaves no other chance to record it; the
// deadline itself is the durable fact, and every read reconciles against it.
func (s *Service) settleAskReadLocked(ctx context.Context, row askRow) (model.AskState, error) {
	if model.AskStatusUnresolved(row.status) && row.deadline.Valid && !time.Now().UTC().Before(row.deadline.Time) {
		if err := s.expireAskLocked(ctx, row, row.deadline.Time); err != nil {
			return model.AskState{}, err
		}
		reloaded, err := s.askByIDLocked(ctx, row.id)
		if err != nil {
			return model.AskState{}, err
		}
		return reloaded.state(), nil
	}
	return row.state(), nil
}

func (s *Service) askState(ctx context.Context, askID string) (model.AskState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return model.AskState{}, ErrClosed
	}
	row, err := s.askByIDLocked(ctx, askID)
	if err != nil {
		return model.AskState{}, err
	}
	return row.state(), nil
}

// expireAskLocked ends a question at its own deadline. The forced subscription
// existed only to deliver the answer, so it is removed with the question's wait,
// and the deadline schedule is cancelled instead of firing again.
func (s *Service) expireAskLocked(ctx context.Context, row askRow, due time.Time) error {
	if !model.AskStatusUnresolved(row.status) {
		return nil
	}
	due = due.UTC()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to begin ask expiry tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `
		UPDATE ask_requests SET status = ?, resolved_at = ?, updated_at = ?
		WHERE id = ? AND status IN (?, ?, ?)
	`, model.AskStatusExpired, due, due, row.id, model.AskStatusSending, model.AskStatusSent, model.AskStatusUnknown); err != nil {
		return fmt.Errorf("failed to expire question %s: %w", row.id, err)
	}
	if row.subscription.Valid {
		if err := deleteSubscriptionRowsTx(ctx, tx, row.subscription.String); err != nil {
			return err
		}
	}
	if row.schedule.Valid {
		if _, err := tx.ExecContext(ctx, `
			UPDATE app_schedules SET enabled = 0, canceled_at = ?, updated_at = ?
			WHERE id = ? AND owner_id = ? AND canceled_at IS NULL
		`, due, due, row.schedule.String, askScheduleOwner); err != nil {
			return fmt.Errorf("failed to cancel the question deadline: %w", err)
		}
	}
	return tx.Commit()
}

// handleAskDeadline is the scheduler callback of the question deadlines Core owns.
func (s *Service) handleAskDeadline(ctx context.Context, fire ScheduleFire) {
	var payload struct {
		AskID string `json:"ask_id"`
	}
	if err := json.Unmarshal(fire.Payload, &payload); err != nil || strings.TrimSpace(payload.AskID) == "" {
		return
	}
	cleanup := context.WithoutCancel(ctx)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	row, err := s.askByIDLocked(cleanup, payload.AskID)
	if err != nil || !row.deadline.Valid {
		return
	}
	_ = s.expireAskLocked(cleanup, row, row.deadline.Time)
}

// resolveAskOnEvent settles the question an admitted answer event belongs to. The
// channel is the only fact source for an answer: the event has to belong to the
// App that declared the ask capability, carry that App's declared answer type and
// the question's correlation id. A duplicate or a late answer stays an ordinary
// stored channel event; it just never moves a question that already moved.
func (s *Service) resolveAskOnEvent(ctx context.Context, event model.Event) {
	if strings.TrimSpace(event.CorrelationID) == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	app, known := s.catalogAppLocked(event.AppID)
	if !known || app.Ask == nil || strings.TrimSpace(app.Ask.AnswerType) == "" || event.Type != app.Ask.AnswerType {
		return
	}
	row, err := s.askByCorrelationLocked(ctx, event.AppID, event.CorrelationID)
	if err != nil {
		return
	}
	now := time.Now().UTC()
	if row.deadline.Valid && !now.Before(row.deadline.Time) {
		_ = s.expireAskLocked(ctx, row, row.deadline.Time)
		return
	}
	if !model.AskStatusUnresolved(row.status) {
		return
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return
	}
	defer func() { _ = tx.Rollback() }()
	result, err := tx.ExecContext(ctx, `
		UPDATE ask_requests SET status = ?, answer_event_id = ?, resolved_at = ?, updated_at = ?
		WHERE id = ? AND status IN (?, ?, ?)
	`, model.AskStatusAnswered, event.ID, now, now, row.id, model.AskStatusSending, model.AskStatusSent, model.AskStatusUnknown)
	if err != nil {
		return
	}
	moved, err := result.RowsAffected()
	if err != nil || moved == 0 {
		return
	}
	if row.subscription.Valid {
		if err := deleteSubscriptionRowsTx(ctx, tx, row.subscription.String); err != nil {
			return
		}
	}
	if row.schedule.Valid {
		if _, err := tx.ExecContext(ctx, `
			UPDATE app_schedules SET enabled = 0, canceled_at = ?, updated_at = ?
			WHERE id = ? AND owner_id = ? AND canceled_at IS NULL
		`, now, now, row.schedule.String, askScheduleOwner); err != nil {
			return
		}
	}
	_ = tx.Commit()
}

// reconcileStaleAsks marks questions a previous process left mid-send. A live
// send only exists while the process that started it runs, so a stored "sending"
// row at startup is an unknown outcome: the channel may have delivered it, and it
// is never resent.
func (s *Service) reconcileStaleAsks(ctx context.Context) error {
	now := time.Now().UTC()
	if _, err := s.db.ExecContext(ctx, `
		UPDATE ask_requests SET status = ?, updated_at = ?
		WHERE status = ?
	`, model.AskStatusUnknown, now, model.AskStatusSending); err != nil {
		return fmt.Errorf("failed to reconcile unfinished questions: %w", err)
	}
	return nil
}

func (s *Service) insertAskLocked(ctx context.Context, row askRow) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO ask_requests
			(id, correlation_id, app_id, caller_session_id, target, question, options_json, deadline_at, status, operation_id, request_hash, created_at, updated_at, resolved_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL)
	`, row.id, row.correlationID, row.app, row.caller, row.target, row.question, row.optionsJSON,
		row.deadline, row.status, row.operationID, row.requestHash, row.createdAt, row.createdAt)
	if err != nil {
		return fmt.Errorf("failed to store the question: %w", err)
	}
	return nil
}

func (s *Service) setAskSubscriptionLocked(ctx context.Context, askID, subscriptionID string, at time.Time) error {
	if _, err := s.db.ExecContext(ctx, `UPDATE ask_requests SET subscription_id = ?, updated_at = ? WHERE id = ?`, subscriptionID, at, askID); err != nil {
		return fmt.Errorf("failed to record the question subscription: %w", err)
	}
	return nil
}

func (s *Service) setAskScheduleLocked(ctx context.Context, askID, scheduleID string, at time.Time) error {
	if _, err := s.db.ExecContext(ctx, `UPDATE ask_requests SET schedule_id = ?, updated_at = ? WHERE id = ?`, scheduleID, at, askID); err != nil {
		return fmt.Errorf("failed to record the question deadline: %w", err)
	}
	return nil
}

// A send result only moves a question that is still unresolved. An answer, a
// deadline or the asking session's end may have settled the row while the
// channel was deciding; writing over that would hide a resolved question and
// leave its forced subscription already gone.
func (s *Service) setAskSentLocked(ctx context.Context, askID, messageID string, sentAt time.Time) (bool, error) {
	messageArg := any(nil)
	if messageID != "" {
		messageArg = messageID
	}
	result, err := s.db.ExecContext(ctx, `
		UPDATE ask_requests SET status = ?, message_id = ?, sent_at = ?, updated_at = ?
		WHERE id = ? AND status IN (?, ?, ?)
	`, model.AskStatusSent, messageArg, sentAt, sentAt, askID,
		model.AskStatusSending, model.AskStatusSent, model.AskStatusUnknown)
	if err != nil {
		return false, fmt.Errorf("failed to record the question send: %w", err)
	}
	moved, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("failed to confirm the question send: %w", err)
	}
	return moved > 0, nil
}

func (s *Service) setAskStatusLocked(ctx context.Context, askID, status string, at time.Time) (bool, error) {
	result, err := s.db.ExecContext(ctx, `
		UPDATE ask_requests SET status = ?, updated_at = ?
		WHERE id = ? AND status IN (?, ?, ?)
	`, status, at, askID, model.AskStatusSending, model.AskStatusSent, model.AskStatusUnknown)
	if err != nil {
		return false, fmt.Errorf("failed to record the question state: %w", err)
	}
	moved, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("failed to confirm the question state: %w", err)
	}
	return moved > 0, nil
}

func (s *Service) deleteAskLocked(ctx context.Context, askID string) error {
	if _, err := s.db.ExecContext(ctx, `DELETE FROM ask_requests WHERE id = ?`, askID); err != nil {
		return fmt.Errorf("failed to delete the question: %w", err)
	}
	return nil
}

func (s *Service) deleteSubscriptionRowsLocked(ctx context.Context, subscriptionID string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to begin subscription cleanup tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if err := deleteSubscriptionRowsTx(ctx, tx, subscriptionID); err != nil {
		return err
	}
	return tx.Commit()
}

func deleteSubscriptionRowsTx(ctx context.Context, tx *sql.Tx, subscriptionID string) error {
	if _, err := tx.ExecContext(ctx, `DELETE FROM subscription_revisions WHERE subscription_id = ?`, subscriptionID); err != nil {
		return fmt.Errorf("failed to delete subscription revisions: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM subscriptions WHERE id = ?`, subscriptionID); err != nil {
		return fmt.Errorf("failed to delete subscription: %w", err)
	}
	return nil
}

// endAskOfSubscriptionLocked ends the question whose wait is the terminated
// subscription. A question's forced in-session subscription is that wait made
// visible and cancellable, so terminating it means nothing is left waiting for the
// answer and its deadline no longer fires. Only rows pointing at exactly this
// subscription move, so no other owner's rules are touched. The termination itself
// is already committed by the caller, so a failure here is not rolled back: the
// question keeps its deadline, and both the deadline callback and the read-time
// reconciliation of deadline_at still settle it.
func (s *Service) endAskOfSubscriptionLocked(ctx context.Context, subscriptionID string, now time.Time) {
	if _, err := s.db.ExecContext(ctx, `
		UPDATE ask_requests SET status = ?, resolved_at = ?, updated_at = ?
		WHERE subscription_id = ? AND status IN (?, ?, ?)
	`, model.AskStatusEnded, now, now, subscriptionID,
		model.AskStatusSending, model.AskStatusSent, model.AskStatusUnknown); err != nil {
		return
	}
	_, _ = s.db.ExecContext(ctx, `
		UPDATE app_schedules SET enabled = 0, canceled_at = ?, updated_at = ?
		WHERE enabled = 1 AND owner_id = ? AND id IN (
			SELECT schedule_id FROM ask_requests
			WHERE subscription_id = ? AND schedule_id IS NOT NULL
		)
	`, now, now, askScheduleOwner, subscriptionID)
}

func (s *Service) askByIDLocked(ctx context.Context, askID string) (askRow, error) {
	row, err := scanAskRowResult(s.db.QueryRowContext(ctx, `SELECT `+askColumns+` FROM ask_requests WHERE id = ?`, askID))
	if errors.Is(err, sql.ErrNoRows) {
		return askRow{}, fmt.Errorf("%w: question %s", ErrNotFound, askID)
	}
	return row, err
}

func (s *Service) askByOperationLocked(ctx context.Context, sessionID, operationID string) (askRow, error) {
	return scanAskRowResult(s.db.QueryRowContext(ctx, `
		SELECT `+askColumns+` FROM ask_requests
		WHERE caller_session_id = ? AND operation_id = ?
	`, sessionID, operationID))
}

func (s *Service) askByCorrelationLocked(ctx context.Context, appID, correlationID string) (askRow, error) {
	return scanAskRowResult(s.db.QueryRowContext(ctx, `
		SELECT `+askColumns+` FROM ask_requests
		WHERE app_id = ? AND correlation_id = ?
		ORDER BY created_at DESC LIMIT 1
	`, appID, correlationID))
}

func (s *Service) askByRefLocked(ctx context.Context, sessionID, ref string) (askRow, error) {
	row, err := scanAskRowResult(s.db.QueryRowContext(ctx, `
		SELECT `+askColumns+` FROM ask_requests
		WHERE caller_session_id = ? AND (id = ? OR correlation_id = ?)
		ORDER BY created_at DESC LIMIT 1
	`, sessionID, ref, ref))
	if errors.Is(err, sql.ErrNoRows) {
		return askRow{}, fmt.Errorf("%w: question %q", ErrNotFound, ref)
	}
	return row, err
}

// pendingAskLocked reports the one unresolved question of a session, newest
// first. Only a resolved question lets the session ask again.
func (s *Service) pendingAskLocked(ctx context.Context, sessionID string) (string, error) {
	var id string
	err := s.db.QueryRowContext(ctx, `
		SELECT id FROM ask_requests
		WHERE caller_session_id = ? AND status IN (?, ?, ?)
		ORDER BY created_at DESC LIMIT 1
	`, sessionID, model.AskStatusSending, model.AskStatusSent, model.AskStatusUnknown).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("failed to read the pending question: %w", err)
	}
	return id, nil
}

func scanAskRowResult(row *sql.Row) (askRow, error) {
	ask, err := scanAskRow(row)
	if err != nil {
		return askRow{}, err
	}
	return ask, nil
}
