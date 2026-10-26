package core

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"

	"github.com/arcadia/amg/internal/model"
)

// sessionFactQueueSize bounds the asynchronous hook dispatch. The queue is a
// notification path, not a reliable log: a fact that finds no room is dropped and
// stays readable through SessionFact/SessionFacts, so no App depends on its
// delivery.
const sessionFactQueueSize = 64

const sessionFactColumns = `id, trigger_id, owner_id, title, harness, workspace, status, created_at, ended_at`

// SetSessionFactHook installs the session fact hook of one App. Each App owns at
// most one hook: a second install replaces it and nil removes it, so unloading an
// App releases its hook. Hooks observe committed facts asynchronously and outside
// Core locks; a hook that fails or panics is logged and never affects Core state,
// an end, or another App's hook.
func (s *Service) SetSessionFactHook(appID string, hook model.SessionFactHook) {
	s.factsMu.Lock()
	defer s.factsMu.Unlock()
	if hook == nil {
		delete(s.factHooks, appID)
		return
	}
	s.factHooks[appID] = hook
}

// publishSessionFact enqueues one committed fact for asynchronous delivery. It
// never blocks, so it stays safe to call while Core holds its lock: the bounded
// queue keeps registration and end commits independent of hook latency, and a
// full queue drops the notification instead of delaying the caller.
func (s *Service) publishSessionFact(update model.SessionFactUpdate) {
	select {
	case s.factQueue <- update:
	default:
		log.Printf("amg: session fact queue full; dropped %s fact for %s", update.Event, update.Fact.SessionID)
	}
}

func (s *Service) runSessionFactDispatch() {
	defer s.factWG.Done()
	for {
		select {
		case update := <-s.factQueue:
			s.dispatchSessionFact(update)
		case <-s.ctx.Done():
			return
		}
	}
}

func (s *Service) dispatchSessionFact(update model.SessionFactUpdate) {
	s.factsMu.Lock()
	hooks := make([]model.SessionFactHook, 0, len(s.factHooks))
	for _, hook := range s.factHooks {
		hooks = append(hooks, hook)
	}
	s.factsMu.Unlock()

	for _, hook := range hooks {
		s.callSessionFactHook(hook, update)
	}
}

// callSessionFactHook isolates one App's hook. The hook receives the service
// context, which shutdown cancels, so a well-behaved hook returns instead of
// delaying Close; a panic is contained here instead of ending the dispatcher.
func (s *Service) callSessionFactHook(hook model.SessionFactHook, update model.SessionFactUpdate) {
	defer func() {
		if recovered := recover(); recovered != nil {
			log.Printf("amg: session fact hook panicked on %s fact for %s: %v", update.Event, update.Fact.SessionID, recovered)
		}
	}()
	hook(s.ctx, update)
}

// SessionFact returns the persisted lifecycle fact of one registered session.
func (s *Service) SessionFact(ctx context.Context, sessionID string) (model.SessionFact, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return model.SessionFact{}, ErrClosed
	}
	return s.sessionFactLocked(ctx, sessionID)
}

// SessionFacts returns the persisted lifecycle facts of every registered session,
// oldest first, so an App reconciles after a restart without replaying hooks.
func (s *Service) SessionFacts(ctx context.Context) ([]model.SessionFact, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}

	rows, err := s.db.QueryContext(ctx, `SELECT `+sessionFactColumns+` FROM subscribers WHERE kind = 'session' ORDER BY created_at ASC`)
	if err != nil {
		return nil, fmt.Errorf("failed to query session facts: %w", err)
	}
	defer rows.Close()

	facts := []model.SessionFact{}
	for rows.Next() {
		fact, err := scanSessionFact(rows)
		if err != nil {
			return nil, fmt.Errorf("failed to scan session fact: %w", err)
		}
		facts = append(facts, fact)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("session fact rows error: %w", err)
	}
	return facts, nil
}

func (s *Service) sessionFactLocked(ctx context.Context, sessionID string) (model.SessionFact, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+sessionFactColumns+` FROM subscribers WHERE id = ? AND kind = 'session'`, sessionID)
	fact, err := scanSessionFact(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return model.SessionFact{}, ErrSessionNotFound
		}
		return model.SessionFact{}, fmt.Errorf("failed to read session fact: %w", err)
	}
	return fact, nil
}

// scanSessionFact decodes one session row into the fact shape. The status column
// is the persisted lifecycle fact, so an ended session stays ended across a
// restart without any replay.
func scanSessionFact(row subscriberRowScanner) (model.SessionFact, error) {
	var fact model.SessionFact
	var triggerID, ownerID sql.NullString
	var endedAt sql.NullTime
	if err := row.Scan(&fact.SessionID, &triggerID, &ownerID, &fact.Title, &fact.Harness, &fact.Workspace,
		&fact.Status, &fact.RegisteredAt, &endedAt); err != nil {
		return model.SessionFact{}, err
	}
	fact.TriggerID = triggerID.String
	fact.OwnerID = ownerID.String
	if endedAt.Valid {
		ended := endedAt.Time
		fact.EndedAt = &ended
	}
	return fact, nil
}
