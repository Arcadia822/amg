package core

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

// sessionFactSubscriptionSize bounds one App's fact mailbox. It is a
// notification path, not a reliable log: a fact that finds no room is dropped
// and stays readable through SessionFact/SessionFacts, so no App depends on
// its delivery.
const sessionFactSubscriptionSize = 64

const sessionFactColumns = `id, trigger_id, owner_id, title, harness, workspace, status, created_at, ended_at, endpoint_online, endpoint_seen_at, endpoint_lease_expires_at, last_heartbeat_at`

// factSubscription is one App's fact mailbox. Core creates and closes the
// channel; the App only receives from it. The subscription pointer is its
// generation identity: a detach function only removes the exact subscription
// it was created with, so a stale detach can never silence a replacement.
type factSubscription struct {
	ch chan model.SessionFactUpdate
}

// SubscribeSessionFacts returns the bounded fact channel of one App together
// with a detach function. Each App owns at most one subscription: subscribing
// again replaces it and Core closes the replaced channel, whose already
// enqueued facts stay drainable while no new fact enters it. The detach
// function is idempotent, generation-scoped and safe to call after a
// replacement. Core alone closes these channels, never the subscriber, and a
// subscriber that stops reading only fills its own bounded mailbox: Core never
// runs App code, so a stalled App cannot delay a registration, an end, or
// Close. Subscribing never replays history - an App reconciles through
// SessionFact/SessionFacts - and after Close every subscription is closed with
// no further delivery.
func (s *Service) SubscribeSessionFacts(appID string) (<-chan model.SessionFactUpdate, func()) {
	s.factsMu.Lock()
	defer s.factsMu.Unlock()
	if s.factSubsClosed {
		closed := make(chan model.SessionFactUpdate)
		close(closed)
		return closed, func() {}
	}
	sub := &factSubscription{ch: make(chan model.SessionFactUpdate, sessionFactSubscriptionSize)}
	if old := s.factSubs[appID]; old != nil {
		close(old.ch)
	}
	s.factSubs[appID] = sub
	detach := func() {
		s.factsMu.Lock()
		defer s.factsMu.Unlock()
		if current := s.factSubs[appID]; current == sub {
			delete(s.factSubs, appID)
			close(sub.ch)
		}
	}
	return sub.ch, detach
}

// publishSessionFact hands one committed fact to every current App
// subscription. It runs on the committing goroutine while Core's own lock is
// held, so it must never block: the send is non-blocking, a full mailbox drops
// the notification instead of delaying the caller, and once fact subscriptions
// are closed nothing is delivered. Every recipient receives its own copy of
// the update - including a fresh EndedAt - so an App mutating what it got
// cannot affect another App or Core's persisted record.
func (s *Service) publishSessionFact(update model.SessionFactUpdate) {
	s.factsMu.Lock()
	defer s.factsMu.Unlock()
	if s.factSubsClosed {
		return
	}
	for appID, sub := range s.factSubs {
		select {
		case sub.ch <- copySessionFactUpdate(update):
		default:
			log.Printf("amg: session fact subscription of %s is full; dropped %s fact for %s", appID, update.Event, update.Fact.SessionID)
		}
	}
}

// copySessionFactUpdate deep-copies every mutable field of an update so no two
// recipients share the time an end was recorded at or the time an endpoint was
// last seen.
func copySessionFactUpdate(update model.SessionFactUpdate) model.SessionFactUpdate {
	copied := update
	if update.Fact.EndedAt != nil {
		ended := *update.Fact.EndedAt
		copied.Fact.EndedAt = &ended
	}
	if update.Fact.EndpointSeenAt != nil {
		seen := *update.Fact.EndpointSeenAt
		copied.Fact.EndpointSeenAt = &seen
	}
	if update.Fact.EndpointLeaseExpiresAt != nil {
		exp := *update.Fact.EndpointLeaseExpiresAt
		copied.Fact.EndpointLeaseExpiresAt = &exp
	}
	if update.Fact.LastHeartbeatAt != nil {
		hb := *update.Fact.LastHeartbeatAt
		copied.Fact.LastHeartbeatAt = &hb
	}
	return copied
}

// closeSessionFactSubs closes every App fact subscription exactly once. After
// it returns no fact is delivered anywhere: publishSessionFact finds no live
// subscription, and a subscriber observes its channel as closed.
func (s *Service) closeSessionFactSubs() {
	s.factsMu.Lock()
	defer s.factsMu.Unlock()
	if s.factSubsClosed {
		return
	}
	s.factSubsClosed = true
	for appID, sub := range s.factSubs {
		close(sub.ch)
		delete(s.factSubs, appID)
	}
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
// restart without any replay; the endpoint columns are the persisted observation
// of the notification stream, reset at every start.
func scanSessionFact(row subscriberRowScanner) (model.SessionFact, error) {
	var fact model.SessionFact
	var triggerID, ownerID sql.NullString
	var endedAt, endpointSeenAt, endpointLease, lastHeartbeat sql.NullTime
	var endpointOnline int
	if err := row.Scan(&fact.SessionID, &triggerID, &ownerID, &fact.Title, &fact.Harness, &fact.Workspace,
		&fact.Status, &fact.RegisteredAt, &endedAt, &endpointOnline, &endpointSeenAt, &endpointLease, &lastHeartbeat); err != nil {
		return model.SessionFact{}, err
	}
	fact.TriggerID = triggerID.String
	fact.OwnerID = ownerID.String
	if endedAt.Valid {
		ended := endedAt.Time
		fact.EndedAt = &ended
	}
	fact.EndpointOnline = endpointOnline != 0
	if endpointSeenAt.Valid {
		seen := endpointSeenAt.Time
		fact.EndpointSeenAt = &seen
	}
	if endpointLease.Valid {
		expires := endpointLease.Time
		fact.EndpointLeaseExpiresAt = &expires
	}
	if lastHeartbeat.Valid {
		hb := lastHeartbeat.Time
		fact.LastHeartbeatAt = &hb
	}
	return fact, nil
}

// nullTimePtr converts a nullable column into the fact shape: an absent value is
// no observation at all, never a fabricated zero time.
func nullTimePtr(value sql.NullTime) *time.Time {
	if !value.Valid {
		return nil
	}
	at := value.Time
	return &at
}
