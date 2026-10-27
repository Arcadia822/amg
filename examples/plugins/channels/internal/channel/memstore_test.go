package channel

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"

	"github.com/arcadia/amg/pkg/model"
)

// memStore is an in-memory model.DocumentStore with the same compare-and-set
// contract as Core's: a commit only applies at the revision it expected, and a
// mismatched expectation is a typed conflict that writes nothing.
type memStore struct {
	mu       sync.Mutex
	revs     map[model.DocName]model.DocRevision
	payloads map[model.DocName]json.RawMessage
	// commits counts successful commits, so a test can prove a refused mutation
	// wrote nothing.
	commits int
	// conflicts counts observed conflicts, so a retry loop can be observed.
	conflicts int
	// failCommit forces one error from Commit.
	failCommit error
	// failRead forces one error from Read: an unavailable document store, which a
	// caller must see as a failure rather than as "nothing is recorded".
	failRead error
}

func newMemStore() *memStore {
	return &memStore{revs: map[model.DocName]model.DocRevision{}, payloads: map[model.DocName]json.RawMessage{}}
}

func (s *memStore) Read(_ context.Context, doc model.DocName) (model.DocRevision, json.RawMessage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failRead != nil {
		return 0, nil, s.failRead
	}
	if s.failCommit != nil {
		return 0, nil, nil
	}
	rev, ok := s.revs[doc]
	if !ok {
		return model.RevisionAbsent, nil, nil
	}
	return rev, append(json.RawMessage(nil), s.payloads[doc]...), nil
}

func (s *memStore) Commit(_ context.Context, doc model.DocName, expected model.DocRevision, payload json.RawMessage) (model.DocRevision, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failCommit != nil {
		return 0, s.failCommit
	}
	current, ok := s.revs[doc]
	if !ok {
		current = model.RevisionAbsent
	}
	if current != expected {
		s.conflicts++
		return current, &model.DocConflictError{Doc: doc, Expected: expected, Actual: current}
	}
	if len(payload) > model.MaxDocBytes {
		return current, fmt.Errorf("payload of %d bytes exceeds the %d byte document limit", len(payload), model.MaxDocBytes)
	}
	next := current + 1
	s.revs[doc] = next
	s.payloads[doc] = append(json.RawMessage(nil), payload...)
	s.commits++
	return next, nil
}
