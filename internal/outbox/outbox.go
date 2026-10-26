// Package outbox owns the client-side durable queue for sends a caller chose to
// make offline. It is a queue of unconfirmed sends, never an event store: Core
// stays the only event authority, and every delivery replays Core's own amg_send
// wire under one persistent transport operation identity, so a flush is exactly
// as idempotent as the retry it performs.
//
// Storage is Core's document engine opened on a client-owned directory: one
// format-versioned document commits whole under compare-and-swap, the engine's
// directory lock makes a second process refuse the same queue, and a document
// that fails its checksum or carries a foreign format version fails closed
// instead of being read as an empty queue. The queue directory is never Core's
// data directory, and nothing in it ever holds a credential: a flush reads the
// bearer token again at delivery time.
package outbox

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/arcadia/amg/internal/model"
	"github.com/arcadia/amg/internal/storage"
	"github.com/google/uuid"
)

// FormatVersion is the queue document's format. A document written by another
// version is refused instead of guessed at.
const FormatVersion = 1

// SendTool is the one Core tool an offline entry may replay. The offline client
// does not compose events: Core derives the immutable sender identity from the
// registered session at delivery time, so a queued payload can never carry a
// forged sender.
const SendTool = "amg_send"

const (
	namespace = "amg-outbox"
	docName   = "queue"
)

// transitionReserveBytes is the headroom one queued entry must leave in the
// queue document for its later state transitions: the attempt timestamp, the
// confirmed event id, the state literal and a bounded diagnostic. Without it an
// enqueue could fill the document exactly, and the first flush would be unable to
// record its attempt - the queue would then never send and never advance.
const transitionReserveBytes = 512

// maxDiagnosticBytes bounds one stored last_error so a long rejection can never
// consume the reserve two entries share.
const maxDiagnosticBytes = 320

// Typed failures a caller must be able to tell apart: an unusable queue document,
// a queue that reached its size limit, and an operation ID already used for
// different content are all refusals, not delivery outcomes.
var (
	ErrFormatVersion      = errors.New("unsupported outbox format version")
	ErrQueueFull          = errors.New("outbox queue reached its size limit")
	ErrOperationConflict  = errors.New("operation ID already queued with different content")
	ErrUnsupportedTool    = errors.New("offline outbox supports amg_send only")
	ErrMissingSession     = errors.New("offline enqueue requires a caller session")
	ErrEntryNotFound      = errors.New("outbox entry not found")
	ErrInvalidSendRequest = errors.New("invalid amg_send payload")
)

// State is one entry's delivery state. Only pending and unknown are attempted by
// a flush; confirmed is terminal success and failure is a visible, terminal
// rejection that only the user can act on.
type State string

const (
	StatePending   State = "pending"
	StateUnknown   State = "unknown"
	StateConfirmed State = "confirmed"
	StateFailure   State = "failure"
)

// Entry is one queued send. Payload is the exact amg_send argument bytes the
// caller supplied, kept as RawMessage so large integers and business data are
// stored and replayed without a decode ever touching their literals. SessionID
// is the caller context the send belongs to; a flush never swaps it and never
// registers a replacement, so an ended session stays a visible delivery error.
type Entry struct {
	ID               string     `json:"id"`
	OperationID      string     `json:"operation_id"`
	SessionID        string     `json:"session_id"`
	Tool             string     `json:"tool"`
	Target           string     `json:"target"`
	Payload          string     `json:"payload"`
	PayloadHash      string     `json:"payload_hash"`
	State            State      `json:"state"`
	EnqueuedAt       time.Time  `json:"enqueued_at"`
	FirstAttemptAt   *time.Time `json:"first_attempt_at,omitempty"`
	ConfirmedEventID string     `json:"confirmed_event_id,omitempty"`
	LastError        string     `json:"last_error,omitempty"`
}

// View is one entry as a caller-facing report shows it. The stored payload is
// never echoed: the queue holds business content, and a status line is not a
// delivery.
type View struct {
	ID               string     `json:"id"`
	OperationID      string     `json:"operation_id"`
	State            State      `json:"state"`
	Tool             string     `json:"tool"`
	Target           string     `json:"target"`
	PayloadHash      string     `json:"payload_hash"`
	PayloadBytes     int        `json:"payload_bytes"`
	EnqueuedAt       time.Time  `json:"enqueued_at"`
	FirstAttemptAt   *time.Time `json:"first_attempt_at,omitempty"`
	ConfirmedEventID string     `json:"confirmed_event_id,omitempty"`
	LastError        string     `json:"last_error,omitempty"`
}

// View projects an entry for a report without its payload.
func (e Entry) View() View {
	return View{
		ID:               e.ID,
		OperationID:      e.OperationID,
		State:            e.State,
		Tool:             e.Tool,
		Target:           e.Target,
		PayloadHash:      e.PayloadHash,
		PayloadBytes:     len(e.Payload),
		EnqueuedAt:       e.EnqueuedAt,
		FirstAttemptAt:   e.FirstAttemptAt,
		ConfirmedEventID: e.ConfirmedEventID,
		LastError:        e.LastError,
	}
}

type queue struct {
	FormatVersion int     `json:"format_version"`
	Entries       []Entry `json:"entries"`
}

// Store is one client-owned queue directory. Opening it takes the engine's
// lifetime lock, so a second process pointed at the same directory is refused
// rather than allowed to interleave writes.
type Store struct {
	dir    string
	engine *storage.FileEngine
	docs   model.DocumentStore
}

// Open opens (or creates) the queue at dir. A directory owned by a live process
// returns storage.ErrEngineLocked; an unreadable queue document surfaces on the
// first read instead of being re-initialized as empty.
func Open(dir string) (*Store, error) {
	// The sync limit is the queue directory's own parent: durability work never
	// walks above the client's directory, so the queue can never touch Core's
	// data directory even when both live under the same home.
	engine, err := storage.OpenFileEngine(dir, filepath.Dir(dir))
	if err != nil {
		return nil, err
	}
	docs, err := engine.App(namespace)
	if err != nil {
		_ = engine.Close()
		return nil, err
	}
	return &Store{dir: dir, engine: engine, docs: docs}, nil
}

// Dir reports the queue directory this store owns.
func (s *Store) Dir() string { return s.dir }

// Close releases the directory lock.
func (s *Store) Close() error { return s.engine.Close() }

// EnqueueRequest is one explicitly offline send. OperationID is optional: when
// the caller supplies none, this client generates one exactly once and persists
// it as this new operation's identity, so every later flush attempt replays the
// same operation instead of inventing a fresh one.
type EnqueueRequest struct {
	SessionID   string
	Tool        string
	OperationID string
	Args        json.RawMessage
}

// EnqueueResult reports the durable enqueue. Duplicate is true when the same
// operation ID with identical content was already queued: the existing entry is
// returned untouched, because the operation was already durably accepted.
type EnqueueResult struct {
	Entry       Entry
	Duplicate   bool
	QueueBytes  int
	OperationID string
}

// Enqueue validates the payload, assigns the operation identity and commits the
// queue document. Nothing is written when validation fails, when the operation ID
// is already used for different content, or when the queue document would exceed
// the engine's size limit.
func (s *Store) Enqueue(ctx context.Context, req EnqueueRequest) (EnqueueResult, error) {
	if strings.TrimSpace(req.SessionID) == "" {
		return EnqueueResult{}, ErrMissingSession
	}
	if req.Tool != SendTool {
		return EnqueueResult{}, fmt.Errorf("%w: %q", ErrUnsupportedTool, req.Tool)
	}
	payload, target, err := ValidateSendArgs(req.Args)
	if err != nil {
		return EnqueueResult{}, err
	}
	hash := PayloadHash(payload)
	operationID := strings.TrimSpace(req.OperationID)
	if operationID == "" {
		operationID = uuid.NewString()
	}
	entry := Entry{
		ID:          uuid.NewString(),
		OperationID: operationID,
		SessionID:   strings.TrimSpace(req.SessionID),
		Tool:        req.Tool,
		Target:      target,
		Payload:     payload,
		PayloadHash: hash,
		State:       StatePending,
		EnqueuedAt:  time.Now().UTC(),
	}

	var result EnqueueResult
	err = s.mutateWithReserve(ctx, true, func(q *queue) error {
		for _, existing := range q.Entries {
			// Core scopes a transport operation identity to the calling session, so
			// the local identity is (session, operation): the same id from a
			// different caller is a different operation, never a duplicate.
			if existing.SessionID != entry.SessionID || existing.OperationID != operationID {
				continue
			}
			if existing.PayloadHash != hash {
				return fmt.Errorf("%w: session %q operation %q holds %s, this enqueue carries %s", ErrOperationConflict, entry.SessionID, operationID, existing.PayloadHash, hash)
			}
			result = EnqueueResult{Entry: existing, Duplicate: true, OperationID: operationID}
			return nil
		}
		q.Entries = append(q.Entries, entry)
		result = EnqueueResult{Entry: entry, OperationID: operationID}
		return nil
	})
	if err != nil {
		return EnqueueResult{}, err
	}
	if result.Duplicate {
		size, err := s.size(ctx)
		if err != nil {
			return EnqueueResult{}, err
		}
		result.QueueBytes = size
		return result, nil
	}
	size, err := s.size(ctx)
	if err != nil {
		return EnqueueResult{}, err
	}
	result.QueueBytes = size
	return result, nil
}

// PruneResult reports one maintenance run.
type PruneResult struct {
	Removed int           `json:"removed"`
	Counts  map[State]int `json:"counts"`
}

// Prune removes every terminal entry (confirmed and failure). A queue that
// reached its document limit is unblocked by this command alone: confirmed sends
// are already events in Core and a failure is a visible decision the user
// already saw, so both can be dropped without touching Core.
func (s *Store) Prune(ctx context.Context) (PruneResult, error) {
	result := PruneResult{Counts: map[State]int{}}
	err := s.mutateWithReserve(ctx, false, func(q *queue) error {
		kept := q.Entries[:0]
		for _, entry := range q.Entries {
			if entry.State == StateConfirmed || entry.State == StateFailure {
				result.Removed++
				continue
			}
			kept = append(kept, entry)
		}
		q.Entries = kept
		return nil
	})
	if err != nil {
		return PruneResult{}, err
	}
	entries, err := s.Entries(ctx)
	if err != nil {
		return PruneResult{}, err
	}
	for _, entry := range entries {
		result.Counts[entry.State]++
	}
	return result, nil
}

// Entries returns the whole queue, in enqueue order.
func (s *Store) Entries(ctx context.Context) ([]Entry, error) {
	_, q, err := s.load(ctx)
	if err != nil {
		return nil, err
	}
	return append([]Entry(nil), q.Entries...), nil
}

// Update applies mutate to one entry and commits the queue. mutate returning an
// error aborts the update with nothing written.
func (s *Store) Update(ctx context.Context, id string, mutate func(*Entry) error) (Entry, error) {
	var updated Entry
	err := s.mutateWithReserve(ctx, false, func(q *queue) error {
		for i := range q.Entries {
			if q.Entries[i].ID != id {
				continue
			}
			entry := q.Entries[i]
			if err := mutate(&entry); err != nil {
				return err
			}
			q.Entries[i] = entry
			updated = entry
			return nil
		}
		return fmt.Errorf("%w: %q", ErrEntryNotFound, id)
	})
	if err != nil {
		return Entry{}, err
	}
	return updated, nil
}

// mutateWithReserve reads the queue, applies change and commits it under
// compare-and-swap, retrying once a concurrent commit invalidated the read
// revision. An enqueue must leave transitionReserveBytes per entry so the later
// attempt and confirmation writes still fit; a state transition itself needs no
// reserve, because the enqueue already kept it.
func (s *Store) mutateWithReserve(ctx context.Context, reserve bool, change func(*queue) error) error {
	for range 3 {
		rev, q, err := s.load(ctx)
		if err != nil {
			return err
		}
		if err := change(&q); err != nil {
			return err
		}
		payload, err := json.Marshal(q)
		if err != nil {
			return fmt.Errorf("failed to encode outbox queue: %w", err)
		}
		limit := model.MaxDocBytes
		if reserve {
			limit -= transitionReserveBytes * len(q.Entries)
		}
		if len(payload) > limit {
			if reserve {
				return fmt.Errorf("%w: queue would be %d bytes and must keep %d bytes of transition headroom for %d entries, limit is %d; run `amg outbox prune` after flushing", ErrQueueFull, len(payload), transitionReserveBytes*len(q.Entries), len(q.Entries), model.MaxDocBytes)
			}
			return fmt.Errorf("%w: queue would be %d bytes, limit is %d", ErrQueueFull, len(payload), model.MaxDocBytes)
		}
		if _, err := s.docs.Commit(ctx, docName, rev, payload); err != nil {
			if errors.Is(err, model.ErrDocConflict) {
				continue
			}
			return err
		}
		return nil
	}
	return fmt.Errorf("%w: queue changed under this writer", model.ErrDocConflict)
}

// load reads and validates the queue document. A missing document is an empty
// queue; anything unreadable, unversioned or from another format fails closed.
func (s *Store) load(ctx context.Context) (model.DocRevision, queue, error) {
	rev, payload, err := s.docs.Read(ctx, docName)
	if err != nil {
		return 0, queue{}, err
	}
	if rev == model.RevisionAbsent {
		return rev, queue{FormatVersion: FormatVersion}, nil
	}
	var q queue
	if err := json.Unmarshal(payload, &q); err != nil {
		return 0, queue{}, fmt.Errorf("%w: queue document does not decode: %v", model.ErrDocCorrupt, err)
	}
	if q.FormatVersion != FormatVersion {
		return 0, queue{}, fmt.Errorf("%w: queue document is version %d, this client writes %d", ErrFormatVersion, q.FormatVersion, FormatVersion)
	}
	if q.Entries == nil {
		q.Entries = []Entry{}
	}
	return rev, q, nil
}

// size reports the committed queue document's payload size.
func (s *Store) size(ctx context.Context) (int, error) {
	_, payload, err := s.docs.Read(ctx, docName)
	if err != nil {
		return 0, err
	}
	return len(payload), nil
}

// ValidateSendArgs checks one offline payload against the amg_send contract the
// gateway enforces, so an invalid send is refused before it occupies the queue.
// It returns the exact bytes to persist and the target for reporting.
func ValidateSendArgs(args json.RawMessage) (string, string, error) {
	trimmed := bytes.TrimSpace(args)
	if len(trimmed) == 0 || !json.Valid(trimmed) {
		return "", "", fmt.Errorf("%w: arguments must be one JSON value", ErrInvalidSendRequest)
	}
	var rawMap map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &rawMap); err != nil || rawMap == nil {
		return "", "", fmt.Errorf("%w: arguments must be a JSON object", ErrInvalidSendRequest)
	}
	for _, param := range []string{"app", "channel", "dedup_key", "mentions", "from"} {
		if _, exists := rawMap[param]; exists {
			return "", "", fmt.Errorf("%w: parameter %q is not part of amg_send; the sender identity is derived from the caller session", ErrInvalidSendRequest, param)
		}
	}
	var req model.SendRequest
	if err := json.Unmarshal(trimmed, &req); err != nil {
		return "", "", fmt.Errorf("%w: %v", ErrInvalidSendRequest, err)
	}
	if req.Format != "amg.message.v1" {
		return "", "", fmt.Errorf("%w: format must be amg.message.v1", ErrInvalidSendRequest)
	}
	if strings.TrimSpace(req.Target) == "" {
		return "", "", fmt.Errorf("%w: target is required", ErrInvalidSendRequest)
	}
	if raw, ok := rawMap["content"]; !ok || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return "", "", fmt.Errorf("%w: content is required", ErrInvalidSendRequest)
	}
	if raw, ok := rawMap["title"]; ok && !bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		var title string
		if err := json.Unmarshal(raw, &title); err != nil {
			return "", "", fmt.Errorf("%w: title must be a string", ErrInvalidSendRequest)
		}
	}
	if raw, ok := rawMap["data"]; ok && !bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
			return "", "", fmt.Errorf("%w: data must be a JSON object", ErrInvalidSendRequest)
		}
	}
	return string(trimmed), req.Target, nil
}

// PayloadHash is the stable content identity of a queued payload. It covers the
// exact bytes the queue stores and the flush replays, so an operation can never
// silently change content between enqueue and delivery.
func PayloadHash(payload string) string {
	sum := sha256.Sum256([]byte(payload))
	return "sha256:" + hex.EncodeToString(sum[:])
}

// trimDiagnostic bounds one stored error message so a long rejection keeps the
// transition headroom intact and the report stays readable.
func trimDiagnostic(message string) string {
	message = strings.TrimSpace(message)
	if len(message) <= maxDiagnosticBytes {
		return message
	}
	return message[:maxDiagnosticBytes] + "…"
}
