package channel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

// LaneDoc is the one App-scoped document a channel keeps its threads in. A lane
// is the durable answer to "which thread belongs to which session": it is written
// once when the thread is created and read by every later reply, so a process
// restart does not turn the human's next message into an unrelated event.
const LaneDoc model.DocName = "lane.records"

// LaneChannelPrefix namespaces the channel of one lane thread. An event that
// belongs to a lane thread carries "thread.<thread id>", so a per-lane
// subscription matches exactly that thread and never another channel's scheme.
const LaneChannelPrefix = "thread."

// Lane statuses. An open lane is the one a session is currently reachable in;
// a closed lane only keeps the record so a late reply is still attributed.
const (
	LaneStatusOpen   = "open"
	LaneStatusClosed = "closed"
)

// Lane rendered states: what the status card currently shows. They are stored so
// a patch is written only when the state actually changed.
const (
	LaneStateConnecting = "connecting"
	LaneStateOnline     = "online"
	LaneStateOffline    = "offline"
	LaneStateEnded      = "ended"
	LaneStateUnknown    = "unknown"
)

// laneEndedSessionStatus is the persisted session status of an ended session. It
// is the same string Core writes and reads back on SessionFact.Status.
const laneEndedSessionStatus = "ended"

// LaneMax bounds the document. Every session may own one open lane, and sessions
// come and go, so the cap trims the oldest closed record first and refuses a new
// lane only when nothing can be trimmed. The cap is deliberately a record count
// rather than an age: an open lane is the only record that routes a human's reply
// back, so it is never dropped by time.
const LaneMax = 256

// ErrLaneFull reports that the document holds as many lanes as it may and none of
// them is closed. The caller must refuse the new thread before it is created: a
// thread without a record could never be reached again.
var ErrLaneFull = errors.New("thread lanes: the record is full")

// ErrLaneOpen reports a second open lane for one session. A session has exactly
// one thread, so the caller must reuse the existing lane instead.
var ErrLaneOpen = errors.New("thread lanes: the session already has an open lane")

// Lane is one session's thread on the platform: the conversation it lives in, the
// platform identities needed to reply into it, and the channel every event of that
// thread carries. It holds no credential and no message body.
type Lane struct {
	ID              string    `json:"id"`
	SessionID       string    `json:"session_id"`
	ResourceID      string    `json:"resource_id,omitempty"`
	ChatID          string    `json:"chat_id"`
	RootMessageID   string    `json:"root_message_id"`
	ThreadMessageID string    `json:"thread_message_id"`
	ThreadID        string    `json:"thread_id"`
	Channel         string    `json:"channel"`
	Status          string    `json:"status"`
	Rendered        string    `json:"rendered"`
	CreatedAt       time.Time `json:"created_at"`
	UpdatedAt       time.Time `json:"updated_at"`
}

// Open reports whether this lane still routes replies.
func (l Lane) Open() bool { return l.Status == LaneStatusOpen }

// LaneChannel is the channel of one lane thread. An empty thread id yields an
// empty channel: a record without a thread can never route anything, and a
// fabricated channel name would match an unrelated thread.
func LaneChannel(threadID string) string {
	threadID = strings.TrimSpace(threadID)
	if threadID == "" {
		return ""
	}
	return LaneChannelPrefix + threadID
}

// LaneState maps one session fact onto the state a card renders. A missing fact
// is unknown rather than offline: an absent fact is not evidence that messages go
// nowhere, and claiming the session is reachable would be just as wrong.
func LaneState(fact *model.SessionFact) string {
	switch {
	case fact == nil:
		return LaneStateUnknown
	case fact.Status == laneEndedSessionStatus:
		return LaneStateEnded
	case fact.EndpointOnline:
		return LaneStateOnline
	default:
		return LaneStateOffline
	}
}

// ValidLaneState reports whether a state is one the card can render.
func ValidLaneState(state string) bool {
	switch state {
	case LaneStateConnecting, LaneStateOnline, LaneStateOffline, LaneStateEnded, LaneStateUnknown:
		return true
	default:
		return false
	}
}

// laneDoc is the stored shape. The lanes are keyed by their own id so a rewrite
// of one record never reorders or rewrites another.
type laneDoc struct {
	Version int             `json:"version"`
	Lanes   map[string]Lane `json:"lanes"`
}

const laneDocVersion = 1

// LaneBook is a channel's lane store over the App document store. Every mutation
// is a compare-and-set retry loop: the document is shared by the tool call that
// creates a lane and the status watcher that re-renders its card, and a lost
// update would either orphan a thread or repaint a stale state.
type LaneBook struct {
	store      model.DocumentStore
	doc        model.DocName
	resourceID string
	now        func() time.Time
	// attempts bounds the CAS retry loop, so a permanently contended document
	// fails visibly instead of spinning.
	attempts int
}

// NewLaneBook binds a store. A nil store yields a book whose every operation
// reports the missing capability, which is what a caller without an activated App
// scope has.
func NewLaneBook(store model.DocumentStore) *LaneBook {
	return &LaneBook{store: store, doc: LaneDoc, now: time.Now, attempts: 32}
}

func NewResourceLaneBook(store model.DocumentStore, resourceID string) *LaneBook {
	book := NewLaneBook(store)
	book.resourceID = resourceID
	return book
}

// Open returns every open lane, oldest first.
func (b *LaneBook) Open(ctx context.Context) ([]Lane, error) {
	lanes, err := b.load(ctx)
	if err != nil {
		return nil, err
	}
	open := make([]Lane, 0, len(lanes))
	for _, lane := range lanes {
		if lane.Open() && (b.resourceID == "" || lane.ResourceID == "" || lane.ResourceID == b.resourceID) {
			open = append(open, lane)
		}
	}
	sortLanes(open)
	return open, nil
}

// OpenFor returns the open lane of one session. A closed lane is reported as
// absent: its thread no longer routes anything.
func (b *LaneBook) OpenFor(ctx context.Context, sessionID string) (Lane, bool, error) {
	wanted := strings.TrimSpace(sessionID)
	if wanted == "" {
		return Lane{}, false, nil
	}
	open, err := b.Open(ctx)
	if err != nil {
		return Lane{}, false, err
	}
	for _, lane := range open {
		if lane.SessionID == wanted {
			return lane, true, nil
		}
	}
	return Lane{}, false, nil
}

// CheckRoom reports whether one more lane would fit. It exists so a caller can
// refuse a new thread before anything is created on the platform: a thread whose
// record cannot be stored could never be reached by a later reply.
func (b *LaneBook) CheckRoom(ctx context.Context) error {
	lanes, err := b.load(ctx)
	if err != nil {
		return err
	}
	if _, ok := evictableLane(lanes); len(lanes) >= LaneMax && !ok {
		return fmt.Errorf("%w: %d lanes are recorded and every one of them is open", ErrLaneFull, len(lanes))
	}
	return nil
}

// Create records one new lane. A session may own only one open lane, and the
// document keeps at most LaneMax records: the oldest closed record is trimmed to
// make room, and a document whose records are all open refuses the creation
// instead of silently dropping a lane that still routes replies.
func (b *LaneBook) Create(ctx context.Context, lane Lane) error {
	lane.ID = strings.TrimSpace(lane.ID)
	lane.SessionID = strings.TrimSpace(lane.SessionID)
	if lane.ID == "" || lane.SessionID == "" {
		return errors.New("thread lane: id and session id are required")
	}
	if strings.TrimSpace(lane.Channel) == "" {
		return errors.New("thread lane: channel is required")
	}
	if lane.Status == "" {
		lane.Status = LaneStatusOpen
	}
	if lane.Rendered == "" {
		lane.Rendered = LaneStateUnknown
	}
	if !ValidLaneState(lane.Rendered) {
		return fmt.Errorf("thread lane %q: unknown rendered state %q", lane.ID, lane.Rendered)
	}
	if lane.CreatedAt.IsZero() {
		lane.CreatedAt = b.now().UTC()
	}
	lane.UpdatedAt = b.now().UTC()

	return b.mutate(ctx, func(lanes map[string]Lane) (map[string]Lane, error) {
		if _, exists := lanes[lane.ID]; exists {
			return lanes, fmt.Errorf("thread lane %q already recorded", lane.ID)
		}
		if lane.Open() {
			for _, existing := range lanes {
				if existing.SessionID == lane.SessionID && existing.ResourceID == lane.ResourceID && existing.Open() {
					return lanes, fmt.Errorf("%w: session %s owns lane %s", ErrLaneOpen, lane.SessionID, existing.ID)
				}
			}
		}
		updated := make(map[string]Lane, len(lanes)+1)
		for id, existing := range lanes {
			updated[id] = existing
		}
		updated[lane.ID] = lane
		for len(updated) > LaneMax {
			oldestID, ok := evictableLane(updated)
			if !ok {
				return lanes, fmt.Errorf("%w: %d lanes are recorded and every one of them is open", ErrLaneFull, len(updated))
			}
			delete(updated, oldestID)
		}
		return updated, nil
	})
}

// MarkRendered records what one lane's card now shows. The state is stored only
// when the card patch succeeded, so a failed patch is repainted on the next
// reconciliation instead of being remembered as rendered. An ended session closes
// the lane in the same write: the thread can never route to that session again.
func (b *LaneBook) MarkRendered(ctx context.Context, laneID, state string) (bool, error) {
	if !ValidLaneState(state) {
		return false, fmt.Errorf("thread lane %q: unknown rendered state %q", laneID, state)
	}
	changed := false
	err := b.mutate(ctx, func(lanes map[string]Lane) (map[string]Lane, error) {
		lane, ok := lanes[laneID]
		if !ok || !lane.Open() {
			return lanes, errLaneUnchanged
		}
		wantStatus := LaneStatusOpen
		if state == LaneStateEnded {
			wantStatus = LaneStatusClosed
		}
		if lane.Rendered == state && lane.Status == wantStatus {
			return lanes, errLaneUnchanged
		}
		lane.Rendered = state
		lane.UpdatedAt = b.now().UTC()
		if state == LaneStateEnded {
			lane.Status = LaneStatusClosed
		}
		lanes[laneID] = lane
		changed = true
		return lanes, nil
	})
	if errors.Is(err, errLaneUnchanged) {
		return false, nil
	}
	return changed, err
}

// Close retires one lane without changing what its card shows. It is used when a
// lane must stop routing replies for a reason the card cannot describe.
func (b *LaneBook) Close(ctx context.Context, laneID string) error {
	return b.mutate(ctx, func(lanes map[string]Lane) (map[string]Lane, error) {
		lane, ok := lanes[laneID]
		if !ok || !lane.Open() {
			return lanes, errLaneUnchanged
		}
		lane.Status = LaneStatusClosed
		lane.UpdatedAt = b.now().UTC()
		lanes[laneID] = lane
		return lanes, nil
	})
}

// errLaneUnchanged makes a mutation a no-op that still counted as a successful
// CAS, so the retry loop stops instead of reapplying an idempotent write.
var errLaneUnchanged = errors.New("thread lane unchanged")

// evictableLane returns the oldest closed lane, which is the one record a new
// lane may displace.
func evictableLane(lanes map[string]Lane) (string, bool) {
	oldest := ""
	var oldestAt time.Time
	for id, lane := range lanes {
		if lane.Open() {
			continue
		}
		if oldest == "" || lane.CreatedAt.Before(oldestAt) || (lane.CreatedAt.Equal(oldestAt) && id < oldest) {
			oldest, oldestAt = id, lane.CreatedAt
		}
	}
	return oldest, oldest != ""
}

func sortLanes(lanes []Lane) {
	sort.SliceStable(lanes, func(i, j int) bool {
		if lanes[i].CreatedAt.Equal(lanes[j].CreatedAt) {
			return lanes[i].ID < lanes[j].ID
		}
		return lanes[i].CreatedAt.Before(lanes[j].CreatedAt)
	})
}

// mutate runs one compare-and-set against the lane document. A conflict is
// retried, because every writer here is a short local mutation of a small
// document; exhausting the retries is a real failure the caller must see.
func (b *LaneBook) mutate(ctx context.Context, apply func(map[string]Lane) (map[string]Lane, error)) error {
	if b == nil || b.store == nil {
		return errors.New("thread lane store is unavailable: no App scope is activated")
	}
	for range b.attempts {
		rev, payload, err := b.store.Read(ctx, b.doc)
		if err != nil {
			return fmt.Errorf("read thread lanes: %w", err)
		}
		lanes, err := decodeLanes(payload)
		if err != nil {
			return err
		}
		updated, applyErr := apply(lanes)
		if errors.Is(applyErr, errLaneUnchanged) {
			return nil
		}
		if applyErr != nil {
			return applyErr
		}
		raw, err := json.Marshal(laneDoc{Version: laneDocVersion, Lanes: updated})
		if err != nil {
			return fmt.Errorf("encode thread lanes: %w", err)
		}
		if _, err := b.store.Commit(ctx, b.doc, rev, raw); err != nil {
			if errors.Is(err, model.ErrDocConflict) {
				continue
			}
			return fmt.Errorf("commit thread lanes: %w", err)
		}
		return nil
	}
	return fmt.Errorf("thread lanes: gave up after %d concurrent updates", b.attempts)
}

func (b *LaneBook) load(ctx context.Context) (map[string]Lane, error) {
	if b == nil || b.store == nil {
		return nil, errors.New("thread lane store is unavailable: no App scope is activated")
	}
	_, payload, err := b.store.Read(ctx, b.doc)
	if err != nil {
		return nil, fmt.Errorf("read thread lanes: %w", err)
	}
	return decodeLanes(payload)
}

func decodeLanes(payload json.RawMessage) (map[string]Lane, error) {
	if len(strings.TrimSpace(string(payload))) == 0 {
		return map[string]Lane{}, nil
	}
	var doc laneDoc
	if err := json.Unmarshal(payload, &doc); err != nil {
		return nil, fmt.Errorf("decode thread lanes: %w", err)
	}
	if doc.Version != laneDocVersion {
		return nil, fmt.Errorf("thread lanes: unsupported document version %d", doc.Version)
	}
	if doc.Lanes == nil {
		return map[string]Lane{}, nil
	}
	return doc.Lanes, nil
}
