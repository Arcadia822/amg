package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/arcadia/amg/internal/model"
)

const (
	// maxPendingCreates bounds one connection's in-flight creation requests. A
	// full creation backlog is rejected before any frame is written, so
	// backpressure is explicit instead of an unbounded queue.
	maxPendingCreates = 64
	// maxPendingQueries bounds in-flight status and request-status lookups
	// separately from creations: a full creation backlog never starves the status
	// probes, and a probe burst never starves a creation.
	maxPendingQueries = 64
	// commandQueueDepth is how many written-ahead commands may wait for the
	// stream. It covers both pending budgets, so a full waiter set is never able
	// to block a queue send.
	commandQueueDepth   = maxPendingCreates + maxPendingQueries
	heartbeatInterval   = 15 * time.Second
	streamIdleTimeout   = 30 * time.Second
	streamWriteDeadline = 15 * time.Second
)

// rpcKind classifies one command for its pending quota: creations and
// status/query lookups each get their own budget, so a saturated one cannot
// block the other.
type rpcKind int

const (
	kindCreate rpcKind = iota
	kindQuery
)

func kindOf(method string) rpcKind {
	if method == "runtime.create_session" {
		return kindCreate
	}
	return kindQuery
}

type outboundState int

const (
	outboundQueued outboundState = iota
	outboundWriting
	outboundWritten
	outboundAbandoned
)

type outbound struct {
	frame model.HostCommandFrame
	state outboundState
	done  chan struct{}
}

type waiter struct {
	ch   chan model.HostRPC
	kind rpcKind
}

// Connection is the Hub side of one registered host generation: the command
// queue a host consumes over SSE and the waiters its POSTed results satisfy. A
// detached generation is dead: it can neither send a command nor satisfy a
// newer generation's waiter.
type Connection struct {
	hostID     string
	generation int64

	mu             sync.Mutex
	attached       bool
	closed         bool
	cause          string
	queue          chan *outbound
	waiters        map[int64]*waiter
	pendingCreates int
	pendingQueries int
	nextID         int64
	lastActive     time.Time

	dead      chan struct{}
	deadOnce  sync.Once
	ready     chan struct{}
	readyOnce sync.Once

	// onAttach runs once the ready frame reached the host: the directory stops
	// its attach deadline and starts the status probe there.
	onAttach func()
}

func newConnection(hostID string, generation int64) *Connection {
	return &Connection{
		hostID:     hostID,
		generation: generation,
		queue:      make(chan *outbound, commandQueueDepth),
		waiters:    map[int64]*waiter{},
		dead:       make(chan struct{}),
		ready:      make(chan struct{}),
	}
}

// Generation is the registration generation this connection belongs to.
func (c *Connection) Generation() int64 { return c.generation }

// Dead reports whether this generation can no longer carry commands.
func (c *Connection) Dead() bool {
	select {
	case <-c.dead:
		return true
	default:
		return false
	}
}

// Cause is the visible reason this connection ended, empty while it is live.
func (c *Connection) Cause() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cause
}

func (c *Connection) deathError() error {
	c.mu.Lock()
	cause := c.cause
	c.mu.Unlock()
	if cause == "" {
		cause = "host command stream is not available"
	}
	return errors.New(cause)
}

// Call enqueues one Runtime RPC and waits for the host's POSTed answer. The
// returned dispatched value is the delivery fact the caller records: false only
// when the frame provably never left the queue, true once the writer took it.
func (c *Connection) Call(ctx context.Context, method string, params any) (json.RawMessage, bool, error) {
	raw, err := json.Marshal(params)
	if err != nil {
		return nil, false, err
	}
	kind := kindOf(method)

	c.mu.Lock()
	if c.closed || !c.attached {
		cause := c.cause
		c.mu.Unlock()
		if cause == "" {
			cause = "host command stream is not ready"
		}
		return nil, false, errors.New(cause)
	}
	pending, limit := c.pendingCreates, maxPendingCreates
	if kind == kindQuery {
		pending, limit = c.pendingQueries, maxPendingQueries
	}
	if pending >= limit {
		c.mu.Unlock()
		return nil, false, fmt.Errorf("host %q has %d %s RPCs in flight; refusing before send", c.hostID, limit, kindName(kind))
	}
	c.notePendingLocked(kind, 1)
	c.nextID++
	id := c.nextID
	out := &outbound{
		frame: model.HostCommandFrame{
			Generation: c.generation,
			RPC:        model.HostRPC{JSONRPC: "2.0", ID: id, Method: method, Params: raw},
		},
		done: make(chan struct{}),
	}
	w := &waiter{ch: make(chan model.HostRPC, 1), kind: kind}
	c.waiters[id] = w
	c.mu.Unlock()

	// dropWaiter releases one waiter from its quota. The caller holds c.mu.
	dropWaiter := func(id int64) {
		w, ok := c.waiters[id]
		if !ok {
			return
		}
		delete(c.waiters, id)
		c.notePendingLocked(w.kind, -1)
	}

	select {
	case c.queue <- out:
	case <-c.dead:
		c.mu.Lock()
		dropWaiter(id)
		c.mu.Unlock()
		return nil, false, c.deathError()
	case <-ctx.Done():
		c.mu.Lock()
		dropWaiter(id)
		c.mu.Unlock()
		return nil, false, ctx.Err()
	}

	select {
	case <-out.done:
	case <-ctx.Done():
		c.mu.Lock()
		if out.state == outboundQueued {
			out.state = outboundAbandoned
			close(out.done)
			dropWaiter(id)
			c.mu.Unlock()
			return nil, false, ctx.Err()
		}
		dropWaiter(id)
		c.mu.Unlock()
		return nil, true, ctx.Err()
	}

	c.mu.Lock()
	state := out.state
	c.mu.Unlock()
	if state == outboundAbandoned {
		c.mu.Lock()
		dropWaiter(id)
		c.mu.Unlock()
		return nil, false, c.deathError()
	}

	select {
	case rpc := <-w.ch:
		if rpc.Error != nil {
			return nil, true, fmt.Errorf("host %q rpc error %d: %s", c.hostID, rpc.Error.Code, rpc.Error.Message)
		}
		return rpc.Result, true, nil
	case <-ctx.Done():
		c.mu.Lock()
		dropWaiter(id)
		c.mu.Unlock()
		return nil, true, ctx.Err()
	}
}

// Deliver matches one POSTed result to its waiter. A duplicate answer, or one
// for a waiter that already gave up, is a no-op: the creation fact was recorded
// once and is never re-applied.
func (c *Connection) Deliver(frame model.HostResultFrame) error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return ErrGenerationGone
	}
	w, ok := c.waiters[frame.RPC.ID]
	if ok {
		delete(c.waiters, frame.RPC.ID)
		c.notePendingLocked(w.kind, -1)
	}
	c.lastActive = time.Now()
	c.mu.Unlock()
	if !ok {
		return nil
	}
	select {
	case w.ch <- frame.RPC:
	default:
	}
	return nil
}

// Close ends this generation: queued commands are abandoned as provably unsent
// and every waiter is released with the cause. It is idempotent.
func (c *Connection) Close(cause string) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	c.cause = cause
	for drained := false; !drained; {
		select {
		case out := <-c.queue:
			if out.state == outboundQueued {
				out.state = outboundAbandoned
				close(out.done)
			}
		default:
			drained = true
		}
	}
	waiters := c.waiters
	c.waiters = map[int64]*waiter{}
	c.pendingCreates, c.pendingQueries = 0, 0
	c.mu.Unlock()

	for _, w := range waiters {
		select {
		case w.ch <- model.HostRPC{JSONRPC: "2.0", Error: &model.HostRPCError{Code: -32000, Message: cause}}:
		default:
		}
	}
	c.deadOnce.Do(func() { close(c.dead) })
}

// notePendingLocked adjusts one kind's pending count. The caller holds c.mu.
func (c *Connection) notePendingLocked(kind rpcKind, delta int) {
	if kind == kindCreate {
		c.pendingCreates += delta
	} else {
		c.pendingQueries += delta
	}
}

func kindName(kind rpcKind) string {
	if kind == kindCreate {
		return "create"
	}
	return "query"
}

// Serve writes the ready frame and then the generation's command stream. It is
// the only consumer of this connection; a second stream for the same generation
// is refused instead of splitting the queue.
func (c *Connection) Serve(w http.ResponseWriter, r *http.Request) error {
	flusher, ok := w.(http.Flusher)
	if !ok {
		return errors.New("streaming unavailable")
	}
	if !c.attach() {
		return errors.New("host command stream is already open")
	}

	rc := http.NewResponseController(w)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")

	ready, err := json.Marshal(model.HostReady{Version: model.HostTransportVersion, Generation: c.generation})
	if err != nil {
		c.Close("ready frame encoding failed")
		return err
	}
	if err := streamEvent(w, flusher, rc, "ready", ready); err != nil {
		c.Close("ready frame could not be written: " + err.Error())
		return err
	}
	c.markReady()

	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-r.Context().Done():
			c.Close("command stream ended by the host")
			return nil
		case <-c.dead:
			return nil
		case <-ticker.C:
			c.mu.Lock()
			idle := time.Since(c.lastActive) > streamIdleTimeout
			c.mu.Unlock()
			if idle {
				c.Close("no confirmable stream activity for 30s")
				return nil
			}
			if err := streamEvent(w, flusher, rc, "", nil); err != nil {
				c.Close("heartbeat write failed: " + err.Error())
				return nil
			}
		case out := <-c.queue:
			c.mu.Lock()
			if out.state == outboundAbandoned {
				c.mu.Unlock()
				continue
			}
			out.state = outboundWriting
			c.mu.Unlock()

			payload, merr := json.Marshal(out.frame)
			if merr == nil {
				merr = streamEvent(w, flusher, rc, "rpc", payload)
			}

			c.mu.Lock()
			if merr != nil {
				// The frame may have partially reached the stream: it stays
				// "possibly sent" for its caller, which is why the state is not
				// rewritten to abandoned here.
				close(out.done)
				c.mu.Unlock()
				c.Close("command write failed: " + merr.Error())
				return nil
			}
			out.state = outboundWritten
			c.lastActive = time.Now()
			close(out.done)
			c.mu.Unlock()
		}
	}
}

func (c *Connection) attach() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.attached {
		return false
	}
	c.attached = true
	c.lastActive = time.Now()
	return true
}

func (c *Connection) markReady() {
	c.readyOnce.Do(func() {
		close(c.ready)
		if c.onAttach != nil {
			go c.onAttach()
		}
	})
}

func streamEvent(w http.ResponseWriter, flusher http.Flusher, rc *http.ResponseController, event string, data []byte) error {
	_ = rc.SetWriteDeadline(time.Now().Add(streamWriteDeadline))
	var b strings.Builder
	if event == "" && data == nil {
		b.WriteString(": heartbeat\n\n")
	} else {
		if event != "" {
			b.WriteString("event: ")
			b.WriteString(event)
			b.WriteByte('\n')
		}
		if data != nil {
			b.WriteString("data: ")
			b.Write(data)
			b.WriteByte('\n')
		}
		b.WriteByte('\n')
	}
	if _, err := io.WriteString(w, b.String()); err != nil {
		return err
	}
	flusher.Flush()
	return nil
}
