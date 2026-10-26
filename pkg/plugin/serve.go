package plugin

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
)

// toolLane bounds concurrent tool calls. Callbacks (normalize, recognize,
// dispatch, runtime queries, activation) never enter this lane, so they keep
// completing while every tool slot is busy.
const toolLane = 32

// wireFrame is one decoded JSON-RPC 2.0 line arriving from the gateway. The
// raw id pointer distinguishes an absent id from id=0.
type wireFrame struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      *int64          `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *WireError      `json:"error,omitempty"`
}

type rpcReply struct {
	frame *wireFrame
	err   error
}

type callerWire struct {
	SessionID   string `json:"session_id"`
	OwnerID     string `json:"owner_id"`
	OperationID string `json:"operation_id"`
}

type reverseParams struct {
	ScopeID string          `json:"scope_id"`
	AppID   string          `json:"app_id"`
	Input   json.RawMessage `json:"input"`
	StepID  string          `json:"step_id,omitempty"`
}

// conn is one live connection to the gateway: the single reader, the pending
// table of this plugin's own requests, the write gate, and the tables of live
// scopes and cancellable inbound requests. Everything is confined to one
// process generation; a restart starts from scratch.
type conn struct {
	in  *bufio.Reader
	out io.Writer

	writeGate sync.Mutex

	handlers *Handlers
	apps     map[string]*App

	mu          sync.Mutex
	pending     map[int64]chan rpcReply
	retired     map[int64]struct{}
	nextID      int64
	cancels     map[int64]context.CancelFunc
	backgrounds map[string]context.CancelFunc
	deadErr     error

	ended chan struct{}

	// active holds the activated background App scopes by scope id, so an ask
	// handler receives the App's real AppContext.
	active map[string]*remoteApp

	// stopped ends the read loop: a shutdown request closes it after its
	// response, so Serve returns even while the gateway keeps stdin open.
	stopped  chan struct{}
	stopOnce sync.Once

	toolLane chan struct{}
}

func newConn(h *Handlers, in io.Reader, out io.Writer) (*conn, error) {
	if h == nil {
		return nil, errors.New("plugin: Handlers must not be nil")
	}
	apps := make(map[string]*App, len(h.Apps))
	for i := range h.Apps {
		app := &h.Apps[i]
		if strings.TrimSpace(app.ID) == "" {
			return nil, errors.New("plugin: every App needs a non-empty ID")
		}
		if _, dup := apps[app.ID]; dup {
			return nil, fmt.Errorf("plugin: app %q declared twice", app.ID)
		}
		for _, tool := range app.Tools {
			if strings.TrimSpace(tool.Name) == "" || tool.Handler == nil {
				return nil, fmt.Errorf("plugin: app %q has a tool without a name or handler", app.ID)
			}
		}
		apps[app.ID] = app
	}
	for _, rt := range h.Runtimes {
		if strings.TrimSpace(rt.ID) == "" {
			return nil, errors.New("plugin: every Runtime needs a non-empty ID")
		}
	}
	if len(h.Behaviors) > 0 && h.Dispatch == nil {
		return nil, errors.New("plugin: Behaviors are declared but Dispatch is nil")
	}
	declaresAsk, hasAskHandler := false, h.Ask != nil
	for i := range h.Apps {
		if h.Apps[i].Ask != nil {
			declaresAsk = true
		}
	}
	if declaresAsk != hasAskHandler {
		return nil, errors.New("plugin: an App that declares Ask needs Handlers.Ask, and a handler needs a declared capability")
	}
	return &conn{
		in:          bufio.NewReader(in),
		out:         out,
		handlers:    h,
		apps:        apps,
		pending:     make(map[int64]chan rpcReply),
		retired:     make(map[int64]struct{}),
		cancels:     make(map[int64]context.CancelFunc),
		backgrounds: make(map[string]context.CancelFunc),
		active:      make(map[string]*remoteApp),
		ended:       make(chan struct{}),
		stopped:     make(chan struct{}),
		toolLane:    make(chan struct{}, toolLane),
	}, nil
}

// Serve runs the plugin protocol on stdin/stdout until the gateway shuts the
// process down or the stream ends.
func Serve(h *Handlers) error {
	c, err := newConn(h, os.Stdin, os.Stdout)
	if err != nil {
		return err
	}
	return c.serve()
}

func (c *conn) serve() error {
	type readResult struct {
		line string
		err  error
	}
	incoming := make(chan readResult)
	go func() {
		for {
			line, err := c.readLine()
			select {
			case incoming <- readResult{line: line, err: err}:
			case <-c.stopped:
				return
			}
			if err != nil {
				return
			}
		}
	}()
	for {
		select {
		case <-c.stopped:
			// The shutdown response was written; this process is done even
			// though the gateway may keep stdin open.
			return nil
		case res := <-incoming:
			if len(res.line) > 0 {
				c.route(res.line)
			}
			if res.err != nil {
				c.fail(fmt.Errorf("%s: %w", ErrProcessExited, res.err))
				if errors.Is(res.err, io.EOF) {
					// The gateway closed stdin: a normal end of this process.
					return nil
				}
				return res.err
			}
		}
	}
}

// readLine reads one newline-delimited frame of at most MaxFrameBytes.
func (c *conn) readLine() (string, error) {
	var buf []byte
	for {
		chunk, err := c.in.ReadSlice('\n')
		buf = append(buf, chunk...)
		if len(buf) > MaxFrameBytes {
			return "", fmt.Errorf("frame exceeds %d bytes", MaxFrameBytes)
		}
		switch {
		case err == nil:
			return strings.TrimSuffix(string(buf), "\n"), nil
		case errors.Is(err, bufio.ErrBufferFull):
			continue
		default:
			return string(buf), err
		}
	}
}

func (c *conn) route(line string) {
	var frame wireFrame
	if err := json.Unmarshal([]byte(strings.TrimSpace(line)), &frame); err != nil {
		// A frame that cannot be parsed has no id to answer, but the gateway
		// still learns the line was rejected instead of waiting on silence.
		c.respondParseError(err)
		return
	}
	switch {
	case frame.Method != "" && frame.ID != nil:
		// The cancel slot exists before the handler starts, so a ctx.cancel
		// that arrives in the same read as its request is never dropped.
		ctx, cancel := context.WithCancel(context.Background())
		c.registerCancel(*frame.ID, cancel)
		go c.serveInbound(ctx, frame)
	case frame.Method != "":
		c.handleNotification(frame)
	case frame.ID != nil:
		c.complete(*frame.ID, rpcReply{frame: &frame})
	default:
	}
}

// respondParseError answers one unparsable line with the standard parse error.
func (c *conn) respondParseError(err error) {
	frame := wireFrame{
		JSONRPC: "2.0",
		Error:   &WireError{Code: CodeParseError, Message: fmt.Sprintf("parse error: %v", err)},
	}
	line, marshalErr := json.Marshal(frame)
	if marshalErr != nil {
		return
	}
	_ = c.write(append(line, '\n'))
}

func (c *conn) complete(id int64, reply rpcReply) {
	c.mu.Lock()
	ch, ok := c.pending[id]
	if ok {
		delete(c.pending, id)
	} else if _, abandoned := c.retired[id]; abandoned {
		delete(c.retired, id)
		c.mu.Unlock()
		return
	} else {
		c.mu.Unlock()
		return
	}
	c.mu.Unlock()
	ch <- reply
}

func (c *conn) fail(err error) {
	c.mu.Lock()
	if c.deadErr == nil {
		c.deadErr = err
		close(c.ended)
	}
	dead := c.deadErr
	pending := c.pending
	c.pending = make(map[int64]chan rpcReply)
	c.mu.Unlock()
	for _, ch := range pending {
		ch <- rpcReply{err: dead}
	}
}

// request performs one plugin→gateway request and decodes its result.
func (c *conn) request(ctx context.Context, method string, params any, result any) error {
	c.mu.Lock()
	if c.deadErr != nil {
		err := c.deadErr
		c.mu.Unlock()
		return err
	}
	id := c.nextID
	c.nextID++
	wait := make(chan rpcReply, 1)
	c.pending[id] = wait
	c.mu.Unlock()

	frame := wireFrame{JSONRPC: "2.0", ID: &id, Method: method}
	if params != nil {
		raw, err := json.Marshal(params)
		if err != nil {
			c.abandon(id)
			return fmt.Errorf("marshal rpc params: %w", err)
		}
		frame.Params = raw
	}
	line, err := json.Marshal(frame)
	if err != nil {
		c.abandon(id)
		return fmt.Errorf("marshal rpc request: %w", err)
	}
	if err := c.write(append(line, '\n')); err != nil {
		c.abandon(id)
		return err
	}

	select {
	case reply := <-wait:
		if reply.err != nil {
			return reply.err
		}
		if reply.frame.Error != nil {
			return ErrFromWire(reply.frame.Error)
		}
		if result != nil && len(reply.frame.Result) > 0 {
			if err := json.Unmarshal(reply.frame.Result, result); err != nil {
				return fmt.Errorf("unmarshal rpc result: %w", err)
			}
		}
		return nil
	case <-ctx.Done():
		// A complete request frame was written, so the gateway may still be
		// working on it: the outcome is unknown to this caller.
		c.retire(id)
		return fmt.Errorf("%s: %w", ErrResultUnknown, ctx.Err())
	}
}

func (c *conn) abandon(id int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.pending, id)
}

func (c *conn) retire(id int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.pending[id]; ok {
		delete(c.pending, id)
		c.retired[id] = struct{}{}
	}
}

// write writes one whole frame under the connection's write gate, so two
// frames can never interleave on stdout.
func (c *conn) write(frame []byte) error {
	c.writeGate.Lock()
	defer c.writeGate.Unlock()
	if _, err := c.out.Write(frame); err != nil {
		return fmt.Errorf("write rpc frame: %w", err)
	}
	return nil
}

func (c *conn) respond(id int64, result any, werr *WireError) {
	frame := wireFrame{JSONRPC: "2.0", ID: &id, Error: werr}
	if werr == nil && result != nil {
		raw, err := json.Marshal(result)
		if err != nil {
			frame.Error = &WireError{Code: CodeInternalError, Message: fmt.Sprintf("marshal rpc result: %v", err)}
		} else {
			frame.Result = raw
		}
	}
	line, err := json.Marshal(frame)
	if err != nil {
		return
	}
	_ = c.write(append(line, '\n'))
}

// handleNotification dispatches one gateway control notification. ctx.cancel
// cancels the inbound request with the named id; unknown notifications are
// dropped without a response, per JSON-RPC.
func (c *conn) handleNotification(frame wireFrame) {
	switch frame.Method {
	case "ctx.cancel":
		var params struct {
			ID *int64 `json:"id"`
		}
		if err := json.Unmarshal(frame.Params, &params); err != nil || params.ID == nil {
			return
		}
		c.mu.Lock()
		cancel := c.cancels[*params.ID]
		delete(c.cancels, *params.ID)
		c.mu.Unlock()
		if cancel != nil {
			cancel()
		}
	default:
	}
}

// registerCancel records the cancel function of one inbound request so a
// later ctx.cancel notification can retire it.
func (c *conn) registerCancel(id int64, cancel context.CancelFunc) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cancels[id] = cancel
}

func (c *conn) unregisterCancel(id int64) {
	c.mu.Lock()
	cancel := c.cancels[id]
	delete(c.cancels, id)
	c.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// stop ends the read loop so a shutdown response can be the last frame this
// process handles while stdin stays open.
func (c *conn) stop() {
	c.stopOnce.Do(func() { close(c.stopped) })
}

func (c *conn) appByID(id string) *App {
	return c.apps[id]
}

// activeApp resolves the activated background scope of one App.
func (c *conn) activeApp(appID string) *remoteApp {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, proxy := range c.active {
		if proxy.appID == appID {
			return proxy
		}
	}
	return nil
}
