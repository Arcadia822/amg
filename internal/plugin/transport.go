package plugin

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/arcadia/amg/pkg/model"
	sdk "github.com/arcadia/amg/pkg/plugin"
)

// reverseOpTimeout bounds one plugin-initiated operation (publish, subscribe,
// document read/commit) while it executes inside Core. It exists so a wedged
// Core cannot leak a handler goroutine forever; the operation itself is already
// bounded by Core's own pipeline.
const reverseOpTimeout = 60 * time.Second

// reverseHandlerLane bounds how many plugin-initiated requests are executing at
// once. The reader never executes a handler: a saturated lane rejects the next
// request asynchronously, so responses, control notifications and host
// callbacks keep flowing while every lane slot is busy.
const reverseHandlerLane = 64

// sessionFactQueryLimit bounds one session fact query. A channel reconciles the
// sessions it holds lanes for, so the query is small by construction; the bound
// exists so a runaway plugin cannot turn one reverse request into a full table
// scan of Core's sessions.
const sessionFactQueryLimit = 256

// wireFrame is one decoded JSON-RPC 2.0 line. Direction is derived from the
// fields: a method with an id is a request, a method without one is a
// notification, and anything else is a response to a request this side issued.
// The raw id pointer distinguishes an absent id from id=0.
type wireFrame struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      *int64          `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *sdk.WireError  `json:"error,omitempty"`
}

// rpcReply is one completed wait: a decoded frame delivered by the reader, or
// a local failure (EOF, teardown, cancellation).
type rpcReply struct {
	frame *wireFrame
	err   error
}

// boundScope is one live capability the plugin may exercise through reverse
// requests. A tool scope carries the real caller Core bound to the call; an App
// scope is the long-lived background capability with no caller at all.
type boundScope struct {
	appID  string
	tool   model.ToolCallScope
	app    model.AppContext
	caller model.CallerRef
}

// generation is the transport state of one plugin process generation. The
// reader owns stdout from spawn to exit and routes every frame: responses go
// to the pending waiter registered for their id, requests enter the handler
// lane, notifications are dispatched by name. Every map lives and dies with
// the generation, so no state can describe a process that is no longer live.
type generation struct {
	gen   int64
	host  *ExternalPluginHost
	pump  *bufio.Reader
	stdin io.WriteCloser

	// ended is closed after the reader observed the end of the stream and
	// failed every remaining waiter.
	ended chan struct{}

	// writeGate serializes whole frames. A frame including its newline is
	// written contiguously, so two frames can never interleave on the pipe.
	writeGate sync.Mutex

	// cancelCapable is set from the initialize handshake: only a plugin that
	// announced ctx.cancel support receives cancellation notifications.
	cancelCapable bool

	mu        sync.Mutex
	deadErr   error
	pending   map[int64]chan rpcReply
	retired   map[int64]struct{}
	nextID    int64
	scopes    map[string]*boundScope
	scopeSeq  int64
	teardowns []func()
	tornDown  bool

	handlers chan struct{}
}

func newGeneration(gen int64, host *ExternalPluginHost, pump *bufio.Reader, stdin io.WriteCloser) *generation {
	g := &generation{
		gen:      gen,
		host:     host,
		pump:     pump,
		stdin:    stdin,
		ended:    make(chan struct{}),
		pending:  make(map[int64]chan rpcReply),
		retired:  make(map[int64]struct{}),
		scopes:   make(map[string]*boundScope),
		handlers: make(chan struct{}, reverseHandlerLane),
	}
	go g.pumpLoop()
	return g
}

// pumpLoop is the single reader of one generation. It never runs a handler and
// never waits for a write, so a slow or blocked handler cannot stop responses
// or host callbacks from being delivered.
func (g *generation) pumpLoop() {
	for {
		line, err := g.readLine()
		if len(line) > 0 {
			g.route(line)
		}
		if err != nil {
			g.fail(fmt.Errorf("plugin %s: read rpc frame: %w", g.host.manifest.ID, err))
			close(g.ended)
			return
		}
	}
}

// readLine reads one newline-delimited frame of at most MaxFrameBytes. A frame
// larger than the bound is a protocol failure, not a truncated read.
func (g *generation) readLine() (string, error) {
	var buf []byte
	for {
		chunk, err := g.pump.ReadSlice('\n')
		buf = append(buf, chunk...)
		if len(buf) > sdk.MaxFrameBytes {
			return "", fmt.Errorf("frame exceeds %d bytes", sdk.MaxFrameBytes)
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

func (g *generation) route(line string) {
	var frame wireFrame
	if err := json.Unmarshal([]byte(strings.TrimSpace(line)), &frame); err != nil {
		g.host.recordErr(fmt.Errorf("unmarshal rpc frame: %w", err))
		return
	}
	switch {
	case frame.Method != "" && frame.ID != nil:
		g.dispatchRequest(frame)
	case frame.Method != "":
		g.handleNotification(frame)
	case frame.ID != nil:
		g.complete(*frame.ID, rpcReply{frame: &frame})
	case frame.Error != nil:
		// A peer's parse-error report names no request of ours; it is a
		// diagnostic, not a protocol violation.
	default:
		g.host.recordErr(errors.New("rpc frame carries neither method nor id"))
	}
}

// complete delivers one response frame to the waiter registered for its id.
// A response whose id belongs to an abandoned request is dropped exactly once;
// an unknown id is a protocol violation that never wakes a random waiter.
func (g *generation) complete(id int64, reply rpcReply) {
	g.mu.Lock()
	ch, ok := g.pending[id]
	if ok {
		delete(g.pending, id)
	} else if _, abandoned := g.retired[id]; abandoned {
		delete(g.retired, id)
		g.mu.Unlock()
		return
	} else {
		g.mu.Unlock()
		g.host.recordErr(fmt.Errorf("plugin %s replied to unknown request id %d", g.host.manifest.ID, id))
		return
	}
	g.mu.Unlock()
	ch <- reply
}

// fail marks the generation dead and releases every waiter exactly once. It is
// called by the reader on stream end and by teardown; whichever runs first
// wins, and later registrations are refused by the deadErr check.
func (g *generation) addTeardown(fn func()) {
	if fn == nil {
		return
	}
	g.mu.Lock()
	if g.deadErr != nil || g.tornDown {
		g.mu.Unlock()
		fn()
		return
	}
	g.teardowns = append(g.teardowns, fn)
	g.mu.Unlock()
}

func (g *generation) runTeardowns() {
	g.mu.Lock()
	if g.tornDown {
		g.mu.Unlock()
		return
	}
	g.tornDown = true
	fns := g.teardowns
	g.teardowns = nil
	g.mu.Unlock()
	for _, fn := range fns {
		fn()
	}
}

// fail marks the generation dead and releases every waiter exactly once. It is
// called by the reader on stream end and by teardown; whichever runs first
// wins, and later registrations are refused by the deadErr check.
func (g *generation) fail(err error) {
	g.mu.Lock()
	if g.deadErr == nil {
		g.deadErr = err
	}
	dead := g.deadErr
	pending := g.pending
	g.pending = make(map[int64]chan rpcReply)
	g.mu.Unlock()
	g.runTeardowns()
	for _, ch := range pending {
		ch <- rpcReply{err: dead}
	}
}

// request performs one host→plugin request on this generation. The pending
// entry is registered before the frame is written, so a reply that arrives
// instantly is never mistaken for an unknown response.
func (g *generation) request(ctx context.Context, method string, params any, result any) (bool, error) {
	g.mu.Lock()
	if g.deadErr != nil {
		err := g.deadErr
		g.mu.Unlock()
		return false, err
	}
	id := g.nextID
	g.nextID++
	wait := make(chan rpcReply, 1)
	g.pending[id] = wait
	g.mu.Unlock()

	frame := wireFrame{JSONRPC: "2.0", ID: &id, Method: method}
	if params != nil {
		raw, err := json.Marshal(params)
		if err != nil {
			g.abandon(id)
			return false, fmt.Errorf("marshal rpc params: %w", err)
		}
		frame.Params = raw
	}
	line, err := json.Marshal(frame)
	if err != nil {
		g.abandon(id)
		return false, fmt.Errorf("marshal rpc request: %w", err)
	}
	line = append(line, '\n')

	sent, err := g.write(ctx, line)
	if err != nil {
		if sent {
			// The frame reached the pipe, so the plugin may still answer it:
			// retire the id so a late reply is dropped, and tell the plugin to
			// stop working on it when it announced cancel support.
			g.retire(id)
			g.notifyCancel(id)
		} else {
			g.abandon(id)
		}
		return sent, err
	}

	select {
	case reply := <-wait:
		if reply.err != nil {
			return true, reply.err
		}
		if reply.frame.Error != nil {
			return true, sdk.ErrFromWire(reply.frame.Error)
		}
		if result != nil && len(reply.frame.Result) > 0 {
			if err := json.Unmarshal(reply.frame.Result, result); err != nil {
				return true, fmt.Errorf("unmarshal rpc result: %w", err)
			}
		}
		return true, nil
	case <-ctx.Done():
		g.retire(id)
		g.notifyCancel(id)
		return true, ctx.Err()
	}
}

// abandon forgets a request that was never written. Its id is not retired: no
// reply can exist for a frame that never reached the pipe.
func (g *generation) abandon(id int64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.pending, id)
}

// retire marks one written request as abandoned by its caller. A reply that
// arrives afterwards is dropped instead of waking a later call.
func (g *generation) retire(id int64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if _, ok := g.pending[id]; ok {
		delete(g.pending, id)
		g.retired[id] = struct{}{}
	}
}

// notifyCancel best-effort tells the plugin to stop working on an abandoned
// request. It is only sent to a plugin that announced the capability.
func (g *generation) notifyCancel(id int64) {
	g.mu.Lock()
	capable := g.cancelCapable
	dead := g.deadErr != nil
	g.mu.Unlock()
	if !capable || dead {
		return
	}
	_ = g.notify("ctx.cancel", map[string]any{"id": id})
}

// notify sends a fire-and-forget notification. The write is bounded so a
// plugin that stopped draining cannot pin the caller.
func (g *generation) notify(method string, params any) error {
	g.mu.Lock()
	dead := g.deadErr
	g.mu.Unlock()
	if dead != nil {
		return dead
	}
	frame := wireFrame{JSONRPC: "2.0", Method: method}
	if params != nil {
		raw, err := json.Marshal(params)
		if err != nil {
			return fmt.Errorf("marshal rpc params: %w", err)
		}
		frame.Params = raw
	}
	line, err := json.Marshal(frame)
	if err != nil {
		return fmt.Errorf("marshal rpc notification: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = g.write(ctx, append(line, '\n'))
	return err
}

// write writes one whole frame under the generation's write gate. A pipe the
// plugin stopped draining would otherwise hold the write forever: a blocked
// write cancels by stopping this exact generation, whose closed pipe releases
// the writer. An incomplete frame desynchronizes the stream, so the generation
// must not survive it.
func (g *generation) write(ctx context.Context, frame []byte) (bool, error) {
	g.writeGate.Lock()
	defer g.writeGate.Unlock()
	written := make(chan error, 1)
	go func() {
		_, err := g.stdin.Write(frame)
		written <- err
	}()
	select {
	case err := <-written:
		if err != nil {
			g.host.recordErr(err)
			return false, fmt.Errorf("write rpc frame: %w", err)
		}
		return true, nil
	case <-ctx.Done():
		// A frame that already reached the pipe is delivered, so a deadline
		// expiring in the same instant it completed must never be read as
		// "not sent": the write result is preferred whenever it is available.
		select {
		case err := <-written:
			if err != nil {
				g.host.recordErr(err)
				return false, fmt.Errorf("write rpc frame: %w", err)
			}
			return true, ctx.Err()
		default:
		}
		g.host.shutdownGeneration(g.gen, false)
		if err := <-written; err != nil {
			return false, ctx.Err()
		}
		return true, ctx.Err()
	}
}

// bindToolScope registers one tool-call capability for reverse requests and
// returns its scope id plus the release function. The id is unique within the
// generation, so a stale scope can never be addressed by a later call.
func (g *generation) bindToolScope(appID string, scope model.ToolCallScope) (string, func()) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.scopeSeq++
	id := "scp-" + strconv.FormatInt(g.gen, 10) + "-" + strconv.FormatInt(g.scopeSeq, 10)
	g.scopes[id] = &boundScope{appID: appID, tool: scope, caller: scope.Caller()}
	return id, func() { g.releaseScope(id) }
}

// bindAppScope registers one long-lived background capability.
func (g *generation) bindAppScope(appID string, app model.AppContext) (string, func()) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.scopeSeq++
	id := "scp-" + strconv.FormatInt(g.gen, 10) + "-" + strconv.FormatInt(g.scopeSeq, 10)
	g.scopes[id] = &boundScope{appID: appID, app: app}
	return id, func() { g.releaseScope(id) }
}

func (g *generation) releaseScope(id string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.scopes, id)
}

// lookupScope resolves one scope id and verifies the request named the App the
// scope is bound to. An unknown, released or foreign scope is refused.
func (g *generation) lookupScope(scopeID, appID string) (*boundScope, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	rec, ok := g.scopes[scopeID]
	if !ok {
		return nil, fmt.Errorf("scope %q is not active: %w", scopeID, model.ErrToolCallEnded)
	}
	if rec.appID != appID {
		return nil, fmt.Errorf("scope %q does not belong to app %q: %w", scopeID, appID, model.ErrForbidden)
	}
	return rec, nil
}

// dispatchRequest runs one plugin-initiated request in the handler lane. The
// reader itself never waits for a handler.
func (g *generation) dispatchRequest(frame wireFrame) {
	select {
	case g.handlers <- struct{}{}:
		go func() {
			defer func() { <-g.handlers }()
			g.serveInbound(frame)
		}()
	default:
		id := *frame.ID
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = g.writeResponse(ctx, id, nil, sdk.WireErrorFrom(sdk.ErrBusy))
		}()
	}
}

// handleNotification dispatches one known control notification. Unknown
// notifications are dropped without a response, per JSON-RPC.
func (g *generation) handleNotification(frame wireFrame) {
	switch frame.Method {
	case "ctx.cancel":
		// A plugin may retract its own pending work; nothing to do today.
	default:
		g.host.recordErr(fmt.Errorf("plugin %s sent unknown notification %q", g.host.manifest.ID, frame.Method))
	}
}

type reverseScopeParams struct {
	ScopeID string          `json:"scope_id"`
	AppID   string          `json:"app_id"`
	Input   json.RawMessage `json:"input"`
	StepID  string          `json:"step_id,omitempty"`
}

type stateReadResult struct {
	Revision string          `json:"revision"`
	Payload  json.RawMessage `json:"payload"`
}

type stateCommitResult struct {
	Revision string `json:"revision"`
}

// serveInbound executes one plugin-initiated request against the bound Core
// capability. Scope liveness is checked on every request; a scope that ended
// refuses everything with scope_expired.
func (g *generation) serveInbound(frame wireFrame) {
	id := *frame.ID
	var params reverseScopeParams
	if err := json.Unmarshal(frame.Params, &params); err != nil {
		g.replyErr(context.Background(), id, fmt.Errorf("invalid params: %w", err))
		return
	}
	rec, err := g.lookupScope(params.ScopeID, params.AppID)
	if err != nil {
		g.replyErr(context.Background(), id, err)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), reverseOpTimeout)
	defer cancel()

	switch frame.Method {
	case "ctx.publish":
		var event model.Event
		if err := json.Unmarshal(params.Input, &event); err != nil {
			g.replyErr(ctx, id, fmt.Errorf("invalid event: %w", err))
			return
		}
		var accepted model.Event
		if rec.tool != nil {
			accepted, err = rec.tool.Publish(ctx, event)
		} else {
			accepted, err = rec.app.Publish(ctx, event)
		}
		if err != nil {
			g.replyErr(ctx, id, err)
			return
		}
		_ = g.writeResponse(ctx, id, accepted, nil)

	case "ctx.channel.reply":
		if rec.tool == nil {
			g.replyErr(ctx, id, fmt.Errorf("background app scope has no called session, so it cannot verify a bot channel: %w", model.ErrForbidden))
			return
		}
		replier, ok := rec.tool.(model.BotChannelReplier)
		if !ok {
			g.replyErr(ctx, id, fmt.Errorf("app scope does not record bot channel replies: %w", model.ErrForbidden))
			return
		}
		var receipt model.BotChannelReply
		if err := json.Unmarshal(params.Input, &receipt); err != nil {
			g.replyErr(ctx, id, fmt.Errorf("invalid bot channel reply: %w", err))
			return
		}
		verification, err := replier.RecordBotChannelReply(ctx, receipt)
		if err != nil {
			g.replyErr(ctx, id, err)
			return
		}
		_ = g.writeResponse(ctx, id, verification, nil)
	case "ctx.channel.prepare":
		if rec.tool == nil {
			g.replyErr(ctx, id, fmt.Errorf("background app scope has no called session, so it cannot answer a bot channel: %w", model.ErrForbidden))
			return
		}
		responder, ok := rec.tool.(model.BotChannelResponder)
		if !ok {
			g.replyErr(ctx, id, fmt.Errorf("app scope cannot authorize a bot channel reply: %w", model.ErrForbidden))
			return
		}
		var req model.BotChannelReplyRequest
		if err := json.Unmarshal(params.Input, &req); err != nil {
			g.replyErr(ctx, id, fmt.Errorf("invalid bot channel reply request: %w", err))
			return
		}
		plan, err := responder.PrepareBotChannelReply(ctx, req)
		if err != nil {
			g.replyErr(ctx, id, err)
			return
		}
		_ = g.writeResponse(ctx, id, plan, nil)
	case "ctx.channel.abandon":
		if rec.tool == nil {
			g.replyErr(ctx, id, fmt.Errorf("background app scope has no called session, so it cannot release a bot channel claim: %w", model.ErrForbidden))
			return
		}
		abandoner, ok := rec.tool.(model.BotChannelReplyAbandoner)
		if !ok {
			g.replyErr(ctx, id, fmt.Errorf("app scope does not release bot channel claims: %w", model.ErrForbidden))
			return
		}
		var abandonment model.BotChannelAbandonment
		if err := json.Unmarshal(params.Input, &abandonment); err != nil {
			g.replyErr(ctx, id, fmt.Errorf("invalid bot channel abandonment: %w", err))
			return
		}
		if err := abandoner.AbandonBotChannelReply(ctx, abandonment); err != nil {
			g.replyErr(ctx, id, err)
			return
		}
		_ = g.writeResponse(ctx, id, map[string]any{"released": true}, nil)
	case "ctx.subscribe":
		if rec.tool == nil {
			g.replyErr(ctx, id, fmt.Errorf("background app scope cannot subscribe: %w", model.ErrForbidden))
			return
		}
		var req model.SubscriptionRequest
		if err := json.Unmarshal(params.Input, &req); err != nil {
			g.replyErr(ctx, id, fmt.Errorf("invalid subscription request: %w", err))
			return
		}
		sub, err := rec.tool.Subscribe(ctx, req)
		if err != nil {
			g.replyErr(ctx, id, err)
			return
		}
		_ = g.writeResponse(ctx, id, sub, nil)

	case "ctx.schedule":
		var req model.ScheduleRequest
		if err := json.Unmarshal(params.Input, &req); err != nil {
			g.replyErr(ctx, id, fmt.Errorf("invalid schedule request: %w", err))
			return
		}
		// The scope decides which schedule kinds are open: a tool call may
		// register its own single occurrence, and recurring authority belongs to
		// the App background scope.
		var scheduler model.SchedulerContext = rec.app
		if rec.tool != nil {
			scheduler = rec.tool
		}
		receipt, err := scheduler.Schedule(ctx, req)
		if err != nil {
			g.replyErr(ctx, id, err)
			return
		}
		_ = g.writeResponse(ctx, id, receipt, nil)

	case "ctx.schedule.cancel":
		var input struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(params.Input, &input); err != nil || strings.TrimSpace(input.ID) == "" {
			g.replyErr(ctx, id, fmt.Errorf("schedule id is required"))
			return
		}
		var scheduler model.SchedulerContext = rec.app
		if rec.tool != nil {
			scheduler = rec.tool
		}
		if err := scheduler.CancelSchedule(ctx, input.ID); err != nil {
			g.replyErr(ctx, id, err)
			return
		}
		_ = g.writeResponse(ctx, id, struct{}{}, nil)

	case "ctx.session.facts":
		var input struct {
			IDs []string `json:"ids"`
		}
		if err := json.Unmarshal(params.Input, &input); err != nil {
			g.replyErr(ctx, id, fmt.Errorf("invalid session fact query: %w", err))
			return
		}
		if len(input.IDs) > sessionFactQueryLimit {
			g.replyErr(ctx, id, fmt.Errorf("session fact query names %d ids, the limit is %d",
				len(input.IDs), sessionFactQueryLimit))
			return
		}
		// Both scope kinds answer here: a background App reconciles its own lanes
		// and a tool call describes the session it is acting for. The scope is
		// Core's object either way, so the ids select facts and never an identity.
		var scope model.AppContext = rec.app
		if rec.tool != nil {
			scope = rec.tool
		}
		facts, err := scope.SessionFacts(ctx, input.IDs)
		if err != nil {
			g.replyErr(ctx, id, err)
			return
		}
		if facts == nil {
			facts = []model.SessionFact{}
		}
		_ = g.writeResponse(ctx, id, facts, nil)

	case "ctx.state.read":
		var input struct {
			Doc string `json:"doc"`
		}
		if err := json.Unmarshal(params.Input, &input); err != nil || strings.TrimSpace(input.Doc) == "" {
			g.replyErr(ctx, id, fmt.Errorf("invalid document read: %w", model.ErrDocInvalid))
			return
		}
		rev, payload, err := g.scopeStore(rec).Read(ctx, model.DocName(input.Doc))
		if err != nil {
			g.replyErr(ctx, id, err)
			return
		}
		_ = g.writeResponse(ctx, id, stateReadResult{
			Revision: strconv.FormatUint(uint64(rev), 10),
			Payload:  payload,
		}, nil)

	case "ctx.state.commit":
		var input struct {
			Doc      string          `json:"doc"`
			Expected string          `json:"expected"`
			Payload  json.RawMessage `json:"payload"`
		}
		if err := json.Unmarshal(params.Input, &input); err != nil {
			g.replyErr(ctx, id, fmt.Errorf("invalid document commit: %w", model.ErrDocInvalid))
			return
		}
		expected, err := strconv.ParseUint(input.Expected, 10, 64)
		if err != nil {
			g.replyErr(ctx, id, fmt.Errorf("invalid expected revision %q: %w", input.Expected, model.ErrDocInvalid))
			return
		}
		rev, err := g.scopeStore(rec).Commit(ctx, model.DocName(input.Doc), model.DocRevision(expected), input.Payload)
		if err != nil {
			g.replyErr(ctx, id, err)
			return
		}
		_ = g.writeResponse(ctx, id, stateCommitResult{Revision: strconv.FormatUint(uint64(rev), 10)}, nil)

	default:
		_ = g.writeResponse(ctx, id, nil, &sdk.WireError{Code: sdk.CodeMethodNotFound, Message: fmt.Sprintf("unknown method %q", frame.Method)})
	}
}

func (g *generation) scopeStore(rec *boundScope) model.DocumentStore {
	if rec.tool != nil {
		return rec.tool.Store()
	}
	return rec.app.Store()
}

func (g *generation) replyErr(ctx context.Context, id int64, err error) {
	_ = g.writeResponse(ctx, id, nil, sdk.WireErrorFrom(err))
}

func (g *generation) writeResponse(ctx context.Context, id int64, result any, werr *sdk.WireError) error {
	frame := wireFrame{JSONRPC: "2.0", ID: &id, Error: werr}
	if werr == nil && result != nil {
		raw, err := json.Marshal(result)
		if err != nil {
			frame.Error = &sdk.WireError{Code: sdk.CodeInternalError, Message: fmt.Sprintf("marshal rpc result: %v", err)}
		} else {
			frame.Result = raw
		}
	}
	line, err := json.Marshal(frame)
	if err != nil {
		return fmt.Errorf("marshal rpc response: %w", err)
	}
	writeCtx := ctx
	if writeCtx == nil {
		writeCtx = context.Background()
	}
	_, err = g.write(writeCtx, append(line, '\n'))
	return err
}

// call performs one host→plugin request, discarding the dispatched fact.
func (g *generation) call(ctx context.Context, method string, params any, result any) error {
	_, err := g.request(ctx, method, params, result)
	return err
}
