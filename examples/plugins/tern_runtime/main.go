package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"
)

// readOnlyLaneSlots bounds how many read-only requests are answered at once. The
// ceiling is a resource guard, not a queue: a full lane never makes the read loop
// wait for a slot, and a token is claimed before its goroutine exists so the lane
// — not an unbounded spawn — is what bounds concurrent handlers.
const readOnlyLaneSlots = 4

// maxRPCFrameBytes bounds one incoming JSON-RPC frame read from stdin.
//
// A create request carries up to maxInitialInputBytes (5 MiB) of composed initial
// input. When formatted into a JSON-RPC request frame, JSON escaping (e.g. quotes,
// newlines, backslashes, or unicode sequences) and envelope overhead expand the
// wire line beyond 5 MiB.
//
// 32 MiB provides ample headroom for any legitimate composed input under worst-case
// JSON escaping while retaining a firm bound against unbounded memory exhaustion.
const maxRPCFrameBytes = 32 * 1024 * 1024

func main() {
	cfg, err := LoadConfig()
	if err != nil {
		fmt.Fprintf(os.Stderr, "tern_runtime: %v\n", err)
		os.Exit(1)
	}

	journal, err := NewJournal(cfg.JournalPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "tern_runtime: failed to open journal: %v\n", err)
		os.Exit(1)
	}

	provider := NewProvider(cfg, journal)

	rootCtx, rootCancel := context.WithCancel(context.Background())
	defer rootCancel()

	// Ephemeral native CLI invocations run under rootCtx so that SIGINT, SIGTERM,
	// or stdin closure can cancel them and kill their process groups. Long-lived
	// processes (the Tern daemon and actual OMP sessions) live in their own process
	// groups and are never signalled from here.
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigChan)

	go func() {
		select {
		case <-sigChan:
			rootCancel()
			_ = os.Stdin.Close()
		case <-rootCtx.Done():
		}
	}()

	sink := &frameSink{}
	reads := newReadLane(readOnlyLaneSlots)
	creates := &createLane{}

	// This loop stays the only reader of stdin, decoding one frame per line. What
	// it does NOT do is run a handler to completion before reading the next frame:
	// a native creation can legitimately run for minutes, and it must not be able
	// to stop this process from answering metadata or status in the meantime.
	lines := make(chan []byte)
	scanDone := make(chan error, 1)

	go func() {
		scanner := bufio.NewScanner(os.Stdin)
		scanner.Buffer(make([]byte, 0, 64*1024), maxRPCFrameBytes)
		for scanner.Scan() {
			b := scanner.Bytes()
			line := make([]byte, len(b))
			copy(line, b)
			select {
			case lines <- line:
			case <-rootCtx.Done():
				return
			}
		}
		select {
		case scanDone <- scanner.Err():
		case <-rootCtx.Done():
		}
	}()

	for {
		select {
		case <-rootCtx.Done():
			_ = os.Stdin.Close()
			goto shutdown

		case err := <-scanDone:
			if err != nil && rootCtx.Err() == nil {
				sink.sendError(nil, -32700, fmt.Sprintf("frame error: %v", err))
				fmt.Fprintf(os.Stderr, "tern_runtime: frame error: %v\n", err)
			}
			goto shutdown

		case line := <-lines:
			if len(line) == 0 {
				continue
			}

			var req jsonrpcRequest
			if err := json.Unmarshal(line, &req); err != nil {
				sink.sendError(nil, -32700, fmt.Sprintf("parse error: %v", err))
				fmt.Fprintf(os.Stderr, "tern_runtime: parse error: %v\n", err)
				continue
			}

			switch req.Method {
			case "initialize", "apps", "runtimes", "runtime.status", "runtime.request_status":
				// Read-only: it observes state that the creation lane owns, and it is
				// answered without waiting for any creation to finish.
				resp := jsonrpcResponse{JSONRPC: "2.0", ID: req.ID}
				request := req
				reads.dispatch(func() {
					handleReadOnly(rootCtx, provider, request, &resp)
					sink.send(resp)
				})

			case "runtime.create_session":
				// Native creation stays one at a time: the lane is what preserves the
				// journal's per-request attempt/created ordering.
				resp := jsonrpcResponse{JSONRPC: "2.0", ID: req.ID}
				request := req
				creates.dispatch(func() {
					handleCreate(rootCtx, provider, request, &resp)
					sink.send(resp)
				})

			default:
				sink.send(jsonrpcResponse{
					JSONRPC: "2.0",
					ID:      req.ID,
					Error:   &jsonrpcError{Code: -32601, Message: fmt.Sprintf("method not found: %s", req.Method)},
				})
			}
		}
	}

shutdown:
	// Stdin has closed or a signal arrived; cancel the root context so that
	// any in-flight native invocations are cancelled and their process groups
	// reclaimed.
	rootCancel()

	// Wait for in-flight handlers to settle.
	creates.wait()
	reads.wait()
}

// handleReadOnly answers the methods that only observe: they never dispatch a
// native mutation on their own.
func handleReadOnly(ctx context.Context, provider *Provider, req jsonrpcRequest, resp *jsonrpcResponse) {
	if err := ctx.Err(); err != nil {
		resp.Error = &jsonrpcError{Code: -32000, Message: fmt.Sprintf("request cancelled: %v", err)}
		return
	}

	switch req.Method {
	case "initialize":
		resp.Result = map[string]any{"protocol_version": 1}

	case "apps":
		resp.Result = []any{}

	case "runtimes":
		resp.Result = provider.Runtimes()

	case "runtime.status":
		var params RuntimeStatusParams
		if err := json.Unmarshal(req.Params, &params); err != nil {
			resp.Error = &jsonrpcError{Code: -32602, Message: fmt.Sprintf("invalid params: %v", err)}
			return
		}
		res, err := provider.HandleStatus(ctx, params)
		if err != nil {
			resp.Error = &jsonrpcError{Code: -32000, Message: err.Error()}
			return
		}
		resp.Result = res

	case "runtime.request_status":
		var params RuntimeRequestStatusParams
		if err := json.Unmarshal(req.Params, &params); err != nil {
			resp.Error = &jsonrpcError{Code: -32602, Message: fmt.Sprintf("invalid params: %v", err)}
			return
		}
		res, err := provider.HandleRequestStatus(ctx, params)
		if err != nil {
			resp.Error = &jsonrpcError{Code: -32000, Message: err.Error()}
			return
		}
		resp.Result = res
	}
}

// handleCreate answers runtime.create_session. It has no deadline of its own: a
// dispatched creation is settled from native evidence, never from a deadline and
// never by a retry.
func handleCreate(ctx context.Context, provider *Provider, req jsonrpcRequest, resp *jsonrpcResponse) {
	if err := ctx.Err(); err != nil {
		resp.Error = &jsonrpcError{Code: -32000, Message: fmt.Sprintf("request cancelled: %v", err)}
		return
	}

	var createReq RuntimeCreateRequest
	if err := json.Unmarshal(req.Params, &createReq); err != nil {
		resp.Error = &jsonrpcError{Code: -32602, Message: fmt.Sprintf("invalid params: %v", err)}
		return
	}

	res, err := provider.HandleCreateSession(ctx, createReq)
	if err != nil {
		resp.Error = &jsonrpcError{Code: -32000, Message: err.Error()}
		return
	}
	resp.Result = res
}

// frameSink is the single writer of stdout. Concurrent handlers may finish in any
// order — JSON-RPC correlates by id, and the host already discards replies that
// belong to an abandoned call — but no two frames may interleave their bytes, so
// every reply is marshalled and written under one lock.
type frameSink struct {
	mu sync.Mutex
}

func (s *frameSink) send(resp jsonrpcResponse) {
	out, err := json.Marshal(resp)
	if err != nil {
		// A response this provider built itself must always encode; there is
		// nothing useful to answer with if it does not.
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	fmt.Println(string(out))
}

// sendError answers one frame that could not be handled at all, for example an
// unparsable request line.
func (s *frameSink) sendError(id any, code int, message string) {
	s.send(jsonrpcResponse{
		JSONRPC: "2.0",
		ID:      id,
		Error:   &jsonrpcError{Code: code, Message: message},
	})
}

// readLane bounds how many read-only handlers run at once, without ever making
// the read loop wait for a slot.
//
// A token is claimed before its goroutine exists, so concurrent handlers are
// bounded by the lane. When the lane is full the request is answered inline
// instead: the loop can be delayed by one already-bounded read-only answer, but a
// burst is never dropped, never queued behind a native creation, and never turned
// into an unbounded spawn of goroutines.
type readLane struct {
	slots chan struct{}
	wg    sync.WaitGroup
}

func newReadLane(slots int) *readLane {
	return &readLane{slots: make(chan struct{}, slots)}
}

func (l *readLane) dispatch(run func()) {
	select {
	case l.slots <- struct{}{}:
		l.wg.Add(1)
		go func() {
			defer l.wg.Done()
			defer func() { <-l.slots }()
			run()
		}()
	default:
		run()
	}
}

// wait blocks until every dispatched read-only handler has finished.
func (l *readLane) wait() { l.wg.Wait() }

// createLane serializes native creation. One creation at a time is preserved
// because a second create must not run beside the first: the journal's
// attempt/created ordering per request id is what makes deduplication and
// recorded diagnostics trustworthy.
//
// It deliberately holds nothing that a read-only request needs, so a creation
// waiting on a native target cannot stop a status or metadata answer.
type createLane struct {
	mu sync.Mutex
	wg sync.WaitGroup
}

func (l *createLane) dispatch(run func()) {
	l.wg.Add(1)
	go func() {
		defer l.wg.Done()
		l.mu.Lock()
		defer l.mu.Unlock()
		run()
	}()
}

// wait blocks until every dispatched creation has finished.
func (l *createLane) wait() { l.wg.Wait() }
