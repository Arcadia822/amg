package plugin

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

// testConn builds one connection over in-memory pipes and returns the gateway
// side: it writes frames to stdin, reads frames the plugin wrote to stdout.
type testConn struct {
	conn *conn
	in   io.WriteCloser // gateway → plugin
	out  *bufio.Reader  // plugin → gateway
	done chan error
}

func newTestConn(t *testing.T, h *Handlers) *testConn {
	t.Helper()
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	c, err := newConn(h, inR, outW)
	if err != nil {
		t.Fatalf("newConn: %v", err)
	}
	tc := &testConn{conn: c, in: inW, out: bufio.NewReader(outR), done: make(chan error, 1)}
	go func() { tc.done <- c.serve() }()
	t.Cleanup(func() {
		_ = inW.Close()
		_ = outW.Close()
	})
	return tc
}

func (tc *testConn) send(t *testing.T, raw string) {
	t.Helper()
	if !strings.HasSuffix(raw, "\n") {
		raw += "\n"
	}
	if _, err := tc.in.Write([]byte(raw)); err != nil {
		t.Fatalf("write frame: %v", err)
	}
}

type testReply struct {
	ID     *int64          `json:"id"`
	Result json.RawMessage `json:"result"`
	Error  *WireError      `json:"error"`
}

func (tc *testConn) read(t *testing.T) testReply {
	t.Helper()
	line, err := tc.out.ReadString('\n')
	if err != nil {
		t.Fatalf("read frame: %v", err)
	}
	var reply testReply
	if err := json.Unmarshal([]byte(strings.TrimSpace(line)), &reply); err != nil {
		t.Fatalf("decode frame %q: %v", line, err)
	}
	return reply
}

// TestCancelLandsBeforeHandlerRegistration reproduces the same-write ordering:
// a blocking tool call and the ctx.cancel for it arrive in one read, so the
// cancel exists before the handler goroutine runs. The handler must observe
// cancellation, and the connection must keep answering afterwards.
func TestCancelLandsBeforeHandlerRegistration(t *testing.T) {
	canceled := make(chan struct{})
	h := &Handlers{Apps: []App{{
		ID: "a", Name: "A",
		Tools: []Tool{{
			Name:        "block",
			InputSchema: map[string]any{"type": "object"},
			Handler: func(ctx context.Context, _ model.ToolCallScope, _ json.RawMessage) (any, error) {
				close(canceled)
				<-ctx.Done()
				return nil, ctx.Err()
			},
		}},
	}}}
	tc := newTestConn(t, h)
	tc.send(t, `{"jsonrpc":"2.0","id":2,"method":"app.tool.call","params":{"app_id":"a","scope_id":"s1","name":"block","input":{}}}
{"jsonrpc":"2.0","method":"ctx.cancel","params":{"id":2}}`)

	select {
	case <-canceled:
	case <-time.After(3 * time.Second):
		t.Fatal("the tool handler never started")
	}

	reply := tc.read(t)
	if reply.ID == nil || *reply.ID != 2 {
		t.Fatalf("expected the canceled call's answer, got %+v", reply)
	}
	if reply.Error == nil || reply.Error.Code != CodeCancelled {
		t.Fatalf("expected a cancelled answer, got %+v", reply.Error)
	}

	// The callback lane stays usable after the cancellation.
	tc.send(t, `{"jsonrpc":"2.0","id":3,"method":"apps"}`)
	reply = tc.read(t)
	if reply.ID == nil || *reply.ID != 3 || reply.Error != nil {
		t.Fatalf("expected the connection to keep answering, got %+v", reply)
	}
}

// TestStoreReadKeepsStoredNullAndLargeRevision pins the payload contract: an
// absent document has no payload, a stored JSON null keeps its bytes, and a
// revision beyond 2^53 arrives without precision loss.
func TestStoreReadKeepsStoredNullAndLargeRevision(t *testing.T) {
	const maxRevision = "18446744073709551615"
	h := &Handlers{Apps: []App{{ID: "a", Name: "A"}}}
	tc := newTestConn(t, h)

	// Fake gateway: answers ctx.state.read from a scripted table and records
	// the exact input of ctx.state.commit.
	type readScript struct {
		revision string
		payload  string
	}
	reads := []readScript{
		{revision: "0", payload: "null"},
		{revision: "5", payload: "null"},
		{revision: maxRevision, payload: `{"n":1}`},
	}
	var commitMu sync.Mutex
	var commitInputs []string
	gatewayDone := make(chan struct{})
	go func() {
		defer close(gatewayDone)
		for {
			line, err := tc.out.ReadString('\n')
			if err != nil {
				return
			}
			var frame wireFrame
			if err := json.Unmarshal([]byte(strings.TrimSpace(line)), &frame); err != nil {
				return
			}
			switch frame.Method {
			case "ctx.state.read":
				var params reverseParams
				_ = json.Unmarshal(frame.Params, &params)
				var input struct {
					Doc string `json:"doc"`
				}
				_ = json.Unmarshal(params.Input, &input)
				idx := 0
				fmt.Sscanf(input.Doc, "d%d", &idx)
				reply := map[string]any{"revision": reads[idx].revision}
				if reads[idx].payload != "" {
					reply["payload"] = json.RawMessage(reads[idx].payload)
				}
				raw, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": *frame.ID, "result": reply})
				_, _ = tc.in.Write(append(raw, '\n'))
			case "ctx.state.commit":
				var params reverseParams
				_ = json.Unmarshal(frame.Params, &params)
				commitMu.Lock()
				commitInputs = append(commitInputs, string(params.Input))
				commitMu.Unlock()
				raw, _ := json.Marshal(map[string]any{
					"jsonrpc": "2.0", "id": *frame.ID,
					"result": map[string]any{"revision": "6"},
				})
				_, _ = tc.in.Write(append(raw, '\n'))
			}
		}
	}()

	scope := &remoteApp{conn: tc.conn, scopeID: "s1", appID: "a", ctx: context.Background()}
	store := scope.Store()

	rev, payload, err := store.Read(context.Background(), "d0")
	if err != nil || rev != model.RevisionAbsent || payload != nil {
		t.Fatalf("absent document: rev=%d payload=%q err=%v", rev, payload, err)
	}
	rev, payload, err = store.Read(context.Background(), "d1")
	if err != nil || rev != 5 || string(payload) != "null" {
		t.Fatalf("stored null: rev=%d payload=%q err=%v", rev, payload, err)
	}
	rev, payload, err = store.Read(context.Background(), "d2")
	if err != nil || uint64(rev) != ^uint64(0) || string(payload) != `{"n":1}` {
		t.Fatalf("large revision: rev=%d payload=%q err=%v", rev, payload, err)
	}
	if _, err := store.Commit(context.Background(), "d1", model.DocRevision(^uint64(0)), []byte("null")); err != nil {
		t.Fatalf("commit at large revision: %v", err)
	}
	commitMu.Lock()
	recorded := append([]string(nil), commitInputs...)
	commitMu.Unlock()
	if len(recorded) != 1 || !strings.Contains(recorded[0], `"expected":"18446744073709551615"`) {
		t.Fatalf("expected the revision as a decimal string, got %v", recorded)
	}
}

// TestShutdownEndsServeWithStdinOpen pins that an answered shutdown ends the
// read loop even though the gateway never closes stdin.
func TestShutdownEndsServeWithStdinOpen(t *testing.T) {
	h := &Handlers{Apps: []App{{ID: "a", Name: "A"}}}
	tc := newTestConn(t, h)
	tc.send(t, `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocol_version":1}}`)
	if reply := tc.read(t); reply.Error != nil {
		t.Fatalf("initialize failed: %v", reply.Error)
	}
	tc.send(t, `{"jsonrpc":"2.0","id":2,"method":"shutdown"}`)
	reply := tc.read(t)
	if reply.ID == nil || *reply.ID != 2 || reply.Error != nil {
		t.Fatalf("expected the shutdown answer, got %+v", reply)
	}

	select {
	case err := <-tc.done:
		if err != nil {
			t.Fatalf("shutdown should end Serve cleanly, got %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Serve kept reading stdin after answering shutdown")
	}
}
