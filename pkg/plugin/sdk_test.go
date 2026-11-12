package plugin

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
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

func TestAppsCarryVaultDeclarations(t *testing.T) {
	h := &Handlers{Apps: []App{{
		ID:   "lark",
		Name: "Lark",
		Credentials: []model.CredentialSpec{{
			Name:     "app_secret",
			Env:      "LARK_APP_SECRET",
			Required: true,
		}},
		Settings: []model.SettingSpec{{
			Name: "app_id",
			Env:  "LARK_APP_ID",
		}},
	}}}
	tc := newTestConn(t, h)
	tc.send(t, `{"jsonrpc":"2.0","id":1,"method":"apps"}`)
	reply := tc.read(t)
	if reply.Error != nil {
		t.Fatalf("apps returned an error: %+v", reply.Error)
	}
	var apps []model.App
	if err := json.Unmarshal(reply.Result, &apps); err != nil {
		t.Fatalf("decode apps: %v", err)
	}
	if len(apps) != 1 {
		t.Fatalf("got %d apps, want 1", len(apps))
	}
	if _, ok := apps[0].VaultDeclaration("app_secret"); !ok {
		t.Error("apps response lost the app_secret credential declaration")
	}
	if _, ok := apps[0].VaultDeclaration("app_id"); !ok {
		t.Error("apps response lost the app_id setting declaration")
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

// TestSessionFactsRelaysAndStaysScoped pins the one M7 query the stdio transport
// carries: the App scope relays the ids it names and decodes the facts Core
// answers, the tool scope stops answering once its call is released, and every
// other M7 query still refuses instead of inventing an empty fact.
func TestSessionFactsRelaysAndStaysScoped(t *testing.T) {
	h := &Handlers{Apps: []App{{ID: "a", Name: "A"}}}
	tc := newTestConn(t, h)

	var factsMu sync.Mutex
	var factInputs []string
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
			if frame.Method != "ctx.session.facts" {
				continue
			}
			var params reverseParams
			_ = json.Unmarshal(frame.Params, &params)
			factsMu.Lock()
			factInputs = append(factInputs, string(params.Input))
			factsMu.Unlock()
			raw, _ := json.Marshal(map[string]any{
				"jsonrpc": "2.0", "id": *frame.ID,
				"result": []map[string]any{{
					"session_id":      "sess_a",
					"status":          "active",
					"endpoint_online": true,
				}},
			})
			_, _ = tc.in.Write(append(raw, '\n'))
		}
	}()

	scope := &remoteApp{conn: tc.conn, scopeID: "s1", appID: "a", ctx: context.Background()}
	facts, err := scope.SessionFacts(context.Background(), []string{"sess_a", "sess_b"})
	if err != nil {
		t.Fatalf("session facts: %v", err)
	}
	if len(facts) != 1 || facts[0].SessionID != "sess_a" || !facts[0].EndpointOnline || facts[0].Status != "active" {
		t.Fatalf("the fact Core answered must be decoded, got %+v", facts)
	}
	factsMu.Lock()
	recorded := append([]string(nil), factInputs...)
	factsMu.Unlock()
	if len(recorded) != 1 || !strings.Contains(recorded[0], "sess_a") || !strings.Contains(recorded[0], "sess_b") {
		t.Fatalf("the query must carry the ids the App named, got %v", recorded)
	}

	// A tool scope answers while its call lives and refuses afterwards: the
	// embedded App method alone would keep working past Release.
	tool := &remoteToolCall{remoteApp: *scope, caller: model.CallerRef{SessionID: "sess_a"}, cancel: func() {}}
	if _, err := tool.SessionFacts(context.Background(), []string{"sess_a"}); err != nil {
		t.Fatalf("a live tool scope must answer session facts: %v", err)
	}
	tool.Release()
	if _, err := tool.SessionFacts(context.Background(), []string{"sess_a"}); !errors.Is(err, model.ErrToolCallEnded) {
		t.Fatalf("a released tool scope must refuse, got %v", err)
	}

	// The rest of the M7 surface has no transport method and must say so.
	if _, err := scope.MatchReceiverRules(context.Background(), model.ReceiverTarget{}, model.Event{}); !errors.Is(err, model.ErrForbidden) {
		t.Fatalf("receiver rules must stay refused, got %v", err)
	}
	if _, err := scope.Deliveries(context.Background(), "d", model.ReceiverTarget{}); !errors.Is(err, model.ErrForbidden) {
		t.Fatalf("delivery facts must stay refused, got %v", err)
	}
	if err := scope.Cleanup(context.Background(), model.CleanupRef("ref")); !errors.Is(err, model.ErrForbidden) {
		t.Fatalf("cleanup must stay refused, got %v", err)
	}
}

func TestResourcesAndBindingPreflightCrossSDKProtocol(t *testing.T) {
	validated := make(chan string, 1)
	resource := model.AppResource{ID: "concrete-feishu", Name: "Feishu fixture", Channel: "instance.fixture", BindingMode: "explicit-owner", Status: "active"}
	tc := newTestConn(t, &Handlers{Apps: []App{{
		ID: "feishu-fixture", Name: "Feishu fixture", Resources: []model.AppResource{resource},
		ValidateResourceBinding: func(_ context.Context, id string) error {
			validated <- id
			return fmt.Errorf("legacy lane requires reconciliation")
		},
		Tools: []Tool{{Name: "thread-open", ResourceID: resource.ID, Handler: func(context.Context, model.ToolCallScope, json.RawMessage) (any, error) { return nil, nil }}},
	}}})
	tc.send(t, `{"jsonrpc":"2.0","id":1,"method":"apps"}`)
	reply := tc.read(t)
	var apps []model.App
	if reply.Error != nil || json.Unmarshal(reply.Result, &apps) != nil || len(apps) != 1 || len(apps[0].Resources) != 1 {
		t.Fatalf("dynamic discovery must retain concrete resources: %+v", reply)
	}
	if apps[0].Resources[0].ID != resource.ID || apps[0].Resources[0].BindingMode != "explicit-owner" {
		t.Fatalf("SDK dropped concrete resource policy: %+v", apps)
	}
	tc.send(t, `{"jsonrpc":"2.0","id":2,"method":"app.tools"}`)
	reply = tc.read(t)
	var catalog struct {
		Tools []model.AppToolDefinition `json:"tools"`
	}
	if reply.Error != nil || json.Unmarshal(reply.Result, &catalog) != nil || len(catalog.Tools) != 1 || catalog.Tools[0].ResourceID != resource.ID {
		t.Fatalf("tool discovery must preserve its resource authorization metadata: %+v", reply)
	}
	tc.send(t, `{"jsonrpc":"2.0","id":3,"method":"resource.binding.validate","params":{"app_id":"feishu-fixture","resource_id":"concrete-feishu"}}`)
	reply = tc.read(t)
	if reply.Error == nil || !strings.Contains(reply.Error.Message, "reconciliation") {
		t.Fatalf("binding preflight refusal must reach the gateway: %+v", reply)
	}
	select {
	case id := <-validated:
		if id != resource.ID {
			t.Fatalf("preflight received another concrete resource: %q", id)
		}
	default:
		t.Fatal("the App preflight was never invoked")
	}
}
