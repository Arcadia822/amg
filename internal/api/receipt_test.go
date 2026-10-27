package api

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/model"
	"github.com/arcadia/amg/internal/plugin"
)

// TestOperationReceiptRouteRoundTrip drives the receipt over the real HTTP
// surface: the same headers and operation identity a send used answer whether
// Core admitted it, without returning the stored payload.
func TestOperationReceiptRouteRoundTrip(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	reg, err := plugin.New(ctx, plugin.Options{DataDir: dir})
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}
	t.Cleanup(func() { reg.Close() })
	svc, err := core.New(ctx, core.Options{DataDir: dir, Catalog: reg, AppAuthorizer: reg, MessageComposer: reg})
	if err != nil {
		t.Fatalf("new core: %v", err)
	}
	t.Cleanup(func() { svc.Close() })
	// The sender and receiver register one launch context, so they share the
	// derived owner identity: the publisher's receipt reads the admitted event
	// through the same-owner session relation the Inbox App authorizes.
	for _, id := range []string{"sess_sender", "sess_receiver"} {
		sub := model.Subscriber{ID: id, Title: id, Harness: "omp", Workspace: filepath.Join(dir, "workspace")}
		if _, err := svc.RegisterSession(ctx, sub); err != nil {
			t.Fatalf("register %s: %v", id, err)
		}
	}
	server, err := New(svc, reg)
	if err != nil {
		t.Fatalf("new server: %v", err)
	}
	httpServer := httptest.NewServer(server.Handler())
	t.Cleanup(httpServer.Close)

	call := func(method, path string, body []byte, operationID string) (int, []byte) {
		t.Helper()
		var reader io.Reader
		if body != nil {
			reader = bytes.NewReader(body)
		}
		req, err := http.NewRequest(method, httpServer.URL+path, reader)
		if err != nil {
			t.Fatalf("request: %v", err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-AMG-Session-ID", "sess_sender")
		if operationID != "" {
			req.Header.Set("Idempotency-Key", operationID)
		}
		resp, err := httpServer.Client().Do(req)
		if err != nil {
			t.Fatalf("call %s: %v", path, err)
		}
		defer resp.Body.Close()
		payload, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		return resp.StatusCode, payload
	}

	sendBody := []byte(`{"format":"amg.message.v1","target":"session.sess_receiver","content":"offline hello"}`)
	status, sent := call(http.MethodPost, "/api/v1/tools/amg_send", sendBody, "op-http-1")
	if status != http.StatusOK {
		t.Fatalf("send status = %d: %s", status, sent)
	}
	var admitted struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(sent, &admitted); err != nil || admitted.ID == "" {
		t.Fatalf("send reply = %s (%v)", sent, err)
	}

	status, receiptBody := call(http.MethodGet, "/api/v1/operations/receipt", nil, "op-http-1")
	if status != http.StatusOK {
		t.Fatalf("receipt status = %d: %s", status, receiptBody)
	}
	var receipt model.OperationReceipt
	if err := json.Unmarshal(receiptBody, &receipt); err != nil {
		t.Fatalf("receipt decode: %v (%s)", err, receiptBody)
	}
	if !receipt.Found || receipt.EventID != admitted.ID || receipt.Matches != 1 {
		t.Fatalf("receipt = %+v, want the admitted event %q", receipt, admitted.ID)
	}
	if receipt.RetentionSeconds <= 0 {
		t.Fatalf("receipt must report the retention window: %+v", receipt)
	}
	for _, withheld := range []string{"offline hello", "summary", "data"} {
		if strings.Contains(string(receiptBody), withheld) {
			t.Fatalf("receipt leaked %q: %s", withheld, receiptBody)
		}
	}

	// The receipt identity is the transport operation, not a new send: replaying
	// the same operation returns the same event and still resolves to one.
	status, replayed := call(http.MethodPost, "/api/v1/tools/amg_send", sendBody, "op-http-1")
	if status != http.StatusOK {
		t.Fatalf("replay status = %d: %s", status, replayed)
	}
	var replayedEvent struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(replayed, &replayedEvent); err != nil || replayedEvent.ID != admitted.ID {
		t.Fatalf("replay = %s, want the original event %q", replayed, admitted.ID)
	}
	_, afterReplay := call(http.MethodGet, "/api/v1/operations/receipt", nil, "op-http-1")
	var replayReceipt model.OperationReceipt
	if err := json.Unmarshal(afterReplay, &replayReceipt); err != nil || replayReceipt.Matches != 1 {
		t.Fatalf("receipt after replay = %s (%v), want one admitted event", afterReplay, err)
	}

	status, unknown := call(http.MethodGet, "/api/v1/operations/receipt", nil, "op-never-sent")
	if status != http.StatusOK {
		t.Fatalf("unknown receipt status = %d: %s", status, unknown)
	}
	var unknownReceipt model.OperationReceipt
	if err := json.Unmarshal(unknown, &unknownReceipt); err != nil || unknownReceipt.Found {
		t.Fatalf("unknown receipt = %s (%v), want not found", unknown, err)
	}
	if unknownReceipt.RetentionSeconds <= 0 {
		t.Fatalf("a not-found receipt must still report retention: %s", unknown)
	}

	status, missing := call(http.MethodGet, "/api/v1/operations/receipt", nil, "")
	if status != http.StatusBadRequest {
		t.Fatalf("receipt without an operation identity = %d: %s", status, missing)
	}
}

// TestAppReadableSharesTheReadDecision verifies the receipt's authorization is
// the same decision publish admission makes: knowing an operation ID is not read
// authority over a protected App's event.
func TestAppReadableSharesTheReadDecision(t *testing.T) {
	catalog := newProtectedCatalog("receiver-token")
	event := protectedEvent()
	for _, tc := range []struct {
		name  string
		scope model.AccessContext
		want  bool
	}{
		{"anonymous", model.AccessContext{}, false},
		{"wrong token", model.AccessContext{Token: "not-the-token"}, false},
		{"session only", model.AccessContext{SessionID: "sess_1"}, false},
		{"right token", model.AccessContext{Token: "receiver-token"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := model.WithAccessContext(context.Background(), tc.scope)
			if got := appReadable(catalog, ctx, event.AppID, event.Channel); got != tc.want {
				t.Fatalf("appReadable = %v, want %v", got, tc.want)
			}
		})
	}
	// An App the catalog does not declare keeps the public behavior it had.
	if !appReadable(catalog, context.Background(), "agent_message", "dm") {
		t.Fatal("an undeclared App must stay readable")
	}
}
