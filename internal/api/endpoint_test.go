package api

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/plugin"
	"github.com/arcadia/amg/internal/runtime"
	"github.com/arcadia/amg/pkg/model"
)

// endpointSSE is one open session-endpoint stream in a test.
type endpointSSE struct {
	response *http.Response
	reader   *bufio.Reader
	cancel   context.CancelFunc
}

// sseFrame is one parsed frame: an event with its data, or a bare comment (the
// keepalive) that carries neither.
type sseFrame struct {
	comment string
	event   string
	data    string
}

// newEndpointEnv serves the real gateway surface on an isolated listener and
// returns its base URL with a plain HTTP call helper.
func newEndpointEnv(t *testing.T) (string, *core.Service, func(method, path, body, sessionHeader string) (int, string), *plugin.Registry) {
	t.Helper()
	baseURL, svc, call, registry, _ := newEndpointEnvWithDir(t)
	return baseURL, svc, call, registry
}

// newEndpointEnvWithDir also returns the state directory, so a test can read the
// durable rows the gateway wrote without adding a test-only surface to Core.
func newEndpointEnvWithDir(t *testing.T) (string, *core.Service, func(method, path, body, sessionHeader string) (int, string), *plugin.Registry, string) {
	t.Helper()
	ctx := context.Background()
	dataDir := t.TempDir()

	registry, err := plugin.New(ctx, plugin.Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("failed to create the plugin registry: %v", err)
	}
	t.Cleanup(func() { registry.Close() })
	runtimes, err := runtime.NewDirectory(runtime.Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("failed to create the runtime directory: %v", err)
	}
	t.Cleanup(func() { runtimes.Close() })
	registry.SetRuntimeOwner(runtimes)

	svc, err := core.New(ctx, core.Options{
		DataDir:         dataDir,
		Catalog:         registry,
		AppAuthorizer:   registry,
		MessageComposer: registry,
		Runtimes:        runtimes,
	})
	if err != nil {
		t.Fatalf("failed to create the core service: %v", err)
	}
	t.Cleanup(func() { _ = svc.Close() })

	server, err := New(svc, registry)
	if err != nil {
		t.Fatalf("failed to build the gateway surface: %v", err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to open an isolated listener: %v", err)
	}
	httpServer := &http.Server{Handler: server.Handler()}
	go func() { _ = httpServer.Serve(listener) }()
	t.Cleanup(func() { _ = httpServer.Close() })
	baseURL := "http://" + listener.Addr().String()

	client := &http.Client{Timeout: 5 * time.Second}
	call := func(method, path, body, sessionHeader string) (int, string) {
		t.Helper()
		req, err := http.NewRequest(method, baseURL+path, strings.NewReader(body))
		if err != nil {
			t.Fatalf("failed to build %s %s: %v", method, path, err)
		}
		if sessionHeader != "" {
			req.Header.Set("X-AMG-Session-ID", sessionHeader)
		}
		if method == http.MethodGet && strings.HasSuffix(path, "/endpoint") {
			req.Header.Set("X-AMG-Endpoint-Claim", fmt.Sprintf("test-%d", time.Now().UnixNano()))
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s %s failed: %v", method, path, err)
		}
		defer resp.Body.Close()
		payload, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("failed to read %s %s response: %v", method, path, err)
		}
		return resp.StatusCode, string(payload)
	}
	return baseURL, svc, call, registry, dataDir
}

// openEndpoint opens the session endpoint stream of one session.
func openEndpoint(t *testing.T, baseURL, sessionID, presentedID string) *endpointSSE {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		baseURL+"/api/v1/sessions/"+url.PathEscape(sessionID)+"/endpoint", nil)
	if err != nil {
		cancel()
		t.Fatalf("failed to build the endpoint request: %v", err)
	}
	req.Header.Set("X-AMG-Session-ID", presentedID)
	req.Header.Set("X-AMG-Endpoint-Claim", fmt.Sprintf("test-%d", time.Now().UnixNano()))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		cancel()
		t.Fatalf("the endpoint request failed: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		payload, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		cancel()
		t.Fatalf("the endpoint stream must attach, got HTTP %d: %s", resp.StatusCode, payload)
	}
	if contentType := resp.Header.Get("Content-Type"); !strings.HasPrefix(contentType, "text/event-stream") {
		_ = resp.Body.Close()
		cancel()
		t.Fatalf("the endpoint must answer as an event stream, got %q", contentType)
	}
	stream := &endpointSSE{response: resp, reader: bufio.NewReader(resp.Body), cancel: cancel}
	t.Cleanup(func() {
		cancel()
		_ = resp.Body.Close()
	})
	return stream
}

// nextFrame reads one frame, failing the test on a transport error or timeout.
func (c *endpointSSE) nextFrame(t *testing.T) sseFrame {
	t.Helper()
	frame, err := c.readFrame()
	if err != nil {
		t.Fatalf("reading the endpoint stream failed: %v", err)
	}
	return frame
}

// awaitEvent skips comments and unrelated frames until the named event arrives.
func (c *endpointSSE) awaitEvent(t *testing.T, event string) sseFrame {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for the %q event", event)
		}
		frame := c.nextFrame(t)
		if frame.event == event {
			return frame
		}
	}
}

// expectEnd asserts the server ended this stream on its own.
func (c *endpointSSE) expectEnd(t *testing.T) {
	t.Helper()
	done := make(chan error, 1)
	typed := *c
	go func() {
		for {
			_, err := typed.readFrame()
			if err != nil {
				done <- err
				return
			}
		}
	}()
	select {
	case err := <-done:
		if err != nil && !strings.Contains(err.Error(), "EOF") && !strings.Contains(err.Error(), "closed") && !strings.Contains(err.Error(), "canceled") {
			t.Fatalf("the endpoint stream ended with a transport error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the endpoint stream was never ended by the server")
	}
}

// readFrame parses one SSE frame off the wire.
func (c *endpointSSE) readFrame() (sseFrame, error) {
	type result struct {
		frame sseFrame
		err   error
	}
	done := make(chan result, 1)
	go func() {
		frame := sseFrame{}
		for {
			line, err := c.reader.ReadString('\n')
			if err != nil {
				done <- result{err: err}
				return
			}
			line = strings.TrimRight(line, "\r\n")
			switch {
			case line == "":
				done <- result{frame: frame}
				return
			case strings.HasPrefix(line, ":"):
				frame.comment = strings.TrimSpace(strings.TrimPrefix(line, ":"))
			case strings.HasPrefix(line, "event:"):
				frame.event = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
			case strings.HasPrefix(line, "data:"):
				frame.data = strings.TrimSpace(strings.TrimPrefix(line, "data:"))
			}
		}
	}()
	select {
	case res := <-done:
		return res.frame, res.err
	case <-time.After(5 * time.Second):
		return sseFrame{}, fmt.Errorf("timed out reading an endpoint frame")
	}
}

// TestSessionEndpointRouteRequiresTheCallersOwnSession pins the transport gate: a
// missing or different X-AMG-Session-ID never opens a stream, so one session
// cannot attach to, or silence, another session's endpoint.
func TestSessionEndpointRouteRequiresTheCallersOwnSession(t *testing.T) {
	_, _, call, _ := newEndpointEnv(t)

	status, payload := call(http.MethodPost, "/api/v1/sessions", `{"id":"sess_endpoint_a","title":"A"}`, "")
	if status != http.StatusOK {
		t.Fatalf("session registration failed: HTTP %d %s", status, payload)
	}

	status, payload = call(http.MethodGet, "/api/v1/sessions/sess_endpoint_a/endpoint", "", "")
	if status != http.StatusBadRequest || !strings.Contains(payload, "X-AMG-Session-ID") {
		t.Fatalf("a missing session header must be refused, got HTTP %d: %s", status, payload)
	}

	status, payload = call(http.MethodGet, "/api/v1/sessions/sess_endpoint_a/endpoint", "", "sess_endpoint_other")
	if status != http.StatusBadRequest || !strings.Contains(payload, "X-AMG-Session-ID") {
		t.Fatalf("a mismatched session header must be refused, got HTTP %d: %s", status, payload)
	}

	status, payload = call(http.MethodGet, "/api/v1/sessions/sess_endpoint_missing/endpoint", "", "sess_endpoint_missing")
	if status != http.StatusBadRequest || !strings.Contains(payload, "not found") {
		t.Fatalf("an unknown session must be refused, got HTTP %d: %s", status, payload)
	}
	if strings.Contains(payload, "text/event-stream") {
		t.Fatalf("a refused attach must not open a stream: %s", payload)
	}
}

// TestSessionEndpointStreamsReadyAndNotification proves the wire contract: the
// stream starts with one ready frame and then carries the session's live
// notifications, which the session receives with no long-poll registered.
func TestSessionEndpointStreamsReadyAndNotification(t *testing.T) {
	ctx := context.Background()
	baseURL, svc, call, registry := newEndpointEnv(t)

	status, payload := call(http.MethodPost, "/api/v1/sessions", `{"id":"sess_api_endpoint","title":"API Endpoint","harness":"omp","workspace":"/tmp/api-endpoint"}`, "")
	if status != http.StatusOK {
		t.Fatalf("session registration failed: HTTP %d %s", status, payload)
	}
	// A named Inbox is the only Inbox destination: the session subscribes with its
	// own receiver token and reads only that Inbox's channel.
	profile, ok, err := svc.SessionProfile(ctx, "sess_api_endpoint")
	if err != nil || !ok {
		t.Fatalf("failed to resolve the session profile: %v", err)
	}
	inbox, token, err := registry.Inbox().CreateInbox("endpoint-inbox", profile, "sess_api_endpoint")
	if err != nil {
		t.Fatalf("failed to create the named inbox: %v", err)
	}
	callerCtx := model.WithAccessContext(ctx, model.AccessContext{SessionID: "sess_api_endpoint", Token: token})
	if _, err := svc.CreateSubscription(callerCtx, model.Subscription{
		Mode:               model.SubscriptionModeInSession,
		OwnerID:            "sess_api_endpoint",
		CreatedBySessionID: "sess_api_endpoint",
		App:                "inbox",
		Channel:            inbox.Channel,
		EnableNotify:       true,
		Enabled:            true,
	}); err != nil {
		t.Fatalf("failed to subscribe the session to its named inbox: %v", err)
	}

	stream := openEndpoint(t, baseURL, "sess_api_endpoint", "sess_api_endpoint")
	ready := stream.nextFrame(t)
	if ready.event != "ready" {
		t.Fatalf("the stream must start with one ready event, got %+v", ready)
	}

	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_api_sender", Title: "Sender", Harness: "omp", Workspace: "/tmp/api-sender"}); err != nil {
		t.Fatalf("failed to register the sender: %v", err)
	}
	admitted, err := svc.Send(ctx, "sess_api_sender", model.SendRequest{
		Target:  inbox.ID,
		Content: "hello",
	})
	if err != nil {
		t.Fatalf("failed to send the inbox message: %v", err)
	}

	frame := stream.awaitEvent(t, "notification")
	var notif model.Notification
	if err := json.Unmarshal([]byte(frame.data), &notif); err != nil {
		t.Fatalf("the notification frame must carry the notification JSON, got %q: %v", frame.data, err)
	}
	if notif.EventID != admitted.ID || notif.AppID != "inbox" {
		t.Fatalf("the frame must carry the admitted notification, got %+v (event %s)", notif, admitted.ID)
	}

	// A disconnect is not an end: the session stays active with its endpoint
	// observed offline, and the last time it was seen is recorded.
	stream.cancel()
	waitSessionFact(t, svc, "sess_api_endpoint", func(fact model.SessionFact) bool {
		return !fact.EndpointOnline && fact.EndpointSeenAt != nil
	})
	fact, err := svc.SessionFact(ctx, "sess_api_endpoint")
	if err != nil {
		t.Fatalf("failed to read the session fact: %v", err)
	}
	if fact.Status != "active" {
		t.Fatalf("a disconnect must never end the session, got %+v", fact)
	}
}

// TestSessionEndpointDisconnectAfterLongStream proves the detach timeout starts
// when the handler exits, not when it attaches: a healthy stream can outlive any
// fixed budget and its disconnect must still be recorded.
func TestSessionEndpointDisconnectAfterLongStream(t *testing.T) {
	baseURL, svc, call, _ := newEndpointEnv(t)

	status, payload := call(http.MethodPost, "/api/v1/sessions", `{"id":"sess_api_long","title":"Long"}`, "")
	if status != http.StatusOK {
		t.Fatalf("session registration failed: HTTP %d %s", status, payload)
	}
	stream := openEndpoint(t, baseURL, "sess_api_long", "sess_api_long")
	if frame := stream.nextFrame(t); frame.event != "ready" {
		t.Fatalf("the stream must start ready, got %+v", frame)
	}

	time.Sleep(6 * time.Second)
	stream.cancel()
	waitSessionFact(t, svc, "sess_api_long", func(fact model.SessionFact) bool {
		return !fact.EndpointOnline && fact.EndpointSeenAt != nil
	})
}

// TestSessionEndpointReplacementAndEnd pins the two ways a stream stops: a new
// attach replaces the previous stream (which ends without ending the session),
// and an explicit end closes the current stream for good.
func TestSessionEndpointReplacementAndEnd(t *testing.T) {
	baseURL, svc, call, _ := newEndpointEnv(t)

	status, payload := call(http.MethodPost, "/api/v1/sessions", `{"id":"sess_api_replace","title":"Replace"}`, "")
	if status != http.StatusOK {
		t.Fatalf("session registration failed: HTTP %d %s", status, payload)
	}

	first := openEndpoint(t, baseURL, "sess_api_replace", "sess_api_replace")
	if frame := first.nextFrame(t); frame.event != "ready" {
		t.Fatalf("the first stream must start ready, got %+v", frame)
	}
	second := openEndpoint(t, baseURL, "sess_api_replace", "sess_api_replace")
	if frame := second.nextFrame(t); frame.event != "ready" {
		t.Fatalf("the replacement stream must start ready, got %+v", frame)
	}
	first.expectEnd(t)

	waitSessionFact(t, svc, "sess_api_replace", func(fact model.SessionFact) bool {
		return fact.EndpointOnline && fact.Status == "active"
	})

	status, payload = call(http.MethodPost, "/api/v1/sessions/sess_api_replace/end", "", "")
	if status != http.StatusOK {
		t.Fatalf("ending the session failed: HTTP %d %s", status, payload)
	}
	second.expectEnd(t)

	fact, err := svc.SessionFact(context.Background(), "sess_api_replace")
	if err != nil {
		t.Fatalf("failed to read the ended session fact: %v", err)
	}
	if fact.Status != "ended" || fact.EndpointOnline {
		t.Fatalf("an ended session must have no live endpoint, got %+v", fact)
	}
	status, payload = call(http.MethodGet, "/api/v1/sessions/sess_api_replace/endpoint", "", "sess_api_replace")
	if status != http.StatusBadRequest || !strings.Contains(payload, "ended") {
		t.Fatalf("attaching to an ended session must be refused, got HTTP %d: %s", status, payload)
	}
}

// waitSessionFact polls the persisted fact until it satisfies the predicate. The
// fact is the durable observation an App reconciles from, so a test that asserts
// on delivery waits on it rather than on a fact channel it does not own.
func waitSessionFact(t *testing.T, svc *core.Service, sessionID string, ok func(model.SessionFact) bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		fact, err := svc.SessionFact(context.Background(), sessionID)
		if err == nil && ok(fact) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("session %s never reached the expected fact (last: %+v, err %v)", sessionID, fact, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestSessionEndpointReceiptPrecedesTheHarness proves the wake receipt is
// already durable when the notification frame reaches the client: no polling,
// no grace period. A harness that answers the message immediately therefore
// finds the evidence, and a frame the transport never handed over would have
// left none.
func TestSessionEndpointReceiptPrecedesTheHarness(t *testing.T) {
	ctx := context.Background()
	baseURL, svc, call, registry, dataDir := newEndpointEnvWithDir(t)

	status, payload := call(http.MethodPost, "/api/v1/sessions", `{"id":"sess_receipt_wire","title":"Receipt","harness":"omp","workspace":"/tmp/receipt"}`, "")
	if status != http.StatusOK {
		t.Fatalf("session registration failed: HTTP %d %s", status, payload)
	}
	profile, ok, err := svc.SessionProfile(ctx, "sess_receipt_wire")
	if err != nil || !ok {
		t.Fatalf("failed to resolve the session profile: %v", err)
	}
	inbox, token, err := registry.Inbox().CreateInbox("receipt-inbox", profile, "sess_receipt_wire")
	if err != nil {
		t.Fatalf("failed to create the named inbox: %v", err)
	}
	if _, err := svc.CreateSubscription(model.WithAccessContext(ctx, model.AccessContext{SessionID: "sess_receipt_wire", Token: token}), model.Subscription{
		Mode:               model.SubscriptionModeInSession,
		OwnerID:            "sess_receipt_wire",
		CreatedBySessionID: "sess_receipt_wire",
		App:                "inbox",
		Channel:            inbox.Channel,
		EnableNotify:       true,
		Enabled:            true,
	}); err != nil {
		t.Fatalf("failed to subscribe the session to its inbox: %v", err)
	}

	stream := openEndpoint(t, baseURL, "sess_receipt_wire", "sess_receipt_wire")
	if ready := stream.nextFrame(t); ready.event != "ready" {
		t.Fatalf("the stream must start with one ready event, got %+v", ready)
	}
	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_receipt_sender", Title: "Sender", Harness: "omp", Workspace: "/tmp/receipt-sender"}); err != nil {
		t.Fatalf("failed to register the sender: %v", err)
	}
	admitted, err := svc.Send(ctx, "sess_receipt_sender", model.SendRequest{Target: inbox.ID, Content: "hello"})
	if err != nil {
		t.Fatalf("failed to send the inbox message: %v", err)
	}

	var notif model.Notification
	frame := stream.awaitEvent(t, "notification")
	if err := json.Unmarshal([]byte(frame.data), &notif); err != nil {
		t.Fatalf("the notification frame must carry the notification JSON: %v", err)
	}
	if notif.EventID != admitted.ID {
		t.Fatalf("expected the admitted event %s, got %+v", admitted.ID, notif)
	}

	raw, err := sql.Open("sqlite", fmt.Sprintf("%s?_pragma=busy_timeout(5000)", filepath.Join(dataDir, "amg.db")))
	if err != nil {
		t.Fatalf("failed to open the database directly: %v", err)
	}
	defer func() { _ = raw.Close() }()
	var delivered int
	if err := raw.QueryRow(`
		SELECT wake_delivered FROM event_states WHERE subscriber_id = ? AND event_id = ?
	`, "sess_receipt_wire", admitted.ID).Scan(&delivered); err != nil {
		t.Fatalf("failed to read the wake receipt: %v", err)
	}
	if delivered != 1 {
		t.Fatalf("the receipt must exist by the time the frame reaches the harness, got wake_delivered=%d", delivered)
	}
}
