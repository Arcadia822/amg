package api

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/model"
	"github.com/arcadia/amg/internal/plugin"
	"github.com/arcadia/amg/internal/runtime"
)

// TestSessionFactSubscriptionSeesHTTPRegisterAndEnd is the isolated driver for
// the fact observer contract: it serves the real gateway surface on an actual
// loopback listener, registers and ends a session over HTTP, observes the
// committed facts through the App subscription channel, and reads the
// persisted facts back from Core. A repeated end over the same route is
// refused and replayed as nothing.
func TestSessionFactSubscriptionSeesHTTPRegisterAndEnd(t *testing.T) {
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

	httpCall := func(method, path, body string) (int, string) {
		t.Helper()
		req, err := http.NewRequest(method, baseURL+path, strings.NewReader(body))
		if err != nil {
			t.Fatalf("failed to build %s %s: %v", method, path, err)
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

	facts, detach := svc.SubscribeSessionFacts("task")
	t.Cleanup(detach)
	awaitFact := func(event string) model.SessionFactUpdate {
		t.Helper()
		select {
		case update, ok := <-facts:
			if !ok {
				t.Fatal("the fact subscription was closed while live")
			}
			if update.Event != event {
				t.Fatalf("expected a %s fact, got %+v", event, update)
			}
			return update
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for the %s fact", event)
			return model.SessionFactUpdate{}
		}
	}

	status, payload := httpCall(http.MethodPost, "/api/v1/sessions", `{"id":"sess_http_fact","title":"HTTP Fact","harness":"omp","workspace":"/tmp/http-fact-ws"}`)
	if status != http.StatusOK {
		t.Fatalf("session registration must succeed, got HTTP %d: %s", status, payload)
	}
	registered := awaitFact(model.SessionEventRegistered)
	if registered.Fact.SessionID != "sess_http_fact" || registered.Fact.Status != "active" {
		t.Fatalf("unexpected registration fact: %+v", registered.Fact)
	}

	status, payload = httpCall(http.MethodPost, "/api/v1/sessions/sess_http_fact/end", "")
	if status != http.StatusOK {
		t.Fatalf("session end must succeed, got HTTP %d: %s", status, payload)
	}
	ended := awaitFact(model.SessionEventEnded)
	if ended.Fact.SessionID != "sess_http_fact" || ended.Fact.Status != "ended" || ended.Fact.EndedAt == nil {
		t.Fatalf("unexpected end fact: %+v", ended.Fact)
	}
	recorded := *ended.Fact.EndedAt

	// The persisted state Core reports matches the observed fact.
	persisted, err := svc.SessionFact(ctx, "sess_http_fact")
	if err != nil {
		t.Fatalf("failed to read the persisted fact: %v", err)
	}
	if persisted.Status != "ended" || persisted.EndedAt == nil || !persisted.EndedAt.Equal(recorded) {
		t.Fatalf("persisted fact must match the observed end, got %+v", persisted)
	}

	// The HTTP read path reports the same persisted end.
	status, payload = httpCall(http.MethodGet, "/api/v1/subscribers", "")
	if status != http.StatusOK {
		t.Fatalf("subscriber listing failed, got HTTP %d: %s", status, payload)
	}
	var subscribers []model.Subscriber
	if err := json.Unmarshal([]byte(payload), &subscribers); err != nil {
		t.Fatalf("failed to decode subscribers: %v", err)
	}
	found := false
	for _, subscriber := range subscribers {
		if subscriber.ID == "sess_http_fact" {
			found = true
			if subscriber.Status != "ended" || subscriber.Connected {
				t.Fatalf("expected the ended session persisted, got %+v", subscriber)
			}
		}
	}
	if !found {
		t.Fatalf("the ended session is missing from the listing: %s", payload)
	}

	// A repeated end is refused and no fact is replayed; a new registration
	// proves the delivery order up to that point.
	status, payload = httpCall(http.MethodPost, "/api/v1/sessions/sess_http_fact/end", "")
	if status != http.StatusBadRequest {
		t.Fatalf("a repeated end must be refused, got HTTP %d: %s", status, payload)
	}
	status, payload = httpCall(http.MethodPost, "/api/v1/sessions", `{"id":"sess_http_next","title":"Next"}`)
	if status != http.StatusOK {
		t.Fatalf("the next registration must succeed, got HTTP %d: %s", status, payload)
	}
	next := awaitFact(model.SessionEventRegistered)
	if next.Fact.SessionID != "sess_http_next" {
		t.Fatalf("a repeated end must not replay a fact, got %+v", next)
	}
}
