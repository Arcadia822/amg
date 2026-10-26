package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/model"
	"github.com/arcadia/amg/internal/plugin"
)

// TestSessionFactHookSeesHTTPRegisterAndEnd drives the real HTTP session routes
// against a real gateway and observes the committed facts through an installed
// App hook. A repeated end over the same route is refused and replayed as nothing.
func TestSessionFactHookSeesHTTPRegisterAndEnd(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()

	registry, err := plugin.New(ctx, plugin.Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("failed to create the plugin registry: %v", err)
	}
	t.Cleanup(func() { registry.Close() })
	svc, err := core.New(ctx, core.Options{
		DataDir:         dataDir,
		Catalog:         registry,
		AppAuthorizer:   registry,
		MessageComposer: registry,
		Runtimes:        registry,
	})
	if err != nil {
		t.Fatalf("failed to create the core service: %v", err)
	}
	t.Cleanup(func() { _ = svc.Close() })

	updates := make(chan model.SessionFactUpdate, 8)
	svc.SetSessionFactHook("task", func(_ context.Context, update model.SessionFactUpdate) {
		updates <- update
	})

	server, err := New(svc, registry)
	if err != nil {
		t.Fatalf("failed to build the gateway surface: %v", err)
	}
	handler := server.Handler()

	awaitFact := func(event string) model.SessionFactUpdate {
		t.Helper()
		select {
		case update := <-updates:
			if update.Event != event {
				t.Fatalf("expected a %s fact, got %+v", event, update)
			}
			return update
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for the %s fact", event)
			return model.SessionFactUpdate{}
		}
	}

	body := `{"id":"sess_http_fact","title":"HTTP Fact","harness":"omp","workspace":"/tmp/http-fact-ws"}`
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/sessions", strings.NewReader(body)))
	if rec.Code != http.StatusOK {
		t.Fatalf("session registration must succeed, got HTTP %d: %s", rec.Code, rec.Body.String())
	}
	registered := awaitFact(model.SessionEventRegistered)
	if registered.Fact.SessionID != "sess_http_fact" || registered.Fact.Status != "active" {
		t.Fatalf("unexpected registration fact: %+v", registered.Fact)
	}

	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/sessions/sess_http_fact/end", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("session end must succeed, got HTTP %d: %s", rec.Code, rec.Body.String())
	}
	ended := awaitFact(model.SessionEventEnded)
	if ended.Fact.SessionID != "sess_http_fact" || ended.Fact.Status != "ended" || ended.Fact.EndedAt == nil {
		t.Fatalf("unexpected end fact: %+v", ended.Fact)
	}

	// The persisted state the HTTP read path reports matches the fact.
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/subscribers", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("subscriber listing failed, got HTTP %d: %s", rec.Code, rec.Body.String())
	}
	var subscribers []model.Subscriber
	if err := json.Unmarshal(rec.Body.Bytes(), &subscribers); err != nil {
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
		t.Fatalf("the ended session is missing from the listing: %s", rec.Body.String())
	}

	// A repeated end is refused and no fact is replayed; a new registration proves
	// the delivery order up to that point.
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/sessions/sess_http_fact/end", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("a repeated end must be refused, got HTTP %d: %s", rec.Code, rec.Body.String())
	}
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/sessions", strings.NewReader(`{"id":"sess_http_next","title":"Next"}`)))
	if rec.Code != http.StatusOK {
		t.Fatalf("the next registration must succeed, got HTTP %d: %s", rec.Code, rec.Body.String())
	}
	next := awaitFact(model.SessionEventRegistered)
	if next.Fact.SessionID != "sess_http_next" {
		t.Fatalf("a repeated end must not replay a fact, got %+v", next)
	}
}
