package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/plugin"
	"github.com/arcadia/amg/internal/runtime"
	"github.com/arcadia/amg/internal/version"
	"github.com/arcadia/amg/pkg/model"
)

// TestHelloEndpoint verifies GET /api/v1/hello reports the gateway identity,
// runtime version, protocol version, deployment mode, and trusted network notice.
func TestHelloEndpoint(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()

	registry, err := plugin.New(ctx, plugin.Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("failed to create plugin registry: %v", err)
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
		t.Fatalf("failed to create core service: %v", err)
	}
	registry.Activate(svc)
	t.Cleanup(func() { svc.Close() })

	var localNotice, hubNotice string

	t.Run("default loopback and local mode", func(t *testing.T) {
		server, err := New(svc, registry)
		if err != nil {
			t.Fatalf("failed to create server: %v", err)
		}
		handler := server.Handler()

		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/hello", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("hello endpoint returned HTTP %d: %s", rec.Code, rec.Body.String())
		}

		var hello HelloResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &hello); err != nil {
			t.Fatalf("failed to parse hello response: %v", err)
		}

		if hello.Name != "amg" {
			t.Errorf("hello.Name = %q, want %q", hello.Name, "amg")
		}
		if hello.Version == "" {
			t.Errorf("hello.Version must not be empty")
		}
		if hello.Version != version.Get() {
			t.Errorf("hello.Version = %q, want %q", hello.Version, version.Get())
		}
		if hello.Protocol != "1" {
			t.Errorf("hello.Protocol = %q, want %q", hello.Protocol, "1")
		}
		if hello.Mode != "local" {
			t.Errorf("hello.Mode = %q, want %q", hello.Mode, "local")
		}
		localNotice = hello.TrustedNetwork
	})

	t.Run("hub mode and non-loopback notice", func(t *testing.T) {
		server, err := New(svc, registry, WithMode("hub"), WithLoopback(false), WithVersion("v2.0.0-custom"))
		if err != nil {
			t.Fatalf("failed to create server: %v", err)
		}
		handler := server.Handler()

		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/hello", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("hello endpoint returned HTTP %d: %s", rec.Code, rec.Body.String())
		}

		var hello HelloResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &hello); err != nil {
			t.Fatalf("failed to parse hello response: %v", err)
		}

		if hello.Mode != "hub" {
			t.Errorf("hello.Mode = %q, want %q", hello.Mode, "hub")
		}
		if hello.Version != "v2.0.0-custom" {
			t.Errorf("hello.Version = %q, want %q", hello.Version, "v2.0.0-custom")
		}
		hubNotice = hello.TrustedNetwork
	})

	if localNotice == "" || hubNotice == "" {
		t.Fatalf("trusted network notices must not be empty: local=%q hub=%q", localNotice, hubNotice)
	}
	if localNotice == hubNotice {
		t.Fatalf("trusted network notice must vary with the loopback boundary, both got %q", localNotice)
	}
}

// TestResourceManagementWithoutGlobalKey verifies resource credential retrieval
// and resource closing require no global management key on the trusted network boundary,
// while receiver history and detail remain strictly guarded by receiver tokens.
func TestResourceManagementWithoutGlobalKey(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()

	registry, err := plugin.New(ctx, plugin.Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("failed to create plugin registry: %v", err)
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
		t.Fatalf("failed to create core service: %v", err)
	}
	registry.Activate(svc)
	t.Cleanup(func() { svc.Close() })

	server, err := New(svc, registry)
	if err != nil {
		t.Fatalf("failed to build gateway surface: %v", err)
	}
	handler := server.Handler()

	session, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_test", Title: "Human", Harness: "omp", Workspace: "/tmp/ws"})
	if err != nil {
		t.Fatalf("failed to register session: %v", err)
	}

	created, err := callInboxCreate(ctx, t, svc, registry, session.ID, "mgmt-probe")
	if err != nil {
		t.Fatalf("failed to create inbox: %v", err)
	}
	raw, err := json.Marshal(created)
	if err != nil {
		t.Fatalf("failed to encode creation result: %v", err)
	}
	var creation struct {
		Inbox model.AppResource `json:"inbox"`
		Token string            `json:"token"`
	}
	if err := json.Unmarshal(raw, &creation); err != nil || creation.Inbox.ID == "" || creation.Token == "" {
		t.Fatalf("failed to read created inbox: %v", err)
	}

	// 1. Reveal credential without any key or token -> 200 OK
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/apps/inbox/resources/"+creation.Inbox.ID+"/credential", nil)
	req.Header.Set("Authorization", "Bearer "+creation.Token)
	req.Header.Set("X-AMG-Session-ID", session.ID)
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("credential reveal without key must succeed with 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var credResp struct {
		Token string `json:"token"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &credResp); err != nil || credResp.Token != creation.Token {
		t.Fatalf("credential reveal token mismatch: got %q, want %q", credResp.Token, creation.Token)
	}

	// 2. Publish an event to this Inbox
	body, _ := json.Marshal(map[string]any{
		"app_id":    "inbox",
		"type":      "inbox.message",
		"dedup_key": creation.Inbox.ID + ":event1",
		"data": map[string]any{
			"format":   "amg.message.v1",
			"inbox_id": creation.Inbox.ID,
			"message": map[string]any{
				"title":   "hello",
				"content": "test payload",
				"data":    map[string]any{},
			},
		},
	})
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/events", strings.NewReader(string(body))))
	if rec.Code != http.StatusOK {
		t.Fatalf("event publication failed with %d: %s", rec.Code, rec.Body.String())
	}

	// 3. Receiver endpoints still strictly require the receiver token
	get := func(token string, path string) int {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("X-AMG-Session-ID", session.ID)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		r := httptest.NewRecorder()
		handler.ServeHTTP(r, req)
		return r.Code
	}

	retainedPath := "/api/v1/subscribers/" + session.ID + "/apps/inbox/events?scope=retained"
	if code := get("", retainedPath); code != http.StatusUnauthorized {
		t.Fatalf("reading retained history without token must be 401, got %d", code)
	}
	if code := get("wrong-token", retainedPath); code != http.StatusForbidden {
		t.Fatalf("reading retained history with wrong token must be 403, got %d", code)
	}
	if code := get(creation.Token, retainedPath); code != http.StatusOK {
		t.Fatalf("reading retained history with valid receiver token must be 200, got %d", code)
	}

	// 4. Close resource without any key -> 200 OK
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/api/v1/apps/inbox/resources/"+creation.Inbox.ID+"/close", nil)
	req.Header.Set("Authorization", "Bearer "+creation.Token)
	req.Header.Set("X-AMG-Session-ID", session.ID)
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("resource close without key must succeed with 200, got %d: %s", rec.Code, rec.Body.String())
	}
}

// TestWebhookHeadersDropCredentials verifies webhook authentication material
// never reaches plugin recognition or event persistence.
func TestWebhookHeadersDropCredentials(t *testing.T) {
	header := http.Header{}
	header.Set("Authorization", "Bearer super-secret")
	header.Set("Proxy-Authorization", "Basic abc")
	header.Set("X-Api-Key", "key-material")
	header.Set("Cookie", "session=secret")
	header.Set("X-Hub-Signature-256", "sha256=abc")
	header.Set("Linear-Signature", "deadbeef")
	header.Set("X-Gitlab-Token", "glpat-material")
	header.Set("X-Amz-Security-Token", "aws-material")
	header.Set("X-AMG-Session-ID", "sess_1")
	header.Set("X-GitHub-Event", "check_run")
	header.Set("X-GitHub-Delivery", "delivery-1")

	sanitized := sanitizeWebhookHeaders(header)

	for _, dropped := range []string{"Authorization", "Proxy-Authorization", "X-Api-Key", "Cookie", "X-Hub-Signature-256", "Linear-Signature", "X-Gitlab-Token", "X-Amz-Security-Token", "X-AMG-Session-ID"} {
		if _, ok := sanitized[http.CanonicalHeaderKey(dropped)]; ok {
			t.Fatalf("header %q must be dropped before plugin recognition", dropped)
		}
	}
	for _, kept := range []string{"X-GitHub-Event", "X-GitHub-Delivery"} {
		if sanitized[http.CanonicalHeaderKey(kept)] == "" {
			t.Fatalf("header %q is source metadata, not a credential, and must be kept", kept)
		}
	}
}
