package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/model"
	"github.com/arcadia/amg/internal/plugin"
)

// TestManagementKeyFileIsPrivate verifies the operator credential is created once,
// persisted with 0600 permissions, reused on the next load, and never a fixed value.
func TestManagementKeyFileIsPrivate(t *testing.T) {
	dataDir := t.TempDir()

	first, err := EnsureManagementKey(dataDir)
	if err != nil {
		t.Fatalf("failed to ensure a management key: %v", err)
	}
	if len(first) < 32 {
		t.Fatalf("expected a strong generated key, got %q", first)
	}
	path := filepath.Join(dataDir, ManagementKeyFileName)
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("management key file is missing: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0600 {
		t.Fatalf("management key must be 0600, got %o", perm)
	}

	second, err := EnsureManagementKey(dataDir)
	if err != nil {
		t.Fatalf("failed to reload the management key: %v", err)
	}
	if second != first {
		t.Fatalf("an existing management key must be reused, got %q then %q", first, second)
	}
	loaded, err := LoadManagementKey(dataDir)
	if err != nil {
		t.Fatalf("failed to load the management key: %v", err)
	}
	if loaded != first {
		t.Fatalf("LoadManagementKey returned %q, want %q", loaded, first)
	}

	other, err := EnsureManagementKey(t.TempDir())
	if err != nil {
		t.Fatalf("failed to ensure a second management key: %v", err)
	}
	if other == first {
		t.Fatalf("two gateways must not share one management key")
	}

	if _, err := LoadManagementKey(t.TempDir()); err == nil {
		t.Fatalf("expected a missing management key to be an error")
	}

	// An empty key file left world-readable must never start carrying a credential it
	// cannot protect: the replacement key is written privately and the file repaired.
	loose := t.TempDir()
	loosePath := filepath.Join(loose, ManagementKeyFileName)
	if err := os.WriteFile(loosePath, nil, 0644); err != nil {
		t.Fatalf("failed to seed the empty key file: %v", err)
	}
	looseKey, err := EnsureManagementKey(loose)
	if err != nil {
		t.Fatalf("failed to ensure a key over an empty file: %v", err)
	}
	if looseKey == "" {
		t.Fatalf("expected a generated key")
	}
	looseInfo, err := os.Stat(loosePath)
	if err != nil {
		t.Fatalf("failed to stat the repaired key file: %v", err)
	}
	if perm := looseInfo.Mode().Perm(); perm != 0600 {
		t.Fatalf("an existing empty key file must be repaired to 0600, got %o", perm)
	}
	if reloaded, err := LoadManagementKey(loose); err != nil || reloaded != looseKey {
		t.Fatalf("expected the repaired file to hold the generated key, got %q (%v)", reloaded, err)
	}

	// A readable non-empty key file is repaired before it is accepted.
	repair := t.TempDir()
	repairPath := filepath.Join(repair, ManagementKeyFileName)
	if err := os.WriteFile(repairPath, []byte("kept-key-value\n"), 0644); err != nil {
		t.Fatalf("failed to seed the readable key file: %v", err)
	}
	kept, err := EnsureManagementKey(repair)
	if err != nil {
		t.Fatalf("failed to accept an existing key: %v", err)
	}
	if kept != "kept-key-value" {
		t.Fatalf("an existing key must be reused, got %q", kept)
	}
	repairInfo, err := os.Stat(repairPath)
	if err != nil {
		t.Fatalf("failed to stat the repaired key file: %v", err)
	}
	if perm := repairInfo.Mode().Perm(); perm != 0600 {
		t.Fatalf("an existing readable key file must be repaired to 0600, got %o", perm)
	}
}

// TestEnsureManagementKeyConvergesOnOneKey verifies simultaneous first initializers of
// one data directory - a gateway that starts while `management key` runs - claim one
// credential: every caller returns the same key that the key file holds with 0600.
func TestEnsureManagementKeyConvergesOnOneKey(t *testing.T) {
	for _, tc := range []struct {
		name string
		seed func(t *testing.T, dataDir string)
	}{
		{
			name: "fresh data directory",
			seed: func(*testing.T, string) {},
		},
		{
			name: "empty leftover key file",
			seed: func(t *testing.T, dataDir string) {
				t.Helper()
				if err := os.WriteFile(filepath.Join(dataDir, ManagementKeyFileName), nil, 0644); err != nil {
					t.Fatalf("failed to seed the empty key file: %v", err)
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dataDir := t.TempDir()
			tc.seed(t, dataDir)

			const callers = 12
			start := make(chan struct{})
			keys := make([]string, callers)
			errs := make([]error, callers)
			var wg sync.WaitGroup
			for i := range keys {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					<-start
					keys[i], errs[i] = EnsureManagementKey(dataDir)
				}(i)
			}
			close(start)
			wg.Wait()

			for i := range keys {
				if errs[i] != nil {
					t.Fatalf("initializer %d failed: %v", i, errs[i])
				}
				if keys[i] != keys[0] {
					t.Fatalf("initializer %d returned a different credential than initializer 0", i)
				}
			}
			if len(keys[0]) < 32 {
				t.Fatalf("expected a strong generated key, got %q", keys[0])
			}
			loaded, err := LoadManagementKey(dataDir)
			if err != nil {
				t.Fatalf("failed to load the converged management key: %v", err)
			}
			if loaded != keys[0] {
				t.Fatalf("the key file holds %q, want the converged key %q", loaded, keys[0])
			}
			path := filepath.Join(dataDir, ManagementKeyFileName)
			info, err := os.Stat(path)
			if err != nil {
				t.Fatalf("management key file is missing: %v", err)
			}
			if perm := info.Mode().Perm(); perm != 0600 {
				t.Fatalf("management key must be 0600, got %o", perm)
			}
			// The credential is claimed once: a later initializer - the `serve` that
			// starts after the CLI - reuses it instead of publishing another one.
			again, err := EnsureManagementKey(dataDir)
			if err != nil {
				t.Fatalf("failed to reuse the converged management key: %v", err)
			}
			if again != keys[0] {
				t.Fatalf("an existing management key must be reused, got %q then %q", keys[0], again)
			}
		})
	}
}

// TestProtectedResourceRoutesRequireManagement verifies the credential and close
// routes fail closed: no header, a Session ID, a peer address or an inbox token are
// all refused without a message that echoes the presented credential.
func TestProtectedResourceRoutesRequireManagement(t *testing.T) {
	const key = "operator-key-value"
	ctx := context.Background()
	dataDir := t.TempDir()

	registry, err := plugin.New(ctx, plugin.Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("failed to create the plugin registry: %v", err)
	}
	t.Cleanup(func() { registry.Close() })
	// The same generic App capability wiring serve uses, so the route guard is
	// exercised against the production service shape.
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
	t.Cleanup(func() { svc.Close() })

	server, err := New(svc, registry, key)
	if err != nil {
		t.Fatalf("failed to build the gateway surface: %v", err)
	}
	handler := server.Handler()

	routes := []struct {
		method string
		path   string
	}{
		{http.MethodGet, "/api/v1/apps/inbox/resources/inb_1/credential"},
		{http.MethodPost, "/api/v1/apps/inbox/resources/inb_1/close"},
	}

	for _, route := range routes {
		for _, tc := range []struct {
			name     string
			session  string
			auth     string
			remote   string
			wantCode int
		}{
			{name: "no credential", wantCode: http.StatusUnauthorized},
			{name: "session only", session: "sess_1", wantCode: http.StatusUnauthorized},
			{name: "inbox token", auth: "Bearer inbox-token", wantCode: http.StatusForbidden, remote: "127.0.0.1:5555"},
			{name: "wrong key", auth: "Bearer nope", wantCode: http.StatusForbidden},
			// A verified management key passes the guard and reaches the app's own
			// resource manager; the unknown resource is then an ordinary refusal.
			{name: "management key", auth: "Bearer " + key, wantCode: http.StatusBadRequest},
		} {
			t.Run(route.method+" "+route.path+" "+tc.name, func(t *testing.T) {
				req := httptest.NewRequest(route.method, route.path, nil)
				if tc.session != "" {
					req.Header.Set("X-AMG-Session-ID", tc.session)
				}
				if tc.auth != "" {
					req.Header.Set("Authorization", tc.auth)
				}
				if tc.remote != "" {
					req.RemoteAddr = tc.remote
				}
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, req)
				if rec.Code != tc.wantCode {
					t.Fatalf("expected HTTP %d, got %d (%s)", tc.wantCode, rec.Code, rec.Body.String())
				}
				var body map[string]any
				if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
					t.Fatalf("expected a JSON error body, got %q", rec.Body.String())
				}
				message, _ := body["error"].(string)
				if message == "" {
					t.Fatalf("expected an error message, got %q", rec.Body.String())
				}
				for _, secret := range []string{"inbox-token", "nope"} {
					if strings.Contains(message, secret) {
						t.Fatalf("the refusal must not echo the presented credential: %q", message)
					}
				}
			})
		}
	}
}

// TestWebhookHeadersDropCredentials verifies a raw webhook's authentication material
// never reaches plugin recognition or event persistence.
func TestWebhookHeadersDropCredentials(t *testing.T) {
	header := http.Header{}
	header.Set("Authorization", "Bearer super-secret")
	header.Set("Proxy-Authorization", "Basic abc")
	header.Set("X-Api-Key", "key-material")
	header.Set("Cookie", "session=secret")
	header.Set("X-Hub-Signature-256", "sha256=abc")
	header.Set("X-Gitlab-Token", "glpat-material")
	header.Set("X-Amz-Security-Token", "aws-material")
	header.Set("X-AMG-Session-ID", "sess_1")
	header.Set("X-GitHub-Event", "check_run")
	header.Set("X-GitHub-Delivery", "delivery-1")

	sanitized := sanitizeWebhookHeaders(header)

	for _, dropped := range []string{"Authorization", "Proxy-Authorization", "X-Api-Key", "Cookie", "X-Hub-Signature-256", "X-Gitlab-Token", "X-Amz-Security-Token", "X-AMG-Session-ID"} {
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

// TestManagementBearerIsNotAnInboxReadCredential drives the real gateway with a
// real Inbox: the verified management key is the one human-only write credential.
// It must not read the Inbox's retained history or an event's detail - those stay
// bound to the receiver credential - while revealing that credential stays a
// verified management action the receiver credential itself cannot perform.
func TestManagementBearerIsNotAnInboxReadCredential(t *testing.T) {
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
	t.Cleanup(func() { svc.Close() })

	const operatorKey = "operator-key-value"
	server, err := New(svc, registry, operatorKey)
	if err != nil {
		t.Fatalf("failed to build the gateway surface: %v", err)
	}
	handler := server.Handler()

	session, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_mgmt", Title: "Human", Harness: "omp", Workspace: "/tmp/mgmt-ws"})
	if err != nil {
		t.Fatalf("failed to register the session: %v", err)
	}

	created, err := registry.CallAppTool(ctx, "amg_inbox_create", json.RawMessage(`{"name":"mgmt-probe"}`))
	if err != nil {
		t.Fatalf("failed to create the Inbox: %v", err)
	}
	raw, err := json.Marshal(created)
	if err != nil {
		t.Fatalf("failed to encode the creation result: %v", err)
	}
	var creation struct {
		Inbox model.AppResource `json:"inbox"`
		Token string            `json:"token"`
	}
	if err := json.Unmarshal(raw, &creation); err != nil || creation.Inbox.ID == "" || creation.Token == "" {
		t.Fatalf("failed to read the created Inbox from %s: %v", raw, err)
	}

	// An event lands on the Inbox; the credential-less publisher gets the admission
	// receipt with the stable event id only.
	body, err := json.Marshal(map[string]any{
		"app_id":    "inbox",
		"type":      "inbox.message",
		"dedup_key": creation.Inbox.ID + ":mgmt-event",
		"data": map[string]any{
			"format":   "amg.message.v1",
			"inbox_id": creation.Inbox.ID,
			"message": map[string]any{
				"title":   "",
				"content": "receiver payload",
				"data":    map[string]any{},
			},
		},
	})
	if err != nil {
		t.Fatalf("failed to encode the publication: %v", err)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/events", strings.NewReader(string(body))))
	if rec.Code != http.StatusOK {
		t.Fatalf("publication must be accepted, got HTTP %d: %s", rec.Code, rec.Body.String())
	}
	var receipt map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &receipt); err != nil {
		t.Fatalf("expected a JSON response, got %q", rec.Body.String())
	}
	eventID, _ := receipt["id"].(string)
	if receipt["admitted"] != true || eventID == "" {
		t.Fatalf("expected an admission receipt with the event id, got %s", receipt)
	}

	get := func(token string, path string) int {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, path, nil)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec.Code
	}

	// The management key is not a receiver credential: retained history and the
	// event detail are refused.
	if code := get(operatorKey, "/api/v1/subscribers/"+session.ID+"/apps/inbox/events?scope=retained"); code != http.StatusForbidden {
		t.Fatalf("the management key must not read retained Inbox history, got HTTP %d", code)
	}
	if code := get(operatorKey, "/api/v1/subscribers/"+session.ID+"/events/"+eventID); code != http.StatusForbidden {
		t.Fatalf("the management key must not read the Inbox event detail, got HTTP %d", code)
	}

	// The Inbox's own receiver credential keeps the read path, so the refusals
	// above are the management scope's, not the routes'.
	if code := get(creation.Token, "/api/v1/subscribers/"+session.ID+"/apps/inbox/events?scope=retained"); code != http.StatusOK {
		t.Fatalf("the receiver credential must read retained Inbox history, got HTTP %d", code)
	}

	// Revealing the credential stays a verified management action, and the receiver
	// credential alone cannot perform it.
	rec = httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/apps/inbox/resources/"+creation.Inbox.ID+"/credential", nil)
	req.Header.Set("Authorization", "Bearer "+operatorKey)
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("the management key must reveal the receiver credential, got HTTP %d: %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), creation.Token) {
		t.Fatalf("the credential reveal must return the receiver token, got %s", rec.Body.String())
	}
	if code := get(creation.Token, "/api/v1/apps/inbox/resources/"+creation.Inbox.ID+"/credential"); code != http.StatusForbidden {
		t.Fatalf("the receiver credential must not perform management actions, got HTTP %d", code)
	}
}

func TestManagementKeyLockFailureReturnsNoUnlock(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "closed-management-key-*")
	if err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	unlock, err := lockManagementKeyFile(file)
	if err == nil || unlock != nil {
		t.Fatalf("failed exclusive lock must refuse replacement: unlock returned=%t, err=%v", unlock != nil, err)
	}
}
