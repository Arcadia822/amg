package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/model"
	"github.com/arcadia/amg/internal/plugin"
	"github.com/arcadia/amg/internal/runtime"
)

// smokeSecret is the value the real plugin child authenticates with. Every response and
// the vault file are scanned for it: it must only ever exist inside the child's
// environment and the encrypted record.
const smokeSecret = "sk-live-vault-9f2a7c41e8b64d0fa3c5"

// smokePluginProgram is a real external plugin: line-delimited JSON-RPC 2.0 on stdio. On
// every dispatch it performs an HTTP request to the endpoint its manifest configures and
// authenticates with the declared credential from its environment. It reports the HTTP
// outcome, so the test observes what the child actually did, not what the gateway meant.
const smokePluginProgram = `package main

import (
	"encoding/json"
	"io"
	"net/http"
	"os"
	"time"
)

type request struct {
	ID     int64           ` + "`json:\"id\"`" + `
	Method string          ` + "`json:\"method\"`" + `
	Params json.RawMessage ` + "`json:\"params\"`" + `
}

func authenticate() (bool, string) {
	endpoint := os.Getenv("SMOKE_ENDPOINT")
	if endpoint == "" {
		return false, "no endpoint configured"
	}
	req, err := http.NewRequest(http.MethodPost, endpoint+"/login", nil)
	if err != nil {
		return false, "request: " + err.Error()
	}
	if token := os.Getenv("SMOKE_API_TOKEN"); token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return false, "transport: " + err.Error()
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return false, "status " + resp.Status
	}
	return true, "authenticated"
}

func main() {
	dec := json.NewDecoder(os.Stdin)
	enc := json.NewEncoder(os.Stdout)
	for {
		var req request
		if err := dec.Decode(&req); err != nil {
			if err == io.EOF {
				return
			}
			os.Exit(1)
		}
		var result any
		switch req.Method {
		case "initialize":
			result = map[string]any{"protocol_version": 1, "plugin_id": "smoke"}
		case "apps":
			result = []any{}
		case "runtimes":
			result = []any{}
		case "dispatch":
			ok, detail := authenticate()
			result = map[string]any{"success": ok, "detail": detail}
		case "shutdown":
			result = map[string]any{"ok": true}
		default:
			_ = enc.Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "error": map[string]any{"code": -32601, "message": "unknown method"}})
			continue
		}
		if err := enc.Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": result}); err != nil {
			os.Exit(1)
		}
	}
}
`

// buildSmokePlugin compiles the child once and returns its manifest path.
func buildSmokePlugin(t *testing.T, dir, endpoint string) string {
	t.Helper()
	srcDir := filepath.Join(dir, "plugin-src")
	if err := os.MkdirAll(srcDir, 0o755); err != nil {
		t.Fatalf("mkdir plugin src: %v", err)
	}
	src := filepath.Join(srcDir, "main.go")
	if err := os.WriteFile(src, []byte(smokePluginProgram), 0o644); err != nil {
		t.Fatalf("write plugin source: %v", err)
	}
	bin := filepath.Join(srcDir, "smoke-plugin")
	build := exec.Command("go", "build", "-o", bin, "main.go")
	build.Dir = srcDir
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build plugin: %v\n%s", err, out)
	}

	manifest := map[string]any{
		"id":               "smoke",
		"name":             "Smoke",
		"version":          "1.0.0",
		"protocol_version": 1,
		"command":          bin,
		"env":              map[string]any{"SMOKE_ENDPOINT": endpoint},
		"behaviors":        []string{"smoke.login"},
		"apps": []any{map[string]any{
			"id": "smokeapp", "name": "Smoke App",
			"schema": map[string]any{
				"$schema": "https://json-schema.org/draft/2020-12/schema",
				"type":    "object",
				"properties": map[string]any{
					"type": map[string]any{"type": "string", "enum": []string{"smoke.ping"}},
				},
			},
			"delivery": map[string]any{
				"modes":          []string{model.SubscriptionModeInSession, model.SubscriptionModeNewSession},
				"default_mode":   model.SubscriptionModeInSession,
				"default_notify": true,
			},
			"credentials": []any{map[string]any{
				"name": "api_token", "env": "SMOKE_API_TOKEN", "required": true,
				"help": "Bearer token for the owned endpoint",
			}},
		}},
	}
	raw, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}
	path := filepath.Join(srcDir, "plugin.json")
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
	return path
}

// authRecorder is the owned HTTP endpoint: it accepts exactly one bearer value and records
// whether each attempt carried it.
type authRecorder struct {
	mu      sync.Mutex
	want    string
	attempt []string
}

func (a *authRecorder) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	auth := r.Header.Get("Authorization")
	a.mu.Lock()
	a.attempt = append(a.attempt, auth)
	a.mu.Unlock()
	if auth != "Bearer "+a.want {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (a *authRecorder) attempts() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]string, len(a.attempt))
	copy(out, a.attempt)
	return out
}

// TestVaultCredentialDrivesRealPluginThenRevokeStopsIt is the end-to-end acceptance for the
// App vault: a real external plugin process authenticates to an owned local HTTP endpoint
// with a stored credential, the credential is revoked, and the very next call re-spawns the
// plugin without it. It also proves the value never reaches a response body or the disk.
func TestVaultCredentialDrivesRealPluginThenRevokeStopsIt(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()

	endpoint := &authRecorder{want: smokeSecret}
	server := httptest.NewServer(endpoint)
	t.Cleanup(server.Close)

	vault, err := core.OpenVault(dataDir)
	if err != nil {
		t.Fatalf("open vault: %v", err)
	}
	registry, err := plugin.New(ctx, plugin.Options{DataDir: dataDir, Vault: vault})
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}
	t.Cleanup(func() { _ = registry.Close() })
	runtimes, err := runtime.NewDirectory(runtime.Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("new runtime directory: %v", err)
	}
	t.Cleanup(func() { _ = runtimes.Close() })
	registry.SetRuntimeOwner(runtimes)
	svc, err := core.New(ctx, core.Options{
		DataDir: dataDir, Catalog: registry, AppAuthorizer: registry,
		MessageComposer: registry, Runtimes: runtimes, Vault: vault,
	})
	if err != nil {
		t.Fatalf("new core: %v", err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	apiServer, err := New(svc, registry)
	if err != nil {
		t.Fatalf("new server: %v", err)
	}
	handler := apiServer.Handler()

	call := func(method, path string, body any) *httptest.ResponseRecorder {
		t.Helper()
		var reader io.Reader
		if body != nil {
			raw, err := json.Marshal(body)
			if err != nil {
				t.Fatalf("marshal body: %v", err)
			}
			reader = bytes.NewReader(raw)
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(method, path, reader))
		return rec
	}

	manifestPath := buildSmokePlugin(t, t.TempDir(), server.URL)

	// 1. A plugin whose required credential is absent is refused loudly by the explicit
	// install, but its declarations are published so the value can be stored.
	rec := call(http.MethodPost, "/api/v1/plugins", map[string]any{"path": manifestPath})
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("install without a credential returned HTTP %d: %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "smokeapp/api_token") {
		t.Fatalf("install error does not name the missing credential: %s", rec.Body.String())
	}
	if got := endpoint.attempts(); len(got) != 0 {
		t.Fatalf("a plugin without its credential still reached the endpoint: %v", got)
	}

	rec = call(http.MethodGet, "/api/v1/apps/smokeapp/vault", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("declaration listing returned HTTP %d: %s", rec.Code, rec.Body.String())
	}
	var declarations []model.VaultDeclaration
	if err := json.Unmarshal(rec.Body.Bytes(), &declarations); err != nil {
		t.Fatalf("decode declarations: %v", err)
	}
	if len(declarations) != 1 || declarations[0].Present || declarations[0].Env != "SMOKE_API_TOKEN" {
		t.Fatalf("unexpected declarations: %+v", declarations)
	}

	// 2. Store the value through the management body. The write answers with metadata only.
	rec = call(http.MethodPut, "/api/v1/apps/smokeapp/vault/api_token", map[string]any{"value": smokeSecret, "rev": 0})
	if rec.Code != http.StatusOK {
		t.Fatalf("store value returned HTTP %d: %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), smokeSecret) {
		t.Fatalf("the write echoed the stored value: %s", rec.Body.String())
	}
	var stored model.VaultDeclaration
	if err := json.Unmarshal(rec.Body.Bytes(), &stored); err != nil {
		t.Fatalf("decode stored declaration: %v", err)
	}
	if !stored.Present || stored.Rev != 1 {
		t.Fatalf("stored declaration = %+v", stored)
	}

	// 3. A real behavior dispatch starts the real child, which authenticates to the owned
	// endpoint with the stored value.
	if err := registry.Dispatch(ctx, model.BehaviorEvent{BehaviorIDs: []string{"smoke.login"}}); err != nil {
		t.Fatalf("dispatch: %v", err)
	}
	attempts := endpoint.attempts()
	if len(attempts) != 1 || attempts[0] != "Bearer "+smokeSecret {
		t.Fatalf("endpoint saw %v, want one authenticated call", attempts)
	}

	// 4. A registered session is a separate lifecycle: revoking a credential stops the
	// plugin process, never the Harness session it once launched.
	session, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_smoke", Title: "Smoke"})
	if err != nil {
		t.Fatalf("register session: %v", err)
	}

	rec = call(http.MethodDelete, "/api/v1/apps/smokeapp/vault/api_token", map[string]any{"rev": 1})
	if rec.Code != http.StatusOK {
		t.Fatalf("revoke returned HTTP %d: %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), smokeSecret) {
		t.Fatalf("the revoke response leaked the value: %s", rec.Body.String())
	}
	after, err := svc.Subscriber(ctx, session.ID)
	if err != nil {
		t.Fatalf("read session after revoke: %v", err)
	}
	if after.Status != "active" {
		t.Fatalf("revoking a credential changed the session status to %q", after.Status)
	}

	// 5. The next call re-spawns the plugin without the value. Because the credential is
	// required, the spawn refuses loudly instead of starting without it, and the endpoint
	// sees no second attempt: the process that held the old copy is gone.
	err = registry.Dispatch(ctx, model.BehaviorEvent{BehaviorIDs: []string{"smoke.login"}})
	if err == nil || !strings.Contains(err.Error(), "smokeapp/api_token") {
		t.Fatalf("dispatch after revoke returned %v", err)
	}
	if attempts = endpoint.attempts(); len(attempts) != 1 {
		t.Fatalf("endpoint saw %v after revocation, want no new attempt", attempts)
	}

	// 6. The value exists in one place only: the encrypted record. No response body and no
	// file under the data directory carries it in the clear.
	leakSurfaces := map[string]string{}
	for name, path := range map[string]string{
		"apps":       "/api/v1/apps",
		"plugins":    "/api/v1/plugins",
		"vault list": "/api/v1/apps/smokeapp/vault",
		"schemas":    "/api/v1/tool-schemas",
		"hello":      "/api/v1/hello",
	} {
		rec := call(http.MethodGet, path, nil)
		leakSurfaces[name] = rec.Body.String()
	}
	for name, body := range leakSurfaces {
		if strings.Contains(body, smokeSecret) {
			t.Fatalf("%s response leaked the value: %s", name, body)
		}
	}

	err = filepath.Walk(dataDir, func(path string, info os.FileInfo, walkErr error) error {
		if walkErr != nil || info.IsDir() {
			return walkErr
		}
		raw, readErr := os.ReadFile(path)
		if readErr != nil {
			return readErr
		}
		if strings.Contains(string(raw), smokeSecret) {
			return fmt.Errorf("%s contains the plaintext value", path)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("data directory scan: %v", err)
	}

	// 7. Re-save through the management list: after a revoke the name is not present
	// and carries no value, but the list still publishes the tombstone revision a
	// metadata-only client needs to recreate the value, and the re-created value
	// continues above the tombstone instead of restarting at 1.
	rec = call(http.MethodGet, "/api/v1/apps/smokeapp/vault", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("list after revoke returned HTTP %d: %s", rec.Code, rec.Body.String())
	}
	var afterRevoke []model.VaultDeclaration
	if err := json.Unmarshal(rec.Body.Bytes(), &afterRevoke); err != nil {
		t.Fatalf("decode list after revoke: %v", err)
	}
	if len(afterRevoke) != 1 || afterRevoke[0].Present || afterRevoke[0].Rev != 0 || afterRevoke[0].TombstoneRev != 2 {
		t.Fatalf("revoked listing = %+v", afterRevoke)
	}
	if _, err := registry.PutVaultValue(ctx2mgmt(), "smokeapp", "api_token", smokeSecret, afterRevoke[0].TombstoneRev); err != nil {
		t.Fatalf("re-save via the published tombstone revision: %v", err)
	}
	// A stale revision is still refused: the compare-and-set boundary did not move.
	if _, err := registry.PutVaultValue(ctx2mgmt(), "smokeapp", "api_token", "stale", 1); !errors.Is(err, model.ErrVaultConflict) {
		t.Fatalf("stale re-save returned %v, want a conflict", err)
	}
	rec = call(http.MethodGet, "/api/v1/apps/smokeapp/vault/api_token/reveal", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("reveal returned HTTP %d: %s", rec.Code, rec.Body.String())
	}
	var revealed struct {
		Value string `json:"value"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &revealed); err != nil {
		t.Fatalf("decode reveal: %v", err)
	}
	if revealed.Value != smokeSecret {
		t.Fatalf("reveal returned %q", revealed.Value)
	}
}

// ctx2mgmt is the management boundary the API derives from a trusted request.
func ctx2mgmt() context.Context {
	return model.WithAccessContext(context.Background(), model.AccessContext{Management: true})
}
