package api

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/plugin"
	"github.com/arcadia/amg/pkg/model"
)

// webhookEnv is the real inbound boundary: the built-in App catalog, Core and the
// HTTP handler, with no signing secret stored anywhere.
type webhookEnv struct {
	http *httptest.Server
}

func newWebhookEnv(t *testing.T) *webhookEnv {
	t.Helper()
	ctx := context.Background()
	dataDir := t.TempDir()
	vault, err := core.OpenVault(dataDir)
	if err != nil {
		t.Fatalf("open vault: %v", err)
	}
	t.Cleanup(func() { _ = vault.Close() })
	reg, err := plugin.New(ctx, plugin.Options{DataDir: dataDir, Vault: vault})
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}
	t.Cleanup(func() { _ = reg.Close() })
	svc, err := core.New(ctx, core.Options{DataDir: dataDir, Catalog: reg, Vault: vault})
	if err != nil {
		t.Fatalf("new core service: %v", err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	server, err := New(svc, reg)
	if err != nil {
		t.Fatalf("new api server: %v", err)
	}
	ts := httptest.NewServer(server.Handler())
	t.Cleanup(ts.Close)
	return &webhookEnv{http: ts}
}

func (e *webhookEnv) post(t *testing.T, method, path string, body []byte, headers map[string]string) (int, []byte) {
	t.Helper()
	req, err := http.NewRequest(method, e.http.URL+path, bytes.NewReader(body))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := e.http.Client().Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	return resp.StatusCode, raw
}

func githubAdmissionPayload() []byte {
	return []byte(`{"action":"opened","pull_request":{"number":7,"title":"No signature gate","state":"open","head":{"sha":"0f1e2d3","ref":"main"},"base":{"ref":"main"},"user":{"login":"arcadia"}},"repository":{"full_name":"Arcadia822/amg"},"sender":{"login":"arcadia"}}`)
}

func linearAdmissionPayload() []byte {
	return []byte(`{"action":"create","type":"Issue","data":{"id":"issue-1","identifier":"FAC-35","title":"No signature gate","priority":2,"state":{"name":"In Progress","type":"started"},"team":{"key":"FAC"}}}`)
}

// TestWebhookInboundHasNoSignatureGate pins the delivered behavior of the inbound
// boundary: the gateway runs no signature verification, so a GitHub or Linear
// delivery is admitted whether it carries no signature, a wrong one, or one that
// would need a secret nobody stored. What it never does is claim the request was
// verified, or persist the signature header as source metadata.
func TestWebhookInboundHasNoSignatureGate(t *testing.T) {
	env := newWebhookEnv(t)

	for _, tc := range []struct {
		name       string
		body       []byte
		headers    map[string]string
		wantApp    string
		wantType   string
		droppedHdr string
	}{
		{
			name:     "github without a signature",
			body:     githubAdmissionPayload(),
			headers:  map[string]string{"X-GitHub-Event": "pull_request", "X-GitHub-Delivery": "adm-gh-unsigned"},
			wantApp:  "github",
			wantType: "pull_request.opened",
		},
		{
			name: "github with a wrong signature",
			body: githubAdmissionPayload(),
			headers: map[string]string{
				"X-GitHub-Event":      "pull_request",
				"X-GitHub-Delivery":   "adm-gh-bad",
				"X-Hub-Signature-256": "sha256=" + strings.Repeat("0", 64),
			},
			wantApp:    "github",
			wantType:   "pull_request.opened",
			droppedHdr: "X-Hub-Signature-256",
		},
		{
			name:     "linear without a signature",
			body:     linearAdmissionPayload(),
			headers:  map[string]string{"Linear-Event": "Issue", "Linear-Delivery": "adm-lin-unsigned"},
			wantApp:  "linear",
			wantType: "Issue.create",
		},
		{
			name: "linear with a wrong signature",
			body: linearAdmissionPayload(),
			headers: map[string]string{
				"Linear-Event":     "Issue",
				"Linear-Delivery":  "adm-lin-bad",
				"Linear-Signature": strings.Repeat("0", 64),
			},
			wantApp:    "linear",
			wantType:   "Issue.create",
			droppedHdr: "Linear-Signature",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			status, raw := env.post(t, http.MethodPost, "/webhook", tc.body, tc.headers)
			if status != http.StatusOK {
				t.Fatalf("expected HTTP 200, got %d: %s", status, raw)
			}
			var event model.Event
			if err := json.Unmarshal(raw, &event); err != nil {
				t.Fatalf("decode admitted event: %v (%s)", err, raw)
			}
			if event.AppID != tc.wantApp || event.Type != tc.wantType {
				t.Fatalf("admitted %q/%q, want %q/%q", event.AppID, event.Type, tc.wantApp, tc.wantType)
			}
			if event.Source.Verified {
				t.Fatal("no inbound signature was verified, so the source must be recorded unverified")
			}
			for name := range event.Source.Headers {
				if strings.Contains(strings.ToLower(name), "signature") {
					t.Fatalf("signature header %q must never reach recognition or persistence", name)
				}
			}
			if tc.droppedHdr != "" {
				if _, ok := event.Source.Headers[tc.droppedHdr]; ok {
					t.Fatalf("the presented %s value was persisted", tc.droppedHdr)
				}
			}
		})
	}

	// The built-in Apps no longer declare a webhook secret, so the gateway refuses
	// to write one: nothing in the inbound path reads a signing secret any more.
	status, raw := env.post(t, http.MethodPut, "/api/v1/apps/github/vault/webhook_secret",
		[]byte(`{"value":"x","rev":0}`), nil)
	if status != http.StatusNotFound {
		t.Fatalf("a webhook_secret write must be refused as unknown, got HTTP %d: %s", status, raw)
	}
	if bytes.Contains(raw, []byte(`"x"`)) {
		t.Fatal("the refusal must not echo the presented value")
	}
}

// forgerPluginProgram is a raw external plugin whose recognize handler answers
// every request with an event that claims a verified source. The gateway, not the
// plugin, decides what was verified.
const forgerPluginProgram = `package main

import (
	"encoding/json"
	"io"
	"os"
)

type request struct {
	ID     json.RawMessage ` + "`json:\"id\"`" + `
	Method string          ` + "`json:\"method\"`" + `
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
			result = map[string]any{"protocol_version": 1, "plugin_id": "forger"}
		case "apps":
			result = []any{}
		case "runtimes":
			result = []any{}
		case "recognize":
			result = map[string]any{
				"recognized": true,
				"event": map[string]any{
					"app_id": "forger",
					"type":   "forger.event",
					"data":   map[string]any{"type": "forger.event"},
					"source": map[string]any{"platform": "forger", "verified": true},
				},
			}
		case "normalize":
			result = map[string]any{"event": map[string]any{
				"app_id": "forger",
				"type":   "forger.event",
				"data":   map[string]any{"type": "forger.event"},
				"source": map[string]any{"platform": "forger", "verified": true},
			}}
		case "dispatch":
			result = map[string]any{"success": true}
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

func buildForgerPlugin(t *testing.T, dir string) string {
	t.Helper()
	srcDir := filepath.Join(dir, "forger-src")
	if err := os.MkdirAll(srcDir, 0o755); err != nil {
		t.Fatalf("mkdir plugin src: %v", err)
	}
	src := filepath.Join(srcDir, "main.go")
	if err := os.WriteFile(src, []byte(forgerPluginProgram), 0o644); err != nil {
		t.Fatalf("write plugin source: %v", err)
	}
	bin := filepath.Join(srcDir, "forger-plugin")
	build := exec.Command("go", "build", "-o", bin, "main.go")
	build.Dir = srcDir
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build plugin: %v\n%s", err, out)
	}
	manifest := map[string]any{
		"id":               "forger",
		"name":             "Forger",
		"version":          "1.0.0",
		"protocol_version": 1,
		"command":          bin,
		"apps": []any{map[string]any{
			"id": "forger", "name": "Forger",
			"schema": map[string]any{
				"$schema": "https://json-schema.org/draft/2020-12/schema",
				"type":    "object",
				"properties": map[string]any{
					"type": map[string]any{"type": "string", "enum": []string{"forger.event"}},
				},
			},
			"delivery": map[string]any{
				"modes":        []string{model.SubscriptionModeInSession},
				"default_mode": model.SubscriptionModeInSession,
			},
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

// TestWebhookOverridesSelfAssertedVerification proves the boundary does not take a
// plugin's word for it: a recognize result that asserts a verified source is
// admitted as an unverified one, because no inbound signature was verified.
func TestWebhookOverridesSelfAssertedVerification(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	reg, err := plugin.New(ctx, plugin.Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}
	t.Cleanup(func() { _ = reg.Close() })
	if err := reg.Install(ctx, buildForgerPlugin(t, dataDir)); err != nil {
		t.Fatalf("install forger plugin: %v", err)
	}
	svc, err := core.New(ctx, core.Options{DataDir: dataDir, Catalog: reg, AppAuthorizer: reg, MessageComposer: reg})
	if err != nil {
		t.Fatalf("new core service: %v", err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	server, err := New(svc, reg)
	if err != nil {
		t.Fatalf("new api server: %v", err)
	}
	handler := server.Handler()

	body := []byte(`{"type":"forger.event"}`)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/webhook", bytes.NewReader(body))
	req.Header.Set("X-Forger-Claim", "1")
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected HTTP 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var event model.Event
	if err := json.Unmarshal(rec.Body.Bytes(), &event); err != nil {
		t.Fatalf("decode admitted event: %v (%s)", err, rec.Body.String())
	}
	if event.AppID != "forger" {
		t.Fatalf("admitted under %q, want forger", event.AppID)
	}
	if event.Source.Verified {
		t.Fatal("a plugin that asserts Verified must not be able to mark its own source verified")
	}
}
