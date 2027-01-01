package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/arcadia/amg/internal/api"
	"github.com/arcadia/amg/internal/harness"
	"github.com/arcadia/amg/internal/harness/setup"
	"github.com/arcadia/amg/pkg/model"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestConnectGeneratesStandaloneConfigAndStructuredReport(t *testing.T) {
	const sessionID = "sess_claude_123"
	workDir := t.TempDir()
	outDir := t.TempDir()
	outFile := filepath.Join(outDir, "amg-mcp.json")

	var sessionRegistered bool
	var probeCalled bool

	server := httptest.NewServer(withGatewayHello(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == "GET" && r.URL.Path == "/api/v1/subscribers":
			_ = json.NewEncoder(w).Encode([]model.Subscriber{})
		case r.Method == "POST" && r.URL.Path == "/api/v1/sessions":
			var sub model.Subscriber
			if err := json.NewDecoder(r.Body).Decode(&sub); err != nil {
				http.Error(w, err.Error(), 400)
				return
			}
			if sub.ID != sessionID {
				t.Errorf("expected session ID %q, got %q", sessionID, sub.ID)
			}
			if sub.Harness != "claude-code" {
				t.Errorf("expected harness claude-code, got %q", sub.Harness)
			}
			sessionRegistered = true
			_ = json.NewEncoder(w).Encode(sub)
		case r.Method == "GET" && r.URL.Path == "/api/v1/tool-schemas":
			defs := []map[string]any{
				{"name": "amg_apps", "description": "View apps", "inputSchema": map[string]any{"type": "object"}},
				{"name": "amg_open", "description": "Open event", "inputSchema": map[string]any{"type": "object"}},
			}
			_ = json.NewEncoder(w).Encode(defs)
		case r.Method == "POST" && r.URL.Path == "/api/v1/tools/amg_apps":
			if r.Header.Get("X-AMG-Session-ID") != sessionID {
				t.Errorf("probe missing X-AMG-Session-ID header")
			}
			probeCalled = true
			_, _ = io.WriteString(w, `{"ok":true}`)
		default:
			http.NotFound(w, r)
		}
	})))
	defer server.Close()

	out := captureStdout(t, func() {
		err := run([]string{
			"connect",
			"--harness", "claude-code",
			"--session", sessionID,
			"--workspace", workDir,
			"--url", server.URL,
			"--output", outFile,
		})
		if err != nil {
			t.Fatalf("connect failed: %v", err)
		}
	})

	if !sessionRegistered {
		t.Errorf("expected session to be registered on gateway")
	}
	if !probeCalled {
		t.Errorf("expected read-only amg_apps probe to be called")
	}

	// Verify generated config file
	cfgBytes, err := os.ReadFile(outFile)
	if err != nil {
		t.Fatalf("failed to read generated config: %v", err)
	}
	var cfg mcpConfigFile
	if err := json.Unmarshal(cfgBytes, &cfg); err != nil {
		t.Fatalf("invalid json in generated config: %v", err)
	}
	amgServer, ok := cfg.MCPServers["amg"]
	if !ok {
		t.Fatalf("mcpServers missing 'amg' entry")
	}
	if amgServer.Command == "" {
		t.Errorf("expected non-empty command path")
	}
	expectedArgs := []string{"mcp", "--url", server.URL, "--session", sessionID}
	if len(amgServer.Args) != len(expectedArgs) {
		t.Fatalf("expected args %v, got %v", expectedArgs, amgServer.Args)
	}
	for i := range expectedArgs {
		if amgServer.Args[i] != expectedArgs[i] {
			t.Errorf("arg[%d] want %q, got %q", i, expectedArgs[i], amgServer.Args[i])
		}
	}

	// Verify structured report output
	var report ConnectReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatalf("printed output is not valid ConnectReport JSON: %v, out: %s", err, out)
	}
	if report.SessionID != sessionID {
		t.Errorf("report session_id = %q, want %q", report.SessionID, sessionID)
	}
	if !strings.Contains(report.Binding, "registered") {
		t.Errorf("report binding = %q, expected registered", report.Binding)
	}
	if !strings.Contains(report.QueryProbe, "ok") {
		t.Errorf("report query_probe = %q, expected ok", report.QueryProbe)
	}
	if len(report.Tools) != 2 || report.Tools[0] != "amg_apps" {
		t.Errorf("unexpected tools in report: %v", report.Tools)
	}
	if len(report.Missing) == 0 {
		t.Errorf("expected missing conditions for unverified host session")
	}
	var foundResumeStep bool
	for _, step := range report.NextSteps {
		if strings.Contains(step, "--resume "+sessionID) && strings.Contains(step, outFile) {
			foundResumeStep = true
		}
		if strings.Contains(step, "--session-id") {
			t.Errorf("next_steps should not simultaneously suggest --session-id: %s", step)
		}
		if strings.Contains(step, "--allowedTools") && !strings.Contains(step, "mcp__amg__amg_apps") {
			t.Errorf("next_steps --allowedTools must use mcp__amg__amg_apps format: %s", step)
		}
	}
	if !foundResumeStep {
		t.Errorf("next_steps missing exact --resume command: %v", report.NextSteps)
	}
}

func TestConnectVerifiesExistingActiveSessionReadOnly(t *testing.T) {
	const sessionID = "sess_active_existing"
	workDir := t.TempDir()
	outFile := filepath.Join(t.TempDir(), "amg-mcp.json")

	server := httptest.NewServer(withGatewayHello(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == "GET" && r.URL.Path == "/api/v1/subscribers":
			_ = json.NewEncoder(w).Encode([]model.Subscriber{
				{
					ID:        sessionID,
					Kind:      "session",
					Status:    "active",
					Harness:   "claude-code",
					Workspace: workDir,
				},
			})
		case r.Method == "POST" && r.URL.Path == "/api/v1/sessions":
			t.Fatalf("POST /api/v1/sessions must not be called when session already exists")
		case r.Method == "GET" && r.URL.Path == "/api/v1/tool-schemas":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{"name": "amg_apps", "inputSchema": map[string]any{"type": "object"}},
			})
		case r.Method == "POST" && r.URL.Path == "/api/v1/tools/amg_apps":
			_, _ = io.WriteString(w, `{"ok":true}`)
		default:
			http.NotFound(w, r)
		}
	})))
	defer server.Close()

	out := captureStdout(t, func() {
		err := run([]string{
			"connect",
			"--harness", "claude-code",
			"--session", sessionID,
			"--workspace", workDir,
			"--url", server.URL,
			"--output", outFile,
		})
		if err != nil {
			t.Fatalf("connect failed: %v", err)
		}
	})

	var report ConnectReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatalf("invalid report JSON: %v", err)
	}
	if !strings.Contains(report.Binding, "verified (existing") {
		t.Errorf("expected read-only verified binding, got: %q", report.Binding)
	}
}

func TestConnectRefusesEndedSession(t *testing.T) {
	const sessionID = "sess_ended_123"
	workDir := t.TempDir()
	outFile := filepath.Join(t.TempDir(), "amg-mcp.json")

	server := httptest.NewServer(withGatewayHello(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == "GET" && r.URL.Path == "/api/v1/subscribers" {
			_ = json.NewEncoder(w).Encode([]model.Subscriber{
				{
					ID:        sessionID,
					Kind:      "session",
					Status:    "ended",
					Harness:   "claude-code",
					Workspace: workDir,
				},
			})
			return
		}
		http.NotFound(w, r)
	})))
	defer server.Close()

	err := run([]string{
		"connect",
		"--harness", "claude-code",
		"--session", sessionID,
		"--workspace", workDir,
		"--url", server.URL,
		"--output", outFile,
	})
	if err == nil || !strings.Contains(err.Error(), "already ended") {
		t.Fatalf("expected ended session error, got: %v", err)
	}
}

func TestConnectRefusesToOverwriteDifferentConfig(t *testing.T) {
	const sessionID = "sess_diff_cfg"
	workDir := t.TempDir()
	outFile := filepath.Join(t.TempDir(), "amg-mcp.json")

	if err := os.WriteFile(outFile, []byte(`{"mcpServers":{"amg":{"command":"other","args":[]}}}`), 0600); err != nil {
		t.Fatalf("failed to write dummy config: %v", err)
	}

	server := httptest.NewServer(withGatewayHello(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == "GET" && r.URL.Path == "/api/v1/subscribers":
			_ = json.NewEncoder(w).Encode([]model.Subscriber{})
		case r.Method == "POST" && r.URL.Path == "/api/v1/sessions":
			_ = json.NewEncoder(w).Encode(model.Subscriber{ID: sessionID, Kind: "session"})
		case r.Method == "GET" && r.URL.Path == "/api/v1/tool-schemas":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{"name": "amg_apps", "inputSchema": map[string]any{"type": "object"}},
			})
		case r.Method == "POST" && r.URL.Path == "/api/v1/tools/amg_apps":
			_, _ = io.WriteString(w, `{"ok":true}`)
		}
	})))
	defer server.Close()

	err := run([]string{
		"connect",
		"--harness", "claude-code",
		"--session", sessionID,
		"--workspace", workDir,
		"--url", server.URL,
		"--output", outFile,
	})
	if err == nil || !strings.Contains(err.Error(), "refusing to overwrite") {
		t.Fatalf("expected refusing to overwrite error, got: %v", err)
	}

	// Verify original file was NOT overwritten
	content, _ := os.ReadFile(outFile)
	if !strings.Contains(string(content), "other") {
		t.Fatalf("original file was unexpectedly modified")
	}
}

func TestConnectPreservesIdenticalConfig(t *testing.T) {
	const sessionID = "sess_idem_cfg"
	workDir := t.TempDir()
	outFile := filepath.Join(t.TempDir(), "amg-mcp.json")

	server := httptest.NewServer(withGatewayHello(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == "GET" && r.URL.Path == "/api/v1/subscribers":
			_ = json.NewEncoder(w).Encode([]model.Subscriber{
				{ID: sessionID, Kind: "session", Status: "active", Harness: "claude-code", Workspace: workDir},
			})
		case r.Method == "GET" && r.URL.Path == "/api/v1/tool-schemas":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{"name": "amg_apps", "inputSchema": map[string]any{"type": "object"}},
			})
		case r.Method == "POST" && r.URL.Path == "/api/v1/tools/amg_apps":
			_, _ = io.WriteString(w, `{"ok":true}`)
		}
	})))
	defer server.Close()

	// First connect
	if err := run([]string{
		"connect",
		"--harness", "claude-code",
		"--session", sessionID,
		"--workspace", workDir,
		"--url", server.URL,
		"--output", outFile,
	}); err != nil {
		t.Fatalf("first connect failed: %v", err)
	}

	// Second connect with same params should succeed without error
	if err := run([]string{
		"connect",
		"--harness", "claude-code",
		"--session", sessionID,
		"--workspace", workDir,
		"--url", server.URL,
		"--output", outFile,
	}); err != nil {
		t.Fatalf("second connect with identical config must succeed: %v", err)
	}
}

func TestConnectFailsWhenAmgAppsProbeFails(t *testing.T) {
	const sessionID = "sess_probe_fail"
	workDir := t.TempDir()
	outFile := filepath.Join(t.TempDir(), "amg-mcp.json")

	server := httptest.NewServer(withGatewayHello(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == "GET" && r.URL.Path == "/api/v1/subscribers":
			_ = json.NewEncoder(w).Encode([]model.Subscriber{})
		case r.Method == "POST" && r.URL.Path == "/api/v1/sessions":
			_ = json.NewEncoder(w).Encode(model.Subscriber{ID: sessionID, Kind: "session"})
		case r.Method == "GET" && r.URL.Path == "/api/v1/tool-schemas":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{"name": "amg_apps", "inputSchema": map[string]any{"type": "object"}},
			})
		case r.Method == "POST" && r.URL.Path == "/api/v1/tools/amg_apps":
			http.Error(w, "internal probe failure", http.StatusInternalServerError)
		default:
			http.NotFound(w, r)
		}
	})))
	defer server.Close()

	var report ConnectReport
	out := captureStdout(t, func() {
		err := run([]string{
			"connect",
			"--harness", "claude-code",
			"--session", sessionID,
			"--workspace", workDir,
			"--url", server.URL,
			"--output", outFile,
		})
		if err == nil {
			t.Fatalf("expected connect to fail when amg_apps probe fails")
		}
		if !strings.Contains(err.Error(), "probe failed") {
			t.Fatalf("expected probe failed in error message, got: %v", err)
		}
	})

	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatalf("failed to decode report output on failure: %v, out: %s", err, out)
	}
	if !strings.Contains(report.QueryProbe, "failed") {
		t.Errorf("report query_probe should indicate failure, got: %q", report.QueryProbe)
	}
	var foundMissingProbe bool
	for _, m := range report.Missing {
		if strings.Contains(m, "amg_apps read-only probe") {
			foundMissingProbe = true
		}
	}
	if !foundMissingProbe {
		t.Errorf("report missing items must retain probe failure, got: %v", report.Missing)
	}
	if len(report.NextSteps) == 0 {
		t.Errorf("report next_steps must not be empty on probe failure")
	}

	// Verify output config file was NOT created
	if _, err := os.Stat(outFile); !os.IsNotExist(err) {
		t.Errorf("output config file must not exist when probe fails")
	}
}

func TestConnectRejectsEmptyOrMissingAmgAppsToolSchemas(t *testing.T) {
	workDir := t.TempDir()

	// 1. Empty tool definitions
	serverEmpty := httptest.NewServer(withGatewayHello(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == "GET" && r.URL.Path == "/api/v1/subscribers":
			_ = json.NewEncoder(w).Encode([]model.Subscriber{})
		case r.Method == "POST" && r.URL.Path == "/api/v1/sessions":
			_ = json.NewEncoder(w).Encode(model.Subscriber{ID: "sess_empty", Kind: "session"})
		case r.Method == "GET" && r.URL.Path == "/api/v1/tool-schemas":
			_ = json.NewEncoder(w).Encode([]map[string]any{})
		}
	})))
	defer serverEmpty.Close()

	err := run([]string{
		"connect",
		"--harness", "claude-code",
		"--session", "sess_empty",
		"--workspace", workDir,
		"--url", serverEmpty.URL,
		"--output", filepath.Join(t.TempDir(), "out.json"),
	})
	if err == nil || !strings.Contains(err.Error(), "empty tool definitions") {
		t.Fatalf("expected empty tool definitions error, got: %v", err)
	}

	// 2. Missing amg_apps
	serverNoApps := httptest.NewServer(withGatewayHello(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == "GET" && r.URL.Path == "/api/v1/subscribers":
			_ = json.NewEncoder(w).Encode([]model.Subscriber{})
		case r.Method == "POST" && r.URL.Path == "/api/v1/sessions":
			_ = json.NewEncoder(w).Encode(model.Subscriber{ID: "sess_noapps", Kind: "session"})
		case r.Method == "GET" && r.URL.Path == "/api/v1/tool-schemas":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{"name": "amg_open", "inputSchema": map[string]any{"type": "object"}},
			})
		}
	})))
	defer serverNoApps.Close()

	err = run([]string{
		"connect",
		"--harness", "claude-code",
		"--session", "sess_noapps",
		"--workspace", workDir,
		"--url", serverNoApps.URL,
		"--output", filepath.Join(t.TempDir(), "out.json"),
	})
	if err == nil || !strings.Contains(err.Error(), "required tool amg_apps not found") {
		t.Fatalf("expected missing amg_apps error, got: %v", err)
	}
}

func TestConnectNextStepsShellQuoting(t *testing.T) {
	const sessionID = "sess space 456"
	workDir := filepath.Join(t.TempDir(), "work dir")
	_ = os.MkdirAll(workDir, 0755)
	outFile := filepath.Join(t.TempDir(), "my output", "amg mcp.json")

	server := httptest.NewServer(withGatewayHello(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == "GET" && r.URL.Path == "/api/v1/subscribers":
			_ = json.NewEncoder(w).Encode([]model.Subscriber{})
		case r.Method == "POST" && r.URL.Path == "/api/v1/sessions":
			_ = json.NewEncoder(w).Encode(model.Subscriber{ID: sessionID, Kind: "session"})
		case r.Method == "GET" && r.URL.Path == "/api/v1/tool-schemas":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{"name": "amg_apps", "inputSchema": map[string]any{"type": "object"}},
			})
		case r.Method == "POST" && r.URL.Path == "/api/v1/tools/amg_apps":
			_, _ = io.WriteString(w, `{"ok":true}`)
		}
	})))
	defer server.Close()

	out := captureStdout(t, func() {
		err := run([]string{
			"connect",
			"--harness", "claude-code",
			"--session", sessionID,
			"--workspace", workDir,
			"--url", server.URL,
			"--output", outFile,
		})
		if err != nil {
			t.Fatalf("connect failed: %v", err)
		}
	})

	var report ConnectReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatalf("failed to parse report: %v", err)
	}
	if len(report.NextSteps) == 0 {
		t.Fatalf("expected next_steps")
	}
	firstStep := report.NextSteps[0]
	// Must contain correctly single-quoted paths and session
	if !strings.Contains(firstStep, "'"+outFile+"'") {
		t.Errorf("next_steps path should be safely shell-quoted: %s", firstStep)
	}
	if !strings.Contains(firstStep, "'"+sessionID+"'") {
		t.Errorf("next_steps session should be safely shell-quoted: %s", firstStep)
	}
	if !strings.Contains(firstStep, "--allowedTools mcp__amg__amg_apps") {
		t.Errorf("next_steps must have --allowedTools mcp__amg__amg_apps: %s", firstStep)
	}
	if strings.Contains(firstStep, "--session-id") {
		t.Errorf("next_steps must not suggest --session-id: %s", firstStep)
	}
}

func TestConnectRejectsMissingFlags(t *testing.T) {
	err := run([]string{"connect", "--session", "s1", "--workspace", "/tmp", "--output", "/tmp/out.json"})
	if err == nil || !strings.Contains(err.Error(), "--harness is required") {
		t.Fatalf("expected --harness is required error, got: %v", err)
	}

	err = run([]string{"connect", "--harness", "claude-code", "--workspace", "/tmp", "--output", "/tmp/out.json"})
	if err == nil || !strings.Contains(err.Error(), "--session is required") {
		t.Fatalf("expected --session is required error, got: %v", err)
	}

	err = run([]string{"connect", "--harness", "claude-code", "--session", "s1", "--output", "/tmp/out.json"})
	if err == nil || !strings.Contains(err.Error(), "--workspace is required") {
		t.Fatalf("expected --workspace is required error, got: %v", err)
	}

	err = run([]string{"connect", "--harness", "claude-code", "--session", "s1", "--workspace", "/tmp"})
	if err == nil || !strings.Contains(err.Error(), "--output is required") {
		t.Fatalf("expected --output is required error, got: %v", err)
	}
}

func TestToolCommandPropagatesOperationID(t *testing.T) {
	var gotIdempotencyKey string
	server := httptest.NewServer(withGatewayHello(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotIdempotencyKey = r.Header.Get("Idempotency-Key")
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"ok":true}`)
	})))
	defer server.Close()

	// 1. With --operation-id: Idempotency-Key header must be set
	_ = captureStdout(t, func() {
		err := run([]string{
			"tool", "amg_apps",
			"--session", "sess_op_1",
			"--url", server.URL,
			"--operation-id", "op-retry-42",
		})
		if err != nil {
			t.Fatalf("tool failed: %v", err)
		}
	})
	if gotIdempotencyKey != "op-retry-42" {
		t.Errorf("expected Idempotency-Key 'op-retry-42', got %q", gotIdempotencyKey)
	}

	// 2. Without --operation-id: Idempotency-Key header must NOT be forged
	gotIdempotencyKey = ""
	_ = captureStdout(t, func() {
		err := run([]string{
			"tool", "amg_apps",
			"--session", "sess_op_1",
			"--url", server.URL,
		})
		if err != nil {
			t.Fatalf("tool failed: %v", err)
		}
	})
	if gotIdempotencyKey != "" {
		t.Errorf("expected no Idempotency-Key header when missing operation id, got %q", gotIdempotencyKey)
	}
}

func TestMCPBridgeClientServerBehavior(t *testing.T) {
	ctx := context.Background()
	const rawPayload = `{"big_id":9007199254740993,"nested":{"active":true,"value":null}}`

	var gotIdempotencyKey string
	gateway := httptest.NewServer(withGatewayHello(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v1/tools/amg_open":
			gotIdempotencyKey = r.Header.Get("Idempotency-Key")
			_, _ = io.WriteString(w, rawPayload)
		default:
			http.NotFound(w, r)
		}
	})))
	defer gateway.Close()

	definitions := []map[string]any{
		{
			"name":        "amg_open",
			"description": "Open event",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"event_id": map[string]any{"type": "string"},
				},
				"required": []any{"event_id"},
			},
		},
	}

	client := &http.Client{Timeout: 30 * time.Second}
	callGateway := func(method, path string, body []byte, extra ...map[string]string) ([]byte, error) {
		req, err := http.NewRequest(method, gateway.URL+path, bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		for _, m := range extra {
			for k, v := range m {
				if v != "" {
					req.Header.Set(k, v)
				}
			}
		}
		resp, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		defer resp.Body.Close()
		return io.ReadAll(resp.Body)
	}

	handler := func(ctx context.Context, req *mcp.CallToolRequest, name string, args json.RawMessage) (any, error) {
		var opID string
		if req != nil && req.Extra != nil && req.Extra.Header != nil {
			opID = strings.TrimSpace(req.Extra.Header.Get("Idempotency-Key"))
		}
		if req != nil && req.Params.Meta != nil {
			if val, exists := req.Params.Meta["amg/operation-id"]; exists {
				metaOpID, ok := val.(string)
				if !ok || strings.TrimSpace(metaOpID) == "" {
					return nil, fmt.Errorf("invalid _meta[\"amg/operation-id\"]: must be non-empty string, got %T", val)
				}
				metaOpID = strings.TrimSpace(metaOpID)
				if opID != "" && opID != metaOpID {
					return nil, fmt.Errorf("operation-id conflict: header Idempotency-Key %q != meta %q", opID, metaOpID)
				}
				opID = metaOpID
			}
		}
		var extraHeaders map[string]string
		if opID != "" {
			extraHeaders = map[string]string{
				"Idempotency-Key": opID,
			}
		}
		b, e := callGateway("POST", "/api/v1/tools/"+name, args, extraHeaders)
		if e != nil {
			return nil, e
		}
		return json.RawMessage(b), nil
	}

	server, err := api.NewMCPFromDefinitions(definitions, handler)
	if err != nil {
		t.Fatalf("failed to create MCP server: %v", err)
	}

	serverTransport, clientTransport := mcp.NewInMemoryTransports()
	serverSession, err := server.Connect(ctx, serverTransport, nil)
	if err != nil {
		t.Fatalf("failed to connect server: %v", err)
	}
	defer serverSession.Close()

	clientSession, err := mcp.NewClient(&mcp.Implementation{Name: "test-client", Version: "1.0"}, nil).Connect(ctx, clientTransport, nil)
	if err != nil {
		t.Fatalf("failed to connect client: %v", err)
	}
	defer clientSession.Close()

	// 1. Valid operation-id via Meta -> Idempotency-Key propagated and RawMessage preserved
	gotIdempotencyKey = ""
	res, err := clientSession.CallTool(ctx, &mcp.CallToolParams{
		Name:      "amg_open",
		Arguments: map[string]any{"event_id": "evt_1"},
		Meta: mcp.Meta{
			"amg/operation-id": "op_mcp_real_1",
		},
	})
	if err != nil {
		t.Fatalf("CallTool failed: %v", err)
	}
	if res.IsError {
		t.Fatalf("CallTool returned error result: %v", res.Content)
	}
	if gotIdempotencyKey != "op_mcp_real_1" {
		t.Errorf("expected Idempotency-Key 'op_mcp_real_1', got %q", gotIdempotencyKey)
	}
	if len(res.Content) == 0 {
		t.Fatalf("expected content in result")
	}
	textContent, ok := res.Content[0].(*mcp.TextContent)
	if !ok {
		t.Fatalf("expected TextContent, got %T", res.Content[0])
	}
	if textContent.Text != rawPayload {
		t.Errorf("RawMessage precision lost!\nwant: %s\ngot:  %s", rawPayload, textContent.Text)
	}

	// 2. Non-string operation-id via Meta -> Rejected
	res, err = clientSession.CallTool(ctx, &mcp.CallToolParams{
		Name:      "amg_open",
		Arguments: map[string]any{"event_id": "evt_1"},
		Meta: mcp.Meta{
			"amg/operation-id": 12345,
		},
	})
	if err != nil {
		// RPC error also acceptable
	} else if !res.IsError {
		t.Errorf("expected error for non-string operation-id, got success")
	}

	// 3. Empty string operation-id via Meta -> Rejected
	res, err = clientSession.CallTool(ctx, &mcp.CallToolParams{
		Name:      "amg_open",
		Arguments: map[string]any{"event_id": "evt_1"},
		Meta: mcp.Meta{
			"amg/operation-id": "   ",
		},
	})
	if err != nil {
		// RPC error acceptable
	} else if !res.IsError {
		t.Errorf("expected error for empty operation-id, got success")
	}

	// 4. Missing operation-id -> Idempotency-Key header must NOT be forged
	gotIdempotencyKey = ""
	res, err = clientSession.CallTool(ctx, &mcp.CallToolParams{
		Name:      "amg_open",
		Arguments: map[string]any{"event_id": "evt_1"},
	})
	if err != nil {
		t.Fatalf("CallTool without meta failed: %v", err)
	}
	if res.IsError {
		t.Fatalf("CallTool without meta returned error: %v", res.Content)
	}
	if gotIdempotencyKey != "" {
		t.Errorf("expected no Idempotency-Key header when meta omitted, got %q", gotIdempotencyKey)
	}
}

func TestMCPStartupRejectsOperationIDFlag(t *testing.T) {
	err := run([]string{"mcp", "--session", "sess_op_flag", "--operation-id", "fixed-op-1"})
	if err == nil || !strings.Contains(err.Error(), "mcp does not accept --operation-id") {
		t.Fatalf("expected mcp to reject --operation-id, got: %v", err)
	}
}

func TestMCPStartupRejectsEndedSession(t *testing.T) {
	const sessionID = "sess_ended_mcp"
	server := httptest.NewServer(withGatewayHello(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == "GET" && r.URL.Path == "/api/v1/subscribers" {
			_ = json.NewEncoder(w).Encode([]model.Subscriber{
				{ID: sessionID, Kind: "session", Status: "ended"},
			})
			return
		}
		http.NotFound(w, r)
	})))
	defer server.Close()

	err := run([]string{"mcp", "--session", sessionID, "--url", server.URL})
	if err == nil || !strings.Contains(err.Error(), "has ended and cannot be reused") {
		t.Fatalf("expected ended session rejection, got: %v", err)
	}
}

func TestMCPStartupRejectsUnregisteredSessionWithoutHarness(t *testing.T) {
	const sessionID = "sess_unregistered_mcp"
	server := httptest.NewServer(withGatewayHello(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == "GET" && r.URL.Path == "/api/v1/subscribers" {
			_ = json.NewEncoder(w).Encode([]model.Subscriber{})
			return
		}
		http.NotFound(w, r)
	})))
	defer server.Close()

	err := run([]string{"mcp", "--session", sessionID, "--url", server.URL})
	if err == nil || !strings.Contains(err.Error(), "is not registered on gateway; supply --harness") {
		t.Fatalf("expected unregistered session rejection without harness, got: %v", err)
	}
}

func TestMCPStartupRequiresSession(t *testing.T) {
	t.Setenv("AMG_SESSION_ID", "")
	err := run([]string{"mcp"})
	if err == nil || !strings.Contains(err.Error(), "mcp requires --session or AMG_SESSION_ID") {
		t.Fatalf("expected error requiring session, got: %v", err)
	}
}

// TestMCPExplicitSessionEnvBeatsInheritedSession proves the host-exported
// variable is the authority: an inherited AMG_SESSION_ID and an explicit
// --session never override it.
func TestMCPExplicitSessionEnvBeatsInheritedSession(t *testing.T) {
	const authoritative = "host-authoritative"
	var mu sync.Mutex
	seen := []string{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen = append(seen, r.Header.Get("X-AMG-Session-ID"))
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/v1/subscribers" {
			_ = json.NewEncoder(w).Encode([]model.Subscriber{{ID: authoritative, Kind: "session", Status: "active"}})
			return
		}
		http.Error(w, "the bridge stops here in this test", http.StatusTeapot)
	}))
	defer server.Close()

	t.Setenv("AMG_SESSION_ID", "inherited-wrong")
	t.Setenv("CLAUDE_CODE_SESSION_ID", authoritative)
	err := run([]string{
		"mcp", "--url", server.URL, "--harness", "claude-code",
		"--session", "flag-wrong", "--session-env", "CLAUDE_CODE_SESSION_ID",
	})
	if err == nil {
		t.Fatal("expected the bridge to stop after the schema probe")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(seen) == 0 {
		t.Fatal("the gateway never saw a request")
	}
	for _, id := range seen {
		if id != authoritative {
			t.Errorf("gateway saw session %q, want %q", id, authoritative)
		}
	}
}

// TestMCPExplicitSessionEnvEmptyFailsWithoutFallback proves an empty
// authoritative variable is a hard failure, never a fallback to an inherited or
// flagged session id.
func TestMCPExplicitSessionEnvEmptyFailsWithoutFallback(t *testing.T) {
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		http.Error(w, "unreachable", http.StatusTeapot)
	}))
	defer server.Close()

	t.Setenv("AMG_SESSION_ID", "inherited-wrong")
	t.Setenv("AMG_TEST_EMPTY_SESSION_ENV", "")
	t.Setenv("AMG_HOST_SESSION_UNSET", "")
	err := run([]string{"mcp", "--url", server.URL, "--harness", "claude-code", "--session-env", "AMG_HOST_SESSION_UNSET"})
	if err == nil || !strings.Contains(err.Error(), "that variable is empty") {
		t.Fatalf("expected an empty-authoritative-session failure, got: %v", err)
	}
	if requests != 0 {
		t.Errorf("the gateway was contacted %d times despite a missing authoritative session id", requests)
	}
}

func TestConnectBindingSyncHarnessesAndTip(t *testing.T) {
	dir := t.TempDir()
	clientPath := filepath.Join(dir, "client.json")
	stateDir := filepath.Join(dir, "setup")
	configRoot := filepath.Join(dir, "home")
	t.Setenv("AMG_CLIENT_CONFIG", clientPath)
	t.Setenv("AMG_SETUP_STATE_DIR", stateDir)
	t.Setenv("AMG_TOKEN_FILE", "")

	newGW := func() *httptest.Server {
		return httptest.NewServer(withGatewayHello(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/api/v1/tool-schemas" {
				writeAmgToolCatalog(w)
				return
			}
			http.NotFound(w, r)
		})))
	}
	serverA := newGW()
	defer serverA.Close()
	serverB := newGW()
	defer serverB.Close()

	integ, ok := harness.Get("claude-code")
	if !ok {
		t.Fatal("claude-code missing")
	}
	if _, err := setup.Setup(integ, setup.Options{
		Harness:    integ.ID,
		ConfigRoot: configRoot,
		StateDir:   stateDir,
		GatewayURL: serverA.URL,
		AMGBinary:  "/usr/local/bin/amg",
		NoPrompt:   true,
	}); err != nil {
		t.Fatalf("initial setup failed: %v", err)
	}
	claudeFile := filepath.Join(configRoot, ".claude.json")

	// Human connect without --sync-harnesses prints a 1-line tip and leaves .claude.json alone.
	humanOut := captureStdout(t, func() {
		if err := run([]string{"connect", serverB.URL}); err != nil {
			t.Fatalf("connect human failed: %v", err)
		}
	})
	if !strings.Contains(humanOut, "amg setup --all --upgrade") {
		t.Errorf("expected sync tip in human output:\n%s", humanOut)
	}
	if got := readText(t, claudeFile); !strings.Contains(got, serverA.URL) {
		t.Errorf("connect without --sync-harnesses modified .claude.json:\n%s", got)
	}

	// --json without --sync-harnesses stays clean with no synced_harnesses field.
	jsonOut := captureStdout(t, func() {
		if err := run([]string{"connect", serverB.URL, "--json"}); err != nil {
			t.Fatalf("connect json failed: %v", err)
		}
	})
	if strings.Contains(jsonOut, "synced_harnesses") || strings.Contains(jsonOut, "tip:") {
		t.Errorf("unexpected extra output in json mode:\n%s", jsonOut)
	}

	// --sync-harnesses updates installed harness to serverB.
	syncOut := captureStdout(t, func() {
		if err := run([]string{"connect", serverB.URL, "--sync-harnesses", "--json"}); err != nil {
			t.Fatalf("connect --sync-harnesses failed: %v", err)
		}
	})
	var report ConnectBindingReport
	if err := json.Unmarshal([]byte(syncOut), &report); err != nil {
		t.Fatalf("invalid json: %v\n%s", err, syncOut)
	}
	if len(report.SyncedHarnesses) != 1 || report.SyncedHarnesses[0] != "claude-code" {
		t.Fatalf("synced_harnesses = %v, want [claude-code]", report.SyncedHarnesses)
	}
	if got := readText(t, claudeFile); !strings.Contains(got, serverB.URL) {
		t.Errorf(".claude.json was not updated to serverB:\n%s", got)
	}
}

func TestConnectBindingPersistsAuthModeAndDoesNotOverrideExplicitTokenFile(t *testing.T) {
	dir := t.TempDir()
	bindingPath := filepath.Join(dir, "client.json")
	badToken := filepath.Join(dir, "bad.token")
	if err := os.WriteFile(badToken, []byte("amg_tok_bad\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AMG_CLIENT_CONFIG", bindingPath)
	t.Setenv("AMG_TOKEN_FILE", "")

	var deviceCodeHits atomic.Int32
	supported := fmt.Sprintf("%d", 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/hello":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"name":            "amg",
				"version":         "test",
				"protocol":        supported,
				"mode":            "hub",
				"auth_mode":       "device_oauth",
				"trusted_network": "AMG requires OAuth device flow bearer token authentication.",
			})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/tool-schemas":
			if r.Header.Get("Authorization") == "Bearer amg_tok_good" {
				writeAmgToolCatalog(w)
				return
			}
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, `{"error":"unauthorized"}`)
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/auth/device/code":
			deviceCodeHits.Add(1)
			http.Error(w, "should not be called when --token-file is forced", http.StatusInternalServerError)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	// Explicit --token-file with a bad token must fail with 401 and NOT start device flow.
	captureStdout(t, func() {
		err := run([]string{"connect", server.URL, "--token-file", badToken, "--json"})
		if err == nil || !strings.Contains(err.Error(), "401") {
			t.Fatalf("expected 401 error for explicit bad token, got %v", err)
		}
	})
	if deviceCodeHits.Load() != 0 {
		t.Fatalf("device flow must not trigger when --token-file is explicitly supplied")
	}

	// Valid explicit token succeeds and persists gateway.auth_mode.
	goodToken := filepath.Join(dir, "good.token")
	if err := os.WriteFile(goodToken, []byte("amg_tok_good\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	captureStdout(t, func() {
		if err := run([]string{"connect", server.URL, "--token-file", goodToken, "--json"}); err != nil {
			t.Fatalf("connect with valid token failed: %v", err)
		}
	})
	var saved struct {
		Gateway struct {
			AuthMode string `json:"auth_mode"`
		} `json:"gateway"`
		TokenFile string `json:"token_file"`
	}
	raw, err := os.ReadFile(bindingPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &saved); err != nil {
		t.Fatal(err)
	}
	if saved.Gateway.AuthMode != "device_oauth" {
		t.Fatalf("saved gateway.auth_mode = %q, want device_oauth", saved.Gateway.AuthMode)
	}
	if saved.TokenFile != goodToken {
		t.Fatalf("saved token_file = %q, want %q", saved.TokenFile, goodToken)
	}
}
