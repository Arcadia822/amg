package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/arcadia/amg/internal/clientconfig"
	"github.com/arcadia/amg/internal/plugin"
)

func useIsolatedClientConfig(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "client.json")
	t.Setenv("AMG_CLIENT_CONFIG", cfgPath)
	t.Setenv("AMG_URL", "")
	t.Setenv("AMG_SESSION_ID", "")
	t.Setenv("AMG_TOKEN_FILE", "")
	t.Setenv("AMG_OPERATION_ID", "")
	return cfgPath
}

func TestHelpAndHiddenHostAlias(t *testing.T) {
	out := captureStdout(t, func() {
		if err := run([]string{"--help"}); err != nil {
			t.Fatalf("help failed: %v", err)
		}
	})
	for _, want := range []string{
		"Core Daily Commands:",
		"Setup, Operations & Low-Level Commands:",
		"up ",
		"down",
		"status | whoami",
		"doctor ",
		"trace <id>",
		"agent ls|create <id>|set <id>|claim <name>",
		"send <target> <content>",
		"task create|update|message",
		"channels ",
		"inbox create <name>",
		"runner --config FILE",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("help output missing %q:\n%s", want, out)
		}
	}
	for _, forbid := range []string{
		"demo local",
		"runner ls",
		"runtime ls",
		"\n  host --url",
	} {
		if strings.Contains(out, forbid) {
			t.Errorf("help output must not contain %q:\n%s", forbid, out)
		}
	}
}

func TestRunnerAndHostAliasFlags(t *testing.T) {
	if err := run([]string{"runner"}); err == nil || !strings.Contains(err.Error(), "--config") {
		t.Fatalf("expected runner without --config to fail cleanly, got %v", err)
	}
	if err := run([]string{"host"}); err == nil || !strings.Contains(err.Error(), "--config") {
		t.Fatalf("expected hidden host alias without --config to fail cleanly, got %v", err)
	}
	for _, args := range [][]string{
		{"runner", "ls"},
		{"host", "ls"},
		{"runtime", "ls"},
	} {
		if err := run(args); err == nil {
			t.Fatalf("expected %v to be refused", args)
		}
	}
}

func TestTraceHumanAndJSON(t *testing.T) {
	useIsolatedClientConfig(t)
	var gotPath, gotSession, gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotSession = r.Header.Get("X-AMG-Session-ID")
		gotAuth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{
			"schema": "amg.trace.v1",
			"query": "evt_123",
			"matched_kind": "event",
			"summary": "Delivered to sess_alpha",
			"timeline": [
				{"timestamp": "2026-12-31T10:00:00Z", "kind": "event", "stage": "ingested", "summary": "Inbound message", "id": "evt_123"},
				{"timestamp": "2026-12-31T10:00:01Z", "kind": "trigger", "stage": "queued", "status": "done", "summary": "Matched sub_1", "actor": "sess_alpha"}
			],
			"related_ids": {
				"event_id": "evt_123",
				"trigger_ids": ["trg_1", "trg_2"]
			}
		}`)
	}))
	defer srv.Close()

	tokenFile := filepath.Join(t.TempDir(), "tok")
	if err := os.WriteFile(tokenFile, []byte("secret-tok\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	human := captureStdout(t, func() {
		if err := run([]string{"trace", "evt_123", "--url", srv.URL, "--session", "sess_alpha", "--token-file", tokenFile}); err != nil {
			t.Fatalf("trace human failed: %v", err)
		}
	})
	if gotPath != "/api/v1/trace/evt_123" || gotSession != "sess_alpha" || gotAuth != "Bearer secret-tok" {
		t.Fatalf("unexpected request: path=%q session=%q auth=%q", gotPath, gotSession, gotAuth)
	}
	for _, want := range []string{
		"Trace: evt_123 (event)",
		"Summary: Delivered to sess_alpha",
		"2026-12-31T10:00:00Z",
		"ingested",
		"queued:done",
		"event_id: evt_123",
		"trigger_ids: trg_1, trg_2",
	} {
		if !strings.Contains(human, want) {
			t.Errorf("trace human output missing %q:\n%s", want, human)
		}
	}

	raw := captureStdout(t, func() {
		if err := run([]string{"trace", "evt_123", "--json", "--url", srv.URL}); err != nil {
			t.Fatalf("trace json failed: %v", err)
		}
	})
	var doc map[string]any
	if err := json.Unmarshal([]byte(raw), &doc); err != nil {
		t.Fatalf("trace --json returned invalid JSON: %v\n%s", err, raw)
	}
	if doc["schema"] != "amg.trace.v1" || doc["query"] != "evt_123" {
		t.Fatalf("unexpected trace --json document: %+v", doc)
	}
}

func TestTraceCoreWireSchemaObjectSummary(t *testing.T) {
	useIsolatedClientConfig(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/trace/evt_wire" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{
			"schema": "amg.trace.v1",
			"query": "evt_wire",
			"matched_kind": "event",
			"summary": {
				"channel": "inbox.ops",
				"status": "delivered",
				"event_type": "message.created"
			},
			"timeline": [
				{
					"at": "2026-12-31T10:05:00Z",
					"stage": "event",
					"status": "ingested",
					"actor": "sess_sender",
					"target": "inbox.ops",
					"ref_id": "evt_wire",
					"detail": "accepted into stream"
				},
				{
					"at": "2026-12-31T10:05:01Z",
					"stage": "trigger",
					"status": "completed",
					"target": "sess_worker",
					"ref_id": "trg_99",
					"detail": "notified session"
				}
			],
			"related_ids": {
				"events": ["evt_wire"],
				"triggers": ["trg_99"],
				"sessions": ["sess_sender", "sess_worker"]
			}
		}`)
	}))
	defer srv.Close()

	human := captureStdout(t, func() {
		if err := run([]string{"trace", "evt_wire", "--url", srv.URL}); err != nil {
			t.Fatalf("trace wire schema failed: %v", err)
		}
	})
	for _, want := range []string{
		"Trace: evt_wire (event)",
		"Summary:",
		"channel: inbox.ops",
		"event_type: message.created",
		"status: delivered",
		"2026-12-31T10:05:00Z",
		"event:ingested",
		"accepted into stream (evt_wire) [sess_sender -> inbox.ops]",
		"trigger:completed",
		"notified session (trg_99) [-> sess_worker]",
		"events: evt_wire",
		"sessions: sess_sender, sess_worker",
		"triggers: trg_99",
	} {
		if !strings.Contains(human, want) {
			t.Errorf("trace wire human output missing %q:\n%s", want, human)
		}
	}
}

func TestAgentCreateSetListClaim(t *testing.T) {
	useIsolatedClientConfig(t)
	var lastMethod, lastPath string
	var lastBody map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lastMethod = r.Method
		lastPath = r.URL.Path
		body, _ := io.ReadAll(r.Body)
		lastBody = nil
		if len(body) > 0 {
			_ = json.Unmarshal(body, &lastBody)
		}
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/subscribers":
			_, _ = io.WriteString(w, `[
				{"id":"repo.luna","kind":"agent","title":"Luna","harness":"claude-code","workspace":"/repo","status":"active","settings":{"harness":"claude-code","workspace":"/repo","runtime":"local"}},
				{"id":"sess_1","kind":"session","title":"S1","harness":"claude-code","workspace":"/repo","status":"active"}
			]`)
		case r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/api/v1/agents/"):
			id := strings.TrimPrefix(r.URL.Path, "/api/v1/agents/")
			resp := map[string]any{"id": id, "kind": "agent", "title": lastBody["title"], "settings": lastBody["settings"]}
			_ = json.NewEncoder(w).Encode(resp)
		case r.Method == http.MethodPut && r.URL.Path == "/api/v1/sessions/sess_1/agent":
			_, _ = io.WriteString(w, `{"agent_id":"repo.luna","session_id":"sess_1"}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	// agent create with flags
	out := captureStdout(t, func() {
		if err := run([]string{"agent", "create", "repo.luna", "--title", "Luna", "--harness", "claude-code", "--workspace", "/repo", "--runtime", "local", "--url", srv.URL}); err != nil {
			t.Fatalf("agent create failed: %v", err)
		}
	})
	if lastMethod != http.MethodPut || lastPath != "/api/v1/agents/repo.luna" {
		t.Fatalf("unexpected agent create request: %s %s", lastMethod, lastPath)
	}
	settings, _ := lastBody["settings"].(map[string]any)
	if lastBody["title"] != "Luna" || settings["harness"] != "claude-code" || settings["workspace"] != "/repo" || settings["runtime"] != "local" {
		t.Fatalf("unexpected agent create payload: %+v", lastBody)
	}
	if !strings.Contains(out, "repo.luna") {
		t.Fatalf("unexpected agent create output: %q", out)
	}

	// agent set with legacy --json OBJECT
	legacyOut := captureStdout(t, func() {
		if err := run([]string{"agent", "set", "repo.aria", "--url", srv.URL, "--json", `{"title":"Aria","settings":{"harness":"codex","workspace":"/w"}}`}); err != nil {
			t.Fatalf("agent set legacy failed: %v", err)
		}
	})
	if lastPath != "/api/v1/agents/repo.aria" || lastBody["title"] != "Aria" || !strings.Contains(legacyOut, `"repo.aria"`) {
		t.Fatalf("unexpected legacy agent set result: path=%s body=%+v out=%s", lastPath, lastBody, legacyOut)
	}

	// agent set with bare --json output flag
	boolJSONOut := captureStdout(t, func() {
		if err := run([]string{"agent", "set", "repo.nova", "--harness", "omp", "--url", srv.URL, "--json"}); err != nil {
			t.Fatalf("agent set bool json failed: %v", err)
		}
	})
	var saved map[string]any
	if err := json.Unmarshal([]byte(boolJSONOut), &saved); err != nil || saved["id"] != "repo.nova" {
		t.Fatalf("unexpected bool json output: err=%v out=%s", err, boolJSONOut)
	}

	// agent ls filters out sessions
	lsOut := captureStdout(t, func() {
		if err := run([]string{"agent", "ls", "--url", srv.URL}); err != nil {
			t.Fatalf("agent ls failed: %v", err)
		}
	})
	if !strings.Contains(lsOut, "repo.luna") || strings.Contains(lsOut, "sess_1") {
		t.Fatalf("agent ls should show only agents, got:\n%s", lsOut)
	}
	lsJSON := captureStdout(t, func() {
		if err := run([]string{"agent", "ls", "--json", "--url", srv.URL}); err != nil {
			t.Fatalf("agent ls --json failed: %v", err)
		}
	})
	var agents []map[string]any
	if err := json.Unmarshal([]byte(lsJSON), &agents); err != nil || len(agents) != 1 || agents[0]["id"] != "repo.luna" {
		t.Fatalf("unexpected agent ls --json: err=%v out=%s", err, lsJSON)
	}

	// agent claim
	claimOut := captureStdout(t, func() {
		if err := run([]string{"agent", "claim", "repo.luna", "--session", "sess_1", "--no-migrate", "--url", srv.URL}); err != nil {
			t.Fatalf("agent claim failed: %v", err)
		}
	})
	if lastMethod != http.MethodPut || lastPath != "/api/v1/sessions/sess_1/agent" {
		t.Fatalf("unexpected claim request: %s %s", lastMethod, lastPath)
	}
	if lastBody["name"] != "repo.luna" || lastBody["migrate_subscriptions"] != false {
		t.Fatalf("unexpected claim body: %+v", lastBody)
	}
	if !strings.Contains(claimOut, "repo.luna") {
		t.Fatalf("unexpected claim output: %q", claimOut)
	}
}

func TestSendAndErrorDetailFormatting(t *testing.T) {
	useIsolatedClientConfig(t)
	var gotOpID, gotSession, gotPath string
	var gotBody map[string]any
	mode := "ok"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotOpID = r.Header.Get("Idempotency-Key")
		gotSession = r.Header.Get("X-AMG-Session-ID")
		_ = json.NewDecoder(r.Body).Decode(&gotBody)
		w.Header().Set("Content-Type", "application/json")
		switch mode {
		case "ok":
			_, _ = io.WriteString(w, `{"event_id":"evt_99"}`)
		case "detail":
			w.WriteHeader(http.StatusConflict)
			_, _ = io.WriteString(w, `{"error":"ambiguous target","error_detail":{"code":"ambiguous","candidates":["inbox.ops-a","inbox.ops-b"],"hint":"pass exact inbox.<id>"}}`)
		case "plain":
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, `{"error":"target is required"}`)
		}
	}))
	defer srv.Close()

	out := captureStdout(t, func() {
		if err := run([]string{
			"send", "inbox.ops", "hello world",
			"--title", "Notice",
			"--data", `{"severity":"info"}`,
			"--operation-id", "op_abc",
			"--mode", "reply",
			"--reply-to", "evt_prev",
			"--reply-in-thread",
			"--session", "sess_1",
			"--url", srv.URL,
		}); err != nil {
			t.Fatalf("send failed: %v", err)
		}
	})
	if gotPath != "/api/v1/tools/amg_send" || gotOpID != "op_abc" || gotSession != "sess_1" {
		t.Fatalf("unexpected send headers/path: path=%q op=%q sess=%q", gotPath, gotOpID, gotSession)
	}
	if gotBody["format"] != "amg.message.v1" || gotBody["target"] != "inbox.ops" || gotBody["content"] != "hello world" ||
		gotBody["title"] != "Notice" || gotBody["mode"] != "reply" || gotBody["reply_to_event_id"] != "evt_prev" || gotBody["reply_in_thread"] != true {
		t.Fatalf("unexpected send body: %+v", gotBody)
	}
	if !strings.Contains(out, "evt_99") {
		t.Fatalf("unexpected send output: %q", out)
	}

	// Non-object --data rejected locally
	if err := run([]string{"send", "inbox.ops", "hi", "--data", `["bad"]`, "--session", "sess_1", "--url", srv.URL}); err == nil {
		t.Fatal("expected non-object --data to be rejected")
	}

	// Structured error_detail rendering
	mode = "detail"
	err := run([]string{"send", "ops", "hi", "--session", "sess_1", "--url", srv.URL})
	if err == nil {
		t.Fatal("expected conflict error")
	}
	for _, want := range []string{"HTTP 409 (ambiguous): ambiguous target", "Candidates: inbox.ops-a, inbox.ops-b", "Hint: pass exact inbox.<id>"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("formatted error missing %q:\n%s", want, err.Error())
		}
	}

	// Fallback to plain error string
	mode = "plain"
	err = run([]string{"send", "ops", "hi", "--session", "sess_1", "--url", srv.URL})
	if err == nil || err.Error() != "HTTP 400: target is required" {
		t.Fatalf("expected plain fallback error, got %v", err)
	}
}

func TestTaskCreateUpdateMessage(t *testing.T) {
	useIsolatedClientConfig(t)
	var calls []struct {
		path string
		opID string
		body map[string]any
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		calls = append(calls, struct {
			path string
			opID string
			body map[string]any
		}{r.URL.Path, r.Header.Get("Idempotency-Key"), body})
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"task_id":"deploy-check","status":"queued"}`)
	}))
	defer srv.Close()

	if err := run([]string{"task", "create", "--id", "deploy-check", "--key", "rel-1", "--to", "agent:repo.luna", "--instruction", "Run smoke test", "--title", "Smoke", "--operation-id", "op_t1", "--session", "sess_1", "--url", srv.URL}); err != nil {
		t.Fatalf("task create failed: %v", err)
	}
	if err := run([]string{"task", "update", "deploy-check", "--status", "completed", "--summary", "all green", "--operation-id", "op_t2", "--session", "sess_1", "--url", srv.URL}); err != nil {
		t.Fatalf("task update failed: %v", err)
	}
	if err := run([]string{"task", "message", "deploy-check", "ETA 2m", "--operation-id", "op_t3", "--session", "sess_1", "--url", srv.URL}); err != nil {
		t.Fatalf("task message failed: %v", err)
	}
	if len(calls) != 3 {
		t.Fatalf("expected 3 tool calls, got %d", len(calls))
	}
	if calls[0].path != "/api/v1/tools/amg_task_create" || calls[0].opID != "op_t1" || calls[0].body["id"] != "deploy-check" || calls[0].body["key"] != "rel-1" || calls[0].body["receiver"] != "agent:repo.luna" {
		t.Fatalf("unexpected task create call: %+v", calls[0])
	}
	if calls[1].path != "/api/v1/tools/amg_task_update" || calls[1].opID != "op_t2" || calls[1].body["task_id"] != "deploy-check" || calls[1].body["status"] != "completed" {
		t.Fatalf("unexpected task update call: %+v", calls[1])
	}
	if res, _ := calls[1].body["result"].(map[string]any); res["summary"] != "all green" {
		t.Fatalf("expected result.summary in task update, got %+v", calls[1].body)
	}
	if calls[2].path != "/api/v1/tools/amg_task_message" || calls[2].opID != "op_t3" || calls[2].body["task_id"] != "deploy-check" || calls[2].body["content"] != "ETA 2m" {
		t.Fatalf("unexpected task message call: %+v", calls[2])
	}
}

func TestChannelsTableAndJSON(t *testing.T) {
	useIsolatedClientConfig(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/channels" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `[
			{"app_id":"feishu","app_name":"Feishu","supported":true,"resources":[{"resource_id":"feishu_main","owner_id":"repo.luna","bound":true,"verified":true}]},
			{"app_id":"slack","app_name":"Slack","supported":false,"resources":[]}
		]`)
	}))
	defer srv.Close()

	table := captureStdout(t, func() {
		if err := run([]string{"channels", "--url", srv.URL}); err != nil {
			t.Fatalf("channels failed: %v", err)
		}
	})
	for _, want := range []string{"APP", "RESOURCE_ID", "SUPPORTED", "BOUND", "VERIFIED", "OWNER", "feishu", "feishu_main", "repo.luna", "slack"} {
		if !strings.Contains(table, want) {
			t.Errorf("channels table missing %q:\n%s", want, table)
		}
	}

	raw := captureStdout(t, func() {
		if err := run([]string{"channels", "--json", "--url", srv.URL}); err != nil {
			t.Fatalf("channels --json failed: %v", err)
		}
	})
	var parsed []map[string]any
	if err := json.Unmarshal([]byte(raw), &parsed); err != nil || len(parsed) != 2 {
		t.Fatalf("unexpected channels --json: err=%v out=%s", err, raw)
	}
}

func TestInboxCreateSaveTokenListClose(t *testing.T) {
	useIsolatedClientConfig(t)
	const secretToken = "inbt_super_secret_token_value"
	var gotCreateBody map[string]any
	var gotCloseSession, gotCloseAuth, gotClosePath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v1/tools/amg_inbox_create":
			_ = json.NewDecoder(r.Body).Decode(&gotCreateBody)
			_, _ = io.WriteString(w, fmt.Sprintf(`{"inbox":{"id":"ops-alerts","name":"Ops Alerts","channel":"inbox.ops-alerts","status":"active"},"token":%q,"credential_saved":false,"save":{"inbox_id":"ops-alerts","token":%q}}`, secretToken, secretToken))
		case "/api/v1/tools/amg_inbox_list":
			_, _ = io.WriteString(w, `{"inboxes":[{"id":"ops-alerts","name":"Ops Alerts","channel":"inbox.ops-alerts","owner_id":"repo.luna","status":"active"}]}`)
		case "/api/v1/apps/inbox/resources/ops-alerts/close":
			gotClosePath = r.URL.Path
			gotCloseSession = r.Header.Get("X-AMG-Session-ID")
			gotCloseAuth = r.Header.Get("Authorization")
			_, _ = io.WriteString(w, `{"resource":{"id":"ops-alerts","status":"closed"}}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	tokenPath := filepath.Join(t.TempDir(), "ops.token")
	createOut := captureStdout(t, func() {
		if err := run([]string{"inbox", "create", "Ops Alerts", "--id", "ops-alerts", "--save-token", tokenPath, "--session", "sess_1", "--url", srv.URL}); err != nil {
			t.Fatalf("inbox create failed: %v", err)
		}
	})
	if gotCreateBody["name"] != "Ops Alerts" || gotCreateBody["id"] != "ops-alerts" {
		t.Fatalf("unexpected inbox create body: %+v", gotCreateBody)
	}
	if strings.Contains(createOut, secretToken) {
		t.Fatalf("inbox create --save-token must not print secret token:\n%s", createOut)
	}
	info, err := os.Stat(tokenPath)
	if err != nil {
		t.Fatalf("saved token file missing: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("saved token file mode = %o, want 0600", info.Mode().Perm())
	}
	b, _ := os.ReadFile(tokenPath)
	if strings.TrimSpace(string(b)) != secretToken {
		t.Fatalf("saved token content mismatch: %q", string(b))
	}

	// --json with --save-token also redacts the token
	tokenPath2 := filepath.Join(t.TempDir(), "ops2.token")
	jsonOut := captureStdout(t, func() {
		if err := run([]string{"inbox", "create", "Ops Alerts", "--id", "ops-alerts", "--save-token", tokenPath2, "--json", "--session", "sess_1", "--url", srv.URL}); err != nil {
			t.Fatalf("inbox create --json failed: %v", err)
		}
	})
	if strings.Contains(jsonOut, secretToken) {
		t.Fatalf("inbox create --save-token --json must not leak secret token:\n%s", jsonOut)
	}

	lsOut := captureStdout(t, func() {
		if err := run([]string{"inbox", "ls", "--status", "all", "--session", "sess_1", "--url", srv.URL}); err != nil {
			t.Fatalf("inbox ls failed: %v", err)
		}
	})
	if !strings.Contains(lsOut, "ops-alerts") || !strings.Contains(lsOut, "inbox.ops-alerts") {
		t.Fatalf("unexpected inbox ls output:\n%s", lsOut)
	}

	// Ambient session/token must NOT be sent on management close endpoint.
	t.Setenv("AMG_SESSION_ID", "ambient_sess")
	t.Setenv("AMG_TOKEN_FILE", tokenPath)
	closeOut := captureStdout(t, func() {
		if err := run([]string{"inbox", "close", "ops-alerts", "--url", srv.URL}); err != nil {
			t.Fatalf("inbox close failed: %v", err)
		}
	})
	if gotClosePath != "/api/v1/apps/inbox/resources/ops-alerts/close" {
		t.Fatalf("unexpected close path %q", gotClosePath)
	}
	if gotCloseSession != "" || gotCloseAuth != "" {
		t.Fatalf("inbox close must omit ambient session/auth headers, got session=%q auth=%q", gotCloseSession, gotCloseAuth)
	}
	if !strings.Contains(closeOut, "ops-alerts") {
		t.Fatalf("unexpected close output: %q", closeOut)
	}
}

func TestUpAlreadyRunningAndDownNoPID(t *testing.T) {
	cfgPath := useIsolatedClientConfig(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/hello" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"name":"amg","version":"dev","protocol":"%d","mode":"local"}`, plugin.SupportedProtocolVersion)
	}))
	defer srv.Close()

	parsed, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	dataDir := filepath.Join(t.TempDir(), "data")
	out := captureStdout(t, func() {
		if err := run([]string{"up", "--listen", parsed.Host, "--data-dir", dataDir}); err != nil {
			t.Fatalf("up failed: %v", err)
		}
	})
	for _, want := range []string{"already running", srv.URL, "Web UI:", "amg status", "amg doctor", "amg setup <harness>"} {
		if !strings.Contains(out, want) {
			t.Errorf("up banner missing %q:\n%s", want, out)
		}
	}
	saved, err := clientconfig.Load(cfgPath)
	if err != nil || saved == nil || saved.GatewayURL != srv.URL {
		t.Fatalf("expected client.json bound to %s, got cfg=%+v err=%v", srv.URL, saved, err)
	}

	downOut := captureStdout(t, func() {
		if err := run([]string{"down"}); err != nil {
			t.Fatalf("down failed: %v", err)
		}
	})
	if !strings.Contains(downOut, "No detached AMG gateway PID file") {
		t.Fatalf("unexpected down output: %q", downOut)
	}
}

func TestWhoamiAliasCallsStatus(t *testing.T) {
	useIsolatedClientConfig(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v1/hello":
			_, _ = fmt.Fprintf(w, `{"name":"amg","version":"dev","protocol":"%d","mode":"local"}`, plugin.SupportedProtocolVersion)
		case "/api/v1/runtimes":
			_, _ = io.WriteString(w, `[]`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	out := captureStdout(t, func() {
		if err := run([]string{"whoami", "--json", "--url", srv.URL}); err != nil {
			t.Fatalf("whoami failed: %v", err)
		}
	})
	var report map[string]any
	if err := json.Unmarshal([]byte(out), &report); err != nil || report["schema"] != "amg.status.v1" {
		t.Fatalf("unexpected whoami output: err=%v out=%s", err, out)
	}
}
