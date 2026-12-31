package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestDMListHumanAndJSON(t *testing.T) {
	var gotPath, gotStatus, gotPeer, gotSession, gotAuth string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("method = %s, want GET", r.Method)
		}
		gotPath = r.URL.Path
		gotStatus = r.URL.Query().Get("status")
		gotPeer = r.URL.Query().Get("peer")
		gotSession = r.Header.Get("X-AMG-Session-ID")
		gotAuth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"dms":[
			{
				"id":"dm-pair-1",
				"pair_key":"owner:luna|owner:sol",
				"peer_a":{"kind":"owner","id":"luna"},
				"peer_b":{"kind":"owner","id":"sol"},
				"title":"Pair review",
				"status":"active",
				"stopped":false,
				"created_at":"2026-12-31T10:00:00Z",
				"updated_at":"2026-12-31T10:15:30Z"
			},
			{
				"id":"dm_abc123",
				"pair_key":"owner:luna|session:s9",
				"peer_a":{"kind":"owner","id":"luna"},
				"peer_b":{"kind":"session","id":"s9"},
				"status":"active",
				"stopped":true,
				"created_at":"2026-12-31T09:00:00Z",
				"updated_at":"2026-12-31T09:05:00Z"
			}
		]}`)
	}))
	defer ts.Close()

	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("secret-dm-token\n"), 0600); err != nil {
		t.Fatalf("write token file: %v", err)
	}

	var runErr error
	out := captureStdout(t, func() {
		runErr = run([]string{"dm", "ls", "--status", "active", "--peer", "agent:luna", "--session", "sess-luna", "--url", ts.URL, "--token-file", tokenFile})
	})
	if runErr != nil {
		t.Fatalf("dm ls failed: %v", runErr)
	}
	if gotPath != "/api/v1/dms" || gotStatus != "active" || gotPeer != "agent:luna" {
		t.Fatalf("unexpected request: path=%q status=%q peer=%q", gotPath, gotStatus, gotPeer)
	}
	if gotSession != "sess-luna" || gotAuth != "Bearer secret-dm-token" {
		t.Fatalf("unexpected headers: session=%q auth=%q", gotSession, gotAuth)
	}
	for _, want := range []string{
		"ID", "PEERS", "STATUS", "UPDATED", "TITLE",
		"dm-pair-1", "owner:luna <-> owner:sol", "active", "2026-12-31 10:15:30", "Pair review",
		"dm_abc123", "owner:luna <-> session:s9", "active (stopped)",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("dm ls human output missing %q:\n%s", want, out)
		}
	}

	jsonOut := captureStdout(t, func() {
		runErr = runDM([]string{"ls", "--json", "--url", ts.URL})
	})
	if runErr != nil {
		t.Fatalf("dm ls --json failed: %v", runErr)
	}
	var decoded dmListResponse
	if err := json.Unmarshal([]byte(jsonOut), &decoded); err != nil {
		t.Fatalf("invalid json output: %v\n%s", err, jsonOut)
	}
	if len(decoded.DMs) != 2 || decoded.DMs[0].ID != "dm-pair-1" || !decoded.DMs[1].Stopped {
		t.Fatalf("unexpected decoded list: %+v", decoded)
	}
}

func TestDMListEmptyAndValidation(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"dms":[]}`)
	}))
	defer ts.Close()

	var runErr error
	out := captureStdout(t, func() {
		runErr = runDM([]string{"ls", "--url", ts.URL})
	})
	if runErr != nil {
		t.Fatalf("dm ls empty failed: %v", runErr)
	}
	if !strings.Contains(out, "No DMs found.") {
		t.Errorf("expected empty message, got %q", out)
	}
	if err := runDM([]string{"ls", "--status", "bogus", "--url", ts.URL}); err == nil {
		t.Fatal("expected error for invalid --status")
	}
}

func TestDMOpenHumanAndJSON(t *testing.T) {
	var gotMethod, gotPath, gotSession string
	var gotBody dmOpenPayload
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotPath = r.URL.Path
		gotSession = r.Header.Get("X-AMG-Session-ID")
		raw, _ := io.ReadAll(r.Body)
		gotBody = dmOpenPayload{}
		if err := json.Unmarshal(raw, &gotBody); err != nil {
			t.Errorf("decode request body: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{
			"id":"luna-sync",
			"pair_key":"owner:luna|owner:sol",
			"peer_a":{"kind":"owner","id":"luna"},
			"peer_b":{"kind":"owner","id":"sol"},
			"title":"Design Sync",
			"status":"active",
			"stopped":false,
			"created_at":"2026-12-31T10:00:00Z",
			"updated_at":"2026-12-31T10:00:00Z"
		}`)
	}))
	defer ts.Close()

	var runErr error
	out := captureStdout(t, func() {
		runErr = runDM([]string{"open", "agent:luna", "--id", "luna-sync", "--title", "Design Sync", "--session", "sess-sol", "--url", ts.URL})
	})
	if runErr != nil {
		t.Fatalf("dm open failed: %v", runErr)
	}
	if gotMethod != http.MethodPost || gotPath != "/api/v1/dms" || gotSession != "sess-sol" {
		t.Fatalf("unexpected request: %s %s session=%q", gotMethod, gotPath, gotSession)
	}
	if gotBody.Peer != "agent:luna" || gotBody.ID != "luna-sync" || gotBody.Title != "Design Sync" {
		t.Fatalf("unexpected body: %+v", gotBody)
	}
	for _, want := range []string{"DM active: luna-sync", "owner:luna <-> owner:sol", "Title:  Design Sync"} {
		if !strings.Contains(out, want) {
			t.Errorf("dm open human output missing %q:\n%s", want, out)
		}
	}

	jsonOut := captureStdout(t, func() {
		runErr = runDM([]string{"open", "session:s42", "--json", "--url", ts.URL})
	})
	if runErr != nil {
		t.Fatalf("dm open --json failed: %v", runErr)
	}
	if gotBody.Peer != "session:s42" || gotBody.ID != "" || gotBody.Title != "" {
		t.Fatalf("unexpected second body: %+v", gotBody)
	}
	var decoded dmRecord
	if err := json.Unmarshal([]byte(jsonOut), &decoded); err != nil {
		t.Fatalf("invalid json output: %v\n%s", err, jsonOut)
	}
	if decoded.ID != "luna-sync" {
		t.Fatalf("unexpected dm id: %q", decoded.ID)
	}
}

func TestDMSendHumanJSONAndIdempotencyKey(t *testing.T) {
	var gotMethod, gotEscapedPath, gotRawPath, gotOpID, gotSession string
	var gotBody dmSendPayload
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotEscapedPath = r.RequestURI
		gotRawPath = r.URL.Path
		gotOpID = r.Header.Get("Idempotency-Key")
		gotSession = r.Header.Get("X-AMG-Session-ID")
		raw, _ := io.ReadAll(r.Body)
		if err := json.Unmarshal(raw, &gotBody); err != nil {
			t.Errorf("decode body: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{
			"seq":7,
			"id":"dmsg_007",
			"dm_id":"luna-sync",
			"sender_kind":"owner",
			"sender_id":"sol",
			"sender_session_id":"sess-sol",
			"body":"ping luna",
			"operation_id":"op-123",
			"delivery_state":"live",
			"created_at":"2026-12-31T10:20:00Z"
		}`)
	}))
	defer ts.Close()

	var runErr error
	out := captureStdout(t, func() {
		runErr = runDM([]string{"send", "agent:luna", "ping luna", "--session", "sess-sol", "--operation-id", "op-123", "--url", ts.URL})
	})
	if runErr != nil {
		t.Fatalf("dm send failed: %v", runErr)
	}
	if gotMethod != http.MethodPost || gotRawPath != "/api/v1/dms/agent:luna/messages" || gotEscapedPath != "/api/v1/dms/agent:luna/messages" {
		t.Fatalf("unexpected request: %s raw=%q escaped=%q", gotMethod, gotRawPath, gotEscapedPath)
	}
	if gotOpID != "op-123" || gotSession != "sess-sol" || gotBody.Body != "ping luna" {
		t.Fatalf("unexpected headers/body: op=%q session=%q body=%+v", gotOpID, gotSession, gotBody)
	}
	for _, want := range []string{"Sent #7", "(dmsg_007)", "[live]", "to luna-sync"} {
		if !strings.Contains(out, want) {
			t.Errorf("dm send human output missing %q:\n%s", want, out)
		}
	}

	jsonOut := captureStdout(t, func() {
		runErr = runDM([]string{"send", "luna-sync", "ping again", "--json", "--url", ts.URL})
	})
	if runErr != nil {
		t.Fatalf("dm send --json failed: %v", runErr)
	}
	if gotOpID != "" {
		t.Fatalf("expected empty Idempotency-Key when --operation-id omitted, got %q", gotOpID)
	}
	var msg dmMessage
	if err := json.Unmarshal([]byte(jsonOut), &msg); err != nil {
		t.Fatalf("invalid json output: %v\n%s", err, jsonOut)
	}
	if msg.Seq != 7 || msg.DeliveryState != "live" {
		t.Fatalf("unexpected decoded message: %+v", msg)
	}
}

func TestDMSendStructuredErrorDetail(t *testing.T) {
	cases := []struct {
		name       string
		statusCode int
		body       string
		wantParts  []string
	}{
		{
			name:       "forbidden",
			statusCode: http.StatusForbidden,
			body:       `{"error":"caller is not a participant in this DM","error_detail":{"code":"forbidden","hint":"use one of the two DM participant sessions"}}`,
			wantParts:  []string{"HTTP 403 (forbidden)", "caller is not a participant in this DM", "Hint: use one of the two DM participant sessions"},
		},
		{
			name:       "conflict ambiguous",
			statusCode: http.StatusConflict,
			body:       `{"error":"peer matched multiple DMs","error_detail":{"code":"ambiguous","candidates":["dm-1","dm-2"],"hint":"pass an exact dm_id"}}`,
			wantParts:  []string{"HTTP 409 (ambiguous)", "Candidates: dm-1, dm-2", "Hint: pass an exact dm_id"},
		},
		{
			name:       "conflict idempotency",
			statusCode: http.StatusConflict,
			body:       `{"error":"operation_id reused with different payload","error_detail":{"code":"conflict","hint":"generate a new --operation-id"}}`,
			wantParts:  []string{"HTTP 409 (conflict)", "operation_id reused with different payload", "Hint: generate a new --operation-id"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.statusCode)
				_, _ = io.WriteString(w, tc.body)
			}))
			defer ts.Close()

			err := runDM([]string{"send", "luna-sync", "hello", "--url", ts.URL})
			if err == nil {
				t.Fatalf("expected error for HTTP %d", tc.statusCode)
			}
			msg := err.Error()
			for _, part := range tc.wantParts {
				if !strings.Contains(msg, part) {
					t.Errorf("error %q missing %q", msg, part)
				}
			}
		})
	}
}

func TestDMReadHumanAndJSON(t *testing.T) {
	var gotPath, gotAfterSeq, gotLimit string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotAfterSeq = r.URL.Query().Get("after_seq")
		gotLimit = r.URL.Query().Get("limit")
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{
			"dm_id":"luna-sync",
			"status":"active",
			"stopped":false,
			"messages":[
				{
					"seq":1,
					"id":"dmsg_1",
					"dm_id":"luna-sync",
					"sender_kind":"owner",
					"sender_id":"luna",
					"body":"hello sol",
					"delivery_state":"live",
					"created_at":"2026-12-31T10:00:01Z"
				},
				{
					"seq":2,
					"id":"dmsg_2",
					"dm_id":"luna-sync",
					"sender_kind":"session",
					"sender_id":"sess-sol",
					"body":"hi luna",
					"delivery_state":"held",
					"created_at":"2026-12-31T10:00:05Z"
				}
			]
		}`)
	}))
	defer ts.Close()

	var runErr error
	out := captureStdout(t, func() {
		runErr = runDM([]string{"read", "luna-sync", "--after-seq", "0", "--limit", "25", "--url", ts.URL})
	})
	if runErr != nil {
		t.Fatalf("dm read failed: %v", runErr)
	}
	if gotPath != "/api/v1/dms/luna-sync/messages" || gotAfterSeq != "" || gotLimit != "25" {
		t.Fatalf("unexpected request: path=%q after_seq=%q limit=%q", gotPath, gotAfterSeq, gotLimit)
	}
	wantLines := []string{
		"#1 [2026-12-31 10:00:01] owner:luna: hello sol",
		"#2 [2026-12-31 10:00:05] session:sess-sol: hi luna",
	}
	for _, want := range wantLines {
		if !strings.Contains(out, want) {
			t.Errorf("dm read human output missing %q:\n%s", want, out)
		}
	}

	jsonOut := captureStdout(t, func() {
		runErr = runDM([]string{"read", "agent:luna", "--after-seq", "1", "--limit", "10", "--json", "--url", ts.URL})
	})
	if runErr != nil {
		t.Fatalf("dm read --json failed: %v", runErr)
	}
	if gotPath != "/api/v1/dms/agent:luna/messages" || gotAfterSeq != "1" || gotLimit != "10" {
		t.Fatalf("unexpected second request: path=%q after_seq=%q limit=%q", gotPath, gotAfterSeq, gotLimit)
	}
	var decoded dmMessagesResponse
	if err := json.Unmarshal([]byte(jsonOut), &decoded); err != nil {
		t.Fatalf("invalid json output: %v\n%s", err, jsonOut)
	}
	if decoded.DMID != "luna-sync" || len(decoded.Messages) != 2 {
		t.Fatalf("unexpected decoded messages: %+v", decoded)
	}

	if err := runDM([]string{"read", "luna-sync", "--after-seq", "-1", "--url", ts.URL}); err == nil {
		t.Fatal("expected error for negative --after-seq")
	}
	if err := runDM([]string{"read", "luna-sync", "--limit", "201", "--url", ts.URL}); err == nil {
		t.Fatal("expected error for out-of-range --limit")
	}
	if err := runDM([]string{"read", "luna-sync", "--limit", "0", "--url", ts.URL}); err == nil {
		t.Fatal("expected error for zero --limit")
	}
}

func TestDMCloseHumanAndJSON(t *testing.T) {
	var gotMethod, gotPath, gotSession string
	var gotBody dmClosePayload
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotPath = r.URL.Path
		gotSession = r.Header.Get("X-AMG-Session-ID")
		raw, _ := io.ReadAll(r.Body)
		if err := json.Unmarshal(raw, &gotBody); err != nil {
			t.Errorf("decode body: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{
			"id":"luna-sync",
			"pair_key":"owner:luna|owner:sol",
			"peer_a":{"kind":"owner","id":"luna"},
			"peer_b":{"kind":"owner","id":"sol"},
			"status":"closed",
			"close_reason":"wrapped up",
			"created_at":"2026-12-31T10:00:00Z",
			"updated_at":"2026-12-31T10:30:00Z"
		}`)
	}))
	defer ts.Close()

	var runErr error
	out := captureStdout(t, func() {
		runErr = runDM([]string{"close", "agent:luna", "--reason", "wrapped up", "--session", "sess-sol", "--url", ts.URL})
	})
	if runErr != nil {
		t.Fatalf("dm close failed: %v", runErr)
	}
	if gotMethod != http.MethodPost || gotPath != "/api/v1/dms/agent:luna/close" || gotSession != "sess-sol" {
		t.Fatalf("unexpected request: %s %s session=%q", gotMethod, gotPath, gotSession)
	}
	if gotBody.Reason != "wrapped up" {
		t.Fatalf("unexpected close body: %+v", gotBody)
	}
	if !strings.Contains(out, "DM luna-sync closed.") || !strings.Contains(out, "Reason: wrapped up") {
		t.Errorf("unexpected close output:\n%s", out)
	}

	jsonOut := captureStdout(t, func() {
		runErr = runDM([]string{"close", "luna-sync", "--json", "--url", ts.URL})
	})
	if runErr != nil {
		t.Fatalf("dm close --json failed: %v", runErr)
	}
	var decoded dmRecord
	if err := json.Unmarshal([]byte(jsonOut), &decoded); err != nil {
		t.Fatalf("invalid json output: %v\n%s", err, jsonOut)
	}
	if decoded.Status != "closed" {
		t.Fatalf("unexpected status: %q", decoded.Status)
	}
}

func TestStatusActiveDMsFromDiagnosticsAndFallback(t *testing.T) {
	t.Run("from diagnostics summary", func(t *testing.T) {
		dmRouteHit := false
		routes := map[string]fixtureResponse{
			"/api/v1/hello":       {body: helloBody(t, supportedProtocol(), "local")},
			"/api/v1/subscribers": {body: `[]`},
			"/api/v1/runtimes":    {body: `[]`},
			"/api/v1/channels":    {body: `[]`},
			"/api/v1/groups":      {body: `{"groups":[]}`},
			"/api/v1/diagnostics/summary": {body: `{
				"active_dms": 3,
				"tasks":{"active":1,"preparing":0,"orphaned_24h":0,"pending_effects":0,"unknown_effects":0}
			}`},
		}
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/api/v1/dms" {
				dmRouteHit = true
				w.WriteHeader(http.StatusNotFound)
				return
			}
			resp, ok := routes[r.URL.Path]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, resp.body)
		}))
		defer ts.Close()

		var runErr error
		out := captureStdout(t, func() { runErr = runStatus([]string{"--url", ts.URL}) })
		if runErr != nil {
			t.Fatalf("runStatus failed: %v", runErr)
		}
		if dmRouteHit {
			t.Error("expected status to use diagnostics summary active_dms without falling back to /api/v1/dms")
		}
		if !strings.Contains(out, "DMs:       3 active") {
			t.Errorf("expected DMs line in human status output:\n%s", out)
		}

		jsonOut := captureStdout(t, func() { runErr = runStatus([]string{"--json", "--url", ts.URL}) })
		if runErr != nil {
			t.Fatalf("runStatus --json failed: %v", runErr)
		}
		var report StatusReport
		if err := json.Unmarshal([]byte(jsonOut), &report); err != nil {
			t.Fatalf("decode status json: %v", err)
		}
		if report.Work == nil || report.Work.ActiveDMs == nil || *report.Work.ActiveDMs != 3 {
			t.Errorf("expected work.active_dms=3, got %+v", report.Work)
		}
	})

	t.Run("fallback to /api/v1/dms when absent from summary", func(t *testing.T) {
		routes := map[string]fixtureResponse{
			"/api/v1/hello":       {body: helloBody(t, supportedProtocol(), "local")},
			"/api/v1/subscribers": {body: `[]`},
			"/api/v1/runtimes":    {body: `[]`},
			"/api/v1/channels":    {body: `[]`},
			"/api/v1/groups":      {body: `{"groups":[{"id":"g1","status":"active"}]}`},
			"/api/v1/dms":         {body: `{"dms":[{"id":"dm-1","status":"active"},{"id":"dm-2","status":"active"}]}`},
			"/api/v1/diagnostics/summary": {body: `{
				"tasks":{"active":1,"preparing":0,"orphaned_24h":0,"pending_effects":0,"unknown_effects":0}
			}`},
		}
		ts := fixtureServer(t, routes)

		var runErr error
		out := captureStdout(t, func() { runErr = runStatus([]string{"--url", ts.URL}) })
		if runErr != nil {
			t.Fatalf("runStatus failed: %v", runErr)
		}
		if !strings.Contains(out, "DMs:       2 active") {
			t.Errorf("expected fallback DMs line in human status output:\n%s", out)
		}
	})

	t.Run("graceful omission when zero or 404", func(t *testing.T) {
		routes := map[string]fixtureResponse{
			"/api/v1/hello":       {body: helloBody(t, supportedProtocol(), "local")},
			"/api/v1/subscribers": {body: `[]`},
			"/api/v1/runtimes":    {body: `[]`},
			"/api/v1/channels":    {body: `[]`},
			"/api/v1/groups":      {body: `{"groups":[]}`},
			"/api/v1/dms":         {body: `{"dms":[]}`},
		}
		ts := fixtureServer(t, routes)

		var runErr error
		out := captureStdout(t, func() { runErr = runStatus([]string{"--url", ts.URL}) })
		if runErr != nil {
			t.Fatalf("runStatus failed: %v", runErr)
		}
		if strings.Contains(out, "DMs:") {
			t.Errorf("expected DMs line omitted when 0 active:\n%s", out)
		}
		jsonOut := captureStdout(t, func() { runErr = runStatus([]string{"--json", "--url", ts.URL}) })
		if runErr != nil {
			t.Fatalf("runStatus --json failed: %v", runErr)
		}
		if strings.Contains(jsonOut, "active_dms") {
			t.Errorf("expected active_dms omitted from JSON when 0:\n%s", jsonOut)
		}
	})
}
