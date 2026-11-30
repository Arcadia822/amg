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
	"github.com/arcadia/amg/internal/plugin"
	"github.com/arcadia/amg/internal/runtime"
	"github.com/arcadia/amg/pkg/model"
)

func newTakeoverEnv(t *testing.T, ttl time.Duration) (string, *core.Service, func(method, path, body, sessionHeader string) (int, string)) {
	t.Helper()
	ctx := context.Background()
	dataDir := t.TempDir()

	registry, err := plugin.New(ctx, plugin.Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("failed to create plugin registry: %v", err)
	}
	t.Cleanup(func() { registry.Close() })
	runtimes, err := runtime.NewDirectory(runtime.Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("failed to create runtime directory: %v", err)
	}
	t.Cleanup(func() { runtimes.Close() })
	registry.SetRuntimeOwner(runtimes)

	svc, err := core.New(ctx, core.Options{
		DataDir:          dataDir,
		Catalog:          registry,
		AppAuthorizer:    registry,
		MessageComposer:  registry,
		Runtimes:         runtimes,
		AgentTakeoverTTL: ttl,
	})
	if err != nil {
		t.Fatalf("failed to create core service: %v", err)
	}
	t.Cleanup(func() { _ = svc.Close() })

	srv, err := New(svc, registry)
	if err != nil {
		t.Fatalf("failed to create api server: %v", err)
	}
	httpSrv := httptest.NewServer(srv.Handler())
	t.Cleanup(httpSrv.Close)
	baseURL := httpSrv.URL

	call := func(method, path, body, sessionHeader string) (int, string) {
		t.Helper()
		req, err := http.NewRequest(method, baseURL+path, strings.NewReader(body))
		if err != nil {
			t.Fatalf("new request %s %s: %v", method, path, err)
		}
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		if sessionHeader != "" {
			req.Header.Set("X-AMG-Session-ID", sessionHeader)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("do request %s %s: %v", method, path, err)
		}
		defer resp.Body.Close()
		var out strings.Builder
		buf := make([]byte, 4096)
		for {
			n, readErr := resp.Body.Read(buf)
			if n > 0 {
				out.Write(buf[:n])
			}
			if readErr != nil {
				break
			}
		}
		return resp.StatusCode, out.String()
	}
	return baseURL, svc, call
}

func TestSessionAgentClaimHeartbeatAndStaleTakeover(t *testing.T) {
	ttl := 120 * time.Millisecond
	baseURL, svc, call := newTakeoverEnv(t, ttl)
	ctx := context.Background()

	if _, err := svc.RegisterSession(ctx, model.Subscriber{
		ID: "sess_alpha", Title: "Alpha", Harness: "codex", Workspace: "/tmp/proj",
	}); err != nil {
		t.Fatalf("register sess_alpha: %v", err)
	}
	if _, err := svc.RegisterSession(ctx, model.Subscriber{
		ID: "sess_beta", Title: "Beta", Harness: "agy", Workspace: "/tmp/proj",
	}); err != nil {
		t.Fatalf("register sess_beta: %v", err)
	}

	// 1. Any session can claim a brand-new name (auto-creates agent row).
	status, body := call(http.MethodPut, "/api/v1/sessions/sess_alpha/agent", `{"name":"proj.luna"}`, "sess_alpha")
	if status != http.StatusOK {
		t.Fatalf("sess_alpha claim failed: HTTP %d %s", status, body)
	}
	var claimed model.SessionAgentAttachment
	if err := json.Unmarshal([]byte(body), &claimed); err != nil {
		t.Fatalf("decode claim: %v", err)
	}
	if claimed.OwnerID != "proj.luna" || claimed.Name != "proj.luna" {
		t.Fatalf("unexpected claim response: %+v", claimed)
	}

	// Create an active in-session subscription on sess_alpha so we verify cleanup on takeover.
	status, inboxBody := call(http.MethodPost, "/api/v1/tools/amg_inbox_create", `{"name":"luna-box"}`, "sess_alpha")
	if status != http.StatusOK {
		t.Fatalf("amg_inbox_create failed: HTTP %d %s", status, inboxBody)
	}
	var inboxResp struct {
		Inbox struct {
			Channel string `json:"channel"`
		} `json:"inbox"`
		Token string `json:"token"`
	}
	if err := json.Unmarshal([]byte(inboxBody), &inboxResp); err != nil {
		t.Fatalf("decode inbox: %v", err)
	}

	subReq, err := http.NewRequest(
		http.MethodPost,
		baseURL+"/api/v1/tools/amg_subscribe",
		strings.NewReader(`{"app":"inbox","mode":"in-session","channel":"`+inboxResp.Inbox.Channel+`"}`),
	)
	if err != nil {
		t.Fatalf("build subscribe request: %v", err)
	}
	subReq.Header.Set("X-AMG-Session-ID", "sess_alpha")
	subReq.Header.Set("Authorization", "Bearer "+inboxResp.Token)
	subResp, err := http.DefaultClient.Do(subReq)
	if err != nil {
		t.Fatalf("amg_subscribe failed: %v", err)
	}
	subResp.Body.Close()
	if subResp.StatusCode != http.StatusOK {
		t.Fatalf("amg_subscribe failed: HTTP %d", subResp.StatusCode)
	}

	// 2. Heartbeat keeps sess_alpha fresh and exposes last_heartbeat_at in amg_session_facts.
	status, hbBody := call(http.MethodPost, "/api/v1/sessions/sess_alpha/heartbeat", `{}`, "sess_alpha")
	if status != http.StatusOK {
		t.Fatalf("heartbeat failed: HTTP %d %s", status, hbBody)
	}
	facts := callSessionFacts(t, call, "sess_alpha")
	if facts.Session.OwnerID != "proj.luna" || facts.Session.ActiveSubscriptions != 1 {
		t.Fatalf("expected proj.luna with 1 sub, got %+v", facts.Session)
	}

	// 3. While heartbeat is fresh (<= TTL), sess_beta is rejected with 409 Conflict via both HTTP & MCP tool.
	status, conflictBody := call(http.MethodPut, "/api/v1/sessions/sess_beta/agent", `{"name":"proj.luna"}`, "sess_beta")
	if status != http.StatusConflict || !strings.Contains(conflictBody, "sess_alpha") {
		t.Fatalf("expected 409 Conflict naming sess_alpha, got HTTP %d %s", status, conflictBody)
	}
	status, mcpConflict := call(http.MethodPost, "/api/v1/tools/amg_agent_claim", `{"name":"proj.luna"}`, "sess_beta")
	if status != http.StatusConflict || !strings.Contains(mcpConflict, "sess_alpha") {
		t.Fatalf("expected 409 Conflict from amg_agent_claim, got HTTP %d %s", status, mcpConflict)
	}

	// 4. Wait until heartbeat expires (> TTL), then sess_beta can take over proj.luna.
	time.Sleep(ttl + 40*time.Millisecond)
	status, takeoverBody := call(http.MethodPost, "/api/v1/tools/amg_agent_claim", `{"name":"proj.luna"}`, "sess_beta")
	if status != http.StatusOK {
		t.Fatalf("expected takeover after stale heartbeat, got HTTP %d %s", status, takeoverBody)
	}
	var takeover model.SessionAgentAttachment
	if err := json.Unmarshal([]byte(takeoverBody), &takeover); err != nil {
		t.Fatalf("decode takeover: %v", err)
	}
	if takeover.OwnerID != "proj.luna" || len(takeover.TakenOverSessions) != 1 || takeover.TakenOverSessions[0] != "sess_alpha" {
		t.Fatalf("unexpected takeover result: %+v", takeover)
	}
	if takeover.CancelledSubscriptions != 1 {
		t.Fatalf("expected 1 cancelled in-session subscription, got %d", takeover.CancelledSubscriptions)
	}

	// Confirm sess_beta holds proj.luna and sess_alpha was moved off proj.luna with 0 active subs.
	betaFacts := callSessionFacts(t, call, "sess_beta")
	if betaFacts.Session.OwnerID != "proj.luna" {
		t.Fatalf("expected sess_beta owner proj.luna, got %q", betaFacts.Session.OwnerID)
	}
	alphaFacts := callSessionFacts(t, call, "sess_alpha")
	if alphaFacts.Session.OwnerID == "proj.luna" || alphaFacts.Session.ActiveSubscriptions != 0 {
		t.Fatalf("expected sess_alpha superseded with 0 active subs, got %+v", alphaFacts.Session)
	}

	// 5. Idempotent re-claim by sess_beta succeeds without error.
	status, idemBody := call(http.MethodPut, "/api/v1/sessions/sess_beta/agent", `{"agent_id":"proj.luna"}`, "sess_beta")
	if status != http.StatusOK {
		t.Fatalf("idempotent re-claim failed: HTTP %d %s", status, idemBody)
	}
}

func TestSessionAgentClaimImmediatelyReplacesAGYHolder(t *testing.T) {
	baseURL, svc, call := newTakeoverEnv(t, time.Hour)
	ctx := context.Background()
	for _, session := range []model.Subscriber{
		{ID: "agy-old", Harness: "agy", Workspace: "/tmp/proj"},
		{ID: "next", Harness: "omp", Workspace: "/tmp/proj"},
	} {
		if _, err := svc.RegisterSession(ctx, session); err != nil {
			t.Fatalf("register %s: %v", session.ID, err)
		}
	}
	const claim = `{"name":"proj.luna"}`
	status, body := call(http.MethodPut, "/api/v1/sessions/agy-old/agent", claim, "agy-old")
	if status != http.StatusOK {
		t.Fatalf("initial claim: HTTP %d %s", status, body)
	}
	status, body = call(http.MethodPost, "/api/v1/sessions/agy-old/heartbeat", `{}`, "agy-old")
	if status != http.StatusNotFound {
		t.Fatalf("legacy agy heartbeat must stop: HTTP %d %s", status, body)
	}
	endpoint := openClaimedEndpoint(t, baseURL, "agy-old", "agy-test-endpoint", "")
	endpoint.awaitEvent(t, "ready")
	if facts := callSessionFacts(t, call, "agy-old"); !facts.Session.EndpointOnline {
		t.Fatalf("agy endpoint did not come online: %+v", facts.Session)
	}

	status, body = call(http.MethodPost, "/api/v1/tools/amg_agent_claim", claim, "next")
	if status != http.StatusOK {
		t.Fatalf("immediate takeover: HTTP %d %s", status, body)
	}
	var takeover model.SessionAgentAttachment
	if err := json.Unmarshal([]byte(body), &takeover); err != nil {
		t.Fatalf("decode takeover: %v", err)
	}
	if takeover.OwnerID != "proj.luna" || len(takeover.TakenOverSessions) != 1 || takeover.TakenOverSessions[0] != "agy-old" {
		t.Fatalf("unexpected takeover: %+v", takeover)
	}
	endpoint.expectEnd(t)
	if facts := callSessionFacts(t, call, "agy-old"); facts.Session.OwnerID == "proj.luna" || facts.Session.EndpointOnline {
		t.Fatalf("old holder retains its name or endpoint: %+v", facts.Session)
	}
}
