package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/plugin"
	"github.com/arcadia/amg/internal/runtime"
	"github.com/arcadia/amg/pkg/model"
)

func newTestOAuthServer(t *testing.T, opts ...ServerOption) (*Server, *core.Service) {
	t.Helper()
	ctx := context.Background()
	dataDir := t.TempDir()

	registry, err := plugin.New(ctx, plugin.Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("create plugin registry: %v", err)
	}
	t.Cleanup(func() { _ = registry.Close() })

	runtimes, err := runtime.NewDirectory(runtime.Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("create runtime directory: %v", err)
	}
	t.Cleanup(func() { _ = runtimes.Close() })
	registry.SetRuntimeOwner(runtimes)

	svc, err := core.New(ctx, core.Options{
		DataDir:         dataDir,
		Catalog:         registry,
		AppAuthorizer:   registry,
		MessageComposer: registry,
		Runtimes:        runtimes,
	})
	if err != nil {
		t.Fatalf("create core service: %v", err)
	}
	registry.Activate(svc)
	t.Cleanup(func() { _ = svc.Close() })

	server, err := New(svc, registry, opts...)
	if err != nil {
		t.Fatalf("create api server: %v", err)
	}
	return server, svc
}

func doOAuthJSONReq(handler http.Handler, method, target, remoteAddr, host string, headers map[string]string, body any) *httptest.ResponseRecorder {
	var reader *bytes.Reader
	if body != nil {
		raw, _ := json.Marshal(body)
		reader = bytes.NewReader(raw)
	} else {
		reader = bytes.NewReader(nil)
	}
	req := httptest.NewRequest(method, target, reader)
	req.RemoteAddr = remoteAddr
	if host != "" {
		req.Host = host
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func TestAuthModeNoneRemainsZeroAuth(t *testing.T) {
	server, _ := newTestOAuthServer(t, WithLoopback(false))
	handler := server.Handler()

	rec := doOAuthJSONReq(handler, http.MethodGet, "/api/v1/hello", "100.64.0.9:55123", "hub.ts.net", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/hello = %d: %s", rec.Code, rec.Body.String())
	}
	var hello HelloResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &hello); err != nil {
		t.Fatalf("decode hello: %v", err)
	}
	if hello.AuthMode != model.AuthModeNone {
		t.Fatalf("auth_mode = %q, want %q", hello.AuthMode, model.AuthModeNone)
	}
	if !strings.Contains(hello.TrustedNetwork, "WARNING") {
		t.Fatalf("expected WARNING for non-loopback auth_mode=none, got %q", hello.TrustedNetwork)
	}

	// Remote unauthenticated access stays allowed in none mode.
	rec = doOAuthJSONReq(handler, http.MethodGet, "/api/v1/subscribers", "100.64.0.9:55123", "hub.ts.net", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/subscribers = %d, want 200", rec.Code)
	}

	// AccessContext stays unchanged in none mode.
	req := httptest.NewRequest(http.MethodGet, "/api/v1/subscribers", nil)
	req.Header.Set("Authorization", "Bearer app-legacy-token")
	ac := server.accessContext(req)
	if !ac.Management || ac.Token != "app-legacy-token" {
		t.Fatalf("unexpected none-mode AccessContext: %+v", ac)
	}
}

func TestAuthModeInvalidRejected(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	registry, err := plugin.New(ctx, plugin.Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("create registry: %v", err)
	}
	t.Cleanup(func() { _ = registry.Close() })
	svc, err := core.New(ctx, core.Options{DataDir: dataDir, Catalog: registry})
	if err != nil {
		t.Fatalf("create core: %v", err)
	}
	t.Cleanup(func() { _ = svc.Close() })

	if _, err := New(svc, registry, WithAuthMode("invalid_mode")); err == nil {
		t.Fatal("expected error for invalid auth mode")
	}
}

func TestDeviceOAuthHelloAndExemptRoutes(t *testing.T) {
	server, _ := newTestOAuthServer(t, WithMode("hub"), WithLoopback(false), WithAuthMode(model.AuthModeDeviceOAuth))
	handler := server.Handler()

	// Hello reports device_oauth without WARNING.
	rec := doOAuthJSONReq(handler, http.MethodGet, "/api/v1/hello", "100.64.0.10:4000", "hub.ts.net", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/hello = %d: %s", rec.Code, rec.Body.String())
	}
	var hello HelloResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &hello); err != nil {
		t.Fatalf("decode hello: %v", err)
	}
	if hello.AuthMode != model.AuthModeDeviceOAuth {
		t.Fatalf("auth_mode = %q, want %q", hello.AuthMode, model.AuthModeDeviceOAuth)
	}
	if strings.Contains(strings.ToUpper(hello.TrustedNetwork), "WARNING") {
		t.Fatalf("trusted_network should not contain WARNING in device_oauth mode: %q", hello.TrustedNetwork)
	}

	// Exempt routes remain accessible unauthenticated from remote IP.
	for _, tc := range []struct {
		method string
		path   string
		body   any
	}{
		{http.MethodGet, "/health", nil},
		{http.MethodGet, "/api/v1/hello", nil},
		{http.MethodPost, "/webhook", map[string]any{"event": "ping"}},
		{http.MethodGet, "/auth/device", nil},
	} {
		rec := doOAuthJSONReq(handler, tc.method, tc.path, "100.64.0.10:4000", "hub.ts.net", nil, tc.body)
		if rec.Code != http.StatusOK {
			t.Errorf("%s %s = %d, want 200: %s", tc.method, tc.path, rec.Code, rec.Body.String())
		}
	}

	// Protected routes reject unauthenticated remote callers with 401 + WWW-Authenticate.
	for _, tc := range []struct {
		method string
		path   string
	}{
		{http.MethodGet, "/api/v1/tool-schemas"},
		{http.MethodGet, "/api/v1/subscribers"},
		{http.MethodGet, "/api/v1/auth/device/pending"},
		{http.MethodGet, "/api/v1/auth/tokens"},
		{http.MethodGet, "/api/v1/hello/../tool-schemas"},
		{http.MethodPost, "/mcp"},
	} {
		rec := doOAuthJSONReq(handler, tc.method, tc.path, "100.64.0.10:4000", "hub.ts.net", nil, nil)
		if rec.Code != http.StatusUnauthorized {
			t.Errorf("%s %s = %d, want 401: %s", tc.method, tc.path, rec.Code, rec.Body.String())
			continue
		}
		if got := rec.Header().Get("WWW-Authenticate"); got != oauthRealmHeader {
			t.Errorf("%s %s WWW-Authenticate = %q, want %q", tc.method, tc.path, got, oauthRealmHeader)
		}
		var env errorEnvelope
		if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
			t.Errorf("%s %s invalid error JSON: %v", tc.method, tc.path, err)
			continue
		}
		if env.ErrorDetail.Code != "unauthorized" {
			t.Errorf("%s %s error_detail.code = %q, want unauthorized", tc.method, tc.path, env.ErrorDetail.Code)
		}
	}
}

func TestDeviceOAuthLoopbackAntiSpoofing(t *testing.T) {
	server, _ := newTestOAuthServer(t, WithAuthMode(model.AuthModeDeviceOAuth))
	handler := server.Handler()

	tests := []struct {
		name       string
		remoteAddr string
		host       string
		headers    map[string]string
		wantStatus int
	}{
		{"ipv4 loopback clean", "127.0.0.1:50001", "127.0.0.1:7777", nil, http.StatusOK},
		{"ipv6 loopback clean", "[::1]:50001", "[::1]:7777", nil, http.StatusOK},
		{"localhost host clean", "127.0.0.1:50001", "localhost:7777", nil, http.StatusOK},
		{"X-Forwarded-For spoof", "127.0.0.1:50001", "127.0.0.1:7777", map[string]string{"X-Forwarded-For": "100.64.0.1"}, http.StatusUnauthorized},
		{"empty X-Forwarded-For rejected", "127.0.0.1:50001", "127.0.0.1:7777", map[string]string{"X-Forwarded-For": ""}, http.StatusUnauthorized},
		{"Forwarded header spoof", "127.0.0.1:50001", "127.0.0.1:7777", map[string]string{"Forwarded": "for=100.64.0.1"}, http.StatusUnauthorized},
		{"X-Real-Ip spoof", "127.0.0.1:50001", "127.0.0.1:7777", map[string]string{"X-Real-Ip": "100.64.0.1"}, http.StatusUnauthorized},
		{"Tailscale-User-Login spoof", "127.0.0.1:50001", "127.0.0.1:7777", map[string]string{"Tailscale-User-Login": "user@example.com"}, http.StatusUnauthorized},
		{"non-loopback Host from loopback", "127.0.0.1:50001", "hub.ts.net", nil, http.StatusUnauthorized},
		{"remote IP with loopback Host", "100.64.0.2:50001", "127.0.0.1:7777", nil, http.StatusUnauthorized},
		{"RemoteAddr without port", "127.0.0.1", "127.0.0.1:7777", nil, http.StatusUnauthorized},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := doOAuthJSONReq(handler, http.MethodGet, "/api/v1/auth/device/pending", tc.remoteAddr, tc.host, tc.headers, nil)
			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d; body = %s", rec.Code, tc.wantStatus, rec.Body.String())
			}
		})
	}
}

func TestDeviceOAuthScopePinning(t *testing.T) {
	server, _ := newTestOAuthServer(t, WithAuthMode(model.AuthModeDeviceOAuth))
	handler := server.Handler()

	for _, tc := range []struct {
		name string
		body map[string]any
	}{
		{"scopes admin", map[string]any{"device_name": "evil", "scopes": []string{"admin"}}},
		{"scopes client and admin", map[string]any{"device_name": "evil", "scopes": []string{"client", "admin"}}},
		{"scope string admin", map[string]any{"device_name": "evil", "scope": "client admin"}},
		{"unknown scope", map[string]any{"device_name": "evil", "scopes": []string{"superuser"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := doOAuthJSONReq(handler, http.MethodPost, "/api/v1/auth/device/code", "100.64.0.5:4100", "hub.ts.net", nil, tc.body)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400: %s", rec.Code, rec.Body.String())
			}
			var errResp oauthErrorResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil {
				t.Fatalf("decode error: %v", err)
			}
			if errResp.Error != "invalid_request" {
				t.Fatalf("error = %q, want invalid_request", errResp.Error)
			}
		})
	}

	// Valid empty and explicit "client" requests succeed and persist strictly ["client"].
	rec := doOAuthJSONReq(handler, http.MethodPost, "/api/v1/auth/device/code", "100.64.0.5:4100", "hub.ts.net", nil, map[string]any{"device_name": "laptop"})
	if rec.Code != http.StatusOK {
		t.Fatalf("empty scopes request = %d: %s", rec.Code, rec.Body.String())
	}
	rec = doOAuthJSONReq(handler, http.MethodPost, "/api/v1/auth/device/code", "100.64.0.5:4100", "hub.ts.net", nil, map[string]any{"device_name": "desktop", "scopes": []string{"client"}})
	if rec.Code != http.StatusOK {
		t.Fatalf("client scope request = %d: %s", rec.Code, rec.Body.String())
	}

	pendingRec := doOAuthJSONReq(handler, http.MethodGet, "/api/v1/auth/device/pending", "127.0.0.1:4100", "127.0.0.1:7777", nil, nil)
	if pendingRec.Code != http.StatusOK {
		t.Fatalf("pending = %d: %s", pendingRec.Code, pendingRec.Body.String())
	}
	var pending struct {
		Codes []model.OAuthDeviceCode `json:"codes"`
	}
	if err := json.Unmarshal(pendingRec.Body.Bytes(), &pending); err != nil {
		t.Fatalf("decode pending: %v", err)
	}
	if len(pending.Codes) != 2 {
		t.Fatalf("len(codes) = %d, want 2", len(pending.Codes))
	}
	for _, c := range pending.Codes {
		if len(c.Scopes) != 1 || c.Scopes[0] != "client" {
			t.Fatalf("code %s scopes = %v, want [client]", c.UserCode, c.Scopes)
		}
	}
}

func TestDeviceOAuthEndToEndFlow(t *testing.T) {
	const staticAdminToken = "static-admin-secret-token-xyz"
	server, _ := newTestOAuthServer(t,
		WithMode("hub"),
		WithLoopback(false),
		WithAuthMode(model.AuthModeDeviceOAuth),
		WithStaticAuthToken(staticAdminToken),
	)
	if server.staticAuthTokenHash == "" || server.staticAuthTokenHash == staticAdminToken {
		t.Fatal("static admin token must be stored as SHA-256 hash only")
	}
	handler := server.Handler()

	// Empty lists must serialize as [] never null.
	emptyPending := doOAuthJSONReq(handler, http.MethodGet, "/api/v1/auth/device/pending", "127.0.0.1:4000", "127.0.0.1:7777", nil, nil)
	if !strings.Contains(emptyPending.Body.String(), `"codes":[]`) {
		t.Fatalf("expected non-null empty codes array, got %s", emptyPending.Body.String())
	}
	emptyTokens := doOAuthJSONReq(handler, http.MethodGet, "/api/v1/auth/tokens", "127.0.0.1:4000", "127.0.0.1:7777", nil, nil)
	if !strings.Contains(emptyTokens.Body.String(), `"tokens":[]`) {
		t.Fatalf("expected non-null empty tokens array, got %s", emptyTokens.Body.String())
	}

	// 1. Request device code from remote IP.
	codeRec := doOAuthJSONReq(handler, http.MethodPost, "/api/v1/auth/device/code", "100.64.0.20:5100", "hub.ts.net", map[string]string{
		"X-Forwarded-Proto": "https",
	}, map[string]any{
		"device_name": "MacBook Pro",
		"client_name": "amg-cli",
	})
	if codeRec.Code != http.StatusOK {
		t.Fatalf("device/code = %d: %s", codeRec.Code, codeRec.Body.String())
	}
	if got := codeRec.Header().Get("Cache-Control"); got != "no-store" {
		t.Fatalf("device/code Cache-Control = %q, want no-store", got)
	}
	var issued oauthDeviceCodeResponse
	if err := json.Unmarshal(codeRec.Body.Bytes(), &issued); err != nil {
		t.Fatalf("decode device/code: %v", err)
	}
	if issued.DeviceCode == "" || issued.UserCode == "" {
		t.Fatalf("missing device_code or user_code: %+v", issued)
	}
	if issued.VerificationURI != "https://hub.ts.net/auth/device" {
		t.Fatalf("verification_uri = %q", issued.VerificationURI)
	}
	if !strings.Contains(issued.VerificationURIComplete, "user_code=") {
		t.Fatalf("verification_uri_complete = %q", issued.VerificationURIComplete)
	}

	// 2. Poll pending -> authorization_pending, immediate repoll -> slow_down with bumped interval.
	poll1 := doOAuthJSONReq(handler, http.MethodPost, "/api/v1/auth/device/token", "100.64.0.20:5100", "hub.ts.net", nil, map[string]any{
		"grant_type":  oauthDeviceCodeGrantType,
		"device_code": issued.DeviceCode,
	})
	if poll1.Code != http.StatusBadRequest {
		t.Fatalf("poll1 status = %d, want 400", poll1.Code)
	}
	var err1 oauthErrorResponse
	if err := json.Unmarshal(poll1.Body.Bytes(), &err1); err != nil || err1.Error != "authorization_pending" {
		t.Fatalf("poll1 = %s, want authorization_pending", poll1.Body.String())
	}
	if got := poll1.Header().Get("Cache-Control"); got != "no-store" {
		t.Fatalf("device/token Cache-Control = %q, want no-store", got)
	}

	poll2 := doOAuthJSONReq(handler, http.MethodPost, "/api/v1/auth/device/token", "100.64.0.20:5100", "hub.ts.net", nil, map[string]any{
		"device_code": issued.DeviceCode,
	})
	if poll2.Code != http.StatusBadRequest {
		t.Fatalf("poll2 status = %d, want 400", poll2.Code)
	}
	var err2 oauthErrorResponse
	if err := json.Unmarshal(poll2.Body.Bytes(), &err2); err != nil || err2.Error != "slow_down" {
		t.Fatalf("poll2 = %s, want slow_down", poll2.Body.String())
	}
	if err2.Interval <= issued.Interval {
		t.Fatalf("slow_down interval = %d, want > %d", err2.Interval, issued.Interval)
	}

	// 3. Approve from loopback management with custom token_id.
	approveRec := doOAuthJSONReq(handler, http.MethodPost, "/api/v1/auth/device/approve", "127.0.0.1:4000", "127.0.0.1:7777", nil, map[string]any{
		"user_code": strings.ToLower(strings.ReplaceAll(issued.UserCode, "-", " ")),
		"token_id":  "macbook-pro",
	})
	if approveRec.Code != http.StatusOK {
		t.Fatalf("approve = %d: %s", approveRec.Code, approveRec.Body.String())
	}

	// 4. Exchange succeeds once and returns Bearer token.
	exRec := doOAuthJSONReq(handler, http.MethodPost, "/api/v1/auth/device/token", "100.64.0.20:5100", "hub.ts.net", nil, map[string]any{
		"device_code": issued.DeviceCode,
	})
	if exRec.Code != http.StatusOK {
		t.Fatalf("exchange = %d: %s", exRec.Code, exRec.Body.String())
	}
	var tok oauthTokenResponse
	if err := json.Unmarshal(exRec.Body.Bytes(), &tok); err != nil {
		t.Fatalf("decode token response: %v", err)
	}
	if !strings.HasPrefix(tok.AccessToken, "amg_tok_") || tok.TokenType != "Bearer" || tok.TokenID != "macbook-pro" || tok.Scope != "client" {
		t.Fatalf("unexpected token response: %+v", tok)
	}

	// Re-exchange is rejected as invalid_grant.
	reEx := doOAuthJSONReq(handler, http.MethodPost, "/api/v1/auth/device/token", "100.64.0.20:5100", "hub.ts.net", nil, map[string]any{
		"device_code": issued.DeviceCode,
	})
	if reEx.Code != http.StatusBadRequest || !strings.Contains(reEx.Body.String(), `"invalid_grant"`) {
		t.Fatalf("re-exchange = %d: %s", reEx.Code, reEx.Body.String())
	}

	// 5. Regular client token works on client APIs from remote IP.
	clientAuth := map[string]string{"Authorization": "Bearer " + tok.AccessToken}
	for _, p := range []string{"/api/v1/tool-schemas", "/api/v1/subscribers"} {
		r := doOAuthJSONReq(handler, http.MethodGet, p, "100.64.0.20:5100", "hub.ts.net", clientAuth, nil)
		if r.Code != http.StatusOK {
			t.Fatalf("client GET %s = %d: %s", p, r.Code, r.Body.String())
		}
	}

	// 6. Regular client token is rejected with 403 on management/approval endpoints.
	for _, tc := range []struct {
		method string
		path   string
		body   any
	}{
		{http.MethodGet, "/api/v1/auth/tokens", nil},
		{http.MethodGet, "/api/v1/auth/device/pending", nil},
		{http.MethodPost, "/api/v1/auth/device/approve", map[string]any{"user_code": issued.UserCode}},
		{http.MethodPost, "/api/v1/auth/device/deny", map[string]any{"user_code": issued.UserCode}},
		{http.MethodDelete, "/api/v1/auth/tokens/macbook-pro", nil},
	} {
		r := doOAuthJSONReq(handler, tc.method, tc.path, "100.64.0.20:5100", "hub.ts.net", clientAuth, tc.body)
		if r.Code != http.StatusForbidden {
			t.Fatalf("client %s %s = %d, want 403: %s", tc.method, tc.path, r.Code, r.Body.String())
		}
	}

	// 7. Static admin token works remotely on management endpoints and never exposes hashes.
	adminAuth := map[string]string{"Authorization": "Bearer " + staticAdminToken}
	// Wait briefly for async last_used_at update to land.
	deadline := time.Now().Add(2 * time.Second)
	var listBody string
	for {
		listRec := doOAuthJSONReq(handler, http.MethodGet, "/api/v1/auth/tokens", "100.64.0.99:5200", "hub.ts.net", adminAuth, nil)
		if listRec.Code != http.StatusOK {
			t.Fatalf("admin list tokens = %d: %s", listRec.Code, listRec.Body.String())
		}
		listBody = listRec.Body.String()
		if strings.Contains(listBody, `"last_used_at"`) || time.Now().After(deadline) {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if strings.Contains(listBody, "token_hash") || strings.Contains(listBody, tok.AccessToken) {
		t.Fatalf("token list leaked secret material: %s", listBody)
	}
	if !strings.Contains(listBody, `"last_used_at"`) {
		t.Fatalf("expected last_used_at to be updated asynchronously: %s", listBody)
	}

	// Revoke nonexistent token returns 404.
	missingRec := doOAuthJSONReq(handler, http.MethodDelete, "/api/v1/auth/tokens/does-not-exist", "100.64.0.99:5200", "hub.ts.net", adminAuth, nil)
	if missingRec.Code != http.StatusNotFound {
		t.Fatalf("revoke missing = %d, want 404: %s", missingRec.Code, missingRec.Body.String())
	}

	// 8. Revoke token via static admin token.
	revRec := doOAuthJSONReq(handler, http.MethodDelete, "/api/v1/auth/tokens/macbook-pro", "100.64.0.99:5200", "hub.ts.net", adminAuth, nil)
	if revRec.Code != http.StatusOK {
		t.Fatalf("revoke = %d: %s", revRec.Code, revRec.Body.String())
	}
	if !strings.Contains(revRec.Body.String(), `"revoked":true`) {
		t.Fatalf("unexpected revoke response: %s", revRec.Body.String())
	}

	// Active list now excludes revoked; include_revoked=1 includes it.
	activeRec := doOAuthJSONReq(handler, http.MethodGet, "/api/v1/auth/tokens", "100.64.0.99:5200", "hub.ts.net", adminAuth, nil)
	if strings.Contains(activeRec.Body.String(), `"macbook-pro"`) {
		t.Fatalf("revoked token should be hidden from default list: %s", activeRec.Body.String())
	}
	allRec := doOAuthJSONReq(handler, http.MethodGet, "/api/v1/auth/tokens?include_revoked=1", "100.64.0.99:5200", "hub.ts.net", adminAuth, nil)
	if !strings.Contains(allRec.Body.String(), `"macbook-pro"`) {
		t.Fatalf("revoked token should appear with include_revoked=1: %s", allRec.Body.String())
	}

	// 9. Revoked Bearer token immediately returns 401 (both remote and loopback).
	for _, addr := range []struct{ remote, host string }{
		{"100.64.0.20:5100", "hub.ts.net"},
		{"127.0.0.1:5100", "127.0.0.1:7777"},
	} {
		r := doOAuthJSONReq(handler, http.MethodGet, "/api/v1/tool-schemas", addr.remote, addr.host, clientAuth, nil)
		if r.Code != http.StatusUnauthorized {
			t.Fatalf("revoked token from %s = %d, want 401: %s", addr.remote, r.Code, r.Body.String())
		}
	}

	// 10. Deny flow returns access_denied.
	denyIssueRec := doOAuthJSONReq(handler, http.MethodPost, "/api/v1/auth/device/code", "100.64.0.21:5100", "hub.ts.net", nil, map[string]any{"device_name": "Denied Device"})
	var denyIssued oauthDeviceCodeResponse
	_ = json.Unmarshal(denyIssueRec.Body.Bytes(), &denyIssued)
	denyRec := doOAuthJSONReq(handler, http.MethodPost, "/api/v1/auth/device/deny", "127.0.0.1:4000", "127.0.0.1:7777", nil, map[string]any{"user_code": denyIssued.UserCode})
	if denyRec.Code != http.StatusOK {
		t.Fatalf("deny = %d: %s", denyRec.Code, denyRec.Body.String())
	}
	deniedPoll := doOAuthJSONReq(handler, http.MethodPost, "/api/v1/auth/device/token", "100.64.0.21:5100", "hub.ts.net", nil, map[string]any{"device_code": denyIssued.DeviceCode})
	if deniedPoll.Code != http.StatusBadRequest || !strings.Contains(deniedPoll.Body.String(), `"access_denied"`) {
		t.Fatalf("denied poll = %d: %s", deniedPoll.Code, deniedPoll.Body.String())
	}
}

func TestDeviceOAuthRateLimit(t *testing.T) {
	now := time.Date(2027, 1, 2, 3, 0, 0, 0, time.UTC)
	server, _ := newTestOAuthServer(t, WithAuthMode(model.AuthModeDeviceOAuth))
	server.oauthClock = func() time.Time { return now }
	handler := server.Handler()

	// Per-IP limit: 10 allowed, 11th rejected with 429 + Retry-After.
	for i := range 10 {
		rec := doOAuthJSONReq(handler, http.MethodPost, "/api/v1/auth/device/code", "100.64.1.1:4000", "hub.ts.net", nil, map[string]any{"device_name": fmt.Sprintf("d-%d", i)})
		if rec.Code != http.StatusOK {
			t.Fatalf("request %d = %d, want 200: %s", i+1, rec.Code, rec.Body.String())
		}
	}
	limited := doOAuthJSONReq(handler, http.MethodPost, "/api/v1/auth/device/code", "100.64.1.1:4001", "hub.ts.net", nil, map[string]any{"device_name": "d-11"})
	if limited.Code != http.StatusTooManyRequests {
		t.Fatalf("11th request = %d, want 429: %s", limited.Code, limited.Body.String())
	}
	if limited.Header().Get("Retry-After") == "" {
		t.Fatal("expected Retry-After header on 429")
	}
	if !strings.Contains(limited.Body.String(), `"rate_limited"`) {
		t.Fatalf("expected rate_limited error code, got %s", limited.Body.String())
	}

	// Global limit: 50 more from distinct IPs succeed (total 60), 61st rejected.
	for i := range 50 {
		ip := fmt.Sprintf("100.64.2.%d:4000", i+1)
		rec := doOAuthJSONReq(handler, http.MethodPost, "/api/v1/auth/device/code", ip, "hub.ts.net", nil, map[string]any{"device_name": "g"})
		if rec.Code != http.StatusOK {
			t.Fatalf("global request %d = %d, want 200: %s", i+11, rec.Code, rec.Body.String())
		}
	}
	globalLimited := doOAuthJSONReq(handler, http.MethodPost, "/api/v1/auth/device/code", "100.64.3.1:4000", "hub.ts.net", nil, map[string]any{"device_name": "g-61"})
	if globalLimited.Code != http.StatusTooManyRequests {
		t.Fatalf("61st global request = %d, want 429: %s", globalLimited.Code, globalLimited.Body.String())
	}

	// After window expires, requests are allowed again.
	now = now.Add(61 * time.Second)
	rec := doOAuthJSONReq(handler, http.MethodPost, "/api/v1/auth/device/code", "100.64.1.1:4000", "hub.ts.net", nil, map[string]any{"device_name": "after-window"})
	if rec.Code != http.StatusOK {
		t.Fatalf("after window = %d, want 200: %s", rec.Code, rec.Body.String())
	}
}

func TestDeviceOAuthApprovalPageSecurity(t *testing.T) {
	server, _ := newTestOAuthServer(t, WithAuthMode(model.AuthModeDeviceOAuth))
	handler := server.Handler()

	xssPayload := `<script>alert(1)</script>`
	rec := doOAuthJSONReq(handler, http.MethodGet, "/auth/device?user_code="+url.QueryEscape(xssPayload), "100.64.0.50:4444", "hub.ts.net", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /auth/device = %d, want 200", rec.Code)
	}
	if got := rec.Header().Get("X-Frame-Options"); got != "DENY" {
		t.Fatalf("X-Frame-Options = %q, want DENY", got)
	}
	if got := rec.Header().Get("Cache-Control"); got != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", got)
	}
	if got := rec.Header().Get("X-Content-Type-Options"); got != "nosniff" {
		t.Fatalf("X-Content-Type-Options = %q, want nosniff", got)
	}
	csp := rec.Header().Get("Content-Security-Policy")
	for _, required := range []string{"default-src 'none'", "frame-ancestors 'none'", "script-src 'nonce-", "connect-src 'self'"} {
		if !strings.Contains(csp, required) {
			t.Errorf("CSP missing %q: %s", required, csp)
		}
	}
	body := rec.Body.String()
	if strings.Contains(body, xssPayload) {
		t.Fatal("XSS payload reflected into /auth/device HTML")
	}
	if strings.Contains(body, "innerHTML") {
		t.Fatal("/auth/device script must not use innerHTML")
	}
}

func TestDeviceOAuthTokenSeparation(t *testing.T) {
	const staticAdminToken = "admin-token-sep-test"
	server, svc := newTestOAuthServer(t,
		WithAuthMode(model.AuthModeDeviceOAuth),
		WithStaticAuthToken(staticAdminToken),
	)

	// Mint a regular client token directly via Core.
	ctx := context.Background()
	issue, err := svc.CreateOAuthDeviceCode(ctx, model.OAuthDeviceCodeCreateRequest{DeviceName: "sep-client"})
	if err != nil {
		t.Fatalf("create code: %v", err)
	}
	if _, err := svc.ApproveOAuthDeviceCode(ctx, issue.UserCode, ""); err != nil {
		t.Fatalf("approve code: %v", err)
	}
	ex, err := svc.ExchangeOAuthDeviceCode(ctx, issue.DeviceCode)
	if err != nil {
		t.Fatalf("exchange code: %v", err)
	}

	inspect := func(remoteAddr, host string, headers map[string]string) (model.AccessContext, int) {
		var captured model.AccessContext
		captureHandler := server.oauthAuthMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			captured = server.accessContext(r)
			w.WriteHeader(http.StatusOK)
		}))
		req := httptest.NewRequest(http.MethodGet, "/api/v1/subscriptions", nil)
		req.RemoteAddr = remoteAddr
		req.Host = host
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		rec := httptest.NewRecorder()
		captureHandler.ServeHTTP(rec, req)
		return captured, rec.Code
	}

	// Client OAuth token never leaks into AccessContext.Token; X-AMG-App-Token populates it.
	ac, status := inspect("100.64.0.5:4000", "hub.ts.net", map[string]string{
		"Authorization":   "Bearer " + ex.AccessToken,
		"X-AMG-App-Token": "app-receiver-secret",
	})
	if status != http.StatusOK || ac.Management || ac.Token != "app-receiver-secret" {
		t.Fatalf("client+app-token: status=%d ac=%+v", status, ac)
	}

	ac, status = inspect("100.64.0.5:4000", "hub.ts.net", map[string]string{
		"Authorization": "Bearer " + ex.AccessToken,
	})
	if status != http.StatusOK || ac.Management || ac.Token != "" {
		t.Fatalf("client without app-token: status=%d ac=%+v", status, ac)
	}

	// Static admin token grants Management=true without leaking into AccessContext.Token.
	ac, status = inspect("100.64.0.5:4000", "hub.ts.net", map[string]string{
		"Authorization": "Bearer " + staticAdminToken,
	})
	if status != http.StatusOK || !ac.Management || ac.Token != "" {
		t.Fatalf("admin without app-token: status=%d ac=%+v", status, ac)
	}

	// Loopback management grants Management=true and passes X-AMG-App-Token cleanly.
	ac, status = inspect("127.0.0.1:4000", "127.0.0.1:7777", map[string]string{
		"X-AMG-App-Token": "local-app-secret",
	})
	if status != http.StatusOK || !ac.Management || ac.Token != "local-app-secret" {
		t.Fatalf("loopback+app-token: status=%d ac=%+v", status, ac)
	}
}
