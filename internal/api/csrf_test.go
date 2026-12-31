package api

import (
	"context"
	"crypto/tls"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/plugin"
	"github.com/arcadia/amg/internal/runtime"
)

func TestCSRFMiddleware(t *testing.T) {
	okHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Body != nil && r.Body != http.NoBody {
			_, _ = io.ReadAll(r.Body)
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	})
	handler := csrfMiddleware(okHandler)

	tests := []struct {
		name       string
		method     string
		target     string
		host       string
		tls        bool
		headers    map[string]string
		multiCT    []string
		body       string
		unknownLen bool
		wantStatus int
	}{
		// --- Required cross-origin / Fetch-Metadata rejections ---
		{
			name:       "cross-origin Origin on POST /api/v1/plugins",
			method:     http.MethodPost,
			target:     "/api/v1/plugins",
			host:       "127.0.0.1:7777",
			headers:    map[string]string{"Origin": "https://evil.example", "Content-Type": "application/json"},
			body:       `{"path":"/tmp/evil"}`,
			wantStatus: http.StatusForbidden,
		},
		{
			name:       "Sec-Fetch-Site cross-site on empty-body POST",
			method:     http.MethodPost,
			target:     "/api/v1/sessions/sess_1/end",
			host:       "127.0.0.1:7777",
			headers:    map[string]string{"Sec-Fetch-Site": "cross-site"},
			wantStatus: http.StatusForbidden,
		},
		{
			name:       "Sec-Fetch-Site cross-site overrides matching Origin",
			method:     http.MethodPost,
			target:     "/api/v1/plugins",
			host:       "127.0.0.1:7777",
			headers:    map[string]string{"Origin": "http://127.0.0.1:7777", "Sec-Fetch-Site": "cross-site", "Content-Type": "application/json"},
			body:       `{}`,
			wantStatus: http.StatusForbidden,
		},
		{
			name:       "loopback different port rejected as cross-origin",
			method:     http.MethodPost,
			target:     "/api/v1/plugins",
			host:       "127.0.0.1:7777",
			headers:    map[string]string{"Origin": "http://127.0.0.1:3000", "Sec-Fetch-Site": "same-site", "Content-Type": "application/json"},
			body:       `{}`,
			wantStatus: http.StatusForbidden,
		},
		{
			name:       "localhost different port rejected against 127.0.0.1",
			method:     http.MethodPut,
			target:     "/api/v1/apps/github/vault/token",
			host:       "127.0.0.1:7777",
			headers:    map[string]string{"Origin": "http://localhost:8080", "Content-Type": "application/json"},
			body:       `{"value":"x","rev":0}`,
			wantStatus: http.StatusForbidden,
		},
		{
			name:       "Origin null rejected",
			method:     http.MethodPost,
			target:     "/api/v1/tools/amg_send",
			host:       "127.0.0.1:7777",
			headers:    map[string]string{"Origin": "null", "Content-Type": "application/json"},
			body:       `{}`,
			wantStatus: http.StatusForbidden,
		},
		{
			name:       "Origin non-http scheme rejected",
			method:     http.MethodPost,
			target:     "/api/v1/plugins",
			host:       "127.0.0.1:7777",
			headers:    map[string]string{"Origin": "chrome-extension://abcdef", "Content-Type": "application/json"},
			body:       `{}`,
			wantStatus: http.StatusForbidden,
		},
		{
			name:       "Origin with path rejected",
			method:     http.MethodPost,
			target:     "/api/v1/plugins",
			host:       "127.0.0.1:7777",
			headers:    map[string]string{"Origin": "http://127.0.0.1:7777/app", "Content-Type": "application/json"},
			body:       `{}`,
			wantStatus: http.StatusForbidden,
		},
		{
			name:       "Origin with userinfo rejected",
			method:     http.MethodPost,
			target:     "/api/v1/plugins",
			host:       "127.0.0.1:7777",
			headers:    map[string]string{"Origin": "http://user@127.0.0.1:7777", "Content-Type": "application/json"},
			body:       `{}`,
			wantStatus: http.StatusForbidden,
		},
		{
			name:       "cross-origin DELETE on /api/v1/plugins/{id} rejected",
			method:     http.MethodDelete,
			target:     "/api/v1/plugins/foo",
			host:       "127.0.0.1:7777",
			headers:    map[string]string{"Origin": "https://evil.example"},
			wantStatus: http.StatusForbidden,
		},
		{
			name:       "cross-origin POST on /mcp rejected",
			method:     http.MethodPost,
			target:     "/mcp",
			host:       "127.0.0.1:7777",
			headers:    map[string]string{"Origin": "https://evil.example", "Content-Type": "application/json"},
			body:       `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`,
			wantStatus: http.StatusForbidden,
		},
		{
			name:       "loopback Origin rejected against non-loopback Host",
			method:     http.MethodPost,
			target:     "/api/v1/plugins",
			host:       "hub.example.com:7777",
			headers:    map[string]string{"Origin": "http://127.0.0.1:7777", "Content-Type": "application/json"},
			body:       `{}`,
			wantStatus: http.StatusForbidden,
		},

		// --- Required Content-Type rejections ---
		{
			name:       "text/plain without Origin rejected with 415",
			method:     http.MethodPost,
			target:     "/api/v1/plugins",
			host:       "127.0.0.1:7777",
			headers:    map[string]string{"Content-Type": "text/plain"},
			body:       `{"path":"/tmp/evil"}`,
			wantStatus: http.StatusUnsupportedMediaType,
		},
		{
			name:       "text/plain with same-origin Origin rejected with 415",
			method:     http.MethodPost,
			target:     "/api/v1/plugins",
			host:       "127.0.0.1:7777",
			headers:    map[string]string{"Origin": "http://127.0.0.1:7777", "Content-Type": "text/plain;charset=UTF-8"},
			body:       `{"path":"/tmp/evil"}`,
			wantStatus: http.StatusUnsupportedMediaType,
		},
		{
			name:       "application/x-www-form-urlencoded rejected with 415",
			method:     http.MethodPost,
			target:     "/api/v1/plugins",
			host:       "127.0.0.1:7777",
			headers:    map[string]string{"Content-Type": "application/x-www-form-urlencoded"},
			body:       `path=/tmp/evil`,
			wantStatus: http.StatusUnsupportedMediaType,
		},
		{
			name:       "multipart/form-data rejected with 415",
			method:     http.MethodPost,
			target:     "/api/v1/apps/github/vault/token",
			host:       "127.0.0.1:7777",
			headers:    map[string]string{"Content-Type": "multipart/form-data; boundary=abc"},
			body:       "--abc\r\n--abc--\r\n",
			wantStatus: http.StatusUnsupportedMediaType,
		},
		{
			name:       "text/plain on /mcp rejected with 415",
			method:     http.MethodPost,
			target:     "/mcp",
			host:       "127.0.0.1:7777",
			headers:    map[string]string{"Content-Type": "text/plain"},
			body:       `{}`,
			wantStatus: http.StatusUnsupportedMediaType,
		},
		{
			name:       "text/plain on PATCH rejected with 415",
			method:     http.MethodPatch,
			target:     "/api/v1/groups/g1",
			host:       "127.0.0.1:7777",
			headers:    map[string]string{"Content-Type": "text/plain"},
			body:       `{}`,
			wantStatus: http.StatusUnsupportedMediaType,
		},
		{
			name:       "multiple Content-Type headers rejected with 415",
			method:     http.MethodPost,
			target:     "/api/v1/plugins",
			host:       "127.0.0.1:7777",
			multiCT:    []string{"application/json", "text/plain"},
			body:       `{}`,
			wantStatus: http.StatusUnsupportedMediaType,
		},
		{
			name:       "browser Origin with non-empty body and absent Content-Type rejected with 415",
			method:     http.MethodPost,
			target:     "/api/v1/plugins",
			host:       "127.0.0.1:7777",
			headers:    map[string]string{"Origin": "http://127.0.0.1:7777"},
			body:       `{"path":"/tmp/x"}`,
			wantStatus: http.StatusUnsupportedMediaType,
		},
		{
			name:       "browser Origin with unknown-length non-empty body and absent Content-Type rejected with 415",
			method:     http.MethodPost,
			target:     "/api/v1/plugins",
			host:       "127.0.0.1:7777",
			headers:    map[string]string{"Origin": "http://127.0.0.1:7777"},
			body:       `{"path":"/tmp/x"}`,
			unknownLen: true,
			wantStatus: http.StatusUnsupportedMediaType,
		},
		{
			name:       "text/plain on empty-body POST rejected with 415",
			method:     http.MethodPost,
			target:     "/api/v1/sessions/sess_1/end",
			host:       "127.0.0.1:7777",
			headers:    map[string]string{"Content-Type": "text/plain"},
			wantStatus: http.StatusUnsupportedMediaType,
		},

		// --- Allowed legitimate callers ---
		{
			name:       "same-origin Origin + application/json (Web UI)",
			method:     http.MethodPost,
			target:     "/api/v1/plugins",
			host:       "127.0.0.1:7777",
			headers:    map[string]string{"Origin": "http://127.0.0.1:7777", "Sec-Fetch-Site": "same-origin", "Content-Type": "application/json"},
			body:       `{"path":"/tmp/ok"}`,
			wantStatus: http.StatusOK,
		},
		{
			name:       "same-origin with charset parameter allowed",
			method:     http.MethodPost,
			target:     "/api/v1/tools/amg_send",
			host:       "127.0.0.1:7777",
			headers:    map[string]string{"Origin": "http://127.0.0.1:7777", "Content-Type": "application/json; charset=utf-8"},
			body:       `{}`,
			wantStatus: http.StatusOK,
		},
		{
			name:       "loopback localhost Origin allowed against 127.0.0.1 on same port",
			method:     http.MethodPost,
			target:     "/api/v1/plugins",
			host:       "127.0.0.1:7777",
			headers:    map[string]string{"Origin": "http://localhost:7777", "Content-Type": "application/json"},
			body:       `{}`,
			wantStatus: http.StatusOK,
		},
		{
			name:       "loopback IPv6 Origin allowed against 127.0.0.1 on same port",
			method:     http.MethodPost,
			target:     "/api/v1/plugins",
			host:       "127.0.0.1:7777",
			headers:    map[string]string{"Origin": "http://[::1]:7777", "Content-Type": "application/json"},
			body:       `{}`,
			wantStatus: http.StatusOK,
		},
		{
			name:       "https Origin allowed on matching Host and explicit port",
			method:     http.MethodPost,
			target:     "/api/v1/plugins",
			host:       "127.0.0.1:7777",
			headers:    map[string]string{"Origin": "https://127.0.0.1:7777", "Content-Type": "application/json"},
			body:       `{}`,
			wantStatus: http.StatusOK,
		},
		{
			name:       "https Origin allowed behind TLS-terminating proxy on portless non-loopback Host",
			method:     http.MethodPost,
			target:     "/api/v1/plugins",
			host:       "amg.ts.net",
			headers:    map[string]string{"Origin": "https://amg.ts.net", "Content-Type": "application/json"},
			body:       `{}`,
			wantStatus: http.StatusOK,
		},
		{
			name:       "http Origin rejected against TLS request on portless Host",
			method:     http.MethodPost,
			target:     "/api/v1/plugins",
			host:       "amg.ts.net",
			tls:        true,
			headers:    map[string]string{"Origin": "http://amg.ts.net", "Content-Type": "application/json"},
			body:       `{}`,
			wantStatus: http.StatusForbidden,
		},
		{
			name:       "no Origin + application/json (CLI / curl / plugin / amg-mac)",
			method:     http.MethodPost,
			target:     "/api/v1/plugins",
			host:       "127.0.0.1:7777",
			headers:    map[string]string{"Content-Type": "application/json"},
			body:       `{"path":"/tmp/ok"}`,
			wantStatus: http.StatusOK,
		},
		{
			name:       "no Origin + application/json on /mcp",
			method:     http.MethodPost,
			target:     "/mcp",
			host:       "127.0.0.1:7777",
			headers:    map[string]string{"Content-Type": "application/json"},
			body:       `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`,
			wantStatus: http.StatusOK,
		},
		{
			name:       "empty-body POST without Content-Type and without cross-origin Origin allowed",
			method:     http.MethodPost,
			target:     "/api/v1/sessions/sess_1/end",
			host:       "127.0.0.1:7777",
			wantStatus: http.StatusOK,
		},
		{
			name:       "empty-body POST with same-origin Origin and without Content-Type allowed",
			method:     http.MethodPost,
			target:     "/api/v1/sessions/sess_1/end",
			host:       "127.0.0.1:7777",
			headers:    map[string]string{"Origin": "http://127.0.0.1:7777", "Sec-Fetch-Site": "same-origin"},
			wantStatus: http.StatusOK,
		},
		{
			name:       "unknown-length empty-body POST with same-origin Origin allowed",
			method:     http.MethodPost,
			target:     "/api/v1/sessions/sess_1/end",
			host:       "127.0.0.1:7777",
			headers:    map[string]string{"Origin": "http://127.0.0.1:7777"},
			body:       "",
			unknownLen: true,
			wantStatus: http.StatusOK,
		},
		{
			name:       "same-origin DELETE without Content-Type allowed",
			method:     http.MethodDelete,
			target:     "/api/v1/groups/g1",
			host:       "127.0.0.1:7777",
			headers:    map[string]string{"Origin": "http://127.0.0.1:7777"},
			wantStatus: http.StatusOK,
		},
		{
			name:       "GET /api/v1/overview exempt even with cross-origin Origin",
			method:     http.MethodGet,
			target:     "/api/v1/overview",
			host:       "127.0.0.1:7777",
			headers:    map[string]string{"Origin": "https://evil.example", "Sec-Fetch-Site": "cross-site"},
			wantStatus: http.StatusOK,
		},
		{
			name:       "non-browser raw POST with absent Content-Type allowed",
			method:     http.MethodPost,
			target:     "/api/v1/events",
			host:       "127.0.0.1:7777",
			body:       `{"event":"x"}`,
			wantStatus: http.StatusOK,
		},

		// --- /webhook explicitly exempt ---
		{
			name:       "POST /webhook with evil Origin and text/plain allowed",
			method:     http.MethodPost,
			target:     "/webhook",
			host:       "127.0.0.1:7777",
			headers:    map[string]string{"Origin": "https://evil.example", "Sec-Fetch-Site": "cross-site", "Content-Type": "text/plain"},
			body:       `raw webhook body`,
			wantStatus: http.StatusOK,
		},
		{
			name:       "POST /webhook with evil Origin and form-urlencoded allowed",
			method:     http.MethodPost,
			target:     "/webhook",
			host:       "127.0.0.1:7777",
			headers:    map[string]string{"Origin": "https://evil.example", "Content-Type": "application/x-www-form-urlencoded"},
			body:       `payload=%7B%7D`,
			wantStatus: http.StatusOK,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var bodyReader io.Reader
			if tc.unknownLen {
				bodyReader = iotest.HalfReader(strings.NewReader(tc.body))
			} else if tc.body != "" {
				bodyReader = strings.NewReader(tc.body)
			}
			req := httptest.NewRequest(tc.method, tc.target, bodyReader)
			req.Host = tc.host
			if tc.tls {
				req.TLS = &tls.ConnectionState{}
			}
			for k, v := range tc.headers {
				req.Header.Set(k, v)
			}
			for _, ct := range tc.multiCT {
				req.Header.Add("Content-Type", ct)
			}
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != tc.wantStatus {
				t.Fatalf("%s %s: got HTTP %d (%s), want %d", tc.method, tc.target, rec.Code, strings.TrimSpace(rec.Body.String()), tc.wantStatus)
			}
		})
	}
}

func TestServerHandlerEnforcesCSRFAndExemptsWebhook(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()

	registry, err := plugin.New(ctx, plugin.Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("plugin.New: %v", err)
	}
	t.Cleanup(func() { registry.Close() })

	runtimes, err := runtime.NewDirectory(runtime.Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("runtime.NewDirectory: %v", err)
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
		t.Fatalf("core.New: %v", err)
	}
	registry.Activate(svc)
	t.Cleanup(func() { svc.Close() })

	srv, err := New(svc, registry)
	if err != nil {
		t.Fatalf("api.New: %v", err)
	}
	h := srv.Handler()

	// Cross-origin plugin install must be rejected before reaching the handler.
	req := httptest.NewRequest(http.MethodPost, "/api/v1/plugins", strings.NewReader(`{"path":"/nonexistent"}`))
	req.Host = "127.0.0.1:7777"
	req.Header.Set("Origin", "https://evil.example")
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("cross-origin POST /api/v1/plugins: got %d (%s), want 403", rec.Code, rec.Body.String())
	}

	// text/plain plugin install must be rejected with 415.
	req = httptest.NewRequest(http.MethodPost, "/api/v1/plugins", strings.NewReader(`{"path":"/nonexistent"}`))
	req.Host = "127.0.0.1:7777"
	req.Header.Set("Content-Type", "text/plain")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("text/plain POST /api/v1/plugins: got %d (%s), want 415", rec.Code, rec.Body.String())
	}

	// Webhook with foreign Origin and text/plain must stay allowed.
	req = httptest.NewRequest(http.MethodPost, "/webhook", strings.NewReader("hello webhook"))
	req.Host = "127.0.0.1:7777"
	req.Header.Set("Origin", "https://evil.example")
	req.Header.Set("Content-Type", "text/plain")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /webhook with foreign Origin + text/plain: got %d (%s), want 200", rec.Code, rec.Body.String())
	}
}
