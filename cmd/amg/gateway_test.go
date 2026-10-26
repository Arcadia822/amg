package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/arcadia/amg/internal/model"
	"github.com/arcadia/amg/internal/plugin"
)

// withGatewayHello serves the identity probe every real gateway exposes before
// delegating to the fake routes a test cares about. A fake gateway that answers
// everything except /api/v1/hello would not model the network boundary the CLI
// now verifies.
func withGatewayHello(handler http.HandlerFunc) http.HandlerFunc {
	supported := fmt.Sprintf("%d", plugin.SupportedProtocolVersion)
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/api/v1/hello" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"name":            "amg",
				"version":         "test",
				"protocol":        supported,
				"mode":            "local",
				"trusted_network": "AMG operates without authentication on a trusted loopback boundary.",
			})
			return
		}
		handler(w, r)
	}
}

func TestNormalizeGatewayURL(t *testing.T) {
	for _, tc := range []struct {
		name string
		in   string
		want string
		err  string
	}{
		{name: "host and port without scheme", in: "100.90.73.69:58088", want: "http://100.90.73.69:58088"},
		{name: "trailing slash trimmed", in: "http://100.90.73.69:58088/", want: "http://100.90.73.69:58088"},
		{name: "path preserved and trimmed", in: "http://hub.example:17890/prefix/", want: "http://hub.example:17890/prefix"},
		{name: "ipv6 host and port without scheme", in: "[::1]:17890", want: "http://[::1]:17890"},
		{name: "ipv6 with scheme and path", in: "http://[::1]:17890/prefix/", want: "http://[::1]:17890/prefix"},
		{name: "https accepted", in: "https://hub.example", want: "https://hub.example"},
		{name: "empty rejected", in: "  ", err: "empty"},
		{name: "credentials rejected", in: "http://user:pass@hub.example:17890", err: "credentials in a URL are not supported"},
		{name: "scheme rejected", in: "ftp://hub.example", err: "unsupported scheme"},
		{name: "query rejected", in: "http://hub.example:17890/?session=x", err: "query or fragment"},
		{name: "host required", in: "http:///nohost", err: "missing host"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := normalizeGatewayURL(tc.in)
			if tc.err != "" {
				if err == nil || !strings.Contains(err.Error(), tc.err) {
					t.Fatalf("normalizeGatewayURL(%q) error = %v, want containing %q", tc.in, err, tc.err)
				}
				return
			}
			if err != nil {
				t.Fatalf("normalizeGatewayURL(%q) failed: %v", tc.in, err)
			}
			if got != tc.want {
				t.Fatalf("normalizeGatewayURL(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

func newHelloServer(t *testing.T, body map[string]any, status int) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/api/v1/hello" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		if body == nil {
			_, _ = w.Write([]byte(`not-json`))
			return
		}
		_ = json.NewEncoder(w).Encode(body)
	}))
	t.Cleanup(server.Close)
	return server
}

func hubHelloBody(name, protocol, mode, trusted string) map[string]any {
	return map[string]any{
		"name":            name,
		"version":         "test",
		"protocol":        protocol,
		"mode":            mode,
		"trusted_network": trusted,
	}
}

func TestProbeGatewayHello(t *testing.T) {
	supported := fmt.Sprintf("%d", plugin.SupportedProtocolVersion)
	client := &http.Client{}

	t.Run("accepts a compatible amg gateway", func(t *testing.T) {
		server := newHelloServer(t, hubHelloBody("amg", supported, "hub", "WARNING: no auth"), http.StatusOK)
		identity, err := probeGatewayHello(context.Background(), client, server.URL)
		if err != nil {
			t.Fatalf("probe failed: %v", err)
		}
		if identity.Mode != "hub" || identity.Name != "amg" {
			t.Fatalf("unexpected identity: %+v", identity)
		}
	})
	t.Run("rejects a non-amg service", func(t *testing.T) {
		server := newHelloServer(t, hubHelloBody("github", supported, "local", ""), http.StatusOK)
		if _, err := probeGatewayHello(context.Background(), client, server.URL); err == nil || !strings.Contains(err.Error(), "not an AMG gateway") {
			t.Fatalf("expected non-AMG rejection, got %v", err)
		}
	})
	t.Run("rejects a protocol mismatch", func(t *testing.T) {
		server := newHelloServer(t, hubHelloBody("amg", "99", "hub", ""), http.StatusOK)
		if _, err := probeGatewayHello(context.Background(), client, server.URL); err == nil || !strings.Contains(err.Error(), "protocol") {
			t.Fatalf("expected protocol mismatch, got %v", err)
		}
	})
	t.Run("reports a missing hello endpoint", func(t *testing.T) {
		server := httptest.NewServer(http.NotFoundHandler())
		defer server.Close()
		if _, err := probeGatewayHello(context.Background(), client, server.URL); err == nil || !strings.Contains(err.Error(), "HTTP 404") {
			t.Fatalf("expected 404 diagnosis, got %v", err)
		}
	})
	t.Run("reports an invalid hello document", func(t *testing.T) {
		server := newHelloServer(t, nil, http.StatusOK)
		if _, err := probeGatewayHello(context.Background(), client, server.URL); err == nil || !strings.Contains(err.Error(), "invalid /api/v1/hello") {
			t.Fatalf("expected decode failure, got %v", err)
		}
	})
	t.Run("reports an unreachable address with a timeout", func(t *testing.T) {
		if _, err := probeGatewayHello(context.Background(), client, "http://127.0.0.1:1"); err == nil || !strings.Contains(err.Error(), "did not answer") {
			t.Fatalf("expected unreachable diagnosis, got %v", err)
		}
	})
}

func TestGatewayWarnings(t *testing.T) {
	hub := gatewayWarnings("http://100.90.73.69:58088", GatewayIdentity{
		Mode:           "hub",
		TrustedNetwork: "WARNING: AMG is running without authentication on a non-loopback interface.",
	})
	joined := strings.Join(hub, "\n")
	if !strings.Contains(joined, "hub mode") {
		t.Fatalf("hub mode must be reported as a warning: %v", hub)
	}
	if !strings.Contains(joined, "trusted network boundary") {
		t.Fatalf("non-loopback notice must be reported as a warning: %v", hub)
	}
	localRemote := gatewayWarnings("http://100.90.73.69:58088", GatewayIdentity{Mode: "local"})
	if len(localRemote) != 1 || !strings.Contains(localRemote[0], "non-loopback") {
		t.Fatalf("local mode on a remote address must warn: %v", localRemote)
	}
	if warnings := gatewayWarnings("http://127.0.0.1:17890", GatewayIdentity{Mode: "local"}); len(warnings) != 0 {
		t.Fatalf("loopback local gateway needs no warning, got %v", warnings)
	}
}

// newRemoteSessionGateway models a Hub that already holds a session and exposes
// the routes connect verifies, with a custom hello identity.
func newRemoteSessionGateway(t *testing.T, hello map[string]any) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/hello":
			_ = json.NewEncoder(w).Encode(hello)
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/subscribers":
			_ = json.NewEncoder(w).Encode([]model.Subscriber{})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/sessions":
			_ = json.NewEncoder(w).Encode(model.Subscriber{})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/tool-schemas":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{"name": "amg_apps", "inputSchema": map[string]any{"type": "object"}},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tools/amg_apps":
			_, _ = w.Write([]byte(`[]`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	return server
}

func TestConnectAcceptsHostPortWithoutScheme(t *testing.T) {
	supported := fmt.Sprintf("%d", plugin.SupportedProtocolVersion)
	server := newRemoteSessionGateway(t, hubHelloBody("amg", supported, "hub", ""))
	hostPort := strings.TrimPrefix(server.URL, "http://")
	outFile := filepath.Join(t.TempDir(), "amg-mcp.json")

	report, err := connect(context.Background(), ConnectOptions{
		Harness:   "claude-code",
		Session:   "sess_hub_noscheme",
		Workspace: t.TempDir(),
		URL:       hostPort,
		Output:    outFile,
	})
	if err != nil {
		t.Fatalf("connect with host:port failed: %v", err)
	}
	if report.GatewayURL != server.URL {
		t.Fatalf("report gateway_url = %q, want %q", report.GatewayURL, server.URL)
	}
	cfgBytes, err := os.ReadFile(outFile)
	if err != nil {
		t.Fatalf("read config: %v", err)
	}
	var cfg mcpConfigFile
	if err := json.Unmarshal(cfgBytes, &cfg); err != nil {
		t.Fatalf("decode config: %v", err)
	}
	args := cfg.MCPServers["amg"].Args
	if len(args) < 3 || args[1] != "--url" || args[2] != server.URL {
		t.Fatalf("generated config must carry the normalized URL, got %v", args)
	}
}

func TestConnectReportsHubModeAndUntrustedNetwork(t *testing.T) {
	supported := fmt.Sprintf("%d", plugin.SupportedProtocolVersion)
	server := newRemoteSessionGateway(t, hubHelloBody("amg", supported, "hub",
		"WARNING: AMG is running without authentication on a non-loopback interface."))

	report, err := connect(context.Background(), ConnectOptions{
		Harness:   "omp",
		Session:   "sess_hub_mode",
		Workspace: t.TempDir(),
		URL:       server.URL,
		Output:    filepath.Join(t.TempDir(), "amg-mcp.json"),
	})
	if err != nil {
		t.Fatalf("connect against a hub failed: %v", err)
	}
	if report.Gateway.Mode != "hub" {
		t.Fatalf("report gateway mode = %q, want hub", report.Gateway.Mode)
	}
	joined := strings.Join(report.Warnings, "\n")
	if !strings.Contains(joined, "hub mode") || !strings.Contains(joined, "trusted network boundary") {
		t.Fatalf("hub deployment facts must be reported as warnings: %v", report.Warnings)
	}
}

func TestConnectRejectsNonAmgGateway(t *testing.T) {
	supported := fmt.Sprintf("%d", plugin.SupportedProtocolVersion)
	server := newHelloServer(t, hubHelloBody("github", supported, "hub", ""), http.StatusOK)
	report, err := connect(context.Background(), ConnectOptions{
		Harness:   "claude-code",
		Session:   "sess_wrong_gateway",
		Workspace: t.TempDir(),
		URL:       server.URL,
		Output:    filepath.Join(t.TempDir(), "amg-mcp.json"),
	})
	if err == nil || !strings.Contains(err.Error(), "not an AMG gateway") {
		t.Fatalf("expected non-AMG rejection, got %v", err)
	}
	if report == nil || !strings.Contains(report.Binding, "failed (stage: connection)") {
		t.Fatalf("failure must be reported at the connection stage, got %+v", report)
	}
	if len(report.Missing) == 0 {
		t.Fatalf("failure must list the missing gateway identity")
	}
}

func TestConnectRejectsProtocolMismatch(t *testing.T) {
	server := newHelloServer(t, hubHelloBody("amg", "99", "hub", ""), http.StatusOK)
	_, err := connect(context.Background(), ConnectOptions{
		Harness:   "claude-code",
		Session:   "sess_protocol_mismatch",
		Workspace: t.TempDir(),
		URL:       server.URL,
		Output:    filepath.Join(t.TempDir(), "amg-mcp.json"),
	})
	if err == nil || !strings.Contains(err.Error(), "protocol") {
		t.Fatalf("expected protocol mismatch, got %v", err)
	}
}

func TestConnectRejectsCredentialsInURL(t *testing.T) {
	_, err := connect(context.Background(), ConnectOptions{
		Harness:   "claude-code",
		Session:   "sess_creds_url",
		Workspace: t.TempDir(),
		URL:       "http://user:pass@127.0.0.1:17890",
		Output:    filepath.Join(t.TempDir(), "amg-mcp.json"),
	})
	if err == nil || !strings.Contains(err.Error(), "credentials in a URL are not supported") {
		t.Fatalf("expected credential rejection, got %v", err)
	}
	if strings.Contains(err.Error(), "pass") {
		t.Fatalf("error must not echo the credential: %v", err)
	}
}

// TestConnectURLRejectionKeepsSecretsOutOfOutput pins the consumer contract of
// amg connect: a URL rejected at validation appears in neither the JSON report
// printed to stdout nor the returned error, the gateway sees no request, and no
// MCP configuration is written. The report may name only the parsed host, or
// [redacted-url] when no host can be proven.
func TestConnectURLRejectionKeepsSecretsOutOfOutput(t *testing.T) {
	// userinfoSecret stays inside the characters net/url accepts in userinfo so
	// the credential is parsed and then rejected, not masked as an unparseable
	// URL; secret exercises query and fragment paths, and braces make url.Parse
	// itself fail, which is the nested-error leak the report must swallow too.
	const secret = "{{SECRET_fac36_zz9}}"
	const userinfoSecret = "s3cr3t-fac36"

	var requests int32
	server := httptest.NewServer(withGatewayHello(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&requests, 1)
		http.NotFound(w, r)
	})))
	t.Cleanup(server.Close)
	hostPort := strings.TrimPrefix(server.URL, "http://")

	for _, tc := range []struct {
		name       string
		url        string
		secret     string
		wantReport string
	}{
		{name: "userinfo", url: "http://user:" + userinfoSecret + "@" + hostPort, secret: userinfoSecret, wantReport: hostPort},
		{name: "userinfo with raw at", url: "http://user:p@ss@" + userinfoSecret + "@" + hostPort, secret: userinfoSecret, wantReport: hostPort},
		{name: "userinfo url.Parse rejects", url: "http://user:" + secret + "@" + hostPort, secret: secret, wantReport: "[redacted-url]"},
		{name: "userinfo with bad port", url: "http://user:" + userinfoSecret + "@127.0.0.1:notaport", secret: userinfoSecret, wantReport: "[redacted-url]"},
		{name: "query token", url: server.URL + "/?token=" + secret, secret: secret, wantReport: hostPort},
		{name: "fragment", url: server.URL + "/#" + secret, secret: secret, wantReport: hostPort},
		{name: "invalid percent escape", url: server.URL + "/%zz", wantReport: "[redacted-url]"},
		{name: "invalid percent escape with userinfo", url: "http://user:" + userinfoSecret + "@" + hostPort + "/%zz", secret: userinfoSecret, wantReport: "[redacted-url]"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			atomic.StoreInt32(&requests, 0)
			outFile := filepath.Join(t.TempDir(), "amg-mcp.json")
			report, err := connect(context.Background(), ConnectOptions{
				Harness:   "claude-code",
				Session:   "sess_url_secret",
				Workspace: t.TempDir(),
				URL:       tc.url,
				Output:    outFile,
			})
			if err == nil {
				t.Fatalf("connect(%q) must be rejected", tc.url)
			}
			if report == nil || !strings.Contains(report.Binding, "failed (stage: validation)") {
				t.Fatalf("failure must be reported at the validation stage, got %+v", report)
			}
			b, marshalErr := json.MarshalIndent(report, "", "  ")
			if marshalErr != nil {
				t.Fatalf("marshal report: %v", marshalErr)
			}
			for _, out := range []string{string(b), err.Error()} {
				if tc.secret != "" && strings.Contains(out, tc.secret) {
					t.Fatalf("consumer output must not echo the secret: %s", out)
				}
			}
			if !strings.Contains(string(b), tc.wantReport) {
				t.Fatalf("report must describe the URL as %q, got %s", tc.wantReport, b)
			}
			if n := atomic.LoadInt32(&requests); n != 0 {
				t.Fatalf("rejected URL must send no request, spy saw %d", n)
			}
			if _, statErr := os.Stat(outFile); statErr == nil {
				t.Fatalf("rejected URL must not write %s", outFile)
			}
		})
	}
}
