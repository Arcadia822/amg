package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/arcadia/amg/internal/clientconfig"
)

func writeAmgToolCatalog(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode([]map[string]any{
		{"name": "amg_apps", "description": "apps", "inputSchema": map[string]any{"type": "object"}},
	})
}

// TestConnectBindingPersistsWithoutRegisteringSession proves `amg connect URL`
// verifies the gateway and writes only the client binding: no session
// registration and no subscriber read, and a repeat leaves the bytes alone.
func TestConnectBindingPersistsWithoutRegisteringSession(t *testing.T) {
	clientPath := filepath.Join(t.TempDir(), "client.json")
	t.Setenv("AMG_CLIENT_CONFIG", clientPath)
	t.Setenv("AMG_TOKEN_FILE", "")

	var sessionHits, subscriberHits atomic.Int32
	server := httptest.NewServer(withGatewayHello(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/tool-schemas":
			writeAmgToolCatalog(w)
		case strings.HasPrefix(r.URL.Path, "/api/v1/sessions"):
			sessionHits.Add(1)
			http.NotFound(w, r)
		case strings.HasPrefix(r.URL.Path, "/api/v1/subscribers"):
			subscriberHits.Add(1)
			http.NotFound(w, r)
		default:
			http.NotFound(w, r)
		}
	})))
	defer server.Close()

	out := captureStdout(t, func() {
		if err := run([]string{"connect", server.URL, "--json"}); err != nil {
			t.Fatalf("persistent connect failed: %v", err)
		}
	})
	var report ConnectBindingReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatalf("connect output is not a binding report: %v\n%s", err, out)
	}
	if report.Status != "connected" || report.GatewayURL != server.URL || report.Schema != "amg.connect.v1" {
		t.Fatalf("unexpected binding report: %+v", report)
	}
	if sessionHits.Load() != 0 {
		t.Errorf("persistent connect registered a session")
	}
	if subscriberHits.Load() != 0 {
		t.Errorf("persistent connect read the subscriber list")
	}

	info, err := os.Stat(clientPath)
	if err != nil {
		t.Fatalf("client binding was not written: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("binding mode = %04o, want 0600", info.Mode().Perm())
	}
	cfg, err := clientconfig.Load(clientPath)
	if err != nil || cfg == nil {
		t.Fatalf("binding is not loadable: %v", err)
	}
	if cfg.GatewayURL != server.URL || cfg.Gateway.Name != "amg" || cfg.VerifiedAt.IsZero() {
		t.Errorf("unexpected binding contents: %+v", cfg)
	}

	first, err := os.ReadFile(clientPath)
	if err != nil {
		t.Fatal(err)
	}
	captureStdout(t, func() {
		if err := run([]string{"connect", server.URL, "--json"}); err != nil {
			t.Fatalf("repeated connect failed: %v", err)
		}
	})
	second, err := os.ReadFile(clientPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(first) != string(second) {
		t.Errorf("repeated connect rewrote the binding:\n%s\n%s", first, second)
	}
	if sessionHits.Load() != 0 || subscriberHits.Load() != 0 {
		t.Errorf("repeated connect touched session state: sessions=%d subscribers=%d", sessionHits.Load(), subscriberHits.Load())
	}
}

// TestConnectBindingFailureWritesNothing proves an unusable gateway never
// leaves a binding or a directory behind.
func TestConnectBindingFailureWritesNothing(t *testing.T) {
	for _, tc := range []struct {
		name    string
		handler http.HandlerFunc
	}{
		{"empty tool catalog", func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.WriteString(w, "[]")
		}},
		{"catalog without amg_apps", func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.WriteString(w, `[{"name":"other"}]`)
		}},
		{"tool catalog error", func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "catalog unavailable", http.StatusBadGateway)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clientPath := filepath.Join(t.TempDir(), "nested", "client.json")
			t.Setenv("AMG_CLIENT_CONFIG", clientPath)
			t.Setenv("AMG_TOKEN_FILE", "")
			server := httptest.NewServer(withGatewayHello(tc.handler))
			defer server.Close()

			captureStdout(t, func() {
				if err := run([]string{"connect", server.URL, "--json"}); err == nil {
					t.Fatalf("connect accepted an unusable gateway")
				}
			})
			if _, err := os.Stat(clientPath); !os.IsNotExist(err) {
				t.Errorf("failed connect left a binding, stat err=%v", err)
			}
			if _, err := os.Stat(filepath.Dir(clientPath)); !os.IsNotExist(err) {
				t.Errorf("failed connect created the binding directory, stat err=%v", err)
			}
		})
	}
}

// TestConnectBindingTokenPrecedence proves --token-file wins over
// AMG_TOKEN_FILE and the persisted binding, and that the file must be readable
// and non-empty before anything is written.
func TestConnectBindingTokenPrecedence(t *testing.T) {
	dir := t.TempDir()
	bindingPath := filepath.Join(dir, "client.json")
	configured := filepath.Join(dir, "configured-token")
	envToken := filepath.Join(dir, "env-token")
	flagToken := filepath.Join(dir, "flag-token")
	for _, path := range []string{configured, envToken, flagToken} {
		if err := os.WriteFile(path, []byte("token-"+filepath.Base(path)), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("AMG_CLIENT_CONFIG", bindingPath)
	t.Setenv("AMG_TOKEN_FILE", "")

	var gotAuth atomic.Value
	authHeader := func() string {
		value, _ := gotAuth.Load().(string)
		return value
	}
	server := httptest.NewServer(withGatewayHello(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/tool-schemas" {
			http.NotFound(w, r)
			return
		}
		gotAuth.Store(r.Header.Get("Authorization"))
		writeAmgToolCatalog(w)
	})))
	defer server.Close()

	// The persisted credential belongs to this exact gateway.
	if err := clientconfig.Save(bindingPath, &clientconfig.Config{
		Schema:     clientconfig.Schema,
		GatewayURL: server.URL,
		TokenFile:  configured,
		Gateway:    clientconfig.Gateway{Name: "amg"},
	}); err != nil {
		t.Fatal(err)
	}

	// No flag and no environment: the persisted binding supplies the token.
	captureStdout(t, func() {
		if err := run([]string{"connect", server.URL, "--json"}); err != nil {
			t.Fatalf("connect with the persisted token failed: %v", err)
		}
	})
	if authHeader() != "Bearer token-configured-token" {
		t.Errorf("persisted token sent %q, want the persisted token", authHeader())
	}

	t.Setenv("AMG_TOKEN_FILE", envToken)
	captureStdout(t, func() {
		if err := run([]string{"connect", server.URL, "--json"}); err != nil {
			t.Fatalf("connect with an environment token failed: %v", err)
		}
	})
	if authHeader() != "Bearer token-env-token" {
		t.Errorf("environment token sent %q, want the environment token", authHeader())
	}

	captureStdout(t, func() {
		if err := run([]string{"connect", server.URL, "--token-file", flagToken, "--json"}); err != nil {
			t.Fatalf("connect with an explicit token failed: %v", err)
		}
	})
	if authHeader() != "Bearer token-flag-token" {
		t.Errorf("explicit token sent %q, want the flag token", authHeader())
	}

	empty := filepath.Join(dir, "empty-token")
	if err := os.WriteFile(empty, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	captureStdout(t, func() {
		if err := run([]string{"connect", server.URL, "--token-file", empty, "--json"}); err == nil {
			t.Fatalf("connect accepted an empty token file")
		}
	})
}

// TestConnectBindingDoesNotLeakAnotherGatewaysToken proves a token saved for
// gateway A is never offered to gateway B when the user connects elsewhere
// without an explicit credential.
func TestConnectBindingDoesNotLeakAnotherGatewaysToken(t *testing.T) {
	bindingPath := filepath.Join(t.TempDir(), "client.json")
	t.Setenv("AMG_CLIENT_CONFIG", bindingPath)
	t.Setenv("AMG_TOKEN_FILE", "")
	tokenA := filepath.Join(t.TempDir(), "token-a")
	if err := os.WriteFile(tokenA, []byte("token-a"), 0o600); err != nil {
		t.Fatal(err)
	}

	var authA, authB atomic.Value
	newGateway := func(slot *atomic.Value) *httptest.Server {
		return httptest.NewServer(withGatewayHello(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/api/v1/tool-schemas" {
				http.NotFound(w, r)
				return
			}
			slot.Store(r.Header.Get("Authorization"))
			writeAmgToolCatalog(w)
		})))
	}
	serverA := newGateway(&authA)
	defer serverA.Close()
	serverB := newGateway(&authB)
	defer serverB.Close()

	captureStdout(t, func() {
		if err := run([]string{"connect", serverA.URL, "--token-file", tokenA, "--json"}); err != nil {
			t.Fatalf("connect to gateway A failed: %v", err)
		}
	})
	gotA, _ := authA.Load().(string)
	if gotA != "Bearer token-a" {
		t.Fatalf("gateway A received %q, want its own token", gotA)
	}

	captureStdout(t, func() {
		if err := run([]string{"connect", serverB.URL, "--json"}); err != nil {
			t.Fatalf("connect to gateway B failed: %v", err)
		}
	})
	gotB, _ := authB.Load().(string)
	if gotB != "" {
		t.Errorf("gateway B received gateway A's credential %q", gotB)
	}
	cfg, err := clientconfig.Load(bindingPath)
	if err != nil || cfg == nil {
		t.Fatalf("binding after switching gateways = %v, %v", cfg, err)
	}
	if cfg.GatewayURL != serverB.URL || cfg.TokenFile != "" {
		t.Errorf("binding kept a foreign credential: %+v", cfg)
	}
}
