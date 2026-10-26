package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestVaultListAcceptsSingleAppArgument is the CLI regression: `vault list APP` takes
// exactly one positional and must reach the management route instead of failing the
// two-argument check meant for the value commands.
func TestVaultListAcceptsSingleAppArgument(t *testing.T) {
	var gotMethod, gotPath string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod, gotPath = r.Method, r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `[{"app":"feishu","name":"app_secret","kind":"credential"}]`)
	}))
	defer server.Close()

	out := captureStdout(t, func() {
		if err := runVault([]string{"list", "feishu", "--url", server.URL}); err != nil {
			t.Fatalf("vault list APP: %v", err)
		}
	})
	if gotMethod != http.MethodGet || gotPath != "/api/v1/apps/feishu/vault" {
		t.Fatalf("vault list sent %s %s", gotMethod, gotPath)
	}
	if !strings.Contains(out, "app_secret") {
		t.Fatalf("vault list printed %q", out)
	}
}

// TestVaultActionsValidateTheirOwnArguments verifies each action names the positionals
// it needs, so a missing or extra argument is refused before any request is sent.
func TestVaultActionsValidateTheirOwnArguments(t *testing.T) {
	for _, args := range [][]string{
		{"list"},
		{"list", "feishu", "extra"},
		{"put", "feishu"},
		{"revoke", "feishu"},
		{"reveal", "feishu"},
		{"reveal", "feishu", "app_secret", "extra"},
	} {
		if err := runVault(args); err == nil {
			t.Errorf("vault %v was accepted without its required arguments", args)
		}
	}
}

// TestServeReportsCorruptPluginStateInsteadOfPanicking verifies the startup refusal: a
// plugins.json this build cannot parse returns the registry's own error. The nil
// registry must never reach Core, the App wiring or the deferred Close.
func TestServeReportsCorruptPluginStateInsteadOfPanicking(t *testing.T) {
	dataDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dataDir, "plugins.json"), []byte("{this is not json"), 0o644); err != nil {
		t.Fatalf("seed corrupt plugin state: %v", err)
	}
	err := serve([]string{"--data-dir", dataDir, "--listen", "127.0.0.1:0"})
	if err == nil {
		t.Fatalf("serve accepted an unparseable plugins.json")
	}
	if !strings.Contains(err.Error(), "init plugin registry") || !strings.Contains(err.Error(), "plugin state") {
		t.Fatalf("serve returned %v; want the registry's own parse error", err)
	}
}
