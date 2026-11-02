package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestSetupNormalizesHostPortGatewayURL proves the address the help documents
// (host:port) reaches every installed artifact in the form an HTTP client can
// use. A short spelling used to be written verbatim, and the generated bridge
// then answered every tools/list call with "unknown url type".
func TestSetupNormalizesHostPortGatewayURL(t *testing.T) {
	root := t.TempDir()
	t.Setenv("AMG_URL", "")
	t.Setenv("AMG_TOKEN_FILE", "")
	t.Setenv("AMG_CLIENT_CONFIG", filepath.Join(root, "client.json"))
	code, err := runSetup([]string{
		"codex", "--json", "--no-prompt",
		"--config-root", filepath.Join(root, "codex"),
		"--state-dir", filepath.Join(root, "state"),
		"--url", "127.0.0.1:1",
	})
	if err != nil || code != 0 {
		t.Fatalf("runSetup failed: code=%d err=%v", code, err)
	}
	bridge, readErr := os.ReadFile(filepath.Join(root, "codex", "amg", "amg_mcp_bridge.py"))
	if readErr != nil {
		t.Fatal(readErr)
	}
	if !strings.Contains(string(bridge), `AMG_MCP_URL = "http://127.0.0.1:1"`) {
		t.Fatalf("bridge carries no normalized gateway:\n%s", bridge)
	}
}

// TestBrokenBindingStillDiagnosed proves an unreadable persisted binding no
// longer aborts the command that was asked to diagnose it: the binding check
// names the cause, and the caller-supplied gateway still resolves.
func TestBrokenBindingStillDiagnosed(t *testing.T) {
	binding := filepath.Join(t.TempDir(), "client.json")
	if err := os.WriteFile(binding, []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AMG_CLIENT_CONFIG", binding)
	t.Setenv("AMG_URL", "")
	t.Setenv("AMG_TOKEN_FILE", "")

	if _, _, err := resolveGatewayCredential("http://127.0.0.1:17890", ""); err != nil {
		t.Fatalf("an explicit gateway was blocked by a broken binding: %v", err)
	}
	check := clientBindingCheck()
	if check.Status != statusFail || check.Code != "client.binding_invalid" {
		t.Fatalf("binding check = %s/%s, want a failure naming binding_invalid", check.Status, check.Code)
	}
}
