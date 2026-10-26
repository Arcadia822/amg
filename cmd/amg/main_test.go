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

	"github.com/arcadia/amg/internal/api"
)

// TestManagementKeyCommandPrintsPrivateKey verifies the one human command that may
// print the operator credential: it prints exactly the value stored in the gateway
// data directory with 0600 permissions.
func TestManagementKeyCommandPrintsPrivateKey(t *testing.T) {
	dataDir := t.TempDir()

	out := captureStdout(t, func() {
		if err := run([]string{"management", "key", "--data-dir", dataDir}); err != nil {
			t.Fatalf("management key failed: %v", err)
		}
	})

	printed := strings.TrimSpace(out)
	if printed == "" {
		t.Fatalf("management key printed nothing")
	}
	info, err := os.Stat(filepath.Join(dataDir, api.ManagementKeyFileName))
	if err != nil {
		t.Fatalf("management key file is missing: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0600 {
		t.Fatalf("expected 0600, got %o", perm)
	}
	key, err := api.LoadManagementKey(dataDir)
	if err != nil {
		t.Fatalf("failed to load the key back: %v", err)
	}
	if printed != key {
		t.Fatalf("printed %q, want the stored key", printed)
	}

	// A second invocation is stable and needs no write.
	if again := strings.TrimSpace(captureStdout(t, func() {
		if err := run([]string{"management", "key", "--data-dir", dataDir}); err != nil {
			t.Fatalf("second management key failed: %v", err)
		}
	})); again != printed {
		t.Fatalf("expected a stable key, got %q then %q", printed, again)
	}
}

// TestToolCommandSendsConfiguredCredential verifies the CLI reads its credential from
// the private token file (or AMG_TOKEN_FILE), sends it as a standard Authorization
// header alongside the explicit Session header, and never prints the value.
func TestToolCommandSendsConfiguredCredential(t *testing.T) {
	const token = "receiver-token-value"
	var gotAuth, gotSession, gotPath string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotSession = r.Header.Get("X-AMG-Session-ID")
		gotPath = r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	defer server.Close()

	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte(token+"\n"), 0600); err != nil {
		t.Fatalf("failed to write the token file: %v", err)
	}
	t.Setenv("AMG_URL", server.URL)
	t.Setenv("AMG_SESSION_ID", "sess_cli")

	out := captureStdout(t, func() {
		if err := run([]string{"tool", "amg_apps", "--token-file", tokenFile}); err != nil {
			t.Fatalf("tool call failed: %v", err)
		}
	})

	if gotPath != "/api/v1/tools/amg_apps" {
		t.Fatalf("unexpected request path %q", gotPath)
	}
	if gotAuth != "Bearer "+token {
		t.Fatalf("expected the configured bearer credential, got %q", gotAuth)
	}
	if gotSession != "sess_cli" {
		t.Fatalf("expected the explicit session header, got %q", gotSession)
	}
	if strings.Contains(out, token) {
		t.Fatalf("the CLI must never print the credential, got %q", out)
	}

	// The environment default names the same file.
	t.Setenv("AMG_TOKEN_FILE", tokenFile)
	gotAuth = ""
	if err := run([]string{"tool", "amg_apps"}); err != nil {
		t.Fatalf("tool call via AMG_TOKEN_FILE failed: %v", err)
	}
	if gotAuth != "Bearer "+token {
		t.Fatalf("expected AMG_TOKEN_FILE to supply the credential, got %q", gotAuth)
	}
}

// TestToolCommandRejectsMissingTokenFile verifies a named credential file that cannot
// be read is an error instead of a silently unauthenticated request.
func TestToolCommandRejectsMissingTokenFile(t *testing.T) {
	t.Setenv("AMG_URL", "http://127.0.0.1:1")
	err := run([]string{"tool", "amg_apps", "--token-file", filepath.Join(t.TempDir(), "absent")})
	if err == nil || !strings.Contains(err.Error(), "token file") {
		t.Fatalf("expected a token file error, got %v", err)
	}
}

// TestRunRejectsUnknownCommand keeps the CLI honest about its surface.
func TestRunRejectsUnknownCommand(t *testing.T) {
	if err := run([]string{"launch"}); err == nil {
		t.Fatalf("expected an unknown command to be refused")
	}
}

// TestPluginConfigAcceptsBothShapes verifies a configured plugin entry works as a bare
// path (the historical shape) and as an object that also states whether it is enabled.
func TestPluginConfigAcceptsBothShapes(t *testing.T) {
	var cfg configuration
	raw := `{"plugins":["a/plugin.json",{"path":"b/plugin.json","enabled":false},{"path":"c/plugin.json","enabled":true}]}`
	if err := json.Unmarshal([]byte(raw), &cfg); err != nil {
		t.Fatalf("failed to decode the configuration: %v", err)
	}
	if len(cfg.Plugins) != 3 {
		t.Fatalf("expected 3 plugin entries, got %d", len(cfg.Plugins))
	}
	if cfg.Plugins[0].Path != "a/plugin.json" || cfg.Plugins[0].Enabled != nil {
		t.Fatalf("unexpected bare entry %+v", cfg.Plugins[0])
	}
	if cfg.Plugins[1].Path != "b/plugin.json" || cfg.Plugins[1].Enabled == nil || *cfg.Plugins[1].Enabled {
		t.Fatalf("unexpected disabled entry %+v", cfg.Plugins[1])
	}
	if cfg.Plugins[2].Enabled == nil || !*cfg.Plugins[2].Enabled {
		t.Fatalf("unexpected enabled entry %+v", cfg.Plugins[2])
	}
}

// TestResolvePluginPathUsesTheDocumentedOrder verifies the documented convention: an
// absolute path is preserved, a path that exists from the working directory is used as
// written, and a path that only exists next to the configuration file is joined to it.
func TestResolvePluginPathUsesTheDocumentedOrder(t *testing.T) {
	dir := t.TempDir()
	configPath := filepath.Join(dir, "amg.json")
	if err := os.WriteFile(configPath, []byte(`{}`), 0600); err != nil {
		t.Fatalf("failed to write the configuration: %v", err)
	}
	beside := filepath.Join(dir, "plugins", "demo", "plugin.json")
	if err := os.MkdirAll(filepath.Dir(beside), 0700); err != nil {
		t.Fatalf("failed to create the plugin directory: %v", err)
	}
	if err := os.WriteFile(beside, []byte(`{"id":"demo"}`), 0600); err != nil {
		t.Fatalf("failed to write the manifest: %v", err)
	}

	if got := resolvePluginPath(configPath, beside); got != beside {
		t.Fatalf("an absolute path must be preserved, got %q", got)
	}

	work := t.TempDir()
	cwd, err := os.Getwd()
	if err != nil {
		t.Fatalf("failed to read the working directory: %v", err)
	}
	if err := os.Chdir(work); err != nil {
		t.Fatalf("failed to change directory: %v", err)
	}
	t.Cleanup(func() { _ = os.Chdir(cwd) })

	rel := filepath.Join("plugins", "demo", "plugin.json")
	if got := resolvePluginPath(configPath, rel); got != filepath.Join(dir, rel) {
		t.Fatalf("expected the path beside the configuration file, got %q", got)
	}

	// A dependency resolved from the working directory wins over the configuration
	// directory, which is the documented repository-relative convention.
	if err := os.MkdirAll(filepath.Join(work, "plugins", "demo"), 0700); err != nil {
		t.Fatalf("failed to create the working-directory plugin dir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(work, rel), []byte(`{"id":"demo"}`), 0600); err != nil {
		t.Fatalf("failed to write the working-directory manifest: %v", err)
	}
	if got := resolvePluginPath(configPath, rel); got != rel {
		t.Fatalf("expected the working-directory path, got %q", got)
	}

	if got := resolvePluginPath(configPath, "nowhere/plugin.json"); got != "nowhere/plugin.json" {
		t.Fatalf("an unresolvable path must be returned unchanged, got %q", got)
	}
}

// captureStdout runs fn with stdout redirected and returns what it printed.
func captureStdout(t *testing.T, fn func()) string {
	t.Helper()
	read, write, err := os.Pipe()
	if err != nil {
		t.Fatalf("failed to create a pipe: %v", err)
	}
	saved := os.Stdout
	os.Stdout = write
	defer func() { os.Stdout = saved }()

	fn()

	if err := write.Close(); err != nil {
		t.Fatalf("failed to close the pipe: %v", err)
	}
	out, err := io.ReadAll(read)
	if err != nil {
		t.Fatalf("failed to read the captured output: %v", err)
	}
	if err := read.Close(); err != nil {
		t.Fatalf("failed to close the read end: %v", err)
	}
	return string(out)
}

// TestConfigurationRefusesNullSubscriptionLifecycle pins the configuration entry
// against the tool surface: an explicit null once or deadline is a stated invalid
// value, not an omitted one, so a configuration file cannot silently fall back to
// the default at startup, and the server-owned status stays refused as an unknown
// field.
func TestConfigurationRefusesNullSubscriptionLifecycle(t *testing.T) {
	for _, tc := range []struct{ name, raw, want string }{
		{
			"null once",
			`{"subscriptions":[{"id":"s1","mode":"in-session","owner_id":"sess","app":"github","once":null}]}`,
			"once must be a boolean",
		},
		{
			"null deadline",
			`{"subscriptions":[{"id":"s1","mode":"in-session","owner_id":"sess","app":"github","deadline":null}]}`,
			"deadline must be an RFC3339 timestamp",
		},
		{
			"case-variant null once",
			`{"subscriptions":[{"id":"s1","mode":"in-session","owner_id":"sess","app":"github","Once":null}]}`,
			"once must be a boolean",
		},
		{
			"empty deadline",
			`{"subscriptions":[{"id":"s1","mode":"in-session","owner_id":"sess","app":"github","deadline":""}]}`,
			"omit the field",
		},
		{
			"server-owned status",
			`{"subscriptions":[{"id":"s1","mode":"in-session","owner_id":"sess","app":"github","status":"active"}]}`,
			"unknown field",
		},
	} {
		var cfg configuration
		if err := json.Unmarshal([]byte(tc.raw), &cfg); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("the configuration entry must refuse %s with %q, got %v", tc.name, tc.want, err)
		}
	}
}
