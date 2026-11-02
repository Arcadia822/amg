package clientconfig

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func saveBinding(t *testing.T, path, url, token string) {
	t.Helper()
	cfg := &Config{
		Schema:     Schema,
		GatewayURL: url,
		TokenFile:  token,
		VerifiedAt: time.Now().UTC(),
		Gateway:    Gateway{Name: "amg", Version: "test", Protocol: "1"},
	}
	if err := Save(path, cfg); err != nil {
		t.Fatalf("failed to save the binding: %v", err)
	}
}

// TestPathPrecedence pins the binding file location: an explicit path, then
// AMG_CLIENT_CONFIG, then the home default.
func TestPathPrecedence(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("AMG_CLIENT_CONFIG", "")

	if got, want := Path(""), filepath.Join(home, ".amg", "client.json"); got != want {
		t.Errorf("Path(\"\") = %q, want %q", got, want)
	}
	envPath := filepath.Join(t.TempDir(), "env.json")
	t.Setenv("AMG_CLIENT_CONFIG", envPath)
	if got := Path(""); got != envPath {
		t.Errorf("Path(\"\") with AMG_CLIENT_CONFIG = %q, want %q", got, envPath)
	}
	explicit := filepath.Join(t.TempDir(), "explicit.json")
	if got := Path(explicit); got != explicit {
		t.Errorf("Path(explicit) = %q, want %q", got, explicit)
	}
}

// TestResolveURLPrecedence proves the documented order: flag, environment,
// persisted binding, loopback default.
func TestResolveURLPrecedence(t *testing.T) {
	binding := filepath.Join(t.TempDir(), "client.json")
	t.Setenv("AMG_CLIENT_CONFIG", binding)
	t.Setenv("AMG_URL", "")
	saveBinding(t, binding, "http://client:17890", "")

	if got, source, err := ResolveURL("http://flag:17890"); err != nil || got != "http://flag:17890" || source != "flag" {
		t.Errorf("explicit URL = %q (%s), err=%v", got, source, err)
	}
	t.Setenv("AMG_URL", "http://env:17890")
	if got, source, err := ResolveURL(""); err != nil || got != "http://env:17890" || source != "env" {
		t.Errorf("environment URL = %q (%s), err=%v", got, source, err)
	}
	t.Setenv("AMG_URL", "")
	if got, source, err := ResolveURL(""); err != nil || got != "http://client:17890" || source != "client" {
		t.Errorf("binding URL = %q (%s), err=%v", got, source, err)
	}
	if err := os.Remove(binding); err != nil {
		t.Fatal(err)
	}
	if got, source, err := ResolveURL(""); err != nil || got != "http://127.0.0.1:17890" || source != "default" {
		t.Errorf("default URL = %q (%s), err=%v", got, source, err)
	}
}

// TestResolveTokenPrecedence proves the credential order and that a persisted
// token is offered only to the gateway it was saved for.
func TestResolveTokenPrecedence(t *testing.T) {
	binding := filepath.Join(t.TempDir(), "client.json")
	t.Setenv("AMG_CLIENT_CONFIG", binding)
	t.Setenv("AMG_TOKEN_FILE", "")
	saveBinding(t, binding, "http://client:17890", "/tmp/client-token")

	if got, source, err := ResolveTokenFor("http://client:17890", "/tmp/flag-token"); err != nil || got != "/tmp/flag-token" || source != "flag" {
		t.Errorf("explicit token = %q (%s), err=%v", got, source, err)
	}
	t.Setenv("AMG_TOKEN_FILE", "/tmp/env-token")
	if got, source, err := ResolveTokenFor("http://other:17890", ""); err != nil || got != "/tmp/env-token" || source != "env" {
		t.Errorf("environment token = %q (%s), err=%v", got, source, err)
	}
	t.Setenv("AMG_TOKEN_FILE", "")
	if got, source, err := ResolveTokenFor("http://client:17890", ""); err != nil || got != "/tmp/client-token" || source != "client" {
		t.Errorf("binding token = %q (%s), err=%v", got, source, err)
	}
	if got, source, err := ResolveTokenFor("client:17890", ""); err != nil || got != "/tmp/client-token" || source != "client" {
		t.Errorf("binding token for the host:port spelling = %q (%s), err=%v", got, source, err)
	}
	if got, source, err := ResolveTokenFor("http://other:17890", ""); err != nil || got != "" || source != "none" {
		t.Errorf("another gateway inherited the binding token = %q (%s), err=%v", got, source, err)
	}
	saveBinding(t, binding, "http://client:17890", "")
	if got, source, err := ResolveTokenFor("http://client:17890", ""); err != nil || got != "" || source != "none" {
		t.Errorf("missing token = %q (%s), err=%v", got, source, err)
	}
}

// TestSaveIsIdempotentAndValidated proves a repeated identical save leaves the
// file byte for byte, and that a document AMG cannot trust is an error.
func TestSaveIsIdempotentAndValidated(t *testing.T) {
	path := filepath.Join(t.TempDir(), "client.json")
	saveBinding(t, path, "http://127.0.0.1:17890", "")
	first, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("binding mode = %04o, want 0600", info.Mode().Perm())
	}
	saveBinding(t, path, "http://127.0.0.1:17890", "")
	second, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(first) != string(second) {
		t.Errorf("an identical save rewrote the binding:\n%s\n%s", first, second)
	}

	if cfg, err := Load(filepath.Join(t.TempDir(), "missing.json")); err != nil || cfg != nil {
		t.Errorf("missing binding = %v, %v; want nil, nil", cfg, err)
	}
	if err := os.WriteFile(path, []byte(`{"schema":"amg.client.v2","url":"http://x"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(path); err == nil || !strings.Contains(err.Error(), "schema") {
		t.Errorf("alien schema error = %v, want a schema error", err)
	}
	if err := os.WriteFile(path, []byte(`{"schema":"amg.client.v1"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(path); err == nil || !strings.Contains(err.Error(), "url") {
		t.Errorf("binding without a url error = %v, want a url error", err)
	}
}
