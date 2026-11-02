package clientconfig

import (
	"os"
	"path/filepath"
	"testing"
)

// TestBrokenBindingDoesNotBlockExplicitGateway proves a binding this process
// cannot parse only removes the persisted credential: the caller's already
// chosen gateway still resolves, so connect and doctor stay usable.
func TestBrokenBindingDoesNotBlockExplicitGateway(t *testing.T) {
	binding := filepath.Join(t.TempDir(), "client.json")
	if err := os.WriteFile(binding, []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AMG_CLIENT_CONFIG", binding)
	t.Setenv("AMG_URL", "")
	t.Setenv("AMG_TOKEN_FILE", "")

	if got, source, err := ResolveURL("http://127.0.0.1:17890"); err != nil || got != "http://127.0.0.1:17890" || source != "flag" {
		t.Fatalf("ResolveURL with an explicit gateway = %q/%q/%v", got, source, err)
	}
	path, source, err := ResolveTokenFor("http://127.0.0.1:17890", "")
	if err != nil {
		t.Fatalf("a broken binding failed token resolution: %v", err)
	}
	if path != "" || source != "invalid" {
		t.Fatalf("broken binding resolved token %q/%q, want empty/invalid", path, source)
	}
}
