package host

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/arcadia/amg/pkg/model"
)

func TestNormalizeHubURL(t *testing.T) {
	cases := []struct {
		in      string
		want    string
		wantErr bool
	}{
		{in: "http://127.0.0.1:17890", want: "http://127.0.0.1:17890"},
		{in: "http://127.0.0.1:17890/", want: "http://127.0.0.1:17890"},
		{in: "https://hub.example.com", want: "https://hub.example.com"},
		{in: "", wantErr: true},
		{in: "ftp://invalid", wantErr: true},
		{in: "http://user:pass@127.0.0.1:17890", wantErr: true},
		{in: "http://", wantErr: true},
	}
	for _, tc := range cases {
		got, err := NormalizeHubURL(tc.in)
		if tc.wantErr && err == nil {
			t.Errorf("NormalizeHubURL(%q): expected error", tc.in)
		} else if !tc.wantErr && err != nil {
			t.Errorf("NormalizeHubURL(%q): unexpected error: %v", tc.in, err)
		} else if !tc.wantErr && got != tc.want {
			t.Errorf("NormalizeHubURL(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestIsLoopbackHub(t *testing.T) {
	if !IsLoopbackHub("http://127.0.0.1:17890") {
		t.Error("127.0.0.1 must be recognized as loopback")
	}
	if !IsLoopbackHub("http://localhost:17890") {
		t.Error("localhost must be recognized as loopback")
	}
	if IsLoopbackHub("http://192.168.1.5:17890") {
		t.Error("LAN IP must not be loopback")
	}
	if IsLoopbackHub("https://hub.tailnet.ts.net") {
		t.Error("Tailnet URL must not be loopback")
	}
}

func TestLoadConfigPermGateAndValidation(t *testing.T) {
	dir := t.TempDir()
	configPath := filepath.Join(dir, "host.json")

	cfg := Config{
		HubURL:         "http://127.0.0.1:17890",
		TokenFile:      "/tmp/runner.token",
		Plugins:        []PluginEntry{{Path: "/path/to/plugin"}},
		ExportRuntimes: []string{"tern-local"},
		Entries: map[string]EntryTemplate{
			"tern-local": {Kind: "url", URL: "http://127.0.0.1:8080/s/{session}"},
		},
	}
	raw, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	// 0644 (group readable) must be rejected: host config holds private launch material.
	if err := os.WriteFile(configPath, raw, 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	if _, err := LoadConfig(configPath); err == nil {
		t.Fatal("expected LoadConfig to refuse a 0644 file")
	}

	// 0600 must pass.
	if err := os.Chmod(configPath, 0o600); err != nil {
		t.Fatalf("chmod: %v", err)
	}
	loaded, err := LoadConfig(configPath)
	if err != nil {
		t.Fatalf("LoadConfig(0600): %v", err)
	}
	if len(loaded.ExportRuntimes) != 1 || loaded.ExportRuntimes[0] != "tern-local" {
		t.Fatalf("unexpected export_runtimes: %+v", loaded.ExportRuntimes)
	}
	if loaded.TokenFile != "/tmp/runner.token" {
		t.Fatalf("TokenFile = %q, want /tmp/runner.token", loaded.TokenFile)
	}
}

func TestLoadConfigRejectsUnexportedEntries(t *testing.T) {
	dir := t.TempDir()
	configPath := filepath.Join(dir, "host.json")
	cfg := Config{
		HubURL:         "http://127.0.0.1:17890",
		Plugins:        []PluginEntry{{Path: "/path/to/plugin"}},
		ExportRuntimes: []string{"target_a"},
		Entries: map[string]EntryTemplate{
			"target_b": {Kind: "url", URL: "http://example.com"},
		},
	}
	raw, _ := json.Marshal(cfg)
	_ = os.WriteFile(configPath, raw, 0o600)
	if _, err := LoadConfig(configPath); err == nil {
		t.Fatal("expected rejection of an entry configured for a target that is not exported")
	}
}

func TestSelectBindingsFiltersAndEnforcesPresence(t *testing.T) {
	declared := map[string]Binding{
		"a": {Spec: model.RuntimeSpec{ID: "a"}},
		"b": {Spec: model.RuntimeSpec{ID: "b"}},
	}
	selected, err := SelectBindings([]string{"a"}, declared)
	if err != nil {
		t.Fatalf("SelectBindings: %v", err)
	}
	if len(selected) != 1 || selected["a"].Spec.ID != "a" {
		t.Fatalf("unexpected selection: %+v", selected)
	}
	if _, err := SelectBindings([]string{"missing"}, declared); err == nil {
		t.Fatal("expected error when named export target is missing from declared bindings")
	}
}

func TestLoadStateMintsPersistsAndRejectsContradiction(t *testing.T) {
	dir := t.TempDir()

	// First load with no configured id mints and persists one.
	st1, err := LoadState(dir, "")
	if err != nil {
		t.Fatalf("first LoadState: %v", err)
	}
	if st1.HostID == "" {
		t.Fatal("expected generated host id")
	}

	// Second load without configured id reads the minted one back.
	st2, err := LoadState(dir, "")
	if err != nil {
		t.Fatalf("second LoadState: %v", err)
	}
	if st2.HostID != st1.HostID {
		t.Fatalf("host id changed across load: %q vs %q", st2.HostID, st1.HostID)
	}

	// Load with matching configured id passes.
	if _, err := LoadState(dir, st1.HostID); err != nil {
		t.Fatalf("matching configured id failed: %v", err)
	}

	// Load with contradicting configured id fails closed.
	if _, err := LoadState(dir, "host_different"); err == nil {
		t.Fatal("expected error when configured id contradicts persisted identity")
	}
}
