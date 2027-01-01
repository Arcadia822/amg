package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/arcadia/amg/internal/clientconfig"
	"github.com/arcadia/amg/internal/harness"
	"github.com/arcadia/amg/internal/harness/setup"
)

// runIntegrationsCapture runs runIntegrations with stdout captured by the shared
// captureStdout helper and returns both the printed JSON and the returned error.
func runIntegrationsCapture(t *testing.T, args ...string) (string, error) {
	t.Helper()
	var runErr error
	out := captureStdout(t, func() {
		runErr = runIntegrations(args)
	})
	return out, runErr
}

func TestIntegrationsJSONNoProbeEmitsStaticRegistry(t *testing.T) {
	out, err := runIntegrationsCapture(t, "--json", "--no-probe")
	if err != nil {
		t.Fatalf("runIntegrations failed: %v", err)
	}

	var payload struct {
		Schema       string                `json:"schema"`
		Integrations []harness.Integration `json:"integrations"`
	}
	if err := json.Unmarshal([]byte(out), &payload); err != nil {
		t.Fatalf("output is not valid JSON: %v\n%s", err, out)
	}
	if payload.Schema != "amg.integrations.v1" {
		t.Errorf("expected schema amg.integrations.v1, got %q", payload.Schema)
	}
	if len(payload.Integrations) != 8 {
		t.Fatalf("expected 8 integrations, got %d", len(payload.Integrations))
	}

	ids := map[string]bool{}
	for _, item := range payload.Integrations {
		ids[item.ID] = true
		if item.Detected != nil {
			t.Errorf("integration %s must not carry a Detected field under --no-probe", item.ID)
		}
		if item.Evidence.Date == "" || item.Evidence.Status == "" {
			t.Errorf("integration %s missing evidence date or status", item.ID)
		}
	}
	for _, want := range []string{"omp", "codex", "pi", "dsh", "claude-code", "cursor", "hermes", "openclaw"} {
		if !ids[want] {
			t.Errorf("missing harness %s in registry output", want)
		}
	}
}

func TestIntegrationsUnknownHarnessFails(t *testing.T) {
	_, err := runIntegrationsCapture(t, "--json", "--no-probe", "--harness", "not-a-real-harness")
	if err == nil {
		t.Fatal("expected error for unknown harness id")
	}
	if !strings.Contains(err.Error(), "unknown harness") {
		t.Errorf("expected unknown harness error, got: %v", err)
	}
}

func TestIntegrationsDefaultPrintsHumanTable(t *testing.T) {
	out, err := runIntegrationsCapture(t, "--no-probe")
	if err != nil {
		t.Fatalf("expected human table without --json, got error: %v", err)
	}
	for _, want := range []string{"HARNESS", "DETECTED", "SETUP", "VERSION", "DRIFT", "omp", "codex", "claude-code", "pi"} {
		if !strings.Contains(out, want) {
			t.Errorf("human table missing %q:\n%s", want, out)
		}
	}
}

func TestIntegrationsShowsDriftInTableAndJSON(t *testing.T) {
	root := t.TempDir()
	state := t.TempDir()
	integ, ok := harness.Get("claude-code")
	if !ok {
		t.Fatal("claude-code missing from registry")
	}
	if _, err := setup.Setup(integ, setup.Options{
		Harness:    integ.ID,
		ConfigRoot: root,
		StateDir:   state,
		GatewayURL: "http://127.0.0.1:19999",
		AMGBinary:  "/usr/local/bin/amg",
		NoPrompt:   true,
	}); err != nil {
		t.Fatalf("setup failed: %v", err)
	}
	recPath := filepath.Join(state, "records", "claude-code.json")
	raw, err := os.ReadFile(recPath)
	if err != nil {
		t.Fatal(err)
	}
	var rec map[string]any
	if err := json.Unmarshal(raw, &rec); err != nil {
		t.Fatal(err)
	}
	delete(rec, "installed_version")
	delete(rec, "artifact_digest")
	updated, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(recPath, updated, 0o600); err != nil {
		t.Fatal(err)
	}

	humanOut, err := runIntegrationsCapture(t, "--harness", "claude-code", "--state-dir", state)
	if err != nil {
		t.Fatalf("human integrations failed: %v", err)
	}
	for _, want := range []string{"claude-code", "installed", "legacy", "missing_version_metadata"} {
		if !strings.Contains(humanOut, want) {
			t.Errorf("human output missing %q:\n%s", want, humanOut)
		}
	}

	jsonOut, err := runIntegrationsCapture(t, "--json", "--harness", "claude-code", "--state-dir", state)
	if err != nil {
		t.Fatalf("json integrations failed: %v", err)
	}
	var payload struct {
		Schema       string `json:"schema"`
		Integrations []struct {
			harness.Integration
			CurrentVersion string `json:"current_version"`
			NeedsUpgrade   bool   `json:"needs_upgrade"`
			DriftReason    string `json:"drift_reason"`
		} `json:"integrations"`
	}
	if err := json.Unmarshal([]byte(jsonOut), &payload); err != nil {
		t.Fatalf("invalid json: %v\n%s", err, jsonOut)
	}
	if len(payload.Integrations) != 1 {
		t.Fatalf("expected 1 integration, got %d", len(payload.Integrations))
	}
	item := payload.Integrations[0]
	if item.ID != "claude-code" || !item.NeedsUpgrade || item.DriftReason != "missing_version_metadata" || item.CurrentVersion == "" {
		t.Fatalf("unexpected drift json: %+v", item)
	}
}

func TestIntegrationsSurfacesGatewayURLMismatchFromClientConfig(t *testing.T) {
	root := t.TempDir()
	state := t.TempDir()
	clientPath := filepath.Join(t.TempDir(), "client.json")
	t.Setenv("AMG_CLIENT_CONFIG", clientPath)

	integ, ok := harness.Get("claude-code")
	if !ok {
		t.Fatal("claude-code missing from registry")
	}
	if _, err := setup.Setup(integ, setup.Options{
		Harness:    integ.ID,
		ConfigRoot: root,
		StateDir:   state,
		GatewayURL: "http://127.0.0.1:19999",
		AMGBinary:  "/usr/local/bin/amg",
		NoPrompt:   true,
	}); err != nil {
		t.Fatalf("setup failed: %v", err)
	}
	if err := clientconfig.Save(clientPath, &clientconfig.Config{
		Schema:     clientconfig.Schema,
		GatewayURL: "http://127.0.0.1:29999",
		Gateway:    clientconfig.Gateway{Name: "amg"},
	}); err != nil {
		t.Fatalf("clientconfig.Save failed: %v", err)
	}

	jsonOut, err := runIntegrationsCapture(t, "--json", "--harness", "claude-code", "--state-dir", state)
	if err != nil {
		t.Fatalf("json integrations failed: %v", err)
	}
	var payload struct {
		Integrations []struct {
			ID           string `json:"id"`
			NeedsUpgrade bool   `json:"needs_upgrade"`
			DriftReason  string `json:"drift_reason"`
		} `json:"integrations"`
	}
	if err := json.Unmarshal([]byte(jsonOut), &payload); err != nil {
		t.Fatalf("invalid json: %v\n%s", err, jsonOut)
	}
	if len(payload.Integrations) != 1 || !payload.Integrations[0].NeedsUpgrade || payload.Integrations[0].DriftReason != "gateway_url_mismatch" {
		t.Fatalf("expected gateway_url_mismatch, got %+v", payload.Integrations)
	}
}

func TestIntegrationsSingleHarnessNoProbe(t *testing.T) {
	out, err := runIntegrationsCapture(t, "--json", "--no-probe", "--harness", "omp")
	if err != nil {
		t.Fatalf("runIntegrations failed: %v", err)
	}
	var payload struct {
		Integrations []harness.Integration `json:"integrations"`
	}
	if err := json.Unmarshal([]byte(out), &payload); err != nil {
		t.Fatalf("output is not valid JSON: %v", err)
	}
	if len(payload.Integrations) != 1 {
		t.Fatalf("expected 1 integration, got %d", len(payload.Integrations))
	}
	if payload.Integrations[0].ID != "omp" {
		t.Errorf("expected omp integration, got %s", payload.Integrations[0].ID)
	}
}
