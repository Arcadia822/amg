package main

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/arcadia/amg/internal/harness"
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

func TestIntegrationsRequiresJSONFlag(t *testing.T) {
	_, err := runIntegrationsCapture(t, "--no-probe")
	if err == nil {
		t.Fatal("expected error when --json is omitted")
	}
	if !strings.Contains(err.Error(), "--json") {
		t.Errorf("expected --json requirement error, got: %v", err)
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
