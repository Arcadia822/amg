package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/arcadia/amg/internal/harness"
	"github.com/arcadia/amg/internal/harness/setup"
)

func runSetupCommand(t *testing.T, args ...string) (int, string) {
	t.Helper()
	var code int
	out := captureStdout(t, func() {
		var err error
		code, err = runSetup(args)
		if err != nil && code == 0 {
			t.Fatalf("runSetup returned an error with code 0: %v", err)
		}
	})
	return code, out
}

func runUnsetupCommand(t *testing.T, args ...string) (int, string) {
	t.Helper()
	var code int
	out := captureStdout(t, func() {
		var err error
		code, err = runUnsetup(args)
		if err != nil && code == 0 {
			t.Fatalf("runUnsetup returned an error with code 0: %v", err)
		}
	})
	return code, out
}

func decodeReport(t *testing.T, out string) setup.Report {
	t.Helper()
	var report setup.Report
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatalf("report is not valid JSON: %v\n%s", err, out)
	}
	return report
}

// TestSetupCommandRoundTripOnIsolatedRoot proves the CLI writes into an explicit
// config root, reports stable JSON, and removes only its own entry again.
func TestSetupCommandRoundTripOnIsolatedRoot(t *testing.T) {
	root := t.TempDir()
	state := t.TempDir()
	file := filepath.Join(root, ".claude.json")
	original := "{\n  \"mcpServers\": {\n    \"other\": {\"type\": \"stdio\"}\n  }\n}\n"
	if err := os.WriteFile(file, []byte(original), 0o600); err != nil {
		t.Fatal(err)
	}

	code, out := runSetupCommand(t, "claude-code", "--config-root", root, "--state-dir", state, "--url", "http://127.0.0.1:19999", "--no-prompt", "--json")
	if code != setup.ExitOK {
		t.Fatalf("setup exit code = %d\n%s", code, out)
	}
	report := decodeReport(t, out)
	if report.Schema != setup.ReportSchema || report.Status != "installed" || report.Autonomy != "guided" {
		t.Fatalf("unexpected report: %+v", report)
	}
	if len(report.Changes) != 1 || report.Changes[0].Path != file {
		t.Fatalf("unexpected changes: %+v", report.Changes)
	}
	installed := readText(t, file)
	if !strings.Contains(installed, `"--url",`) || !strings.Contains(installed, `"http://127.0.0.1:19999"`) {
		t.Errorf("installed entry does not carry the requested gateway:\n%s", installed)
	}

	code, out = runUnsetupCommand(t, "claude-code", "--config-root", root, "--state-dir", state, "--json")
	if code != setup.ExitOK {
		t.Fatalf("unsetup exit code = %d\n%s", code, out)
	}
	if got := readText(t, file); got != original {
		t.Errorf("unsetup did not restore the file:\n%s", got)
	}
}

// TestSetupCommandFlagsBeforeHarness proves the harness argument parses in
// either position.
func TestSetupCommandFlagsBeforeHarness(t *testing.T) {
	root := t.TempDir()
	state := t.TempDir()
	code, out := runSetupCommand(t, "--config-root", root, "--state-dir", state, "--json", "claude-code")
	if code != setup.ExitOK {
		t.Fatalf("setup exit code = %d\n%s", code, out)
	}
	if report := decodeReport(t, out); report.Harness != "claude-code" || report.Status != "installed" {
		t.Errorf("unexpected report: %+v", report)
	}
}

// TestSetupCommandConflictExitsNonZero proves a foreign amg entry is a distinct,
// machine-readable failure rather than a silent overwrite.
func TestSetupCommandConflictExitsNonZero(t *testing.T) {
	root := t.TempDir()
	state := t.TempDir()
	file := filepath.Join(root, ".claude.json")
	original := "{\n  \"mcpServers\": {\n    \"amg\": {\"type\": \"stdio\", \"command\": \"/usr/bin/other\"}\n  }\n}\n"
	if err := os.WriteFile(file, []byte(original), 0o600); err != nil {
		t.Fatal(err)
	}
	code, out := runSetupCommand(t, "claude-code", "--config-root", root, "--state-dir", state, "--json")
	if code != setup.ExitConflict {
		t.Fatalf("setup exit code = %d, want %d\n%s", code, setup.ExitConflict, out)
	}
	if got := readText(t, file); got != original {
		t.Errorf("setup overwrote the foreign entry:\n%s", got)
	}
}

// TestSetupCommandManualHarnessExitsManual proves an unverified harness reports
// its honest steps with a dedicated exit code and writes nothing.
func TestSetupCommandManualHarnessExitsManual(t *testing.T) {
	root := t.TempDir()
	state := t.TempDir()
	code, out := runSetupCommand(t, "dsh", "--config-root", root, "--state-dir", state, "--json")
	if code != setup.ExitManual {
		t.Fatalf("exit code = %d, want %d\n%s", code, setup.ExitManual, out)
	}
	report := decodeReport(t, out)
	if report.Status != "manual" || len(report.Changes) != 0 || len(report.Steps) == 0 {
		t.Errorf("unexpected manual report: %+v", report)
	}
	if entries, err := os.ReadDir(root); err == nil && len(entries) != 0 {
		t.Errorf("manual setup wrote into the config root: %v", entries)
	}
}

// TestSetupCommandRejectsUnknownHarness proves a typo is a usage error.
func TestSetupCommandRejectsUnknownHarness(t *testing.T) {
	code, _ := runSetupCommand(t, "not-a-harness", "--config-root", t.TempDir(), "--state-dir", t.TempDir())
	if code != setup.ExitUsage {
		t.Errorf("exit code = %d, want %d", code, setup.ExitUsage)
	}
}

// TestConfigMCPShowPrintsWithoutWriting proves the snippet command reports the
// host fragment and leaves the file system alone.
func TestConfigMCPShowPrintsWithoutWriting(t *testing.T) {
	root := t.TempDir()
	var code int
	out := captureStdout(t, func() {
		var err error
		code, err = runConfigMCPShow([]string{"--host", "claude-code", "--config-root", root, "--url", "http://127.0.0.1:19998"})
		if err != nil {
			t.Fatalf("runConfigMCPShow failed: %v", err)
		}
	})
	if code != setup.ExitOK {
		t.Fatalf("exit code = %d", code)
	}
	if !strings.Contains(out, `"mcpServers"`) || !strings.Contains(out, "http://127.0.0.1:19998") {
		t.Errorf("snippet is missing the server or the gateway:\n%s", out)
	}
	if _, err := os.Stat(filepath.Join(root, ".claude.json")); !os.IsNotExist(err) {
		t.Errorf("config mcp show wrote a file, stat err=%v", err)
	}
}

// TestConfigMCPShowJSONReportsHostAndPath proves the JSON form names the exact
// file the fragment belongs in for each host that has an MCP surface.
func TestConfigMCPShowJSONReportsHostAndPath(t *testing.T) {
	for _, host := range []string{"claude-code", "omp", "codex"} {
		var code int
		out := captureStdout(t, func() {
			var err error
			code, err = runConfigMCPShow([]string{"--host", host, "--config-root", "/tmp/root", "--json"})
			if err != nil {
				t.Fatalf("%s failed: %v", host, err)
			}
		})
		if code != setup.ExitOK {
			t.Errorf("%s exit code = %d", host, code)
		}
		var snippet struct {
			Schema    string `json:"schema"`
			Host      string `json:"host"`
			Supported bool   `json:"supported"`
			Path      string `json:"path"`
			Snippet   string `json:"snippet"`
		}
		if err := json.Unmarshal([]byte(out), &snippet); err != nil {
			t.Fatalf("%s output is not JSON: %v", host, err)
		}
		if !snippet.Supported || snippet.Host != host || snippet.Path == "" || snippet.Snippet == "" {
			t.Errorf("%s snippet = %+v", host, snippet)
		}
	}
}

// TestConfigMCPShowRejectsMCPLessHost proves a host without an MCP client is
// reported, not given a fabricated fragment.
func TestConfigMCPShowRejectsMCPLessHost(t *testing.T) {
	var code int
	out := captureStdout(t, func() {
		var err error
		code, err = runConfigMCPShow([]string{"--host", "pi", "--json"})
		if err != nil {
			t.Fatalf("runConfigMCPShow failed: %v", err)
		}
	})
	if code != setup.ExitManual {
		t.Errorf("exit code = %d, want %d", code, setup.ExitManual)
	}
	var snippet struct {
		Supported   bool   `json:"supported"`
		Alternative string `json:"alternative"`
	}
	if err := json.Unmarshal([]byte(out), &snippet); err != nil {
		t.Fatalf("output is not JSON: %v", err)
	}
	if snippet.Supported || snippet.Alternative == "" {
		t.Errorf("snippet = %+v", snippet)
	}
}

func readText(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("failed to read %s: %v", path, err)
	}
	return string(data)
}

type fakeSetupDetector struct {
	bins map[string]string
	home string
}

func (f fakeSetupDetector) LookPath(file string) (string, error) {
	if path, ok := f.bins[file]; ok {
		return path, nil
	}
	return "", errors.New("not found")
}

func (f fakeSetupDetector) Stat(path string) (os.FileInfo, error) {
	return nil, os.ErrNotExist
}

func (f fakeSetupDetector) Command(ctx context.Context, name string, args ...string) ([]byte, error) {
	return []byte("1.0.0\n"), nil
}

func (f fakeSetupDetector) UserHomeDir() (string, error) {
	return f.home, nil
}

func TestSetupAllInstallsDetectedAndSkipsManual(t *testing.T) {
	root := t.TempDir()
	state := t.TempDir()
	det := fakeSetupDetector{
		bins: map[string]string{
			"claude": "/usr/local/bin/claude",
			"cursor": "/usr/local/bin/cursor",
		},
		home: root,
	}
	var code int
	out := captureStdout(t, func() {
		var err error
		code, err = runSetupWithDetector([]string{"--all", "--config-root", root, "--state-dir", state, "--url", "http://127.0.0.1:19999", "--no-prompt", "--json"}, det)
		if err != nil {
			t.Fatalf("runSetup --all failed: %v", err)
		}
	})
	if code != setup.ExitOK {
		t.Fatalf("exit code = %d\n%s", code, out)
	}
	var batch setupAllReport
	if err := json.Unmarshal([]byte(out), &batch); err != nil {
		t.Fatalf("invalid batch json: %v\n%s", err, out)
	}
	if len(batch.Results) != 1 || batch.Results[0].Harness != "claude-code" || batch.Results[0].Status != "installed" {
		t.Fatalf("unexpected results: %+v", batch.Results)
	}
	skippedMap := map[string]string{}
	for _, s := range batch.Skipped {
		skippedMap[s.Harness] = s.Reason
	}
	if skippedMap["cursor"] != "manual setup required" {
		t.Errorf("cursor skip reason = %q, want manual setup required", skippedMap["cursor"])
	}
	if skippedMap["omp"] != "not detected" {
		t.Errorf("omp skip reason = %q, want not detected", skippedMap["omp"])
	}
}

func TestSetupUpgradeRefreshesDriftedHarnessAndSupportsDryRun(t *testing.T) {
	root := t.TempDir()
	state := t.TempDir()
	code, out := runSetupCommand(t, "claude-code", "--config-root", root, "--state-dir", state, "--url", "http://127.0.0.1:19999", "--no-prompt", "--json")
	if code != setup.ExitOK {
		t.Fatalf("initial setup failed: code=%d\n%s", code, out)
	}

	// Simulate legacy record missing version & digest metadata.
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
	legacyBytes, _ := json.MarshalIndent(rec, "", "  ")
	if err := os.WriteFile(recPath, legacyBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	// Dry-run reports drift without modifying the record.
	code, out = runSetupCommand(t, "claude-code", "--upgrade", "--dry-run", "--config-root", root, "--state-dir", state, "--url", "http://127.0.0.1:19999", "--no-prompt", "--json")
	if code != setup.ExitOK {
		t.Fatalf("dry-run upgrade failed: code=%d\n%s", code, out)
	}
	rep := decodeReport(t, out)
	if rep.Status != "dry-run" {
		t.Fatalf("dry-run status = %q, want dry-run", rep.Status)
	}
	if got := readText(t, recPath); strings.Contains(got, "installed_version") {
		t.Fatalf("dry-run upgrade modified record")
	}

	// --all --upgrade refreshes the drifted record.
	code, out = runSetupCommand(t, "--all", "--upgrade", "--state-dir", state, "--url", "http://127.0.0.1:19999", "--json")
	if code != setup.ExitOK {
		t.Fatalf("setup --all --upgrade failed: code=%d\n%s", code, out)
	}
	var batch setupAllReport
	if err := json.Unmarshal([]byte(out), &batch); err != nil {
		t.Fatalf("invalid batch json: %v\n%s", err, out)
	}
	if len(batch.Results) != 1 || batch.Results[0].Harness != "claude-code" || batch.Results[0].Status != "unchanged" {
		t.Fatalf("unexpected upgrade results: %+v", batch.Results)
	}
	if got := readText(t, recPath); !strings.Contains(got, `"installed_version"`) || !strings.Contains(got, `"artifact_digest"`) {
		t.Fatalf("upgrade did not stamp version/digest metadata:\n%s", got)
	}

	// Re-running --all --upgrade skips the now-current harness.
	code, out = runSetupCommand(t, "--all", "--upgrade", "--state-dir", state, "--url", "http://127.0.0.1:19999", "--json")
	if code != setup.ExitOK {
		t.Fatalf("second setup --all --upgrade failed: code=%d\n%s", code, out)
	}
	if err := json.Unmarshal([]byte(out), &batch); err != nil {
		t.Fatalf("invalid batch json: %v\n%s", err, out)
	}
	if len(batch.Results) != 0 || len(batch.Skipped) != 1 || batch.Skipped[0].Reason != "up to date" {
		t.Fatalf("expected up-to-date skip, got %+v", batch)
	}

	// Verify helper compiles cleanly with detector usage.
	_ = harness.SystemDetector{}
}

func TestSetupAllRejectsPositionalHarness(t *testing.T) {
	code, _ := runSetupCommand(t, "--all", "claude-code")
	if code != setup.ExitUsage {
		t.Errorf("exit code = %d, want %d", code, setup.ExitUsage)
	}
}
