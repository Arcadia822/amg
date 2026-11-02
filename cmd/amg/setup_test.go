package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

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
