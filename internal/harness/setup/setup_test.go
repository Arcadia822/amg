package setup

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/arcadia/amg/internal/harness"
)

func newOptions(t *testing.T, harnessID string) (Options, string, string) {
	t.Helper()
	root := t.TempDir()
	state := t.TempDir()
	return Options{
		Harness:    harnessID,
		ConfigRoot: root,
		StateDir:   state,
		GatewayURL: "http://127.0.0.1:17890",
		AMGBinary:  "/opt/amg/bin/amg",
	}, root, state
}

// repoExtensions resolves the shipped extension sources from the repository,
// the same directory `amg setup` finds next to a built binary.
func repoExtensions(t *testing.T) string {
	t.Helper()
	dir, err := filepath.Abs(filepath.Join("..", "..", "..", "extensions"))
	if err != nil {
		t.Fatal(err)
	}
	if !hasExtensionSources(dir) {
		t.Fatalf("shipped extension sources are missing from %s", dir)
	}
	return dir
}

func mustIntegration(t *testing.T, id string) harness.Integration {
	t.Helper()
	integ, ok := harness.Get(id)
	if !ok {
		t.Fatalf("registry has no harness %q", id)
	}
	return integ
}

func readFile(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("failed to read %s: %v", path, err)
	}
	return string(data)
}

// TestSetupPreservesForeignMembersAndUnsetupRestoresFile proves the round trip
// on a real file: AMG adds only its own member, unsetup removes only that
// member, and every other byte stays.
func TestSetupPreservesForeignMembersAndUnsetupRestoresFile(t *testing.T) {
	opts, root, _ := newOptions(t, "claude-code")
	integ := mustIntegration(t, "claude-code")
	file := filepath.Join(root, ".claude.json")
	original := "{\n  \"numStartups\": 12,\n  \"mcpServers\": {\n    \"other\": {\"type\": \"stdio\", \"command\": \"/bin/echo\"}\n  }\n}\n"
	if err := os.WriteFile(file, []byte(original), 0o600); err != nil {
		t.Fatal(err)
	}

	report, err := Setup(integ, opts)
	if err != nil {
		t.Fatalf("setup failed: %v", err)
	}
	if report.Status != "installed" || len(report.Changes) != 1 || report.Changes[0].Action != "create" {
		t.Fatalf("unexpected setup report: status=%s changes=%+v", report.Status, report.Changes)
	}
	installed := readFile(t, file)
	for _, want := range []string{`"numStartups": 12`, `"other"`, `"amg"`, `"--session-env"`, `"CLAUDE_CODE_SESSION_ID"`} {
		if !strings.Contains(installed, want) {
			t.Errorf("installed file is missing %s:\n%s", want, installed)
		}
	}
	var decoded map[string]any
	if err := json.Unmarshal([]byte(installed), &decoded); err != nil {
		t.Fatalf("installed file is not valid JSON: %v", err)
	}

	report, err = Unsetup(integ, opts)
	if err != nil {
		t.Fatalf("unsetup failed: %v", err)
	}
	if report.Status != "removed" {
		t.Fatalf("unexpected unsetup status %q", report.Status)
	}
	if got := readFile(t, file); got != original {
		t.Errorf("unsetup did not restore the file\nwant:\n%s\ngot:\n%s", original, got)
	}
	if _, err := os.Stat(recordPath(opts.StateDir, "claude-code")); !os.IsNotExist(err) {
		t.Errorf("ownership record should be gone after a clean unsetup, stat err=%v", err)
	}
}

// TestSetupIsIdempotent proves a second run neither rewrites the file nor
// reports a change.
func TestSetupIsIdempotent(t *testing.T) {
	opts, root, _ := newOptions(t, "claude-code")
	integ := mustIntegration(t, "claude-code")
	file := filepath.Join(root, ".claude.json")

	if _, err := Setup(integ, opts); err != nil {
		t.Fatalf("first setup failed: %v", err)
	}
	first := readFile(t, file)
	before, err := os.Stat(file)
	if err != nil {
		t.Fatal(err)
	}

	report, err := Setup(integ, opts)
	if err != nil {
		t.Fatalf("second setup failed: %v", err)
	}
	if report.Status != "unchanged" {
		t.Errorf("second setup status = %q, want unchanged", report.Status)
	}
	if len(report.Changes) != 1 || report.Changes[0].Action != "unchanged" {
		t.Errorf("second setup changes = %+v, want one unchanged entry", report.Changes)
	}
	if got := readFile(t, file); got != first {
		t.Errorf("second setup rewrote the file:\n%s\n%s", first, got)
	}
	after, err := os.Stat(file)
	if err != nil {
		t.Fatal(err)
	}
	if !after.ModTime().Equal(before.ModTime()) {
		t.Errorf("second setup touched the file: %v -> %v", before.ModTime(), after.ModTime())
	}
}

// TestDryRunWritesNothing proves --dry-run reports the plan and leaves the file
// system byte-identical, including the absence of any ownership record.
func TestDryRunWritesNothing(t *testing.T) {
	opts, root, state := newOptions(t, "claude-code")
	integ := mustIntegration(t, "claude-code")
	opts.DryRun = true
	file := filepath.Join(root, ".claude.json")
	original := "{\n  \"mcpServers\": {}\n}\n"
	if err := os.WriteFile(file, []byte(original), 0o600); err != nil {
		t.Fatal(err)
	}

	report, err := Setup(integ, opts)
	if err != nil {
		t.Fatalf("dry-run setup failed: %v", err)
	}
	if !report.DryRun || report.Status != "dry-run" {
		t.Errorf("dry-run report = status %q dry_run %v", report.Status, report.DryRun)
	}
	if len(report.Changes) != 1 || report.Changes[0].Action != "create" {
		t.Errorf("dry-run changes = %+v, want one planned create", report.Changes)
	}
	if got := readFile(t, file); got != original {
		t.Errorf("dry-run modified the file:\n%s", got)
	}
	if _, err := os.Stat(filepath.Join(state, "records")); !os.IsNotExist(err) {
		t.Errorf("dry-run created the record directory, stat err=%v", err)
	}

	report, err = Unsetup(integ, opts)
	if err != nil {
		t.Fatalf("dry-run unsetup failed: %v", err)
	}
	if report.Status != "noop" {
		t.Errorf("dry-run unsetup without a record = %q, want noop", report.Status)
	}
}

// TestUnsetupPreservesDriftedEntry proves an entry someone else edited is
// reported as a conflict, kept, and the record retained for a later run.
func TestUnsetupPreservesDriftedEntry(t *testing.T) {
	opts, root, _ := newOptions(t, "claude-code")
	integ := mustIntegration(t, "claude-code")
	file := filepath.Join(root, ".claude.json")

	if _, err := Setup(integ, opts); err != nil {
		t.Fatalf("setup failed: %v", err)
	}
	var doc map[string]any
	if err := json.Unmarshal([]byte(readFile(t, file)), &doc); err != nil {
		t.Fatal(err)
	}
	servers := doc["mcpServers"].(map[string]any)
	entry := servers["amg"].(map[string]any)
	entry["args"] = append(entry["args"].([]any), "--user-added")
	drifted, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, append(drifted, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	before := readFile(t, file)

	report, err := Unsetup(integ, opts)
	if err != nil {
		t.Fatalf("unsetup failed: %v", err)
	}
	if report.Status != "conflict" || len(report.Conflicts) != 1 {
		t.Fatalf("unsetup report = status %q conflicts %+v", report.Status, report.Conflicts)
	}
	if report.Conflicts[0].Pointer != "mcpServers.amg" {
		t.Errorf("conflict pointer = %q", report.Conflicts[0].Pointer)
	}
	if report.ExitCode() != ExitConflict {
		t.Errorf("exit code = %d, want %d", report.ExitCode(), ExitConflict)
	}
	if got := readFile(t, file); got != before {
		t.Errorf("unsetup modified a drifted file:\n%s", got)
	}
	if _, err := os.Stat(recordPath(opts.StateDir, "claude-code")); err != nil {
		t.Errorf("record must survive a conflict so a later run can retry: %v", err)
	}
}

// TestSetupReportsForeignAmgEntry proves AMG never overwrites an amg entry it
// did not write.
func TestSetupReportsForeignAmgEntry(t *testing.T) {
	opts, root, _ := newOptions(t, "claude-code")
	integ := mustIntegration(t, "claude-code")
	file := filepath.Join(root, ".claude.json")
	original := "{\n  \"mcpServers\": {\n    \"amg\": {\"type\": \"stdio\", \"command\": \"/usr/bin/other\"}\n  }\n}\n"
	if err := os.WriteFile(file, []byte(original), 0o600); err != nil {
		t.Fatal(err)
	}

	report, err := Setup(integ, opts)
	if err != nil {
		t.Fatalf("setup failed: %v", err)
	}
	if report.Status != "conflict" || len(report.Conflicts) != 1 {
		t.Fatalf("setup report = status %q conflicts %+v", report.Status, report.Conflicts)
	}
	if got := readFile(t, file); got != original {
		t.Errorf("setup overwrote a foreign amg entry:\n%s", got)
	}
}

// TestUnsetupRemovesOnlyEmptyCreatedContainers proves the container AMG created
// disappears with its last member, while a container holding someone else's
// server stays.
func TestUnsetupRemovesOnlyEmptyCreatedContainers(t *testing.T) {
	opts, root, _ := newOptions(t, "claude-code")
	integ := mustIntegration(t, "claude-code")
	file := filepath.Join(root, ".claude.json")

	if _, err := Setup(integ, opts); err != nil {
		t.Fatalf("setup failed: %v", err)
	}
	if _, err := Unsetup(integ, opts); err != nil {
		t.Fatalf("unsetup failed: %v", err)
	}
	if _, err := os.Stat(file); !os.IsNotExist(err) {
		t.Fatalf("a file AMG created alone must be removed, stat err=%v", err)
	}

	other := filepath.Join(root, ".claude.json")
	if err := os.WriteFile(other, []byte("{\n  \"mcpServers\": {\n    \"other\": {\"type\": \"stdio\"}\n  }\n}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Setup(integ, opts); err != nil {
		t.Fatalf("setup failed: %v", err)
	}
	if _, err := Unsetup(integ, opts); err != nil {
		t.Fatalf("unsetup failed: %v", err)
	}
	if got := readFile(t, other); !strings.Contains(got, `"other"`) || strings.Contains(got, `"amg"`) {
		t.Errorf("unsetup did not preserve the foreign server only:\n%s", got)
	}
}

// TestExtensionHostInstallsDiscoverablePackage proves the omp and pi packages
// land where each host discovers them and that unsetup removes exactly those
// files.
func TestExtensionHostInstallsDiscoverablePackage(t *testing.T) {
	source := repoExtensions(t)
	for _, id := range []string{"omp", "pi"} {
		t.Run(id, func(t *testing.T) {
			opts, root, _ := newOptions(t, id)
			opts.ExtensionSource = source
			integ := mustIntegration(t, id)

			report, err := Setup(integ, opts)
			if err != nil {
				t.Fatalf("setup failed: %v", err)
			}
			if report.Status != "installed" || len(report.Changes) != 4 {
				t.Fatalf("setup report = status %q changes %d", report.Status, len(report.Changes))
			}
			layout, err := layoutFor(id)
			if err != nil {
				t.Fatal(err)
			}
			pkg := filepath.Join(root, layout.Dir)
			manifest := readFile(t, filepath.Join(pkg, "package.json"))
			if !strings.Contains(manifest, `"`+layout.ManifestField+`"`) || !strings.Contains(manifest, `"./index.ts"`) {
				t.Errorf("manifest does not declare the host field:\n%s", manifest)
			}
			entry := readFile(t, filepath.Join(pkg, "index.ts"))
			if !strings.Contains(entry, `process.env.AMG_URL ||= "`+opts.GatewayURL+`"`) {
				t.Errorf("entry does not pin the configured gateway:\n%s", entry)
			}
			if !strings.Contains(entry, `export { default } from "./`+filepath.ToSlash(layout.InstalledEntry)+`"`) {
				t.Errorf("entry does not delegate to the shipped extension:\n%s", entry)
			}
			if _, err := os.Stat(filepath.Join(pkg, layout.InstalledEntry)); err != nil {
				t.Errorf("extension entry is missing: %v", err)
			}

			again, err := Setup(integ, opts)
			if err != nil {
				t.Fatalf("second setup failed: %v", err)
			}
			if again.Status != "unchanged" {
				t.Errorf("second setup status = %q, want unchanged", again.Status)
			}

			if _, err := Unsetup(integ, opts); err != nil {
				t.Fatalf("unsetup failed: %v", err)
			}
			if _, err := os.Stat(pkg); !os.IsNotExist(err) {
				t.Errorf("installed package should be gone, stat err=%v", err)
			}
		})
	}
}

// TestExtensionHostPreservesDriftedFile proves a file AMG installed but someone
// else edited is kept and reported.
func TestExtensionHostPreservesDriftedFile(t *testing.T) {
	source := repoExtensions(t)
	opts, root, _ := newOptions(t, "pi")
	opts.ExtensionSource = source
	integ := mustIntegration(t, "pi")
	layout, err := layoutFor("pi")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Setup(integ, opts); err != nil {
		t.Fatalf("setup failed: %v", err)
	}
	entry := filepath.Join(root, layout.Dir, "index.ts")
	if err := os.WriteFile(entry, []byte(readFile(t, entry)+"// local tweak\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	before := readFile(t, entry)

	report, err := Unsetup(integ, opts)
	if err != nil {
		t.Fatalf("unsetup failed: %v", err)
	}
	if report.Status != "conflict" || len(report.Conflicts) != 1 || report.Conflicts[0].Path != entry {
		t.Fatalf("unsetup report = status %q conflicts %+v", report.Status, report.Conflicts)
	}
	if got := readFile(t, entry); got != before {
		t.Errorf("unsetup modified a drifted extension file:\n%s", got)
	}
}

// TestManualHarnessesWriteNothing proves an unverified harness reports honest
// steps and never fabricates an install.
func TestManualHarnessesWriteNothing(t *testing.T) {
	for _, id := range []string{"dsh", "cursor", "hermes", "openclaw"} {
		opts, root, state := newOptions(t, id)
		integ := mustIntegration(t, id)
		report, err := Setup(integ, opts)
		if err != nil {
			t.Fatalf("%s setup failed: %v", id, err)
		}
		if report.Status != "manual" || len(report.Changes) != 0 || report.ExitCode() != ExitManual {
			t.Errorf("%s report = status %q changes %d exit %d", id, report.Status, len(report.Changes), report.ExitCode())
		}
		if len(report.Steps) == 0 {
			t.Errorf("%s reported no manual steps", id)
		}
		if entries, err := os.ReadDir(root); err == nil && len(entries) > 0 {
			t.Errorf("%s setup wrote into the config root: %v", id, entries)
		}
		if _, err := os.Stat(filepath.Join(state, "records")); !os.IsNotExist(err) {
			t.Errorf("%s setup wrote an ownership record", id)
		}
	}
}

// TestJSONEditorKeepsForeignFormatting proves the editor touches only the bytes
// it owns, including when the target object does not exist yet.
func TestJSONEditorKeepsForeignFormatting(t *testing.T) {
	src := []byte("{\n\t\"a\": 1,\n\t\"nested\": {\n\t\t\"keep\": [1, 2, 3]\n\t}\n}\n")
	next, created, err := insertPath(src, []string{"nested", "amg"}, []byte(`{"k":"v"}`))
	if err != nil {
		t.Fatalf("insertPath failed: %v", err)
	}
	if len(created) != 0 {
		t.Errorf("insertPath created containers %v, want none", created)
	}
	if !strings.Contains(string(next), "\t\"a\": 1,") || !strings.Contains(string(next), "\t\t\"keep\": [1, 2, 3]") {
		t.Errorf("foreign formatting changed:\n%s", next)
	}
	if !strings.Contains(string(next), "\t\t\"amg\": {\n\t\t\t\"k\": \"v\"\n\t\t}") {
		t.Errorf("inserted member is not indented to its parent:\n%s", next)
	}

	removed, err := deleteMember(next, []string{"nested"}, "amg")
	if err != nil {
		t.Fatalf("deleteMember failed: %v", err)
	}
	if string(removed) != string(src) {
		t.Errorf("delete did not restore the original:\n%s", removed)
	}
}
