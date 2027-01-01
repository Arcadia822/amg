package setup

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	extensionassets "github.com/arcadia/amg/extensions"
	"github.com/arcadia/amg/internal/harness"
	"github.com/arcadia/amg/internal/version"
)

// newOptions defaults to --no-prompt so a test that is about config ownership
// deals with exactly the host entry. Tests that cover the managed skill turn it
// back on explicitly.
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
		NoPrompt:   true,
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
	if !hasExtensionSources(os.DirFS(dir)) {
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
// land where each host discovers them with every shipped module their imports
// reach, and that unsetup removes exactly those files.
func TestExtensionHostInstallsDiscoverablePackage(t *testing.T) {
	source := repoExtensions(t)
	shared, err := extensionSharedFiles(os.DirFS(source))
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"omp", "pi"} {
		t.Run(id, func(t *testing.T) {
			opts, root, _ := newOptions(t, id)
			opts.ExtensionSource = source
			opts.NoPrompt = false
			integ := mustIntegration(t, id)

			wantChanges := 3 + len(shared)
			if id == "omp" {
				wantChanges++ // the managed behavior skill
			}
			report, err := Setup(integ, opts)
			if err != nil {
				t.Fatalf("setup failed: %v", err)
			}
			if report.Status != "installed" || len(report.Changes) != wantChanges {
				t.Fatalf("setup report = status %q changes %d, want %d", report.Status, len(report.Changes), wantChanges)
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
			for _, name := range shared {
				installed := filepath.Join(pkg, "lib", "shared", name)
				if got, want := readFile(t, installed), readFile(t, filepath.Join(source, "shared", name)); got != want {
					t.Errorf("installed shared module %s does not match the shipped source", name)
				}
			}
			assertInstalledImportsShipped(t, pkg, layout.InstalledEntry)
			if id == "omp" {
				skill := readFile(t, filepath.Join(root, layout.SkillRoot, behaviorSkillName, "SKILL.md"))
				if !strings.Contains(skill, "name: amg") || !strings.Contains(skill, "amg_apps") {
					t.Errorf("managed skill is not the AMG behavior contract:\n%s", skill)
				}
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

var relativeExtensionImport = regexp.MustCompile(`from\s+"(\.[^"]+)"`)

// assertInstalledImportsShipped proves every relative module the installed
// entry reaches, directly or through another installed module, was shipped.
// A missing shared module would otherwise only surface inside the host.
func assertInstalledImportsShipped(t *testing.T, pkg, entry string) {
	t.Helper()
	seen := map[string]bool{}
	queue := []string{entry}
	for len(queue) > 0 {
		rel := queue[0]
		queue = queue[1:]
		if seen[rel] {
			continue
		}
		seen[rel] = true
		path := filepath.Join(pkg, rel)
		if _, err := os.Stat(path); err != nil {
			t.Errorf("installed extension imports %s but the package does not ship it: %v", rel, err)
			continue
		}
		for _, match := range relativeExtensionImport.FindAllStringSubmatch(readFile(t, path), -1) {
			target := filepath.Clean(filepath.Join(filepath.Dir(rel), match[1]))
			queue = append(queue, strings.TrimSuffix(target, ".js")+".ts")
		}
	}
}

// TestExtensionSetupWithoutSkill proves --no-prompt leaves the host's own skill
// surface alone.
func TestExtensionSetupWithoutSkill(t *testing.T) {
	opts, root, _ := newOptions(t, "omp")
	opts.ExtensionSource = repoExtensions(t)
	opts.NoPrompt = true
	if _, err := Setup(mustIntegration(t, "omp"), opts); err != nil {
		t.Fatalf("setup failed: %v", err)
	}
	layout, err := layoutFor("omp")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, layout.SkillRoot, behaviorSkillName, "SKILL.md")); !os.IsNotExist(err) {
		t.Errorf("--no-prompt installed a skill, stat err=%v", err)
	}
}

// TestClaudeCodeInstallsAndRemovesManagedSkill proves the default setup writes
// the behavior skill beside the host entry and unsetup removes exactly it.
func TestClaudeCodeInstallsAndRemovesManagedSkill(t *testing.T) {
	opts, root, _ := newOptions(t, "claude-code")
	opts.NoPrompt = false
	integ := mustIntegration(t, "claude-code")
	skillPath := filepath.Join(root, ".claude", "skills", "amg-runtime", "SKILL.md")

	report, err := Setup(integ, opts)
	if err != nil {
		t.Fatalf("setup failed: %v", err)
	}
	if report.Status != "installed" {
		t.Fatalf("setup status = %q conflicts %+v", report.Status, report.Conflicts)
	}
	skill := readFile(t, skillPath)
	if !strings.Contains(skill, "name: amg-runtime") || !strings.Contains(skill, "amg_apps") {
		t.Errorf("managed skill is not the AMG behavior contract:\n%s", skill)
	}

	if _, err := Unsetup(integ, opts); err != nil {
		t.Fatalf("unsetup failed: %v", err)
	}
	if _, err := os.Stat(skillPath); !os.IsNotExist(err) {
		t.Errorf("unsetup left the managed skill, stat err=%v", err)
	}
}

// TestExtensionSetupUsesEmbeddedSources proves a release binary with no
// repository tree and no explicit source installs the embedded copy.
func TestExtensionSetupUsesEmbeddedSources(t *testing.T) {
	opts, root, _ := newOptions(t, "omp")
	opts.AMGBinary = filepath.Join(t.TempDir(), "amg")
	report, err := Setup(mustIntegration(t, "omp"), opts)
	if err != nil {
		t.Fatalf("embedded setup failed: %v", err)
	}
	if !reportNotesContain(report.Notes, "embedded") {
		t.Errorf("setup report does not name the embedded source: %v", report.Notes)
	}
	layout, err := layoutFor("omp")
	if err != nil {
		t.Fatal(err)
	}
	pkg := filepath.Join(root, layout.Dir)
	embeddedEntry, err := fs.ReadFile(extensionassets.Assets, "omp/index.ts")
	if err != nil {
		t.Fatal(err)
	}
	if got := readFile(t, filepath.Join(pkg, layout.InstalledEntry)); got != string(embeddedEntry) {
		t.Errorf("installed entry does not match the embedded source")
	}
	shared, err := extensionSharedFiles(extensionassets.Assets)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range shared {
		want, err := fs.ReadFile(extensionassets.Assets, "shared/"+name)
		if err != nil {
			t.Fatal(err)
		}
		if got := readFile(t, filepath.Join(pkg, "lib", "shared", name)); got != string(want) {
			t.Errorf("installed shared module %s does not match the embedded source", name)
		}
	}
	assertInstalledImportsShipped(t, pkg, layout.InstalledEntry)
}

// TestExtensionSetupRejectsInvalidExplicitSource proves a broken explicit
// source is an error, never a silent fallback to another tree.
func TestExtensionSetupRejectsInvalidExplicitSource(t *testing.T) {
	for _, tc := range []struct {
		name  string
		apply func(*testing.T, *Options)
	}{
		{"flag", func(t *testing.T, opts *Options) { opts.ExtensionSource = t.TempDir() }},
		{"env", func(t *testing.T, opts *Options) { t.Setenv("AMG_EXTENSION_SOURCE", t.TempDir()) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts, root, state := newOptions(t, "omp")
			tc.apply(t, &opts)
			report, err := Setup(mustIntegration(t, "omp"), opts)
			if err == nil {
				t.Fatalf("setup accepted an incomplete explicit source: %+v", report)
			}
			if !strings.Contains(err.Error(), "extension-source") && !strings.Contains(err.Error(), "AMG_EXTENSION_SOURCE") {
				t.Errorf("error does not name the source: %v", err)
			}
			if entries, readErr := os.ReadDir(root); readErr == nil && len(entries) != 0 {
				t.Errorf("setup wrote into the config root: %v", entries)
			}
			if _, statErr := os.Stat(filepath.Join(state, "records")); !os.IsNotExist(statErr) {
				t.Errorf("setup wrote an ownership record, stat err=%v", statErr)
			}
		})
	}
}

func reportNotesContain(notes []string, want string) bool {
	for _, note := range notes {
		if strings.Contains(note, want) {
			return true
		}
	}
	return false
}

// TestCodexSetupPreservesForeignConfigAndUnsetupRestores proves setup adds only
// its own TOML blocks and one hook item, keeps another tool's hook in the same
// array untouched, and unsetup restores every foreign byte.
func TestCodexSetupPreservesForeignConfigAndUnsetupRestores(t *testing.T) {
	opts, root, _ := newOptions(t, "codex")
	opts.ExtensionSource = repoExtensions(t)
	opts.NoPrompt = false
	integ := mustIntegration(t, "codex")
	configFile := filepath.Join(root, "config.toml")
	hooksFile := filepath.Join(root, "hooks.json")
	configOriginal := "model = \"gpt-5-codex\"\n\n[mcp_servers.other]\ncommand = \"node\"\nargs = [\"other.js\"]\n\n[[skills.config]]\npath = \"/home/u/.codex/skills/other/SKILL.md\"\n"
	hooksOriginal := `{
  "hooks": {
    "SessionStart": [
      {
        "hooks": [
          {
            "type": "command",
            "command": "echo foreign",
            "timeout": 5
          }
        ]
      }
    ],
    "Stop": [
      {
        "hooks": [
          {
            "type": "command",
            "command": "echo stop",
            "timeout": 5
          }
        ]
      }
    ]
  },
  "foreignKey": true
}
`
	if err := os.WriteFile(configFile, []byte(configOriginal), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(hooksFile, []byte(hooksOriginal), 0o600); err != nil {
		t.Fatal(err)
	}

	report, err := Setup(integ, opts)
	if err != nil {
		t.Fatalf("setup failed: %v", err)
	}
	if report.Status != "installed" {
		t.Fatalf("setup status = %q conflicts %+v", report.Status, report.Conflicts)
	}
	installedConfig := readFile(t, configFile)
	if !strings.HasPrefix(installedConfig, configOriginal) {
		t.Errorf("setup rewrote foreign TOML:\n%s", installedConfig)
	}
	for _, want := range []string{"# amg:begin mcp", "[mcp_servers.amg]", "amg_mcp_bridge.py", "# amg:end mcp", "[[skills.config]]", "amg-runtime/SKILL.md"} {
		if !strings.Contains(installedConfig, want) {
			t.Errorf("installed config is missing %q:\n%s", want, installedConfig)
		}
	}

	installedHooks := readFile(t, hooksFile)
	if strings.Contains(installedHooks, "\t") {
		t.Errorf("setup re-indented the hooks file:\n%s", installedHooks)
	}
	if !strings.Contains(installedHooks, `"command": "echo foreign"`) || !strings.Contains(installedHooks, `"command": "echo stop"`) {
		t.Errorf("setup dropped a foreign hook:\n%s", installedHooks)
	}
	if strings.Contains(installedHooks, "foreignKey\": true") && strings.Index(installedHooks, `"hooks"`) > strings.Index(installedHooks, `"foreignKey"`) {
		t.Errorf("setup reordered the hooks document:\n%s", installedHooks)
	}
	var hooks struct {
		Hooks map[string][]struct {
			Hooks []struct {
				Command string `json:"command"`
			} `json:"hooks"`
		} `json:"hooks"`
	}
	if err := json.Unmarshal([]byte(installedHooks), &hooks); err != nil {
		t.Fatalf("installed hooks are not valid JSON: %v\n%s", err, installedHooks)
	}
	starts := hooks.Hooks["SessionStart"]
	if len(starts) != 2 {
		t.Fatalf("SessionStart has %d entries, want the foreign one plus AMG's", len(starts))
	}
	foundAmg := false
	for _, entry := range starts {
		for _, hook := range entry.Hooks {
			if strings.Contains(hook.Command, "session_start.sh") {
				foundAmg = true
			}
		}
	}
	if !foundAmg {
		t.Errorf("no AMG SessionStart hook was installed:\n%s", installedHooks)
	}
	if len(hooks.Hooks["Stop"]) != 1 {
		t.Errorf("setup touched the Stop hooks: %+v", hooks.Hooks["Stop"])
	}

	again, err := Setup(integ, opts)
	if err != nil {
		t.Fatalf("second setup failed: %v", err)
	}
	if again.Status != "unchanged" {
		t.Errorf("second setup status = %q, want unchanged", again.Status)
	}
	if got := readFile(t, hooksFile); got != installedHooks {
		t.Errorf("second setup rewrote the hooks file:\n%s", got)
	}

	removed, err := Unsetup(integ, opts)
	if err != nil {
		t.Fatalf("unsetup failed: %v", err)
	}
	if removed.Status != "removed" {
		t.Fatalf("unsetup status = %q conflicts %+v", removed.Status, removed.Conflicts)
	}
	if got := readFile(t, configFile); got != configOriginal {
		t.Errorf("unsetup did not restore the TOML byte for byte\nwant:\n%s\ngot:\n%s", configOriginal, got)
	}
	if got := readFile(t, hooksFile); got != hooksOriginal {
		t.Errorf("unsetup did not restore the hooks file byte for byte\nwant:\n%s\ngot:\n%s", hooksOriginal, got)
	}
}

// TestCodexSetupKeepsForeignStructures proves an existing hooks member with a
// different shape, and a foreign amg TOML table, are reported and preserved
// instead of being replaced.
func TestCodexSetupKeepsForeignStructures(t *testing.T) {
	opts, root, _ := newOptions(t, "codex")
	opts.ExtensionSource = repoExtensions(t)
	integ := mustIntegration(t, "codex")
	configFile := filepath.Join(root, "config.toml")
	hooksFile := filepath.Join(root, "hooks.json")
	configOriginal := "model = \"gpt-5-codex\"\n\n[mcp_servers.amg]\ncommand = \"other-amg\"\n"
	hooksOriginal := "{\n  \"hooks\": {\n    \"SessionStart\": {\n      \"note\": \"managed elsewhere\"\n    }\n  }\n}\n"
	if err := os.WriteFile(configFile, []byte(configOriginal), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(hooksFile, []byte(hooksOriginal), 0o600); err != nil {
		t.Fatal(err)
	}

	report, err := Setup(integ, opts)
	if err != nil {
		t.Fatalf("setup failed: %v", err)
	}
	if report.Status != "conflict" {
		t.Fatalf("setup status = %q, want conflict", report.Status)
	}
	byPath := map[string]string{}
	for _, conflict := range report.Conflicts {
		byPath[conflict.Path] = conflict.Reason
	}
	if byPath[configFile] == "" || byPath[hooksFile] == "" {
		t.Errorf("conflicts do not name both foreign structures: %+v", report.Conflicts)
	}
	if !strings.HasPrefix(readFile(t, configFile), configOriginal) {
		t.Errorf("setup replaced the foreign amg table:\n%s", readFile(t, configFile))
	}
	if got := readFile(t, hooksFile); got != hooksOriginal {
		t.Errorf("setup replaced the foreign hooks shape:\n%s", got)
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

// TestSetupDoesNotAdoptIdenticalForeignConfig proves content equality is not
// proof of authorship: an identical amg entry AMG never recorded stays unowned,
// so the later unsetup leaves it in place.
func TestSetupDoesNotAdoptIdenticalForeignConfig(t *testing.T) {
	integ := mustIntegration(t, "claude-code")
	producer, producerRoot, _ := newOptions(t, "claude-code")
	if _, err := Setup(integ, producer); err != nil {
		t.Fatalf("producer setup failed: %v", err)
	}
	installed := readFile(t, filepath.Join(producerRoot, ".claude.json"))

	opts, root, state := newOptions(t, "claude-code")
	file := filepath.Join(root, ".claude.json")
	if err := os.WriteFile(file, []byte(installed), 0o600); err != nil {
		t.Fatal(err)
	}

	report, err := Setup(integ, opts)
	if err != nil {
		t.Fatalf("setup failed: %v", err)
	}
	if report.Status != "unchanged" {
		t.Errorf("setup status = %q, want unchanged", report.Status)
	}
	if _, err := os.Stat(recordPath(state, "claude-code")); !os.IsNotExist(err) {
		t.Fatalf("setup adopted content it never wrote: record stat err=%v", err)
	}

	report, err = Unsetup(integ, opts)
	if err != nil {
		t.Fatalf("unsetup failed: %v", err)
	}
	if report.Status != "noop" {
		t.Errorf("unsetup status = %q, want noop", report.Status)
	}
	if got := readFile(t, file); got != installed {
		t.Errorf("unsetup touched unowned content:\n%s", got)
	}
}

// TestSetupDoesNotAdoptIdenticalForeignExtensionFiles proves the same for
// whole extension packages: pre-existing identical files stay unowned, and
// unsetup deletes none of them.
func TestSetupDoesNotAdoptIdenticalForeignExtensionFiles(t *testing.T) {
	source := repoExtensions(t)
	integ := mustIntegration(t, "pi")
	layout, err := layoutFor("pi")
	if err != nil {
		t.Fatal(err)
	}
	producer, producerRoot, _ := newOptions(t, "pi")
	producer.ExtensionSource = source
	if _, err := Setup(integ, producer); err != nil {
		t.Fatalf("producer setup failed: %v", err)
	}

	opts, root, state := newOptions(t, "pi")
	opts.ExtensionSource = source
	pkg := filepath.Join(root, layout.Dir)
	copyTree(t, filepath.Join(producerRoot, layout.Dir), pkg)
	files := []string{"package.json", "index.ts", layout.InstalledEntry, filepath.Join("lib", "shared", "hints.ts")}
	before := map[string]string{}
	for _, rel := range files {
		before[rel] = readFile(t, filepath.Join(pkg, rel))
	}

	report, err := Setup(integ, opts)
	if err != nil {
		t.Fatalf("setup failed: %v", err)
	}
	if report.Status != "unchanged" {
		t.Errorf("setup status = %q, want unchanged", report.Status)
	}
	if _, err := os.Stat(recordPath(state, "pi")); !os.IsNotExist(err) {
		t.Fatalf("setup adopted files it never wrote: record stat err=%v", err)
	}
	if report, err = Unsetup(integ, opts); err != nil {
		t.Fatalf("unsetup failed: %v", err)
	}
	if report.Status != "noop" {
		t.Errorf("unsetup status = %q, want noop", report.Status)
	}
	for _, rel := range files {
		if got := readFile(t, filepath.Join(pkg, rel)); got != before[rel] {
			t.Errorf("unsetup modified the unowned file %s", rel)
		}
	}
}

// TestConfigRootMismatchRefusesBothCommands proves one state directory cannot
// uninstall, or extend, a config root the record was not written for.
func TestConfigRootMismatchRefusesBothCommands(t *testing.T) {
	integ := mustIntegration(t, "claude-code")
	optsA, rootA, state := newOptions(t, "claude-code")
	fileA := filepath.Join(rootA, ".claude.json")
	original := "{\n  \"numStartups\": 3\n}\n"
	if err := os.WriteFile(fileA, []byte(original), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Setup(integ, optsA); err != nil {
		t.Fatalf("setup failed: %v", err)
	}
	installed := readFile(t, fileA)

	optsB := optsA
	optsB.ConfigRoot = t.TempDir()
	report, err := Unsetup(integ, optsB)
	if err != nil {
		t.Fatalf("unsetup from another root errored: %v", err)
	}
	if report.Status != "conflict" || report.ExitCode() != ExitConflict || len(report.Conflicts) != 1 {
		t.Fatalf("unsetup from another root = status %q exit %d conflicts %+v", report.Status, report.ExitCode(), report.Conflicts)
	}
	if got := readFile(t, fileA); got != installed {
		t.Errorf("unsetup from another root touched this root's file:\n%s", got)
	}
	if _, err := os.Stat(recordPath(state, "claude-code")); err != nil {
		t.Errorf("record must survive a root refusal: %v", err)
	}

	report, err = Setup(integ, optsB)
	if err != nil {
		t.Fatalf("setup into another root errored: %v", err)
	}
	if report.Status != "conflict" {
		t.Errorf("setup into another root = status %q, want conflict", report.Status)
	}
	if _, err := os.Stat(filepath.Join(optsB.ConfigRoot, ".claude.json")); !os.IsNotExist(err) {
		t.Errorf("setup wrote into the wrong root, stat err=%v", err)
	}

	report, err = Unsetup(integ, optsA)
	if err != nil {
		t.Fatalf("unsetup from the owning root failed: %v", err)
	}
	if report.Status != "removed" {
		t.Errorf("unsetup from the owning root = status %q, want removed", report.Status)
	}
	if got := readFile(t, fileA); got != original {
		t.Errorf("unsetup from the owning root did not restore the file:\n%s", got)
	}
}

// TestSetupStopsBeforeTargetWhenStateIsNotWritable proves a state write failure
// happens before the config is touched, so no half install is left behind that
// no record can prove.
func TestSetupStopsBeforeTargetWhenStateIsNotWritable(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	opts, root, state := newOptions(t, "claude-code")
	intents := filepath.Join(state, intentDir)
	if err := os.MkdirAll(intents, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(intents, 0o700) })

	file := filepath.Join(root, ".claude.json")
	report, err := Setup(mustIntegration(t, "claude-code"), opts)
	if err == nil {
		t.Fatalf("setup succeeded with an unwritable state directory: %+v", report)
	}
	if _, statErr := os.Stat(file); !os.IsNotExist(statErr) {
		t.Errorf("setup committed the target before it could prove ownership: %v", statErr)
	}
}

// TestSetupAdoptsOwnershipFromWriteIntent proves a crash between the target
// commit and the record save is recoverable: the intent names the bytes AMG
// wrote, so the next setup adopts exactly those instead of leaving them foreign.
func TestSetupAdoptsOwnershipFromWriteIntent(t *testing.T) {
	integ := mustIntegration(t, "claude-code")
	opts, root, state := newOptions(t, "claude-code")
	file := filepath.Join(root, ".claude.json")
	original := "{\n  \"numStartups\": 7\n}\n"
	if err := os.WriteFile(file, []byte(original), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Setup(integ, opts); err != nil {
		t.Fatalf("setup failed: %v", err)
	}
	installed := readFile(t, file)
	rec, err := loadRecord(state, "claude-code")
	if err != nil || rec == nil {
		t.Fatalf("record after setup = %v, %v", rec, err)
	}
	fr, ok := rec.file(file)
	if !ok {
		t.Fatalf("record has no entry for %s", file)
	}
	if err := deleteRecord(state, "claude-code"); err != nil {
		t.Fatal(err)
	}
	if _, err := recordWriteIntent(opts, "claude-code", fr); err != nil {
		t.Fatal(err)
	}

	report, err := Setup(integ, opts)
	if err != nil {
		t.Fatalf("setup after an interrupted record save failed: %v", err)
	}
	if report.Status != "unchanged" {
		t.Errorf("recovery setup status = %q, want unchanged", report.Status)
	}
	adopted, err := loadRecord(state, "claude-code")
	if err != nil || adopted == nil {
		t.Fatalf("ownership was not recovered: record=%v err=%v", adopted, err)
	}
	if _, err := os.Stat(intentPath(state, "claude-code")); !os.IsNotExist(err) {
		t.Errorf("intent must be cleared once adopted, stat err=%v", err)
	}
	if got := readFile(t, file); got != installed {
		t.Errorf("adoption rewrote the file:\n%s", got)
	}

	report, err = Unsetup(integ, opts)
	if err != nil {
		t.Fatalf("unsetup after recovery failed: %v", err)
	}
	if report.Status != "removed" {
		t.Errorf("unsetup after recovery = status %q, want removed", report.Status)
	}
	if got := readFile(t, file); got != original {
		t.Errorf("unsetup after recovery did not restore the file:\n%s", got)
	}
}

// TestUnsetupFinishesInstallFromWriteIntent proves unsetup can undo an install
// whose record never landed, using only the intent written before the commit.
func TestUnsetupFinishesInstallFromWriteIntent(t *testing.T) {
	integ := mustIntegration(t, "claude-code")
	opts, root, state := newOptions(t, "claude-code")
	file := filepath.Join(root, ".claude.json")
	original := "{\n  \"mcpServers\": {\n    \"other\": {\"type\": \"stdio\"}\n  }\n}\n"
	if err := os.WriteFile(file, []byte(original), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Setup(integ, opts); err != nil {
		t.Fatalf("setup failed: %v", err)
	}
	rec, err := loadRecord(state, "claude-code")
	if err != nil || rec == nil {
		t.Fatalf("record after setup = %v, %v", rec, err)
	}
	fr, ok := rec.file(file)
	if !ok {
		t.Fatalf("record has no entry for %s", file)
	}
	if err := deleteRecord(state, "claude-code"); err != nil {
		t.Fatal(err)
	}
	if _, err := recordWriteIntent(opts, "claude-code", fr); err != nil {
		t.Fatal(err)
	}

	report, err := Unsetup(integ, opts)
	if err != nil {
		t.Fatalf("unsetup from a write intent failed: %v", err)
	}
	if report.Status != "removed" {
		t.Errorf("unsetup from a write intent = status %q, want removed", report.Status)
	}
	if got := readFile(t, file); got != original {
		t.Errorf("unsetup from a write intent did not restore the file:\n%s", got)
	}
	if _, err := os.Stat(intentPath(state, "claude-code")); !os.IsNotExist(err) {
		t.Errorf("intent must be cleared after recovery, stat err=%v", err)
	}
}

// TestCommitAtomicPreservesConcurrentContent proves the commit compares the
// bytes it read before replacing them: a detectable change is merged once or
// refused, and never overwritten.
func TestCommitAtomicPreservesConcurrentContent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	original := []byte("{\n  \"keep\": 1\n}\n")
	if err := os.WriteFile(path, original, 0o600); err != nil {
		t.Fatal(err)
	}
	refuse := func([]byte) ([]byte, []string, error) { return nil, nil, errConcurrentChange }
	edited := []byte("{\n  \"keep\": 2\n}\n")
	if err := os.WriteFile(path, edited, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := commitAtomic(path, original, []byte("stale\n"), nil, 0o600, refuse, nil); !errors.Is(err, errConcurrentChange) {
		t.Fatalf("commit over a changed file = %v, want errConcurrentChange", err)
	}
	if got := readFile(t, path); got != string(edited) {
		t.Fatalf("refused commit still changed the file:\n%s", got)
	}

	merge := func(cur []byte) ([]byte, []string, error) {
		next, err := insertMember(cur, nil, "amg", []byte(`{"k":"v"}`))
		return next, nil, err
	}
	if _, err := commitAtomic(path, original, []byte("stale\n"), nil, 0o600, merge, nil); err != nil {
		t.Fatalf("retried commit failed: %v", err)
	}
	merged := readFile(t, path)
	if !strings.Contains(merged, `"keep": 2`) || !strings.Contains(merged, `"amg"`) {
		t.Errorf("retry did not keep both the other writer's field and AMG's member:\n%s", merged)
	}

	// The retry itself can be overtaken: the edit stands in for a writer that
	// lands after the re-read, and the second check must refuse.
	overtake := func(cur []byte) ([]byte, []string, error) {
		if err := os.WriteFile(path, []byte("{\n  \"keep\": 3\n}\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		next, err := insertMember(cur, nil, "amg", []byte(`{"k":"v"}`))
		return next, nil, err
	}
	if _, err := commitAtomic(path, original, []byte("stale\n"), nil, 0o600, overtake, nil); !errors.Is(err, errConcurrentChange) {
		t.Fatalf("commit overtaken during the retry = %v, want errConcurrentChange", err)
	}
	if got := readFile(t, path); strings.Contains(got, `"amg"`) || !strings.Contains(got, `"keep": 3`) {
		t.Errorf("the overtaken commit overwrote the newer content:\n%s", got)
	}
}

// TestSetupHandlesLeadingWhitespaceRoot proves a valid document that starts with
// whitespace installs and restores byte-for-byte instead of failing on a
// hard-coded root offset.
func TestSetupHandlesLeadingWhitespaceRoot(t *testing.T) {
	integ := mustIntegration(t, "claude-code")
	opts, root, _ := newOptions(t, "claude-code")
	file := filepath.Join(root, ".claude.json")
	original := " \n{}\n"
	if err := os.WriteFile(file, []byte(original), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Setup(integ, opts); err != nil {
		t.Fatalf("setup over a document with leading whitespace failed: %v", err)
	}
	installed := readFile(t, file)
	if !strings.HasPrefix(installed, " \n{") || !strings.Contains(installed, `"mcpServers"`) {
		t.Errorf("leading whitespace was not preserved:\n%s", installed)
	}
	if !json.Valid([]byte(installed)) {
		t.Fatalf("installed document is not valid JSON:\n%s", installed)
	}
	if _, err := Unsetup(integ, opts); err != nil {
		t.Fatalf("unsetup failed: %v", err)
	}
	if got := readFile(t, file); got != original {
		t.Errorf("unsetup did not restore the original document:\n%q", got)
	}
}

// TestJSONEditorRootOffset proves the root object's range starts at its real
// opening brace.
func TestJSONEditorRootOffset(t *testing.T) {
	src := []byte(" \n\t{\n  \"a\": 1\n}\n")
	_, objStart, objEnd, err := objectAt(src, nil)
	if err != nil {
		t.Fatalf("objectAt failed: %v", err)
	}
	if src[objStart] != '{' {
		t.Errorf("root object starts at byte %d (%q), want the opening brace", objStart, src[objStart])
	}
	if objEnd != len(src)-1 {
		t.Errorf("root object ends at byte %d, want %d", objEnd, len(src)-1)
	}
}

func copyTree(t *testing.T, src, dst string) {
	t.Helper()
	err := filepath.WalkDir(src, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(target, data, 0o644)
	})
	if err != nil {
		t.Fatalf("failed to copy %s: %v", src, err)
	}
}

// notesContain reports whether any note states the given fact.
func notesContain(report *Report, want string) bool {
	for _, note := range report.Notes {
		if strings.Contains(note, want) {
			return true
		}
	}
	return false
}

// intentPause stops a running command at its first write-intent read with a
// FIFO where the intent file belongs. It is how a test lands a foreign write
// exactly between AMG's read of the target and its commit.
type intentPause struct {
	stop     chan struct{}
	release  chan struct{}
	attached chan struct{}
	path     string
	harness  string
}

// newIntentPause arms the pause; it must be created before the command starts.
func newIntentPause(t *testing.T, state, harness string) *intentPause {
	t.Helper()
	path := intentPath(state, harness)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Mkfifo(path, 0o600); err != nil {
		t.Fatal(err)
	}
	pause := &intentPause{
		stop:     make(chan struct{}),
		release:  make(chan struct{}),
		attached: make(chan struct{}),
		path:     path,
		harness:  harness,
	}
	var once sync.Once
	attach := func() { once.Do(func() { close(pause.attached) }) }
	go func() {
		f, err := openFIFOWriter(path, pause.stop)
		if err != nil {
			attach()
			return
		}
		defer f.Close()
		attach()
		select {
		case <-pause.release:
		case <-pause.stop:
			return
		}
		// The parked read ends only when this writer closes, so it receives
		// exactly one intent: one that names no write.
		if empty, err := json.Marshal(Intent{Schema: IntentSchema, Harness: harness}); err == nil {
			_, _ = f.Write(empty)
		}
	}()
	t.Cleanup(func() { close(pause.stop) })
	return pause
}

// waitAndRun waits until the paused command is blocked on its intent read, runs
// prepare while it stays blocked, then answers that one read. Before answering,
// the FIFO is replaced by a real intent file that names no write, so the
// command's later reads open a plain file instead of stalling on a FIFO with no
// writer — and no read ever collects two payloads.
func (p *intentPause) waitAndRun(t *testing.T, prepare func()) {
	t.Helper()
	select {
	case <-p.attached:
	case <-time.After(10 * time.Second):
		t.Fatal("the command never read the write intent")
	}
	prepare()
	empty, err := json.Marshal(Intent{Schema: IntentSchema, Harness: p.harness})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(p.path); err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	if err := os.WriteFile(p.path, empty, 0o600); err != nil {
		t.Fatal(err)
	}
	close(p.release)
}

// openFIFOWriter waits for a reader to attach without blocking the caller's
// only goroutine, and gives up once the test is torn down. It never opens
// unless a reader is already waiting, so it cannot hand a waiting read an empty
// EOF.
func openFIFOWriter(path string, stop <-chan struct{}) (*os.File, error) {
	for {
		select {
		case <-stop:
			return nil, errors.New("stopped")
		default:
		}
		f, err := os.OpenFile(path, os.O_WRONLY|syscall.O_NONBLOCK, 0)
		if err == nil {
			return f, nil
		}
		if !errors.Is(err, syscall.ENXIO) {
			return nil, err
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// TestFailedCommitLeavesNoDeleteAuthorization proves a commit that fails before
// it writes anything does not leave a write intent behind that a later unsetup
// would mistake for ownership.
func TestFailedCommitLeavesNoDeleteAuthorization(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	integ := mustIntegration(t, "claude-code")
	opts, root, state := newOptions(t, "claude-code")
	if err := os.Chmod(root, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(root, 0o700) })

	if _, err := Setup(integ, opts); err == nil {
		t.Fatalf("setup succeeded with an unwritable config root")
	}
	if _, err := os.Stat(intentPath(state, "claude-code")); !os.IsNotExist(err) {
		t.Fatalf("a failed setup left a write intent behind, stat err=%v", err)
	}
	if _, err := os.Stat(recordPath(state, "claude-code")); !os.IsNotExist(err) {
		t.Fatalf("a failed setup left an ownership record behind, stat err=%v", err)
	}

	if err := os.Chmod(root, 0o700); err != nil {
		t.Fatal(err)
	}
	// The user places the exact AMG configuration themselves.
	producer, producerRoot, _ := newOptions(t, "claude-code")
	if _, err := Setup(integ, producer); err != nil {
		t.Fatalf("producer setup failed: %v", err)
	}
	installed := readFile(t, filepath.Join(producerRoot, ".claude.json"))
	file := filepath.Join(root, ".claude.json")
	if err := os.WriteFile(file, []byte(installed), 0o600); err != nil {
		t.Fatal(err)
	}

	report, err := Unsetup(integ, opts)
	if err != nil {
		t.Fatalf("unsetup failed: %v", err)
	}
	if report.Status != "noop" {
		t.Fatalf("unsetup status = %q, want noop: %+v", report.Status, report.Conflicts)
	}
	if got := readFile(t, file); got != installed {
		t.Errorf("unsetup deleted a user file a failed setup never wrote:\n%s", got)
	}
}

// TestSetupDoesNotClaimForeignBytesWrittenAtCommitTime proves the retry that
// finds the wanted bytes already in place records no ownership: those bytes
// were not written by AMG, however identical they are.
func TestSetupDoesNotClaimForeignBytesWrittenAtCommitTime(t *testing.T) {
	integ := mustIntegration(t, "claude-code")
	producer, producerRoot, _ := newOptions(t, "claude-code")
	if _, err := Setup(integ, producer); err != nil {
		t.Fatalf("producer setup failed: %v", err)
	}
	installed := readFile(t, filepath.Join(producerRoot, ".claude.json"))

	opts, root, state := newOptions(t, "claude-code")
	file := filepath.Join(root, ".claude.json")
	if err := os.WriteFile(file, []byte("{\n  \"numStartups\": 4\n}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	pause := newIntentPause(t, state, "claude-code")
	done := make(chan error, 1)
	var report *Report
	go func() {
		var err error
		report, err = Setup(integ, opts)
		done <- err
	}()
	// Another writer lands the exact AMG entry while AMG is between its read of
	// the target and its commit.
	pause.waitAndRun(t, func() {
		if err := os.WriteFile(file, []byte(installed), 0o600); err != nil {
			t.Fatal(err)
		}
	})
	if err := <-done; err != nil {
		t.Fatalf("setup failed: %v", err)
	}
	if report.Status != "unchanged" {
		t.Fatalf("setup status = %q, want unchanged", report.Status)
	}
	if len(report.Changes) != 1 || report.Changes[0].Action != "unchanged" {
		t.Errorf("setup changes = %+v, want one unchanged entry", report.Changes)
	}
	if !notesContain(report, "when AMG was ready to commit") {
		t.Errorf("setup did not explain that nothing was recorded: %v", report.Notes)
	}
	if _, err := os.Stat(recordPath(state, "claude-code")); !os.IsNotExist(err) {
		t.Fatalf("setup recorded ownership of bytes it did not write, stat err=%v", err)
	}
	if _, err := os.Stat(intentPath(state, "claude-code")); !os.IsNotExist(err) {
		t.Errorf("a commit that wrote nothing left a write intent behind, stat err=%v", err)
	}

	report, err := Unsetup(integ, opts)
	if err != nil {
		t.Fatalf("unsetup failed: %v", err)
	}
	if report.Status != "noop" {
		t.Errorf("unsetup status = %q, want noop", report.Status)
	}
	if got := readFile(t, file); got != installed {
		t.Errorf("unsetup deleted bytes AMG never wrote:\n%s", got)
	}
}

// TestSetupDoesNotClaimForeignTargetCreatedAtCommitTime proves the same for a
// target that did not exist when AMG started: losing that create race to
// identical foreign bytes records no ownership either.
func TestSetupDoesNotClaimForeignTargetCreatedAtCommitTime(t *testing.T) {
	integ := mustIntegration(t, "claude-code")
	producer, producerRoot, _ := newOptions(t, "claude-code")
	if _, err := Setup(integ, producer); err != nil {
		t.Fatalf("producer setup failed: %v", err)
	}
	installed := readFile(t, filepath.Join(producerRoot, ".claude.json"))

	opts, root, state := newOptions(t, "claude-code")
	file := filepath.Join(root, ".claude.json")
	pause := newIntentPause(t, state, "claude-code")
	done := make(chan error, 1)
	var report *Report
	go func() {
		var err error
		report, err = Setup(integ, opts)
		done <- err
	}()
	pause.waitAndRun(t, func() {
		if err := os.WriteFile(file, []byte(installed), 0o600); err != nil {
			t.Fatal(err)
		}
	})
	if err := <-done; err != nil {
		t.Fatalf("setup failed: %v", err)
	}
	if report.Status != "unchanged" {
		t.Fatalf("setup status = %q, want unchanged", report.Status)
	}
	if _, err := os.Stat(recordPath(state, "claude-code")); !os.IsNotExist(err) {
		t.Fatalf("setup recorded ownership of a file it did not create, stat err=%v", err)
	}
	if _, err := os.Stat(intentPath(state, "claude-code")); !os.IsNotExist(err) {
		t.Errorf("a commit that wrote nothing left a write intent behind, stat err=%v", err)
	}
	report, err := Unsetup(integ, opts)
	if err != nil {
		t.Fatalf("unsetup failed: %v", err)
	}
	if report.Status != "noop" {
		t.Errorf("unsetup status = %q, want noop", report.Status)
	}
	if got := readFile(t, file); got != installed {
		t.Errorf("unsetup deleted a file AMG never wrote:\n%s", got)
	}
}

// TestExtensionSetupDoesNotClaimForeignIdenticalFile proves the whole-file path
// behaves the same: an identical package.json AMG did not write stays unowned,
// and unsetup removes only the files AMG actually installed.
func TestExtensionSetupDoesNotClaimForeignIdenticalFile(t *testing.T) {
	source := repoExtensions(t)
	integ := mustIntegration(t, "pi")
	layout, err := layoutFor("pi")
	if err != nil {
		t.Fatal(err)
	}
	opts, root, state := newOptions(t, "pi")
	opts.ExtensionSource = source
	pkg := filepath.Join(root, layout.Dir)
	manifest, err := manifestBytes(layout)
	if err != nil {
		t.Fatal(err)
	}
	pause := newIntentPause(t, state, "pi")
	done := make(chan error, 1)
	var report *Report
	go func() {
		var err error
		report, err = Setup(integ, opts)
		done <- err
	}()
	pause.waitAndRun(t, func() {
		if err := os.MkdirAll(pkg, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(pkg, "package.json"), manifest, 0o644); err != nil {
			t.Fatal(err)
		}
	})
	if err := <-done; err != nil {
		t.Fatalf("setup failed: %v", err)
	}
	if report.Status != "installed" {
		t.Fatalf("setup status = %q, want installed for the remaining files", report.Status)
	}
	rec, err := loadRecord(state, "pi")
	if err != nil || rec == nil {
		t.Fatalf("record after setup = %v, %v", rec, err)
	}
	if _, ok := rec.file(filepath.Join(pkg, "package.json")); ok {
		t.Fatalf("setup recorded a package.json it did not write: %+v", rec.Files)
	}

	report, err = Unsetup(integ, opts)
	if err != nil {
		t.Fatalf("unsetup failed: %v", err)
	}
	if report.Status != "removed" {
		t.Fatalf("unsetup status = %q, want removed", report.Status)
	}
	if got := readFile(t, filepath.Join(pkg, "package.json")); got != string(manifest) {
		t.Errorf("unsetup deleted or changed a package.json AMG never wrote:\n%s", got)
	}
	if _, err := os.Stat(filepath.Join(pkg, "index.ts")); !os.IsNotExist(err) {
		t.Errorf("unsetup did not remove the file AMG installed, stat err=%v", err)
	}
}

func TestUnsetupRemovesOwnedMemberAfterHostRewritesSharedFile(t *testing.T) {
	integ := mustIntegration(t, "claude-code")
	opts, root, state := newOptions(t, "claude-code")
	file := filepath.Join(root, ".claude.json")
	if _, err := Setup(integ, opts); err != nil {
		t.Fatalf("setup failed: %v", err)
	}
	installed := readFile(t, file)
	var rewritten map[string]any
	if err := json.Unmarshal([]byte(installed), &rewritten); err != nil {
		t.Fatal(err)
	}
	rewritten["theme"] = "dark"
	content, err := json.Marshal(rewritten)
	if err != nil {
		t.Fatal(err)
	}
	replacement := filepath.Join(root, ".claude.json.replacement")
	if err := os.WriteFile(replacement, content, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(replacement, file); err != nil {
		t.Fatal(err)
	}

	report, err := Unsetup(integ, opts)
	if err != nil {
		t.Fatalf("unsetup failed: %v", err)
	}
	if report.Status != "removed" || report.ExitCode() != ExitOK {
		t.Fatalf("unsetup = status %q exit %d: %+v", report.Status, report.ExitCode(), report.Conflicts)
	}
	var remaining map[string]any
	if err := json.Unmarshal([]byte(readFile(t, file)), &remaining); err != nil {
		t.Fatal(err)
	}
	if len(remaining) != 1 || remaining["theme"] != "dark" {
		t.Errorf("unsetup did not preserve only the host's unrelated setting: %+v", remaining)
	}
	if _, err := os.Stat(recordPath(state, "claude-code")); !os.IsNotExist(err) {
		t.Errorf("completed uninstall retained its ownership record: %v", err)
	}
}

// TestRetargetedRootSymlinkCannotAuthorizeRemoval proves the config root is
// remembered by the directory it resolved to: a symlink that now points
// elsewhere is a different root, whether the evidence is an intent or a record.
func TestRetargetedRootSymlinkCannotAuthorizeRemoval(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	integ := mustIntegration(t, "claude-code")
	producer, producerRoot, _ := newOptions(t, "claude-code")
	if _, err := Setup(integ, producer); err != nil {
		t.Fatalf("producer setup failed: %v", err)
	}
	installed := readFile(t, filepath.Join(producerRoot, ".claude.json"))

	base := t.TempDir()
	rootA, rootB := filepath.Join(base, "a"), filepath.Join(base, "b")
	for _, dir := range []string{rootA, rootB} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	link := filepath.Join(base, "root")
	if err := os.Symlink(rootA, link); err != nil {
		t.Fatal(err)
	}
	state := t.TempDir()
	records := filepath.Join(state, recordDir)
	if err := os.MkdirAll(records, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(records, 0o700) })
	opts := Options{
		Harness:    "claude-code",
		ConfigRoot: link,
		StateDir:   state,
		GatewayURL: "http://127.0.0.1:17890",
		AMGBinary:  "/opt/amg/bin/amg",
	}

	// The commit lands but the record save fails, so only the write intent
	// survives — exactly the evidence a crash would leave.
	if _, err := Setup(integ, opts); err == nil {
		t.Fatalf("setup succeeded with an unwritable records directory")
	}
	if _, err := os.Stat(intentPath(state, "claude-code")); err != nil {
		t.Fatalf("the interrupted install left no write intent: %v", err)
	}
	if got := readFile(t, filepath.Join(rootA, ".claude.json")); got != installed {
		t.Fatalf("setup did not install into the directory the symlink named:\n%s", got)
	}
	if err := os.WriteFile(filepath.Join(rootB, ".claude.json"), []byte(installed), 0o600); err != nil {
		t.Fatal(err)
	}

	// Retarget the symlink; the intent's bytes are unchanged.
	if err := os.Remove(link); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(rootB, link); err != nil {
		t.Fatal(err)
	}
	report, err := Unsetup(integ, opts)
	if err != nil {
		t.Fatalf("unsetup through the retargeted root failed: %v", err)
	}
	if report.Status != "noop" {
		t.Fatalf("unsetup status = %q, want noop: %+v", report.Status, report.Conflicts)
	}
	if got := readFile(t, filepath.Join(rootB, ".claude.json")); got != installed {
		t.Errorf("unsetup deleted the other directory's user file:\n%s", got)
	}
	if _, err := os.Stat(filepath.Join(rootA, ".claude.json")); err != nil {
		t.Errorf("unsetup touched the installed directory: %v", err)
	}
	if _, err := os.Stat(intentPath(state, "claude-code")); err != nil {
		t.Errorf("another root's intent must stay visible: %v", err)
	}

	// The same boundary holds for a record that did survive.
	base2 := t.TempDir()
	rootC, rootD := filepath.Join(base2, "c"), filepath.Join(base2, "d")
	for _, dir := range []string{rootC, rootD} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	link2 := filepath.Join(base2, "root")
	if err := os.Symlink(rootC, link2); err != nil {
		t.Fatal(err)
	}
	optsC := opts
	optsC.ConfigRoot = link2
	optsC.StateDir = t.TempDir()
	if _, err := Setup(integ, optsC); err != nil {
		t.Fatalf("setup failed: %v", err)
	}
	if err := os.WriteFile(filepath.Join(rootD, ".claude.json"), []byte(installed), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(link2); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(rootD, link2); err != nil {
		t.Fatal(err)
	}
	report, err = Unsetup(integ, optsC)
	if err != nil {
		t.Fatalf("unsetup through the retargeted record root failed: %v", err)
	}
	if report.Status != "conflict" || report.ExitCode() != ExitConflict {
		t.Fatalf("unsetup = status %q exit %d, want a conflict", report.Status, report.ExitCode())
	}
	if got := readFile(t, filepath.Join(rootD, ".claude.json")); got != installed {
		t.Errorf("unsetup deleted the other directory's user file:\n%s", got)
	}
	if _, err := os.Stat(recordPath(optsC.StateDir, "claude-code")); err != nil {
		t.Errorf("record must survive a root refusal: %v", err)
	}
}

// TestUnsetupFinishesUpdateWhoseRecordSaveFailed proves an update whose
// ownership record never landed is still undone: the intent names the file AMG
// staged and its digest, so unsetup removes exactly that and not a conflict.
func TestUnsetupFinishesUpdateWhoseRecordSaveFailed(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	integ := mustIntegration(t, "claude-code")
	opts, root, state := newOptions(t, "claude-code")
	file := filepath.Join(root, ".claude.json")
	original := "{\n  \"mcpServers\": {\n    \"other\": {\"type\": \"stdio\"}\n  }\n}\n"
	if err := os.WriteFile(file, []byte(original), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Setup(integ, opts); err != nil {
		t.Fatalf("setup failed: %v", err)
	}
	records := filepath.Join(state, recordDir)
	if err := os.Chmod(records, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(records, 0o700) })

	updated := opts
	updated.GatewayURL = "http://127.0.0.1:17999"
	if _, err := Setup(integ, updated); err == nil {
		t.Fatalf("setup succeeded with an unwritable records directory")
	}
	if got := readFile(t, file); !strings.Contains(got, "17999") {
		t.Fatalf("the update was not committed before the record save failed:\n%s", got)
	}
	if _, err := os.Stat(intentPath(state, "claude-code")); err != nil {
		t.Fatalf("the committed update left no write intent: %v", err)
	}
	if err := os.Chmod(records, 0o700); err != nil {
		t.Fatal(err)
	}

	report, err := Unsetup(integ, opts)
	if err != nil {
		t.Fatalf("unsetup after the failed record save failed: %v", err)
	}
	if report.Status != "removed" {
		t.Fatalf("unsetup status = %q, want removed: %+v", report.Status, report.Conflicts)
	}
	if got := readFile(t, file); got != original {
		t.Errorf("unsetup did not restore the pre-install file:\n%s", got)
	}
	if _, err := os.Stat(intentPath(state, "claude-code")); !os.IsNotExist(err) {
		t.Errorf("intent must be cleared once consumed, stat err=%v", err)
	}
}

// TestSecondRootWaitsForLockAndNeverOverwritesOwnership proves the record is
// read under the writer lock: a run for another root that waited for the lock
// sees the ownership that run left, refuses, and never clobbers it.
func TestSecondRootWaitsForLockAndNeverOverwritesOwnership(t *testing.T) {
	integ := mustIntegration(t, "claude-code")
	optsA, rootA, state := newOptions(t, "claude-code")
	optsB := optsA
	optsB.ConfigRoot = t.TempDir()
	pause := newIntentPause(t, state, "claude-code")

	type result struct {
		report *Report
		err    error
	}
	doneA := make(chan result, 1)
	go func() {
		report, err := Setup(integ, optsA)
		doneA <- result{report, err}
	}()
	doneB := make(chan result, 1)
	pause.waitAndRun(t, func() {
		// The first run holds the writer lock while it is paused here, so the
		// second run can only block on it.
		go func() {
			report, err := Setup(integ, optsB)
			doneB <- result{report, err}
		}()
		time.Sleep(250 * time.Millisecond)
	})
	if a := <-doneA; a.err != nil {
		t.Fatalf("first root setup failed: %v", a.err)
	}
	b := <-doneB
	if b.err != nil {
		t.Fatalf("second root setup errored: %v", b.err)
	}
	if b.report.Status != "conflict" || b.report.ExitCode() != ExitConflict {
		t.Fatalf("second root setup = status %q exit %d, want a conflict", b.report.Status, b.report.ExitCode())
	}
	if _, err := os.Stat(filepath.Join(optsB.ConfigRoot, ".claude.json")); !os.IsNotExist(err) {
		t.Errorf("the second root wrote while another root owned the state directory, stat err=%v", err)
	}
	rec, err := loadRecord(state, "claude-code")
	if err != nil || rec == nil {
		t.Fatalf("record after both runs = %v, %v", rec, err)
	}
	if !rec.RootIdentity.sameAs(rootA) {
		t.Errorf("the second root overwrote the first root's ownership record: %+v", rec)
	}

	report, err := Unsetup(integ, optsA)
	if err != nil {
		t.Fatalf("unsetup of the owning root failed: %v", err)
	}
	if report.Status != "removed" {
		t.Errorf("unsetup of the owning root = status %q, want removed", report.Status)
	}
}

// TestUnverifiableIntentBlocksUnsetup proves an intent whose staged file cannot
// be verified at the target blocks removal instead of authorizing it: nothing
// is deleted, and the evidence stays visible for the operator.
func TestUnverifiableIntentBlocksUnsetup(t *testing.T) {
	integ := mustIntegration(t, "claude-code")
	producer, producerRoot, _ := newOptions(t, "claude-code")
	if _, err := Setup(integ, producer); err != nil {
		t.Fatalf("producer setup failed: %v", err)
	}
	prodFile := filepath.Join(producerRoot, ".claude.json")
	producerFR, ok := recordFile(t, producer.StateDir, prodFile)
	if !ok {
		t.Fatalf("producer record has no entry for %s", prodFile)
	}

	opts, root, state := newOptions(t, "claude-code")
	file := filepath.Join(root, ".claude.json")
	foreign := "{\n  \"numStartups\": 9\n}\n"
	if err := os.WriteFile(file, []byte(foreign), 0o600); err != nil {
		t.Fatal(err)
	}
	// A crash between staging and the rename would leave exactly this: an
	// intent naming a file identity that is not at the target.
	decoy := filepath.Join(root, "decoy.json")
	if err := os.WriteFile(decoy, []byte("{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	decoyIdent, err := fileIdentity(decoy)
	if err != nil {
		t.Fatal(err)
	}
	staged := producerFR
	staged.Path = file
	staged.Identity = &decoyIdent
	staged.FileCreated = false
	if _, err := recordWriteIntent(opts, "claude-code", staged); err != nil {
		t.Fatal(err)
	}

	report, err := Unsetup(integ, opts)
	if err != nil {
		t.Fatalf("unsetup failed: %v", err)
	}
	if report.Status != "conflict" || report.ExitCode() != ExitConflict {
		t.Fatalf("unsetup = status %q exit %d, want a conflict", report.Status, report.ExitCode())
	}
	if got := readFile(t, file); got != foreign {
		t.Errorf("unsetup touched a file it could not prove it wrote:\n%s", got)
	}
	if _, err := os.Stat(intentPath(state, "claude-code")); err != nil {
		t.Errorf("the unverifiable intent must stay visible for the operator: %v", err)
	}
}

// TestStaleIntentDoesNotBlockRecordedRemoval proves an intent whose write never
// landed is not mistaken for a conflict while the record itself still proves
// every byte: the removal proceeds.
func TestStaleIntentDoesNotBlockRecordedRemoval(t *testing.T) {
	integ := mustIntegration(t, "claude-code")
	opts, root, state := newOptions(t, "claude-code")
	file := filepath.Join(root, ".claude.json")
	original := "{\n  \"numStartups\": 2\n}\n"
	if err := os.WriteFile(file, []byte(original), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Setup(integ, opts); err != nil {
		t.Fatalf("setup failed: %v", err)
	}
	fr, ok := recordFile(t, state, file)
	if !ok {
		t.Fatalf("record has no entry for %s", file)
	}
	// The staged file of the losing attempt is a different file that never
	// reached the target, exactly as a crash before the rename would leave it.
	decoy := filepath.Join(root, "decoy.json")
	if err := os.WriteFile(decoy, []byte("{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	decoyIdent, err := fileIdentity(decoy)
	if err != nil {
		t.Fatal(err)
	}
	stale := fr
	stale.Identity = &decoyIdent
	if _, err := recordWriteIntent(opts, "claude-code", stale); err != nil {
		t.Fatal(err)
	}

	report, err := Unsetup(integ, opts)
	if err != nil {
		t.Fatalf("unsetup failed: %v", err)
	}
	if report.Status != "removed" {
		t.Fatalf("unsetup status = %q, want removed: %+v", report.Status, report.Conflicts)
	}
	if got := readFile(t, file); got != original {
		t.Errorf("unsetup did not restore the file:\n%s", got)
	}
	if _, err := os.Stat(intentPath(state, "claude-code")); !os.IsNotExist(err) {
		t.Errorf("a consumed intent must be cleared, stat err=%v", err)
	}
}

// recordFile loads one file record from a state directory's ownership record.
func recordFile(t *testing.T, stateDir, path string) (FileRecord, bool) {
	t.Helper()
	rec, err := loadRecord(stateDir, "claude-code")
	if err != nil {
		t.Fatal(err)
	}
	if rec == nil {
		t.Fatalf("no ownership record in %s", stateDir)
	}
	return rec.file(path)
}

// TestSetupRetryDoesNotClaimTheForeignFileItMergedInto proves the retry records
// the target as pre-existing: AMG inserted one member into a file another
// writer created, so unsetup must not delete that file when its member is gone.
func TestSetupRetryDoesNotClaimTheForeignFileItMergedInto(t *testing.T) {
	integ := mustIntegration(t, "claude-code")
	opts, root, state := newOptions(t, "claude-code")
	file := filepath.Join(root, ".claude.json")
	foreign := "{\"numStartups\": 11}"
	pause := newIntentPause(t, state, "claude-code")
	done := make(chan error, 1)
	var report *Report
	go func() {
		var err error
		report, err = Setup(integ, opts)
		done <- err
	}()
	pause.waitAndRun(t, func() {
		if err := os.WriteFile(file, []byte(foreign), 0o600); err != nil {
			t.Fatal(err)
		}
	})
	if err := <-done; err != nil {
		t.Fatalf("setup failed: %v", err)
	}
	if report.Status != "installed" {
		t.Fatalf("setup status = %q, want installed", report.Status)
	}
	rec, err := loadRecord(state, "claude-code")
	if err != nil || rec == nil {
		t.Fatalf("record after setup = %v, %v", rec, err)
	}
	fr, ok := rec.file(file)
	if !ok {
		t.Fatalf("record has no entry for %s", file)
	}
	if fr.FileCreated {
		t.Fatalf("record claims AMG created a file another writer created: %+v", fr)
	}

	report, err = Unsetup(integ, opts)
	if err != nil {
		t.Fatalf("unsetup failed: %v", err)
	}
	if report.Status != "removed" {
		t.Fatalf("unsetup status = %q, want removed: %+v", report.Status, report.Conflicts)
	}
	if got := readFile(t, file); got != foreign {
		t.Errorf("unsetup did not leave the other writer's file exactly as it was:\n%s", got)
	}
}

// TestSetupRetryKeepsForeignContainerOwnership proves the intent follows the
// edit a retry actually applied: a container another writer added between AMG's
// read and its commit is not recorded as AMG's, so unsetup preserves it.
func TestSetupRetryKeepsForeignContainerOwnership(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	integ := mustIntegration(t, "claude-code")
	opts, root, state := newOptions(t, "claude-code")
	file := filepath.Join(root, ".claude.json")
	if err := os.WriteFile(file, []byte("{\n  \"numStartups\": 5\n}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	// A second writer adds the container while AMG is parked before its commit.
	foreign := "{\n  \"numStartups\": 5,\n  \"mcpServers\": {}\n}\n"
	records := filepath.Join(state, recordDir)
	if err := os.MkdirAll(records, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(records, 0o700) })

	pause := newIntentPause(t, state, "claude-code")
	done := make(chan error, 1)
	go func() {
		_, err := Setup(integ, opts)
		done <- err
	}()
	pause.waitAndRun(t, func() {
		if err := os.WriteFile(file, []byte(foreign), 0o600); err != nil {
			t.Fatal(err)
		}
	})
	if err := <-done; err == nil {
		t.Fatalf("setup succeeded with an unwritable records directory")
	}
	intent, err := loadIntent(state, "claude-code")
	if err != nil || intent == nil {
		t.Fatalf("the committed write left no intent: %v, %v", intent, err)
	}
	staged, ok := findFileRecord(intent.Files, file)
	if !ok {
		t.Fatalf("intent has no entry for %s", file)
	}
	if len(staged.CreatedContainers) != 0 {
		t.Fatalf("intent still claims containers another writer created: %v", staged.CreatedContainers)
	}

	if err := os.Chmod(records, 0o700); err != nil {
		t.Fatal(err)
	}
	report, err := Unsetup(integ, opts)
	if err != nil {
		t.Fatalf("unsetup failed: %v", err)
	}
	if report.Status != "removed" {
		t.Fatalf("unsetup status = %q, want removed: %+v", report.Status, report.Conflicts)
	}
	if got := readFile(t, file); got != foreign {
		t.Errorf("unsetup removed a container the other writer created:\n%s", got)
	}
}

// TestSetupRefusesToOverwriteUnverifiableIntent proves a new write never
// replaces evidence it cannot verify: when the target no longer matches an
// unfinished install, setup reports a conflict, writes nothing, and keeps the
// intent instead of silently adopting the path.
func TestSetupRefusesToOverwriteUnverifiableIntent(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	integ := mustIntegration(t, "claude-code")
	cases := []struct {
		name    string
		breakIt func(t *testing.T, file string)
		gone    bool
	}{
		{
			name: "target replaced",
			breakIt: func(t *testing.T, file string) {
				if err := os.WriteFile(file, []byte("{\n  \"numStartups\": 21\n}\n"), 0o600); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "target missing",
			breakIt: func(t *testing.T, file string) {
				if err := os.Remove(file); err != nil {
					t.Fatal(err)
				}
			},
			gone: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts, root, state := newOptions(t, "claude-code")
			file := filepath.Join(root, ".claude.json")
			records := filepath.Join(state, recordDir)
			if err := os.MkdirAll(records, 0o500); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Chmod(records, 0o700) })

			// A real interrupted install: the target holds AMG's bytes, the
			// record save failed, and the intent proves both.
			if _, err := Setup(integ, opts); err == nil {
				t.Fatalf("setup succeeded with an unwritable records directory")
			}
			if _, err := os.Stat(intentPath(state, "claude-code")); err != nil {
				t.Fatalf("the committed write left no intent: %v", err)
			}
			tc.breakIt(t, file)
			before := ""
			if !tc.gone {
				before = readFile(t, file)
			}
			if err := os.Chmod(records, 0o700); err != nil {
				t.Fatal(err)
			}

			report, err := Setup(integ, opts)
			if err != nil {
				t.Fatalf("setup errored instead of reporting a conflict: %v", err)
			}
			if report.Status != "conflict" || report.ExitCode() != ExitConflict {
				t.Fatalf("setup = status %q exit %d, want a conflict", report.Status, report.ExitCode())
			}
			if tc.gone {
				if _, err := os.Stat(file); !os.IsNotExist(err) {
					t.Errorf("setup rewrote a target whose unfinished write could not be verified, stat err=%v", err)
				}
			} else if got := readFile(t, file); got != before {
				t.Errorf("setup overwrote a target whose unfinished write could not be verified:\n%s", got)
			}
			if _, err := os.Stat(intentPath(state, "claude-code")); err != nil {
				t.Errorf("the unverifiable intent must stay visible for the operator: %v", err)
			}
			if _, err := os.Stat(recordPath(state, "claude-code")); !os.IsNotExist(err) {
				t.Errorf("setup recorded ownership despite the unverifiable intent, stat err=%v", err)
			}
		})
	}
}

func TestInspectDriftTracksVersionDigestAndDiskChanges(t *testing.T) {
	integ := mustIntegration(t, "claude-code")
	opts, root, state := newOptions(t, "claude-code")

	// Uninstalled harness reports no drift.
	drift, err := InspectDrift(integ, opts)
	if err != nil {
		t.Fatalf("InspectDrift on uninstalled failed: %v", err)
	}
	if drift.Installed || drift.NeedsUpgrade || drift.CurrentVersion != version.Get() {
		t.Fatalf("unexpected uninstalled drift: %+v", drift)
	}

	// Fresh --no-prompt install stamps version + digest and reports no drift.
	report, err := Setup(integ, opts)
	if err != nil || report.Status != "installed" {
		t.Fatalf("setup failed: status=%q err=%v", report.Status, err)
	}
	rec, err := loadRecord(state, "claude-code")
	if err != nil || rec == nil {
		t.Fatalf("loadRecord failed: %v", err)
	}
	if rec.InstalledVersion != version.Get() || rec.ArtifactDigest == "" {
		t.Fatalf("record missing version/digest metadata: %+v", rec)
	}
	drift, err = InspectDrift(integ, Options{StateDir: state})
	if err != nil {
		t.Fatalf("InspectDrift after install failed: %v", err)
	}
	if !drift.Installed || drift.NeedsUpgrade || drift.Reason != "" || drift.CurrentDigest != rec.ArtifactDigest {
		t.Fatalf("unexpected clean drift: %+v", drift)
	}

	// Gateway URL change is flagged cleanly.
	drift, err = InspectDrift(integ, Options{StateDir: state, GatewayURL: "http://127.0.0.1:29999"})
	if err != nil {
		t.Fatalf("InspectDrift gateway mismatch failed: %v", err)
	}
	if !drift.NeedsUpgrade || drift.Reason != "gateway_url_mismatch" {
		t.Fatalf("want gateway_url_mismatch, got %+v", drift)
	}

	// Legacy record missing metadata reports missing_version_metadata without mutating disk.
	rec.InstalledVersion = ""
	rec.ArtifactDigest = ""
	if err := saveRecord(state, rec); err != nil {
		t.Fatal(err)
	}
	beforeLegacy := readFile(t, recordPath(state, "claude-code"))
	drift, err = InspectDrift(integ, Options{StateDir: state})
	if err != nil {
		t.Fatalf("InspectDrift legacy failed: %v", err)
	}
	if !drift.Installed || !drift.NeedsUpgrade || drift.Reason != "missing_version_metadata" {
		t.Fatalf("want missing_version_metadata, got %+v", drift)
	}
	if got := readFile(t, recordPath(state, "claude-code")); got != beforeLegacy {
		t.Errorf("InspectDrift mutated record on disk")
	}

	// Re-running Setup upgrades legacy record metadata and clears drift.
	report, err = Setup(integ, opts)
	if err != nil || report.Status != "unchanged" {
		t.Fatalf("upgrade setup failed: status=%q err=%v", report.Status, err)
	}
	rec, err = loadRecord(state, "claude-code")
	if err != nil || rec == nil {
		t.Fatalf("loadRecord after upgrade failed: %v", err)
	}
	if rec.InstalledVersion != version.Get() || rec.ArtifactDigest == "" {
		t.Fatalf("record missing upgraded metadata: %+v", rec)
	}

	// Version mismatch is detected.
	rec.InstalledVersion = "0.0.1-old"
	if err := saveRecord(state, rec); err != nil {
		t.Fatal(err)
	}
	drift, err = InspectDrift(integ, Options{StateDir: state})
	if err != nil {
		t.Fatalf("InspectDrift version mismatch failed: %v", err)
	}
	if !drift.NeedsUpgrade || drift.Reason != "version_mismatch" {
		t.Fatalf("want version_mismatch, got %+v", drift)
	}

	// Artifact digest mismatch is detected.
	rec.InstalledVersion = version.Get()
	rec.ArtifactDigest = "0000000000000000000000000000000000000000000000000000000000000000"
	if err := saveRecord(state, rec); err != nil {
		t.Fatal(err)
	}
	drift, err = InspectDrift(integ, Options{StateDir: state})
	if err != nil {
		t.Fatalf("InspectDrift digest mismatch failed: %v", err)
	}
	if !drift.NeedsUpgrade || drift.Reason != "artifact_digest_mismatch" {
		t.Fatalf("want artifact_digest_mismatch, got %+v", drift)
	}

	// On-disk modification of managed file is detected.
	rec.ArtifactDigest = computeRecordArtifactDigest(rec)
	if err := saveRecord(state, rec); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, ".claude.json"), []byte(`{"mcpServers":{"amg":{"type":"stdio","command":"/other"}}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	drift, err = InspectDrift(integ, Options{StateDir: state})
	if err != nil {
		t.Fatalf("InspectDrift disk edit failed: %v", err)
	}
	if !drift.NeedsUpgrade || drift.Reason != "managed_file_modified" {
		t.Fatalf("want managed_file_modified, got %+v", drift)
	}

	// ListInstalledRecords & SyncOptionsForInstalled helpers.
	installed, err := ListInstalledRecords(state)
	if err != nil {
		t.Fatalf("ListInstalledRecords failed: %v", err)
	}
	if len(installed) != 1 || installed[0] != "claude-code" {
		t.Fatalf("installed = %v, want [claude-code]", installed)
	}
	syncOpts, found, err := SyncOptionsForInstalled(integ, state, "http://127.0.0.1:28888", "", opts.AMGBinary, "")
	if err != nil || !found {
		t.Fatalf("SyncOptionsForInstalled failed: found=%v err=%v", found, err)
	}
	if syncOpts.ConfigRoot != root || syncOpts.GatewayURL != "http://127.0.0.1:28888" || !syncOpts.NoPrompt || syncOpts.TokenFile != "" {
		t.Fatalf("unexpected syncOpts: %+v", syncOpts)
	}
}
