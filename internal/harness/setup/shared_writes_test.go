package setup

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// codexOptions returns codex options with the shipped extension sources, which
// every codex setup needs before it can write the bridge and hook script.
func codexOptions(t *testing.T) (Options, string) {
	t.Helper()
	opts, root, _ := newOptions(t, "codex")
	opts.ExtensionSource = repoExtensions(t)
	return opts, root
}

// rewriteAtomically replaces path the way an editor or a git checkout does:
// a fresh file is renamed over it, so the inode changes but the bytes AMG owns
// inside it are untouched.
func rewriteAtomically(t *testing.T, path, content string) {
	t.Helper()
	tmp := path + ".foreign-writer"
	if err := os.WriteFile(tmp, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatal(err)
	}
}

func mustConflict(t *testing.T, report *Report, path string) Conflict {
	t.Helper()
	for _, conflict := range report.Conflicts {
		if conflict.Path == path {
			return conflict
		}
	}
	t.Fatalf("no conflict names %s: %+v", path, report.Conflicts)
	return Conflict{}
}

// TestForeignTOMLTableDetection proves table ownership is decided by TOML
// syntax, not by a byte search: text that merely spells the header in a comment
// or a string is not a definition, and a definition written as an inline or
// dotted key is not missed.
func TestForeignTOMLTableDetection(t *testing.T) {
	table := []string{"mcp_servers", "amg"}
	cases := []struct {
		name string
		doc  string
		want bool
	}{
		{"absent", "model = \"gpt-5-codex\"\n", false},
		{"comment only", "# AMG writes [mcp_servers.amg] at the end\nmodel = \"x\"\n", false},
		{"string only", "note = \"see [mcp_servers.amg]\"\n", false},
		{"multiline string", "note = \"\"\"\n[mcp_servers.amg]\n\"\"\"\n", false},
		{"other server", "[mcp_servers.other]\ncommand = \"node\"\n", false},
		{"explicit table", "[mcp_servers.amg]\ncommand = \"other\"\n", true},
		{"inline under parent", "[mcp_servers]\namg = { command = \"other\" }\n", true},
		{"dotted key", "mcp_servers.amg.command = \"other\"\n", true},
		{"quoted dotted key", "\"mcp_servers\".amg.command = \"other\"\n", true},
		{"array of tables", "[[mcp_servers.amg]]\ncommand = \"other\"\n", true},
		{"subtable", "[mcp_servers.amg.env]\nTOKEN = \"x\"\n", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tomlDefinesTable([]byte(tc.doc), table)
			if err != nil {
				t.Fatalf("failed to parse the fixture: %v", err)
			}
			if got != tc.want {
				t.Errorf("tomlDefinesTable = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestCodexSetupIgnoresTableTextInCommentsAndStrings proves a config that only
// mentions the table in a comment or a string still gets the AMG block, and
// that unsetup returns it byte for byte.
func TestCodexSetupIgnoresTableTextInCommentsAndStrings(t *testing.T) {
	opts, root := codexOptions(t)
	integ := mustIntegration(t, "codex")
	configFile := filepath.Join(root, "config.toml")
	original := "model = \"gpt-5-codex\"\n# AMG writes [mcp_servers.amg] below\nnote = \"read [mcp_servers.amg]\"\n"
	if err := os.WriteFile(configFile, []byte(original), 0o644); err != nil {
		t.Fatal(err)
	}

	report, err := Setup(integ, opts)
	if err != nil {
		t.Fatalf("setup failed: %v", err)
	}
	if report.Status != "installed" {
		t.Fatalf("setup status = %q conflicts %+v", report.Status, report.Conflicts)
	}
	installed := readFile(t, configFile)
	if !strings.HasPrefix(installed, original) {
		t.Errorf("setup rewrote the foreign prefix:\n%s", installed)
	}
	if !strings.Contains(installed, blockBegin("mcp")) {
		t.Errorf("setup did not install the AMG table:\n%s", installed)
	}

	if _, err := Unsetup(integ, opts); err != nil {
		t.Fatalf("unsetup failed: %v", err)
	}
	if got := readFile(t, configFile); got != original {
		t.Errorf("unsetup did not restore the config byte for byte\nwant:\n%s\ngot:\n%s", original, got)
	}
}

// TestCodexSetupRefusesForeignAmgTable proves an existing amg table written as
// an inline table under its parent, or as dotted keys, stops the install
// instead of producing a document with two definitions of the same table.
func TestCodexSetupRefusesForeignAmgTable(t *testing.T) {
	docs := map[string]string{
		"inline under parent": "model = \"gpt-5-codex\"\n\n[mcp_servers]\namg = { command = \"other-amg\" }\n",
		"dotted key":          "mcp_servers.amg.command = \"other-amg\"\n",
	}
	for name, doc := range docs {
		t.Run(name, func(t *testing.T) {
			opts, root := codexOptions(t)
			integ := mustIntegration(t, "codex")
			configFile := filepath.Join(root, "config.toml")
			if err := os.WriteFile(configFile, []byte(doc), 0o644); err != nil {
				t.Fatal(err)
			}
			report, err := Setup(integ, opts)
			if err != nil {
				t.Fatalf("setup failed: %v", err)
			}
			// The hook file is still written after the config conflict, so the
			// status describes the last write; the exit code is the contract.
			if report.ExitCode() != ExitConflict {
				t.Fatalf("setup exit code = %d, want a conflict: %+v", report.ExitCode(), report.Conflicts)
			}
			mustConflict(t, report, configFile)
			if got := readFile(t, configFile); got != doc {
				t.Errorf("setup rewrote a document it could not own:\n%s", got)
			}
		})
	}
}

// TestCodexUnsetupRemovesHooksFileItCreated proves a hooks.json AMG created
// disappears again: the empty array and the object around it are containers
// AMG made, so pruning them leaves nothing to keep.
func TestCodexUnsetupRemovesHooksFileItCreated(t *testing.T) {
	opts, root := codexOptions(t)
	integ := mustIntegration(t, "codex")
	configFile := filepath.Join(root, "config.toml")
	hooksFile := filepath.Join(root, "hooks.json")
	if _, err := os.Stat(hooksFile); !os.IsNotExist(err) {
		t.Fatalf("the fixture must start without hooks.json, stat err=%v", err)
	}

	if _, err := Setup(integ, opts); err != nil {
		t.Fatalf("setup failed: %v", err)
	}
	if !strings.Contains(readFile(t, hooksFile), "session_start.sh") {
		t.Fatalf("setup did not install the AMG hook:\n%s", readFile(t, hooksFile))
	}

	report, err := Unsetup(integ, opts)
	if err != nil {
		t.Fatalf("unsetup failed: %v", err)
	}
	if report.Status != "removed" {
		t.Fatalf("unsetup status = %q conflicts %+v", report.Status, report.Conflicts)
	}
	for _, path := range []string{hooksFile, configFile} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Errorf("a file AMG created alone must be gone: %s, stat err=%v", path, err)
		}
	}
	if _, err := os.Stat(filepath.Join(root, "amg")); !os.IsNotExist(err) {
		t.Errorf("the amg directory must be pruned once it is empty, stat err=%v", err)
	}
}

// TestCodexUnsetupKeepsForeignEmptyHookArray proves an array someone else
// created stays: only the item AMG added is removed, so an empty SessionStart
// array the user wrote is still there afterwards.
func TestCodexUnsetupKeepsForeignEmptyHookArray(t *testing.T) {
	opts, root := codexOptions(t)
	integ := mustIntegration(t, "codex")
	hooksFile := filepath.Join(root, "hooks.json")
	original := "{\n  \"hooks\": {\n    \"SessionStart\": []\n  }\n}\n"
	if err := os.WriteFile(hooksFile, []byte(original), 0o600); err != nil {
		t.Fatal(err)
	}

	if _, err := Setup(integ, opts); err != nil {
		t.Fatalf("setup failed: %v", err)
	}
	if !strings.Contains(readFile(t, hooksFile), "session_start.sh") {
		t.Fatalf("setup did not install the AMG hook:\n%s", readFile(t, hooksFile))
	}

	if _, err := Unsetup(integ, opts); err != nil {
		t.Fatalf("unsetup failed: %v", err)
	}
	if got := readFile(t, hooksFile); got != original {
		t.Errorf("unsetup pruned a container it did not create\nwant:\n%s\ngot:\n%s", original, got)
	}
}

// TestCodexUnsetupRemovesRegionsAfterForeignAtomicRewrite proves a shared file
// rewritten by another writer around AMG's regions still gives them up: the
// recorded region digests decide, not the file's identity, and the foreign
// content that replaced the file survives.
func TestCodexUnsetupRemovesRegionsAfterForeignAtomicRewrite(t *testing.T) {
	opts, root := codexOptions(t)
	integ := mustIntegration(t, "codex")
	configFile := filepath.Join(root, "config.toml")
	hooksFile := filepath.Join(root, "hooks.json")
	configOriginal := "model = \"gpt-5-codex\"\n"
	hooksOriginal := "{\n  \"hooks\": {\n    \"Stop\": []\n  }\n}\n"
	if err := os.WriteFile(configFile, []byte(configOriginal), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(hooksFile, []byte(hooksOriginal), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Setup(integ, opts); err != nil {
		t.Fatalf("setup failed: %v", err)
	}

	// An editor or checkout replaces both files and adds content of its own.
	rewriteAtomically(t, configFile, readFile(t, configFile)+"# user note\n")
	installedHooks := readFile(t, hooksFile)
	rewriteAtomically(t, hooksFile, strings.Replace(installedHooks, "{\n", "{\n  \"_note\": true,\n", 1))

	report, err := Unsetup(integ, opts)
	if err != nil {
		t.Fatalf("unsetup failed: %v", err)
	}
	if report.Status != "removed" {
		t.Fatalf("unsetup status = %q conflicts %+v", report.Status, report.Conflicts)
	}
	if got, want := readFile(t, configFile), configOriginal+"# user note\n"; got != want {
		t.Errorf("unsetup did not restore the TOML around the foreign edit\nwant:\n%s\ngot:\n%s", want, got)
	}
	got := readFile(t, hooksFile)
	if !strings.Contains(got, `"_note": true`) || !strings.Contains(got, `"Stop": []`) {
		t.Errorf("unsetup dropped the foreign hooks content:\n%s", got)
	}
	if strings.Contains(got, "session_start.sh") {
		t.Errorf("unsetup left the AMG hook in place:\n%s", got)
	}
}

// TestCodexUnsetupKeepsScriptsWhileHookReferencesThem proves a hook another
// writer changed is not silently forgotten: the shared cleanup leaves it in
// place, and the script it still names is preserved with an explicit conflict.
func TestCodexUnsetupKeepsScriptsWhileHookReferencesThem(t *testing.T) {
	opts, root := codexOptions(t)
	integ := mustIntegration(t, "codex")
	hooksFile := filepath.Join(root, "hooks.json")
	startPath := filepath.Join(root, "amg", "session_start.sh")
	if _, err := Setup(integ, opts); err != nil {
		t.Fatalf("setup failed: %v", err)
	}
	installed := readFile(t, hooksFile)
	modified := strings.Replace(installed, "bash '", "bash -x '", 1)
	if modified == installed {
		t.Fatalf("the fixture did not change the hook:\n%s", installed)
	}
	rewriteAtomically(t, hooksFile, modified)

	report, err := Unsetup(integ, opts)
	if err != nil {
		t.Fatalf("unsetup failed: %v", err)
	}
	if report.Status != "conflict" {
		t.Fatalf("unsetup status = %q, want conflict: %+v", report.Status, report.Conflicts)
	}
	conflict := mustConflict(t, report, startPath)
	if !strings.Contains(conflict.Reason, hooksFile) {
		t.Errorf("the conflict does not name the file that still references the script: %+v", conflict)
	}
	if got := readFile(t, hooksFile); got != modified {
		t.Errorf("unsetup touched a hook it does not own:\n%s", got)
	}
	if _, err := os.Stat(startPath); err != nil {
		t.Errorf("the script a live hook names must be preserved: %v", err)
	}
}

// TestJSONArrayItemWriteIntentSurvivesRecordSaveFailure proves the array-item
// write is staged before the rename and can be finished later: the ownership
// save fails after the target commit, and the surviving intent still names the
// exact entry and containers, so unsetup restores the original file.
func TestJSONArrayItemWriteIntentSurvivesRecordSaveFailure(t *testing.T) {
	integ := mustIntegration(t, "codex")
	root, state := t.TempDir(), t.TempDir()
	hooksFile := filepath.Join(root, "hooks.json")
	original := "{\n  \"hooks\": {}\n}\n"
	if err := os.WriteFile(hooksFile, []byte(original), 0o600); err != nil {
		t.Fatal(err)
	}
	// A regular file where the record directory belongs makes the ownership
	// save fail after the target was committed, like a crash in that window.
	if err := os.WriteFile(filepath.Join(state, recordDir), []byte("blocked\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	opts := Options{
		Harness:    "codex",
		ConfigRoot: root,
		StateDir:   state,
		GatewayURL: "http://127.0.0.1:17890",
		AMGBinary:  "/opt/amg/bin/amg",
		NoPrompt:   true,
	}
	item := []byte(`{"hooks":[{"type":"command","command":"echo amg","timeout":30}]}`)
	if err := applyJSONArrayItem(integ, opts, newReport("setup", integ, opts), nil, hooksFile, []string{"hooks", "SessionStart"}, item, 0o600); err == nil {
		t.Fatal("the ownership save must fail while the record path is a file")
	}
	if !strings.Contains(readFile(t, hooksFile), "echo amg") {
		t.Fatalf("the hook should have landed before the record save failed:\n%s", readFile(t, hooksFile))
	}
	intent, err := loadIntent(state, "codex")
	if err != nil {
		t.Fatalf("failed to load the write intent: %v", err)
	}
	if intent == nil || len(intent.Files) != 1 {
		t.Fatalf("no write intent survived the failed record save: %+v", intent)
	}
	staged := intent.Files[0]
	if staged.Path != hooksFile {
		t.Errorf("the intent names %s, want %s", staged.Path, hooksFile)
	}
	if len(staged.CreatedContainers) != 1 || staged.CreatedContainers[0] != "hooks.SessionStart" {
		t.Errorf("the intent does not name the container AMG created: %+v", staged.CreatedContainers)
	}

	if err := os.Remove(filepath.Join(state, recordDir)); err != nil {
		t.Fatal(err)
	}
	report, err := Unsetup(integ, opts)
	if err != nil {
		t.Fatalf("unsetup failed: %v", err)
	}
	if report.Status != "removed" {
		t.Fatalf("unsetup status = %q conflicts %+v", report.Status, report.Conflicts)
	}
	if got := readFile(t, hooksFile); got != original {
		t.Errorf("unsetup did not finish the interrupted install\nwant:\n%s\ngot:\n%s", original, got)
	}
}

// TestSharedConfigSymlinksAreRefused proves a dotfiles symlink is preserved and
// reported instead of being replaced by a regular file.
func TestSharedConfigSymlinksAreRefused(t *testing.T) {
	dotfiles := t.TempDir()
	t.Run("toml", func(t *testing.T) {
		opts, root := codexOptions(t)
		integ := mustIntegration(t, "codex")
		realConfig := filepath.Join(dotfiles, "config.toml")
		original := "model = \"gpt-5-codex\"\n"
		if err := os.WriteFile(realConfig, []byte(original), 0o644); err != nil {
			t.Fatal(err)
		}
		link := filepath.Join(root, "config.toml")
		if err := os.Symlink(realConfig, link); err != nil {
			t.Fatal(err)
		}

		report, err := Setup(integ, opts)
		if err != nil {
			t.Fatalf("setup failed: %v", err)
		}
		if report.ExitCode() != ExitConflict {
			t.Fatalf("setup exit code = %d, want a conflict: %+v", report.ExitCode(), report.Conflicts)
		}
		mustConflict(t, report, link)
		if info, err := os.Lstat(link); err != nil || info.Mode()&os.ModeSymlink == 0 {
			t.Fatalf("the symlink was replaced, lstat err=%v", err)
		}
		if got := readFile(t, realConfig); got != original {
			t.Errorf("setup wrote through the link:\n%s", got)
		}
	})

	t.Run("hooks", func(t *testing.T) {
		opts, root := codexOptions(t)
		integ := mustIntegration(t, "codex")
		realHooks := filepath.Join(dotfiles, "hooks.json")
		original := "{\n  \"hooks\": {}\n}\n"
		if err := os.WriteFile(realHooks, []byte(original), 0o600); err != nil {
			t.Fatal(err)
		}
		link := filepath.Join(root, "hooks.json")
		if err := os.Symlink(realHooks, link); err != nil {
			t.Fatal(err)
		}

		report, err := Setup(integ, opts)
		if err != nil {
			t.Fatalf("setup failed: %v", err)
		}
		if report.ExitCode() != ExitConflict {
			t.Fatalf("setup exit code = %d, want a conflict: %+v", report.ExitCode(), report.Conflicts)
		}
		mustConflict(t, report, link)
		if info, err := os.Lstat(link); err != nil || info.Mode()&os.ModeSymlink == 0 {
			t.Fatalf("the symlink was replaced, lstat err=%v", err)
		}
		if got := readFile(t, realHooks); got != original {
			t.Errorf("setup wrote through the link:\n%s", got)
		}
	})
}

// TestUnsetupRestoresFileWithoutFinalNewline proves the newline appending a
// block needed is remembered and dropped again, so a config that did not end
// with one still does not after unsetup.
func TestUnsetupRestoresFileWithoutFinalNewline(t *testing.T) {
	opts, root := codexOptions(t)
	opts.NoPrompt = false
	integ := mustIntegration(t, "codex")
	configFile := filepath.Join(root, "config.toml")
	original := "model = \"gpt-5-codex\""
	if err := os.WriteFile(configFile, []byte(original), 0o644); err != nil {
		t.Fatal(err)
	}

	report, err := Setup(integ, opts)
	if err != nil {
		t.Fatalf("setup failed: %v", err)
	}
	if report.Status != "installed" {
		t.Fatalf("setup status = %q conflicts %+v", report.Status, report.Conflicts)
	}
	installed := readFile(t, configFile)
	if !strings.Contains(installed, blockBegin("mcp")) || !strings.Contains(installed, blockBegin("skill")) {
		t.Fatalf("setup did not install both blocks:\n%s", installed)
	}

	if _, err := Unsetup(integ, opts); err != nil {
		t.Fatalf("unsetup failed: %v", err)
	}
	if got := readFile(t, configFile); got != original {
		t.Errorf("unsetup did not restore the missing final newline\nwant %q\ngot  %q", original, got)
	}
}

// TestClaudeSkillInstallsUnderClaudeDir proves the managed skill follows the
// directory Claude Code actually reads (CLAUDE_CONFIG_DIR), not a fixed
// subdirectory of the config root.
func TestClaudeSkillInstallsUnderClaudeDir(t *testing.T) {
	opts, root, _ := newOptions(t, "claude-code")
	opts.NoPrompt = false
	claudeDir := filepath.Join(t.TempDir(), "claude-config")
	opts.ClaudeDir = claudeDir
	integ := mustIntegration(t, "claude-code")
	skill := filepath.Join(claudeDir, "skills", "amg-runtime", "SKILL.md")
	guess := filepath.Join(root, ".claude", "skills", "amg-runtime", "SKILL.md")

	report, err := Setup(integ, opts)
	if err != nil {
		t.Fatalf("setup failed: %v", err)
	}
	if report.Status != "installed" {
		t.Fatalf("setup status = %q conflicts %+v", report.Status, report.Conflicts)
	}
	if _, err := os.Stat(skill); err != nil {
		t.Errorf("the skill is not where Claude Code reads it: %v", err)
	}
	if _, err := os.Stat(guess); !os.IsNotExist(err) {
		t.Errorf("the skill must not be nested under the config root, stat err=%v", err)
	}

	if _, err := Unsetup(integ, opts); err != nil {
		t.Fatalf("unsetup failed: %v", err)
	}
	if _, err := os.Stat(skill); !os.IsNotExist(err) {
		t.Errorf("unsetup left the managed skill behind, stat err=%v", err)
	}
}
