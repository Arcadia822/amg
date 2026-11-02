package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestClaudeSetupUsesSelectedConfigDirectoryForSkill(t *testing.T) {
	root := t.TempDir()
	state := t.TempDir()
	t.Setenv("CLAUDE_CONFIG_DIR", root)
	t.Setenv("AMG_TOKEN_FILE", "")
	t.Setenv("AMG_CLIENT_CONFIG", filepath.Join(t.TempDir(), "client.json"))
	code, err := runSetup([]string{"claude-code", "--url", "http://127.0.0.1:17890", "--state-dir", state, "--json"})
	if err != nil || code != 0 {
		t.Fatalf("setup: code=%d err=%v", code, err)
	}
	skill := filepath.Join(root, "skills", "amg-runtime", "SKILL.md")
	if _, err := os.Stat(skill); err != nil {
		t.Fatalf("Claude cannot discover the skill in its selected config directory: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, ".claude", "skills", "amg-runtime", "SKILL.md")); !os.IsNotExist(err) {
		t.Fatalf("setup wrote a nested .claude skill directory: %v", err)
	}
	code, err = runUnsetup([]string{"claude-code", "--state-dir", state, "--json"})
	if err != nil || code != 0 {
		t.Fatalf("unsetup: code=%d err=%v", code, err)
	}
	if _, err := os.Stat(skill); !os.IsNotExist(err) {
		t.Fatalf("unsetup left the installed skill behind: %v", err)
	}
}
