package main

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/arcadia/amg/internal/api"
)

func captureToolsStdout(t *testing.T, fn func() error) (string, error) {
	t.Helper()
	orig := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = io.Copy(&buf, r)
	}()
	os.Stdout = w
	runErr := fn()
	_ = w.Close()
	os.Stdout = orig
	<-done
	_ = r.Close()
	return buf.String(), runErr
}

func TestToolsListAndDescribe(t *testing.T) {
	out, err := captureToolsStdout(t, func() error {
		return runTools([]string{"list"})
	})
	if err != nil {
		t.Fatalf("tools list failed: %v", err)
	}
	for _, name := range []string{"amg_apps", "amg_dm_open", "amg_task_create", "amg_timer_set", "amg_inbox_create"} {
		if !strings.Contains(out, name) {
			t.Errorf("tools list output missing %q", name)
		}
	}

	jsonOut, err := captureToolsStdout(t, func() error {
		return runTools([]string{"list", "--json"})
	})
	if err != nil {
		t.Fatalf("tools list --json failed: %v", err)
	}
	var entries []api.ToolDocEntry
	if err := json.Unmarshal([]byte(jsonOut), &entries); err != nil {
		t.Fatalf("tools list --json invalid JSON: %v", err)
	}
	if len(entries) < 20 {
		t.Fatalf("expected >= 20 built-in tools, got %d", len(entries))
	}

	descOut, err := captureToolsStdout(t, func() error {
		return runTools([]string{"describe", "amg_task_create", "--json"})
	})
	if err != nil {
		t.Fatalf("tools describe failed: %v", err)
	}
	var entry api.ToolDocEntry
	if err := json.Unmarshal([]byte(descOut), &entry); err != nil {
		t.Fatalf("tools describe --json invalid JSON: %v", err)
	}
	if entry.Name != "amg_task_create" {
		t.Fatalf("described tool = %q, want amg_task_create", entry.Name)
	}

	plainDesc, err := captureToolsStdout(t, func() error {
		return runTools([]string{"describe", "amg_dm_open"})
	})
	if err != nil {
		t.Fatalf("tools describe plain failed: %v", err)
	}
	if !strings.Contains(plainDesc, "### amg_dm_open") || !strings.Contains(plainDesc, "`peer`") {
		t.Fatalf("unexpected plain describe output:\n%s", plainDesc)
	}

	if err := runTools([]string{"describe", "nonexistent_tool"}); err == nil {
		t.Fatal("expected error for unknown tool")
	}
}

func TestToolsDocgenWriteAndCheck(t *testing.T) {
	dir := t.TempDir()
	docPath := filepath.Join(dir, "reference", "tools.md")

	if err := runTools([]string{"docgen", "--write", docPath}); err != nil {
		t.Fatalf("docgen --write failed: %v", err)
	}
	if err := runTools([]string{"docgen", "--check", docPath}); err != nil {
		t.Fatalf("docgen --check failed on fresh file: %v", err)
	}

	data, err := os.ReadFile(docPath)
	if err != nil {
		t.Fatal(err)
	}
	drifted := strings.Replace(string(data), "AMG Tools Reference", "AMG Tools Reference DRIFTED", 1)
	if err := os.WriteFile(docPath, []byte(drifted), 0o644); err != nil {
		t.Fatal(err)
	}
	err = runTools([]string{"docgen", "--check", docPath})
	if err == nil {
		t.Fatal("expected docgen --check to fail on drifted file")
	}
	if !strings.Contains(err.Error(), "drift") {
		t.Fatalf("expected drift message, got: %v", err)
	}

	if err := runTools([]string{"docgen", "--write", docPath, "--check", docPath}); err == nil {
		t.Fatal("expected error when both --write and --check are passed")
	}
}
