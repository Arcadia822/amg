package runtime

import (
	"os"
	"path/filepath"
	"testing"
)

func TestCommitFileReplacesDurably(t *testing.T) {
	dir := t.TempDir()
	data := []byte("first-content")
	installed, err := CommitFile(dir, "state.json", data, 0o600)
	if err != nil || !installed {
		t.Fatalf("first commit: installed=%v, err=%v", installed, err)
	}
	read, err := os.ReadFile(filepath.Join(dir, "state.json"))
	if err != nil || string(read) != string(data) {
		t.Fatalf("read first commit: %v", err)
	}

	// Replacement replaces content atomically.
	data2 := []byte("second-content")
	installed, err = CommitFile(dir, "state.json", data2, 0o600)
	if err != nil || !installed {
		t.Fatalf("second commit: installed=%v, err=%v", installed, err)
	}
	read, err = os.ReadFile(filepath.Join(dir, "state.json"))
	if err != nil || string(read) != string(data2) {
		t.Fatalf("read second commit: %v", err)
	}
}

func TestCommitFileRejectsInvalidNames(t *testing.T) {
	dir := t.TempDir()
	for _, bad := range []string{"", ".", "..", "sub/file.json", "/abs/file.json"} {
		if _, err := CommitFile(dir, bad, []byte("x"), 0o600); err == nil {
			t.Errorf("CommitFile(%q) must be rejected", bad)
		}
	}
}

func TestMkdirDurableNestedCreation(t *testing.T) {
	base := t.TempDir()
	nested := filepath.Join(base, "a", "b", "c")
	if err := MkdirDurable(nested); err != nil {
		t.Fatalf("MkdirDurable: %v", err)
	}
	info, err := os.Stat(nested)
	if err != nil || !info.IsDir() {
		t.Fatalf("expected directory at %s: %v", nested, err)
	}
	// Calling on existing directory is a no-op.
	if err := MkdirDurable(nested); err != nil {
		t.Fatalf("MkdirDurable on existing: %v", err)
	}
}
