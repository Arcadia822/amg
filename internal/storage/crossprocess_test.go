package storage

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/arcadia/amg/internal/model"
)

// TestHelperStorageProcess is the second process for the cross-process tests. It
// only acts when this test binary is re-executed with AMG_STORAGE_HELPER set, so
// a normal test run skips it.
func TestHelperStorageProcess(t *testing.T) {
	mode := os.Getenv("AMG_STORAGE_HELPER")
	if mode == "" {
		t.Skip("helper process only")
	}
	dir := os.Getenv("AMG_STORAGE_DIR")
	switch mode {
	case "write":
		eng, err := OpenFileEngine(dir, filepath.Dir(dir))
		if err != nil {
			fmt.Printf("OPENERR:%v\n", err)
			os.Exit(1)
		}
		store, err := eng.App("inbox")
		if err != nil {
			fmt.Printf("APPERR:%v\n", err)
			os.Exit(1)
		}
		rev, err := store.Commit(context.Background(), "settings", model.RevisionAbsent, json.RawMessage(os.Getenv("AMG_STORAGE_PAYLOAD")))
		fmt.Printf("RESULT:%d:%v\n", rev, err)
		_ = eng.Close()
	case "hold":
		eng, err := OpenFileEngine(dir, filepath.Dir(dir))
		if err != nil {
			fmt.Printf("OPENERR:%v\n", err)
			os.Exit(1)
		}
		fmt.Println("READY")
		// Hold the lock until the parent closes stdin.
		_, _ = io.Copy(io.Discard, os.Stdin)
		_ = eng.Close()
	case "try-open":
		eng, err := OpenFileEngine(dir, filepath.Dir(dir))
		if err != nil {
			if errors.Is(err, ErrEngineLocked) {
				fmt.Println("LOCKED")
			} else {
				fmt.Printf("OPENERR:%v\n", err)
			}
			os.Exit(1)
		}
		fmt.Println("OPENED")
		_ = eng.Close()
	default:
		fmt.Printf("UNKNOWNMODE:%s\n", mode)
		os.Exit(1)
	}
	os.Exit(0)
}

func helperEnv(mode, dir, payload string) []string {
	return append(os.Environ(),
		"AMG_STORAGE_HELPER="+mode,
		"AMG_STORAGE_DIR="+dir,
		"AMG_STORAGE_PAYLOAD="+payload,
	)
}

func runHelper(t *testing.T, mode, dir, payload string) (string, error) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestHelperStorageProcess$")
	cmd.Env = helperEnv(mode, dir, payload)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// TestCrossProcessRestart persists a document from another process and reads it
// back through a fresh engine here, which is the real restart shape.
func TestCrossProcessRestart(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "appstate")
	payload := `{"n":123456789012345678901234567890,"f":1.00000000000000000001}`
	out, err := runHelper(t, "write", dir, payload)
	if err != nil {
		t.Fatalf("helper write failed: %v\n%s", err, out)
	}
	if !strings.Contains(out, "RESULT:1:<nil>") {
		t.Fatalf("helper output = %s", out)
	}

	eng, err := OpenFileEngine(dir, filepath.Dir(dir))
	if err != nil {
		t.Fatalf("open engine after helper exit: %v", err)
	}
	t.Cleanup(func() { _ = eng.Close() })
	store := openTestStore(t, eng, "inbox")
	rev, raw, err := store.Read(context.Background(), "settings")
	if err != nil {
		t.Fatalf("read recovered document: %v", err)
	}
	if rev != 1 || string(raw) != payload {
		t.Fatalf("recovered state = (%d, %q), want the other process's bytes", rev, raw)
	}
}

// TestCrossProcessLockRejected proves a second process on the same engine
// directory is refused before it reads or writes anything.
func TestCrossProcessLockRejected(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "appstate")
	eng, err := OpenFileEngine(dir, filepath.Dir(dir))
	if err != nil {
		t.Fatalf("open engine: %v", err)
	}
	defer eng.Close()

	out, err := runHelper(t, "try-open", dir, "")
	if err == nil {
		t.Fatalf("second process opened a locked engine\n%s", out)
	}
	if !strings.Contains(out, "LOCKED") {
		t.Fatalf("helper output = %s, want LOCKED", out)
	}
}

// TestCrossProcessChildHoldsLock is the mirror image: a child process owns the
// engine, this process is refused, and the lock is released when the child exits.
func TestCrossProcessChildHoldsLock(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "appstate")
	cmd := exec.Command(os.Args[0], "-test.run=^TestHelperStorageProcess$")
	cmd.Env = helperEnv("hold", dir, "")
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("stdin pipe: %v", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("stdout pipe: %v", err)
	}
	var stderr strings.Builder
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start helper: %v", err)
	}
	t.Cleanup(func() {
		_ = stdin.Close()
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})

	lines := make(chan string, 4)
	go func() {
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			lines <- scanner.Text()
		}
	}()
	select {
	case line := <-lines:
		if strings.TrimSpace(line) != "READY" {
			t.Fatalf("helper readiness line = %q", line)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("helper never became ready; stderr: %s", stderr.String())
	}

	if _, err := OpenFileEngine(dir, filepath.Dir(dir)); !errors.Is(err, ErrEngineLocked) {
		t.Fatalf("open while the child holds the lock = %v, want ErrEngineLocked", err)
	}

	if err := stdin.Close(); err != nil {
		t.Fatalf("close helper stdin: %v", err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("helper exit: %v; stderr: %s", err, stderr.String())
	}
	eng, err := OpenFileEngine(dir, filepath.Dir(dir))
	if err != nil {
		t.Fatalf("open after the child exited: %v", err)
	}
	if err := eng.Close(); err != nil {
		t.Fatalf("close engine: %v", err)
	}
}
