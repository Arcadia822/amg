package harness

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// mockDetector allows simulating any environment without touching the real OS.
type mockDetector struct {
	paths   map[string]string // binary -> path
	files   map[string]os.FileInfo
	outputs map[string][]byte
	homeDir string
	calls   []string // command invocations the mock has seen
}

func (m *mockDetector) LookPath(file string) (string, error) {
	if p, ok := m.paths[file]; ok {
		return p, nil
	}
	return "", errors.New("not found in path")
}

func (m *mockDetector) Stat(path string) (os.FileInfo, error) {
	if fi, ok := m.files[path]; ok {
		return fi, nil
	}
	return nil, os.ErrNotExist
}

func (m *mockDetector) Command(ctx context.Context, name string, args ...string) ([]byte, error) {
	full := strings.Join(append([]string{name}, args...), " ")
	m.calls = append(m.calls, full)
	if out, ok := m.outputs[full]; ok {
		return out, nil
	}
	return nil, errors.New("command execution failed")
}

func (m *mockDetector) UserHomeDir() (string, error) {
	if m.homeDir != "" {
		return m.homeDir, nil
	}
	return "/Users/testuser", nil
}

// cancelingDetector ends the overall detection context from inside Command,
// simulating the budget expiring while a check is still running.
type cancelingDetector struct {
	*mockDetector
	cancel context.CancelFunc
}

func (d *cancelingDetector) Command(ctx context.Context, name string, args ...string) ([]byte, error) {
	d.cancel()
	return nil, ctx.Err()
}

type fakeFileInfo struct {
	name  string
	isDir bool
}

func (f fakeFileInfo) Name() string       { return f.name }
func (f fakeFileInfo) Size() int64        { return 1024 }
func (f fakeFileInfo) Mode() os.FileMode  { return 0755 }
func (f fakeFileInfo) ModTime() time.Time { return time.Now() }
func (f fakeFileInfo) IsDir() bool        { return f.isDir }
func (f fakeFileInfo) Sys() any           { return nil }

// mentionsContextEnd reports whether an issue text attributes the caller's
// context ending to the harness instead of that harness's own check failing.
func mentionsContextEnd(issue string) bool {
	return strings.Contains(issue, "context deadline exceeded") || strings.Contains(issue, "context canceled")
}

func TestDetectionMissingBinaryRecordsIssue(t *testing.T) {
	mock := &mockDetector{
		paths:   map[string]string{},
		files:   map[string]os.FileInfo{},
		outputs: map[string][]byte{},
		homeDir: "/Users/testuser",
	}

	probed := detectAll(context.Background(), mock)
	for _, item := range probed {
		if item.Detected == nil {
			t.Fatalf("harness %s missing Detected field", item.ID)
		}
		if item.Detected.Installed {
			t.Errorf("harness %s should not be installed in empty mock environment", item.ID)
		}
		if len(item.Detected.Issues) == 0 {
			t.Errorf("harness %s should have issues reported when missing binary", item.ID)
		}
	}
}

func TestDetectUnknownHarnessFails(t *testing.T) {
	mock := &mockDetector{
		paths:   map[string]string{},
		files:   map[string]os.FileInfo{},
		outputs: map[string][]byte{},
		homeDir: "/Users/testuser",
	}

	_, err := detect(context.Background(), "not-a-real-harness", mock)
	if err == nil {
		t.Fatal("expected error for unknown harness id")
	}
	if !strings.Contains(err.Error(), "not-a-real-harness") {
		t.Errorf("error should identify the requested harness id, got: %v", err)
	}
}

func TestCheckCommandRunsResolvedBinaryPath(t *testing.T) {
	// The binary is absent from PATH but present at its default path; the check
	// command must run that resolved path, not the bare name from PATH.
	mock := &mockDetector{
		paths: map[string]string{},
		files: map[string]os.FileInfo{
			"/Users/testuser/.bun/bin/omp": fakeFileInfo{name: "omp"},
		},
		outputs: map[string][]byte{
			"/Users/testuser/.bun/bin/omp --version": []byte("18.10.3"),
		},
		homeDir: "/Users/testuser",
	}

	omp, ok := Get("omp")
	if !ok {
		t.Fatal("omp entry missing from registry")
	}
	res := Probe(context.Background(), omp, mock)
	if !res.Installed {
		t.Fatalf("expected omp to be detected via its default path")
	}
	if res.Version != "18.10.3" {
		t.Errorf("check command must run the resolved binary path to extract version, got %q", res.Version)
	}
}

func TestSystemDetectorCommandBudget(t *testing.T) {
	// A caller deadline must not disable the per-command budget: the 5s sleep is
	// killed at ~2s even though the parent context allows 10s.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	start := time.Now()
	_, err := (SystemDetector{}).Command(ctx, "sleep", "5")
	if err == nil {
		t.Fatal("expected the per-command budget to kill a 5s command before the caller deadline")
	}
	if elapsed := time.Since(start); elapsed > 4*time.Second {
		t.Errorf("per-command budget should fire at ~2s, took %v", elapsed)
	}
}

func TestDetectAllContinuesAfterContextExpiry(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	probed := DetectAll(ctx)
	if len(probed) != len(List()) {
		t.Fatalf("expected %d probed integrations after ctx expiry, got %d", len(List()), len(probed))
	}
	for _, item := range probed {
		if item.Detected == nil {
			t.Errorf("harness %s must still carry a detection result when ctx is already done", item.ID)
			continue
		}
		if item.Detected.Installed && item.Detection.CheckCommand != "" && item.Detected.NotProbed == "" {
			t.Errorf("harness %s must mark its unrun check as not probed, issues: %v", item.ID, item.Detected.Issues)
		}
		for _, issue := range item.Detected.Issues {
			if mentionsContextEnd(issue) {
				t.Errorf("harness %s reports the overall cancel as its own fault: %s", item.ID, issue)
			}
		}
	}
}

func TestDetectAllMarksNotProbedWhenContextAlreadyDone(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	mock := &mockDetector{
		paths:   map[string]string{"omp": "/opt/amg/bin/omp"},
		files:   map[string]os.FileInfo{},
		outputs: map[string][]byte{},
		homeDir: "/Users/testuser",
	}

	probed := detectAll(ctx, mock)
	if len(mock.calls) != 0 {
		t.Fatalf("checks must not run once the overall context has ended, ran %v", mock.calls)
	}
	for _, item := range probed {
		if item.ID != "omp" {
			continue
		}
		if item.Detected == nil || !item.Detected.Installed {
			t.Fatalf("omp must stay detected from its static path probe")
		}
		if item.Detected.NotProbed == "" {
			t.Errorf("installed omp must mark its unrun check as not probed")
		}
		if len(item.Detected.Issues) != 0 {
			t.Errorf("the overall cancel must not become an omp fault, issues: %v", item.Detected.Issues)
		}
	}
}

func TestDetectAllMarksNotProbedWhenContextEndsMidCheck(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	detector := &cancelingDetector{
		mockDetector: &mockDetector{
			paths:   map[string]string{"omp": "/opt/amg/bin/omp"},
			files:   map[string]os.FileInfo{},
			outputs: map[string][]byte{},
			homeDir: "/Users/testuser",
		},
		cancel: cancel,
	}

	for _, item := range detectAll(ctx, detector) {
		if item.Detected == nil {
			t.Fatalf("harness %s missing detection result", item.ID)
		}
		if item.Detected.Installed && item.Detection.CheckCommand != "" && item.Detected.NotProbed == "" {
			t.Errorf("harness %s must mark its interrupted check as not probed, issues: %v", item.ID, item.Detected.Issues)
		}
		for _, issue := range item.Detected.Issues {
			if mentionsContextEnd(issue) {
				t.Errorf("harness %s reports the overall cancel as its own fault: %s", item.ID, issue)
			}
		}
	}
}

func TestSystemDetectorCommandBoundsWrapperChildOutputWait(t *testing.T) {
	// The CLI wrapper starts a child that inherits stdout. Killing only the
	// wrapper must not leave the output read waiting for that child to exit.
	wrapper := filepath.Join(t.TempDir(), "slow-cli")
	if err := os.WriteFile(wrapper, []byte("#!/bin/sh\n/bin/sleep 5\n"), 0o755); err != nil {
		t.Fatalf("write wrapper: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	start := time.Now()
	if _, err := (SystemDetector{}).Command(ctx, wrapper); err == nil {
		t.Fatal("expected the per-command budget to kill the wrapper")
	}
	if elapsed := time.Since(start); elapsed > 4*time.Second {
		t.Errorf("output wait must be bounded well before the child's 5s exit, took %v", elapsed)
	}
}
