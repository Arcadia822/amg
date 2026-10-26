package harness

import (
	"context"
	"encoding/json"
	"errors"
	"os"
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

func TestRegistryCompleteness(t *testing.T) {
	reg := NewRegistry()
	list := reg.List()

	expectedHarnesses := []string{
		"omp",
		"codex",
		"pi",
		"dsh",
		"claude-code",
		"cursor",
		"hermes",
		"openclaw",
	}

	if len(list) != len(expectedHarnesses) {
		t.Fatalf("expected exactly %d harnesses, got %d", len(expectedHarnesses), len(list))
	}

	for _, expectedID := range expectedHarnesses {
		item, found := reg.Get(expectedID)
		if !found {
			t.Errorf("missing harness entry: %s", expectedID)
			continue
		}
		if item.ID != expectedID {
			t.Errorf("harness ID mismatch: want %s, got %s", expectedID, item.ID)
		}
		if item.Name == "" {
			t.Errorf("harness %s missing name", expectedID)
		}
		if item.Description == "" {
			t.Errorf("harness %s missing description", expectedID)
		}
		if item.AccessMode == "" {
			t.Errorf("harness %s missing access mode", expectedID)
		}
		if item.Evidence.Date == "" || item.Evidence.Status == "" {
			t.Errorf("harness %s missing evidence date or status", expectedID)
		}
	}
}

func TestNoFabricatedInstallCommands(t *testing.T) {
	reg := NewRegistry()

	// Unsupported/manual harnesses MUST NOT fabricate automatic install commands
	manualHarnesses := []string{"dsh", "cursor", "hermes", "openclaw"}
	for _, id := range manualHarnesses {
		item, ok := reg.Get(id)
		if !ok {
			t.Fatalf("harness %s not found", id)
		}
		if item.Install.Supported {
			t.Errorf("harness %s should have Install.Supported = false", id)
		}
		if item.Install.InstallCommand != "" {
			t.Errorf("harness %s fabricated install command %q", id, item.Install.InstallCommand)
		}
		if item.Install.Instructions == "" {
			t.Errorf("harness %s missing manual instructions", id)
		}
		if item.Autonomy.Level != AutonomyManual {
			t.Errorf("harness %s should have autonomy manual, got %s", id, item.Autonomy.Level)
		}
	}

	// Supported/packaged harnesses should have install commands
	supportedHarnesses := []string{"omp", "codex", "pi", "claude-code"}
	for _, id := range supportedHarnesses {
		item, ok := reg.Get(id)
		if !ok {
			t.Fatalf("harness %s not found", id)
		}
		if !item.Install.Supported {
			t.Errorf("harness %s should have Install.Supported = true", id)
		}
		if item.Install.InstallCommand == "" {
			t.Errorf("harness %s missing install command", id)
		}
	}
}

func TestDetectionMissingBinaryDoesNotCrash(t *testing.T) {
	reg := NewRegistry()
	mock := &mockDetector{
		paths:   map[string]string{},
		files:   map[string]os.FileInfo{},
		outputs: map[string][]byte{},
		homeDir: "/Users/testuser",
	}

	probed := reg.DetectAll(context.Background(), mock)
	if len(probed) != 8 {
		t.Fatalf("expected 8 probed integrations, got %d", len(probed))
	}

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

func TestBinaryPresenceDoesNotProveRuntimeOrInjectionCapability(t *testing.T) {
	// Boundary test: "测试缺binary/存在binary仍不证明runtime等边界"
	// Having a binary installed does NOT make unsupported or unverified capabilities "supported".
	reg := NewRegistry()

	mock := &mockDetector{
		paths: map[string]string{
			"claude": "/usr/local/bin/claude",
			"codex":  "/usr/local/bin/codex",
			"pi":     "/usr/local/bin/pi",
		},
		files: map[string]os.FileInfo{
			"/usr/local/bin/claude": fakeFileInfo{name: "claude", isDir: false},
			"/usr/local/bin/codex":  fakeFileInfo{name: "codex", isDir: false},
			"/usr/local/bin/pi":     fakeFileInfo{name: "pi", isDir: false},
		},
		outputs: map[string][]byte{
			"claude auth status": []byte("Logged in as user@example.com"),
			"codex login status": []byte("Logged in"),
			"pi --version":       []byte("0.84.1"),
		},
		homeDir: "/Users/testuser",
	}

	// 1. Claude Code: binary is installed, but notification injection and runtime new session are UNSUPPORTED
	claude, err := reg.Detect(context.Background(), "claude-code", mock)
	if err != nil {
		t.Fatalf("detect claude-code failed: %v", err)
	}
	if !claude.Detected.Installed {
		t.Fatalf("expected claude-code to be detected as installed")
	}
	if claude.Capabilities.NotificationInject.Status != CapabilityUnsupported {
		t.Errorf("claude-code notification injection must remain unsupported even with binary present; got %s",
			claude.Capabilities.NotificationInject.Status)
	}
	if claude.Capabilities.RuntimeNewSession.Status != CapabilityUnsupported {
		t.Errorf("claude-code runtime new session must remain unsupported even with binary present; got %s",
			claude.Capabilities.RuntimeNewSession.Status)
	}

	// 2. Codex: binary is installed, but notification injection is UNVERIFIED
	codex, err := reg.Detect(context.Background(), "codex", mock)
	if err != nil {
		t.Fatalf("detect codex failed: %v", err)
	}
	if !codex.Detected.Installed {
		t.Fatalf("expected codex to be detected as installed")
	}
	if codex.Capabilities.NotificationInject.Status != CapabilityUnverified {
		t.Errorf("codex notification injection must remain unverified even with binary present; got %s",
			codex.Capabilities.NotificationInject.Status)
	}

	// 3. pi: binary is installed, but runtime new session is UNVERIFIED (lacks --cwd)
	pi, err := reg.Detect(context.Background(), "pi", mock)
	if err != nil {
		t.Fatalf("detect pi failed: %v", err)
	}
	if !pi.Detected.Installed {
		t.Fatalf("expected pi to be detected as installed")
	}
	if pi.Capabilities.RuntimeNewSession.Status != CapabilityUnverified {
		t.Errorf("pi runtime new session must remain unverified even with binary present; got %s",
			pi.Capabilities.RuntimeNewSession.Status)
	}
}

func TestHermesBrokenVenvDetected(t *testing.T) {
	reg := NewRegistry()

	// Wrapper binary exists, but venv does NOT exist
	mock := &mockDetector{
		paths: map[string]string{
			"hermes-agent": "/Users/testuser/.local/bin/hermes-agent",
		},
		files: map[string]os.FileInfo{
			"/Users/testuser/.local/bin/hermes-agent": fakeFileInfo{name: "hermes-agent", isDir: false},
			// note: ~/.hermes/hermes-agent/venv is missing!
		},
		homeDir: "/Users/testuser",
	}

	hermes, err := reg.Detect(context.Background(), "hermes", mock)
	if err != nil {
		t.Fatalf("detect hermes failed: %v", err)
	}
	if !hermes.Detected.Installed {
		t.Fatalf("expected hermes wrapper to be detected as binary installed")
	}

	foundVenvIssue := false
	for _, issue := range hermes.Detected.Issues {
		if strings.Contains(issue, "virtual environment missing") {
			foundVenvIssue = true
			break
		}
	}
	if !foundVenvIssue {
		t.Errorf("expected broken venv issue to be recorded for hermes, got: %v", hermes.Detected.Issues)
	}
	if hermes.Capabilities.RuntimeNewSession.Status != CapabilityUnsupported {
		t.Errorf("hermes runtime session must be unsupported; got %s", hermes.Capabilities.RuntimeNewSession.Status)
	}
}

func TestJSONSerializationStability(t *testing.T) {
	reg := NewRegistry()
	list := reg.List()

	data, err := json.Marshal(list)
	if err != nil {
		t.Fatalf("failed to marshal registry: %v", err)
	}

	var decoded []Integration
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("failed to unmarshal registry: %v", err)
	}

	if len(decoded) != len(list) {
		t.Fatalf("expected %d decoded items, got %d", len(list), len(decoded))
	}

	for i := range list {
		if decoded[i].ID != list[i].ID {
			t.Errorf("item %d ID mismatch: %s vs %s", i, decoded[i].ID, list[i].ID)
		}
		if decoded[i].Capabilities.Register.Status != list[i].Capabilities.Register.Status {
			t.Errorf("item %s register status mismatch", list[i].ID)
		}
	}
}
