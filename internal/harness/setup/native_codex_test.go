package setup

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func TestCodexConfigurationLoadsInNativeHost(t *testing.T) {
	binary, err := exec.LookPath("codex")
	if err != nil {
		t.Skip("Codex is not installed")
	}
	opts, root, _ := newOptions(t, "codex")
	opts.NoPrompt = false
	report, err := Setup(mustIntegration(t, "codex"), opts)
	if err != nil || report.ExitCode() != ExitOK {
		t.Fatalf("setup: report=%+v err=%v", report, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary, "mcp", "list", "--json")
	cmd.Env = append(os.Environ(), "CODEX_HOME="+root)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("native Codex rejected the installed configuration: %v\n%s", err, stderr.String())
	}
	var entries []struct {
		Name      string `json:"name"`
		Enabled   bool   `json:"enabled"`
		Transport struct {
			Command string   `json:"command"`
			Args    []string `json:"args"`
		} `json:"transport"`
	}
	if err := json.Unmarshal(out, &entries); err != nil {
		t.Fatalf("native Codex returned invalid MCP inventory: %v\n%s", err, out)
	}
	for _, entry := range entries {
		if entry.Name != MCPServerName {
			continue
		}
		if !entry.Enabled || entry.Transport.Command != "python3" || len(entry.Transport.Args) != 1 || entry.Transport.Args[0] != filepath.Join(root, "amg", "amg_mcp_bridge.py") {
			t.Fatalf("native Codex did not load the installed bridge: %+v", entry)
		}
		return
	}
	t.Fatal("native Codex did not find the installed AMG server")
}
