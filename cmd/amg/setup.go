package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/arcadia/amg/internal/harness"
	"github.com/arcadia/amg/internal/harness/setup"
)

// setupStateDir is the CLI's own state location: ownership records and backups.
// It never holds gateway or App business data.
func setupStateDir(flagValue string) string {
	if strings.TrimSpace(flagValue) != "" {
		return flagValue
	}
	if env := strings.TrimSpace(os.Getenv("AMG_SETUP_STATE_DIR")); env != "" {
		return env
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return ".amg/setup"
	}
	return filepath.Join(home, ".amg", "setup")
}

// defaultConfigRoot is the directory the harness keeps its own configuration in.
// CLAUDE_CONFIG_DIR relocates Claude Code's home-level config, so it names the
// root directly; every other host keeps its config under the user's home.
func defaultConfigRoot(harnessID, flagValue string) (string, error) {
	if strings.TrimSpace(flagValue) != "" {
		return filepath.Abs(flagValue)
	}
	if harnessID == "claude-code" {
		if dir := strings.TrimSpace(os.Getenv("CLAUDE_CONFIG_DIR")); dir != "" {
			return filepath.Abs(dir)
		}
	}
	return os.UserHomeDir()
}

func gatewayURL(flagValue string) string {
	if strings.TrimSpace(flagValue) != "" {
		return strings.TrimSpace(flagValue)
	}
	if env := strings.TrimSpace(os.Getenv("AMG_URL")); env != "" {
		return env
	}
	return "http://127.0.0.1:17890"
}

// splitPositional peels leading positional arguments and returns them with the
// remaining flag arguments, so `amg setup <harness> --flag` and
// `amg setup --flag <harness>` both parse.
func splitPositional(args []string) (pos, rest []string) {
	rest = args
	for len(rest) > 0 && !strings.HasPrefix(rest[0], "-") {
		pos = append(pos, rest[0])
		rest = rest[1:]
	}
	return pos, rest
}

// runSetup implements `amg setup <harness> [--dry-run]`.
func runSetup(args []string) (int, error) {
	f := flag.NewFlagSet("setup", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	dryRun := f.Bool("dry-run", false, "Report the planned writes without touching any file")
	jsonOut := f.Bool("json", false, "Emit the stable JSON report on stdout")
	configRoot := f.String("config-root", "", "Harness configuration root (default: home, or CLAUDE_CONFIG_DIR for claude-code)")
	stateDir := f.String("state-dir", "", "AMG-owned setup state directory for records and backups")
	url := f.String("url", "", "Gateway URL written into the installed configuration")
	tokenFile := f.String("token-file", "", "Private token file the installed configuration references (never inlined)")
	extensionSource := f.String("extension-source", "", "Directory holding the shipped extensions (default: next to the amg executable)")
	pos, rest := splitPositional(args)
	if err := f.Parse(rest); err != nil {
		return setup.ExitUsage, err
	}
	pos = append(pos, f.Args()...)
	if len(pos) != 1 {
		return setup.ExitUsage, errors.New("usage: amg setup <harness> [--dry-run] [--json] [--config-root PATH]")
	}
	integ, ok := harness.Get(pos[0])
	if !ok {
		return setup.ExitUsage, fmt.Errorf("unknown harness %q; run amg integrations --json --no-probe to list them", pos[0])
	}
	root, err := defaultConfigRoot(integ.ID, *configRoot)
	if err != nil {
		return setup.ExitError, err
	}
	binary, err := os.Executable()
	if err != nil {
		return setup.ExitError, fmt.Errorf("failed to resolve the amg executable path: %w", err)
	}
	opts := setup.Options{
		Harness:         integ.ID,
		ConfigRoot:      root,
		StateDir:        setupStateDir(*stateDir),
		GatewayURL:      gatewayURL(*url),
		TokenFile:       strings.TrimSpace(*tokenFile),
		AMGBinary:       filepath.Clean(binary),
		ExtensionSource: strings.TrimSpace(*extensionSource),
		DryRun:          *dryRun,
	}
	report, err := setup.Setup(integ, opts)
	if report != nil {
		emitReport(report, *jsonOut)
	}
	if err != nil {
		return setup.ExitError, err
	}
	return report.ExitCode(), nil
}

// runUnsetup implements `amg unsetup <harness>`.
func runUnsetup(args []string) (int, error) {
	f := flag.NewFlagSet("unsetup", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	dryRun := f.Bool("dry-run", false, "Report the planned removals without touching any file")
	jsonOut := f.Bool("json", false, "Emit the stable JSON report on stdout")
	configRoot := f.String("config-root", "", "Harness configuration root (default: home, or CLAUDE_CONFIG_DIR for claude-code)")
	stateDir := f.String("state-dir", "", "AMG-owned setup state directory holding the ownership records")
	pos, rest := splitPositional(args)
	if err := f.Parse(rest); err != nil {
		return setup.ExitUsage, err
	}
	pos = append(pos, f.Args()...)
	if len(pos) != 1 {
		return setup.ExitUsage, errors.New("usage: amg unsetup <harness> [--dry-run] [--json] [--config-root PATH]")
	}
	integ, ok := harness.Get(pos[0])
	if !ok {
		return setup.ExitUsage, fmt.Errorf("unknown harness %q", pos[0])
	}
	root, err := defaultConfigRoot(integ.ID, *configRoot)
	if err != nil {
		return setup.ExitError, err
	}
	opts := setup.Options{
		Harness:    integ.ID,
		ConfigRoot: root,
		StateDir:   setupStateDir(*stateDir),
		DryRun:     *dryRun,
	}
	report, err := setup.Unsetup(integ, opts)
	if report != nil {
		emitReport(report, *jsonOut)
	}
	if err != nil {
		return setup.ExitError, err
	}
	return report.ExitCode(), nil
}

func emitReport(report *setup.Report, asJSON bool) {
	if asJSON {
		data, err := json.MarshalIndent(report, "", "  ")
		if err != nil {
			fmt.Fprintf(os.Stderr, "failed to encode report: %v\n", err)
			return
		}
		fmt.Println(string(data))
		return
	}
	fmt.Printf("%s %s: %s (autonomy=%s%s)\n", report.Command, report.Harness, report.Status, report.Autonomy, dryRunSuffix(report))
	if report.Record != "" {
		fmt.Printf("record: %s\n", report.Record)
	}
	for _, change := range report.Changes {
		target := change.Path
		if change.Pointer != "" {
			target += " → " + change.Pointer
		}
		fmt.Printf("  %-9s %s\n", change.Action, target)
	}
	for _, conflict := range report.Conflicts {
		target := conflict.Path
		if conflict.Pointer != "" {
			target += " → " + conflict.Pointer
		}
		fmt.Printf("  conflict  %s: %s\n", target, conflict.Reason)
	}
	for _, step := range report.Steps {
		fmt.Printf("  next: %s\n", step)
	}
	for _, note := range report.Notes {
		fmt.Printf("  note: %s\n", note)
	}
}

func dryRunSuffix(report *setup.Report) string {
	if report.DryRun {
		return ", dry-run: no file was written"
	}
	return ""
}

// mcpSnippet is one host's MCP server configuration for AMG.
type mcpSnippet struct {
	Schema      string `json:"schema"`
	Host        string `json:"host"`
	Supported   bool   `json:"supported"`
	Path        string `json:"path,omitempty"`
	Format      string `json:"format,omitempty"`
	Snippet     string `json:"snippet,omitempty"`
	Reason      string `json:"reason,omitempty"`
	Alternative string `json:"alternative,omitempty"`
}

// runConfigMCPShow implements `amg config mcp show --host <h>`: it prints the
// MCP fragment for a host and never writes a file.
func runConfigMCPShow(args []string) (int, error) {
	f := flag.NewFlagSet("config mcp show", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	host := f.String("host", "", "Harness host id (claude-code, omp, codex, pi)")
	url := f.String("url", "", "Gateway URL placed in the fragment")
	tokenFile := f.String("token-file", "", "Private token file the fragment references")
	jsonOut := f.Bool("json", false, "Emit the fragment as JSON")
	configRoot := f.String("config-root", "", "Harness configuration root used to report the target path")
	if err := f.Parse(args); err != nil {
		return setup.ExitUsage, err
	}
	if f.NArg() != 0 {
		return setup.ExitUsage, fmt.Errorf("unexpected arguments: %v", f.Args())
	}
	if strings.TrimSpace(*host) == "" {
		return setup.ExitUsage, errors.New("--host is required")
	}
	integ, ok := harness.Get(*host)
	if !ok {
		return setup.ExitUsage, fmt.Errorf("unknown host %q", *host)
	}
	root, err := defaultConfigRoot(integ.ID, *configRoot)
	if err != nil {
		return setup.ExitError, err
	}
	binary, err := os.Executable()
	if err != nil {
		return setup.ExitError, fmt.Errorf("failed to resolve the amg executable path: %w", err)
	}
	snippet, code := buildMCPSnippet(integ, root, gatewayURL(*url), strings.TrimSpace(*tokenFile), filepath.Clean(binary))
	if *jsonOut {
		data, err := json.MarshalIndent(snippet, "", "  ")
		if err != nil {
			return setup.ExitError, err
		}
		fmt.Println(string(data))
		return code, nil
	}
	if !snippet.Supported {
		fmt.Printf("%s has no MCP configuration surface: %s\n", integ.Name, snippet.Reason)
		if snippet.Alternative != "" {
			fmt.Printf("alternative: %s\n", snippet.Alternative)
		}
		return code, nil
	}
	fmt.Print(snippet.Snippet)
	return code, nil
}

func buildMCPSnippet(integ harness.Integration, root, url, tokenFile, binary string) (mcpSnippet, int) {
	args := []string{"mcp", "--url", url, "--harness", integ.ID}
	if integ.ID == "claude-code" {
		args = append(args, "--session-env", "CLAUDE_CODE_SESSION_ID")
	}
	if tokenFile != "" {
		if abs, err := filepath.Abs(tokenFile); err == nil {
			args = append(args, "--token-file", abs)
		}
	}
	switch integ.ID {
	case "claude-code", "omp":
		body, err := json.MarshalIndent(map[string]any{
			"mcpServers": map[string]any{
				setup.MCPServerName: setup.MCPEntry{Type: "stdio", Command: binary, Args: args, Env: map[string]string{}},
			},
		}, "", "  ")
		if err != nil {
			return mcpSnippet{Schema: "amg.mcp.snippet.v1", Host: integ.ID}, setup.ExitError
		}
		path := filepath.Join(root, ".claude.json")
		if integ.ID == "omp" {
			path = filepath.Join(root, ".omp", "agent", "mcp.json")
		}
		return mcpSnippet{
			Schema:    "amg.mcp.snippet.v1",
			Host:      integ.ID,
			Supported: true,
			Path:      path,
			Format:    "json",
			Snippet:   string(body) + "\n",
		}, setup.ExitOK
	case "codex":
		quoted := make([]string, 0, len(args))
		for _, arg := range args {
			quoted = append(quoted, fmt.Sprintf("%q", arg))
		}
		snippet := fmt.Sprintf("[mcp_servers.amg]\ncommand = %q\nargs = [%s]\n", binary, strings.Join(quoted, ", "))
		return mcpSnippet{
			Schema:    "amg.mcp.snippet.v1",
			Host:      integ.ID,
			Supported: true,
			Path:      filepath.Join(root, ".codex", "config.toml"),
			Format:    "toml",
			Snippet:   snippet,
		}, setup.ExitOK
	default:
		return mcpSnippet{
			Schema:      "amg.mcp.snippet.v1",
			Host:        integ.ID,
			Supported:   false,
			Reason:      "the host ships no MCP client",
			Alternative: "install the in-process extension with: amg setup " + integ.ID,
		}, setup.ExitManual
	}
}
