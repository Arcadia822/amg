package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"time"

	"github.com/arcadia/amg/internal/model"
)

// ConnectOptions specifies the inputs for amg connect.
type ConnectOptions struct {
	Harness   string `json:"harness"`
	Session   string `json:"session"`
	Workspace string `json:"workspace"`
	URL       string `json:"url"`
	Output    string `json:"output"`
	TokenFile string `json:"token_file,omitempty"`
}

// ConnectReport captures the structured result of amg connect.
type ConnectReport struct {
	SessionID string `json:"session_id"`
	// GatewayURL is the normalized base URL every call and the generated MCP
	// configuration used, so a host:port value copied from the serve log is
	// resolved once and reported back explicitly.
	GatewayURL string `json:"gateway_url"`
	// Gateway is the identity the gateway reported on GET /api/v1/hello.
	// It proves the address answered as AMG on a compatible protocol before
	// anything was registered or written.
	Gateway      GatewayIdentity `json:"gateway"`
	Binding      string          `json:"binding"`
	Transport    string          `json:"transport"`
	Tools        []string        `json:"tools"`
	QueryProbe   string          `json:"query_probe"`
	WeakHint     string          `json:"weak_hint"`
	Notification string          `json:"notification"`
	Missing      []string        `json:"missing"`
	NextSteps    []string        `json:"next_steps"`
	// Warnings carry the gateway's own deployment facts (hub mode, an
	// unauthenticated non-loopback listener) that a client must not ignore.
	Warnings []string `json:"warnings"`
}

type mcpServerConfig struct {
	Command string   `json:"command"`
	Args    []string `json:"args"`
}

type mcpConfigFile struct {
	MCPServers map[string]mcpServerConfig `json:"mcpServers"`
}

func runConnect(args []string) error {
	f := flag.NewFlagSet("connect", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	harness := f.String("harness", os.Getenv("AMG_HARNESS"), "Harness name (e.g. claude-code)")
	session := f.String("session", os.Getenv("AMG_SESSION_ID"), "Real Harness Session ID")
	workspace := f.String("workspace", os.Getenv("AMG_WORKSPACE"), "Workspace directory")
	url := f.String("url", os.Getenv("AMG_URL"), "Gateway URL")
	output := f.String("output", "", "Path to output standalone MCP configuration file")
	tokenFile := f.String("token-file", os.Getenv("AMG_TOKEN_FILE"), "Path to private bearer token file")
	f.Usage = func() {
		fmt.Fprintln(f.Output(), "Usage: amg connect --harness HARNESS --session ID --workspace PATH --output PATH [options]")
		f.PrintDefaults()
		fmt.Fprintln(f.Output(), "\nExample:\n  amg connect --harness claude-code --session <real-session-id> --workspace . --url http://127.0.0.1:17890 --output ./amg-mcp.json")
	}

	if err := f.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if len(f.Args()) > 0 {
		return fmt.Errorf("unexpected arguments: %v", f.Args())
	}
	if *url == "" {
		*url = "http://127.0.0.1:17890"
	}

	opts := ConnectOptions{
		Harness:   strings.TrimSpace(*harness),
		Session:   strings.TrimSpace(*session),
		Workspace: strings.TrimSpace(*workspace),
		URL:       strings.TrimSpace(*url),
		Output:    strings.TrimSpace(*output),
		TokenFile: strings.TrimSpace(*tokenFile),
	}

	report, err := connect(context.Background(), opts)
	if report != nil {
		b, marshalErr := json.MarshalIndent(report, "", "  ")
		if marshalErr == nil {
			fmt.Println(string(b))
		}
	}
	return err
}

func shellQuote(s string) string {
	if s == "" {
		return "''"
	}
	safe := true
	for _, c := range s {
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
			c == '-' || c == '_' || c == '.' || c == '/' || c == ':' || c == '@' {
			continue
		}
		safe = false
		break
	}
	if safe {
		return s
	}
	return "'" + strings.ReplaceAll(s, "'", "'\\''") + "'"
}

func connect(ctx context.Context, options ConnectOptions) (*ConnectReport, error) {
	report := &ConnectReport{
		SessionID:    options.Session,
		Tools:        []string{},
		Missing:      []string{},
		NextSteps:    []string{},
		Warnings:     []string{},
		Transport:    "stdio MCP (pull-based query)",
		WeakHint:     "none (stdio MCP has no host turn context hook; query via amg_apps)",
		Notification: "subscription: available via amg_subscribe; host listener: none (stdio transport has no reverse push); end-to-end: unverified",
	}

	if options.Harness == "" {
		report.Binding = "failed (stage: validation)"
		report.Missing = append(report.Missing, "harness parameter (--harness)")
		report.NextSteps = append(report.NextSteps, "specify harness with --harness (e.g. --harness claude-code)")
		return report, errors.New("--harness is required")
	}
	if options.Session == "" {
		report.Binding = "failed (stage: validation)"
		report.Missing = append(report.Missing, "real session ID (--session)")
		report.NextSteps = append(report.NextSteps, "specify a real session ID with --session")
		return report, errors.New("--session is required")
	}
	if options.Workspace == "" {
		report.Binding = "failed (stage: validation)"
		report.Missing = append(report.Missing, "workspace path (--workspace)")
		report.NextSteps = append(report.NextSteps, "specify workspace path with --workspace")
		return report, errors.New("--workspace is required")
	}
	if options.Output == "" {
		report.Binding = "failed (stage: validation)"
		report.Missing = append(report.Missing, "output configuration path (--output)")
		report.NextSteps = append(report.NextSteps, "specify output path with --output")
		return report, errors.New("--output is required")
	}

	// Resolve the gateway address once. AMG_URL is shared by the CLI, the MCP
	// bridge, the Harness extensions and setup, and an operator commonly copies
	// the host:port form straight from the serve log, so the scheme is defaulted
	// here instead of failing later with a URL parse error.
	baseURL, urlErr := normalizeGatewayURL(options.URL)
	if urlErr != nil {
		report.Binding = "failed (stage: validation)"
		report.Missing = append(report.Missing, fmt.Sprintf("valid gateway URL (got %s)", gatewayURLDiagnostic(options.URL)))
		report.NextSteps = append(report.NextSteps, "pass --url http://host:port or set AMG_URL to the address printed by 'amg serve --listen'")
		return report, urlErr
	}
	options.URL = baseURL
	report.GatewayURL = baseURL

	var token string
	if options.TokenFile != "" {
		b, err := os.ReadFile(options.TokenFile)
		if err != nil {
			report.Binding = "failed (stage: credential)"
			report.Missing = append(report.Missing, fmt.Sprintf("readable token file at %s", options.TokenFile))
			report.NextSteps = append(report.NextSteps, "verify token-file path and permissions")
			return report, fmt.Errorf("failed to read token file %s: %w", options.TokenFile, err)
		}
		token = strings.TrimSpace(string(b))
	}

	client := &http.Client{Timeout: 30 * time.Second}
	callGateway := func(method, path string, body []byte) ([]byte, int, error) {
		req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(options.URL, "/")+path, bytes.NewReader(body))
		if err != nil {
			return nil, 0, err
		}
		req.Header.Set("Content-Type", "application/json")
		if options.Session != "" {
			req.Header.Set("X-AMG-Session-ID", options.Session)
		}
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := client.Do(req)
		if err != nil {
			return nil, 0, err
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		if err != nil {
			return nil, resp.StatusCode, err
		}
		if resp.StatusCode >= 300 {
			return b, resp.StatusCode, fmt.Errorf("gateway HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(b)))
		}
		return b, resp.StatusCode, nil
	}

	// Prove the address before touching any state. A TCP port that accepts a
	// connection is not an AMG gateway, and a gateway on another protocol must
	// not receive a session registration or an MCP configuration from this build.
	identity, helloErr := probeGatewayHello(ctx, client, options.URL)
	if helloErr != nil {
		report.Binding = "failed (stage: connection)"
		report.Missing = append(report.Missing, fmt.Sprintf("AMG gateway answering /api/v1/hello at %s", options.URL))
		report.NextSteps = append(report.NextSteps, "verify --url/AMG_URL reaches an AMG gateway and 'amg serve' is running there")
		return report, helloErr
	}
	report.Gateway = identity
	report.Warnings = gatewayWarnings(options.URL, identity)

	subscribersBytes, _, err := callGateway("GET", "/api/v1/subscribers", nil)
	if err != nil {
		report.Binding = "failed (stage: connection)"
		report.Missing = append(report.Missing, fmt.Sprintf("gateway running and reachable at %s", options.URL))
		report.NextSteps = append(report.NextSteps, "start gateway via 'amg serve ...' or verify --url")
		return report, fmt.Errorf("failed to connect to gateway at %s: %w", options.URL, err)
	}
	var subscribers []model.Subscriber
	if err := json.Unmarshal(subscribersBytes, &subscribers); err != nil {
		report.Binding = "failed (stage: connection)"
		report.Missing = append(report.Missing, "valid subscriber list from gateway")
		return report, fmt.Errorf("failed to decode subscribers from gateway: %w", err)
	}

	var existing *model.Subscriber
	for i := range subscribers {
		if subscribers[i].ID == options.Session {
			existing = &subscribers[i]
			break
		}
	}

	absWs, err := filepath.Abs(options.Workspace)
	if err != nil {
		absWs = options.Workspace
	}

	if existing != nil {
		if existing.Kind != "session" {
			report.Binding = "failed (stage: session_verification)"
			report.Missing = append(report.Missing, fmt.Sprintf("subscriber %q must be of kind session (found %s)", options.Session, existing.Kind))
			return report, fmt.Errorf("subscriber %q is a %s, cannot be registered as a session", options.Session, existing.Kind)
		}
		if existing.Status == "ended" {
			report.Binding = "failed (stage: session_verification)"
			report.Missing = append(report.Missing, fmt.Sprintf("session %q has ended and cannot be reused", options.Session))
			report.NextSteps = append(report.NextSteps, "specify a fresh active session ID")
			return report, fmt.Errorf("session %q has already ended and cannot be reused", options.Session)
		}
		if existing.Harness != "" && !strings.EqualFold(existing.Harness, options.Harness) {
			report.Binding = "failed (stage: session_verification)"
			report.Missing = append(report.Missing, fmt.Sprintf("session %q harness conflict (registered: %s, requested: %s)", options.Session, existing.Harness, options.Harness))
			return report, fmt.Errorf("session %q is already registered with harness %q (requested %q)", options.Session, existing.Harness, options.Harness)
		}
		if existing.Workspace != "" && !workspacesMatch(existing.Workspace, options.Workspace) {
			report.Binding = "failed (stage: session_verification)"
			report.Missing = append(report.Missing, fmt.Sprintf("session %q workspace conflict (registered: %s, requested: %s)", options.Session, existing.Workspace, options.Workspace))
			return report, fmt.Errorf("session %q is already registered with workspace %q (requested %q)", options.Session, existing.Workspace, options.Workspace)
		}
		report.Binding = fmt.Sprintf("verified (existing %s session bound to %s)", existing.Harness, existing.Workspace)
	} else {
		newSub := model.Subscriber{
			ID:        options.Session,
			Kind:      "session",
			Title:     fmt.Sprintf("%s session %s", options.Harness, options.Session),
			Harness:   options.Harness,
			Workspace: absWs,
			LaunchSettings: &model.AgentSettings{
				Harness:   options.Harness,
				Workspace: absWs,
			},
		}
		regBytes, err := json.Marshal(newSub)
		if err != nil {
			return report, fmt.Errorf("failed to encode session registration: %w", err)
		}
		if _, _, err := callGateway("POST", "/api/v1/sessions", regBytes); err != nil {
			report.Binding = "failed (stage: session_registration)"
			report.Missing = append(report.Missing, "successful session registration on gateway")
			return report, fmt.Errorf("failed to register session on gateway: %w", err)
		}
		report.Binding = fmt.Sprintf("registered (new %s session bound to %s)", options.Harness, absWs)
	}

	toolSchemasBytes, _, err := callGateway("GET", "/api/v1/tool-schemas", nil)
	if err != nil {
		report.QueryProbe = "failed (stage: tool_discovery)"
		report.Missing = append(report.Missing, "accessible tool schemas from gateway")
		return report, fmt.Errorf("failed to discover tool schemas: %w", err)
	}
	var definitions []map[string]any
	if err := json.Unmarshal(toolSchemasBytes, &definitions); err != nil {
		report.QueryProbe = "failed (stage: tool_discovery)"
		report.Missing = append(report.Missing, "valid tool schemas from gateway")
		return report, fmt.Errorf("failed to decode tool schemas: %w", err)
	}
	tools := make([]string, 0, len(definitions))
	hasAmgApps := false
	for _, def := range definitions {
		if name, ok := def["name"].(string); ok && strings.TrimSpace(name) != "" {
			trimmed := strings.TrimSpace(name)
			tools = append(tools, trimmed)
			if trimmed == "amg_apps" {
				hasAmgApps = true
			}
		}
	}
	if len(tools) == 0 {
		report.QueryProbe = "failed (stage: tool_discovery)"
		report.Missing = append(report.Missing, "non-empty tool definitions from gateway")
		return report, errors.New("gateway returned empty tool definitions")
	}
	if !hasAmgApps {
		report.QueryProbe = "failed (stage: tool_discovery)"
		report.Missing = append(report.Missing, "required tool amg_apps in gateway tool definitions")
		return report, errors.New("required tool amg_apps not found in gateway tool schemas")
	}
	report.Tools = tools

	// Read-only probe for amg_apps
	_, _, err = callGateway("POST", "/api/v1/tools/amg_apps", []byte("{}"))
	if err != nil {
		report.QueryProbe = fmt.Sprintf("failed: %v", err)
		report.Missing = append(report.Missing, fmt.Sprintf("successful amg_apps read-only probe: %v", err))
		report.NextSteps = append(report.NextSteps, "verify gateway has amg_apps tool enabled and accessible")
		return report, fmt.Errorf("read-only amg_apps probe failed: %w", err)
	}
	report.QueryProbe = "ok (amg_apps read-only probe succeeded)"

	amgPath, err := os.Executable()
	if err != nil || strings.TrimSpace(amgPath) == "" {
		return report, fmt.Errorf("failed to resolve current executable path for amg command: %w", err)
	}
	amgPath = filepath.Clean(amgPath)

	args := []string{"mcp", "--url", options.URL, "--session", options.Session}
	if options.TokenFile != "" {
		absToken, err := filepath.Abs(options.TokenFile)
		if err != nil {
			absToken = options.TokenFile
		}
		args = append(args, "--token-file", absToken)
	}

	cfg := mcpConfigFile{
		MCPServers: map[string]mcpServerConfig{
			"amg": {
				Command: amgPath,
				Args:    args,
			},
		},
	}
	cfgBytes, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return report, fmt.Errorf("failed to encode MCP configuration: %w", err)
	}
	cfgBytes = append(cfgBytes, '\n')

	dir := filepath.Dir(options.Output)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return report, fmt.Errorf("failed to create directory for %s: %w", options.Output, err)
	}

	file, err := os.OpenFile(options.Output, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		if errors.Is(err, os.ErrExist) {
			existingBytes, readErr := os.ReadFile(options.Output)
			if readErr != nil {
				report.Missing = append(report.Missing, fmt.Sprintf("readable existing configuration at %s", options.Output))
				return report, fmt.Errorf("failed to read existing output file %s: %w", options.Output, readErr)
			}
			var existingCfg mcpConfigFile
			if unmarshalErr := json.Unmarshal(existingBytes, &existingCfg); unmarshalErr == nil && reflect.DeepEqual(existingCfg, cfg) {
				// Configuration is identical; keep existing file without rewriting
			} else {
				report.Missing = append(report.Missing, fmt.Sprintf("output path %s is already occupied with different configuration", options.Output))
				report.NextSteps = append(report.NextSteps, fmt.Sprintf("choose a different --output file or inspect %s", options.Output))
				return report, fmt.Errorf("output file %s already exists with different configuration; refusing to overwrite", options.Output)
			}
		} else {
			return report, fmt.Errorf("failed to create output file %s: %w", options.Output, err)
		}
	} else {
		if _, writeErr := file.Write(cfgBytes); writeErr != nil {
			_ = file.Close()
			return report, fmt.Errorf("failed to write configuration to %s: %w", options.Output, writeErr)
		}
		if closeErr := file.Close(); closeErr != nil {
			return report, fmt.Errorf("failed to close output file %s: %w", options.Output, closeErr)
		}
	}

	report.Missing = append(report.Missing,
		"host session has not yet loaded the generated MCP configuration",
		"tool permissions not yet granted by user (run with recommended --allowedTools)",
		"end-to-end tool call from within host session not yet verified (setup-prepared)",
	)

	quotedOutput := shellQuote(options.Output)
	quotedSession := shellQuote(options.Session)
	allowedTool := "mcp__amg__amg_apps"

	report.NextSteps = append(report.NextSteps,
		fmt.Sprintf("claude --mcp-config %s --resume %s --allowedTools %s", quotedOutput, quotedSession, allowedTool),
		"in Claude Code session, call tool amg_apps to verify end-to-end gateway connectivity",
		"verify host session ID, AMG registration ID, and MCP config ID are identical",
	)

	return report, nil
}

func workspacesMatch(a, b string) bool {
	cleanA := filepath.Clean(strings.TrimSpace(a))
	cleanB := filepath.Clean(strings.TrimSpace(b))
	if cleanA == cleanB {
		return true
	}
	absA, errA := filepath.Abs(cleanA)
	absB, errB := filepath.Abs(cleanB)
	if errA == nil && errB == nil && absA == absB {
		return true
	}
	return false
}
