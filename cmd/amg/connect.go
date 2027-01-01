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

	"github.com/arcadia/amg/internal/clientconfig"
	"github.com/arcadia/amg/internal/harness"
	"github.com/arcadia/amg/internal/harness/setup"
	"github.com/arcadia/amg/pkg/model"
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

// ConnectBindingReport is the stable result of `amg connect URL`.
type ConnectBindingReport struct {
	Schema       string          `json:"schema"`
	Mode         string          `json:"mode"`
	Status       string          `json:"status"`
	ClientConfig string          `json:"client_config"`
	GatewayURL   string          `json:"gateway_url"`
	Gateway      GatewayIdentity `json:"gateway"`
	TokenFile       string          `json:"token_file,omitempty"`
	SyncedHarnesses []string        `json:"synced_harnesses,omitempty"`
	Warnings        []string        `json:"warnings"`
	Missing         []string        `json:"missing,omitempty"`
	NextSteps       []string        `json:"next_steps,omitempty"`
}

func runConnect(args []string) error {
	if connectBindingRequested(args) {
		return runConnectBinding(args)
	}
	f := flag.NewFlagSet("connect", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	harness := f.String("harness", os.Getenv("AMG_HARNESS"), "Harness name (e.g. claude-code)")
	session := f.String("session", os.Getenv("AMG_SESSION_ID"), "Real Harness Session ID")
	workspace := f.String("workspace", os.Getenv("AMG_WORKSPACE"), "Workspace directory")
	url := f.String("url", os.Getenv("AMG_URL"), "Gateway URL")
	output := f.String("output", "", "Path to output standalone MCP configuration file")
	tokenFile := f.String("token-file", "", "Path to private bearer token file (default: AMG_TOKEN_FILE, or the binding for this gateway)")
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
	resolvedURL, _, err := clientconfig.ResolveURL(*url)
	if err != nil {
		return err
	}

	opts := ConnectOptions{
		Harness:   strings.TrimSpace(*harness),
		Session:   strings.TrimSpace(*session),
		Workspace: strings.TrimSpace(*workspace),
		URL:       strings.TrimSpace(resolvedURL),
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

// connectBindingRequested separates the persistent URL mode from the original
// one-session MCP configuration mode. Any explicit session flag keeps the old
// meaning.
func connectBindingRequested(args []string) bool {
	for _, arg := range args {
		name := arg
		if i := strings.IndexByte(name, '='); i >= 0 {
			name = name[:i]
		}
		switch name {
		case "--harness", "--session", "--workspace", "--output":
			return false
		}
	}
	return true
}

// splitConnectBindingArgs separates the optional positional URL from flags, so
// the documented `amg connect URL --json` form parses even though Go's flag
// package stops at the first positional argument.
func splitConnectBindingArgs(args []string) (flags, positional []string) {
	valueFlags := map[string]bool{"url": true, "token-file": true}
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			positional = append(positional, args[i+1:]...)
			break
		}
		if len(arg) < 2 || arg[0] != '-' {
			positional = append(positional, arg)
			continue
		}
		name := strings.TrimLeft(arg, "-")
		if strings.ContainsRune(name, '=') || !valueFlags[name] || i+1 >= len(args) {
			flags = append(flags, arg)
			continue
		}
		flags = append(flags, arg, args[i+1])
		i++
	}
	return flags, positional
}

// runConnectBinding implements `amg connect URL [--token-file PATH] [--json]`.
// It proves the address answers as a compatible AMG gateway with a usable tool
// catalog, then persists the binding. It never registers a session.
func runConnectBinding(args []string) error {
	f := flag.NewFlagSet("connect", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	urlFlag := f.String("url", "", "Gateway URL (alternative to the positional URL)")
	tokenFile := f.String("token-file", "", "Path to private bearer token file (default: AMG_TOKEN_FILE, or the binding for this gateway)")
	syncHarnesses := f.Bool("sync-harnesses", false, "Re-run setup for locally installed harness integrations against the new gateway URL")
	jsonOut := f.Bool("json", false, "Emit the binding report as JSON on stdout")
	f.Usage = func() {
		fmt.Fprintln(f.Output(), "Usage: amg connect URL [--token-file PATH] [--sync-harnesses] [--json]")
		fmt.Fprintln(f.Output(), "       amg connect --harness HARNESS --session ID --workspace PATH --url URL --output PATH [options]")
		f.PrintDefaults()
		fmt.Fprintln(f.Output(), "\nExamples:\n  amg connect http://127.0.0.1:17890\n  amg connect http://hub:17890 --token-file ~/.amg/token --sync-harnesses --json")
	}
	flagArgs, positional := splitConnectBindingArgs(args)
	if err := f.Parse(flagArgs); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if len(positional) > 1 {
		return fmt.Errorf("connect accepts at most one URL, got %d arguments", len(positional))
	}
	rawURL := strings.TrimSpace(*urlFlag)
	if len(positional) == 1 {
		if rawURL != "" {
			return errors.New("pass the gateway URL either positionally or with --url, not both")
		}
		rawURL = strings.TrimSpace(positional[0])
	}
	if rawURL == "" {
		return errors.New("usage: amg connect URL [--token-file PATH] [--json]")
	}
	report := ConnectBindingReport{
		Schema:    "amg.connect.v1",
		Mode:      "binding",
		Status:    "failed",
		Warnings:  []string{},
		Missing:   []string{},
		NextSteps: []string{},
	}
	baseURL, err := normalizeGatewayURL(rawURL)
	if err != nil {
		report.Missing = append(report.Missing, "valid gateway URL")
		report.NextSteps = append(report.NextSteps, "pass a URL such as http://127.0.0.1:17890")
		emitConnectBinding(report, *jsonOut)
		return err
	}
	report.GatewayURL = baseURL
	report.ClientConfig = clientconfig.Path("")

	// A token saved for another gateway is never offered here: only an explicit
	// --token-file, AMG_TOKEN_FILE, or the binding for this exact URL counts.
	tokenPath, tokenSource, err := clientconfig.ResolveTokenFor(baseURL, *tokenFile)
	if err != nil {
		report.Missing = append(report.Missing, "readable client binding carrying the token-file path")
		emitConnectBinding(report, *jsonOut)
		return err
	}
	var currentToken string
	if tokenPath != "" {
		abs, absErr := filepath.Abs(tokenPath)
		if absErr != nil {
			report.Missing = append(report.Missing, "resolvable token file path")
			emitConnectBinding(report, *jsonOut)
			return absErr
		}
		body, readErr := os.ReadFile(abs)
		if readErr != nil {
			if tokenSource != "client" {
				report.Missing = append(report.Missing, fmt.Sprintf("readable token file at %s", abs))
				report.NextSteps = append(report.NextSteps, "verify the token file path and permissions")
				emitConnectBinding(report, *jsonOut)
				return fmt.Errorf("failed to read token file %s: %w", abs, readErr)
			}
			// A previously saved binding token may have been removed locally;
			// in device_oauth mode we can fall through and acquire a fresh one.
			tokenPath = ""
		} else if trimmed := strings.TrimSpace(string(body)); trimmed == "" {
			if tokenSource != "client" {
				report.Missing = append(report.Missing, fmt.Sprintf("non-empty token file at %s", abs))
				emitConnectBinding(report, *jsonOut)
				return fmt.Errorf("token file %s is empty", abs)
			}
			tokenPath = ""
		} else {
			tokenPath = abs
			currentToken = trimmed
		}
	}

	client := &http.Client{Timeout: helloProbeTimeout}
	identity, err := probeGatewayHello(context.Background(), client, baseURL)
	if err != nil {
		report.Missing = append(report.Missing, fmt.Sprintf("AMG gateway answering /api/v1/hello at %s", baseURL))
		report.NextSteps = append(report.NextSteps, "start the gateway with 'amg serve' and verify the URL")
		emitConnectBinding(report, *jsonOut)
		return err
	}
	report.Gateway = identity
	report.Warnings = gatewayWarnings(baseURL, identity)

	fetchToolSchemas := func(tok string) (int, []byte, error) {
		req, rerr := http.NewRequestWithContext(context.Background(), http.MethodGet, strings.TrimRight(baseURL, "/")+"/api/v1/tool-schemas", nil)
		if rerr != nil {
			return 0, nil, rerr
		}
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
		resp, derr := client.Do(req)
		if derr != nil {
			return 0, nil, derr
		}
		defer resp.Body.Close()
		body, rerr := io.ReadAll(resp.Body)
		return resp.StatusCode, body, rerr
	}

	// A hello alone does not prove the management surface works. Read the
	// authoritative tool catalog once; it is the same source the MCP bridge and
	// extensions consume.
	statusCode, schemaBody, err := fetchToolSchemas(currentToken)
	if err != nil {
		report.Missing = append(report.Missing, "reachable gateway tool-schemas endpoint")
		report.NextSteps = append(report.NextSteps, "verify the gateway answered /api/v1/hello and retry")
		emitConnectBinding(report, *jsonOut)
		return err
	}
	if statusCode == http.StatusUnauthorized && identity.AuthMode == model.AuthModeDeviceOAuth && tokenSource != "flag" {
		loginPath := clientconfig.TokenPathForGateway(baseURL)
		loginRes, loginErr := runDeviceFlowLogin(context.Background(), baseURL, "", loginPath, os.Stderr)
		if loginErr != nil {
			report.Missing = append(report.Missing, "completed OAuth device authorization")
			report.NextSteps = append(report.NextSteps, "approve the device code on the Hub with 'amg auth approve <code>' and retry")
			emitConnectBinding(report, *jsonOut)
			return loginErr
		}
		newBytes, readErr := os.ReadFile(loginRes.TokenFile)
		if readErr != nil {
			emitConnectBinding(report, *jsonOut)
			return fmt.Errorf("failed to read newly saved token file %s: %w", loginRes.TokenFile, readErr)
		}
		tokenPath = loginRes.TokenFile
		currentToken = strings.TrimSpace(string(newBytes))
		statusCode, schemaBody, err = fetchToolSchemas(currentToken)
		if err != nil {
			report.Missing = append(report.Missing, "reachable gateway tool-schemas endpoint after device login")
			emitConnectBinding(report, *jsonOut)
			return err
		}
	}
	if statusCode >= 300 {
		report.Missing = append(report.Missing, fmt.Sprintf("tool-schemas HTTP 2xx (got %d)", statusCode))
		emitConnectBinding(report, *jsonOut)
		return fmt.Errorf("gateway tool-schemas returned HTTP %d: %s", statusCode, strings.TrimSpace(string(schemaBody)))
	}
	var definitions []map[string]any
	if err := json.Unmarshal(schemaBody, &definitions); err != nil {
		report.Missing = append(report.Missing, "valid JSON tool schemas")
		emitConnectBinding(report, *jsonOut)
		return fmt.Errorf("failed to decode tool schemas: %w", err)
	}
	hasAmgApps := false
	for _, definition := range definitions {
		if name, ok := definition["name"].(string); ok && name == "amg_apps" {
			hasAmgApps = true
		}
	}
	if len(definitions) == 0 || !hasAmgApps {
		report.Missing = append(report.Missing, "non-empty tool schemas including amg_apps")
		report.NextSteps = append(report.NextSteps, "upgrade or start an AMG gateway that serves its tool catalog")
		emitConnectBinding(report, *jsonOut)
		return errors.New("gateway did not publish the amg_apps tool schema")
	}

	cfg := &clientconfig.Config{
		Schema:     clientconfig.Schema,
		GatewayURL: baseURL,
		TokenFile:  tokenPath,
		VerifiedAt: time.Now().UTC(),
		Gateway: clientconfig.Gateway{
			Name:           identity.Name,
			Version:        identity.Version,
			Protocol:       identity.Protocol,
			Mode:           identity.Mode,
			AuthMode:       identity.AuthMode,
			TrustedNetwork: identity.TrustedNetwork,
		},
	}
	if err := clientconfig.Save(report.ClientConfig, cfg); err != nil {
		report.Missing = append(report.Missing, fmt.Sprintf("writable client config at %s", report.ClientConfig))
		emitConnectBinding(report, *jsonOut)
		return err
	}
	report.Status = "connected"
	report.TokenFile = tokenPath
	report.NextSteps = append(report.NextSteps, "run 'amg setup <harness>' to write the harness entry")

	stateDir := setupStateDir("")
	installed, _ := setup.ListInstalledRecords(stateDir)
	if *syncHarnesses && len(installed) > 0 {
		binary, binErr := os.Executable()
		if binErr != nil {
			report.Warnings = append(report.Warnings, fmt.Sprintf("could not sync harnesses: failed to resolve amg executable: %v", binErr))
		} else {
			for _, id := range installed {
				integ, ok := harness.Get(id)
				if !ok {
					continue
				}
				opts, found, oerr := setup.SyncOptionsForInstalled(integ, stateDir, baseURL, tokenPath, filepath.Clean(binary), "")
				if oerr != nil {
					report.Warnings = append(report.Warnings, fmt.Sprintf("could not sync harness %s: %v", id, oerr))
					continue
				}
				if !found {
					continue
				}
				srep, serr := setup.Setup(integ, opts)
				if serr != nil {
					report.Warnings = append(report.Warnings, fmt.Sprintf("failed to sync harness %s: %v", id, serr))
					continue
				}
				if srep != nil && len(srep.Conflicts) > 0 {
					report.Warnings = append(report.Warnings, fmt.Sprintf("syncing harness %s hit conflict(s); run 'amg setup %s --upgrade'", id, id))
					continue
				}
				report.SyncedHarnesses = append(report.SyncedHarnesses, id)
			}
		}
	}

	emitConnectBinding(report, *jsonOut)
	if !*syncHarnesses && !*jsonOut && len(installed) > 0 {
		fmt.Printf("tip: %d harness integration(s) installed (%s); run 'amg setup --all --upgrade' to sync them\n", len(installed), strings.Join(installed, ", "))
	}
	return nil
}

func emitConnectBinding(report ConnectBindingReport, asJSON bool) {
	if asJSON {
		data, err := json.MarshalIndent(report, "", "  ")
		if err == nil {
			fmt.Println(string(data))
		}
		return
	}
	if report.Status == "connected" {
		fmt.Printf("AMG connected %s\nclient config: %s\n", report.GatewayURL, report.ClientConfig)
		if report.TokenFile != "" {
			fmt.Printf("token file: %s\n", report.TokenFile)
		}
		if len(report.SyncedHarnesses) > 0 {
			fmt.Printf("synced harnesses: %s\n", strings.Join(report.SyncedHarnesses, ", "))
		}
		return
	}
	fmt.Printf("AMG connection failed: %s\n", strings.Join(report.Missing, "; "))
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

	// The credential follows the gateway actually selected: a persisted token
	// belongs to the binding's own address and is never offered to another one.
	tokenPath, _, err := clientconfig.ResolveTokenFor(baseURL, options.TokenFile)
	if err != nil {
		report.Binding = "failed (stage: credential)"
		report.Missing = append(report.Missing, "readable client binding carrying the token-file path")
		return report, err
	}
	options.TokenFile = tokenPath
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
