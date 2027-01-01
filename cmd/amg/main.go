package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/arcadia/amg/internal/api"
	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/plugin"
	"github.com/arcadia/amg/internal/runtime"
	"github.com/arcadia/amg/pkg/model"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		var exit exitCodeError
		if errors.As(err, &exit) {
			os.Exit(exit.Code)
		}
		var reported exitError
		if errors.As(err, &reported) {
			if reported.err != nil {
				fmt.Fprintln(os.Stderr, reported.err)
			}
			os.Exit(reported.code)
		}
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// exitError carries the documented process exit code of a command whose
// outcome is neither plain success nor plain failure, such as a conflict.
type exitError struct {
	code int
	err  error
}

func (e exitError) Error() string {
	if e.err == nil {
		return ""
	}
	return e.err.Error()
}

func run(args []string) error {
	if len(args) == 0 || args[0] == "help" || args[0] == "--help" || args[0] == "-h" {
		fmt.Println(`AMG Agent Message Gateway

Core Daily Commands:
  up [--data-dir PATH] [--listen 127.0.0.1:17890] [--config FILE] [--web-dir PATH] [--mode local|hub] [--auth-mode none|device_oauth] [--auth-static-token-file PATH] [-d|--detach]
  down
  status | whoami [--json] [--url URL] [--session ID]
  auth login|pending|approve <user_code>|deny <user_code>|tokens|revoke <id> [--url URL] [--token-file PATH] [--json]
  doctor [--only LAYER] [--json] [--url URL] [--session ID] [--harness ID] [--config FILE] [--data-dir PATH]
  trace <id> [--json] [--session ID] [--url URL] [--token-file PATH]
  agent ls|create <id>|set <id>|claim <name> [--title T] [--harness H] [--workspace W] [--runtime R] [--session ID] [--json]
  send <target> <content> [--title T] [--data JSON] [--operation-id ID] [--mode send|reply|update] [--reply-to EVENT_ID] [--session ID] [--json]
  task create|update|message [--id SLUG] [--key SLUG] [--to RECEIVER] [--instruction TEXT] [--status STATUS] [--session ID] [--operation-id ID] [--json]
  channels [--json] [--url URL] [--token-file PATH]
  inbox create <name> [--id SLUG] [--save-token PATH]|ls [--status active|all]|close <id> [--session ID] [--json]
  dm ls|open <peer>|send <dm_id_or_peer> <message>|read <dm_id_or_peer>|close <dm_id_or_peer> [--session ID] [--json]
  tools list [--json] | describe <name> [--json] | docgen [--write PATH] [--check PATH]

Setup, Operations & Low-Level Commands:
  serve --data-dir PATH --listen 127.0.0.1:17890 --config FILE --web-dir PATH [--mode local|hub] [--auth-mode none|device_oauth] [--auth-static-token-file PATH]
  runner --config FILE [--url URL] [--data-dir PATH]
  integrations [--json] [--no-probe] [--harness ID]
  connect URL [--token-file PATH] [--json]
  connect --harness HARNESS --session ID --workspace PATH --url URL --output PATH [--token-file PATH]
  setup <harness> [--dry-run] [--json] [--config-root PATH] [--state-dir PATH] [--url URL] [--token-file PATH]
  unsetup <harness> [--dry-run] [--json] [--config-root PATH] [--state-dir PATH]
  config mcp show --host <harness> [--json] [--url URL] [--config-root PATH]
  demo run --session ID --state-dir PATH [--json] [--timeout DURATION]
  demo status --state-dir PATH [--json]
  demo cleanup --state-dir PATH [--json]
  tool NAME --session ID --json OBJECT [--url URL] [--token-file PATH] [--operation-id ID]
  mcp --session ID [--url URL] [--token-file PATH] [--harness HARNESS] [--workspace PATH]
  session register --json OBJECT | session end ID
  subscription put ID --json OBJECT | subscription delete ID
  plugin install PATH | plugin enable ID | plugin disable ID | plugin uninstall ID
  resource owner APP RESOURCE_ID [--url URL] | resource bind APP RESOURCE_ID --owner OWNER_ID [--url URL] | resource unbind APP RESOURCE_ID --owner OWNER_ID [--url URL]
  vault list APP | vault put APP NAME [--value-file PATH] [--rev N] | vault reveal APP NAME | vault revoke APP NAME --rev N
  lark setup [--template NAME] [--no-wait] [--device-code CODE] [--json] [--replace] [--owner-open-id OU_ID] [--url URL]

AMG_URL, AMG_SESSION_ID, AMG_TOKEN_FILE supply connection defaults; a URL without a scheme is treated as http. When no flag or environment value is set, connect/setup/doctor/tool/status use ~/.amg/client.json (AMG_CLIENT_CONFIG). Point AMG_URL (or --url) at a Hub address to attach an already registered remote session. A vault value is read only from stdin or --value-file, never from an argument. AMG_DEMO_STATE_DIR supplies the demo's state directory when --state-dir is omitted. Subscriptions are configured in files/CLI and shown read-only in the UI.`)
		return nil
	}
	if args[0] == "up" {
		return runUp(args[1:])
	}
	if args[0] == "down" {
		return runDown(args[1:])
	}
	if args[0] == "serve" {
		return serve(args[1:])
	}
	if args[0] == "auth" {
		return runAuth(args[1:])
	}
	if args[0] == "runner" || args[0] == "host" {
		// "host" stays as a hidden compatibility alias for "runner".
		return runRunner(args[1:])
	}
	if args[0] == "trace" {
		return runTrace(args[1:])
	}
	if args[0] == "agent" {
		return runAgent(args[1:])
	}
	if args[0] == "send" {
		return runSend(args[1:])
	}
	if args[0] == "task" {
		return runTask(args[1:])
	}
	if args[0] == "channels" {
		return runChannels(args[1:])
	}
	if args[0] == "inbox" {
		return runInbox(args[1:])
	}
	if args[0] == "dm" {
		return runDM(args[1:])
	}
	if args[0] == "tools" {
		return runTools(args[1:])
	}
	if args[0] == "connect" {
		return runConnect(args[1:])
	}
	if args[0] == "integrations" {
		return runIntegrations(args[1:])
	}
	if args[0] == "demo" {
		return runDemo(args[1:])
	}
	if args[0] == "doctor" {
		return runDoctor(args[1:])
	}
	if args[0] == "status" || args[0] == "whoami" {
		return runStatus(args[1:])
	}
	if args[0] == "setup" || args[0] == "unsetup" {
		command := runSetup
		if args[0] == "unsetup" {
			command = runUnsetup

		}
		code, err := command(args[1:])
		if err != nil || code != 0 {
			return exitError{code: code, err: err}
		}
		return nil
	}
	if args[0] == "config" {
		return runConfig(args[1:])
	}
	if args[0] == "vault" {
		return runVault(args[1:])
	}
	if args[0] == "resource" {
		return runResource(args[1:])
	}
	if args[0] == "lark" {
		return runLark(args[1:])
	}
	url := os.Getenv("AMG_URL")
	session := os.Getenv("AMG_SESSION_ID")
	tokenFile := os.Getenv("AMG_TOKEN_FILE")
	harness := os.Getenv("AMG_HARNESS")
	workspace := os.Getenv("AMG_WORKSPACE")
	operationID := os.Getenv("AMG_OPERATION_ID")
	sessionEnv := ""
	f := flag.NewFlagSet(args[0], flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	f.StringVar(&url, "url", url, "Gateway URL")
	f.StringVar(&session, "session", session, "Harness Session ID")
	f.StringVar(&tokenFile, "token-file", tokenFile, "Path to private bearer token file")
	f.StringVar(&harness, "harness", harness, "Harness name (e.g. claude-code)")
	f.StringVar(&workspace, "workspace", workspace, "Workspace directory")
	f.StringVar(&operationID, "operation-id", operationID, "Transport operation identity for retry deduplication")
	f.StringVar(&sessionEnv, "session-env", "", "Environment variable the host exports with the authoritative session ID (overrides --session and AMG_SESSION_ID)")
	raw := f.String("json", "{}", "JSON arguments")
	file := f.String("file", "", "Read JSON arguments from file")
	pos := []string{}
	rest := args[1:]
	for len(rest) > 0 && !strings.HasPrefix(rest[0], "-") {
		pos = append(pos, rest[0])
		rest = rest[1:]
	}
	if err := f.Parse(rest); err != nil {
		return err
	}
	if len(f.Args()) > 0 {
		return errors.New("unexpected arguments")
	}
	// Every CLI transport (tool, mcp, session, agent, subscription, plugin) reaches
	// the gateway through AMG_URL/--url, including one in another machine's Hub.
	// Resolve the URL and its credential after flags so an explicit --url or
	// --token-file never loads a lower-priority source it would override.
	resolvedURL, resolvedToken, err := resolveGatewayCredential(url, tokenFile)
	if err != nil {
		return err
	}
	url = resolvedURL
	tokenFile = resolvedToken
	normalizedURL, urlErr := normalizeGatewayURL(url)
	if urlErr != nil {
		return urlErr
	}
	url = normalizedURL
	// The installed MCP configuration can name the variable its host exports
	// instead of a literal session id: the id is only known once the host starts
	// this bridge, and a guessed or fabricated id is never used. When
	// --session-env is passed it is authoritative: an inherited AMG_SESSION_ID
	// or an explicit --session never overrides the host's own variable, and an
	// empty variable fails instead of falling back to either.
	if sessionEnv != "" {
		resolved := resolveSessionEnv(sessionEnv)
		if resolved == "" {
			return fmt.Errorf("--session-env %s is set but that variable is empty: the host did not export an authoritative session ID", sessionEnv)
		}
		session = resolved
	}
	if *file != "" {
		b, err := os.ReadFile(*file)
		if err != nil {
			return err
		}
		*raw = string(b)
	}
	if !json.Valid([]byte(*raw)) {
		return errors.New("--json/--file must contain valid JSON")
	}
	var token string
	if tokenFile != "" {
		b, err := os.ReadFile(tokenFile)
		if err != nil {
			return fmt.Errorf("failed to read token file %s: %w", tokenFile, err)
		}
		token = strings.TrimSpace(string(b))
	}
	client := &http.Client{Timeout: 6 * time.Minute}
	call := func(method, path string, body []byte, extra ...map[string]string) ([]byte, error) {
		req, err := http.NewRequest(method, strings.TrimRight(url, "/")+path, bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json")
		if session != "" {
			req.Header.Set("X-AMG-Session-ID", session)
		}
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		for _, m := range extra {
			for k, v := range m {
				if v != "" {
					req.Header.Set(k, v)
				}
			}
		}
		resp, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		if err != nil {
			return nil, err
		}
		if resp.StatusCode >= 300 {
			return nil, formatCLIHTTPError(resp.StatusCode, b)
		}
		return b, nil
	}
	var result []byte
	switch args[0] {
	case "tool":
		if len(pos) != 1 {
			return errors.New("tool requires NAME")
		}
		var extraHeaders map[string]string
		if operationID != "" {
			extraHeaders = map[string]string{
				"Idempotency-Key": operationID,
			}
		}
		result, err = call("POST", "/api/v1/tools/"+pos[0], []byte(*raw), extraHeaders)
	case "mcp":
		if len(pos) != 0 {
			return errors.New("mcp accepts only flags")
		}
		if operationID != "" {
			return errors.New("mcp does not accept --operation-id: long-running bridge cannot have fixed operation identity; operation identity must be provided per tool call via _meta[\"amg/operation-id\"]")
		}
		if session == "" {
			return errors.New("mcp requires --session or AMG_SESSION_ID")
		}
		subscribersBytes, err := call("GET", "/api/v1/subscribers", nil)
		if err != nil {
			return fmt.Errorf("failed to verify session with gateway: %w", err)
		}
		var subscribers []model.Subscriber
		if err := json.Unmarshal(subscribersBytes, &subscribers); err != nil {
			return fmt.Errorf("failed to decode subscribers from gateway: %w", err)
		}
		var found *model.Subscriber
		for i := range subscribers {
			if subscribers[i].ID == session {
				found = &subscribers[i]
				break
			}
		}
		if found != nil {
			if found.Kind != "session" {
				return fmt.Errorf("subscriber %q is a %s, cannot be used as an MCP session", session, found.Kind)
			}
			if found.Status == "ended" {
				return fmt.Errorf("session %q has ended and cannot be reused", session)
			}
			if harness != "" && found.Harness != "" && !strings.EqualFold(found.Harness, harness) {
				return fmt.Errorf("session %q is registered with harness %q (requested %q)", session, found.Harness, harness)
			}
			if workspace != "" && found.Workspace != "" && !workspacesMatch(found.Workspace, workspace) {
				return fmt.Errorf("session %q is registered with workspace %q (requested %q)", session, found.Workspace, workspace)
			}
		} else {
			if strings.TrimSpace(harness) == "" {
				return fmt.Errorf("session %q is not registered on gateway; supply --harness or register session first", session)
			}
			ws := strings.TrimSpace(workspace)
			if ws == "" {
				var err error
				ws, err = os.Getwd()
				if err != nil {
					return fmt.Errorf("failed to determine working directory for session registration: %w", err)
				}
			}
			absWs, err := filepath.Abs(ws)
			if err != nil {
				absWs = ws
			}
			reg := model.Subscriber{
				ID:        session,
				Kind:      "session",
				Title:     fmt.Sprintf("%s session", harness),
				Harness:   harness,
				Workspace: absWs,
				LaunchSettings: &model.AgentSettings{
					Harness:   harness,
					Workspace: absWs,
				},
			}
			regBody, err := json.Marshal(reg)
			if err != nil {
				return fmt.Errorf("failed to encode session registration: %w", err)
			}
			if _, err := call("POST", "/api/v1/sessions", regBody); err != nil {
				return fmt.Errorf("failed to register session on gateway: %w", err)
			}
		}
		schemas, err := call("GET", "/api/v1/tool-schemas", nil)
		if err != nil {
			return fmt.Errorf("failed to read tool schemas from the gateway: %w", err)
		}
		var definitions []map[string]any
		if err = json.Unmarshal(schemas, &definitions); err != nil {
			return fmt.Errorf("invalid tool schemas from the gateway: %w", err)
		}
		server, err := api.NewMCPFromDefinitions(definitions, func(ctx context.Context, req *mcp.CallToolRequest, name string, args json.RawMessage) (any, error) {
			var opID string
			if req != nil && req.Extra != nil && req.Extra.Header != nil {
				opID = strings.TrimSpace(req.Extra.Header.Get("Idempotency-Key"))
			}
			if req != nil && req.Params.Meta != nil {
				if val, exists := req.Params.Meta["amg/operation-id"]; exists {
					metaOpID, ok := val.(string)
					if !ok || strings.TrimSpace(metaOpID) == "" {
						return nil, fmt.Errorf("invalid _meta[\"amg/operation-id\"]: must be non-empty string, got %T", val)
					}
					metaOpID = strings.TrimSpace(metaOpID)
					if opID != "" && opID != metaOpID {
						return nil, fmt.Errorf("operation-id conflict: header Idempotency-Key %q != meta %q", opID, metaOpID)
					}
					opID = metaOpID
				}
			}
			var extraHeaders map[string]string
			if opID != "" {
				extraHeaders = map[string]string{
					"Idempotency-Key": opID,
				}
			}
			b, e := call("POST", "/api/v1/tools/"+name, args, extraHeaders)
			if e != nil {
				return nil, e
			}
			return json.RawMessage(b), nil
		})
		if err != nil {
			return err
		}
		return server.Run(context.Background(), &mcp.StdioTransport{})
	case "session":
		if len(pos) == 1 && pos[0] == "register" {
			result, err = call("POST", "/api/v1/sessions", []byte(*raw))
		} else if len(pos) == 2 && pos[0] == "end" {
			result, err = call("POST", "/api/v1/sessions/"+pos[1]+"/end", []byte(`{}`))
		} else {
			return errors.New("session register --json OBJECT or session end ID")
		}
	case "subscription":
		if len(pos) != 2 {
			return errors.New("subscription put/delete ID")
		}
		switch pos[0] {
		case "put":
			result, err = call("PUT", "/api/v1/subscriptions/"+pos[1], []byte(*raw))
		case "delete":
			result, err = call("DELETE", "/api/v1/subscriptions/"+pos[1], nil)
		default:
			return errors.New("unknown subscription command")
		}
	case "plugin":
		if len(pos) != 2 {
			return errors.New("plugin install/enable/disable/uninstall PATH_OR_ID")
		}
		switch pos[0] {
		case "install":
			b, _ := json.Marshal(map[string]string{"path": pos[1]})
			result, err = call("POST", "/api/v1/plugins", b)
		case "enable", "disable":
			b, _ := json.Marshal(map[string]bool{"enabled": pos[0] == "enable"})
			result, err = call("PUT", "/api/v1/plugins/"+pos[1]+"/enabled", b)
		case "uninstall":
			result, err = call("DELETE", "/api/v1/plugins/"+pos[1], nil)
		default:
			return errors.New("unknown plugin command")
		}
	default:
		return fmt.Errorf("unknown command %q", args[0])
	}
	if err != nil {
		return err
	}
	fmt.Println(string(result))
	return nil
}

type pluginConfig struct {
	Path    string `json:"path"`
	Enabled *bool  `json:"enabled,omitempty"`
}

func (p *pluginConfig) UnmarshalJSON(b []byte) error {
	var str string
	if err := json.Unmarshal(b, &str); err == nil {
		p.Path = str
		return nil
	}
	type rawPlugin pluginConfig
	var raw rawPlugin
	if err := json.Unmarshal(b, &raw); err != nil {
		return err
	}
	*p = pluginConfig(raw)
	return nil
}

type configuration struct {
	AuthMode            string `json:"auth_mode,omitempty"`
	AuthStaticTokenFile string `json:"auth_static_token_file,omitempty"`
	Agents              []struct {
		ID       string              `json:"id"`
		Title    string              `json:"title"`
		Settings model.AgentSettings `json:"settings"`
	} `json:"agents"`
	Subscriptions []model.SubscriptionRequest `json:"subscriptions"`
	Plugins       []pluginConfig              `json:"plugins"`
}

func resolvePluginPath(configPath, p string) string {
	if filepath.IsAbs(p) {
		return p
	}
	if _, err := os.Stat(p); err == nil {
		return p
	}
	if configPath != "" {
		rel := filepath.Join(filepath.Dir(configPath), p)
		if _, err := os.Stat(rel); err == nil {
			return rel
		}
	}
	return p
}

func readConfiguration(path string) (configuration, error) {
	if path == "" {
		return configuration{}, nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return configuration{}, err
	}
	var cfg configuration
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if err = d.Decode(&cfg); err != nil {
		return configuration{}, err
	}
	var extra any
	if err = d.Decode(&extra); err != io.EOF {
		return configuration{}, errors.New("configuration must contain one JSON object")
	}
	return cfg, nil
}

func loadConfig(ctx context.Context, path string, service *core.Service, registry *plugin.Registry) error {
	if path == "" {
		return nil
	}
	cfg, err := readConfiguration(path)
	if err != nil {
		return err
	}
	installItem := func(item pluginConfig) error {
		p := resolvePluginPath(path, item.Path)
		// Declarative config application is idempotent: on a data dir restored
		// with the same plugin id from the same manifest file this converges
		// (identity, installed state and live child are kept, the configured
		// enabled value is applied) instead of failing as a duplicate install.
		if err := registry.ApplyConfigured(ctx, p, item.Enabled); err != nil {
			return fmt.Errorf("plugin %s: %w", item.Path, err)
		}
		return nil
	}
	// Plugins are installed before agents and subscriptions, so a Runtime a
	// configured new-session snapshot names is already registered when that snapshot
	// is resolved: the gateway never guesses a Runtime or falls back to a default.
	for _, p := range cfg.Plugins {
		if err := installItem(p); err != nil {
			return err
		}
	}
	for _, a := range cfg.Agents {
		if a.ID == "" {
			return errors.New("agent id is required")
		}
		if err := service.PutAgent(ctx, model.Subscriber{ID: a.ID, Kind: "agent", Title: a.Title}, a.Settings); err != nil {
			return fmt.Errorf("agent %s: %w", a.ID, err)
		}
	}
	for _, s := range cfg.Subscriptions {
		if s.ID == "" {
			return errors.New("configured subscription id is required")
		}
		if _, err := service.CreateSubscription(ctx, s.Subscription()); err != nil {
			return fmt.Errorf("subscription %s: %w", s.ID, err)
		}
	}
	return nil
}

func readPrivateTokenFile(path string) (string, error) {
	info, err := os.Stat(path)
	if err != nil {
		return "", fmt.Errorf("failed to stat auth static token file %s: %w", path, err)
	}
	if info.Mode().Perm()&0o077 != 0 {
		return "", fmt.Errorf("auth static token file %s is readable by group or others (mode %04o); it must be 0600", path, info.Mode().Perm())
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("failed to read auth static token file %s: %w", path, err)
	}
	tok := strings.TrimSpace(string(b))
	if tok == "" {
		return "", fmt.Errorf("auth static token file %s is empty", path)
	}
	return tok, nil
}

func serve(args []string) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return serveWithContext(ctx, args)
}

func serveWithContext(ctx context.Context, args []string) error {
	f := flag.NewFlagSet("serve", flag.ContinueOnError)
	data := f.String("data-dir", ".amg/data", "Persistent gateway state directory")
	listen := f.String("listen", "127.0.0.1:17890", "HTTP listen address")
	retention := f.Duration("retention", 30*24*time.Hour, "Finite event retention duration")
	config := f.String("config", "", "JSON App/agent/subscription configuration file")
	web := f.String("web-dir", "web", "Shared UI assets directory")
	mode := f.String("mode", "", "Deployment mode (local or hub); defaults to AMG_MODE or 'local'")
	authModeFlag := f.String("auth-mode", "", "Hub authentication mode (none or device_oauth); defaults to AMG_AUTH_MODE, config auth_mode, or 'none'")
	authStaticTokenFileFlag := f.String("auth-static-token-file", "", "Path to 0600 static admin bearer token file")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return errors.New("unexpected serve arguments")
	}
	deployMode := strings.TrimSpace(*mode)
	if deployMode == "" {
		deployMode = strings.TrimSpace(os.Getenv("AMG_MODE"))
	}
	if deployMode == "" {
		deployMode = "local"
	}
	if deployMode != "local" && deployMode != "hub" {
		return fmt.Errorf("invalid mode %q: must be 'local' or 'hub'", deployMode)
	}
	var fileCfg configuration
	if strings.TrimSpace(*config) != "" {
		var cerr error
		fileCfg, cerr = readConfiguration(*config)
		if cerr != nil {
			return cerr
		}
	}
	authMode := strings.TrimSpace(*authModeFlag)
	if authMode == "" {
		authMode = strings.TrimSpace(os.Getenv("AMG_AUTH_MODE"))
	}
	if authMode == "" {
		authMode = strings.TrimSpace(fileCfg.AuthMode)
	}
	if authMode == "" {
		authMode = model.AuthModeNone
	}
	if authMode != model.AuthModeNone && authMode != model.AuthModeDeviceOAuth {
		return fmt.Errorf("invalid auth mode %q: must be %q or %q", authMode, model.AuthModeNone, model.AuthModeDeviceOAuth)
	}
	staticTokenFile := strings.TrimSpace(*authStaticTokenFileFlag)
	if staticTokenFile == "" {
		staticTokenFile = strings.TrimSpace(os.Getenv("AMG_AUTH_STATIC_TOKEN_FILE"))
	}
	if staticTokenFile == "" {
		staticTokenFile = strings.TrimSpace(fileCfg.AuthStaticTokenFile)
	}
	var staticAuthToken string
	if staticTokenFile != "" {
		var terr error
		staticAuthToken, terr = readPrivateTokenFile(staticTokenFile)
		if terr != nil {
			return terr
		}
	}
	if *retention <= 0 {
		return errors.New("retention must be positive")
	}
	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	defer listener.Close()
	host, port, err := net.SplitHostPort(listener.Addr().String())
	if err != nil {
		return err
	}
	isLoopbackAddr := isLoopback(*listen) && isLoopback(listener.Addr().String())
	if !isLoopbackAddr && authMode != model.AuthModeDeviceOAuth {
		fmt.Fprintf(os.Stderr, "WARNING: AMG listening on non-loopback address (%s) without authentication. Ensure this gateway is exposed only on a trusted private network.\n", listener.Addr().String())
	}
	if deployMode == "hub" && isLoopbackAddr {
		fmt.Fprintf(os.Stderr, "WARNING: mode=hub but AMG is listening on loopback (%s); remote clients cannot reach this Hub. Bind a concrete address those machines can reach, e.g. --listen <tailnet-ip>:17890.\n", listener.Addr().String())
	}
	wildcard := host == "" || host == "0.0.0.0" || host == "::"
	if wildcard {
		host = "127.0.0.1"
	}
	gatewayURL := "http://" + net.JoinHostPort(host, port)
	// The runtime directory owns every runtime id on this Hub, local and remote.
	// It is built first so its persisted ownership snapshot is loaded before any
	// plugin claims an id.
	runtimes, err := runtime.NewDirectory(runtime.Options{DataDir: *data})
	if err != nil {
		return err
	}
	defer runtimes.Close()
	// The listening line is what a client copies into AMG_URL or --url. On a
	// wildcard bind the reachable address cannot be derived here, so print the
	// bind itself and say so instead of advertising a loopback URL no remote
	// client can use.
	advertisedURL := gatewayURL
	if wildcard {
		advertisedURL = "http://" + listener.Addr().String()
	}
	// The vault is opened once, before either side that needs it: the registry resolves
	// plugin environments from it and Core owns it. A vault that cannot be trusted is
	// reported here and stays unusable, instead of being repaired into a store that
	// either forgets every credential or starts without them silently.
	vault, err := core.OpenVault(*data)
	if err != nil {
		return err
	}
	// The vault capability is closed on every exit path below, so a failed startup
	// never leaves a usable store or its key material behind. Close is idempotent;
	// Service.Close seals it again on the orderly path.
	defer func() { _ = vault.Close() }()
	if status := vault.Status(); status != nil {
		fmt.Fprintf(os.Stderr, "WARNING: App vault unavailable (%v). Credentials and settings are not served until the master key in the data directory is restored.\n", status)
	}
	registry, err := plugin.New(ctx, plugin.Options{
		DataDir:           *data,
		Vault:             vault,
		ReservedToolNames: api.BuiltinToolNames(),
	})
	if err != nil {
		// A plugins.json this build cannot read or parse is a startup refusal with its
		// own message. The nil registry must never reach Core, the App authorizer
		// wiring or the deferred Close: that path is a nil-receiver panic that hides
		// the configuration error an operator has to fix.
		return fmt.Errorf("init plugin registry: %w", err)
	}
	defer registry.Close()
	registry.SetRuntimeOwner(runtimes)
	service, err := core.New(ctx, core.Options{
		DataDir:    *data,
		Retention:  *retention,
		Catalog:    registry,
		GatewayURL: gatewayURL,
		// The same vault the registry resolves plugin environments from is the one Core
		// owns, so a value written through the management surface is the value the next
		// spawn receives.
		Vault: vault,
		// The plugin registry is also the generic App capability provider: it
		// authorizes App access and composes App-owned messages. Both are wired
		// explicitly rather than derived, so a protected App stays closed and an
		// App-targeted send is never silently re-interpreted locally.
		AppAuthorizer:   registry,
		MessageComposer: registry,
		Runtimes:        runtimes,
	})
	if err != nil {
		return err
	}
	// App scopes are bound to the App that declared them, and only Core can
	// mint them: the registry stays a metadata-only server until this binding,
	// so no plugin handshake ever grants business write authority on its own.
	registry.Activate(service)
	defer service.Close()
	// Inbox version-2 migration and the Core default-route cutover are ordered:
	// a failed file migration keeps the previous routes serving, and Core does not
	// disable them until every binding and retained audience is durable.
	if err = registry.ResolveInboxBindings(ctx); err != nil {
		return fmt.Errorf("migrate named Inbox bindings: %w", err)
	}
	if err = service.CutoverInboxDefaultRoutes(ctx); err != nil {
		return fmt.Errorf("cut over Inbox default routes: %w", err)
	}
	// In-process Apps that own durable scheduled work bind their long-lived scope
	// and due handler once, then reconcile what they stored before the restart.
	// The handler is bound first so no occurrence is claimed by an App that is
	// not yet ready to act on it.
	if err = bindBackgroundApps(ctx, service, registry); err != nil {
		return err
	}
	// The Task App is the one in-process App whose dispatch outcome depends on the
	// lifecycle facts Core publishes: only an explicit ended session orphans a
	// task, and the fact channel delivers that without waiting for the next sweep.
	// Its records live in its own aggregate document, so the reconciler is what
	// finishes deadlines and effects a restart left behind.
	if task := registry.TaskApp(); task != nil {
		facts, detach := service.SubscribeSessionFacts(task.AppID())
		go func() {
			defer detach()
			for update := range facts {
				task.HandleSessionFact(ctx, update)
			}
		}()
		go task.Run(ctx, func(err error) {
			fmt.Fprintf(os.Stderr, "task reconciliation: %v\n", err)
		})
	}
	// A host becoming ready again is the only moment a lost outcome may be
	// settled: Core queries the original request ids of the runtimes that came
	// back and never re-issues a creation.
	runtimes.SetReadyHook(func(hostID string, runtimeIDs []string) {
		service.ReconcileRuntimes(context.Background(), runtimeIDs)
	})
	if err = loadConfig(ctx, *config, service, registry); err != nil {
		return err
	}
	server, err := api.New(
		service,
		registry,
		api.WithMode(deployMode),
		api.WithLoopback(isLoopbackAddr),
		api.WithHostDirectory(runtimes),
		api.WithAuthMode(authMode),
		api.WithStaticAuthToken(staticAuthToken),
	)
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	mux.Handle("/api/", server.Handler())
	mux.Handle("/auth/", server.Handler())
	mux.Handle("/webhook", server.Handler())
	mux.Handle("/health", server.Handler())
	mux.Handle("/mcp", server.Handler())
	mux.Handle("/", http.FileServer(http.Dir(*web)))
	httpServer := &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second, BaseContext: func(net.Listener) context.Context { return ctx }}
	errCh := make(chan error, 1)
	go func() { errCh <- httpServer.Serve(listener) }()
	fmt.Fprintf(os.Stderr, "AMG listening %s\n", advertisedURL)
	if wildcard {
		fmt.Fprintf(os.Stderr, "WARNING: AMG is bound to all interfaces; point clients at a concrete address of this host (AMG_URL or --url), never at 0.0.0.0.\n")
	}
	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return httpServer.Shutdown(shutdownCtx)
	case err = <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}
func isLoopback(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		host = addr
	}
	host = strings.TrimSpace(host)
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	if ip != nil {
		return ip.IsLoopback()
	}
	return false
}

// backgroundAppCatalog is the catalog slice of the registry the binding loop
// needs; the loop itself names no App.
type backgroundAppCatalog interface {
	BackgroundApps() []model.BackgroundApp
}

// bindBackgroundApps attaches every in-process App that owns durable scheduled
// work: the App binds its long-lived scope, the host binds the App's due handler
// for that scope, and only then does the App reconcile the records it stored
// before the restart.
func bindBackgroundApps(ctx context.Context, service *core.Service, catalog backgroundAppCatalog) error {
	for _, app := range catalog.BackgroundApps() {
		handler, err := app.Attach(ctx, service)
		if err != nil {
			return fmt.Errorf("app %s: %w", app.AppID(), err)
		}
		if handler != nil {
			bound := core.WithAppScope(ctx, app.AppID())
			if err := service.SetScheduleHandler(bound, core.ModelScheduleHandler(handler)); err != nil {
				return fmt.Errorf("app %s: %w", app.AppID(), err)
			}
		}
		if err := app.Recover(ctx); err != nil {
			return fmt.Errorf("app %s: %w", app.AppID(), err)
		}
	}
	return nil
}
