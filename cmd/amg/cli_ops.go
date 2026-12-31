package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

const (
	agentUsage = `amg agent ls [--json] [--url URL] [--token-file PATH]
amg agent create <id> [--title T] [--harness H] [--workspace W] [--runtime R] [--json [OBJECT]] [--file PATH]
amg agent set <id> [--title T] [--harness H] [--workspace W] [--runtime R] [--json [OBJECT]] [--file PATH]
amg agent claim <name> [--session ID] [--no-migrate] [--json]`
	sendUsage   = `amg send <target> <content> [--title T] [--data JSON] [--operation-id ID] [--mode send|reply|update] [--reply-to EVENT_ID] [--message-id ID] [--render-mode card|text] [--reply-in-thread] [--session ID] [--json]`
	taskUsage   = `amg task create --to RECEIVER --instruction TEXT [--id SLUG] [--key SLUG] [--title T] [--data JSON] [--deadline RFC3339] [--session ID] [--operation-id ID] [--json]
amg task update <task_id> --status STATUS [--note TEXT] [--summary TEXT] [--data JSON] [--error-code C] [--error-message M] [--session ID] [--operation-id ID] [--json]
amg task message <task_id> <content> [--data JSON] [--session ID] [--operation-id ID] [--json]`
	channelsUsage = `amg channels [--json] [--url URL] [--token-file PATH]`
	inboxUsage    = `amg inbox create <name> [--id SLUG] [--save-token PATH] [--session ID] [--operation-id ID] [--json]
amg inbox ls [--status active|all] [--session ID] [--json]
amg inbox close <id> [--url URL] [--json]`
)

type cliErrorDetail struct {
	Code       string   `json:"code"`
	Hint       string   `json:"hint,omitempty"`
	Candidates []string `json:"candidates,omitempty"`
}

type cliErrorEnvelope struct {
	Error       string          `json:"error"`
	ErrorDetail *cliErrorDetail `json:"error_detail,omitempty"`
}

// formatCLIHTTPError renders gateway error responses, surfacing structured
// error_detail (code, candidates, hint) when present and falling back cleanly
// to the plain error string or raw response body.
func formatCLIHTTPError(statusCode int, body []byte) error {
	trimmed := strings.TrimSpace(string(body))
	var env cliErrorEnvelope
	if len(trimmed) > 0 && json.Unmarshal([]byte(trimmed), &env) == nil {
		if env.ErrorDetail != nil && (env.ErrorDetail.Code != "" || env.ErrorDetail.Hint != "" || len(env.ErrorDetail.Candidates) > 0) {
			var b strings.Builder
			if env.ErrorDetail.Code != "" {
				fmt.Fprintf(&b, "HTTP %d (%s)", statusCode, env.ErrorDetail.Code)
			} else {
				fmt.Fprintf(&b, "HTTP %d", statusCode)
			}
			if env.Error != "" {
				fmt.Fprintf(&b, ": %s", env.Error)
			}
			if len(env.ErrorDetail.Candidates) > 0 {
				fmt.Fprintf(&b, "\nCandidates: %s", strings.Join(env.ErrorDetail.Candidates, ", "))
			}
			if env.ErrorDetail.Hint != "" {
				fmt.Fprintf(&b, "\nHint: %s", env.ErrorDetail.Hint)
			}
			return errors.New(b.String())
		}
		if env.Error != "" {
			return fmt.Errorf("HTTP %d: %s", statusCode, env.Error)
		}
	}
	if trimmed == "" {
		return fmt.Errorf("HTTP %d", statusCode)
	}
	return fmt.Errorf("HTTP %d: %s", statusCode, trimmed)
}

type cliClient struct {
	baseURL string
	token   string
	session string
	http    *http.Client
}

func newCLIClient(rawURL, tokenFile, session string) (*cliClient, error) {
	resolvedURL, resolvedToken, err := resolveGatewayCredential(rawURL, tokenFile)
	if err != nil {
		return nil, err
	}
	normalizedURL, err := normalizeGatewayURL(resolvedURL)
	if err != nil {
		return nil, err
	}
	var token string
	if strings.TrimSpace(resolvedToken) != "" {
		b, err := os.ReadFile(resolvedToken)
		if err != nil {
			return nil, fmt.Errorf("failed to read token file %s: %w", resolvedToken, err)
		}
		token = strings.TrimSpace(string(b))
	}
	return &cliClient{
		baseURL: strings.TrimRight(normalizedURL, "/"),
		token:   token,
		session: strings.TrimSpace(session),
		http:    &http.Client{Timeout: 6 * time.Minute},
	}, nil
}

func newManagementCLIClient(rawURL string) (*cliClient, error) {
	resolvedURL, _, err := resolveGatewayCredential(rawURL, "")
	if err != nil {
		return nil, err
	}
	normalizedURL, err := normalizeGatewayURL(resolvedURL)
	if err != nil {
		return nil, err
	}
	return &cliClient{
		baseURL: strings.TrimRight(normalizedURL, "/"),
		http:    &http.Client{Timeout: 30 * time.Second},
	}, nil
}

func (c *cliClient) do(method, path string, body []byte, extraHeaders map[string]string) ([]byte, error) {
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, c.baseURL+path, reader)
	if err != nil {
		return nil, err
	}
	if body != nil || method == http.MethodPost || method == http.MethodPut || method == http.MethodDelete {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.session != "" {
		req.Header.Set("X-AMG-Session-ID", c.session)
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	for k, v := range extraHeaders {
		if strings.TrimSpace(v) != "" {
			req.Header.Set(k, v)
		}
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	out, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 300 {
		return nil, formatCLIHTTPError(resp.StatusCode, out)
	}
	return out, nil
}

func (c *cliClient) callTool(name string, payload any, operationID string) ([]byte, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	var headers map[string]string
	if strings.TrimSpace(operationID) != "" {
		headers = map[string]string{"Idempotency-Key": strings.TrimSpace(operationID)}
	}
	return c.do(http.MethodPost, "/api/v1/tools/"+pathEscape(name), body, headers)
}

func parseInterleavedFlags(f *flag.FlagSet, args []string) ([]string, error) {
	var pos []string
	rest := args
	for len(rest) > 0 {
		if err := f.Parse(rest); err != nil {
			return nil, err
		}
		rem := f.Args()
		if len(rem) == 0 {
			break
		}
		pos = append(pos, rem[0])
		rest = rem[1:]
	}
	return pos, nil
}

func parseJSONObjectArg(flagName, raw string) (json.RawMessage, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return json.RawMessage("{}"), nil
	}
	if !strings.HasPrefix(trimmed, "{") || !strings.HasSuffix(trimmed, "}") {
		return nil, fmt.Errorf("--%s must be a JSON object", flagName)
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal([]byte(trimmed), &obj); err != nil || obj == nil {
		return nil, fmt.Errorf("--%s must be a valid JSON object", flagName)
	}
	return json.RawMessage(trimmed), nil
}

func printPrettyJSON(body []byte) {
	var buf bytes.Buffer
	if err := json.Indent(&buf, bytes.TrimSpace(body), "", "  "); err == nil {
		fmt.Println(buf.String())
		return
	}
	fmt.Println(strings.TrimSpace(string(body)))
}

// --- amg agent ---

func runAgent(args []string) error {
	if len(args) == 0 || args[0] == "help" || args[0] == "--help" || args[0] == "-h" {
		fmt.Println(agentUsage)
		return nil
	}
	switch args[0] {
	case "ls", "list":
		return runAgentList(args[1:])
	case "create", "set":
		return runAgentUpsert(args[0], args[1:])
	case "claim":
		return runAgentClaim(args[1:])
	default:
		return fmt.Errorf("unknown agent subcommand %q\n%s", args[0], agentUsage)
	}
}

func runAgentList(args []string) error {
	var rawURL, tokenFile, session string
	var jsonOut bool
	f := flag.NewFlagSet("agent ls", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	f.StringVar(&rawURL, "url", os.Getenv("AMG_URL"), "Gateway URL")
	f.StringVar(&tokenFile, "token-file", os.Getenv("AMG_TOKEN_FILE"), "Path to private bearer token file")
	f.StringVar(&session, "session", os.Getenv("AMG_SESSION_ID"), "Harness Session ID")
	f.BoolVar(&jsonOut, "json", false, "Print JSON output")
	pos, err := parseInterleavedFlags(f, args)
	if err != nil {
		return err
	}
	if len(pos) != 0 {
		return fmt.Errorf("agent ls takes no positional arguments\n%s", agentUsage)
	}
	client, err := newCLIClient(rawURL, tokenFile, session)
	if err != nil {
		return err
	}
	body, err := client.do(http.MethodGet, "/api/v1/subscribers", nil, nil)
	if err != nil {
		return err
	}
	var subs []model.Subscriber
	if err := json.Unmarshal(body, &subs); err != nil {
		return fmt.Errorf("invalid subscribers response: %w", err)
	}
	agents := make([]model.Subscriber, 0)
	for _, s := range subs {
		if s.Kind == "agent" {
			agents = append(agents, s)
		}
	}
	if jsonOut {
		out, err := json.MarshalIndent(agents, "", "  ")
		if err != nil {
			return err
		}
		fmt.Println(string(out))
		return nil
	}
	if len(agents) == 0 {
		fmt.Println("No agents registered.")
		return nil
	}
	tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tTITLE\tHARNESS\tWORKSPACE\tRUNTIME\tSTATUS")
	for _, a := range agents {
		runtimeName := ""
		harness := a.Harness
		workspace := a.Workspace
		if a.Settings != nil {
			runtimeName = a.Settings.Runtime
			if harness == "" {
				harness = a.Settings.Harness
			}
			if workspace == "" {
				workspace = a.Settings.Workspace
			}
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\n",
			a.ID,
			dashIfEmpty(a.Title),
			dashIfEmpty(harness),
			dashIfEmpty(workspace),
			dashIfEmpty(runtimeName),
			dashIfEmpty(a.Status),
		)
	}
	return tw.Flush()
}

// splitAgentJSONArg lets `amg agent set <id> --json '{"title":"..."}'` stay
// backward-compatible while also supporting bare `--json` / `--json=true` for
// JSON output mode on flag-driven `create` and `set` invocations.
func splitAgentJSONArg(args []string) (filtered []string, rawPayload string, hasPayload bool, jsonOut bool) {
	filtered = make([]string, 0, len(args))
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--json" || arg == "-json" {
			if i+1 < len(args) {
				next := strings.TrimSpace(args[i+1])
				if strings.HasPrefix(next, "{") || strings.HasPrefix(next, "[") {
					rawPayload = args[i+1]
					hasPayload = true
					i++
					continue
				}
				if next == "true" || next == "false" {
					jsonOut = next == "true"
					i++
					continue
				}
			}
			jsonOut = true
			continue
		}
		if strings.HasPrefix(arg, "--json=") || strings.HasPrefix(arg, "-json=") {
			val := arg[strings.IndexByte(arg, '=')+1:]
			trimmed := strings.TrimSpace(val)
			if trimmed == "true" || trimmed == "false" {
				jsonOut = trimmed == "true"
			} else {
				rawPayload = val
				hasPayload = true
			}
			continue
		}
		filtered = append(filtered, arg)
	}
	return filtered, rawPayload, hasPayload, jsonOut
}

func runAgentUpsert(subcmd string, args []string) error {
	filtered, rawPayload, hasPayload, jsonOut := splitAgentJSONArg(args)
	var rawURL, tokenFile, session, title, harness, workspace, runtimeName, filePath string
	f := flag.NewFlagSet("agent "+subcmd, flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	f.StringVar(&rawURL, "url", os.Getenv("AMG_URL"), "Gateway URL")
	f.StringVar(&tokenFile, "token-file", os.Getenv("AMG_TOKEN_FILE"), "Path to private bearer token file")
	f.StringVar(&session, "session", os.Getenv("AMG_SESSION_ID"), "Harness Session ID")
	f.StringVar(&title, "title", "", "Agent display title")
	f.StringVar(&harness, "harness", "", "Harness name (e.g. claude-code, codex, omp)")
	f.StringVar(&workspace, "workspace", "", "Workspace directory")
	f.StringVar(&runtimeName, "runtime", "", "Runtime ID")
	f.StringVar(&filePath, "file", "", "Read JSON request body from file")

	pos, err := parseInterleavedFlags(f, filtered)
	if err != nil {
		return err
	}
	if len(pos) != 1 || strings.TrimSpace(pos[0]) == "" {
		return fmt.Errorf("agent %s requires ID\n%s", subcmd, agentUsage)
	}
	agentID := strings.TrimSpace(pos[0])

	var payload []byte
	if filePath != "" {
		b, err := os.ReadFile(filePath)
		if err != nil {
			return err
		}
		if !json.Valid(b) {
			return errors.New("--file must contain valid JSON")
		}
		payload = b
		jsonOut = true
	} else if hasPayload {
		if !json.Valid([]byte(rawPayload)) {
			return errors.New("--json must contain valid JSON")
		}
		payload = []byte(rawPayload)
		jsonOut = true
	} else {
		settings := map[string]any{}
		if strings.TrimSpace(harness) != "" {
			settings["harness"] = strings.TrimSpace(harness)
		}
		if strings.TrimSpace(workspace) != "" {
			settings["workspace"] = strings.TrimSpace(workspace)
		}
		if strings.TrimSpace(runtimeName) != "" {
			settings["runtime"] = strings.TrimSpace(runtimeName)
		}
		reqBody := map[string]any{
			"settings": settings,
		}
		if strings.TrimSpace(title) != "" {
			reqBody["title"] = strings.TrimSpace(title)
		}
		payload, err = json.Marshal(reqBody)
		if err != nil {
			return err
		}
	}

	client, err := newCLIClient(rawURL, tokenFile, session)
	if err != nil {
		return err
	}
	resp, err := client.do(http.MethodPut, "/api/v1/agents/"+pathEscape(agentID), payload, nil)
	if err != nil {
		return err
	}
	if jsonOut {
		printPrettyJSON(resp)
		return nil
	}
	var saved model.Subscriber
	if err := json.Unmarshal(resp, &saved); err == nil && saved.ID != "" {
		h := saved.Harness
		ws := saved.Workspace
		rt := ""
		if saved.Settings != nil {
			if h == "" {
				h = saved.Settings.Harness
			}
			if ws == "" {
				ws = saved.Settings.Workspace
			}
			rt = saved.Settings.Runtime
		}
		fmt.Printf("Agent %s saved (harness: %s, workspace: %s, runtime: %s).\n",
			saved.ID, dashIfEmpty(h), dashIfEmpty(ws), dashIfEmpty(rt))
		return nil
	}
	fmt.Printf("Agent %s saved.\n", agentID)
	return nil
}

func runAgentClaim(args []string) error {
	var rawURL, tokenFile, session string
	var noMigrate, jsonOut bool
	f := flag.NewFlagSet("agent claim", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	f.StringVar(&rawURL, "url", os.Getenv("AMG_URL"), "Gateway URL")
	f.StringVar(&tokenFile, "token-file", os.Getenv("AMG_TOKEN_FILE"), "Path to private bearer token file")
	f.StringVar(&session, "session", os.Getenv("AMG_SESSION_ID"), "Harness Session ID")
	f.BoolVar(&noMigrate, "no-migrate", false, "Do not migrate existing session subscriptions to the claimed agent")
	f.BoolVar(&jsonOut, "json", false, "Print JSON output")

	pos, err := parseInterleavedFlags(f, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 || strings.TrimSpace(pos[0]) == "" {
		return fmt.Errorf("agent claim requires NAME\n%s", agentUsage)
	}
	name := strings.TrimSpace(pos[0])
	session = strings.TrimSpace(session)
	if session == "" {
		return errors.New("agent claim requires --session or AMG_SESSION_ID")
	}

	reqBody := map[string]any{"name": name}
	if noMigrate {
		reqBody["migrate_subscriptions"] = false
	}
	payload, err := json.Marshal(reqBody)
	if err != nil {
		return err
	}
	client, err := newCLIClient(rawURL, tokenFile, session)
	if err != nil {
		return err
	}
	resp, err := client.do(http.MethodPut, "/api/v1/sessions/"+pathEscape(session)+"/agent", payload, nil)
	if err != nil {
		return err
	}
	if jsonOut {
		printPrettyJSON(resp)
		return nil
	}
	fmt.Printf("Session %s claimed agent %s.\n", session, name)
	return nil
}

// --- amg send ---

func runSend(args []string) error {
	if len(args) > 0 && (args[0] == "help" || args[0] == "--help" || args[0] == "-h") {
		fmt.Println(sendUsage)
		return nil
	}
	var rawURL, tokenFile, session, title, dataRaw, operationID, mode, replyTo, messageID, renderMode string
	var replyInThread, jsonOut bool
	f := flag.NewFlagSet("send", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	f.StringVar(&rawURL, "url", os.Getenv("AMG_URL"), "Gateway URL")
	f.StringVar(&tokenFile, "token-file", os.Getenv("AMG_TOKEN_FILE"), "Path to private bearer token file")
	f.StringVar(&session, "session", os.Getenv("AMG_SESSION_ID"), "Harness Session ID")
	f.StringVar(&title, "title", "", "Optional message title")
	f.StringVar(&dataRaw, "data", "{}", "Optional structured JSON object payload")
	f.StringVar(&operationID, "operation-id", os.Getenv("AMG_OPERATION_ID"), "Idempotency key for retry deduplication")
	f.StringVar(&mode, "mode", "", "Channel send mode: send, reply, or update")
	f.StringVar(&replyTo, "reply-to", "", "Inbound event ID to reply to (maps to reply_to_event_id)")
	f.StringVar(&messageID, "message-id", "", "Existing message ID for mode=update")
	f.StringVar(&renderMode, "render-mode", "", "Channel render mode: card or text")
	f.BoolVar(&replyInThread, "reply-in-thread", false, "Reply inside the source thread when supported")
	f.BoolVar(&jsonOut, "json", false, "Print raw JSON response")

	pos, err := parseInterleavedFlags(f, args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Println(sendUsage)
			return nil
		}
		return err
	}
	if len(pos) != 2 || strings.TrimSpace(pos[0]) == "" {
		return fmt.Errorf("send requires <target> <content>\n%s", sendUsage)
	}
	target := strings.TrimSpace(pos[0])
	content := pos[1]
	dataObj, err := parseJSONObjectArg("data", dataRaw)
	if err != nil {
		return err
	}
	if strings.TrimSpace(session) == "" {
		return errors.New("send requires --session or AMG_SESSION_ID")
	}

	reqBody := map[string]any{
		"format":  "amg.message.v1",
		"target":  target,
		"content": content,
		"data":    dataObj,
	}
	if title != "" {
		reqBody["title"] = title
	}
	if strings.TrimSpace(mode) != "" {
		reqBody["mode"] = strings.TrimSpace(mode)
	}
	if strings.TrimSpace(replyTo) != "" {
		reqBody["reply_to_event_id"] = strings.TrimSpace(replyTo)
	}
	if strings.TrimSpace(messageID) != "" {
		reqBody["message_id"] = strings.TrimSpace(messageID)
	}
	if strings.TrimSpace(renderMode) != "" {
		reqBody["render_mode"] = strings.TrimSpace(renderMode)
	}
	if replyInThread {
		reqBody["reply_in_thread"] = true
	}

	client, err := newCLIClient(rawURL, tokenFile, session)
	if err != nil {
		return err
	}
	resp, err := client.callTool("amg_send", reqBody, operationID)
	if err != nil {
		return err
	}
	if jsonOut {
		printPrettyJSON(resp)
		return nil
	}
	var result map[string]any
	if err := json.Unmarshal(resp, &result); err == nil {
		if id, ok := result["event_id"].(string); ok && id != "" {
			fmt.Printf("Sent to %s (event: %s).\n", target, id)
			return nil
		}
		if id, ok := result["id"].(string); ok && id != "" {
			fmt.Printf("Sent to %s (id: %s).\n", target, id)
			return nil
		}
		if id, ok := result["message_id"].(string); ok && id != "" {
			fmt.Printf("Sent to %s (message: %s).\n", target, id)
			return nil
		}
	}
	fmt.Printf("Sent to %s.\n", target)
	return nil
}

// --- amg task ---

func runTask(args []string) error {
	if len(args) == 0 || args[0] == "help" || args[0] == "--help" || args[0] == "-h" {
		fmt.Println(taskUsage)
		return nil
	}
	switch args[0] {
	case "create":
		return runTaskCreate(args[1:])
	case "update":
		return runTaskUpdate(args[1:])
	case "message":
		return runTaskMessage(args[1:])
	default:
		return fmt.Errorf("unknown task subcommand %q\n%s", args[0], taskUsage)
	}
}

func runTaskCreate(args []string) error {
	var rawURL, tokenFile, session, operationID, idSlug, keySlug, to, instruction, title, dataRaw, deadline string
	var jsonOut bool
	f := flag.NewFlagSet("task create", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	f.StringVar(&rawURL, "url", os.Getenv("AMG_URL"), "Gateway URL")
	f.StringVar(&tokenFile, "token-file", os.Getenv("AMG_TOKEN_FILE"), "Path to private bearer token file")
	f.StringVar(&session, "session", os.Getenv("AMG_SESSION_ID"), "Harness Session ID")
	f.StringVar(&operationID, "operation-id", os.Getenv("AMG_OPERATION_ID"), "Idempotency key for retry deduplication")
	f.StringVar(&idSlug, "id", "", "Optional readable task slug ID")
	f.StringVar(&keySlug, "key", "", "Optional readable task key slug")
	f.StringVar(&to, "to", "", "Receiver target (session:<id> or agent:<id>)")
	f.StringVar(&instruction, "instruction", "", "Task instruction")
	f.StringVar(&title, "title", "", "Optional short task title")
	f.StringVar(&dataRaw, "data", "", "Optional structured JSON object payload")
	f.StringVar(&deadline, "deadline", "", "Optional RFC3339 deadline")
	f.BoolVar(&jsonOut, "json", false, "Print raw JSON response")

	pos, err := parseInterleavedFlags(f, args)
	if err != nil {
		return err
	}
	if len(pos) > 0 {
		return fmt.Errorf("unexpected positional arguments: %s\n%s", strings.Join(pos, " "), taskUsage)
	}
	if strings.TrimSpace(to) == "" || strings.TrimSpace(instruction) == "" {
		return fmt.Errorf("task create requires --to and --instruction\n%s", taskUsage)
	}
	if strings.TrimSpace(session) == "" {
		return errors.New("task create requires --session or AMG_SESSION_ID")
	}

	reqBody := map[string]any{
		"receiver":    strings.TrimSpace(to),
		"instruction": strings.TrimSpace(instruction),
	}
	if strings.TrimSpace(idSlug) != "" {
		reqBody["id"] = strings.TrimSpace(idSlug)
	}
	if strings.TrimSpace(keySlug) != "" {
		reqBody["key"] = strings.TrimSpace(keySlug)
	}
	if strings.TrimSpace(title) != "" {
		reqBody["title"] = strings.TrimSpace(title)
	}
	if strings.TrimSpace(deadline) != "" {
		reqBody["deadline"] = strings.TrimSpace(deadline)
	}
	if strings.TrimSpace(dataRaw) != "" {
		dataObj, err := parseJSONObjectArg("data", dataRaw)
		if err != nil {
			return err
		}
		reqBody["data"] = dataObj
	}

	client, err := newCLIClient(rawURL, tokenFile, session)
	if err != nil {
		return err
	}
	resp, err := client.callTool("amg_task_create", reqBody, operationID)
	if err != nil {
		return err
	}
	if jsonOut {
		printPrettyJSON(resp)
		return nil
	}
	var out struct {
		TaskID string `json:"task_id"`
		Status string `json:"status"`
	}
	if err := json.Unmarshal(resp, &out); err == nil && out.TaskID != "" {
		fmt.Printf("Task %s created (status: %s).\n", out.TaskID, dashIfEmpty(out.Status))
		return nil
	}
	printPrettyJSON(resp)
	return nil
}

func runTaskUpdate(args []string) error {
	var rawURL, tokenFile, session, operationID, taskID, status, note, summary, dataRaw, errCode, errMsg string
	var jsonOut bool
	f := flag.NewFlagSet("task update", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	f.StringVar(&rawURL, "url", os.Getenv("AMG_URL"), "Gateway URL")
	f.StringVar(&tokenFile, "token-file", os.Getenv("AMG_TOKEN_FILE"), "Path to private bearer token file")
	f.StringVar(&session, "session", os.Getenv("AMG_SESSION_ID"), "Harness Session ID")
	f.StringVar(&operationID, "operation-id", os.Getenv("AMG_OPERATION_ID"), "Idempotency key for retry deduplication")
	f.StringVar(&taskID, "id", "", "Task ID")
	f.StringVar(&status, "status", "", "Task status: accepted, progress, completed, failed, cancelled")
	f.StringVar(&note, "note", "", "Optional progress note")
	f.StringVar(&summary, "summary", "", "Optional inline result summary")
	f.StringVar(&dataRaw, "data", "", "Optional structured JSON object payload")
	f.StringVar(&errCode, "error-code", "", "Optional failure error code")
	f.StringVar(&errMsg, "error-message", "", "Optional failure error message")
	f.BoolVar(&jsonOut, "json", false, "Print raw JSON response")

	pos, err := parseInterleavedFlags(f, args)
	if err != nil {
		return err
	}
	if taskID == "" && len(pos) == 1 {
		taskID = pos[0]
	} else if len(pos) > 0 {
		return fmt.Errorf("unexpected positional arguments: %s\n%s", strings.Join(pos, " "), taskUsage)
	}
	taskID = strings.TrimSpace(taskID)
	status = strings.TrimSpace(status)
	if taskID == "" || status == "" {
		return fmt.Errorf("task update requires <task_id> and --status\n%s", taskUsage)
	}
	if strings.TrimSpace(session) == "" {
		return errors.New("task update requires --session or AMG_SESSION_ID")
	}

	reqBody := map[string]any{
		"task_id": taskID,
		"status":  status,
	}
	if note != "" {
		reqBody["note"] = note
	}
	if summary != "" {
		reqBody["result"] = map[string]any{"summary": summary}
	}
	if strings.TrimSpace(errCode) != "" || strings.TrimSpace(errMsg) != "" {
		reqBody["error"] = map[string]any{
			"code":    strings.TrimSpace(errCode),
			"message": strings.TrimSpace(errMsg),
		}
	}
	if strings.TrimSpace(dataRaw) != "" {
		dataObj, err := parseJSONObjectArg("data", dataRaw)
		if err != nil {
			return err
		}
		reqBody["data"] = dataObj
	}

	client, err := newCLIClient(rawURL, tokenFile, session)
	if err != nil {
		return err
	}
	resp, err := client.callTool("amg_task_update", reqBody, operationID)
	if err != nil {
		return err
	}
	if jsonOut {
		printPrettyJSON(resp)
		return nil
	}
	fmt.Printf("Task %s updated to %s.\n", taskID, status)
	return nil
}

func runTaskMessage(args []string) error {
	var rawURL, tokenFile, session, operationID, taskID, content, dataRaw string
	var jsonOut bool
	f := flag.NewFlagSet("task message", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	f.StringVar(&rawURL, "url", os.Getenv("AMG_URL"), "Gateway URL")
	f.StringVar(&tokenFile, "token-file", os.Getenv("AMG_TOKEN_FILE"), "Path to private bearer token file")
	f.StringVar(&session, "session", os.Getenv("AMG_SESSION_ID"), "Harness Session ID")
	f.StringVar(&operationID, "operation-id", os.Getenv("AMG_OPERATION_ID"), "Idempotency key for retry deduplication")
	f.StringVar(&taskID, "id", "", "Task ID")
	f.StringVar(&content, "content", "", "Message content")
	f.StringVar(&dataRaw, "data", "", "Optional structured JSON object payload")
	f.BoolVar(&jsonOut, "json", false, "Print raw JSON response")

	pos, err := parseInterleavedFlags(f, args)
	if err != nil {
		return err
	}
	switch len(pos) {
	case 0:
	case 1:
		if taskID == "" {
			taskID = pos[0]
		} else if content == "" {
			content = pos[0]
		} else {
			return fmt.Errorf("unexpected positional argument %q\n%s", pos[0], taskUsage)
		}
	case 2:
		if taskID == "" && content == "" {
			taskID, content = pos[0], pos[1]
		} else {
			return fmt.Errorf("unexpected positional arguments: %s\n%s", strings.Join(pos, " "), taskUsage)
		}
	default:
		return fmt.Errorf("unexpected positional arguments: %s\n%s", strings.Join(pos, " "), taskUsage)
	}
	taskID = strings.TrimSpace(taskID)
	if taskID == "" || strings.TrimSpace(content) == "" {
		return fmt.Errorf("task message requires <task_id> <content>\n%s", taskUsage)
	}
	if strings.TrimSpace(session) == "" {
		return errors.New("task message requires --session or AMG_SESSION_ID")
	}

	reqBody := map[string]any{
		"task_id": taskID,
		"content": content,
	}
	if strings.TrimSpace(dataRaw) != "" {
		dataObj, err := parseJSONObjectArg("data", dataRaw)
		if err != nil {
			return err
		}
		reqBody["data"] = dataObj
	}

	client, err := newCLIClient(rawURL, tokenFile, session)
	if err != nil {
		return err
	}
	resp, err := client.callTool("amg_task_message", reqBody, operationID)
	if err != nil {
		return err
	}
	if jsonOut {
		printPrettyJSON(resp)
		return nil
	}
	fmt.Printf("Message sent on task %s.\n", taskID)
	return nil
}

// --- amg channels ---

func runChannels(args []string) error {
	if len(args) > 0 && (args[0] == "help" || args[0] == "--help" || args[0] == "-h") {
		fmt.Println(channelsUsage)
		return nil
	}
	var rawURL, tokenFile string
	var jsonOut bool
	f := flag.NewFlagSet("channels", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	f.StringVar(&rawURL, "url", os.Getenv("AMG_URL"), "Gateway URL")
	f.StringVar(&tokenFile, "token-file", os.Getenv("AMG_TOKEN_FILE"), "Path to private bearer token file")
	f.BoolVar(&jsonOut, "json", false, "Print raw JSON response")

	pos, err := parseInterleavedFlags(f, args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Println(channelsUsage)
			return nil
		}
		return err
	}
	if len(pos) != 0 {
		return fmt.Errorf("channels takes no positional arguments\n%s", channelsUsage)
	}
	client, err := newCLIClient(rawURL, tokenFile, "")
	if err != nil {
		return err
	}
	resp, err := client.do(http.MethodGet, "/api/v1/channels", nil, nil)
	if err != nil {
		return err
	}
	if jsonOut {
		printPrettyJSON(resp)
		return nil
	}
	var channels []model.BotChannel
	if err := json.Unmarshal(resp, &channels); err != nil {
		return fmt.Errorf("invalid channels response: %w", err)
	}
	if len(channels) == 0 {
		fmt.Println("No channels registered.")
		return nil
	}
	tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "APP\tRESOURCE_ID\tSUPPORTED\tBOUND\tVERIFIED\tOWNER")
	for _, ch := range channels {
		if len(ch.Resources) == 0 {
			fmt.Fprintf(tw, "%s\t-\t%s\t-\t-\t-\n", ch.AppID, yesNo(ch.Supported))
			continue
		}
		for _, res := range ch.Resources {
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\n",
				ch.AppID,
				res.ResourceID,
				yesNo(ch.Supported),
				yesNo(res.Bound),
				yesNo(res.Verified),
				dashIfEmpty(res.OwnerID),
			)
		}
	}
	return tw.Flush()
}

// --- amg inbox ---

func runInbox(args []string) error {
	if len(args) == 0 || args[0] == "help" || args[0] == "--help" || args[0] == "-h" {
		fmt.Println(inboxUsage)
		return nil
	}
	switch args[0] {
	case "create":
		return runInboxCreate(args[1:])
	case "ls", "list":
		return runInboxList(args[1:])
	case "close":
		return runInboxClose(args[1:])
	default:
		return fmt.Errorf("unknown inbox subcommand %q\n%s", args[0], inboxUsage)
	}
}

func runInboxCreate(args []string) error {
	var rawURL, tokenFile, session, operationID, idSlug, saveToken string
	var jsonOut bool
	f := flag.NewFlagSet("inbox create", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	f.StringVar(&rawURL, "url", os.Getenv("AMG_URL"), "Gateway URL")
	f.StringVar(&tokenFile, "token-file", os.Getenv("AMG_TOKEN_FILE"), "Path to private bearer token file")
	f.StringVar(&session, "session", os.Getenv("AMG_SESSION_ID"), "Harness Session ID")
	f.StringVar(&operationID, "operation-id", os.Getenv("AMG_OPERATION_ID"), "Idempotency key for retry deduplication")
	f.StringVar(&idSlug, "id", "", "Optional readable inbox ID slug")
	f.StringVar(&saveToken, "save-token", "", "Write the inbox token to PATH (mode 0600) instead of printing it")
	f.BoolVar(&jsonOut, "json", false, "Print JSON response")

	pos, err := parseInterleavedFlags(f, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 || strings.TrimSpace(pos[0]) == "" {
		return fmt.Errorf("inbox create requires <name>\n%s", inboxUsage)
	}
	name := strings.TrimSpace(pos[0])
	if strings.TrimSpace(session) == "" {
		return errors.New("inbox create requires --session or AMG_SESSION_ID")
	}

	reqBody := map[string]any{"name": name}
	if strings.TrimSpace(idSlug) != "" {
		reqBody["id"] = strings.TrimSpace(idSlug)
	}

	client, err := newCLIClient(rawURL, tokenFile, session)
	if err != nil {
		return err
	}
	resp, err := client.callTool("amg_inbox_create", reqBody, operationID)
	if err != nil {
		return err
	}

	var parsed map[string]any
	if err := json.Unmarshal(resp, &parsed); err != nil {
		return fmt.Errorf("invalid inbox create response: %w", err)
	}

	if strings.TrimSpace(saveToken) != "" {
		token, _ := parsed["token"].(string)
		if strings.TrimSpace(token) == "" {
			return errors.New("gateway response did not include an inbox token to save")
		}
		if err := writePrivateFile(saveToken, []byte(strings.TrimSpace(token)+"\n")); err != nil {
			return fmt.Errorf("failed to write inbox token to %s: %w", saveToken, err)
		}
		// Never dump the raw secret to stdout when --save-token was requested.
		delete(parsed, "token")
		parsed["credential_saved"] = true
		parsed["token_saved_to"] = saveToken
		if saveMeta, ok := parsed["save"].(map[string]any); ok {
			delete(saveMeta, "token")
			saveMeta["token_file"] = saveToken
		}
	}

	if jsonOut {
		out, err := json.MarshalIndent(parsed, "", "  ")
		if err != nil {
			return err
		}
		fmt.Println(string(out))
		return nil
	}

	inst, _ := parsed["inbox"].(map[string]any)
	instID, _ := inst["id"].(string)
	instName, _ := inst["name"].(string)
	instChannel, _ := inst["channel"].(string)
	if instChannel == "" && instID != "" {
		instChannel = "inbox." + instID
	}
	fmt.Printf("Inbox created: %s (%s)\n", dashIfEmpty(instID), dashIfEmpty(instName))
	fmt.Printf("  Channel: %s\n", dashIfEmpty(instChannel))
	if strings.TrimSpace(saveToken) != "" {
		fmt.Printf("  Token:   saved to %s (mode 0600)\n", saveToken)
	} else if token, ok := parsed["token"].(string); ok && token != "" {
		fmt.Printf("  Token:   %s\n", token)
	}
	return nil
}

func runInboxList(args []string) error {
	var rawURL, tokenFile, session, status string
	var jsonOut bool
	f := flag.NewFlagSet("inbox ls", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	f.StringVar(&rawURL, "url", os.Getenv("AMG_URL"), "Gateway URL")
	f.StringVar(&tokenFile, "token-file", os.Getenv("AMG_TOKEN_FILE"), "Path to private bearer token file")
	f.StringVar(&session, "session", os.Getenv("AMG_SESSION_ID"), "Harness Session ID")
	f.StringVar(&status, "status", "active", "Filter: active or all")
	f.BoolVar(&jsonOut, "json", false, "Print raw JSON response")

	pos, err := parseInterleavedFlags(f, args)
	if err != nil {
		return err
	}
	if len(pos) != 0 {
		return fmt.Errorf("inbox ls takes no positional arguments\n%s", inboxUsage)
	}
	if strings.TrimSpace(session) == "" {
		return errors.New("inbox ls requires --session or AMG_SESSION_ID")
	}

	reqBody := map[string]any{}
	if strings.TrimSpace(status) != "" {
		reqBody["status"] = strings.TrimSpace(status)
	}
	client, err := newCLIClient(rawURL, tokenFile, session)
	if err != nil {
		return err
	}
	resp, err := client.callTool("amg_inbox_list", reqBody, "")
	if err != nil {
		return err
	}
	if jsonOut {
		printPrettyJSON(resp)
		return nil
	}
	var out struct {
		Inboxes []model.AppResource `json:"inboxes"`
	}
	if err := json.Unmarshal(resp, &out); err != nil {
		return fmt.Errorf("invalid inbox list response: %w", err)
	}
	if len(out.Inboxes) == 0 {
		fmt.Println("No inboxes found.")
		return nil
	}
	tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tNAME\tCHANNEL\tOWNER\tSTATUS")
	for _, inb := range out.Inboxes {
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\n",
			inb.ID,
			dashIfEmpty(inb.Name),
			dashIfEmpty(inb.Channel),
			dashIfEmpty(inb.OwnerID),
			dashIfEmpty(inb.Status),
		)
	}
	return tw.Flush()
}

func runInboxClose(args []string) error {
	var rawURL string
	var jsonOut bool
	f := flag.NewFlagSet("inbox close", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	f.StringVar(&rawURL, "url", os.Getenv("AMG_URL"), "Gateway URL")
	f.BoolVar(&jsonOut, "json", false, "Print raw JSON response")

	pos, err := parseInterleavedFlags(f, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 || strings.TrimSpace(pos[0]) == "" {
		return fmt.Errorf("inbox close requires <id>\n%s", inboxUsage)
	}
	id := strings.TrimSpace(pos[0])

	// Trusted-network management endpoint: omit session and bearer headers so
	// ambient AMG_SESSION_ID / AMG_TOKEN_FILE never turn a management close into
	// a rejected session-bearing call.
	client, err := newManagementCLIClient(rawURL)
	if err != nil {
		return err
	}
	resp, err := client.do(http.MethodPost, "/api/v1/apps/inbox/resources/"+pathEscape(id)+"/close", []byte(`{}`), nil)
	if err != nil {
		return err
	}
	if jsonOut {
		printPrettyJSON(resp)
		return nil
	}
	fmt.Printf("Inbox %s closed.\n", id)
	return nil
}

func dashIfEmpty(s string) string {
	if strings.TrimSpace(s) == "" {
		return "-"
	}
	return s
}

func yesNo(b bool) string {
	if b {
		return "yes"
	}
	return "no"
}
