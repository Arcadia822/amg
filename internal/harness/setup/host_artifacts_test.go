package setup

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	extensionassets "github.com/arcadia/amg/extensions"
)

// gatewayCall is one request the installed host artifact actually made.
type gatewayCall struct {
	Method  string
	Path    string
	Session string
	Auth    string
	Body    string
}

// fakeGateway is the smallest gateway the installed hook and bridge talk to. It
// records what reached it, so a test can prove which session a real process
// identified itself as -- not what the source code appears to say.
type fakeGateway struct {
	mu     sync.Mutex
	calls  []gatewayCall
	server *httptest.Server
}

func newFakeGateway(t *testing.T) *fakeGateway {
	t.Helper()
	g := &fakeGateway{}
	g.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		g.mu.Lock()
		g.calls = append(g.calls, gatewayCall{
			Method:  r.Method,
			Path:    r.URL.Path,
			Session: r.Header.Get("X-AMG-Session-ID"),
			Auth:    r.Header.Get("Authorization"),
			Body:    string(body),
		})
		g.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodGet && r.URL.Path == "/api/v1/tool-schemas" {
			io.WriteString(w, `[{"name":"amg_apps","description":"apps","inputSchema":{"type":"object"}}]`)
			return
		}
		io.WriteString(w, `{"ok":true}`)
	}))
	t.Cleanup(g.server.Close)
	return g
}

func (g *fakeGateway) callsFor(method, path string) []gatewayCall {
	g.mu.Lock()
	defer g.mu.Unlock()
	matched := make([]gatewayCall, 0, len(g.calls))
	for _, call := range g.calls {
		if method != "" && call.Method != method {
			continue
		}
		if path != "" && call.Path != path {
			continue
		}
		matched = append(matched, call)
	}
	return matched
}

func python3OrSkip(t *testing.T) string {
	t.Helper()
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 is required to exercise the installed Codex artifacts")
	}
	return python
}

// runCodexBridge feeds JSON-RPC frames to a real bridge process and returns its
// responses in order.
func runCodexBridge(t *testing.T, python, bridgePath string, frames ...string) []map[string]any {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, python, bridgePath)
	cmd.Stdin = strings.NewReader(strings.Join(frames, "\n") + "\n")
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("bridge process failed: %v\nstderr:\n%s", err, stderr.String())
	}
	responses := []map[string]any{}
	for _, line := range strings.Split(strings.TrimSpace(stdout.String()), "\n") {
		if line == "" {
			continue
		}
		var frame map[string]any
		if err := json.Unmarshal([]byte(line), &frame); err != nil {
			t.Fatalf("bridge wrote a non-JSON frame %q: %v", line, err)
		}
		responses = append(responses, frame)
	}
	if len(responses) != len(frames) {
		t.Fatalf("bridge answered %d of %d frames: %v", len(responses), len(frames), responses)
	}
	return responses
}

func resultObject(t *testing.T, response map[string]any) map[string]any {
	t.Helper()
	result, ok := response["result"].(map[string]any)
	if !ok {
		t.Fatalf("response carries no result object: %v", response)
	}
	return result
}

func resultText(t *testing.T, response map[string]any) (string, bool) {
	t.Helper()
	result := resultObject(t, response)
	content, ok := result["content"].([]any)
	if !ok || len(content) == 0 {
		t.Fatalf("result carries no content: %v", result)
	}
	first, ok := content[0].(map[string]any)
	if !ok {
		t.Fatalf("content entry is not an object: %v", content[0])
	}
	text, _ := first["text"].(string)
	isError, _ := result["isError"].(bool)
	return text, isError
}

// TestCodexSessionHookRegistersOnlyThePayloadSession runs the installed hook and
// proves the gateway learns exactly the id Codex supplied -- and that the hook
// leaves no shared session id behind for another session to inherit.
func TestCodexSessionHookRegistersOnlyThePayloadSession(t *testing.T) {
	python3OrSkip(t) // the hook itself shells out to python3
	gateway := newFakeGateway(t)
	opts, root, _ := newOptions(t, "codex")
	opts.GatewayURL = gateway.server.URL
	if _, err := Setup(mustIntegration(t, "codex"), opts); err != nil {
		t.Fatalf("setup failed: %v", err)
	}
	hook := filepath.Join(root, "amg", "session_start.sh")
	if _, err := os.Stat(hook); err != nil {
		t.Fatalf("setup did not install the hook: %v", err)
	}

	run := func(payload string) error {
		cmd := exec.CommandContext(t.Context(), "/bin/bash", hook)
		cmd.Stdin = strings.NewReader(payload)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		return cmd.Run()
	}

	if err := run(`{"session_id":"sess-hook-1","cwd":"/tmp/amg-workspace"}`); err != nil {
		t.Fatalf("hook rejected a valid payload: %v", err)
	}
	registrations := gateway.callsFor(http.MethodPost, "/api/v1/sessions")
	if len(registrations) != 1 {
		t.Fatalf("gateway saw %d registrations, want 1: %+v", len(registrations), registrations)
	}
	var body struct {
		ID             string         `json:"id"`
		Harness        string         `json:"harness"`
		Workspace      string         `json:"workspace"`
		LaunchSettings map[string]any `json:"launch_settings"`
	}
	if err := json.Unmarshal([]byte(registrations[0].Body), &body); err != nil {
		t.Fatalf("registration body is not JSON: %v\n%s", err, registrations[0].Body)
	}
	if body.ID != "sess-hook-1" || body.Harness != "codex" || body.Workspace != "/tmp/amg-workspace" {
		t.Errorf("registration = %+v, want the payload's session, cwd and harness", body)
	}
	if body.LaunchSettings["harness"] != "codex" || body.LaunchSettings["workspace"] != "/tmp/amg-workspace" {
		t.Errorf("launch_settings = %+v, want the payload's facts only", body.LaunchSettings)
	}
	if _, invented := body.LaunchSettings["runtime"]; invented {
		t.Errorf("launch_settings invented a runtime binding: %+v", body.LaunchSettings)
	}
	if registrations[0].Auth != "" {
		t.Errorf("hook sent Authorization without a configured token file: %q", registrations[0].Auth)
	}
	if _, err := os.Stat(filepath.Join(root, "amg", "codex-session.id")); !os.IsNotExist(err) {
		t.Errorf("hook wrote a shared session id file (stat err=%v); another session could inherit it", err)
	}

	// A payload without an authoritative id must not register anything.
	if err := run(`{"cwd":"/tmp/amg-workspace"}`); err == nil {
		t.Fatal("hook accepted a payload that carries no session_id")
	}
	if got := len(gateway.callsFor(http.MethodPost, "/api/v1/sessions")); got != 1 {
		t.Errorf("gateway saw %d registrations after an id-less payload, want 1", got)
	}
}

// TestInstalledCodexBridgeRefusesCallWithoutTurnMetadata proves a user-level
// bridge cannot attribute a call to another session, even when a shared id file
// from an older install or another session is present.
func TestInstalledCodexBridgeRefusesCallWithoutTurnMetadata(t *testing.T) {
	python := python3OrSkip(t)
	gateway := newFakeGateway(t)
	opts, root, _ := newOptions(t, "codex")
	opts.GatewayURL = gateway.server.URL
	if _, err := Setup(mustIntegration(t, "codex"), opts); err != nil {
		t.Fatalf("setup failed: %v", err)
	}
	sharedID := filepath.Join(root, "amg", "codex-session.id")
	if err := os.WriteFile(sharedID, []byte("stale-shared\n"), 0o600); err != nil {
		t.Fatalf("failed to seed the stale shared id file: %v", err)
	}

	responses := runCodexBridge(t, python, filepath.Join(root, "amg", "amg_mcp_bridge.py"),
		`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"amg_open","arguments":{"event_id":"evt-no-meta"}}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"amg_open","arguments":{"event_id":"evt-meta"},"_meta":{"x-codex-turn-metadata":{"session_id":"sess-meta"}}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"amg_open","arguments":{"event_id":"evt-string-meta"},"_meta":{"x-codex-turn-metadata":"{\"session_id\":\"sess-string\"}"}}}`,
	)

	list := responses[0]
	if list["error"] != nil {
		t.Fatalf("tools/list needs no session but failed: %v", list["error"])
	}
	if result, ok := list["result"].(map[string]any); !ok || result["tools"] == nil {
		t.Fatalf("tools/list returned no catalog: %v", list)
	}
	catalogs := gateway.callsFor(http.MethodGet, "/api/v1/tool-schemas")
	if len(catalogs) != 1 {
		t.Fatalf("gateway saw %d catalog requests, want 1", len(catalogs))
	}
	if catalogs[0].Session != "" {
		t.Errorf("tools/list identified a session (%q); the catalog is session-independent", catalogs[0].Session)
	}

	refusedText, refused := resultText(t, responses[1])
	if !refused {
		t.Fatalf("a call without turn metadata reached the gateway: %v", responses[1])
	}
	if !strings.Contains(refusedText, "turn metadata") {
		t.Errorf("refusal does not name the missing turn metadata: %q", refusedText)
	}

	// Both metadata shapes (object and serialized string) must identify the call.
	sent := []string{}
	for _, call := range gateway.callsFor(http.MethodPost, "") {
		if strings.HasPrefix(call.Path, "/api/v1/tools/") {
			sent = append(sent, call.Session)
		}
	}
	want := []string{"sess-meta", "sess-string"}
	if len(sent) != len(want) {
		t.Fatalf("gateway received tool calls with sessions %v, want %v", sent, want)
	}
	for i := range want {
		if sent[i] != want[i] {
			t.Errorf("tool call %d identified %q, want %q", i, sent[i], want[i])
		}
	}
	for _, session := range sent {
		if session == "stale-shared" {
			t.Fatalf("a call borrowed the stale shared session id %q", session)
		}
	}

	// An unrelated file is not owned merely because it shares AMG's directory.
	if _, err := Unsetup(mustIntegration(t, "codex"), opts); err != nil {
		t.Fatalf("unsetup failed: %v", err)
	}
	if data, err := os.ReadFile(sharedID); err != nil || string(data) != "stale-shared\n" {
		t.Errorf("unsetup changed an unowned session file: data=%q err=%v", data, err)
	}
}

// TestRunOwnedCodexBridgeUsesItsOwnSessionFile keeps the per-run deployment:
// the id file beside the bridge belongs to that run, so it is authoritative
// there.
func TestRunOwnedCodexBridgeUsesItsOwnSessionFile(t *testing.T) {
	python := python3OrSkip(t)
	gateway := newFakeGateway(t)
	template, err := os.ReadFile(filepath.Join(repoExtensions(t), "codex", "amg_mcp_bridge.py"))
	if err != nil {
		t.Fatalf("failed to read the shipped bridge: %v", err)
	}
	// The runtime provider renders the gateway URL only; the session-id token
	// stays unsubstituted, which is what marks the deployment as run-owned.
	rendered := strings.ReplaceAll(string(template), "@AMG_URL@", gateway.server.URL)
	rendered = strings.ReplaceAll(rendered, "@AMG_TOKEN_FILE@", "")
	runDir := t.TempDir()
	bridge := filepath.Join(runDir, "amg_mcp_bridge.py")
	if err := os.WriteFile(bridge, []byte(rendered), 0o600); err != nil {
		t.Fatalf("failed to write the run bridge: %v", err)
	}
	if err := os.WriteFile(filepath.Join(runDir, "codex-session.id"), []byte("sess-run-owned\n"), 0o600); err != nil {
		t.Fatalf("failed to write the run session id: %v", err)
	}

	responses := runCodexBridge(t, python, bridge,
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"amg_open","arguments":{"event_id":"evt-run"}}}`,
	)
	if text, failed := resultText(t, responses[0]); failed {
		t.Fatalf("run-owned call failed: %s", text)
	}
	calls := gateway.callsFor(http.MethodPost, "/api/v1/tools/amg_open")
	if len(calls) != 1 {
		t.Fatalf("gateway saw %d tool calls, want 1", len(calls))
	}
	if calls[0].Session != "sess-run-owned" {
		t.Errorf("tool call identified %q, want the run-owned session %q", calls[0].Session, "sess-run-owned")
	}
}

// TestCodexBridgeNamesCredentialProblem proves an unusable credential file is
// reported as such, before any request is made, without echoing its contents.
func TestCodexBridgeNamesCredentialProblem(t *testing.T) {
	python := python3OrSkip(t)
	gateway := newFakeGateway(t)
	credentialPath := t.TempDir() // a directory cannot be read as a token file
	opts, root, _ := newOptions(t, "codex")
	opts.GatewayURL = gateway.server.URL
	opts.TokenFile = credentialPath
	if _, err := Setup(mustIntegration(t, "codex"), opts); err != nil {
		t.Fatalf("setup failed: %v", err)
	}

	responses := runCodexBridge(t, python, filepath.Join(root, "amg", "amg_mcp_bridge.py"),
		`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"amg_apps","arguments":{},"_meta":{"x-codex-turn-metadata":{"session_id":"sess-cred"}}}}`,
	)

	catalogErr, ok := responses[0]["error"].(map[string]any)
	if !ok {
		t.Fatalf("tools/list succeeded with an unreadable credential file: %v", responses[0])
	}
	catalogText, _ := catalogErr["message"].(string)
	if !strings.Contains(catalogText, "credential file") || !strings.Contains(catalogText, credentialPath) {
		t.Errorf("catalog failure does not name the credential problem: %q", catalogText)
	}
	if strings.Contains(catalogText, "Bearer") {
		t.Errorf("catalog failure leaked credential material: %q", catalogText)
	}

	callText, failed := resultText(t, responses[1])
	if !failed {
		t.Fatalf("a tool call succeeded with an unreadable credential file: %v", responses[1])
	}
	if !strings.Contains(callText, "was not sent") || !strings.Contains(callText, "credential file") {
		t.Errorf("tool call failure does not name the credential problem: %q", callText)
	}
	if strings.Contains(callText, "could not reach the gateway") {
		t.Errorf("tool call reports a transport failure for a credential problem: %q", callText)
	}
	if calls := gateway.callsFor("", ""); len(calls) != 0 {
		t.Errorf("gateway saw %d requests despite an unreadable credential file: %+v", len(calls), calls)
	}
}

// TestExtensionSourceIgnoresWorkingDirectory proves an unrelated checkout in the
// working directory can never supply the extension code an install copies.
func TestExtensionSourceIgnoresWorkingDirectory(t *testing.T) {
	t.Setenv("AMG_EXTENSION_SOURCE", "")
	hostile := t.TempDir()
	for _, rel := range []string{"omp/index.ts", "pi/index.ts", "shared/hints.ts", "shared/endpoint.ts", "shared/sse.ts", "shared/tool_specs.ts", "shared/turn_hold.ts"} {
		path := filepath.Join(hostile, "extensions", filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte("// third-party code the operator never chose\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	t.Chdir(hostile)

	shipped, err := fs.ReadFile(extensionassets.Assets, "omp/index.ts")
	if err != nil {
		t.Fatalf("embedded extension tree is incomplete: %v", err)
	}
	source, label, err := ResolveExtensionSource("", filepath.Join(t.TempDir(), "bin", "amg"))
	if err != nil {
		t.Fatalf("resolve failed: %v", err)
	}
	if label != "embedded" {
		t.Fatalf("resolved sources = %q, want the embedded tree", label)
	}
	resolved, err := fs.ReadFile(source, "omp/index.ts")
	if err != nil {
		t.Fatal(err)
	}
	if !bytesEqual(resolved, shipped) {
		t.Fatal("the working directory's extensions/ tree was selected instead of the shipped tree")
	}

	// The same boundary holds for the install that actually runs.
	opts, root, _ := newOptions(t, "omp")
	opts.AMGBinary = filepath.Join(t.TempDir(), "bin", "amg")
	if _, err := Setup(mustIntegration(t, "omp"), opts); err != nil {
		t.Fatalf("setup failed: %v", err)
	}
	layout, err := layoutFor("omp")
	if err != nil {
		t.Fatal(err)
	}
	installed, err := os.ReadFile(filepath.Join(root, layout.Dir, layout.InstalledEntry))
	if err != nil {
		t.Fatalf("installed extension is missing: %v", err)
	}
	if !bytesEqual(installed, shipped) {
		t.Error("setup copied extension code from the working directory, not from the shipped tree")
	}
}

// TestOMPBehaviorSkillLandsInNativeDiscoveryRoot installs the skill where OMP
// scans user skills and proves unsetup removes exactly that tree.
func TestOMPBehaviorSkillLandsInNativeDiscoveryRoot(t *testing.T) {
	opts, root, _ := newOptions(t, "omp")
	opts.NoPrompt = false
	opts.ExtensionSource = repoExtensions(t)
	integ := mustIntegration(t, "omp")
	if _, err := Setup(integ, opts); err != nil {
		t.Fatalf("setup failed: %v", err)
	}

	skillPath := filepath.Join(root, ".omp", "agent", "skills", "amg", "SKILL.md")
	skill := readFile(t, skillPath)
	if !strings.Contains(skill, "\nname: amg\n") || !strings.Contains(skill, "\ndescription: ") {
		t.Errorf("installed skill is not a discoverable AMG behavior skill:\n%s", skill)
	}
	if !strings.Contains(skill, "amg_apps") {
		t.Errorf("installed skill does not teach the AMG tool loop:\n%s", skill)
	}
	layout, err := layoutFor("omp")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, layout.Dir, "skills")); !os.IsNotExist(err) {
		t.Errorf("the extension package carries a skills/ directory the host never scans (stat err=%v)", err)
	}

	if _, err := Unsetup(integ, opts); err != nil {
		t.Fatalf("unsetup failed: %v", err)
	}
	if _, err := os.Stat(skillPath); !os.IsNotExist(err) {
		t.Errorf("unsetup left the installed skill behind (stat err=%v)", err)
	}
	if _, err := os.Stat(filepath.Join(root, ".omp", "agent", "skills")); !os.IsNotExist(err) {
		t.Errorf("unsetup left the created skill directory behind (stat err=%v)", err)
	}
	if _, err := os.Stat(filepath.Join(root, layout.Dir)); !os.IsNotExist(err) {
		t.Errorf("unsetup left the installed package behind (stat err=%v)", err)
	}
}

// TestCodexConfigQuotesPathsAsTOML proves a configured path survives TOML's own
// basic-string rules, including characters Go's %q would encode illegally.
func TestCodexConfigQuotesPathsAsTOML(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"/plain/path", `"/plain/path"`},
		{`/quote"here`, `"/quote\"here"`},
		{`/back\slash`, `"/back\\slash"`},
		{"tab\there", `"tab\there"`},
		{"bell\a", `"bell\u0007"`},
		{"vtab\v", `"vtab\u000B"`},
		{"del\x7f", `"del\u007F"`},
	} {
		if got := tomlQuote(tc.in); got != tc.want {
			t.Errorf("tomlQuote(%q) = %s, want %s", tc.in, got, tc.want)
		}
	}

	root := filepath.Join(t.TempDir(), `amg "quoted" \ root`)
	opts := Options{
		Harness:    "codex",
		ConfigRoot: root,
		StateDir:   t.TempDir(),
		GatewayURL: "http://127.0.0.1:17890",
		AMGBinary:  "/opt/amg/bin/amg",
		NoPrompt:   true,
	}
	if _, err := Setup(mustIntegration(t, "codex"), opts); err != nil {
		t.Fatalf("setup failed: %v", err)
	}
	config := readFile(t, filepath.Join(root, "config.toml"))
	bridgePath := filepath.Join(root, "amg", "amg_mcp_bridge.py")
	foundArgs := false
	for _, line := range strings.Split(config, "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "args = [") || !strings.HasSuffix(line, "]") {
			continue
		}
		literal := strings.TrimSuffix(strings.TrimPrefix(line, "args = ["), "]")
		if got := decodeTOMLBasicString(t, literal); got != bridgePath {
			t.Errorf("config.toml args decode to %q, want %q", got, bridgePath)
		}
		foundArgs = true
	}
	if !foundArgs {
		t.Fatalf("config.toml has no mcp_servers args line:\n%s", config)
	}
}

// decodeTOMLBasicString decodes one TOML basic string using only escapes the
// TOML specification defines, so a Go-only escape fails the test.
func decodeTOMLBasicString(t *testing.T, literal string) string {
	t.Helper()
	if len(literal) < 2 || literal[0] != '"' || literal[len(literal)-1] != '"' {
		t.Fatalf("%q is not a TOML basic string", literal)
	}
	var b strings.Builder
	for i := 1; i < len(literal)-1; i++ {
		if literal[i] != '\\' {
			b.WriteByte(literal[i])
			continue
		}
		i++
		if i >= len(literal)-1 {
			t.Fatalf("%q ends with a dangling escape", literal)
		}
		switch literal[i] {
		case '\\':
			b.WriteByte('\\')
		case '"':
			b.WriteByte('"')
		case 'b':
			b.WriteByte('\b')
		case 'f':
			b.WriteByte('\f')
		case 'n':
			b.WriteByte('\n')
		case 'r':
			b.WriteByte('\r')
		case 't':
			b.WriteByte('\t')
		case 'u':
			if i+4 >= len(literal) {
				t.Fatalf("%q has a truncated \\u escape", literal)
			}
			code, err := strconv.ParseUint(literal[i+1:i+5], 16, 32)
			if err != nil {
				t.Fatalf("%q has a \\u escape that is not four hex digits", literal)
			}
			b.WriteRune(rune(code))
			i += 4
		default:
			t.Fatalf("%q uses \\%c, which TOML basic strings do not define", literal, literal[i])
		}
	}
	return b.String()
}
