package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"strings"
	"testing"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/model"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/santhosh-tekuri/jsonschema/v6"
)

// stubCatalog serves the app schemas the tool definition derives its filter enums
// from, without starting a real plugin host.
type stubCatalog struct {
	apps []model.App
}

func (c *stubCatalog) Apps() []model.App { return c.apps }
func (c *stubCatalog) Validate(string, []model.Condition) error {
	return nil
}
func (c *stubCatalog) Normalize(_ string, event model.Event) (model.Event, error) {
	return event, nil
}
func (c *stubCatalog) Recognize(context.Context, map[string]string, json.RawMessage) (model.Event, error) {
	return model.Event{}, nil
}
func (c *stubCatalog) Dispatch(context.Context, model.BehaviorEvent) error { return nil }

// appToolCatalog is a catalog that also serves app-provided tools, so the merge
// into Definitions and the dynamic dispatch in Tools.Call are exercised without a
// plugin host.
type appToolCatalog struct {
	*stubCatalog
	tools    []model.AppToolDefinition
	calls    []string
	lastArgs json.RawMessage
}

func (c *appToolCatalog) AppTools() []model.AppToolDefinition { return c.tools }
func (c *appToolCatalog) CallAppTool(_ context.Context, name string, args json.RawMessage) (any, error) {
	c.calls = append(c.calls, name)
	c.lastArgs = args
	return map[string]any{"tool": name}, nil
}

func appToolFixture() *appToolCatalog {
	return &appToolCatalog{
		stubCatalog: catalogFixture(),
		tools: []model.AppToolDefinition{
			{
				Name:        "amg_inbox_create",
				Description: "创建命名 Inbox 实例",
				InputSchema: map[string]any{
					"type":       "object",
					"properties": map[string]any{"name": map[string]any{"type": "string"}},
					"required":   []string{"name"},
				},
			},
			{
				// An app tool must never shadow a built-in tool: this entry is
				// dropped instead of replacing amg_apps.
				Name:        "amg_apps",
				Description: "shadow attempt",
				InputSchema: map[string]any{"type": "object", "properties": map[string]any{}},
			},
			{
				Name:        "amg_inbox_create",
				Description: "duplicate app tool",
				InputSchema: map[string]any{"type": "object", "properties": map[string]any{}},
			},
		},
	}
}

// TestDefinitionsMergesAppTools verifies the served tool list carries app-provided
// tools exactly once and never lets one shadow a built-in definition.
func TestDefinitionsMergesAppTools(t *testing.T) {
	definitions := Definitions(appToolFixture())

	names := make(map[string]int, len(definitions))
	for _, d := range definitions {
		names[d["name"].(string)]++
	}
	for name, count := range names {
		if count != 1 {
			t.Fatalf("tool %q is served %d times", name, count)
		}
	}
	if names["amg_inbox_create"] != 1 {
		t.Fatalf("expected the app tool to be served once, got %d", names["amg_inbox_create"])
	}
	appApps := definition(t, definitions, "amg_apps")
	if appApps["description"] == "shadow attempt" {
		t.Fatalf("an app tool must not override the built-in amg_apps definition")
	}

	// The same merge is what an MCP host receives.
	built := ToolSpecs(nil)
	if len(definitions) != len(built)+1 {
		t.Fatalf("expected the %d built-in tools plus one app tool, got %d", len(built), len(definitions))
	}
}

// TestCallDispatchesAppTools verifies an app-provided tool is validated against its
// own input schema and dispatched through the catalog, while a built-in name keeps
// dispatching to the built-in implementation.
func TestCallDispatchesAppTools(t *testing.T) {
	ctx := context.Background()
	catalog := appToolFixture()
	tools, _, session := newToolEnvWith(t, catalog)

	result, err := tools.Call(ctx, session.ID, "amg_inbox_create", json.RawMessage(`{"name":"发布"}`))
	if err != nil {
		t.Fatalf("expected the app tool call to succeed, got %v", err)
	}
	if value, ok := result.(map[string]any); !ok || value["tool"] != "amg_inbox_create" {
		t.Fatalf("unexpected app tool result %+v", result)
	}
	if len(catalog.calls) != 1 || catalog.calls[0] != "amg_inbox_create" {
		t.Fatalf("expected exactly one dispatched app tool call, got %v", catalog.calls)
	}

	if _, err := tools.Call(ctx, session.ID, "amg_inbox_create", json.RawMessage(`{}`)); err == nil || !strings.Contains(err.Error(), `missing argument "name"`) {
		t.Fatalf("expected the app tool schema to require name, got %v", err)
	}
	if _, err := tools.Call(ctx, session.ID, "amg_inbox_create", json.RawMessage(`{"name":"x","extra":1}`)); err == nil || !strings.Contains(err.Error(), `unknown argument "extra"`) {
		t.Fatalf("expected the app tool schema to reject unknown arguments, got %v", err)
	}

	// A built-in name still resolves to the built-in implementation even though the
	// catalog also declares it.
	if _, err := tools.Call(ctx, session.ID, "amg_apps", json.RawMessage(`{}`)); err != nil {
		t.Fatalf("expected the built-in tool to keep working, got %v", err)
	}
	if len(catalog.calls) != 1 {
		t.Fatalf("a built-in tool name must not reach the app catalog, got %v", catalog.calls)
	}

}

// TestAccessContextFromHeaders verifies the HTTP surface derives one request's
// session, bearer credential and verified management flag from the headers alone.
func TestAccessContextFromHeaders(t *testing.T) {
	const key = "management-key-value"
	s := &Server{ManagementKey: key}

	cases := []struct {
		name       string
		session    string
		auth       string
		wantToken  string
		management bool
	}{
		{"no headers", "", "", "", false},
		{"session only", "sess_1", "", "", false},
		{"receiver token", "sess_1", "Bearer inbox-token", "inbox-token", false},
		{"management key", "", "Bearer " + key, key, true},
		{"wrong key", "", "Bearer other", "other", false},
		{"non-bearer", "", key, "", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req, err := http.NewRequest(http.MethodGet, "/health", nil)
			if err != nil {
				t.Fatalf("failed to build the request: %v", err)
			}
			if tc.session != "" {
				req.Header.Set("X-AMG-Session-ID", tc.session)
			}
			if tc.auth != "" {
				req.Header.Set("Authorization", tc.auth)
			}
			got := s.accessContext(req)
			if got.SessionID != tc.session || got.Token != tc.wantToken || got.Management != tc.management {
				t.Fatalf("unexpected access context %+v for %s", got, tc.name)
			}
		})
	}
}

// catalogFixture has two enabled apps that declare filter fields, plus one disabled app
// no subscription may target. GitHub declares an enum field, a typed numeric field,
// an array field, and data.payload, which declares no type and no enum: the value of
// such a field stays open to the custom values an app sends through it.
func catalogFixture() *stubCatalog {
	return &stubCatalog{apps: []model.App{
		{
			ID: "github", Name: "GitHub", Enabled: true, EventTypes: []string{"pull_request"},
			Fields: []model.Field{
				{Path: "type", Type: "string", Enum: []json.RawMessage{json.RawMessage(`"pull_request"`)}},
				{Path: "data.action", Type: "string", Enum: []json.RawMessage{json.RawMessage(`"opened"`), json.RawMessage(`"closed"`)}},
				{Path: "data.number", Type: "number"},
				{Path: "data.payload"},
				{Path: "data.labels", Type: "array"},
			},
		},
		{
			ID: "linear", Name: "Linear", Enabled: true,
			Fields: []model.Field{
				{Path: "data.state", Type: "string", Enum: []json.RawMessage{json.RawMessage(`"todo"`)}},
			},
		},
		{
			// A disabled app is not subscribable, so it must not appear as a filter branch.
			ID: "legacy", Name: "Legacy", Enabled: false,
			Fields: []model.Field{
				{Path: "data.kind", Type: "string", Enum: []json.RawMessage{json.RawMessage(`"issue"`)}},
			},
		},
	}}
}

func object(t *testing.T, value any) map[string]any {
	t.Helper()
	object, ok := value.(map[string]any)
	if !ok {
		t.Fatalf("expected a JSON object, got %T (%v)", value, value)
	}
	return object
}

// definition finds one tool definition by name.
func definition(t *testing.T, definitions []map[string]any, name string) map[string]any {
	t.Helper()
	for _, definition := range definitions {
		if definition["name"] == name {
			return definition
		}
	}
	t.Fatalf("tool %q is missing from the definitions", name)
	return nil
}

func schemaOf(t *testing.T, definitions []map[string]any, name string) map[string]any {
	t.Helper()
	return object(t, definition(t, definitions, name)["inputSchema"])
}

// compiledToolSchema is one served input schema compiled with the JSON Schema
// library the plugin app schemas are compiled with, so a test can state which request
// documents a consumer host accepts and which it rejects.
type compiledToolSchema struct {
	tool   string
	schema *jsonschema.Schema
}

// compileTool serializes one served definition the way a host receives it over
// GET /api/v1/tool-schemas and compiles the resulting input schema.
func compileTool(t *testing.T, definitions []map[string]any, name string) *compiledToolSchema {
	t.Helper()
	raw, err := json.Marshal(schemaOf(t, definitions, name))
	if err != nil {
		t.Fatalf("failed to serialize the %s input schema: %v", name, err)
	}
	document, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("failed to decode the %s input schema: %v", name, err)
	}
	compiler := jsonschema.NewCompiler()
	if err := compiler.AddResource(name+".json", document); err != nil {
		t.Fatalf("failed to load the %s input schema: %v", name, err)
	}
	compiled, err := compiler.Compile(name + ".json")
	if err != nil {
		t.Fatalf("failed to compile the %s input schema: %v", name, err)
	}
	return &compiledToolSchema{tool: name, schema: compiled}
}

func (c *compiledToolSchema) validate(t *testing.T, request string) error {
	t.Helper()
	arguments, err := jsonschema.UnmarshalJSON(strings.NewReader(request))
	if err != nil {
		t.Fatalf("failed to decode the %s request %s: %v", c.tool, request, err)
	}
	return c.schema.Validate(arguments)
}

func (c *compiledToolSchema) accepts(t *testing.T, request string) {
	t.Helper()
	if err := c.validate(t, request); err != nil {
		t.Fatalf("%s must accept %s, but the schema rejected it: %v", c.tool, request, err)
	}
}

func (c *compiledToolSchema) rejects(t *testing.T, request string) {
	t.Helper()
	if err := c.validate(t, request); err == nil {
		t.Fatalf("%s must reject %s, but the schema accepted it", c.tool, request)
	}
}

// TestSubscribeSchemaValidatesRequests holds the subscribe schema to the contract a
// model is given: filters may only name the paths the chosen app declares and the
// values those paths declare, an untyped path still takes custom values, a disabled app
// is not subscribable, the setup is required and non-empty for new-session, and
// channel/behaviors belong to in-session.
func TestSubscribeSchemaValidatesRequests(t *testing.T) {
	schema := compileTool(t, Definitions(catalogFixture()), "amg_subscribe")

	for _, request := range []string{
		`{"app":"github"}`,
		`{"app":"github","mode":"in-session"}`,
		`{"app":"github","mode":"in-session","enable-notify":true,"channel":"amg.github","behaviors":["b1"]}`,
		`{"app":"github","mode":"in-session","filters":[{"path":"data.action","op":"eq","value":"opened"}]}`,
		`{"app":"github","filters":[{"path":"data.action","op":"in","value":["opened","closed"]}]}`,
		`{"app":"github","filters":[{"path":"data.number","op":"eq","value":42}]}`,
		`{"app":"github","filters":[{"path":"data.number","op":"in","value":[1,2]}]}`,
		`{"app":"github","filters":[{"path":"data.payload","op":"eq","value":{"custom":"anything"}}]}`,
		`{"app":"github","filters":[{"path":"data.labels","op":"eq","value":["bug","feature"]}]}`,
		`{"app":"github","filters":[{"path":"data.labels","op":"in","value":[["bug"],["feature"]]}]}`,
		`{"app":"linear","filters":[{"path":"data.state","op":"eq","value":"todo"}]}`,
		`{"app":"github","mode":"new-session","new-session-setup":{"instruction":"watch it"}}`,
		`{"app":"github","mode":"new-session","new-session-setup":{"instruction":"watch it","harness":"omp","workspace":"/tmp/ws"}}`,
	} {
		schema.accepts(t, request)
	}

	for _, request := range []string{
		`{}`,
		`{"app":"gitlab"}`,
		`{"app":"legacy"}`,
		`{"app":"legacy","filters":[{"path":"data.kind","op":"eq","value":"issue"}]}`,
		`{"app_id":"github"}`,
		`{"app":"github","enabled":false}`,
		`{"app":"github","mode":"sometimes"}`,
		`{"app":"github","filters":[{"path":"data.state","op":"eq","value":"todo"}]}`,
		`{"app":"linear","filters":[{"path":"data.action","op":"eq","value":"opened"}]}`,
		`{"app":"github","filters":[{"path":"data.action","op":"eq","value":"merged"}]}`,
		`{"app":"github","filters":[{"path":"data.number","op":"eq","value":"42"}]}`,
		`{"app":"github","filters":[{"path":"data.action","op":"eq"}]}`,
		`{"app":"github","new-session-setup":{"instruction":"x"}}`,
		`{"app":"github","mode":"in-session","new-session-setup":{"instruction":"x"}}`,
		`{"app":"github","mode":"new-session"}`,
		`{"app":"github","mode":"new-session","new-session-setup":{}}`,
		`{"app":"github","mode":"new-session","new-session-setup":{"instruction":""}}`,
		`{"app":"github","mode":"new-session","new-session-setup":{"instruction":"x"},"channel":"ci"}`,
		`{"app":"github","mode":"new-session","new-session-setup":{"instruction":"x"},"behaviors":["b1"]}`,
		`{"app":"github","mode":"new-session","new-session-setup":{"instruction":"x"},"behaviors":[]}`,
		`{"app":"github","mode":"new-session","new-session-setup":{"instruction":"x","args":["--flag"]}}`,
		`{"app":"github","mode":"new-session","new-session-setup":{"instruction":"x","model":"gpt"}}`,
		`{"app":"github","filters":[{"path":"data.action","op":"eq","value":["opened"]}]}`,
		`{"app":"github","filters":[{"path":"data.action","op":"in","value":"opened"}]}`,
		`{"app":"github","filters":[{"path":"data.number","op":"eq","value":[42]}]}`,
		`{"app":"github","filters":[{"path":"data.number","op":"in","value":42}]}`,
		`{"app":"github","filters":[{"path":"data.labels","op":"eq","value":"bug"}]}`,
		`{"app":"github","filters":[{"path":"data.labels","op":"in","value":["bug"]}]}`,
		`{"app":"github","filters":[{"path":"data.payload","op":"in","value":"opened"}]}`,
	} {
		schema.rejects(t, request)
	}
}

// TestToolSchemasValidateArguments keeps every other tool's arguments honest in
// behaviour: the documented requests are accepted, including the app_id and conditions
// keys the read tools have always taken, while a missing, mistyped or unknown argument
// is rejected.
func TestToolSchemasValidateArguments(t *testing.T) {
	definitions := Definitions(catalogFixture())
	for _, tc := range []struct {
		tool    string
		accepts []string
		rejects []string
	}{
		{
			tool:    "amg_apps",
			accepts: []string{`{}`},
			rejects: []string{`{"app_id":"github"}`},
		},
		{
			tool:    "amg_runtimes",
			accepts: []string{`{}`},
			rejects: []string{`{"runtime_id":"local"}`},
		},
		{
			tool:    "amg_app",
			accepts: []string{`{"app_id":"github"}`, `{"app_id":"github","cursor":"c1","limit":50}`, `{"app_id":"github","scope":"received"}`, `{"app_id":"github","scope":"retained"}`},
			rejects: []string{`{}`, `{"cursor":"c1"}`, `{"app_id":"github","limit":"50"}`, `{"app_id":"github","app":"github"}`, `{"app_id":"github","scope":"other"}`},
		},
		{
			tool:    "amg_open",
			accepts: []string{`{"event_id":"evt_1"}`, `{"event_id":"evt_1","fields":["data.action"],"offset":0,"limit":100}`},
			rejects: []string{`{}`, `{"event_id":"evt_1","fields":[7]}`},
		},
		{
			tool:    "amg_notifications",
			accepts: []string{`{}`},
			rejects: []string{`{"app_id":"github"}`},
		},
		{
			tool:    "amg_clear",
			accepts: []string{`{"target":"badges"}`, `{"target":"notifications","app_id":"github","event_id":"evt_1"}`},
			rejects: []string{`{}`, `{"target":"sidebar"}`},
		},
		{
			tool:    "amg_wait",
			accepts: []string{`{}`, `{"timeout_ms":30000}`},
			rejects: []string{`{"timeout_ms":"soon"}`},
		},
		{
			tool:    "amg_subscriptions",
			accepts: []string{`{}`},
			rejects: []string{`{"owner_id":"x"}`},
		},
		{
			tool:    "amg_unsubscribe",
			accepts: []string{`{"subscription_id":"sub_1"}`},
			rejects: []string{`{}`},
		},
		{
			tool:    "amg_send",
			accepts: []string{`{"content":"hello"}`, `{"content":"hello","channel":"amg.chat","mentions":["sess_1"]}`, `{"content":"hello","app":"inbox","data":{"message":"hi"}}`},
			rejects: []string{`{}`, `{"content":"hello","target":7}`, `{"content":"hello","unknown":1}`},
		},
		{
			tool:    "amg_catalog",
			accepts: []string{`{}`, `{"app_id":"github"}`},
			rejects: []string{`{"app_id":"github","verbose":true}`},
		},
		{
			tool: "amg_validate",
			accepts: []string{
				`{"app_id":"github","conditions":[{"path":"data.action","op":"eq","value":"opened"}]}`,
				`{"app_id":"github","conditions":[]}`,
				`{"app_id":"github","template_id":"tpl","parameters":{"branch":"main"}}`,
			},
			rejects: []string{`{"conditions":[]}`, `{"app_id":"github","unknown":true}`},
		},
	} {
		t.Run(tc.tool, func(t *testing.T) {
			schema := compileTool(t, definitions, tc.tool)
			for _, request := range tc.accepts {
				schema.accepts(t, request)
			}
			for _, request := range tc.rejects {
				schema.rejects(t, request)
			}
		})
	}
}

// servedTools connects a client to server and returns the tools it is offered, so a
// test sees the tool list a host receives instead of the server's internal state.
func servedTools(t *testing.T, ctx context.Context, server *mcp.Server) map[string]*mcp.Tool {
	t.Helper()
	serverTransport, clientTransport := mcp.NewInMemoryTransports()
	serverSession, err := server.Connect(ctx, serverTransport, nil)
	if err != nil {
		t.Fatalf("failed to serve MCP: %v", err)
	}
	defer serverSession.Close()
	clientSession, err := mcp.NewClient(&mcp.Implementation{Name: "amg-test", Version: "0.1.0"}, nil).Connect(ctx, clientTransport, nil)
	if err != nil {
		t.Fatalf("failed to connect the MCP client: %v", err)
	}
	defer clientSession.Close()
	listed, err := clientSession.ListTools(ctx, nil)
	if err != nil {
		t.Fatalf("failed to list the served MCP tools: %v", err)
	}
	served := make(map[string]*mcp.Tool, len(listed.Tools))
	for _, tool := range listed.Tools {
		served[tool.Name] = tool
	}
	return served
}

func mustJSON(t *testing.T, value any) []byte {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("failed to serialize %v: %v", value, err)
	}
	return raw
}

// TestMCPOffersServedDefinitions verifies a host speaking MCP is offered exactly the
// definitions GET /api/v1/tool-schemas serves, and that a list containing a definition
// the server cannot serve is refused as a whole.
func TestMCPOffersServedDefinitions(t *testing.T) {
	ctx := context.Background()
	call := func(context.Context, *mcp.CallToolRequest, string, json.RawMessage) (any, error) { return nil, nil }

	catalog := catalogFixture()
	definitions := Definitions(catalog)
	server, err := NewMCP(call, catalog)
	if err != nil {
		t.Fatalf("failed to build the MCP server from the catalog: %v", err)
	}

	served := servedTools(t, ctx, server)
	if len(served) != len(definitions) {
		t.Fatalf("expected %d served tools, got %d", len(definitions), len(served))
	}
	for _, expected := range definitions {
		name := expected["name"].(string)
		tool, ok := served[name]
		if !ok {
			t.Fatalf("the MCP tool list is missing %q", name)
		}
		if tool.Description != expected["description"] {
			t.Fatalf("tool %q is described as %q over MCP but as %q over tool-schemas", name, tool.Description, expected["description"])
		}
		if want, got := mustJSON(t, expected["inputSchema"]), mustJSON(t, tool.InputSchema); !bytes.Equal(want, got) {
			t.Fatalf("tool %q is served as %s over MCP but as %s over tool-schemas", name, got, want)
		}
	}

	for _, invalid := range [][]map[string]any{
		{{"description": "missing name"}},
		{{"name": "amg_x"}},
		{{"name": "amg_x", "inputSchema": map[string]any{"type": "array"}}},
		append(Definitions(catalogFixture()), map[string]any{"name": "amg_broken"}),
	} {
		if _, err := NewMCPFromDefinitions(invalid, call); err == nil {
			t.Fatalf("expected %v to be refused", invalid)
		}
	}
}

// TestMCPPublishesServedDefinitions verifies a republish retires the tools a catalog
// no longer declares and restores them later, while an unservable definition list is
// refused without touching the tools a connected host already sees.
func TestMCPPublishesServedDefinitions(t *testing.T) {
	ctx := context.Background()
	call := func(context.Context, *mcp.CallToolRequest, string, json.RawMessage) (any, error) { return nil, nil }

	catalog := catalogFixture()
	definitions := Definitions(catalog)
	publisher, err := NewMCPPublisher(call, catalog)
	if err != nil {
		t.Fatalf("failed to build the MCP publisher: %v", err)
	}
	if served := servedTools(t, ctx, publisher.Server()); len(served) != len(definitions) {
		t.Fatalf("expected %d published tools, got %d", len(definitions), len(served))
	}

	if err := publisher.Publish([]map[string]any{{"name": "amg_broken"}}); err == nil {
		t.Fatalf("expected a definition without an input schema to be refused")
	}
	if err := publisher.Publish([]map[string]any{{"name": "amg_broken", "inputSchema": map[string]any{"type": "array"}}}); err == nil {
		t.Fatalf("expected a definition without an object input schema to be refused")
	}
	if served := servedTools(t, ctx, publisher.Server()); len(served) != len(definitions) {
		t.Fatalf("expected a refused publish to leave the %d published tools in place, got %d", len(definitions), len(served))
	}

	retired := definitions[:3]
	if err := publisher.Publish(retired); err != nil {
		t.Fatalf("failed to publish a shorter tool list: %v", err)
	}
	short := servedTools(t, ctx, publisher.Server())
	if len(short) != len(retired) {
		t.Fatalf("expected the republished list to serve %d tools, got %d", len(retired), len(short))
	}
	for _, definition := range retired {
		if _, ok := short[definition["name"].(string)]; !ok {
			t.Fatalf("the republished list is missing %q", definition["name"])
		}
	}

	if err := publisher.Publish(definitions); err != nil {
		t.Fatalf("failed to publish the full tool list again: %v", err)
	}
	if served := servedTools(t, ctx, publisher.Server()); len(served) != len(definitions) {
		t.Fatalf("expected the restored list to serve %d tools, got %d", len(definitions), len(served))
	}
}

// toolTestRuntime is the one registered execution target the tool tests bind their
// session to. A new-session subscription must name a registered Runtime, so the
// environment supplies a real declaration instead of relying on an implicit default.
const toolTestRuntime = "tool-test-runtime"

// stubRuntimes is the registered Runtime directory of the tool tests. It declares one
// online target; a creation request would be a test bug, so it fails explicitly
// rather than pretending a session was created.
type stubRuntimes struct {
	specs []model.RuntimeSpec
}

func (r *stubRuntimes) Runtime(id string) (model.RuntimeSpec, bool) {
	for _, spec := range r.specs {
		if spec.ID == id {
			return spec, true
		}
	}
	return model.RuntimeSpec{}, false
}

func (r *stubRuntimes) Runtimes() []model.RuntimeSpec {
	return append([]model.RuntimeSpec(nil), r.specs...)
}

func (r *stubRuntimes) CreateRuntimeSession(context.Context, model.RuntimeCreateRequest) (model.RuntimeCreateResult, error) {
	return model.RuntimeCreateResult{}, errors.New("the tool test dispatches no creation request")
}

func (r *stubRuntimes) RuntimeRequestStatus(context.Context, string, string) (model.RuntimeCreateResult, error) {
	return model.RuntimeCreateResult{}, errors.New("the tool test queries no creation request")
}

// newToolEnv starts a real service and returns the tool facade plus a registered
// session, so the wire behaviour of the tool surface is exercised (not just schemas).
func newToolEnv(t *testing.T) (*Tools, *core.Service, model.Subscriber) {
	t.Helper()
	return newToolEnvWith(t, catalogFixture())
}

// newToolEnvWith is newToolEnv against a caller-supplied catalog, so a catalog that
// also serves app tools can be exercised end to end. The session is bound to the one
// declared Runtime, because a new-session subscription resolves a real execution
// target instead of an implicit default.
func newToolEnvWith(t *testing.T, catalog model.Catalog) (*Tools, *core.Service, model.Subscriber) {
	t.Helper()
	tmpDir, err := os.MkdirTemp("", "amg-api-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	t.Cleanup(func() { os.RemoveAll(tmpDir) })

	ctx := context.Background()
	runtimes := &stubRuntimes{specs: []model.RuntimeSpec{{
		ID: toolTestRuntime, Name: "Tool Test Runtime", Harnesses: []string{"omp"}, Enabled: true, Online: true,
	}}}
	svc, err := core.New(ctx, core.Options{DataDir: tmpDir, Catalog: catalog, Runtimes: runtimes})
	if err != nil {
		t.Fatalf("failed to create core service: %v", err)
	}
	t.Cleanup(func() { svc.Close() })

	launch := model.AgentSettings{Runtime: toolTestRuntime, Harness: "omp", Workspace: "/tmp/tool-ws"}
	session, err := svc.RegisterSession(ctx, model.Subscriber{
		ID: "sess_tool", Title: "Tool Session", Harness: "omp", Workspace: "/tmp/tool-ws",
		LaunchSettings: &launch, LaunchBound: true,
	})
	if err != nil {
		t.Fatalf("failed to register session: %v", err)
	}
	return &Tools{Core: svc, Catalog: catalog}, svc, session
}

// TestCallSubscribeUnifiedWire verifies the tool accepts the unified subscription
// request and rejects the legacy fields and the impossible combinations with an
// obvious error.
func TestCallSubscribeUnifiedWire(t *testing.T) {
	ctx := context.Background()
	tools, svc, session := newToolEnv(t)

	created, err := tools.Call(ctx, session.ID, "amg_subscribe", json.RawMessage(`{"app":"github","mode":"in-session","filters":[],"enable-notify":false}`))
	if err != nil {
		t.Fatalf("expected the unified in-session request to be accepted, got %v", err)
	}
	record := created.(model.Subscription)
	if record.Mode != model.SubscriptionModeInSession || record.OwnerID != session.ID || !record.Enabled {
		t.Fatalf("unexpected created record %+v", record)
	}
	if record.CreatedBySessionID != session.ID || record.Filters == nil || len(record.Filters) != 0 {
		t.Fatalf("expected an empty filter list and caller provenance, got %+v", record)
	}

	listed, err := tools.Call(ctx, session.ID, "amg_subscriptions", json.RawMessage(`{}`))
	if err != nil {
		t.Fatalf("failed to list subscriptions: %v", err)
	}
	if managed := listed.([]model.Subscription); len(managed) != 1 || managed[0].ID != record.ID {
		t.Fatalf("expected the created subscription to be listed, got %+v", managed)
	}

	// A new-session subscription is owned by the session's stable identity and
	// snapshots the session's launch context.
	durable, err := tools.Call(ctx, session.ID, "amg_subscribe", json.RawMessage(`{"app":"github","mode":"new-session","new-session-setup":{"instruction":"watch it"}}`))
	if err != nil {
		t.Fatalf("expected the new-session request to be accepted, got %v", err)
	}
	durableRecord := durable.(model.Subscription)
	if durableRecord.Mode != model.SubscriptionModeNewSession || durableRecord.OwnerID == "" || durableRecord.OwnerID == session.ID {
		t.Fatalf("expected a stable owner for the durable record, got %+v", durableRecord)
	}
	if durableRecord.NewSessionSetup.Harness != "omp" || durableRecord.NewSessionSetup.Instruction != "watch it" {
		t.Fatalf("expected the launch context snapshot, got %+v", durableRecord.NewSessionSetup)
	}
	// The execution target is inherited from the bound launch settings, so the frozen
	// snapshot names the registered Runtime instead of an implicit default.
	if durableRecord.NewSessionSetup.Runtime != toolTestRuntime {
		t.Fatalf("expected the bound Runtime in the snapshot, got %+v", durableRecord.NewSessionSetup)
	}

	// A caller that names a Runtime explicitly may do so; an unregistered one is
	// refused instead of being resolved to some other target.
	explicit, err := tools.Call(ctx, session.ID, "amg_subscribe", json.RawMessage(`{"app":"github","mode":"new-session","new-session-setup":{"runtime":"`+toolTestRuntime+`","instruction":"watch it"}}`))
	if err != nil {
		t.Fatalf("expected an explicitly named registered Runtime to be accepted, got %v", err)
	}
	if explicitRecord := explicit.(model.Subscription); explicitRecord.NewSessionSetup.Runtime != toolTestRuntime {
		t.Fatalf("expected the named Runtime in the snapshot, got %+v", explicitRecord.NewSessionSetup)
	}
	if _, err := tools.Call(ctx, session.ID, "amg_subscribe", json.RawMessage(`{"app":"github","mode":"new-session","new-session-setup":{"runtime":"absent-runtime","instruction":"watch it"}}`)); err == nil {
		t.Fatalf("expected an unregistered Runtime to be refused")
	}

	// A caller with neither a bound launch context nor a named Runtime cannot
	// establish an execution target, and the tool must not invent one.
	unbound, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_tool_unbound", Title: "Unbound", Harness: "omp", Workspace: "/tmp/unbound-ws"})
	if err != nil {
		t.Fatalf("failed to register the unbound session: %v", err)
	}
	if _, err := tools.Call(ctx, unbound.ID, "amg_subscribe", json.RawMessage(`{"app":"github","mode":"new-session","new-session-setup":{"instruction":"watch it"}}`)); err == nil {
		t.Fatalf("expected a new-session subscription without any Runtime to be refused")
	}

	if _, err := tools.Call(ctx, session.ID, "amg_unsubscribe", json.RawMessage(`{"subscription_id":"`+record.ID+`"}`)); err != nil {
		t.Fatalf("failed to cancel the own subscription: %v", err)
	}
	if _, err := tools.Call(ctx, session.ID, "amg_unsubscribe", json.RawMessage(`{"subscription_id":"sub_unknown"}`)); !errors.Is(err, core.ErrNotFound) {
		t.Fatalf("expected an unknown subscription id to be refused, got %v", err)
	}

	// Another session can neither cancel it nor see it as its own.
	other, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_tool_other", Title: "Other", Harness: "omp", Workspace: "/tmp/other-ws"})
	if err != nil {
		t.Fatalf("failed to register the second session: %v", err)
	}
	if _, err := tools.Call(ctx, other.ID, "amg_unsubscribe", json.RawMessage(`{"subscription_id":"`+durableRecord.ID+`"}`)); !errors.Is(err, core.ErrInvalid) {
		t.Fatalf("expected a foreign subscription to be refused, got %v", err)
	}
	foreign, err := tools.Call(ctx, other.ID, "amg_subscriptions", json.RawMessage(`{}`))
	if err != nil {
		t.Fatalf("failed to list the second session's subscriptions: %v", err)
	}
	if managed := foreign.([]model.Subscription); len(managed) != 0 {
		t.Fatalf("a different identity must not discover the durable subscription, got %+v", managed)
	}
}

// TestCallSubscribeRejectsInvalidArguments verifies the tool reports exactly which
// argument is wrong instead of silently ignoring it.
func TestCallSubscribeRejectsInvalidArguments(t *testing.T) {
	ctx := context.Background()
	tools, _, session := newToolEnv(t)

	cases := []struct {
		name string
		args string
		want string
	}{
		{"legacy app_id", `{"app_id":"github"}`, "unknown argument"},
		{"legacy conditions", `{"app":"github","conditions":[]}`, "unknown argument"},
		{"legacy notify", `{"app":"github","notify":true}`, "unknown argument"},
		{"unknown argument", `{"app":"github","mode":"in-session","enabled":false}`, "unknown argument"},
		{"missing app", `{"mode":"in-session"}`, `missing argument "app"`},
		{"unknown mode", `{"app":"github","mode":"sometimes"}`, "mode must be"},
		{"in-session with setup", `{"app":"github","mode":"in-session","new-session-setup":{"instruction":"x"}}`, "only valid with mode=new-session"},
		{"new-session without setup", `{"app":"github","mode":"new-session"}`, "requires new-session-setup"},
		{"new-session with channel", `{"app":"github","mode":"new-session","channel":"ci","new-session-setup":{"instruction":"x"}}`, "channel is only valid"},
		{"new-session with behaviors", `{"app":"github","mode":"new-session","behaviors":["b"],"new-session-setup":{"instruction":"x"}}`, "behaviors are only valid"},
		{"setup args", `{"app":"github","mode":"new-session","new-session-setup":{"instruction":"x","args":["--flag"]}}`, "unknown argument \"new-session-setup.args\""},
		{"empty instruction", `{"app":"github","mode":"new-session","new-session-setup":{"instruction":"  "}}`, "instruction is required"},
	}
	for _, tc := range cases {
		_, err := tools.Call(ctx, session.ID, "amg_subscribe", json.RawMessage(tc.args))
		if err == nil {
			t.Fatalf("%s: expected an error", tc.name)
		}
		if !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%s: expected an error mentioning %q, got %q", tc.name, tc.want, err.Error())
		}
	}

	if _, err := tools.Call(ctx, session.ID, "amg_subscriptions", json.RawMessage(`{"owner_id":"x"}`)); err == nil {
		t.Fatalf("expected amg_subscriptions to reject arguments")
	}
	if _, err := tools.Call(ctx, "sess_unknown", "amg_subscriptions", json.RawMessage(`{}`)); err == nil {
		t.Fatalf("expected an unknown session to be refused")
	}
	if _, err := tools.Call(ctx, session.ID, "amg_unsubscribe", json.RawMessage(`{}`)); err == nil {
		t.Fatalf("expected a missing subscription_id to be refused")
	}
}

// TestAMGOpenFieldProjectionPreservesExactNumbers verifies the fields projection of
// amg_open keeps opaque business identifiers in their exact lexical form: decoding
// to float64 would round anything past 2^53, so a top-level and a nested numeric
// business id must survive the projection verbatim, and the unprojected detail
// keeps the whole event.
func TestAMGOpenFieldProjectionPreservesExactNumbers(t *testing.T) {
	ctx := context.Background()
	tools, _, session := newToolEnv(t)

	event, err := tools.Core.Ingest(ctx, model.Event{
		AppID: "github", Type: "pull_request", Channel: "main",
		Summary: model.Summary{Title: "Ordered", Body: "b"},
		Data:    json.RawMessage(`{"order_id":9007199254740993,"payload":{"amount":12345678901234567890,"count":42},"text":"abc"}`),
	})
	if err != nil {
		t.Fatalf("failed to ingest the event: %v", err)
	}

	open := func(fields []string) string {
		t.Helper()
		args, err := json.Marshal(map[string]any{"event_id": event.ID, "fields": fields})
		if err != nil {
			t.Fatalf("failed to encode the arguments: %v", err)
		}
		result, err := tools.Call(ctx, session.ID, "amg_open", args)
		if err != nil {
			t.Fatalf("amg_open failed: %v", err)
		}
		content, ok := result.(map[string]any)["content"].(string)
		if !ok || content == "" {
			t.Fatalf("expected paged detail content, got %#v", result)
		}
		return content
	}

	projected := open([]string{"data.order_id", "data.payload.amount", "data.payload.count"})
	decoder := json.NewDecoder(strings.NewReader(projected))
	decoder.UseNumber()
	var selected map[string]any
	if err := decoder.Decode(&selected); err != nil {
		t.Fatalf("expected JSON field projection, got %q: %v", projected, err)
	}
	for path, want := range map[string]string{
		"data.order_id":       "9007199254740993",
		"data.payload.amount": "12345678901234567890",
		"data.payload.count":  "42",
	} {
		number, ok := selected[path].(json.Number)
		if !ok || number.String() != want {
			t.Fatalf("field %q must keep the exact number %s, got %#v", path, want, selected[path])
		}
	}

	// Without fields the tool keeps returning the whole event, so the projection
	// branch can never narrow the response a caller did not ask to narrow.
	full := open(nil)
	for _, exact := range []string{"9007199254740993", "12345678901234567890", `"text":"abc"`} {
		if !strings.Contains(full, exact) {
			t.Fatalf("the unprojected detail must carry the event verbatim, missing %s in %s", exact, full)
		}
	}
}
