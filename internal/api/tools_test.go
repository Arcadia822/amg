package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/plugin"
	"github.com/arcadia/amg/internal/runtime"
	"github.com/arcadia/amg/pkg/model"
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
func (c *stubCatalog) RecognizeInbound(context.Context, map[string]string, []byte) (*model.Event, model.InboundFailure) {
	return nil, model.InboundFailure{Reason: "no_plugin_claimed"}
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
	appID    string
	caller   model.CallerRef
}

func (c *appToolCatalog) AppTools() []model.AppToolDefinition { return c.tools }
func (c *appToolCatalog) CallAppTool(_ context.Context, call model.AppToolCall, args json.RawMessage) (any, error) {
	c.calls = append(c.calls, call.Name)
	c.lastArgs = args
	c.appID = call.Scope.AppID()
	c.caller = call.Scope.Caller()
	return map[string]any{"tool": call.Name}, nil
}

func appToolFixture() *appToolCatalog {
	return &appToolCatalog{
		stubCatalog: catalogFixture(),
		tools: []model.AppToolDefinition{
			{
				Name:        "amg_inbox_create",
				Description: "创建命名 Inbox 实例",
				App:         "github",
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
				App:         "linear",
			},
			{
				Name:        "amg_inbox_create",
				Description: "duplicate app tool",
				App:         "github",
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
	// The scope Core bound is the real one: the App the catalog resolved and the
	// registered session, never a value the tool arguments could set.
	if catalog.appID != "github" {
		t.Fatalf("expected the catalog-resolved app to be bound, got %q", catalog.appID)
	}
	if catalog.caller.SessionID != session.ID || catalog.caller.OwnerID == "" {
		t.Fatalf("expected the registered session and owner to be bound, got %+v", catalog.caller)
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
// session and bearer credential from the headers alone.
func TestAccessContextFromHeaders(t *testing.T) {
	s := &Server{}

	cases := []struct {
		name      string
		session   string
		auth      string
		wantToken string
	}{
		{"no headers", "", "", ""},
		{"session only", "sess_1", "", ""},
		{"receiver token", "sess_1", "Bearer inbox-token", "inbox-token"},
		{"arbitrary bearer", "", "Bearer other", "other"},
		{"non-bearer", "", "other-value", ""},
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
			if got.SessionID != tc.session || got.Token != tc.wantToken || !got.Management {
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
			Delivery: model.AppDelivery{Modes: []string{model.SubscriptionModeInSession, model.SubscriptionModeNewSession}, DefaultMode: model.SubscriptionModeInSession},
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
			Delivery: model.AppDelivery{Modes: []string{model.SubscriptionModeInSession}, DefaultMode: model.SubscriptionModeInSession},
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
// is not subscribable, the setup is required and non-empty for new-session, channel
// and behaviors belong to in-session, and a null enable-notify stays accepted.
func TestSubscribeSchemaValidatesRequests(t *testing.T) {
	schema := compileTool(t, Definitions(catalogFixture()), "amg_subscribe")

	for _, request := range []string{
		`{"app":"github"}`,
		`{"app":"github","mode":"in-session"}`,
		`{"app":"linear","mode":"in-session"}`,
		`{"app":"github","mode":"in-session","enable-notify":true,"channel":"amg.github","behaviors":["b1"]}`,
		`{"app":"github","mode":"in-session","filters":[{"path":"data.action","op":"eq","value":"opened"}]}`,
		`{"app":"github","filters":[{"path":"data.action","op":"in","value":["opened","closed"]}]}`,
		`{"app":"github","filters":[{"path":"data.number","op":"eq","value":42}]}`,
		`{"app":"github","filters":[{"path":"data.number","op":"in","value":[1,2]}]}`,
		`{"app":"github","filters":[{"path":"data.payload","op":"eq","value":{"custom":"anything"}}]}`,
		`{"app":"github","filters":[{"path":"data.labels","op":"eq","value":["bug","feature"]}]}`,
		`{"app":"github","filters":[{"path":"data.labels","op":"in","value":[["bug"],["feature"]]}]}`,
		`{"app":"linear","filters":[{"path":"data.state","op":"eq","value":"todo"}]}`,
		`{"app":"github","filters":[{"path":"data.number","op":"gte","value":2}]}`,
		`{"app":"github","filters":[{"path":"data.number","op":"lte","value":10.5}]}`,
		`{"app":"github","filters":[{"path":"data.action","op":"prefix","value":"opened"}]}`,
		`{"app":"github","filters":[{"path":"data.action","op":"exists","value":true}]}`,
		`{"app":"github","filters":[{"path":"data.number","op":"exists","value":false}]}`,
		`{"app":"github","filters":[{"path":"data.labels","op":"exists","value":true}]}`,
		`{"app":"github","filters":[{"path":"data.payload","op":"gte","value":2}]}`,
		`{"app":"github","filters":[{"path":"data.payload","op":"prefix","value":"x"}]}`,
		`{"app":"github","mode":"new-session","new-session-setup":{"instruction":"watch it"}}`,
		`{"app":"github","mode":"new-session","new-session-setup":{"instruction":"watch it","harness":"omp","workspace":"/tmp/ws"}}`,
		`{"app":"github","mode":"new-session","new-session-setup":{"instruction":"x"},"launch-budget":{"limit":5,"window":"30m"}}`,
		`{"app":"github","enable-notify":null}`,
		`{"app":"github","enable-notify":false}`,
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
		`{"app":"linear","mode":"new-session","new-session-setup":{"instruction":"x"}}`,
		`{"app":"github","filters":[{"path":"data.state","op":"eq","value":"todo"}]}`,
		`{"app":"linear","filters":[{"path":"data.action","op":"eq","value":"opened"}]}`,
		`{"app":"github","filters":[{"path":"data.action","op":"eq","value":"merged"}]}`,
		`{"app":"github","filters":[{"path":"data.number","op":"eq","value":"42"}]}`,
		`{"app":"github","filters":[{"path":"data.action","op":"eq"}]}`,
		`{"app":"github","new-session-setup":{"instruction":"x"}}`,
		`{"app":"github","mode":"in-session","new-session-setup":{"instruction":"x"}}`,
		`{"app":"github","mode":"new-session"}`,
		`{"app":"github","launch-budget":{"limit":5,"window":"30m"}}`,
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
		`{"app":"github","filters":[{"path":"data.action","op":"gte","value":2}]}`,
		`{"app":"github","filters":[{"path":"data.action","op":"lte","value":2}]}`,
		`{"app":"github","filters":[{"path":"data.number","op":"prefix","value":"4"}]}`,
		`{"app":"github","filters":[{"path":"data.labels","op":"gte","value":1}]}`,
		`{"app":"github","filters":[{"path":"data.action","op":"exists","value":"yes"}]}`,
		`{"app":"github","filters":[{"path":"data.number","op":"gte","value":"2"}]}`,
		`{"app":"github","filters":[{"path":"data.action","op":"prefix","value":5}]}`,
		`{"app":"github","filters":[{"path":"data.action","op":"prefix","value":"op"}]}`,
		`{"app":"github","filters":[{"path":"data.number","op":"lte","value":[1]}]}`,
		`{"app":"github","enable-notify":"sometimes"}`,
	} {
		schema.rejects(t, request)
	}
}

// TestSubscribeSchemaGroupsFiltersByField keeps the published tool list compact.
// One alternative per declared field, with operator/value shapes interned in
// $defs, is what stops the 417 valid filter combinations from being written out
// in full. A revert to one alternative per field/operator pair changes no
// validation but multiplies the bytes every host downloads and every model sees.
func TestSubscribeSchemaGroupsFiltersByField(t *testing.T) {
	root := schemaOf(t, Definitions(catalogFixture()), "amg_subscribe")
	shared := object(t, root["$defs"])
	if len(shared) == 0 {
		t.Fatal("amg_subscribe publishes no shared $defs")
	}
	asObjects := func(value any) []map[string]any {
		switch typed := value.(type) {
		case []map[string]any:
			return typed
		case []any:
			out := make([]map[string]any, 0, len(typed))
			for _, item := range typed {
				out = append(out, object(t, item))
			}
			return out
		default:
			return nil
		}
	}

	expected := 0
	for _, app := range catalogFixture().apps {
		if app.Enabled {
			expected += len(app.Fields)
		}
	}
	published := 0
	for _, branch := range asObjects(root["oneOf"]) {
		filters := object(t, object(t, branch["properties"])["filters"])
		items := object(t, filters["items"])
		alternatives := asObjects(items["oneOf"])
		if alternatives == nil {
			continue // an app with no declared fields uses genericFilter
		}
		published += len(alternatives)
		for _, alt := range alternatives {
			refs := asObjects(alt["allOf"])
			if len(refs) != 1 {
				t.Fatalf("filter alternative does not reference one shared operator profile: %v", alt)
			}
			ref, _ := refs[0]["$ref"].(string)
			if !strings.HasPrefix(ref, "#/$defs/") {
				t.Fatalf("unexpected operator profile ref %q", ref)
			}
			if _, ok := shared[strings.TrimPrefix(ref, "#/$defs/")]; !ok {
				t.Errorf("dangling $ref %q", ref)
			}
			if value := object(t, object(t, alt["properties"])["value"]); len(value) != 0 {
				t.Errorf("filter value schema is inlined instead of shared: %v", value)
			}
		}
	}
	if published != expected {
		t.Errorf("published %d filter alternatives for %d declared fields; operators must not multiply them", published, expected)
	}
}

// TestSubscribeSchemaPublishesRuntimeOperators holds the published filter schema
// to model.ConditionOperators: every registry operator is expressible with the
// value shape the runtime validator requires, a field only offers the operators
// its declared type can satisfy, and an app that declares no fields still offers
// the complete set.
func TestSubscribeSchemaPublishesRuntimeOperators(t *testing.T) {
	catalog := &stubCatalog{apps: []model.App{
		{
			ID: "github", Name: "GitHub", Enabled: true,
			Delivery: model.AppDelivery{Modes: []string{model.SubscriptionModeInSession}, DefaultMode: model.SubscriptionModeInSession},
			Fields: []model.Field{
				{Path: "data.action", Type: "string"},
				{Path: "data.number", Type: "number"},
				{Path: "data.payload"},
				{Path: "data.actor", Type: "string", Types: []string{"string", "integer"}},
				{Path: "data.state", Type: "string", Enum: []json.RawMessage{json.RawMessage(`"open"`), json.RawMessage(`"closed"`)}},
			},
		},
		{
			ID: "webhook", Name: "Webhook", Enabled: true,
			Delivery: model.AppDelivery{Modes: []string{model.SubscriptionModeInSession}, DefaultMode: model.SubscriptionModeInSession},
		},
	}}
	schema := compileTool(t, Definitions(catalog), "amg_subscribe")

	// fieldValue renders a value the operator accepts for the field, so a
	// rejection can only come from the operator itself.
	fieldValue := func(path, op string) string {
		switch op {
		case "eq":
			switch path {
			case "data.number":
				return `2`
			case "data.payload":
				return `{"custom":true}`
			case "data.state":
				return `"open"`
			}
			return `"x"`
		case "in":
			switch path {
			case "data.number":
				return `[2]`
			case "data.state":
				return `["open"]`
			}
			return `["x"]`
		case "exists":
			return `true`
		case "prefix":
			if path == "data.state" {
				return `"open"`
			}
			return `"x"`
		default: // gte, lte
			return `2`
		}
	}

	allowed := map[string]map[string]bool{
		"data.action":  {"eq": true, "in": true, "exists": true, "prefix": true},
		"data.number":  {"eq": true, "in": true, "exists": true, "gte": true, "lte": true},
		"data.payload": {"eq": true, "in": true, "exists": true, "gte": true, "lte": true, "prefix": true},
		"data.actor":   {"eq": true, "in": true, "exists": true, "gte": true, "lte": true, "prefix": true},
		"data.state":   {"eq": true, "in": true, "exists": true, "prefix": true},
	}
	for path, operators := range allowed {
		for _, op := range model.ConditionOperatorNames() {
			request := fmt.Sprintf(`{"app":"github","filters":[{"path":%q,"op":%q,"value":%s}]}`, path, op, fieldValue(path, op))
			if operators[op] {
				schema.accepts(t, request)
			} else {
				schema.rejects(t, request)
			}
		}
	}

	// The published value schema is the intersection with the field's own schema,
	// never the bare operator shape: the runtime refuses a fractional bound on the
	// string|integer actor id and a prefix outside the declared enum, so the served
	// schema must refuse them too while keeping the valid forms available.
	schema.accepts(t, `{"app":"github","filters":[{"path":"data.actor","op":"gte","value":42}]}`)
	schema.rejects(t, `{"app":"github","filters":[{"path":"data.actor","op":"gte","value":42.5}]}`)
	schema.rejects(t, `{"app":"github","filters":[{"path":"data.actor","op":"lte","value":"42"}]}`)
	schema.accepts(t, `{"app":"github","filters":[{"path":"data.state","op":"prefix","value":"open"}]}`)
	schema.rejects(t, `{"app":"github","filters":[{"path":"data.state","op":"prefix","value":"op"}]}`)
	schema.rejects(t, `{"app":"github","filters":[{"path":"data.state","op":"gte","value":1}]}`)

	// An app without declared fields publishes the whole registry.
	for _, op := range model.ConditionOperatorNames() {
		request := fmt.Sprintf(`{"app":"webhook","filters":[{"path":"data.anything","op":%q,"value":%s}]}`, op, fieldValue("data.anything", op))
		schema.accepts(t, request)
	}
	// The value shape follows the operator even when the path is untyped.
	schema.rejects(t, `{"app":"webhook","filters":[{"path":"data.anything","op":"gte","value":"2"}]}`)
	schema.rejects(t, `{"app":"webhook","filters":[{"path":"data.anything","op":"prefix","value":2}]}`)
	schema.rejects(t, `{"app":"webhook","filters":[{"path":"data.anything","op":"exists","value":"yes"}]}`)
	schema.rejects(t, `{"app":"webhook","filters":[{"path":"data.anything","op":"unknown","value":1}]}`)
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
			tool: "amg_send",
			accepts: []string{
				`{"format":"amg.message.v1","target":"sess_target","content":"hello"}`,
				`{"format":"amg.message.v1","target":"channel:amg.chat","title":"Greeting","content":"hello","data":{"action":"ping"}}`,
				`{"format":"amg.message.v1","target":"inbox.inb_1","content":"hello","data":{}}`,
				`{"format":"amg.message.v1","target":"sess_target","title":null,"content":"hello"}`,
				`{"format":"amg.message.v1","target":"feishu_123","title":"Status","content":"**ok**","mode":"send","render_mode":"card"}`,
				`{"format":"amg.message.v1","target":"feishu_123","content":"ok","mode":"reply","reply_to_event_id":"evt_1","reply_in_thread":true,"render_mode":"text"}`,
				`{"format":"amg.message.v1","target":"feishu_123","card_spec":{"title":"Status","summary":"All green"}}`,
				`{"format":"amg.message.v1","target":"feishu_123","card_spec":{"title":"17:30 研发进度汇报","status":"active","epics":[{"title":"租户 BYOK","progress":85,"color":"purple","icon":"🔑","summary":"验收通过"}],"other_tasks":"修复 CI","blockers":"等待密钥","tasks":[{"issue":"FAC-531","title":"图谱","state":"running","progress":"80%"}],"tasks_expanded":false}}`,
				`{"format":"amg.message.v1","target":"feishu_123","card_spec":{"title":"选择发布策略","handoff":{"type":"decision","issue":"FAC-99","title":"发布方式","question":"是否先灰度？","options":[{"id":"canary","label":"先灰度发布","button_label":"灰度 10%","effect":"低风险","recommended":true},{"id":"full","label":"直接全量","effect":"一步到位"}]}}}`,
				`{"format":"amg.message.v1","target":"feishu_123","mode":"send","card_spec":{"summary":"All green"}}`,
				`{"format":"amg.message.v1","target":"feishu_123","mode":"reply","reply_to_event_id":"evt_1","card_spec":{"summary":"Done"}}`,
				`{"format":"amg.message.v1","target":"feishu_123","card":{"schema":"2.0"}}`,
				`{"format":"amg.message.v1","target":"feishu_123","content":"","card":{"schema":"2.0"}}`,
				`{"format":"amg.message.v1","target":"feishu_123","content":"","card":"{\"schema\":\"2.0\"}"}`,
				`{"format":"amg.message.v1","target":"feishu_123","mode":"update","message_id":"om_123","card_spec":{"resolved":"Approved"}}`,
				`{"format":"amg.message.v1","target":"feishu_123","mode":"update","message_id":"om_123","card":{"schema":"2.0"}}`,
				`{"format":"amg.message.v1","target":"feishu_123","mode":"update","message_id":"om_123","card":"{\"schema\":\"2.0\"}"}`,
				`{"format":"amg.message.v1","target":"feishu_123","message_id":"om_123","card_spec":{"resolved":"Approved"}}`,
				`{"format":"amg.message.v1","target":"feishu_123","message_id":"om_123","card":{"schema":"2.0"}}`,
			},
			rejects: []string{
				`{}`,
				`{"content":"hello"}`,
				`{"format":"amg.message.v1","content":"hello"}`,
				`{"target":"sess_target","content":"hello"}`,
				`{"format":"amg.message.v1","target":"sess_target"}`,
				`{"format":"amg.message.v1","target":7,"content":"hello"}`,
				`{"format":"amg.message.v1","target":"sess_target","content":"hello","unknown":1}`,
				`{"format":"amg.message.v1","target":"sess_target","content":null}`,
				`{"format":"amg.message.v1","target":"sess_target","title":123,"content":"hello"}`,
				`{"format":"amg.message.v1","target":"feishu_123","content":"hi","mode":"invalid"}`,
				`{"format":"amg.message.v1","target":"feishu_123","content":"hi","render_mode":"html"}`,
				`{"format":"amg.message.v1","target":"feishu_123","mode":"update","card":{"schema":"2.0"}}`,
				`{"format":"amg.message.v1","target":"feishu_123","mode":"update","message_id":"om_123"}`,
				`{"format":"amg.message.v1","target":"feishu_123","mode":"update","message_id":"om_123","title":"Resolved","content":"Approved"}`,
				`{"format":"amg.message.v1","target":"feishu_123","mode":"update","message_id":"","card":{"schema":"2.0"}}`,
				`{"format":"amg.message.v1","target":"feishu_123","mode":"update","message_id":null,"card":{"schema":"2.0"}}`,
				`{"format":"amg.message.v1","target":"feishu_123","mode":"update","message_id":"om_123","card":null}`,
				`{"format":"amg.message.v1","target":"feishu_123","mode":"update","message_id":"om_123","card_spec":null}`,
				`{"format":"amg.message.v1","target":"feishu_123","card_spec":{"summary":"bad","status":"ready"}}`,
				`{"format":"amg.message.v1","target":"feishu_123","mode":"send","message_id":"om_123","content":"hi"}`,
				`{"format":"amg.message.v1","target":"feishu_123","mode":"reply","reply_to_event_id":"evt_1","message_id":"om_123","content":"hi"}`,
			},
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
		{
			tool: "amg_agent_claim",
			accepts: []string{
				`{"name":"factory-io-mono.luna"}`,
				`{"name":"factory-io-mono.luna","migrate_subscriptions":true}`,
				`{"name":"factory-io-mono.luna","migrate_subscriptions":false}`,
			},
			rejects: []string{
				`{}`,
				`{"name":"factory-io-mono.luna","migrate_subscriptions":"yes"}`,
				`{"name":"factory-io-mono.luna","extra":1}`,
			},
		},
		{
			tool: "amg_resource_bind",
			accepts: []string{
				`{"app_id":"lark","resource_id":"feishu_1"}`,
			},
			rejects: []string{
				`{}`,
				`{"app_id":"lark"}`,
				`{"resource_id":"feishu_1"}`,
				`{"app_id":"lark","resource_id":"feishu_1","owner_id":"luna"}`,
			},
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
		{"in-session with budget", `{"app":"github","launch-budget":{"limit":2,"window":"1h"}}`, "only valid with mode=new-session"},
		{"null budget", `{"app":"github","mode":"new-session","new-session-setup":{"instruction":"x"},"launch-budget":null}`, "must be a JSON object"},
		{"negative budget limit", `{"app":"github","mode":"new-session","new-session-setup":{"instruction":"x"},"launch-budget":{"limit":-1,"window":"1h"}}`, "limit must be at least 1"},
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

// TestCallSubscribeAdoptsAppDeliveryDefaults verifies an omitted mode and an
// explicit-null enable-notify fall through to the App's declared delivery
// defaults instead of being pre-folded into in-session and false.
func TestCallSubscribeAdoptsAppDeliveryDefaults(t *testing.T) {
	ctx := context.Background()
	catalog := catalogFixture()
	catalog.apps = append(catalog.apps, model.App{
		ID: "alerts", Name: "Alerts", Enabled: true, EventTypes: []string{"alert.created"},
		Delivery: model.AppDelivery{
			Modes:         []string{model.SubscriptionModeInSession, model.SubscriptionModeNewSession},
			DefaultMode:   model.SubscriptionModeNewSession,
			DefaultNotify: true,
		},
		Fields: []model.Field{
			{Path: "type", Type: "string", Enum: []json.RawMessage{json.RawMessage(`"alert.created"`)}},
		},
	})
	tools, _, session := newToolEnvWith(t, catalog)

	// An omitted mode inherits the new-session default, so it carries the same
	// requirements as an explicit mode=new-session.
	created, err := tools.Call(ctx, session.ID, "amg_subscribe", json.RawMessage(`{"app":"alerts","new-session-setup":{"instruction":"watch it"}}`))
	if err != nil {
		t.Fatalf("expected an omitted mode to inherit the App default, got %v", err)
	}
	if record := created.(model.Subscription); record.Mode != model.SubscriptionModeNewSession || record.NewSessionSetup.Instruction != "watch it" {
		t.Fatalf("expected a new-session record from the App default, got %+v", record)
	}
	if _, err := tools.Call(ctx, session.ID, "amg_subscribe", json.RawMessage(`{"app":"alerts"}`)); err == nil || !strings.Contains(err.Error(), "requires new-session-setup") {
		t.Fatalf("expected the new-session default to demand its setup, got %v", err)
	}

	// An explicit null carries no preference: the App's declared default
	// notification applies, while an explicit false stays off.
	notified, err := tools.Call(ctx, session.ID, "amg_subscribe", json.RawMessage(`{"app":"alerts","mode":"in-session","enable-notify":null}`))
	if err != nil {
		t.Fatalf("expected enable-notify null to be accepted, got %v", err)
	}
	if record := notified.(model.Subscription); !record.EnableNotify {
		t.Fatalf("expected null enable-notify to take the App default true, got %+v", record)
	}
	silent, err := tools.Call(ctx, session.ID, "amg_subscribe", json.RawMessage(`{"app":"alerts","mode":"in-session","enable-notify":false}`))
	if err != nil {
		t.Fatalf("expected enable-notify false to be accepted, got %v", err)
	}
	if record := silent.(model.Subscription); record.EnableNotify {
		t.Fatalf("expected an explicit false to stay off, got %+v", record)
	}
}

// TestSubscribeSchemaAgreesWithCallOnDeliveryDefaults holds the published schema to
// the call path: an omitted mode follows the App's declared default in both, so a
// new-session default accepts the setup an in-session default refuses, an explicit
// mode overrides the default, and a null enable-notify is a value both accept. Each
// row states one expectation and both surfaces are checked against it, so the schema
// cannot drift from the call again.
func TestSubscribeSchemaAgreesWithCallOnDeliveryDefaults(t *testing.T) {
	ctx := context.Background()
	catalog := catalogFixture()
	catalog.apps = append(catalog.apps, model.App{
		ID: "alerts", Name: "Alerts", Enabled: true, EventTypes: []string{"alert.created"},
		Delivery: model.AppDelivery{
			Modes:         []string{model.SubscriptionModeInSession, model.SubscriptionModeNewSession},
			DefaultMode:   model.SubscriptionModeNewSession,
			DefaultNotify: true,
		},
		Fields: []model.Field{
			{Path: "type", Type: "string", Enum: []json.RawMessage{json.RawMessage(`"alert.created"`)}},
		},
	})
	schema := compileTool(t, Definitions(catalog), "amg_subscribe")
	tools, _, session := newToolEnvWith(t, catalog)

	for _, tc := range []struct {
		name   string
		args   string
		accept bool
	}{
		{"new-session default takes an omitted mode with setup", `{"app":"alerts","new-session-setup":{"instruction":"watch it"}}`, true},
		{"new-session default refuses an omitted mode without setup", `{"app":"alerts"}`, false},
		{"new-session default refuses channel with the omitted mode", `{"app":"alerts","new-session-setup":{"instruction":"watch it"},"channel":"ci"}`, false},
		{"in-session default refuses an omitted mode with setup", `{"app":"github","new-session-setup":{"instruction":"x"}}`, false},
		{"in-session default takes an omitted mode without setup", `{"app":"github"}`, true},
		{"explicit in-session overrides the new-session default", `{"app":"alerts","mode":"in-session"}`, true},
		{"explicit in-session still refuses setup", `{"app":"alerts","mode":"in-session","new-session-setup":{"instruction":"x"}}`, false},
		{"explicit new-session overrides the in-session default", `{"app":"github","mode":"new-session","new-session-setup":{"instruction":"x"}}`, true},
		{"explicit new-session still demands its setup", `{"app":"alerts","mode":"new-session"}`, false},
		{"a mode outside the App declaration is refused", `{"app":"linear","mode":"new-session","new-session-setup":{"instruction":"x"}}`, false},
		{"null enable-notify is accepted", `{"app":"alerts","mode":"in-session","enable-notify":null}`, true},
		{"false enable-notify is accepted", `{"app":"alerts","mode":"in-session","enable-notify":false}`, true},
		{"a non-boolean enable-notify is refused", `{"app":"alerts","mode":"in-session","enable-notify":"yes"}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			schemaErr := schema.validate(t, tc.args)
			created, callErr := tools.Call(ctx, session.ID, "amg_subscribe", json.RawMessage(tc.args))
			if tc.accept {
				if schemaErr != nil {
					t.Fatalf("the published schema must accept %s, got %v", tc.args, schemaErr)
				}
				if callErr != nil {
					t.Fatalf("the call must accept %s, got %v", tc.args, callErr)
				}
				return
			}
			if schemaErr == nil {
				t.Fatalf("the published schema must reject %s, but it accepted it", tc.args)
			}
			if callErr == nil {
				t.Fatalf("the call must reject %s, but it returned %+v", tc.args, created)
			}
		})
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

func TestAmgSendFiveParamsAndStrictRejections(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-send-test-*")
	if err != nil {
		t.Fatalf("mkdir temp: %v", err)
	}
	t.Cleanup(func() { os.RemoveAll(tmpDir) })

	ctx := context.Background()
	reg, err := plugin.New(ctx, plugin.Options{DataDir: tmpDir})
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}
	t.Cleanup(func() { reg.Close() })

	svc, err := core.New(ctx, core.Options{DataDir: tmpDir, Catalog: reg, AppAuthorizer: reg, MessageComposer: reg})
	if err != nil {
		t.Fatalf("new core: %v", err)
	}
	reg.Activate(svc)
	t.Cleanup(func() { svc.Close() })

	session, err := svc.RegisterSession(ctx, model.Subscriber{
		ID: "sess_sender", Title: "Sender", Harness: "omp", Workspace: "/tmp/ws",
	})
	if err != nil {
		t.Fatalf("register session: %v", err)
	}
	_, err = svc.RegisterSession(ctx, model.Subscriber{
		ID: "sess_receiver", Title: "Receiver", Harness: "omp", Workspace: "/tmp/ws",
	})
	if err != nil {
		t.Fatalf("register receiver session: %v", err)
	}

	tools := &Tools{Core: svc, Catalog: reg}

	// 1. Strict rejection: unknown arguments, invalid shapes, and the removed
	// agent_message targets (a bare session id and a channel broadcast) are all
	// refused instead of being reinterpreted.
	for _, rejected := range []struct {
		name string
		body string
	}{
		{"reject app", `{"format":"amg.message.v1","target":"session.sess_receiver","content":"hi","app":"inbox"}`},
		{"reject channel", `{"format":"amg.message.v1","target":"session.sess_receiver","content":"hi","channel":"ops"}`},
		{"reject dedup_key", `{"format":"amg.message.v1","target":"session.sess_receiver","content":"hi","dedup_key":"k1"}`},
		{"reject mentions", `{"format":"amg.message.v1","target":"session.sess_receiver","content":"hi","mentions":["sess_2"]}`},
		{"reject from", `{"format":"amg.message.v1","target":"session.sess_receiver","content":"hi","from":"spoofed"}`},
		{"reject wrong format", `{"format":"unknown","target":"session.sess_receiver","content":"hi"}`},
		{"reject missing target", `{"format":"amg.message.v1","content":"hi"}`},
		{"reject null data", `{"format":"amg.message.v1","target":"session.sess_receiver","content":"hi","data":null}`},
		{"reject array data", `{"format":"amg.message.v1","target":"session.sess_receiver","content":"hi","data":[1,2]}`},
		{"reject scalar data", `{"format":"amg.message.v1","target":"session.sess_receiver","content":"hi","data":"string"}`},
		{"reject bare session target", `{"format":"amg.message.v1","target":"sess_receiver","content":"hi"}`},
		{"reject channel broadcast", `{"format":"amg.message.v1","target":"channel:ops","content":"hi"}`},
		{"reject empty channel broadcast", `{"format":"amg.message.v1","target":"channel:","content":"hi"}`},
		{"reject unknown default address", `{"format":"amg.message.v1","target":"session.sess_nonexistent","content":"hi"}`},
		{"reject null content", `{"format":"amg.message.v1","target":"session.sess_receiver","content":null}`},
		{"reject non-string title", `{"format":"amg.message.v1","target":"session.sess_receiver","title":123,"content":"hi"}`},
	} {
		_, err := tools.Call(ctx, session.ID, "amg_send", json.RawMessage(rejected.body))
		if err == nil {
			t.Fatalf("%s: expected rejection, but call succeeded", rejected.name)
		}
	}

	// 2. Successful one-way send to a named Inbox with the five parameters and
	// arbitrary business data (large integer > 2^53 kept).
	// The Inbox belongs to the reading profile: its token and its bound tuple are
	// the receiver's, which is what makes the retained read authorized. The sender
	// keeps address-based one-way publication.
	created, err := tools.Call(ctx, "sess_receiver", "amg_inbox_create", json.RawMessage(`{"name":"send-target"}`))
	if err != nil {
		t.Fatalf("create named inbox: %v", err)
	}
	inbox := created.(map[string]any)["inbox"].(model.AppResource)
	inboxToken := created.(map[string]any)["token"].(string)
	readerCtx := model.WithAccessContext(ctx, model.AccessContext{SessionID: "sess_receiver", Token: inboxToken})
	if _, err := tools.Call(readerCtx, "sess_receiver", "amg_subscribe", json.RawMessage(`{"app":"inbox","channel":"`+inbox.Channel+`"}`)); err != nil {
		t.Fatalf("subscribe receiver to named Inbox: %v", err)
	}
	largeID := "9007199254740993"
	payload := `{"format":"amg.message.v1","target":"` + inbox.ID + `","title":"Review Architecture","content":"Please review","data":{"order_id":` + largeID + `,"from":"biz_label","target":"biz_target","nested":{"flag":true,"value":null}}}`
	res, err := tools.Call(ctx, session.ID, "amg_send", json.RawMessage(payload))
	if err != nil {
		t.Fatalf("expected amg_send to succeed: %v", err)
	}
	// The Inbox is a protected App, so a sender without its credential learns
	// only the admission facts of the stored event, never its summary or data.
	admission, ok := res.(map[string]any)
	if !ok {
		t.Fatalf("expected admission facts for a protected App, got %#v", res)
	}
	eventID, _ := admission["id"].(string)
	if admission["app_id"] != "inbox" || admission["type"] != "inbox.message" || admission["channel"] != inbox.Channel {
		t.Errorf("unexpected admission facts: %+v", admission)
	}
	if admission["reply_to"] != "" {
		t.Errorf("a named Inbox send must carry no reply_to, got %v", admission["reply_to"])
	}

	// The receiver reads the stored event through the Inbox token path.
	detail, err := svc.Detail(readerCtx, "sess_receiver", eventID, false)
	if err != nil {
		t.Fatalf("read stored event as receiver: %v", err)
	}
	ev := detail.Event
	if ev.AppID != "inbox" || ev.Type != "inbox.message" || ev.Channel != inbox.Channel {
		t.Errorf("unexpected event headers: %+v", ev)
	}
	if ev.ReplyTo != "" {
		t.Errorf("a named Inbox event must carry no reply_to, got %q", ev.ReplyTo)
	}
	if ev.Summary.Title != "Review Architecture" || ev.Summary.Body != "Please review" {
		t.Errorf("unexpected summary: %+v", ev.Summary)
	}
	var env plugin.InboxMessageEnvelope
	if err := json.Unmarshal(ev.Data, &env); err != nil {
		t.Fatalf("unmarshal InboxMessageEnvelope: %v", err)
	}
	if env.Format != "amg.message.v1" {
		t.Errorf("expected format amg.message.v1, got %s", env.Format)
	}
	if env.From != session.ID {
		t.Errorf("expected immutable from %q, got %q", session.ID, env.From)
	}
	if env.InboxID != inbox.ID {
		t.Errorf("expected inbox_id %q, got %q", "session.sess_receiver", env.InboxID)
	}
	if !strings.Contains(string(env.Message.Data), largeID) {
		t.Errorf("expected large integer %s preserved in message data: %s", largeID, string(env.Message.Data))
	}

	// 2b. Explicit null title is accepted and defaults to the address label.
	nullTitlePayload := `{"format":"amg.message.v1","target":"` + inbox.ID + `","title":null,"content":"Null title test"}`
	resNullTitle, err := tools.Call(ctx, session.ID, "amg_send", json.RawMessage(nullTitlePayload))
	if err != nil {
		t.Fatalf("expected amg_send with title:null to succeed: %v", err)
	}
	nullTitleID, _ := resNullTitle.(map[string]any)["id"].(string)
	nullTitleDetail, err := svc.Detail(readerCtx, "sess_receiver", nullTitleID, false)
	if err != nil {
		t.Fatalf("read null-title event as receiver: %v", err)
	}
	if nullTitleDetail.Event.Summary.Title != "send-target" {
		t.Errorf("expected default title send-target, got %q", nullTitleDetail.Event.Summary.Title)
	}

	// 2c. Huge number (exceeding float64) in data must still route cleanly.
	hugeNumPayload := `{"format":"amg.message.v1","target":"` + inbox.ID + `","content":"Huge num test","data":{"huge":1e400}}`
	if _, err := tools.Call(ctx, session.ID, "amg_send", json.RawMessage(hugeNumPayload)); err != nil {
		t.Fatalf("expected amg_send with huge number in data to succeed: %v", err)
	}
	apps, err := svc.Apps(readerCtx, "sess_receiver")
	if err != nil {
		t.Fatalf("apps badges: %v", err)
	}
	foundUnread := false
	for _, b := range apps {
		if b.App.ID == "inbox" && b.UnreadCount > 0 {
			foundUnread = true
			break
		}
	}
	if !foundUnread {
		t.Errorf("expected sess_receiver to have unread inbox events, routing failed: %+v", apps)
	}

	// 4. OperationID Deduplication.
	opCtx := model.WithOperationID(ctx, "req-123")
	dupMsg := `{"format":"amg.message.v1","target":"` + inbox.ID + `","content":"Deduplicated"}`
	admittedID := func(res any) string {
		facts, _ := res.(map[string]any)
		id, _ := facts["id"].(string)
		return id
	}
	ev1, err := tools.Call(opCtx, session.ID, "amg_send", json.RawMessage(dupMsg))
	if err != nil {
		t.Fatalf("first send with opID: %v", err)
	}
	ev2, err := tools.Call(opCtx, session.ID, "amg_send", json.RawMessage(dupMsg))
	if err != nil {
		t.Fatalf("second send with opID: %v", err)
	}
	if admittedID(ev1) == "" || admittedID(ev1) != admittedID(ev2) {
		t.Errorf("expected deduplication to return identical event ID, got %q vs %q", admittedID(ev1), admittedID(ev2))
	}

	// Non-deduplicated (without operation ID): two sends create distinct events
	noOp1, err := tools.Call(ctx, session.ID, "amg_send", json.RawMessage(dupMsg))
	if err != nil {
		t.Fatalf("noOp1 send: %v", err)
	}
	noOp2, err := tools.Call(ctx, session.ID, "amg_send", json.RawMessage(dupMsg))
	if err != nil {
		t.Fatalf("noOp2 send: %v", err)
	}
	if admittedID(noOp1) == admittedID(noOp2) {
		t.Errorf("expected non-opID sends to produce distinct events, got same ID %s", admittedID(noOp1))
	}
}

func TestMCPInstructionsConfigured(t *testing.T) {
	catalog := catalogFixture()
	call := func(context.Context, *mcp.CallToolRequest, string, json.RawMessage) (any, error) { return nil, nil }
	server, err := NewMCP(call, catalog)
	if err != nil {
		t.Fatalf("NewMCP: %v", err)
	}
	if server == nil {
		t.Fatal("expected server not nil")
	}
	if DefaultMCPInstructions == "" || !strings.Contains(DefaultMCPInstructions, "amg_open") {
		t.Errorf("expected DefaultMCPInstructions to mention amg_open, got %s", DefaultMCPInstructions)
	}
}

func newRegistry(t *testing.T) *plugin.Registry {
	t.Helper()
	reg, err := plugin.New(context.Background(), plugin.Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}
	t.Cleanup(func() { _ = reg.Close() })
	return reg
}

// TestRetiredAppsAreReadOnlyArchive pins the retired-App boundary: the removed
// agent_message and webhook ids accept no normalization, publication or
// subscription any more, while their stored facts stay readable.
func TestRetiredAppsAreReadOnlyArchive(t *testing.T) {
	reg := newRegistry(t)
	ctx := context.Background()

	rawEv := model.Event{
		AppID:   "agent_message",
		Type:    "direct",
		Channel: "direct",
		Data:    json.RawMessage(`{"format":"amg.message.v1","from":"spoofed_agent","message":{"content":"hello","data":{}}}`),
		Source:  model.Source{Platform: "external", Verified: false},
	}
	if _, err := reg.Normalize("agent_message", rawEv); err == nil {
		t.Fatal("expected normalization of a retired App to be refused")
	}
	for _, appID := range []string{"agent_message", "webhook"} {
		for _, op := range []string{"publish", "subscribe"} {
			if _, err := reg.AuthorizeApp(ctx, model.AppAccessRequest{App: appID, Operation: op}); err == nil {
				t.Errorf("expected %s on retired app %s to be refused", op, appID)
			}
		}
		if _, err := reg.AuthorizeApp(ctx, model.AppAccessRequest{App: appID, Operation: "read"}); err != nil {
			t.Errorf("expected read on retired app %s to be authorized: %v", appID, err)
		}
	}
	if _, err := reg.AuthorizeApp(ctx, model.AppAccessRequest{App: model.HistoricalAppID, Operation: "read"}); err != nil {
		t.Errorf("expected read on the historical archive to be authorized: %v", err)
	}
	if _, err := reg.AuthorizeApp(ctx, model.AppAccessRequest{App: model.HistoricalAppID, Operation: "publish"}); err == nil {
		t.Error("expected publication into the historical archive to be refused")
	}
}

func TestRawInboxExternalNullArrayDataRejected(t *testing.T) {
	reg := newRegistry(t)
	inst, _, err := reg.Inbox().CreateInbox("Test Inbox", model.NewSessionProfile("test_owner", "omp", "/tmp/w"), "sess_creator")
	if err != nil {
		t.Fatalf("CreateInbox: %v", err)
	}

	for _, tc := range []struct {
		name string
		data string
	}{
		{"explicit null data", `{"format":"amg.message.v1","inbox_id":"` + inst.ID + `","message":{"content":"c","data":null}}`},
		{"array data", `{"format":"amg.message.v1","inbox_id":"` + inst.ID + `","message":{"content":"c","data":[1,2]}}`},
		{"scalar data", `{"format":"amg.message.v1","inbox_id":"` + inst.ID + `","message":{"content":"c","data":"hello"}}`},
	} {
		rawEv := model.Event{
			AppID:   "inbox",
			Type:    "inbox.message",
			Channel: inst.Channel,
			Data:    json.RawMessage(tc.data),
			Source: model.Source{
				Platform: "external",
				Verified: false,
			},
		}
		_, err := reg.Normalize("inbox", rawEv)
		if err == nil {
			t.Fatalf("%s: expected rejection for invalid message.data", tc.name)
		}
	}
}

func TestRawMessageContentNullRejectedEmptyAllowed(t *testing.T) {
	reg := newRegistry(t)

	// The message-shape validations below belong to the Inbox App; the removed
	// agent_message App no longer normalizes anything.
	inst, _, err := reg.Inbox().CreateInbox("Testing Inbox", model.NewSessionProfile("test_owner", "omp", "/tmp/w"), "sess_creator")
	if err != nil {
		t.Fatalf("CreateInbox: %v", err)
	}

	// 1. null content must be rejected
	nullContentInbox := model.Event{
		AppID:   "inbox",
		Type:    "inbox.message",
		Channel: inst.Channel,
		Data:    json.RawMessage(`{"format":"amg.message.v1","inbox_id":"` + inst.ID + `","message":{"content":null,"data":{}}}`),
		Source:  model.Source{Platform: "external", Verified: false},
	}
	if _, err := reg.Normalize("inbox", nullContentInbox); err == nil || !strings.Contains(err.Error(), "content must be a string") {
		t.Fatalf("expected inbox with content:null to be rejected with string error, got: %v", err)
	}

	// 2. empty string content must be legal and accepted
	emptyContentInbox := model.Event{
		AppID:   "inbox",
		Type:    "inbox.message",
		Channel: inst.Channel,
		Data:    json.RawMessage(`{"format":"amg.message.v1","inbox_id":"` + inst.ID + `","message":{"content":"","data":{}}}`),
		Source:  model.Source{Platform: "external", Verified: false},
	}
	normInbox, err := reg.Normalize("inbox", emptyContentInbox)
	if err != nil {
		t.Fatalf("expected inbox with content:\"\" to be accepted, got error: %v", err)
	}
	if normInbox.Summary.Body != "" {
		t.Errorf("expected empty body summary, got: %q", normInbox.Summary.Body)
	}

	// 3. explicit null title must be accepted (defaults to instance name)
	nullTitleInbox := model.Event{
		AppID:   "inbox",
		Type:    "inbox.message",
		Channel: inst.Channel,
		Data:    json.RawMessage(`{"format":"amg.message.v1","inbox_id":"` + inst.ID + `","message":{"title":null,"content":"inbox content","data":{}}}`),
		Source:  model.Source{Platform: "external", Verified: false},
	}
	normTitleInbox, err := reg.Normalize("inbox", nullTitleInbox)
	if err != nil {
		t.Fatalf("expected inbox with title:null to be accepted, got error: %v", err)
	}
	if normTitleInbox.Summary.Title != inst.Name {
		t.Errorf("expected title to default to %q, got %q", inst.Name, normTitleInbox.Summary.Title)
	}

	// 4. non-string non-null title must be rejected
	invalidTitleInbox := model.Event{
		AppID:   "inbox",
		Type:    "inbox.message",
		Channel: inst.Channel,
		Data:    json.RawMessage(`{"format":"amg.message.v1","inbox_id":"` + inst.ID + `","message":{"title":123,"content":"inbox content","data":{}}}`),
		Source:  model.Source{Platform: "external", Verified: false},
	}
	if _, err := reg.Normalize("inbox", invalidTitleInbox); err == nil || !strings.Contains(err.Error(), "title must be a string") {
		t.Fatalf("expected inbox with title:123 to be rejected, got: %v", err)
	}

	// 5. case-variant alias keys in inbox must be rejected (F1/F2 regression)
	for _, testCase := range []struct {
		name  string
		appID string
		data  string
	}{
		{"inbox case-variant Message nil panic trigger", "inbox", `{"format":"amg.message.v1","inbox_id":"` + inst.ID + `","message":{"content":"ok","data":{}},"Message":null}`},
		{"inbox case-variant From", "inbox", `{"format":"amg.message.v1","inbox_id":"` + inst.ID + `","message":{"content":"ok","data":{}},"From":"spoofed"}`},
		{"inbox case-variant Inbox_id", "inbox", `{"format":"amg.message.v1","Inbox_id":"` + inst.ID + `","message":{"content":"ok","data":{}}}`},
	} {
		ev := model.Event{
			AppID:   testCase.appID,
			Channel: "direct",
			Data:    json.RawMessage(testCase.data),
			Source:  model.Source{Platform: "external", Verified: false},
		}
		if testCase.appID == "inbox" {
			ev.Channel = inst.Channel
		}
		if _, err := reg.Normalize(testCase.appID, ev); err == nil {
			t.Fatalf("%s: expected rejection of case-variant alias key, but Normalize succeeded", testCase.name)
		}
	}
}

func TestMCPSessionBindingLifecycleRegressions(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()

	reg, err := plugin.New(ctx, plugin.Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("failed to create plugin registry: %v", err)
	}
	t.Cleanup(func() { _ = reg.Close() })

	runtimes, err := runtime.NewDirectory(runtime.Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("failed to create the runtime directory: %v", err)
	}
	t.Cleanup(func() { runtimes.Close() })
	reg.SetRuntimeOwner(runtimes)

	svc, err := core.New(ctx, core.Options{
		DataDir:         dataDir,
		Catalog:         reg,
		AppAuthorizer:   reg,
		MessageComposer: reg,
		Runtimes:        runtimes,
	})
	if err != nil {
		t.Fatalf("failed to create core service: %v", err)
	}
	t.Cleanup(func() { _ = svc.Close() })

	validSess, err := svc.RegisterSession(ctx, model.Subscriber{
		ID:        "sess_mcp_valid",
		Kind:      "session",
		Title:     "Valid Session",
		Harness:   "omp",
		Workspace: "/tmp/ws",
	})
	if err != nil {
		t.Fatalf("failed to register valid session: %v", err)
	}

	server, err := New(svc, reg)
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}
	ts := httptest.NewServer(server.Handler())
	t.Cleanup(ts.Close)

	client := ts.Client()

	sendMCP := func(body string, mcpSessionID, xamgSessionID string) (*http.Response, map[string]any, error) {
		req, err := http.NewRequest(http.MethodPost, ts.URL+"/mcp", strings.NewReader(body))
		if err != nil {
			return nil, nil, err
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")
		if mcpSessionID != "" {
			req.Header.Set("Mcp-Session-Id", mcpSessionID)
		}
		if xamgSessionID != "" {
			req.Header.Set("X-AMG-Session-ID", xamgSessionID)
		}
		resp, err := client.Do(req)
		if err != nil {
			return nil, nil, err
		}
		defer resp.Body.Close()
		var res map[string]any
		b, err := io.ReadAll(resp.Body)
		if err != nil {
			return resp, nil, err
		}
		if len(b) > 0 {
			if err := json.Unmarshal(b, &res); err != nil {
				return resp, nil, fmt.Errorf("invalid json response (%s): %w", string(b), err)
			}
		}
		return resp, res, nil
	}

	// 1. Initialize MCP transport session
	initReq := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"test-client","version":"1.0"}}}`
	resp, initRes, err := sendMCP(initReq, "", "")
	if err != nil {
		t.Fatalf("initialize failed: %v", err)
	}
	mcpSessionID := resp.Header.Get("Mcp-Session-Id")
	if mcpSessionID == "" {
		t.Fatalf("expected Mcp-Session-Id header in initialize response")
	}
	if initRes["error"] != nil {
		t.Fatalf("initialize returned error: %v", initRes["error"])
	}

	// 2. Initialized notification
	_, _, err = sendMCP(`{"jsonrpc":"2.0","method":"notifications/initialized"}`, mcpSessionID, "")
	if err != nil {
		t.Fatalf("notifications/initialized failed: %v", err)
	}

	// 3. First tool call with UNKNOWN X-AMG-Session-ID: must fail with unknown session and NOT poison/bind mcpSessions
	toolCallUnknown := `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"amg_apps","arguments":{}}}`
	_, resUnknown, err := sendMCP(toolCallUnknown, mcpSessionID, "sess_unknown_ghost")
	if err != nil {
		t.Fatalf("call with unknown session failed transport: %v", err)
	}
	var failedWithUnknown bool
	if errObj, ok := resUnknown["error"].(map[string]any); ok {
		msg, _ := errObj["message"].(string)
		if strings.Contains(msg, "unknown AMG Session ID") {
			failedWithUnknown = true
		}
	} else if resObj, ok := resUnknown["result"].(map[string]any); ok {
		if isErr, _ := resObj["isError"].(bool); isErr {
			failedWithUnknown = true
		}
	}
	if !failedWithUnknown {
		t.Fatalf("expected call with unknown session to fail with unknown AMG Session ID, got: %v", resUnknown)
	}

	// 4. Same MCP session, now sending VALID X-AMG-Session-ID: must succeed and bind
	toolCallValid := `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"amg_apps","arguments":{}}}`
	_, resValid, err := sendMCP(toolCallValid, mcpSessionID, validSess.ID)
	if err != nil {
		t.Fatalf("call with valid session failed transport: %v", err)
	}
	if resValid["error"] != nil {
		t.Fatalf("expected success with valid session, got error: %v", resValid["error"])
	}
	resObj, ok := resValid["result"].(map[string]any)
	if !ok || resObj["isError"] == true {
		t.Fatalf("expected successful tool call, got: %v", resValid)
	}

	// 5. Same MCP session, now attempting to CHANGE X-AMG-Session-ID: must be rejected
	toolCallChange := `{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"amg_apps","arguments":{}}}`
	_, resChange, err := sendMCP(toolCallChange, mcpSessionID, "sess_different_id")
	if err != nil {
		t.Fatalf("call with changed session failed transport: %v", err)
	}
	var changeRejected bool
	if errObj, ok := resChange["error"].(map[string]any); ok {
		msg, _ := errObj["message"].(string)
		if strings.Contains(msg, "cannot change X-AMG-Session-ID on an existing MCP connection") {
			changeRejected = true
		}
	} else if resObj, ok := resChange["result"].(map[string]any); ok {
		if content, ok := resObj["content"].([]any); ok && len(content) > 0 {
			if txtMap, ok := content[0].(map[string]any); ok {
				if strings.Contains(fmt.Sprint(txtMap["text"]), "cannot change X-AMG-Session-ID on an existing MCP connection") {
					changeRejected = true
				}
			}
		}
	}
	if !changeRejected {
		t.Fatalf("expected changing session ID on existing connection to be rejected, got: %v", resChange)
	}

	// 6. Same MCP session, omitting X-AMG-Session-ID header: must succeed using bound identity
	toolCallNoHeader := `{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"amg_apps","arguments":{}}}`
	_, resNoHeader, err := sendMCP(toolCallNoHeader, mcpSessionID, "")
	if err != nil {
		t.Fatalf("call without session header failed transport: %v", err)
	}
	if resNoHeader["error"] != nil {
		t.Fatalf("expected success with bound identity, got error: %v", resNoHeader["error"])
	}
	resNoHeaderObj, ok := resNoHeader["result"].(map[string]any)
	if !ok || resNoHeaderObj["isError"] == true {
		t.Fatalf("expected successful tool call using bound identity, got: %v", resNoHeader)
	}

	// 7. Tool call with valid session where tool arguments fail: session identity must still be bound
	initReq2 := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"test-client-2","version":"1.0"}}}`
	resp2, _, err := sendMCP(initReq2, "", "")
	if err != nil {
		t.Fatalf("initialize 2 failed: %v", err)
	}
	mcpSessionID2 := resp2.Header.Get("Mcp-Session-Id")
	_, _, _ = sendMCP(`{"jsonrpc":"2.0","method":"notifications/initialized"}`, mcpSessionID2, "")

	// Call amg_send with invalid arguments (missing required parameters)
	toolCallBadArgs := `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"amg_send","arguments":{"format":"amg.message.v1"}}}`
	_, resBadArgs, err := sendMCP(toolCallBadArgs, mcpSessionID2, validSess.ID)
	if err != nil {
		t.Fatalf("call with bad args failed transport: %v", err)
	}
	var argFailed bool
	if resBadArgs["error"] != nil {
		argFailed = true
	} else if resObj, ok := resBadArgs["result"].(map[string]any); ok && resObj["isError"] == true {
		argFailed = true
	}
	if !argFailed {
		t.Fatalf("expected tool argument failure, got: %v", resBadArgs)
	}

	// Because identity was valid, session identity is bound. Next call without header must succeed!
	toolCallFollowUp := `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"amg_apps","arguments":{}}}`
	_, resFollowUp, err := sendMCP(toolCallFollowUp, mcpSessionID2, "")
	if err != nil {
		t.Fatalf("follow up call failed transport: %v", err)
	}
	if resFollowUp["error"] != nil {
		t.Fatalf("expected follow up call to succeed using bound identity, got: %v", resFollowUp)
	}
	resFollowUpObj, ok := resFollowUp["result"].(map[string]any)
	if !ok || resFollowUpObj["isError"] == true {
		t.Fatalf("expected successful follow up tool call, got: %v", resFollowUp)
	}
}

func TestAmgSendExtensionValidation(t *testing.T) {
	ctx := context.Background()
	reg, err := plugin.New(ctx, plugin.Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("create registry: %v", err)
	}
	svc, err := core.New(ctx, core.Options{
		DataDir:         t.TempDir(),
		Catalog:         reg,
		AppAuthorizer:   reg,
		MessageComposer: reg,
	})
	if err != nil {
		t.Fatalf("create core: %v", err)
	}
	t.Cleanup(func() { _ = svc.Close() })

	sess, err := svc.RegisterSession(ctx, model.Subscriber{
		ID: "sess_ext_sender", Title: "Ext Sender", Harness: "omp", Workspace: "/tmp/ws",
	})
	if err != nil {
		t.Fatalf("register session: %v", err)
	}
	tools := &Tools{Core: svc, Catalog: reg}

	created, err := tools.Call(ctx, sess.ID, "amg_inbox_create", json.RawMessage(`{"name":"ext-inbox"}`))
	if err != nil {
		t.Fatalf("create inbox: %v", err)
	}
	inboxID := created.(map[string]any)["inbox"].(model.AppResource).ID

	for _, tc := range []struct {
		name string
		body string
	}{
		{"reply mode missing reply_to_event_id", `{"format":"amg.message.v1","target":"` + inboxID + `","content":"hi","mode":"reply"}`},
		{"send mode with reply_to_event_id", `{"format":"amg.message.v1","target":"` + inboxID + `","content":"hi","mode":"send","reply_to_event_id":"evt_1"}`},
		{"reply_in_thread outside reply mode", `{"format":"amg.message.v1","target":"` + inboxID + `","content":"hi","reply_in_thread":true}`},
		{"render_mode text with card", `{"format":"amg.message.v1","target":"` + inboxID + `","content":"hi","render_mode":"text","card":{"schema":"2.0"}}`},
		{"render_mode text with card_spec", `{"format":"amg.message.v1","target":"` + inboxID + `","content":"hi","render_mode":"text","card_spec":{"summary":"hi"}}`},
		{"card_spec combined with card", `{"format":"amg.message.v1","target":"` + inboxID + `","card_spec":{"summary":"hi"},"card":{"schema":"2.0"}}`},
		{"non-object card", `{"format":"amg.message.v1","target":"` + inboxID + `","content":"hi","card":[1,2]}`},
		{"non-object card_spec", `{"format":"amg.message.v1","target":"` + inboxID + `","card_spec":[1,2]}`},
		{"invalid card string", `{"format":"amg.message.v1","target":"` + inboxID + `","content":"hi","card":"not json"}`},
		{"invalid card_spec string", `{"format":"amg.message.v1","target":"` + inboxID + `","card_spec":"not json"}`},
		{"inbox rejects reply extensions", `{"format":"amg.message.v1","target":"` + inboxID + `","content":"hi","reply_to_event_id":"evt_1"}`},
		{"inbox rejects card extensions", `{"format":"amg.message.v1","target":"` + inboxID + `","content":"hi","render_mode":"card"}`},
		{"inbox rejects card_spec extension", `{"format":"amg.message.v1","target":"` + inboxID + `","card_spec":{"summary":"hi"}}`},
		{"update mode missing message_id", `{"format":"amg.message.v1","target":"` + inboxID + `","mode":"update","card":{"schema":"2.0"}}`},
		{"update mode empty message_id", `{"format":"amg.message.v1","target":"` + inboxID + `","mode":"update","message_id":"  ","card":{"schema":"2.0"}}`},
		{"update mode null message_id", `{"format":"amg.message.v1","target":"` + inboxID + `","mode":"update","message_id":null,"card":{"schema":"2.0"}}`},
		{"update mode missing card and card_spec", `{"format":"amg.message.v1","target":"` + inboxID + `","mode":"update","message_id":"om_1"}`},
		{"update mode content only rejected", `{"format":"amg.message.v1","target":"` + inboxID + `","mode":"update","message_id":"om_1","content":"plain"}`},
		{"update mode null card without card_spec", `{"format":"amg.message.v1","target":"` + inboxID + `","mode":"update","message_id":"om_1","card":null}`},
		{"update mode render_mode text", `{"format":"amg.message.v1","target":"` + inboxID + `","mode":"update","message_id":"om_1","render_mode":"text","content":"hi"}`},
		{"update mode with reply_to_event_id", `{"format":"amg.message.v1","target":"` + inboxID + `","mode":"update","message_id":"om_1","reply_to_event_id":"evt_1","card":{"schema":"2.0"}}`},
		{"send mode with message_id", `{"format":"amg.message.v1","target":"` + inboxID + `","mode":"send","message_id":"om_1","content":"hi"}`},
		{"reply mode with message_id", `{"format":"amg.message.v1","target":"` + inboxID + `","mode":"reply","reply_to_event_id":"evt_1","message_id":"om_1","content":"hi"}`},
		{"inbox rejects update extensions", `{"format":"amg.message.v1","target":"` + inboxID + `","mode":"update","message_id":"om_1","card":{"schema":"2.0"}}`},
		{"inbox rejects inferred update message_id", `{"format":"amg.message.v1","target":"` + inboxID + `","message_id":"om_1","card_spec":{"resolved":"done"}}`},
	} {
		if _, err := tools.Call(ctx, sess.ID, "amg_send", json.RawMessage(tc.body)); err == nil {
			t.Fatalf("%s: expected rejection, got nil", tc.name)
		}
	}
}
