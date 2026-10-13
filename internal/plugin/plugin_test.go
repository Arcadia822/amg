package plugin

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"unicode/utf8"

	"github.com/arcadia/amg/internal/model"
)

func newRegistry(t *testing.T) *Registry {
	t.Helper()
	reg, err := New(context.Background(), Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("New registry: %v", err)
	}
	t.Cleanup(func() { _ = reg.Close() })
	return reg
}

func TestBuiltinAppsCompileWithDerivedCatalog(t *testing.T) {
	reg := newRegistry(t)

	for _, id := range []string{"agent_message", "webhook", "github", "linear"} {
		compiled, ok := reg.Compiled(id)
		if !ok {
			t.Fatalf("missing app %q", id)
		}
		if len(compiled.App.Schema) == 0 {
			t.Errorf("app %q has empty schema", id)
		}
		if len(compiled.App.Fields) == 0 {
			t.Errorf("app %q derived no fields", id)
		}
		if len(compiled.Fields) != len(compiled.App.Fields) {
			t.Errorf("app %q has %d fields but %d validators", id, len(compiled.App.Fields), len(compiled.Fields))
		}
		for _, f := range compiled.App.Fields {
			if len(f.Types) == 0 {
				t.Errorf("app %q field %q derived no Types", id, f.Path)
			}
		}
	}

	gh, _ := reg.Compiled("github")
	fv, ok := gh.Fields["data.repository.full_name"]
	if !ok || len(fv.All) == 0 {
		t.Error("github missing compiled validator for data.repository.full_name")
	}
	if len(gh.App.EventTypes) == 0 {
		t.Error("github derived no event types from schema enum")
	}
}

func TestSchemaMustDeclareDraftExplicitly(t *testing.T) {
	noDialect := model.App{
		ID:     "no-dialect",
		Schema: json.RawMessage(`{"type":"object","properties":{"type":{"type":"string"}}}`),
	}
	if _, err := CompileApp(noDialect); err == nil {
		t.Error("expected missing $schema to be rejected")
	}

	wrongDialect := model.App{
		ID:     "wrong-dialect",
		Schema: json.RawMessage(`{"$schema":"http://json-schema.org/draft-07/schema#","type":"object","properties":{"type":{"type":"string"}}}`),
	}
	if _, err := CompileApp(wrongDialect); err == nil {
		t.Error("expected non-2020-12 dialect to be rejected")
	}

	nullSchema := model.App{ID: "null-schema", Schema: json.RawMessage(`null`)}
	if _, err := CompileApp(nullSchema); err == nil {
		t.Error("expected null schema to be rejected")
	}
}

func TestExternalAppSchemaDerivesCatalog(t *testing.T) {
	reg := newRegistry(t)

	// Manifest app declares only a schema; catalog must be derived from it.
	manifest := map[string]any{
		"id":               "probe",
		"name":             "Probe",
		"version":          "1.0.0",
		"protocol_version": 1,
		"apps": []any{map[string]any{
			"id":   "probe_app",
			"name": "Probe App",
			"schema": map[string]any{
				"$schema": Draft202012,
				"type":    "object",
				"properties": map[string]any{
					"type": map[string]any{"type": "string", "enum": []string{"probe.ping"}},
					"data": map[string]any{
						"type": "object",
						"properties": map[string]any{
							"status": map[string]any{"type": "string", "enum": []string{"ok", "fail"}},
						},
					},
				},
			},
		}},
	}

	path := filepath.Join(t.TempDir(), "plugin.json")
	raw, _ := json.Marshal(manifest)
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatalf("write manifest: %v", err)
	}

	if err := reg.Install(context.Background(), path); err != nil {
		t.Fatalf("Install: %v", err)
	}

	if err := reg.Validate("probe_app", []model.Condition{
		{Path: "data.status", Op: "eq", Value: json.RawMessage(`"ok"`)},
	}); err != nil {
		t.Errorf("expected data.status to be a known field, got: %v", err)
	}

	if err := reg.Validate("probe_app", []model.Condition{
		{Path: "data.status", Op: "eq", Value: json.RawMessage(`"nope"`)},
	}); err == nil {
		t.Error("expected out-of-enum value to be rejected")
	}

	if err := reg.Validate("probe_app", []model.Condition{
		{Path: "data.missing", Op: "eq", Value: json.RawMessage(`"x"`)},
	}); err == nil {
		t.Error("expected unknown field to be rejected")
	}
}

func TestInstallRejectsAppWithoutSchema(t *testing.T) {
	reg := newRegistry(t)

	manifest := map[string]any{
		"id":               "bad",
		"name":             "Bad",
		"version":          "1.0.0",
		"protocol_version": 1,
		"apps":             []any{map[string]any{"id": "bad_app", "name": "Bad App"}},
	}
	path := filepath.Join(t.TempDir(), "plugin.json")
	raw, _ := json.Marshal(manifest)
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatalf("write manifest: %v", err)
	}

	if err := reg.Install(context.Background(), path); err == nil {
		t.Fatal("expected install to reject an app without schema")
	}
}

func TestAppIDCollisionRejected(t *testing.T) {
	reg := newRegistry(t)

	manifest := map[string]any{
		"id":               "collide",
		"name":             "Collide",
		"version":          "1.0.0",
		"protocol_version": 1,
		"apps": []any{map[string]any{
			"id":   "github",
			"name": "Impostor",
			"schema": map[string]any{
				"$schema":    Draft202012,
				"type":       "object",
				"properties": map[string]any{"type": map[string]any{"type": "string"}},
			},
		}},
	}
	path := filepath.Join(t.TempDir(), "plugin.json")
	raw, _ := json.Marshal(manifest)
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatalf("write manifest: %v", err)
	}

	if err := reg.Install(context.Background(), path); err == nil {
		t.Fatal("expected app id collision to be rejected")
	}
}

func TestNullableEnumFieldValidation(t *testing.T) {
	reg := newRegistry(t)

	cases := []struct {
		name    string
		value   string
		wantErr bool
	}{
		{"null allowed by nullable enum", `null`, false},
		{"valid enum value", `"failure"`, false},
		{"wrong type bool", `false`, true},
		{"out of enum string", `"exploded"`, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := reg.Validate("github", []model.Condition{
				{Path: "data.check_run.conclusion", Op: "eq", Value: json.RawMessage(tc.value)},
			})
			if tc.wantErr && err == nil {
				t.Errorf("expected %s to be rejected", tc.value)
			}
			if !tc.wantErr && err != nil {
				t.Errorf("expected %s to pass, got %v", tc.value, err)
			}
		})
	}
}

func TestConditionOperatorAndTypeStrictness(t *testing.T) {
	reg := newRegistry(t)

	if err := reg.Validate("github", []model.Condition{
		{Path: "data.action", Op: "contains", Value: json.RawMessage(`"open"`)},
	}); err == nil {
		t.Error("expected non-eq/in operator to be rejected")
	}

	if err := reg.Validate("github", []model.Condition{
		{Path: "data.action", Op: "in", Value: json.RawMessage(`["opened", 7]`)},
	}); err == nil {
		t.Error("expected mixed-type in array to be rejected")
	}

	if err := reg.Validate("github", []model.Condition{
		{Path: "data.action", Op: "in", Value: json.RawMessage(`["opened","closed"]`)},
	}); err != nil {
		t.Errorf("expected valid enum in array to pass, got %v", err)
	}

	if err := reg.Validate("github", []model.Condition{
		{Path: "data.action", Op: "eq", Value: json.RawMessage(`7`)},
	}); err == nil {
		t.Error("expected number for a string field to be rejected")
	}
}

func TestValidateEventEnforcesTypeEnum(t *testing.T) {
	reg := newRegistry(t)

	good := model.Event{
		ID:    "evt-1",
		AppID: "github",
		Type:  "pull_request.opened",
		Data:  json.RawMessage(`{"action":"opened"}`),
	}
	if err := reg.ValidateEvent("github", good); err != nil {
		t.Errorf("expected valid event to pass, got %v", err)
	}

	bad := model.Event{
		ID:    "evt-2",
		AppID: "github",
		Type:  "not_a_github_type",
		Data:  json.RawMessage(`{"action":"opened"}`),
	}
	if err := reg.ValidateEvent("github", bad); err == nil {
		t.Error("expected event type outside the schema enum to be rejected")
	}
}

func TestTemplateExpansion(t *testing.T) {
	reg := newRegistry(t)

	conditions, err := reg.ExpandTemplate("linear", "issue_created", map[string]json.RawMessage{
		"data.data.team.key": json.RawMessage(`"TACO"`),
	})
	if err != nil {
		t.Fatalf("ExpandTemplate: %v", err)
	}

	foundTeam := false
	for _, c := range conditions {
		if c.Path == "data.data.team.key" {
			foundTeam = true
			if string(c.Value) != `"TACO"` {
				t.Errorf("expected substituted parameter, got %s", c.Value)
			}
		}
	}
	if !foundTeam {
		t.Error("expected expanded conditions to include the team condition")
	}

	if _, err := reg.ExpandTemplate("linear", "issue_created", map[string]json.RawMessage{}); err == nil {
		t.Error("expected missing parameter to be rejected")
	}

	if _, err := reg.ExpandTemplate("linear", "issue_created", map[string]json.RawMessage{
		"data.data.team.key": json.RawMessage(`"TACO"`),
		"data.data.bogus":    json.RawMessage(`"x"`),
	}); err == nil {
		t.Error("expected unknown parameter to be rejected")
	}

	if _, err := reg.ExpandTemplate("linear", "issue_created", map[string]json.RawMessage{
		"data.data.team.key": json.RawMessage(`123`),
	}); err == nil {
		t.Error("expected wrong parameter type to be rejected")
	}

	if _, err := reg.ExpandTemplate("linear", "missing_template", map[string]json.RawMessage{}); err == nil {
		t.Error("expected unknown template to be rejected")
	}
}

func TestNormalizeRejectsUnknownAndDisabled(t *testing.T) {
	reg := newRegistry(t)
	ctx := context.Background()

	if _, err := reg.Normalize("nope", model.Event{ID: "e"}); err == nil {
		t.Error("expected unknown app normalization to be rejected")
	}
	if _, err := reg.Normalize("webhook", model.Event{ID: "e", Data: json.RawMessage(`{}`)}); err != nil {
		t.Errorf("expected fresh app normalization to succeed, got %v", err)
	}

	if err := reg.SetEnabled(ctx, "webhook", false); err != nil {
		t.Fatalf("disable webhook: %v", err)
	}
	if _, err := reg.Normalize("webhook", model.Event{ID: "e", Data: json.RawMessage(`{}`)}); err == nil {
		t.Error("expected disabled app normalization to be rejected")
	}

	// Historical schema stays readable after disabling.
	compiled, ok := reg.Compiled("webhook")
	if !ok || len(compiled.App.Fields) == 0 {
		t.Error("expected disabled app schema to remain cached for historical reads")
	}
}

func TestConditionMatchingFullEnvelopePaths(t *testing.T) {
	ev := model.Event{
		ID:    "evt-100",
		AppID: "github",
		Type:  "pull_request.opened",
		Data:  json.RawMessage(`{"action":"opened","repository":{"full_name":"arcadia/amg"},"pull_request":{"number":42}}`),
	}

	if !MatchCondition(model.Condition{Path: "type", Op: "eq", Value: json.RawMessage(`"pull_request.opened"`)}, ev) {
		t.Error("expected top-level type to match")
	}
	if !MatchCondition(model.Condition{Path: "data.repository.full_name", Op: "eq", Value: json.RawMessage(`"arcadia/amg"`)}, ev) {
		t.Error("expected nested repository path to match")
	}
	if !MatchCondition(model.Condition{Path: "data.pull_request.number", Op: "in", Value: json.RawMessage(`[40,41,42]`)}, ev) {
		t.Error("expected numeric in to match")
	}
	if MatchCondition(model.Condition{Path: "action", Op: "eq", Value: json.RawMessage(`"opened"`)}, ev) {
		t.Error("expected root-level fallback path to NOT match")
	}
	if MatchCondition(model.Condition{Path: "data.pull_request.missing", Op: "eq", Value: json.RawMessage(`"x"`)}, ev) {
		t.Error("expected missing field to NOT match")
	}
}

func TestRecognizeFallsBackToWebhook(t *testing.T) {
	reg := newRegistry(t)

	ev, err := reg.Recognize(context.Background(), map[string]string{"Content-Type": "application/json"}, json.RawMessage(`{"unknown":true}`))
	if err != nil {
		t.Fatalf("Recognize: %v", err)
	}
	if ev.AppID != "webhook" || ev.Source.Verified {
		t.Errorf("expected unverified webhook fallback, got app=%s verified=%v", ev.AppID, ev.Source.Verified)
	}

	gh, err := reg.Recognize(context.Background(), map[string]string{
		"X-GitHub-Event":    "pull_request",
		"X-GitHub-Delivery": "d-1",
	}, json.RawMessage(`{"action":"opened","repository":{"full_name":"arcadia/amg"},"pull_request":{"number":42,"title":"t"}}`))
	if err != nil {
		t.Fatalf("Recognize github: %v", err)
	}
	if gh.AppID != "github" || gh.Type != "pull_request.opened" || gh.DedupKey != "d-1" {
		t.Errorf("unexpected github event: %+v", gh)
	}
	if gh.MergeKey != "github:pr:arcadia/amg:42" {
		t.Errorf("unexpected merge key %q", gh.MergeKey)
	}
	if utf8.RuneCountInString(gh.Summary.Title) > MaxTitleRunes || utf8.RuneCountInString(gh.Summary.Body) > MaxBodyRunes {
		t.Error("summary exceeded truncation limits")
	}
}

func TestExternalBehaviorPluginRealHTTP(t *testing.T) {
	pluginDir, err := filepath.Abs(filepath.Join("..", "..", "examples", "plugins", "slack_forwarder"))
	if err != nil {
		t.Fatalf("resolve plugin dir: %v", err)
	}

	var (
		mu       sync.Mutex
		received int
		payload  map[string]any
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		received++
		_ = json.Unmarshal(body, &payload)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	behavior := model.BehaviorEvent{
		Point:        "subscription_match",
		SubscriberID: "agent-1",
		BehaviorIDs:  []string{"slack_forward"},
		Event: model.Event{
			ID:      "evt-forward-1",
			AppID:   "github",
			Summary: model.Summary{Title: "CI failed", Body: "check_run"},
		},
	}

	// Phase 1: no endpoint configured -> the behavior must fail loudly.
	t.Setenv("SLACK_WEBHOOK_URL", "")
	regNoEndpoint := newRegistry(t)
	if err := regNoEndpoint.Install(context.Background(), pluginDir); err != nil {
		t.Fatalf("install forwarder: %v", err)
	}
	if err := regNoEndpoint.Dispatch(context.Background(), behavior); err == nil {
		t.Error("expected dispatch without endpoint to fail, not report success")
	}
	mu.Lock()
	got := received
	mu.Unlock()
	if got != 0 {
		t.Fatalf("expected no delivery without endpoint, got %d", got)
	}

	// Phase 2: real endpoint -> real HTTP delivery is captured.
	t.Setenv("SLACK_WEBHOOK_URL", server.URL)
	regWithEndpoint := newRegistry(t)
	if err := regWithEndpoint.Install(context.Background(), pluginDir); err != nil {
		t.Fatalf("install forwarder with endpoint: %v", err)
	}
	if err := regWithEndpoint.Dispatch(context.Background(), behavior); err != nil {
		t.Fatalf("dispatch with endpoint: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if received != 1 {
		t.Fatalf("expected exactly one real HTTP delivery, got %d", received)
	}
	if text, _ := payload["text"].(string); !strings.Contains(text, "CI failed") {
		t.Errorf("forwarded payload missing summary text: %v", payload)
	}
}

func TestDispatchIsolatesUnknownBehavior(t *testing.T) {
	reg := newRegistry(t)
	err := reg.Dispatch(context.Background(), model.BehaviorEvent{
		Point:        "notification",
		SubscriberID: "s",
		BehaviorIDs:  []string{"no_such_behavior"},
		Event:        model.Event{ID: "e"},
	})
	if err != nil {
		t.Errorf("expected unmatched behaviors to be a no-op, got %v", err)
	}
}

func mustCompileApp(t *testing.T, schema string) *CompiledApp {
	t.Helper()
	compiled, err := CompileApp(model.App{ID: "inline", Schema: json.RawMessage(schema)})
	if err != nil {
		t.Fatalf("CompileApp: %v", err)
	}
	return compiled
}

func TestSchemaDerivationNullabilityRefConstraints(t *testing.T) {
	compiled := mustCompileApp(t, `{
	  "$schema": "https://json-schema.org/draft/2020-12/schema",
	  "type": "object",
	  "$defs": { "sha": { "type": "string", "minLength": 7 } },
	  "properties": {
	    "type": { "type": "string", "enum": ["a.b"] },
	    "data": {
	      "type": "object",
	      "properties": {
	        "sha": { "$ref": "#/$defs/sha", "pattern": "^[0-9a-f]+$" },
	        "labels": { "type": "array", "items": { "type": "string" }, "minItems": 2 },
	        "score": { "type": "number", "exclusiveMinimum": 0, "exclusiveMaximum": 10 },
	        "note": { "type": ["string", "null"] }
	      }
	    }
	  }
	}`)

	// Nullable field keeps both types in the catalog view.
	note := findField(t, compiled, "data.note")
	if len(note.Types) != 2 || note.Type != "string" {
		t.Errorf("expected data.note Types [string null] with primary string, got %+v", note)
	}

	// $ref target and sibling constraint both apply.
	if err := compiled.Fields["data.sha"].Validate("abcdef0"); err != nil {
		t.Errorf("expected valid sha to pass, got %v", err)
	}
	if err := compiled.Fields["data.sha"].Validate("abc"); err == nil {
		t.Error("expected short sha to violate $ref minLength")
	}
	if err := compiled.Fields["data.sha"].Validate("ABCDEFG"); err == nil {
		t.Error("expected uppercase sha to violate sibling pattern")
	}

	// items + minItems enforced by the compiled subschema.
	if err := compiled.Fields["data.labels"].Validate([]any{"a", "b"}); err != nil {
		t.Errorf("expected valid labels to pass, got %v", err)
	}
	if err := compiled.Fields["data.labels"].Validate([]any{"a"}); err == nil {
		t.Error("expected minItems violation")
	}
	if err := compiled.Fields["data.labels"].Validate([]any{1, 2}); err == nil {
		t.Error("expected items type violation")
	}

	// Exclusive numeric bounds enforced.
	if err := compiled.Fields["data.score"].Validate(json.Number("5")); err != nil {
		t.Errorf("expected 5 to pass, got %v", err)
	}
	if err := compiled.Fields["data.score"].Validate(json.Number("0")); err == nil {
		t.Error("expected exclusiveMinimum violation at 0")
	}
	if err := compiled.Fields["data.score"].Validate(json.Number("10")); err == nil {
		t.Error("expected exclusiveMaximum violation at 10")
	}
}

func TestSchemaDerivationUnionDisjointTypeBranches(t *testing.T) {
	compiled := mustCompileApp(t, `{
	  "$schema": "https://json-schema.org/draft/2020-12/schema",
	  "type": "object",
	  "properties": {
	    "type": { "type": "string", "enum": ["alpha", "beta"] },
	    "data": {
	      "oneOf": [
	        { "type": "object", "properties": {
	            "type": { "const": "alpha" },
	            "alphaField": { "type": "string" } } },
	        { "type": "object", "properties": {
	            "type": { "const": "beta" },
	            "betaField": { "type": "number" } } }
	      ]
	    }
	  }
	}`)

	alpha := findField(t, compiled, "data.alphaField")
	if alpha.Type != "string" {
		t.Errorf("expected data.alphaField string, got %q", alpha.Type)
	}
	beta := findField(t, compiled, "data.betaField")
	if beta.Type != "number" {
		t.Errorf("expected data.betaField number, got %q", beta.Type)
	}

	// Union validation: value must satisfy at least one branch subschema.
	if err := compiled.Fields["data.alphaField"].Validate("ok"); err != nil {
		t.Errorf("expected string branch to accept, got %v", err)
	}
	if err := compiled.Fields["data.alphaField"].Validate(json.Number("5")); err == nil {
		t.Error("expected string branch to reject a number")
	}
	if err := compiled.Fields["data.betaField"].Validate(json.Number("5")); err != nil {
		t.Errorf("expected number branch to accept, got %v", err)
	}

	// Branch-scoped views are keyed by the discriminated type.
	if _, ok := compiled.BranchFields["alpha"]; !ok {
		t.Error("expected an alpha branch catalog")
	}
	if _, ok := compiled.BranchFields["beta"]; !ok {
		t.Error("expected a beta branch catalog")
	}
	if _, ok := compiled.BranchFields["alpha"]["data.alphaField"]; !ok {
		t.Error("expected alpha branch to own data.alphaField")
	}
}

func TestSchemaRejectsUnsupportedConstructs(t *testing.T) {
	cases := map[string]string{
		"if-then-else": `{
		  "$schema": "https://json-schema.org/draft/2020-12/schema",
		  "type": "object",
		  "properties": { "type": { "type": "string" } },
		  "if": { "type": "object" },
		  "then": { "properties": { "data": { "type": "object" } } }
		}`,
		"recursive-ref": `{
		  "$schema": "https://json-schema.org/draft/2020-12/schema",
		  "type": "object",
		  "$defs": { "node": { "type": "object", "properties": { "child": { "$ref": "#/$defs/node" } } } },
		  "properties": { "type": { "type": "string" }, "data": { "$ref": "#/$defs/node" } }
		}`,
		"nested-union": `{
		  "$schema": "https://json-schema.org/draft/2020-12/schema",
		  "type": "object",
		  "properties": {
		    "type": { "type": "string" },
		    "data": { "oneOf": [
		      { "type": "object", "properties": { "x": { "oneOf": [ { "type": "string" }, { "type": "number" } ] } } }
		    ] }
		  }
		}`,
	}
	for name, schema := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := CompileApp(model.App{ID: "bad", Schema: json.RawMessage(schema)}); err == nil {
				t.Errorf("expected %s to be explicitly rejected", name)
			}
		})
	}
}

func TestSchemaEnumKeepsBigIntegerPrecision(t *testing.T) {
	compiled := mustCompileApp(t, `{
	  "$schema": "https://json-schema.org/draft/2020-12/schema",
	  "type": "object",
	  "properties": {
	    "type": { "type": "string", "enum": ["big"] },
	    "data": {
	      "type": "object",
	      "properties": {
	        "runId": { "type": "number", "enum": [9007199254740993, 9007199254740995] }
	      }
	    }
	  }
	}`)

	runID := findField(t, compiled, "data.runId")
	var found bool
	for _, raw := range runID.Enum {
		if string(bytes.TrimSpace(raw)) == "9007199254740993" {
			found = true
		}
	}
	if !found {
		t.Errorf("expected exact big-integer enum, got %v", runID.Enum)
	}

	if err := compiled.Fields["data.runId"].Validate(json.Number("9007199254740993")); err != nil {
		t.Errorf("expected exact big integer to validate, got %v", err)
	}
	if err := compiled.Fields["data.runId"].Validate(json.Number("9007199254740994")); err == nil {
		t.Error("expected non-enum big integer to be rejected")
	}
}

func findField(t *testing.T, compiled *CompiledApp, path string) model.Field {
	t.Helper()
	for _, f := range compiled.App.Fields {
		if f.Path == path {
			return f
		}
	}
	t.Fatalf("field %q not found in derived catalog", path)
	return model.Field{}
}
