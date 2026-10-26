package plugin

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/arcadia/amg/internal/model"
	"github.com/arcadia/amg/internal/runtime"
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

// newRegistryWithRuntimes builds a registry together with the runtime directory
// it publishes through, in the order serve wires them: the directory loads its
// persisted ownership first, plugins restore, then the owner claims.
func newRegistryWithRuntimes(t *testing.T) (*Registry, *runtime.Directory) {
	t.Helper()
	dataDir := t.TempDir()
	runtimes, err := runtime.NewDirectory(runtime.Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("New runtime directory: %v", err)
	}
	reg, err := New(context.Background(), Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("New registry: %v", err)
	}
	reg.SetRuntimeOwner(runtimes)
	t.Cleanup(func() {
		_ = reg.Close()
		_ = runtimes.Close()
	})
	return reg, runtimes
}

// wireRuntimeDirectory creates the runtime directory over dataDir and makes reg
// publish through it, mirroring serve: plugins restore first, then the owner
// claims what they declared.
func wireRuntimeDirectory(t *testing.T, reg *Registry, dataDir string) *runtime.Directory {
	t.Helper()
	runtimes, err := runtime.NewDirectory(runtime.Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("New runtime directory: %v", err)
	}
	t.Cleanup(func() { _ = runtimes.Close() })
	reg.SetRuntimeOwner(runtimes)
	return runtimes
}

// testDelivery is the delivery declaration every test-compiled app carries so
// tests exercise the schema path, not the declaration gate.
func testDelivery() model.AppDelivery {
	return model.AppDelivery{
		Modes:       []string{model.SubscriptionModeInSession, model.SubscriptionModeNewSession},
		DefaultMode: model.SubscriptionModeInSession,
	}
}

func testDeliveryMap() map[string]any {
	return map[string]any{
		"modes":          []string{model.SubscriptionModeInSession, model.SubscriptionModeNewSession},
		"default_mode":   model.SubscriptionModeInSession,
		"default_notify": false,
	}
}

func TestBuiltinAppsCompileWithDerivedCatalog(t *testing.T) {
	reg := newRegistry(t)

	for _, id := range []string{"unrecognized", "github", "linear"} {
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
		ID:       "no-dialect",
		Delivery: testDelivery(),
		Schema:   json.RawMessage(`{"type":"object","properties":{"type":{"type":"string"}}}`),
	}
	if _, err := CompileApp(noDialect); err == nil {
		t.Error("expected missing $schema to be rejected")
	}

	wrongDialect := model.App{
		ID:       "wrong-dialect",
		Delivery: testDelivery(),
		Schema:   json.RawMessage(`{"$schema":"http://json-schema.org/draft-07/schema#","type":"object","properties":{"type":{"type":"string"}}}`),
	}
	if _, err := CompileApp(wrongDialect); err == nil {
		t.Error("expected non-2020-12 dialect to be rejected")
	}

	nullSchema := model.App{ID: "null-schema", Delivery: testDelivery(), Schema: json.RawMessage(`null`)}
	if _, err := CompileApp(nullSchema); err == nil {
		t.Error("expected null schema to be rejected")
	}
}

func TestCompileAppRequiresDeliveryDeclaration(t *testing.T) {
	schema := json.RawMessage(`{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","properties":{"type":{"type":"string","enum":["x.y"]}}}`)
	valid := model.AppDelivery{Modes: []string{model.SubscriptionModeInSession, model.SubscriptionModeNewSession}, DefaultMode: model.SubscriptionModeInSession}
	if _, err := CompileApp(model.App{ID: "gate", Delivery: valid, Schema: schema}); err != nil {
		t.Fatalf("a valid delivery declaration must compile, got %v", err)
	}

	cases := map[string]model.AppDelivery{
		"missing":                           {},
		"unsupported mode":                  {Modes: []string{model.SubscriptionModeInSession, "sms"}, DefaultMode: model.SubscriptionModeInSession},
		"duplicate mode":                    {Modes: []string{model.SubscriptionModeInSession, model.SubscriptionModeInSession}, DefaultMode: model.SubscriptionModeInSession},
		"missing default":                   {Modes: []string{model.SubscriptionModeInSession}},
		"default outside declared modes":    {Modes: []string{model.SubscriptionModeInSession}, DefaultMode: model.SubscriptionModeNewSession},
		"event type mode outside app modes": {Modes: []string{model.SubscriptionModeInSession}, DefaultMode: model.SubscriptionModeInSession, ByEventType: map[string][]string{"x.y": {model.SubscriptionModeNewSession}}},
	}
	for name, delivery := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := CompileApp(model.App{ID: "gate", Delivery: delivery, Schema: schema})
			if err == nil {
				t.Fatal("expected the delivery declaration to be refused")
			}
			if !strings.Contains(err.Error(), "delivery") && !strings.Contains(err.Error(), "mode") && !strings.Contains(err.Error(), "default_mode") {
				t.Fatalf("the refusal must name the declaration problem, got %v", err)
			}
		})
	}

	unknownType := model.AppDelivery{
		Modes:       []string{model.SubscriptionModeInSession},
		DefaultMode: model.SubscriptionModeInSession,
		ByEventType: map[string][]string{"undeclared.type": {model.SubscriptionModeInSession}},
	}
	_, err := CompileApp(model.App{ID: "gate", Delivery: unknownType, Schema: schema})
	if err == nil || !strings.Contains(err.Error(), "unknown event type") {
		t.Fatalf("a by_event_type key outside the schema's event types must be refused, got %v", err)
	}
}

func TestInstallRejectsAppWithoutDelivery(t *testing.T) {
	reg := newRegistry(t)
	manifest := map[string]any{
		"id":               "nodecl",
		"name":             "NoDecl",
		"version":          "1.0.0",
		"protocol_version": 1,
		"apps": []any{map[string]any{
			"id":   "nodecl_app",
			"name": "NoDecl App",
			"schema": map[string]any{
				"$schema":    Draft202012,
				"type":       "object",
				"properties": map[string]any{"type": map[string]any{"type": "string", "enum": []string{"nodecl.ping"}}},
			},
		}},
	}
	path := filepath.Join(t.TempDir(), "plugin.json")
	raw, _ := json.Marshal(manifest)
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
	err := reg.Install(context.Background(), path)
	if err == nil || !strings.Contains(err.Error(), "delivery") {
		t.Fatalf("an undeclared external app must fail install with a delivery error, got %v", err)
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
			"id":       "probe_app",
			"name":     "Probe App",
			"delivery": testDeliveryMap(),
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
		"apps":             []any{map[string]any{"id": "bad_app", "name": "Bad App", "delivery": testDeliveryMap()}},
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
			"id":       "github",
			"name":     "Impostor",
			"delivery": testDeliveryMap(),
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

// TestActorIDUnionAndLargeExponentOrder pins two Sentry-shaped edge cases at the
// plugin boundary: an actor id that is an integer for a user and a string for an
// application, and an ordered comparison over a legal exponent past any
// fixed-size rational.
func TestActorIDUnionAndLargeExponentOrder(t *testing.T) {
	compiled := mustCompileApp(t, `{
	  "$schema": "https://json-schema.org/draft/2020-12/schema",
	  "type": "object",
	  "properties": {
	    "type": { "type": "string", "enum": ["issue.resolved"] },
	    "data": {
	      "type": "object",
	      "properties": {
	        "actor": {
	          "type": "object",
	          "properties": { "id": { "type": ["string", "integer"] } }
	        },
	        "data": {
	          "type": "object",
	          "properties": {
	            "issue": {
	              "type": "object",
	              "properties": { "userCount": { "type": "number" } }
	            }
	          }
	        }
	      }
	    }
	  }
	}`)

	actor := compiled.Fields["data.actor.id"]
	if err := actor.Validate(json.Number("42")); err != nil {
		t.Errorf("expected a numeric Sentry user actor id to validate, got %v", err)
	}
	if err := actor.Validate("app-actor"); err != nil {
		t.Errorf("expected a string Sentry application actor id to validate, got %v", err)
	}
	if err := actor.Validate(true); err == nil {
		t.Error("expected a boolean actor id to be rejected by the union")
	}

	// A numeric actor id is a valid subscription condition that matches the
	// numeric id and never the string id rendering the same digits.
	numericID := model.Condition{Path: "data.actor.id", Op: "eq", Value: json.RawMessage(`42`)}
	if err := ValidateCompiledConditions(compiled, []model.Condition{numericID}); err != nil {
		t.Fatalf("numeric actor condition rejected: %v", err)
	}
	if !MatchCondition(numericID, model.Event{ID: "e1", AppID: "inline", Data: json.RawMessage(`{"actor":{"id":42}}`)}) {
		t.Error("expected the numeric actor condition to match a numeric actor id")
	}
	if MatchCondition(numericID, model.Event{ID: "e2", AppID: "inline", Data: json.RawMessage(`{"actor":{"id":"42"}}`)}) {
		t.Error("expected the numeric actor condition not to match the string actor id")
	}

	// An exponent past a fixed-size rational's limit still compares exactly.
	huge := model.Event{ID: "e3", AppID: "inline", Data: json.RawMessage(`{"data":{"issue":{"userCount":1e1000001}}}`)}
	atLeastZero := model.Condition{Path: "data.data.issue.userCount", Op: "gte", Value: json.RawMessage(`0`)}
	if err := ValidateCompiledConditions(compiled, []model.Condition{atLeastZero}); err != nil {
		t.Fatalf("gte 0 condition rejected: %v", err)
	}
	if !MatchCondition(atLeastZero, huge) {
		t.Error("expected gte 0 to match 1e1000001 instead of failing the comparison")
	}
	belowHuge := model.Condition{Path: "data.data.issue.userCount", Op: "lte", Value: json.RawMessage(`1e1000000`)}
	if MatchCondition(belowHuge, huge) {
		t.Error("expected lte 1e1000000 not to match 1e1000001")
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
	staged := model.Event{ID: "e", Type: UnrecognizedEventType, Data: json.RawMessage(`{"format":"amg.unrecognized.v1","reason":"no_plugin_claimed","payload_encoding":"text","payload":"staged"}`)}
	if _, err := reg.Normalize(UnrecognizedAppID, staged); err != nil {
		t.Errorf("expected fresh app normalization to succeed, got %v", err)
	}

	if err := reg.SetEnabled(ctx, UnrecognizedAppID, false); err != nil {
		t.Fatalf("disable unrecognized: %v", err)
	}
	if _, err := reg.Normalize(UnrecognizedAppID, staged); err == nil {
		t.Error("expected disabled app normalization to be rejected")
	}

	// Historical schema stays readable after disabling.
	compiled, ok := reg.Compiled(UnrecognizedAppID)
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

func TestRecognizeInboundStagesUnclaimed(t *testing.T) {
	reg := newRegistry(t)

	claimed, failure := reg.RecognizeInbound(context.Background(), map[string]string{"Content-Type": "application/json"}, []byte(`{"unknown":true}`))
	if claimed != nil {
		t.Fatalf("expected no claim for an unknown payload, got %+v", claimed)
	}
	if failure.Reason != UnrecognizedReasonNoPluginClaimed {
		t.Errorf("expected reason %q, got %+v", UnrecognizedReasonNoPluginClaimed, failure)
	}

	gh, failure := reg.RecognizeInbound(context.Background(), map[string]string{
		"X-GitHub-Event":    "pull_request",
		"X-GitHub-Delivery": "d-1",
	}, []byte(`{"action":"opened","repository":{"full_name":"arcadia/amg"},"pull_request":{"number":42,"title":"t"}}`))
	if gh == nil || failure.Reason != "" {
		t.Fatalf("expected a github claim, got event=%+v failure=%+v", gh, failure)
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
	compiled, err := CompileApp(model.App{ID: "inline", Delivery: testDelivery(), Schema: json.RawMessage(schema)})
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
			if _, err := CompileApp(model.App{ID: "bad", Delivery: testDelivery(), Schema: json.RawMessage(schema)}); err == nil {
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

const branchSchema = `{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "type": "object",
  "properties": {
    "type": { "type": "string", "enum": ["alpha", "beta"] }
  },
  "oneOf": [
    { "type": "object", "properties": {
        "type": { "const": "alpha" },
        "alphaField": { "type": "string" },
        "mode": { "type": "string", "enum": ["x"] } } },
    { "type": "object", "properties": {
        "type": { "const": "beta" },
        "betaField": { "type": "number" },
        "mode": { "type": "string", "enum": ["y"] } } }
  ]
}`

func TestBranchSelectedConditions(t *testing.T) {
	compiled := mustCompileApp(t, branchSchema)

	if compiled.BranchPath != "type" {
		t.Fatalf("expected discriminator path 'type', got %q", compiled.BranchPath)
	}

	ok := func(name, value string, conds ...model.Condition) {
		t.Helper()
		if err := compiledValidate(compiled, conds); err != nil {
			t.Errorf("%s: expected pass, got %v", name, err)
		}
	}
	rejected := func(name string, conds ...model.Condition) {
		t.Helper()
		if err := compiledValidate(compiled, conds); err == nil {
			t.Errorf("%s: expected rejection", name)
		}
	}

	eq := func(path, raw string) model.Condition {
		return model.Condition{Path: path, Op: "eq", Value: json.RawMessage(raw)}
	}

	ok("alpha field on alpha", "", eq("type", `"alpha"`), eq("alphaField", `"ok"`))
	ok("beta field on beta", "", eq("type", `"beta"`), eq("betaField", `5`))

	// A beta-only field must be rejected once alpha is selected.
	rejected("betaField selected as alpha", eq("type", `"alpha"`), eq("betaField", `5`))
	rejected("alphaField selected as beta", eq("type", `"beta"`), eq("alphaField", `"ok"`))

	// Same path, branch-specific enums.
	ok("mode x under alpha", "", eq("type", `"alpha"`), eq("mode", `"x"`))
	rejected("mode y under alpha", eq("type", `"alpha"`), eq("mode", `"y"`))
	ok("mode y under beta", "", eq("type", `"beta"`), eq("mode", `"y"`))

	// in-selector over both branches allows both branch fields.
	ok("in selector covers both", "",
		model.Condition{Path: "type", Op: "in", Value: json.RawMessage(`["alpha","beta"]`)},
		eq("betaField", `7`))

	// Unknown type is rejected by the compiled type enum.
	rejected("unknown type", eq("type", `"gamma"`))
}

func TestSchemaRejectsUnionWithoutDiscriminator(t *testing.T) {
	schema := `{
	  "$schema": "https://json-schema.org/draft/2020-12/schema",
	  "type": "object",
	  "properties": { "type": { "type": "string" } },
	  "oneOf": [
	    { "properties": { "a": { "type": "string" } } },
	    { "properties": { "b": { "type": "number" } } }
	  ]
	}`
	if _, err := CompileApp(model.App{ID: "nodisc", Delivery: testDelivery(), Schema: json.RawMessage(schema)}); err == nil {
		t.Error("expected a union without a type discriminator to be rejected")
	}
}

func TestCatalogOrderingIsStable(t *testing.T) {
	reg := newRegistry(t)

	first := reg.Apps()
	second := reg.Apps()
	if len(first) != len(second) {
		t.Fatalf("app count changed between calls: %d vs %d", len(first), len(second))
	}
	for i := range first {
		if first[i].ID != second[i].ID {
			t.Errorf("Apps() order not stable at %d: %q vs %q", i, first[i].ID, second[i].ID)
		}
		if i > 0 && first[i-1].ID >= first[i].ID {
			t.Errorf("Apps() not sorted by id: %q before %q", first[i-1].ID, first[i].ID)
		}
		for j := 1; j < len(first[i].Fields); j++ {
			if first[i].Fields[j-1].Path >= first[i].Fields[j].Path {
				t.Errorf("app %q fields not sorted: %q before %q", first[i].ID, first[i].Fields[j-1].Path, first[i].Fields[j].Path)
			}
		}
	}

	p1 := reg.Plugins()
	p2 := reg.Plugins()
	if len(p1) != len(p2) {
		t.Fatalf("plugin count changed: %d vs %d", len(p1), len(p2))
	}
	for i := range p1 {
		if p1[i].ID != p2[i].ID {
			t.Errorf("Plugins() order not stable at %d: %q vs %q", i, p1[i].ID, p2[i].ID)
		}
		if i > 0 && p1[i-1].ID >= p1[i].ID {
			t.Errorf("Plugins() not sorted by id: %q before %q", p1[i-1].ID, p1[i].ID)
		}
	}
}

func compiledValidate(c *CompiledApp, conditions []model.Condition) error {
	return ValidateCompiledConditions(c, conditions)
}

// writeDeclarativePlugin writes a schema-only plugin manifest (no subprocess).
func writeDeclarativePlugin(t *testing.T, pluginID, appID string) string {
	t.Helper()
	dir := t.TempDir()
	manifest := map[string]any{
		"id":               pluginID,
		"name":             pluginID,
		"version":          "1.0.0",
		"protocol_version": 1,
		"apps": []any{map[string]any{
			"id":       appID,
			"name":     appID,
			"delivery": testDeliveryMap(),
			"schema": map[string]any{
				"$schema": Draft202012,
				"type":    "object",
				"properties": map[string]any{
					"type": map[string]any{"type": "string", "enum": []string{appID + ".ping"}},
					"data": map[string]any{
						"type": "object",
						"properties": map[string]any{
							"status": map[string]any{"type": "string", "enum": []string{"ok"}},
						},
					},
				},
			},
		}},
	}
	raw, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}
	path := filepath.Join(dir, "plugin.json")
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
	return path
}

func TestReinstallAfterUninstallSameOwner(t *testing.T) {
	reg := newRegistry(t)
	ctx := context.Background()
	path := writeDeclarativePlugin(t, "repro", "repro_app")

	if err := reg.Install(ctx, path); err != nil {
		t.Fatalf("first install: %v", err)
	}
	if err := reg.Uninstall(ctx, "repro"); err != nil {
		t.Fatalf("uninstall: %v", err)
	}

	// History is retained as a disabled directory entry, and the host is gone.
	retired, ok := reg.Compiled("repro_app")
	if !ok {
		t.Fatal("expected the retired app schema to remain for historical reads")
	}
	if retired.App.Enabled {
		t.Error("expected the retired app to be marked disabled")
	}
	for _, p := range reg.Plugins() {
		if p.ID == "repro" {
			t.Error("uninstalled plugin must no longer be listed")
		}
	}

	// Re-installing the same plugin id must succeed and reactivate the app.
	if err := reg.Install(ctx, path); err != nil {
		t.Fatalf("re-install after uninstall must succeed, got: %v", err)
	}
	reinstalled, ok := reg.Compiled("repro_app")
	if !ok {
		t.Fatal("expected the reapplied app in the catalog")
	}
	if !reinstalled.App.Enabled {
		t.Error("expected the re-installed app to be enabled")
	}
	if err := reg.Validate("repro_app", []model.Condition{
		{Path: "data.status", Op: "eq", Value: json.RawMessage(`"ok"`)},
	}); err != nil {
		t.Errorf("expected re-installed app to validate, got %v", err)
	}
}

func TestInstallCollisionRules(t *testing.T) {
	reg := newRegistry(t)
	ctx := context.Background()

	// Builtin/official ids are always protected.
	if err := reg.Install(ctx, writeDeclarativePlugin(t, "impostor", "github")); err == nil {
		t.Error("expected claiming a builtin app id to be rejected")
	}

	// Active external owner blocks its app id.
	owner := writeDeclarativePlugin(t, "owner", "owner_app")
	if err := reg.Install(ctx, owner); err != nil {
		t.Fatalf("install owner: %v", err)
	}
	if err := reg.Install(ctx, writeDeclarativePlugin(t, "rival", "owner_app")); err == nil {
		t.Error("expected claiming an active plugin's app id to be rejected")
	}

	// A retired owner's directory may not be hijacked by a different plugin id.
	if err := reg.Uninstall(ctx, "owner"); err != nil {
		t.Fatalf("uninstall owner: %v", err)
	}
	if err := reg.Install(ctx, writeDeclarativePlugin(t, "rival", "owner_app")); err == nil {
		t.Error("expected a retired directory to stay owned by its own plugin id")
	}
}

// probeSchemaJSON is a permissive schema for the concurrency probe app.
const probeSchemaJSON = `{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","properties":{"type":{"type":"string"},"data":{"type":"object"}}}`

// probePluginSource is a real stdio JSON-RPC 2.0 peer used by the concurrency
// tests. It answers out of order on purpose: normalize sleeps for PROBE token ms
// and echoes the token it received, so a mis-routed reply is detectable.
const probePluginSource = `package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"time"
)

type req struct {
	JSONRPC string          ` + "`json:\"jsonrpc\"`" + `
	ID      int64           ` + "`json:\"id\"`" + `
	Method  string          ` + "`json:\"method\"`" + `
	Params  json.RawMessage ` + "`json:\"params\"`" + `
}

func main() {
	if ms, _ := strconv.Atoi(os.Getenv("PROBE_INIT_DELAY_MS")); ms > 0 {
		time.Sleep(time.Duration(ms) * time.Millisecond)
	}
	out := bufio.NewWriter(os.Stdout)
	in := bufio.NewScanner(os.Stdin)
	in.Buffer(make([]byte, 0, 1<<20), 1<<20)
	for in.Scan() {
		line := in.Bytes()
		if len(line) == 0 {
			continue
		}
		var r req
		if err := json.Unmarshal(line, &r); err != nil {
			continue
		}
		var result any
		switch r.Method {
		case "initialize":
			result = map[string]any{"protocol_version": 1, "plugin_id": "probe"}
		case "apps":
			result = []any{}
		case "normalize":
			var p struct {
				AppID string         ` + "`json:\"app_id\"`" + `
				Event map[string]any ` + "`json:\"event\"`" + `
			}
			_ = json.Unmarshal(r.Params, &p)
			data, _ := p.Event["data"].(map[string]any)
			if data == nil {
				data = map[string]any{}
			}
			token, _ := data["token"].(string)
			if n, err := strconv.Atoi(token); err == nil {
				time.Sleep(time.Duration(n) * time.Millisecond)
			}
			data["echo"] = token
			p.Event["data"] = data
			result = map[string]any{"event": p.Event}
		default:
			result = map[string]any{}
		}
		b, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": r.ID, "result": result})
		out.Write(b)
		out.WriteByte('\n')
		out.Flush()
	}
	if err := in.Err(); err != nil {
		fmt.Fprintln(os.Stderr, "probe exiting: "+err.Error())
	}
}
`

// writeProbePlugin materialises the probe fixture in a temp module.
func writeProbePlugin(t *testing.T, initDelayMS int) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module probe\n\ngo 1.27.0\n"), 0o644); err != nil {
		t.Fatalf("write go.mod: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "main.go"), []byte(probePluginSource), 0o644); err != nil {
		t.Fatalf("write probe main.go: %v", err)
	}
	manifest := fmt.Sprintf(
		`{"id":"probe","name":"Probe","version":"1.0.0","protocol_version":1,"command":"go","args":["run","."],"env":{"PROBE_INIT_DELAY_MS":"%d"},"apps":[{"id":"probe_app","name":"Probe App","delivery":{"modes":["in-session","new-session"],"default_mode":"in-session","default_notify":false},"schema":%s}]}`,
		initDelayMS, probeSchemaJSON)
	if err := os.WriteFile(filepath.Join(dir, "plugin.json"), []byte(manifest), 0o644); err != nil {
		t.Fatalf("write probe manifest: %v", err)
	}
	return dir
}

// TestConcurrentPluginCallsAreMatchedByID issues overlapping RPCs that complete out
// of order; every caller must receive its own reply, never another's payload.
func TestConcurrentPluginCallsAreMatchedByID(t *testing.T) {
	reg := newRegistry(t)
	if err := reg.Install(context.Background(), writeProbePlugin(t, 0)); err != nil {
		t.Fatalf("install probe: %v", err)
	}

	tokens := []string{"5", "10", "15", "20", "25", "30", "35", "40"}
	var wg sync.WaitGroup
	errs := make(chan error, len(tokens))

	for _, token := range tokens {
		wg.Add(1)
		go func(token string) {
			defer wg.Done()
			event := model.Event{
				ID:    "evt-" + token,
				AppID: "probe_app",
				Type:  "probe.ping",
				Data:  json.RawMessage(`{"token":"` + token + `"}`),
			}
			out, err := reg.Normalize("probe_app", event)
			if err != nil {
				errs <- fmt.Errorf("token %s: %w", token, err)
				return
			}
			var data map[string]any
			if err := json.Unmarshal(out.Data, &data); err != nil {
				errs <- fmt.Errorf("token %s: decode reply: %w", token, err)
				return
			}
			if got, _ := data["echo"].(string); got != token {
				errs <- fmt.Errorf("response cross-talk: caller %s received reply for %q", token, got)
			}
		}(token)
	}

	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}

// TestSlowPluginStartDoesNotBlockCatalog proves a plugin that is slow to answer
// initialize cannot stall catalog reads or builtin validation.
func TestSlowPluginStartDoesNotBlockCatalog(t *testing.T) {
	reg := newRegistry(t)
	dir := writeProbePlugin(t, 2000)

	done := make(chan error, 1)
	go func() { done <- reg.Install(context.Background(), dir) }()

	deadline := time.Now().Add(1200 * time.Millisecond)
	observed := 0
	for time.Now().Before(deadline) {
		start := time.Now()
		apps := reg.Apps()
		if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
			t.Fatalf("Apps() blocked %v while a plugin was starting", elapsed)
		}
		if len(apps) == 0 {
			t.Fatal("catalog unexpectedly empty")
		}
		if err := reg.Validate("github", []model.Condition{
			{Path: "type", Op: "eq", Value: json.RawMessage(`"pull_request.opened"`)},
		}); err != nil {
			t.Fatalf("builtin validation failed while plugin was starting: %v", err)
		}
		observed++
		time.Sleep(50 * time.Millisecond)
	}
	if observed == 0 {
		t.Fatal("never observed the catalog while the plugin was starting")
	}

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("install eventually failed: %v", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("install never completed")
	}

	if _, ok := reg.Compiled("probe_app"); !ok {
		t.Error("expected probe_app in the catalog after install")
	}
}

// writeEnvManifest writes a minimal declarative plugin manifest carrying the
// given env map. No command: the host reaches hostRunning without a subprocess,
// and the loaded manifest is exactly what a real spawn would apply.
func writeEnvManifest(t *testing.T, path string, env map[string]string) {
	t.Helper()
	raw, err := json.Marshal(map[string]any{
		"id":               "herdr_runtime",
		"name":             "Herdr Runtime",
		"version":          "1.0.0",
		"protocol_version": 1,
		"env":              env,
	})
	if err != nil {
		t.Fatalf("marshal env manifest: %v", err)
	}
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatalf("write env manifest: %v", err)
	}
}

// TestConfiguredReapplyAfterRestartKeepsIdentityAndAppliesChanges verifies the
// restart contract of `serve --config` on an already-provisioned data dir: the
// same plugin id from the same manifest file re-applies instead of failing with
// "already installed", the changed manifest env reaches the restored host, the
// configured enabled value converges, no duplicate plugin entry or child is
// created, and the explicit `plugin install` duplicate rejection still holds.
func TestConfiguredReapplyAfterRestartKeepsIdentityAndAppliesChanges(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	pluginPath := filepath.Join(t.TempDir(), "plugin.json")
	writeEnvManifest(t, pluginPath, map[string]string{"HERDR_URL": "http://127.0.0.1:56001"})
	enabled, disabled := true, false

	// Fresh startup: the declarative config installs and enables the plugin.
	first, err := New(ctx, Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("fresh startup: %v", err)
	}
	if err := first.ApplyConfigured(ctx, pluginPath, &enabled); err != nil {
		t.Fatalf("fresh config apply: %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("close fresh registry: %v", err)
	}

	// The config source manifest gains a new env entry; the path stays identical.
	writeEnvManifest(t, pluginPath, map[string]string{
		"HERDR_URL":              "http://127.0.0.1:56001",
		"AMG_GATEWAY_URL_BOX_C1": "http://[::1]:56011",
	})

	// Reopen the same data dir: restoration persists the plugin, then the same
	// config must reapply successfully instead of failing as a duplicate.
	second, err := New(ctx, Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("reopen data dir: %v", err)
	}
	defer second.Close()
	if err := second.ApplyConfigured(ctx, pluginPath, &enabled); err != nil {
		t.Fatalf("reapply after restart must succeed, got: %v", err)
	}

	second.mu.RLock()
	host := second.hosts["herdr_runtime"]
	paths := append([]string(nil), second.installedPaths...)
	second.mu.RUnlock()
	if host == nil {
		t.Fatal("expected the plugin host to survive the restart")
	}
	if !host.isEnabled() {
		t.Error("expected the plugin to stay enabled through the reapply")
	}
	if got := host.manifest.Env["AMG_GATEWAY_URL_BOX_C1"]; got != "http://[::1]:56011" {
		t.Errorf("expected the changed manifest env on the restored host, got %v", host.manifest.Env)
	}
	if len(paths) != 1 || paths[0] != pluginPath {
		t.Errorf("expected exactly the configured installed path, got %v", paths)
	}
	listed := 0
	for _, p := range second.Plugins() {
		if p.ID == "herdr_runtime" {
			listed++
		}
	}
	if listed != 1 {
		t.Errorf("expected exactly one live plugin entry, got %d", listed)
	}

	// The explicit install path still rejects a duplicate of the same plugin.
	err = second.Install(ctx, pluginPath)
	if err == nil || !strings.Contains(err.Error(), "already installed") {
		t.Errorf("expected explicit duplicate install rejection, got %v", err)
	}

	// The configured enabled value converges the restored state.
	if err := second.ApplyConfigured(ctx, pluginPath, &disabled); err != nil {
		t.Fatalf("reapply with enabled:false: %v", err)
	}
	second.mu.RLock()
	host = second.hosts["herdr_runtime"]
	second.mu.RUnlock()
	if host.isEnabled() {
		t.Error("expected reapply with enabled:false to disable the plugin")
	}

	// A different manifest file claiming the same plugin id fails clearly.
	rival := filepath.Join(t.TempDir(), "plugin.json")
	writeEnvManifest(t, rival, map[string]string{"HERDR_URL": "http://127.0.0.1:56099"})
	if err := second.ApplyConfigured(ctx, rival, &enabled); err == nil {
		t.Error("expected same-id different-manifest reapply to fail as a collision")
	}
}

// TestRuntimeOnlyPluginDisabledStateSurvivesRestart verifies that a plugin which
// declares no apps — only a Runtime — keeps its own enabled bit across a data-dir
// restart: disabling it through the CLI/API path (SetEnabled) must persist, or
// the restored registry would resume a plugin the operator turned off.
func TestRuntimeOnlyPluginDisabledStateSurvivesRestart(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	pluginPath := filepath.Join(t.TempDir(), "plugin.json")
	raw, err := json.Marshal(map[string]any{
		"id":               "herdr_runtime",
		"name":             "Herdr Runtime",
		"version":          "1.0.0",
		"protocol_version": 1,
		"runtimes":         []any{map[string]any{"id": "herdr_target", "name": "Herdr Target"}},
	})
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}
	if err := os.WriteFile(pluginPath, raw, 0o644); err != nil {
		t.Fatalf("write manifest: %v", err)
	}

	first, err := New(ctx, Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("fresh startup: %v", err)
	}
	if err := first.Install(ctx, pluginPath); err != nil {
		t.Fatalf("install runtime-only plugin: %v", err)
	}
	if err := first.SetEnabled(ctx, "herdr_runtime", false); err != nil {
		t.Fatalf("disable runtime-only plugin: %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	second, err := New(ctx, Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("reopen data dir: %v", err)
	}
	defer second.Close()
	secondRuntimes := wireRuntimeDirectory(t, second, dataDir)
	second.mu.RLock()
	host := second.hosts["herdr_runtime"]
	second.mu.RUnlock()
	if host == nil {
		t.Fatal("expected the runtime-only plugin to stay installed")
	}
	if host.isEnabled() {
		t.Error("expected the disabled runtime-only plugin to stay disabled after restart")
	}
	for _, p := range second.Plugins() {
		if p.ID == "herdr_runtime" && p.Enabled {
			t.Error("expected Plugins() to report the plugin disabled")
		}
	}
	// The disabled plugin's runtime must not be dispatchable: no live claim.
	if _, ok := secondRuntimes.Runtime("herdr_target"); ok {
		t.Error("expected the disabled plugin's runtime to be unresolvable")
	}

	// The disabled state is the baseline ApplyConfigured must preserve, and an
	// explicit enabled value still converges it.
	if err := second.ApplyConfigured(ctx, pluginPath, nil); err != nil {
		t.Fatalf("reapply with enabled:nil: %v", err)
	}
	second.mu.RLock()
	host = second.hosts["herdr_runtime"]
	second.mu.RUnlock()
	if host == nil || host.isEnabled() {
		t.Error("expected enabled:nil to preserve the disabled state")
	}
	enabled := true
	if err := second.ApplyConfigured(ctx, pluginPath, &enabled); err != nil {
		t.Fatalf("reapply with enabled:true: %v", err)
	}
	second.mu.RLock()
	host = second.hosts["herdr_runtime"]
	second.mu.RUnlock()
	if host == nil || !host.isEnabled() {
		t.Error("expected enabled:true to enable the plugin")
	}
}
