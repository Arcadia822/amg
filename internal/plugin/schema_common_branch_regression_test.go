package plugin

import (
	"encoding/json"
	"testing"

	"github.com/arcadia/amg/internal/model"
)

// A discriminated union scopes only the fields its branches declare. Fields
// declared outside the union (root properties, allOf entries, $ref siblings) hold
// for every branch, so selecting a branch narrows branch-scoped fields without
// ever making a common field unavailable. Each fixture below pins both sides: the
// common field that must stay valid, and the branch-only field, branch-narrowed
// value or branch-specific enum that must still be rejected.

const rootCommonBranchSchema = `{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "type": "object",
  "properties": {
    "type": { "type": "string", "enum": ["alpha", "beta"] },
    "channel": { "type": "string", "enum": ["main", "side"] },
    "dedup_key": { "type": "string" }
  },
  "oneOf": [
    { "type": "object", "properties": {
        "type": { "const": "alpha" },
        "channel": { "const": "main" },
        "alphaField": { "type": "string" } } },
    { "type": "object", "properties": {
        "type": { "const": "beta" },
        "betaField": { "type": "number" } } }
  ]
}`

func TestBranchSelectionKeepsRootCommonFieldsValid(t *testing.T) {
	compiled := mustCompileApp(t, rootCommonBranchSchema)

	if !compiled.CommonFields["channel"] || !compiled.CommonFields["dedup_key"] {
		t.Fatalf("root properties are common to every branch, got %v", compiled.CommonFields)
	}
	if compiled.CommonFields["alphaField"] || compiled.CommonFields["betaField"] {
		t.Errorf("branch-local fields must not be common: %v", compiled.CommonFields)
	}
	if _, ok := compiled.BranchFields["alpha"]["dedup_key"]; ok {
		t.Error("dedup_key is declared outside the union, so no branch owns it")
	}

	eq := func(path, raw string) model.Condition {
		return model.Condition{Path: path, Op: "eq", Value: json.RawMessage(raw)}
	}
	in := func(path string, raw string) model.Condition {
		return model.Condition{Path: path, Op: "in", Value: json.RawMessage(raw)}
	}
	accept := func(name string, conds ...model.Condition) {
		t.Helper()
		if err := compiledValidate(compiled, conds); err != nil {
			t.Errorf("%s: expected pass, got %v", name, err)
		}
	}
	reject := func(name string, conds ...model.Condition) {
		t.Helper()
		if err := compiledValidate(compiled, conds); err == nil {
			t.Errorf("%s: expected rejection", name)
		}
	}

	// A common field stays usable once a branch is selected, and also when none is.
	accept("common dedup_key under alpha", eq("type", `"alpha"`), eq("dedup_key", `"d1"`))
	accept("common channel with no selection", eq("channel", `"side"`))

	// A branch narrows a common field for its own selection only.
	accept("alpha narrows channel", eq("type", `"alpha"`), eq("channel", `"main"`), eq("alphaField", `"ok"`))
	accept("beta leaves channel to the catalog view", eq("type", `"beta"`), eq("channel", `"side"`), eq("betaField", `5`))
	accept("in selector covers both branches", in("type", `["alpha","beta"]`), eq("betaField", `7`), eq("dedup_key", `"d2"`))
	accept("in selector allows unmentioned common field value", in("type", `["alpha","beta"]`), eq("channel", `"side"`))

	// Another branch's field, a branch-narrowed value and the root enum still reject.
	reject("betaField selected as alpha", eq("type", `"alpha"`), eq("betaField", `5`))
	reject("alphaField selected as beta", eq("type", `"beta"`), eq("alphaField", `"ok"`))
	reject("channel side under alpha", eq("type", `"alpha"`), eq("channel", `"side"`))
	reject("channel outside the root enum", eq("channel", `"elsewhere"`))
	reject("dedup_key outside the root type", eq("type", `"alpha"`), eq("dedup_key", `7`))
}

const nestedCommonBranchSchema = `{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "type": "object",
  "properties": {
    "type": { "type": "string", "enum": ["alpha", "beta"] },
    "data": {
      "type": "object",
      "properties": {
        "type": { "type": "string", "enum": ["alpha", "beta"] },
        "channel": { "type": "string", "enum": ["main", "side"] }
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
    }
  }
}`

func TestBranchSelectionKeepsNestedCommonFieldsValid(t *testing.T) {
	compiled := mustCompileApp(t, nestedCommonBranchSchema)

	if compiled.BranchPath != "data.type" {
		t.Fatalf("expected the nested discriminator data.type, got %q", compiled.BranchPath)
	}
	if _, ok := compiled.BranchFields["alpha"]["type"]; ok {
		t.Error("an outer field must not be owned by a nested branch")
	}
	if !compiled.CommonFields["type"] || !compiled.CommonFields["data.channel"] {
		t.Fatalf("outer type and data.channel are common to every branch, got %v", compiled.CommonFields)
	}
	if compiled.CommonFields["data.alphaField"] || compiled.CommonFields["data.mode"] {
		t.Errorf("branch-local fields must not be common: %v", compiled.CommonFields)
	}

	eq := func(path, raw string) model.Condition {
		return model.Condition{Path: path, Op: "eq", Value: json.RawMessage(raw)}
	}
	in := func(path string, raw string) model.Condition {
		return model.Condition{Path: path, Op: "in", Value: json.RawMessage(raw)}
	}
	accept := func(name string, conds ...model.Condition) {
		t.Helper()
		if err := compiledValidate(compiled, conds); err != nil {
			t.Errorf("%s: expected pass, got %v", name, err)
		}
	}
	reject := func(name string, conds ...model.Condition) {
		t.Helper()
		if err := compiledValidate(compiled, conds); err == nil {
			t.Errorf("%s: expected rejection", name)
		}
	}

	// The outer field and the nested common field both stay valid for the selection.
	accept("nested selection keeps outer type", eq("type", `"alpha"`), eq("data.type", `"alpha"`),
		eq("data.channel", `"main"`), eq("data.alphaField", `"ok"`), eq("data.mode", `"x"`))
	// The outer field is governed by its own catalog view, not by the branch const.
	accept("outer type independent of the branch", eq("type", `"beta"`), eq("data.type", `"alpha"`),
		eq("data.alphaField", `"ok"`))

	// Nested branch scope still rejects the other branch, its enum and its fields.
	reject("nested betaField selected as alpha", eq("data.type", `"alpha"`), eq("data.betaField", `5`))
	reject("nested mode y under alpha", eq("data.type", `"alpha"`), eq("data.mode", `"y"`))
	reject("nested alphaField selected as beta", eq("data.type", `"beta"`), eq("data.alphaField", `"ok"`))
	accept("nested in selector covers both", in("data.type", `["alpha","beta"]`),
		eq("data.mode", `"y"`), eq("data.betaField", `7`), eq("data.channel", `"side"`))
}

func TestTemplateParametersKeepCommonFieldsValid(t *testing.T) {
	compiled, err := CompileApp(model.App{
		ID:       "branchy",
		Name:     "Branchy",
		Delivery: testDelivery(),
		Schema:   json.RawMessage(rootCommonBranchSchema),
		Templates: []model.RuleTemplate{
			{
				ID:         "alpha_rule",
				Title:      "Alpha rule",
				Parameters: []model.Field{{Path: "channel"}, {Path: "dedup_key"}},
				Conditions: []model.Condition{{Path: "type", Op: "eq", Value: json.RawMessage(`"alpha"`)}},
			},
			{
				ID:         "alpha_wrong_branch",
				Title:      "Alpha rule naming a beta field",
				Parameters: []model.Field{{Path: "betaField"}},
				Conditions: []model.Condition{{Path: "type", Op: "eq", Value: json.RawMessage(`"alpha"`)}},
			},
		},
	})
	if err != nil {
		t.Fatalf("CompileApp: %v", err)
	}

	// The template selects alpha, yet a field no branch declares stays legal.
	if _, err := ExpandTemplateCompiled(compiled, "alpha_rule", map[string]json.RawMessage{
		"channel":   json.RawMessage(`"main"`),
		"dedup_key": json.RawMessage(`"d1"`),
	}); err != nil {
		t.Errorf("expected a common parameter to pass, got %v", err)
	}

	// A parameter on a field the selection narrows still rejects a foreign value.
	if _, err := ExpandTemplateCompiled(compiled, "alpha_rule", map[string]json.RawMessage{
		"channel":   json.RawMessage(`"side"`),
		"dedup_key": json.RawMessage(`"d1"`),
	}); err == nil {
		t.Error("expected a branch-narrowed parameter to reject a value outside the selection")
	}

	// A parameter only another branch declares is still rejected.
	if _, err := ExpandTemplateCompiled(compiled, "alpha_wrong_branch", map[string]json.RawMessage{
		"betaField": json.RawMessage(`5`),
	}); err == nil {
		t.Error("expected another branch's field to be rejected as a parameter")
	}
}
