package plugin

import (
	"encoding/json"
	"testing"

	"github.com/arcadia/amg/internal/model"
)

// conditionOpsApp compiles a small app whose schema declares one field per JSON
// type the new operators care about: a bounded integer, a number, a string with
// an enum, a free string and a nullable string.
func conditionOpsApp(t *testing.T) *CompiledApp {
	t.Helper()
	compiled, err := CompileApp(model.App{
		ID:       "ops_probe",
		Name:     "Ops probe",
		Delivery: testDelivery(),
		Schema: json.RawMessage(`{
		  "$schema": "https://json-schema.org/draft/2020-12/schema",
		  "title": "OpsProbe",
		  "type": "object",
		  "properties": {
		    "type": {"type": "string", "enum": ["probe.event"]},
		    "data": {
		      "type": "object",
		      "properties": {
		        "status": {"type": "string", "enum": ["ok", "late"]},
		        "title": {"type": "string"},
		        "label": {"type": ["string", "null"]},
		        "count": {"type": "integer", "minimum": 0, "maximum": 10},
		        "ratio": {"type": ["number", "null"]},
		        "big": {"type": "integer"}
		      }
		    }
		  }
		}`),
	})
	if err != nil {
		t.Fatalf("compile ops probe app: %v", err)
	}
	return compiled
}

func TestValidateCompiledConditionsNewOperators(t *testing.T) {
	compiled := conditionOpsApp(t)

	accept := func(name string, cond model.Condition) {
		t.Helper()
		if err := ValidateCompiledConditions(compiled, []model.Condition{cond}); err != nil {
			t.Errorf("%s: expected acceptance, got %v", name, err)
		}
	}
	reject := func(name string, cond model.Condition) {
		t.Helper()
		if err := ValidateCompiledConditions(compiled, []model.Condition{cond}); err == nil {
			t.Errorf("%s: expected rejection", name)
		}
	}
	op := func(path, op, value string) model.Condition {
		return model.Condition{Path: path, Op: op, Value: json.RawMessage(value)}
	}

	accept("exists on declared field", op("data.count", "exists", `true`))
	accept("exists false on nullable field", op("data.label", "exists", `false`))
	accept("gte inside bounds", op("data.count", "gte", `5`))
	accept("lte inside bounds", op("data.count", "lte", `10`))
	accept("gte on number field", op("data.ratio", "gte", `0.5`))
	accept("prefix on string", op("data.title", "prefix", `"Smoke"`))
	accept("eq keeps working", op("data.status", "eq", `"ok"`))
	accept("in keeps working", op("data.status", "in", `["ok","late"]`))

	reject("unknown operator", op("data.status", "contains", `"ok"`))
	reject("exists with string value", op("data.count", "exists", `"yes"`))
	reject("exists with number value", op("data.count", "exists", `1`))
	reject("gte with string bound", op("data.count", "gte", `"5"`))
	reject("lte with boolean bound", op("data.count", "lte", `true`))
	reject("gte on a string field", op("data.title", "gte", `5`))
	reject("gte above schema maximum", op("data.count", "gte", `20`))
	reject("prefix with number bound", op("data.title", "prefix", `5`))
	reject("prefix on an integer field", op("data.count", "prefix", `"1"`))
	reject("exists on an undeclared field", op("data.missing", "exists", `true`))
	reject("in with mixed element types", op("data.status", "in", `["ok",7]`))
	reject("eq with the wrong type", op("data.status", "eq", `7`))
}

func TestMatchConditionNewOperators(t *testing.T) {
	event := model.Event{
		AppID: "ops_probe",
		Type:  "probe.event",
		Data:  json.RawMessage(`{"status":"ok","title":"Smoke signal","label":null,"count":3,"ratio":null,"big":9007199254740993}`),
	}
	op := func(path, operator, value string) model.Condition {
		return model.Condition{Path: path, Op: operator, Value: json.RawMessage(value)}
	}
	match := func(c model.Condition, want bool) {
		t.Helper()
		if got := MatchCondition(c, event); got != want {
			t.Errorf("%s %s %s = %v, want %v", c.Path, c.Op, string(c.Value), got, want)
		}
	}

	// exists reports presence: null is present, an absent path is not.
	match(op("data.status", "exists", `true`), true)
	match(op("data.label", "exists", `true`), true)
	match(op("data.label", "exists", `false`), false)
	match(op("data.missing", "exists", `false`), true)
	match(op("data.missing", "exists", `true`), false)
	match(op("data.status", "exists", `"yes"`), false)

	// Ordered comparisons are numeric-only and exact beyond 2^53.
	match(op("data.count", "gte", `3`), true)
	match(op("data.count", "gte", `3.5`), false)
	match(op("data.count", "lte", `3.0`), true)
	match(op("data.count", "lte", `2`), false)
	match(op("data.big", "gte", `9007199254740993`), true)
	match(op("data.big", "gte", `9007199254740994`), false)
	match(op("data.big", "lte", `9007199254740992`), false)
	match(op("data.title", "gte", `5`), false)
	match(op("data.count", "gte", `"3"`), false)
	match(op("data.ratio", "lte", `1`), false)

	// prefix is string-only.
	match(op("data.title", "prefix", `"Smoke"`), true)
	match(op("data.title", "prefix", `"smoke"`), false)
	match(op("data.count", "prefix", `"3"`), false)
	match(op("data.title", "prefix", `3`), false)

	// eq keeps its strict semantics, including exact large integers.
	match(op("data.status", "eq", `"ok"`), true)
	match(op("data.label", "eq", `null`), true)
	match(op("data.big", "eq", `9007199254740993`), true)
	match(op("data.big", "eq", `9007199254740992`), false)
	match(op("data.missing", "eq", `null`), false)

	match(op("data.status", "contains", `"ok"`), false)
}
