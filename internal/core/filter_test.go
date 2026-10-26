package core

import (
	"encoding/json"
	"testing"

	"github.com/arcadia/amg/internal/model"
)

func cond(path, op, valueJSON string) model.Condition {
	return model.Condition{Path: path, Op: op, Value: json.RawMessage(valueJSON)}
}

func mustMatch(t *testing.T, c model.Condition, evt model.Event, want bool) {
	t.Helper()
	got, err := MatchesConditions(evt, []model.Condition{c})
	if err != nil {
		t.Fatalf("condition %s %s %s returned error: %v", c.Path, c.Op, string(c.Value), err)
	}
	if got != want {
		t.Fatalf("condition %s %s %s: got match=%v, want %v", c.Path, c.Op, string(c.Value), got, want)
	}
}

// TestStrictScalarEquality verifies that different JSON types never compare equal,
// in particular that boolean true is not equal to the string "true".
func TestStrictScalarEquality(t *testing.T) {
	evt := model.Event{AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "issue",
		Data: json.RawMessage(`{"flag":true,"word":"true","num":1,"str_num":"1","nil":null}`)}

	mustMatch(t, cond("data.flag", "eq", `true`), evt, true)
	mustMatch(t, cond("data.flag", "eq", `"true"`), evt, false)
	mustMatch(t, cond("data.word", "eq", `"true"`), evt, true)
	mustMatch(t, cond("data.word", "eq", `true`), evt, false)
	mustMatch(t, cond("data.num", "eq", `1`), evt, true)
	mustMatch(t, cond("data.num", "eq", `"1"`), evt, false)
	mustMatch(t, cond("data.str_num", "eq", `"1"`), evt, true)
	mustMatch(t, cond("data.str_num", "eq", `1`), evt, false)
}

// TestNumbersBeyondFloat53 verifies exact integer comparison so that large IDs
// that collide as float64 are not falsely matched.
func TestNumbersBeyondFloat53(t *testing.T) {
	evt := model.Event{AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "issue",
		Data: json.RawMessage(`{"id":9007199254740993,"small":5}`)}

	// 9007199254740992 == 9007199254740993 as float64 (both 2^53 vs 2^53+1 round).
	mustMatch(t, cond("data.id", "eq", `9007199254740993`), evt, true)
	mustMatch(t, cond("data.id", "eq", `9007199254740992`), evt, false)

	// Numerically equal integers written differently still match.
	mustMatch(t, cond("data.small", "eq", `5`), evt, true)
	mustMatch(t, cond("data.small", "eq", `5.0`), evt, true)
	mustMatch(t, cond("data.small", "eq", `6`), evt, false)
}

// TestNullableVersusMissing verifies that a JSON null field is distinct from a
// missing field, and that null only matches an explicit null condition.
func TestNullableVersusMissing(t *testing.T) {
	evt := model.Event{AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "issue",
		Data: json.RawMessage(`{"present":null}`)}

	mustMatch(t, cond("data.present", "eq", `null`), evt, true)
	mustMatch(t, cond("data.present", "eq", `"x"`), evt, false)

	// Missing key must not match null, nor any value.
	mustMatch(t, cond("data.absent", "eq", `null`), evt, false)
	mustMatch(t, cond("data.absent", "eq", `"x"`), evt, false)
	mustMatch(t, cond("data.absent", "in", `[null,"x"]`), evt, false)
}

// TestCompositeEquality verifies deep equality for object and array values
// without panicking, matching Schema-defined enum composites.
func TestCompositeEquality(t *testing.T) {
	evt := model.Event{AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "issue",
		Data: json.RawMessage(`{"tags":["a","b"],"meta":{"k":1,"nested":{"z":true}}}`)}

	mustMatch(t, cond("data.tags", "eq", `["a","b"]`), evt, true)
	mustMatch(t, cond("data.tags", "eq", `["b","a"]`), evt, false)
	mustMatch(t, cond("data.tags", "eq", `["a","b","c"]`), evt, false)
	mustMatch(t, cond("data.meta", "eq", `{"k":1,"nested":{"z":true}}`), evt, true)
	mustMatch(t, cond("data.meta", "eq", `{"k":1,"nested":{"z":false}}`), evt, false)
	mustMatch(t, cond("data.meta.nested.z", "eq", `true`), evt, true)
}

// TestInOperatorStrictTypes verifies `in` uses the same strict equality as `eq`.
func TestInOperatorStrictTypes(t *testing.T) {
	evt := model.Event{AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "pull_request",
		Data: json.RawMessage(`{"action":"opened","count":2}`)}

	mustMatch(t, cond("data.action", "in", `["opened","reopened"]`), evt, true)
	mustMatch(t, cond("data.action", "in", `["closed"]`), evt, false)
	mustMatch(t, cond("data.count", "in", `[1,2,3]`), evt, true)
	mustMatch(t, cond("data.count", "in", `["2"]`), evt, false)
}

// TestWildcardBoundaries verifies hierarchy matching rules, including that a
// trailing ">" requires at least one remaining token.
func TestWildcardBoundaries(t *testing.T) {
	cases := []struct {
		sub, evt string
		want     bool
	}{
		{"foo", "foo", true},
		{"foo", "foo.bar", false},
		{"foo.bar", "foo.bar", true},
		{"foo.*", "foo.bar", true},
		{"foo.*", "foo", false},
		{"foo.*", "foo.bar.baz", false},
		{"foo.*.baz", "foo.bar.baz", true},
		{"foo.>", "foo.bar", true},
		{"foo.>", "foo.bar.baz", true},
		{"foo.>", "foo", false},
		{"foo.>", "foobar", false},
		{">", "foo", true},
		{"foo.>.bar", "foo.bar", false}, // ">" not final is invalid
		{"*", "anything.here", true},
	}

	for _, tc := range cases {
		if got := matchChannel(tc.sub, tc.evt); got != tc.want {
			t.Errorf("matchChannel(%q, %q) = %v, want %v", tc.sub, tc.evt, got, tc.want)
		}
	}
}

func mustError(t *testing.T, c model.Condition, evt model.Event) {
	t.Helper()
	got, err := MatchesConditions(evt, []model.Condition{c})
	if err == nil {
		t.Fatalf("condition %s %s %s: got match=%v, want an error", c.Path, c.Op, string(c.Value), got)
	}
}

// TestExistsOperator pins the concrete presence semantics: a present JSON null
// exists, an absent path does not, and only a boolean condition value is legal.
func TestExistsOperator(t *testing.T) {
	evt := model.Event{
		AppID: "github",
		Type:  "issue",
		Data:  json.RawMessage(`{"present":null,"value":0}`),
	}

	mustMatch(t, cond("data.present", "exists", `true`), evt, true)
	mustMatch(t, cond("data.value", "exists", `true`), evt, true)
	mustMatch(t, cond("data.absent", "exists", `true`), evt, false)
	mustMatch(t, cond("data.absent", "exists", `false`), evt, true)
	mustMatch(t, cond("data.present", "exists", `false`), evt, false)

	mustError(t, cond("data.value", "exists", `"yes"`), evt)
	mustError(t, cond("data.value", "exists", `1`), evt)
}

// TestOrderComparisons verifies gte/lte compare numbers exactly, never coerce a
// non-number field, and reject a non-numeric bound.
func TestOrderComparisons(t *testing.T) {
	evt := model.Event{
		AppID: "sentry",
		Type:  "issue",
		Data:  json.RawMessage(`{"count":3,"big":9007199254740993,"neg":-2.5,"text":"3"}`),
	}

	mustMatch(t, cond("data.count", "gte", `3`), evt, true)
	mustMatch(t, cond("data.count", "gte", `4`), evt, false)
	mustMatch(t, cond("data.count", "gte", `2.5`), evt, true)
	mustMatch(t, cond("data.count", "lte", `3.0`), evt, true)
	mustMatch(t, cond("data.count", "lte", `2`), evt, false)
	mustMatch(t, cond("data.neg", "lte", `-2`), evt, true)
	mustMatch(t, cond("data.neg", "gte", `-2`), evt, false)

	// 2^53 and 2^53+1 are the same float64; the comparison must not round.
	mustMatch(t, cond("data.big", "gte", `9007199254740993`), evt, true)
	mustMatch(t, cond("data.big", "gte", `9007199254740994`), evt, false)
	mustMatch(t, cond("data.big", "lte", `9007199254740992`), evt, false)

	// A string field never satisfies an ordered comparison even when it looks numeric.
	mustMatch(t, cond("data.text", "gte", `3`), evt, false)
	// The bound itself must be a JSON number.
	mustError(t, cond("data.count", "gte", `"3"`), evt)
	mustError(t, cond("data.count", "lte", `null`), evt)
	mustMatch(t, cond("data.absent", "gte", `1`), evt, false) // valid bound, absent field never matches

	// A legal JSON number whose exponent is far past a fixed-size rational still
	// compares mathematically: the matcher neither errors nor drops the event.
	extreme := model.Event{
		AppID: "sentry",
		Type:  "issue",
		Data:  json.RawMessage(`{"huge":1e1000001,"tiny":1e-1000001,"negative":-1e1000001}`),
	}
	mustMatch(t, cond("data.huge", "gte", `0`), extreme, true)
	mustMatch(t, cond("data.huge", "gte", `1e1000000`), extreme, true)
	mustMatch(t, cond("data.huge", "lte", `1e1000000`), extreme, false)
	mustMatch(t, cond("data.huge", "eq", `10e1000000`), extreme, true)
	mustMatch(t, cond("data.tiny", "gte", `0`), extreme, true)
	mustMatch(t, cond("data.tiny", "lte", `0`), extreme, false)
	mustMatch(t, cond("data.tiny", "lte", `1e-1000000`), extreme, true)
	mustMatch(t, cond("data.tiny", "gte", `1e-1000000`), extreme, false)
	mustMatch(t, cond("data.negative", "lte", `0`), extreme, true)
	mustMatch(t, cond("data.negative", "gte", `-1e1000000`), extreme, false)
}

// TestPrefixOperator verifies prefix matching is string-only on both sides.
func TestPrefixOperator(t *testing.T) {
	evt := model.Event{
		AppID: "sentry",
		Type:  "issue",
		Data:  json.RawMessage(`{"title":"ReferenceError: boom","number":7,"nil":null}`),
	}

	mustMatch(t, cond("data.title", "prefix", `"Reference"`), evt, true)
	mustMatch(t, cond("data.title", "prefix", `"reference"`), evt, false)
	mustMatch(t, cond("data.title", "prefix", `""`), evt, true)
	mustMatch(t, cond("data.number", "prefix", `"7"`), evt, false)
	mustMatch(t, cond("data.nil", "prefix", `""`), evt, false)
	mustMatch(t, cond("data.absent", "prefix", `"x"`), evt, false)
	mustError(t, cond("data.title", "prefix", `7`), evt)
}

// TestUnknownOperatorRejected keeps an unsupported operator an error instead of
// a silent no-match.
func TestUnknownOperatorRejected(t *testing.T) {
	evt := model.Event{Data: json.RawMessage(`{"a":1}`)}
	mustError(t, cond("data.a", "contains", `1`), evt)
	mustError(t, cond("data.a", "regex", `"^1$"`), evt)
}
