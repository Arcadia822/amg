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
