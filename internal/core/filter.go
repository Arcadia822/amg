package core

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/arcadia/amg/internal/model"
)

// resolvePath traverses a nested structure (maps) by dotted path.
// Returns (value, true) if the path exists (null included), (nil, false) if missing.
func resolvePath(v any, path string) (any, bool) {
	if path == "" {
		return v, true
	}
	parts := strings.Split(path, ".")
	curr := v
	for _, part := range parts {
		m, ok := curr.(map[string]any)
		if !ok {
			return nil, false
		}
		val, exists := m[part]
		if !exists {
			return nil, false
		}
		curr = val
	}
	return curr, true
}

// jsonEqual compares two JSON-decoded values using strict JSON type semantics.
//
//   - A JSON null only equals another null; a missing field is a separate case
//     handled by the caller before this is reached.
//   - Scalars compare only against the same JSON type, so boolean true never
//     equals string "true".
//   - Numbers compare exactly without any float64 conversion or rounding, so
//     integers beyond 2^53 are never conflated.
//   - Arrays and objects compare by deep structure, avoiding panics on untyped
//     values and matching Schema enum values that are themselves composites.
func jsonEqual(a, b any) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}

	switch av := a.(type) {
	case bool:
		bv, ok := b.(bool)
		return ok && av == bv
	case string:
		bv, ok := b.(string)
		return ok && av == bv
	case json.Number:
		bv, ok := b.(json.Number)
		return ok && numbersEqual(av, bv)
	case float64:
		bv, ok := b.(float64)
		return ok && av == bv
	case float32:
		bv, ok := b.(float32)
		return ok && av == bv
	case int:
		bv, ok := b.(int)
		return ok && av == bv
	case int64:
		bv, ok := b.(int64)
		return ok && av == bv
	case []any:
		bv, ok := b.([]any)
		if !ok || len(av) != len(bv) {
			return false
		}
		for i := range av {
			if !jsonEqual(av[i], bv[i]) {
				return false
			}
		}
		return true
	case map[string]any:
		bv, ok := b.(map[string]any)
		if !ok || len(av) != len(bv) {
			return false
		}
		for k, v := range av {
			other, exists := bv[k]
			if !exists || !jsonEqual(v, other) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// numbersEqual compares two JSON numbers for numeric equality without lossy
// float64 conversion. Integers are compared exactly; non-integral or very
// large values fall back to exact rational comparison.
func numbersEqual(a, b json.Number) bool {
	if ai, aErr := a.Int64(); aErr == nil {
		if bi, bErr := b.Int64(); bErr == nil {
			return ai == bi
		}
	}
	if cmp, ok := model.CompareJSONNumbers(a, b); ok {
		return cmp == 0
	}
	return a.String() == b.String()
}

// conditionOpList names every operator the matcher implements, for error text.
const conditionOpList = "eq, in, exists, gte, lte, prefix"

// supportedConditionOps is the single allowlist: an operator outside it is
// rejected instead of silently matching nothing.
var supportedConditionOps = map[string]bool{
	"eq":     true,
	"in":     true,
	"exists": true,
	"gte":    true,
	"lte":    true,
	"prefix": true,
}

// matchCondition tests a single condition against an event object.
//
// eq/in keep strict JSON type semantics. exists reports field presence, so a
// present null counts as present and only an absent path is missing. gte/lte
// compare numbers exactly, reject a non-numeric bound, and never match a
// non-numeric field. prefix is string-only on both sides.
func matchCondition(eventMap map[string]any, cond model.Condition) (bool, error) {
	op := strings.ToLower(cond.Op)
	if !supportedConditionOps[op] {
		return false, fmt.Errorf("unsupported condition op %q (supported: %s)", cond.Op, conditionOpList)
	}

	val, present := resolvePath(eventMap, cond.Path)

	var expected any
	dec := json.NewDecoder(strings.NewReader(string(cond.Value)))
	dec.UseNumber()
	if err := dec.Decode(&expected); err != nil {
		return false, fmt.Errorf("invalid condition value JSON: %w", err)
	}

	// exists is the only operator that can match an absent field, so it runs
	// before the presence guard.
	if op == "exists" {
		want, ok := expected.(bool)
		if !ok {
			return false, fmt.Errorf("condition op 'exists' requires boolean value, got %T", expected)
		}
		return present == want, nil
	}
	if !present {
		return false, nil // missing field never matches, and is distinct from JSON null
	}

	switch op {
	case "eq":
		return jsonEqual(val, expected), nil
	case "in":
		slice, ok := expected.([]any)
		if !ok {
			return false, fmt.Errorf("condition op 'in' requires array value, got %T", expected)
		}
		for _, item := range slice {
			if jsonEqual(val, item) {
				return true, nil
			}
		}
		return false, nil
	case "gte", "lte":
		bound, ok := expected.(json.Number)
		if !ok {
			return false, fmt.Errorf("condition op %q requires numeric value, got %T", op, expected)
		}
		actual, ok := val.(json.Number)
		if !ok {
			return false, nil // a non-numeric field never satisfies an order comparison
		}
		cmp, ok := model.CompareJSONNumbers(actual, bound)
		if !ok {
			return false, fmt.Errorf("condition op %q cannot compare %s with %s", op, actual, bound)
		}
		if op == "gte" {
			return cmp >= 0, nil
		}
		return cmp <= 0, nil
	case "prefix":
		prefix, ok := expected.(string)
		if !ok {
			return false, fmt.Errorf("condition op 'prefix' requires string value, got %T", expected)
		}
		text, ok := val.(string)
		if !ok {
			return false, nil // prefix is string-only on both sides
		}
		return strings.HasPrefix(text, prefix), nil
	default:
		return false, fmt.Errorf("unsupported condition op %q (supported: %s)", cond.Op, conditionOpList)
	}
}

// MatchesConditions checks if an event satisfies all conditions (AND semantics).
func MatchesConditions(event model.Event, conditions []model.Condition) (bool, error) {
	if len(conditions) == 0 {
		return true, nil
	}

	raw, err := json.Marshal(event)
	if err != nil {
		return false, err
	}
	var eventMap map[string]any
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.UseNumber()
	if err := dec.Decode(&eventMap); err != nil {
		return false, err
	}

	for _, cond := range conditions {
		matched, err := matchCondition(eventMap, cond)
		if err != nil {
			return false, err
		}
		if !matched {
			return false, nil
		}
	}
	return true, nil
}

// matchChannel checks if an event channel matches a subscription channel pattern.
// Supports exact matching, "*" (exactly one token), and a trailing ">" which must
// match at least one remaining token ("foo.>" does not match "foo").
func matchChannel(subChannel, eventChannel string) bool {
	if subChannel == "" || subChannel == "*" || subChannel == ">" {
		return true
	}
	if subChannel == eventChannel {
		return true
	}

	subParts := strings.Split(subChannel, ".")
	evtParts := strings.Split(eventChannel, ".")

	for i := range subParts {
		sp := subParts[i]
		if sp == ">" {
			if i != len(subParts)-1 {
				return false // ">" is only valid as the final token
			}
			return i < len(evtParts) // ">" requires at least one remaining token
		}
		if i >= len(evtParts) {
			return false
		}
		if sp == "*" {
			continue
		}
		if sp != evtParts[i] {
			return false
		}
	}

	return len(subParts) == len(evtParts)
}
