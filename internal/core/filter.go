package core

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/arcadia/amg/internal/model"
)

// resolvePath traverses a nested structure (maps or slices) by dotted path.
// Returns (value, true) if found, (nil, false) if missing.
func resolvePath(v any, path string) (any, bool) {
	if path == "" {
		return v, true
	}
	parts := strings.Split(path, ".")
	curr := v
	for _, part := range parts {
		if curr == nil {
			return nil, false
		}
		switch m := curr.(type) {
		case map[string]any:
			val, ok := m[part]
			if !ok {
				return nil, false
			}
			curr = val
		default:
			return nil, false
		}
	}
	return curr, true
}

// normalizeNumber normalizes numeric types to float64 for strict numeric equality.
func normalizeNumber(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case float32:
		return float64(n), true
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	case int32:
		return float64(n), true
	case json.Number:
		f, err := n.Float64()
		return f, err == nil
	default:
		return 0, false
	}
}

// valuesEqual checks equality between an extracted event field value and a condition value.
// Handles strict type matching: numbers matched by value, strings by exact string, booleans, null.
func valuesEqual(a, b any) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}

	numA, isNumA := normalizeNumber(a)
	numB, isNumB := normalizeNumber(b)
	if isNumA && isNumB {
		return numA == numB
	}
	if isNumA != isNumB {
		return false
	}

	return fmt.Sprintf("%v", a) == fmt.Sprintf("%v", b)
}

// matchCondition tests a single condition against an event object.
func matchCondition(eventMap map[string]any, cond model.Condition) (bool, error) {
	val, ok := resolvePath(eventMap, cond.Path)
	if !ok {
		return false, nil // field missing -> does not match
	}

	var expected any
	dec := json.NewDecoder(strings.NewReader(string(cond.Value)))
	dec.UseNumber()
	if err := dec.Decode(&expected); err != nil {
		return false, fmt.Errorf("invalid condition value JSON: %w", err)
	}

	switch strings.ToLower(cond.Op) {
	case "eq":
		return valuesEqual(val, expected), nil
	case "in":
		slice, ok := expected.([]any)
		if !ok {
			return false, fmt.Errorf("condition op 'in' requires array value, got %T", expected)
		}
		for _, item := range slice {
			if valuesEqual(val, item) {
				return true, nil
			}
		}
		return false, nil
	default:
		return false, fmt.Errorf("unsupported condition op %q (only eq/in allowed)", cond.Op)
	}
}

// MatchesConditions checks if an event satisfies all conditions (AND semantics).
func MatchesConditions(event model.Event, conditions []model.Condition) (bool, error) {
	if len(conditions) == 0 {
		return true, nil
	}

	// Marshal event to map for dotted-path navigation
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
// Supports exact matching, "*", "prefix.*", and "prefix.>" hierarchy.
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
			return true // matches remaining tokens
		}
		if i >= len(evtParts) {
			return false
		}
		if sp == "*" {
			continue // matches exactly one token
		}
		if sp != evtParts[i] {
			return false
		}
	}

	return len(subParts) == len(evtParts)
}
