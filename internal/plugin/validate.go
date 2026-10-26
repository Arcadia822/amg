package plugin

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/arcadia/amg/internal/model"
	"github.com/santhosh-tekuri/jsonschema/v6"
)

// conditionOpList names every operator the validator and matcher implement, for
// error text. An operator outside supportedConditionOps is rejected instead of
// being accepted and silently matching nothing.
const conditionOpList = "eq, in, exists, gte, lte, prefix"

var supportedConditionOps = map[string]bool{
	"eq":     true,
	"in":     true,
	"exists": true,
	"gte":    true,
	"lte":    true,
	"prefix": true,
}

// ValidateCompiledConditions validates conditions against the compiled app catalog.
// Field values are validated by the compiled subschemas themselves, so declared
// types, nullable type arrays, enums, const, items/minItems and numeric bounds are
// all enforced without re-implementing JSON Schema.
func ValidateCompiledConditions(c *CompiledApp, conditions []model.Condition) error {
	selected := selectedBranches(c, conditions)

	for i, cond := range conditions {
		if !supportedConditionOps[cond.Op] {
			return fmt.Errorf("condition[%d]: invalid operator %q, supported operators are %s", i, cond.Op, conditionOpList)
		}
		if cond.Path == "" {
			return fmt.Errorf("condition[%d]: empty field path", i)
		}

		fv, ok := c.Fields[cond.Path]
		if !ok {
			return fmt.Errorf("condition[%d]: unknown field path %q for app %q", i, cond.Path, c.App.ID)
		}
		if err := validateConditionValue(i, cond.Path, cond.Op, fv, cond.Value); err != nil {
			return err
		}

		// A selected discriminated type narrows the condition: a field the
		// selection scopes is validated against the union of the selected
		// branches, a field declared outside the union stays governed by the
		// catalog view above, and a field only an excluded branch declares is
		// rejected.
		branch, err := branchValidator(c, selected, cond.Path)
		if err != nil {
			return fmt.Errorf("condition[%d]: %w", i, err)
		}
		if branch == nil {
			continue
		}
		if err := validateConditionValue(i, cond.Path, cond.Op, branch, cond.Value); err != nil {
			return err
		}
	}
	return nil
}

// selectedBranches returns the union branch keys named by type eq/in conditions.
// It returns nil when the schema declares no discriminated union.
func selectedBranches(c *CompiledApp, conditions []model.Condition) map[string]bool {
	if c.BranchPath == "" || len(c.BranchFields) == 0 {
		return nil
	}
	selected := map[string]bool{}
	for _, cond := range conditions {
		if cond.Path != c.BranchPath {
			continue
		}
		switch cond.Op {
		case "eq":
			var s string
			if json.Unmarshal(cond.Value, &s) == nil {
				selected[s] = true
			}
		case "in":
			var arr []string
			if json.Unmarshal(cond.Value, &arr) == nil {
				for _, s := range arr {
					selected[s] = true
				}
			}
		}
	}
	if len(selected) == 0 {
		return nil
	}
	return selected
}

// branchValidator returns the validator the selected union branches impose on one
// field path, or nil when the path is not scoped to a branch.
//
// A path declared outside the union (CommonFields) holds for every branch and is
// governed by the root catalog view; it is only constrained further if EVERY
// selected branch explicitly declares a branch-specific restriction for it.
// If any selected branch does not declare the path, that branch permits any
// value allowed by the common view, so no branch constraint applies.
//
// For a branch-local field, at least one selected branch must declare it; if none
// does and an unselected branch declares it, the field is rejected.
func branchValidator(c *CompiledApp, selected map[string]bool, path string) (*FieldValidator, error) {
	if len(selected) == 0 || c.BranchPath == "" || path == c.BranchPath {
		return nil, nil
	}

	if c.CommonFields[path] {
		var union []*jsonschema.Schema
		for _, t := range sortedKeys(selected) {
			branch, ok := c.BranchFields[t]
			if !ok {
				return nil, fmt.Errorf("selected type %q has no discriminated branch schema", t)
			}
			fv, ok := branch[path]
			if !ok {
				return nil, nil
			}
			union = append(union, fv.All...)
			union = append(union, fv.Any...)
		}
		if len(union) > 0 {
			return &FieldValidator{Any: union}, nil
		}
		return nil, nil
	}

	var union []*jsonschema.Schema
	available := false
	for _, t := range sortedKeys(selected) {
		branch, ok := c.BranchFields[t]
		if !ok {
			return nil, fmt.Errorf("selected type %q has no discriminated branch schema", t)
		}
		if fv, ok := branch[path]; ok {
			available = true
			union = append(union, fv.All...)
			union = append(union, fv.Any...)
		}
	}
	if available {
		return &FieldValidator{Any: union}, nil
	}

	for t, branch := range c.BranchFields {
		if selected[t] {
			continue
		}
		if _, ok := branch[path]; ok {
			return nil, fmt.Errorf("field %q is not available for selected type(s) %s", path, strings.Join(sortedKeys(selected), ", "))
		}
	}
	return nil, nil
}

func sortedKeys(set map[string]bool) []string {
	out := make([]string, 0, len(set))
	for k := range set {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// validateConditionValue checks one condition value against a field validator.
// eq and in keep their strict schema semantics. exists carries the predicate
// itself, so it only has to be an explicit boolean. gte/lte require a JSON
// number and prefix requires a JSON string, and the bound is then validated by
// the compiled subschemas exactly like an eq value, so a bound a field could
// never hold is refused at subscription time.
func validateConditionValue(idx int, path, op string, fv *FieldValidator, raw json.RawMessage) error {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return fmt.Errorf("condition[%d] (%s %s): empty value", idx, path, op)
	}

	if op == "in" {
		var arr []json.RawMessage
		if err := json.Unmarshal(trimmed, &arr); err != nil {
			return fmt.Errorf("condition[%d] (%s in): operator \"in\" requires a JSON array, got %s", idx, path, string(trimmed))
		}
		if len(arr) == 0 {
			return fmt.Errorf("condition[%d] (%s in): operator \"in\" requires a non-empty JSON array", idx, path)
		}
		for j, elem := range arr {
			value, err := jsonschema.UnmarshalJSON(bytes.NewReader(elem))
			if err != nil {
				return fmt.Errorf("condition[%d] (%s in): element [%d] is not valid JSON: %w", idx, path, j, err)
			}
			if err := fv.Validate(value); err != nil {
				return fmt.Errorf("condition[%d] (%s in): element [%d] %s violates schema: %w", idx, path, j, string(elem), err)
			}
		}
		return nil
	}

	value, err := jsonschema.UnmarshalJSON(bytes.NewReader(trimmed))
	if err != nil {
		return fmt.Errorf("condition[%d] (%s %s): value is not valid JSON: %w", idx, path, op, err)
	}

	switch op {
	case "exists":
		if _, ok := value.(bool); !ok {
			return fmt.Errorf("condition[%d] (%s exists): operator \"exists\" requires a JSON boolean, got %s", idx, path, string(trimmed))
		}
		return nil
	case "gte", "lte":
		if _, ok := value.(json.Number); !ok {
			return fmt.Errorf("condition[%d] (%s %s): operator %q requires a JSON number, got %s", idx, path, op, op, string(trimmed))
		}
	case "prefix":
		if _, ok := value.(string); !ok {
			return fmt.Errorf("condition[%d] (%s prefix): operator \"prefix\" requires a JSON string, got %s", idx, path, string(trimmed))
		}
	}

	if err := fv.Validate(value); err != nil {
		return fmt.Errorf("condition[%d] (%s %s): value %s violates schema: %w", idx, path, op, string(trimmed), err)
	}
	return nil
}

// ExpandTemplateCompiled validates parameters and substitutes them into template
// conditions. Missing parameters, undeclared parameters and type/enum violations
// are rejected; the expanded conditions are validated before being returned.
func ExpandTemplateCompiled(c *CompiledApp, tmplID string, params map[string]json.RawMessage) ([]model.Condition, error) {
	var tmpl *model.RuleTemplate
	for i := range c.App.Templates {
		if c.App.Templates[i].ID == tmplID {
			tmpl = &c.App.Templates[i]
			break
		}
	}
	if tmpl == nil {
		return nil, fmt.Errorf("template %q not found in app %q", tmplID, c.App.ID)
	}

	declared := make(map[string]bool, len(tmpl.Parameters))
	for _, p := range tmpl.Parameters {
		declared[p.Path] = true
	}
	for key := range params {
		if !declared[key] {
			return nil, fmt.Errorf("unknown parameter %q for template %q", key, tmplID)
		}
	}

	// The template's own type conditions already select a branch, so a branch-
	// scoped parameter must also be legal for that selection while a parameter
	// declared outside the union keeps the catalog view.
	selected := selectedBranches(c, tmpl.Conditions)

	values := make(map[string]json.RawMessage, len(tmpl.Parameters))
	for _, p := range tmpl.Parameters {
		raw, ok := params[p.Path]
		if !ok || len(bytes.TrimSpace(raw)) == 0 {
			return nil, fmt.Errorf("missing required parameter %q for template %q", p.Path, tmplID)
		}
		fv, ok := c.Fields[p.Path]
		if !ok {
			return nil, fmt.Errorf("parameter %q is not a declared field of app %q", p.Path, c.App.ID)
		}
		branch, err := branchValidator(c, selected, p.Path)
		if err != nil {
			return nil, fmt.Errorf("template %q parameter %q: %w", tmplID, p.Path, err)
		}
		value, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
		if err != nil {
			return nil, fmt.Errorf("parameter %q is not valid JSON: %w", p.Path, err)
		}
		if err := fv.Validate(value); err != nil {
			return nil, fmt.Errorf("parameter %q value %s violates schema: %w", p.Path, string(raw), err)
		}
		if branch != nil {
			if err := branch.Validate(value); err != nil {
				return nil, fmt.Errorf("parameter %q value %s violates the selected type schema: %w", p.Path, string(raw), err)
			}
		}
		values[p.Path] = bytes.TrimSpace(raw)
	}

	expanded := make([]model.Condition, len(tmpl.Conditions))
	for i, cond := range tmpl.Conditions {
		value, err := substituteParams(cond.Value, values)
		if err != nil {
			return nil, fmt.Errorf("template %q condition[%d]: %w", tmplID, i, err)
		}
		expanded[i] = model.Condition{Path: cond.Path, Op: cond.Op, Value: value}
	}

	if err := ValidateCompiledConditions(c, expanded); err != nil {
		return nil, fmt.Errorf("expanded template %q is invalid: %w", tmplID, err)
	}
	return expanded, nil
}

// substituteParams replaces a single {{field.path}} placeholder with the raw JSON
// of the matching parameter; other values are returned unchanged.
func substituteParams(value json.RawMessage, params map[string]json.RawMessage) (json.RawMessage, error) {
	trimmed := bytes.TrimSpace(value)
	if len(trimmed) < 2 || trimmed[0] != '"' || trimmed[len(trimmed)-1] != '"' {
		return value, nil
	}

	var literal string
	if err := json.Unmarshal(trimmed, &literal); err != nil {
		return nil, fmt.Errorf("decode value: %w", err)
	}
	literal = strings.TrimSpace(literal)
	if !strings.HasPrefix(literal, "{{") || !strings.HasSuffix(literal, "}}") {
		return value, nil
	}

	key := strings.TrimSpace(strings.TrimSuffix(strings.TrimPrefix(literal, "{{"), "}}"))
	raw, ok := params[key]
	if !ok {
		return nil, fmt.Errorf("placeholder {{%s}} has no matching parameter", key)
	}
	return raw, nil
}

// ExtractPathValue navigates the full event envelope: top-level metadata fields and
// "data.<path>" payload fields. Root-level fallbacks are intentionally absent.
func ExtractPathValue(event model.Event, path string) (any, bool) {
	switch path {
	case "id":
		return event.ID, true
	case "app_id":
		return event.AppID, true
	case "type":
		return event.Type, true
	case "channel":
		return event.Channel, true
	case "dedup_key":
		return event.DedupKey, true
	case "merge_key":
		return event.MergeKey, true
	}

	if !strings.HasPrefix(path, "data.") || len(event.Data) == 0 {
		return nil, false
	}

	dec := json.NewDecoder(bytes.NewReader(event.Data))
	dec.UseNumber()
	var dataMap map[string]any
	if err := dec.Decode(&dataMap); err != nil {
		return nil, false
	}

	var current any = dataMap
	for _, part := range strings.Split(strings.TrimPrefix(path, "data."), ".") {
		m, ok := current.(map[string]any)
		if !ok {
			return nil, false
		}
		val, exists := m[part]
		if !exists {
			return nil, false
		}
		current = val
	}
	return current, true
}

// MatchCondition evaluates a condition against an event. A missing field never
// matches an eq, in, gte, lte or prefix condition; a present null only matches
// an explicit null value. exists reports presence, so a present null exists and
// only an absent path is missing.
func MatchCondition(cond model.Condition, event model.Event) bool {
	actual, present := ExtractPathValue(event, cond.Path)

	switch cond.Op {
	case "exists":
		return matchExists(present, cond.Value)
	case "eq":
		return present && matchEqual(actual, cond.Value)
	case "in":
		return present && matchIn(actual, cond.Value)
	case "gte", "lte":
		return matchOrder(present, actual, cond.Value, cond.Op)
	case "prefix":
		return matchPrefix(present, actual, cond.Value)
	default:
		return false
	}
}

func matchEqual(actual any, expectedRaw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(expectedRaw)
	if actual == nil {
		return bytes.Equal(trimmed, []byte("null"))
	}
	expected, err := jsonschema.UnmarshalJSON(bytes.NewReader(trimmed))
	if err != nil {
		return false
	}
	return equalJSON(actual, expected)
}

func matchIn(actual any, expectedRaw json.RawMessage) bool {
	if actual == nil {
		return false
	}
	var arr []json.RawMessage
	if err := json.Unmarshal(expectedRaw, &arr); err != nil {
		return false
	}
	for _, item := range arr {
		if matchEqual(actual, item) {
			return true
		}
	}
	return false
}

// matchExists reports whether the field's presence equals the declared boolean.
func matchExists(present bool, expectedRaw json.RawMessage) bool {
	var want bool
	if err := json.Unmarshal(expectedRaw, &want); err != nil {
		return false
	}
	return present == want
}

// matchOrder compares a numeric field with a numeric bound exactly, without any
// float64 conversion. A non-numeric field or bound never matches.
func matchOrder(present bool, actual any, expectedRaw json.RawMessage, op string) bool {
	if !present {
		return false
	}
	bound, ok := decodeJSONNumber(expectedRaw)
	if !ok {
		return false
	}
	number, ok := toJSONNumber(actual)
	if !ok {
		return false
	}
	cmp, ok := model.CompareJSONNumbers(number, bound)
	if !ok {
		return false
	}
	if op == "gte" {
		return cmp >= 0
	}
	return cmp <= 0
}

// matchPrefix matches a string field against a string prefix; another JSON type
// on either side never matches.
func matchPrefix(present bool, actual any, expectedRaw json.RawMessage) bool {
	if !present {
		return false
	}
	var prefix string
	if err := json.Unmarshal(expectedRaw, &prefix); err != nil {
		return false
	}
	text, ok := actual.(string)
	if !ok {
		return false
	}
	return strings.HasPrefix(text, prefix)
}

// decodeJSONNumber decodes a raw JSON literal that must be a number.
func decodeJSONNumber(raw json.RawMessage) (json.Number, bool) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return "", false
	}
	n, ok := v.(json.Number)
	return n, ok
}

// equalJSON compares JSON values without using Go == on maps/slices. Numbers
// compare exactly, with no float64 conversion, so integers beyond 2^53 never
// conflate; everything else compares by canonical encoding.
func equalJSON(a, b any) bool {
	an, aIsNum := toJSONNumber(a)
	bn, bIsNum := toJSONNumber(b)
	if aIsNum || bIsNum {
		if !aIsNum || !bIsNum {
			return false
		}
		if cmp, ok := model.CompareJSONNumbers(an, bn); ok {
			return cmp == 0
		}
		return an.String() == bn.String()
	}

	ab, errA := json.Marshal(a)
	bb, errB := json.Marshal(b)
	if errA != nil || errB != nil {
		return false
	}
	return bytes.Equal(ab, bb)
}

func toJSONNumber(v any) (json.Number, bool) {
	switch n := v.(type) {
	case json.Number:
		return n, true
	case float64:
		return json.Number(fmt.Sprintf("%v", n)), true
	case int:
		return json.Number(fmt.Sprintf("%d", n)), true
	case int64:
		return json.Number(fmt.Sprintf("%d", n)), true
	}
	return "", false
}
