package plugin

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/arcadia/amg/pkg/model"
	"github.com/santhosh-tekuri/jsonschema/v6"
)

// Draft202012 is the only supported dialect. Apps must declare it explicitly.
const Draft202012 = "https://json-schema.org/draft/2020-12/schema"

// FieldValidator holds the compiled subschemas governing one field path.
// Every entry in All must validate (intersection: allOf, $ref plus siblings);
// if Any is non-empty at least one entry must validate (union: oneOf/anyOf).
type FieldValidator struct {
	All []*jsonschema.Schema
	Any []*jsonschema.Schema
}

// Validate applies intersection then union semantics to one field value.
// The compiled schemas enforce types, nullable type arrays, enum/const,
// items/minItems and all numeric bounds; nothing is re-implemented here.
func (fv *FieldValidator) Validate(v any) error {
	for _, s := range fv.All {
		if err := s.Validate(v); err != nil {
			return err
		}
	}
	if len(fv.Any) == 0 {
		return nil
	}
	var last error
	for _, s := range fv.Any {
		if err := s.Validate(v); err == nil {
			return nil
		} else {
			last = err
		}
	}
	if last == nil {
		last = fmt.Errorf("value satisfies no declared branch")
	}
	return last
}

// CompiledApp is an app whose schema was compiled once and whose catalog view
// was derived from that same compiled graph.
type CompiledApp struct {
	App        model.App
	RootSchema *jsonschema.Schema
	Fields     map[string]*FieldValidator
	// BranchFields maps a discriminated union selector (typically an event type)
	// to the field validators that apply when that branch is selected.
	BranchFields map[string]map[string]*FieldValidator
	// BranchPath is the envelope path of the discriminator field (usually "type").
	// It is empty when the schema declares no discriminated union.
	BranchPath string
	// CommonFields holds the paths declared outside every oneOf/anyOf branch:
	// root properties, allOf entries and $ref siblings. Their validators live in
	// Fields and hold for every branch, so selecting a branch narrows a field only
	// through BranchFields and never makes a common field unavailable.
	CommonFields map[string]bool
}

// CompileApp validates the app schema and delivery declaration, derives the catalog
// from the compiled graph, and caches compiled field validators.
func CompileApp(app model.App) (*CompiledApp, error) {
	if err := validateAppDelivery(app); err != nil {
		return nil, fmt.Errorf("app %q: %w", app.ID, err)
	}
	if err := validateAppSignature(app); err != nil {
		return nil, fmt.Errorf("app %q: %w", app.ID, err)
	}

	schema, err := normalizeSchema(app.Schema)
	if err != nil {
		return nil, fmt.Errorf("app %q: %w", app.ID, err)
	}

	root, err := CompileSchema(schema)
	if err != nil {
		return nil, fmt.Errorf("app %q root schema: %w", app.ID, err)
	}

	fields, eventTypes, validators, branches, branchPath, commonFields, err := deriveCatalog(root)
	if err != nil {
		return nil, fmt.Errorf("app %q schema catalog: %w", app.ID, err)
	}
	if len(validators) == 0 {
		return nil, fmt.Errorf("app %q schema declares no subscribable properties", app.ID)
	}

	app.Schema = schema
	app.Fields = fields
	if len(eventTypes) > 0 {
		app.EventTypes = eventTypes
	}

	// An ask-capable App answers questions with one declared event type, and the
	// question's correlation id is what a subscription filters answers by. Both
	// belong to the App's catalog view: the answer type has to be an event the
	// schema already admits, and correlation_id becomes a declared envelope field
	// so the forced in-session subscription Core creates for a question passes the
	// same catalog validation as any caller's subscription.
	if app.Ask != nil {
		answerType := strings.TrimSpace(app.Ask.AnswerType)
		if answerType == "" {
			return nil, fmt.Errorf("app %q ask: answer_type is required", app.ID)
		}
		if len(eventTypes) > 0 {
			declared := false
			for _, et := range eventTypes {
				if et == answerType {
					declared = true
					break
				}
			}
			if !declared {
				return nil, fmt.Errorf("app %q ask: answer_type %q is not a declared event type", app.ID, answerType)
			}
		}
		app.Ask.AnswerType = answerType
		if _, exists := validators["correlation_id"]; !exists {
			correlation, err := CompileSchema(json.RawMessage(`{"type":"string"}`))
			if err != nil {
				return nil, fmt.Errorf("app %q ask: correlation schema: %w", app.ID, err)
			}
			validators["correlation_id"] = &FieldValidator{All: []*jsonschema.Schema{correlation}}
			fields = append(fields, model.Field{
				Path:        "correlation_id",
				Type:        "string",
				Types:       []string{"string"},
				Description: "question correlation id stamped by Core on the answer event",
			})
			sort.Slice(fields, func(i, j int) bool { return fields[i].Path < fields[j].Path })
			app.Fields = fields
		}
	}

	for et := range app.Delivery.ByEventType {
		if len(eventTypes) > 0 {
			found := false
			for _, declared := range eventTypes {
				if declared == et {
					found = true
					break
				}
			}
			if !found {
				return nil, fmt.Errorf("app %q delivery by_event_type[%q]: unknown event type", app.ID, et)
			}
		}
	}
	return &CompiledApp{
		App:          app,
		RootSchema:   root,
		Fields:       validators,
		BranchFields: branches,
		BranchPath:   branchPath,
		CommonFields: commonFields,
	}, nil
}

func validateAppDelivery(app model.App) error {
	if len(app.Delivery.Modes) == 0 {
		return fmt.Errorf("missing delivery declaration: delivery.modes must be explicitly declared")
	}
	seen := make(map[string]bool)
	for _, m := range app.Delivery.Modes {
		m = strings.TrimSpace(m)
		if m != model.SubscriptionModeInSession && m != model.SubscriptionModeNewSession {
			return fmt.Errorf("unsupported delivery mode %q: must be %q or %q", m, model.SubscriptionModeInSession, model.SubscriptionModeNewSession)
		}
		if seen[m] {
			return fmt.Errorf("duplicate delivery mode %q", m)
		}
		seen[m] = true
	}
	defaultMode := strings.TrimSpace(app.Delivery.DefaultMode)
	if defaultMode == "" {
		return fmt.Errorf("missing delivery.default_mode: default mode must be explicitly declared")
	}
	if !seen[defaultMode] {
		return fmt.Errorf("default_mode %q is not in declared modes (%s)", defaultMode, strings.Join(app.Delivery.Modes, ", "))
	}
	for et, modes := range app.Delivery.ByEventType {
		if len(modes) == 0 {
			return fmt.Errorf("by_event_type[%q]: modes must not be empty", et)
		}
		etSeen := make(map[string]bool)
		for _, m := range modes {
			m = strings.TrimSpace(m)
			if !seen[m] {
				return fmt.Errorf("by_event_type[%q]: mode %q is not in app delivery modes (%s)", et, m, strings.Join(app.Delivery.Modes, ", "))
			}
			if etSeen[m] {
				return fmt.Errorf("by_event_type[%q]: duplicate mode %q", et, m)
			}
			etSeen[m] = true
		}
	}
	return nil
}

// validateAppSignature makes one signature declaration self-consistent at compile
// time. The gateway executes exactly the declared rule, so a scheme it cannot
// perform, a header it cannot read, or a secret name the App never declared would
// otherwise surface as a runtime refusal on the first real webhook.
func validateAppSignature(app model.App) error {
	sig := app.Signature
	if sig == nil {
		return nil
	}
	if strings.TrimSpace(sig.Header) == "" {
		return fmt.Errorf("signature.header must name the request header carrying the signature")
	}
	if !model.SupportsSignatureScheme(sig.Scheme) {
		return fmt.Errorf("signature.scheme %q is unsupported: must be one of %s", sig.Scheme, strings.Join(model.AppSignatureSchemes, ", "))
	}
	if strings.TrimSpace(sig.Secret) == "" {
		return fmt.Errorf("signature.secret must name the App credential holding the signing secret")
	}
	decl, declared := app.VaultDeclaration(sig.Secret)
	if !declared {
		return fmt.Errorf("signature.secret %q is not declared by the App in its credentials", sig.Secret)
	}
	if decl.Kind != model.VaultKindCredential {
		return fmt.Errorf("signature.secret %q is declared as a %s: a signing secret must be a credential", sig.Secret, decl.Kind)
	}
	for _, identity := range sig.Identity {
		if strings.TrimSpace(identity) == "" {
			return fmt.Errorf("signature.identity must name request headers, not an empty entry")
		}
	}
	return nil
}
func normalizeSchema(raw json.RawMessage) (json.RawMessage, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, fmt.Errorf("missing schema: every app must declare an explicit JSON Schema 2020-12")
	}

	var probe map[string]any
	if err := json.Unmarshal(trimmed, &probe); err != nil {
		return nil, fmt.Errorf("schema must be a JSON object: %w", err)
	}
	if probe == nil {
		return nil, fmt.Errorf("schema must be a JSON object, got null")
	}

	dialect, _ := probe["$schema"].(string)
	if dialect == "" {
		return nil, fmt.Errorf("schema must declare \"$schema\": %q explicitly", Draft202012)
	}
	if dialect != Draft202012 {
		return nil, fmt.Errorf("unsupported schema dialect %q, only %q is supported", dialect, Draft202012)
	}
	return json.RawMessage(trimmed), nil
}

// CompileSchema compiles one JSON Schema 2020-12 document. The returned graph is
// fully compiled: $ref targets are already resolved into *Schema pointers.
func CompileSchema(schemaRaw json.RawMessage) (*jsonschema.Schema, error) {
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(schemaRaw))
	if err != nil {
		return nil, fmt.Errorf("invalid json: %w", err)
	}

	compiler := jsonschema.NewCompiler()
	if err := compiler.AddResource("schema.json", doc); err != nil {
		return nil, fmt.Errorf("add schema resource: %w", err)
	}

	sch, err := compiler.Compile("schema.json")
	if err != nil {
		return nil, fmt.Errorf("compile schema: %w", err)
	}
	return sch, nil
}

// catalog accumulates derived information while walking the compiled graph.
type catalog struct {
	all        map[string][]*jsonschema.Schema
	any        map[string][]*jsonschema.Schema
	types      map[string]map[string]bool
	conj       map[string][]json.RawMessage // enums from conjunctive contributors
	disj       map[string][]json.RawMessage // enums seen only in union branches
	descrs     map[string]string
	branch     map[string]*catalog // discriminator value -> branch catalog
	branchPath string              // envelope path of the discriminator field
}

func newCatalog() *catalog {
	return &catalog{
		all:    map[string][]*jsonschema.Schema{},
		any:    map[string][]*jsonschema.Schema{},
		types:  map[string]map[string]bool{},
		conj:   map[string][]json.RawMessage{},
		disj:   map[string][]json.RawMessage{},
		descrs: map[string]string{},
		branch: map[string]*catalog{},
	}
}

func (c *catalog) add(path string, sch *jsonschema.Schema, disjunct bool) {
	if disjunct {
		c.any[path] = append(c.any[path], sch)
	} else {
		c.all[path] = append(c.all[path], sch)
	}
	if c.types[path] == nil {
		c.types[path] = map[string]bool{}
	}
	for _, t := range schemaTypes(sch) {
		c.types[path][t] = true
	}
	if c.descrs[path] == "" {
		c.descrs[path] = sch.Description
	}
	if e := schemaEnum(sch); len(e) > 0 {
		if disjunct {
			c.disj[path] = append(c.disj[path], e...)
		} else {
			c.conj[path] = append(c.conj[path], e...)
		}
	}
}

// walk traverses a compiled node. unionDepth counts enclosing oneOf/anyOf groups.
func (c *catalog) walk(prefix string, sch *jsonschema.Schema, unionDepth int, stack map[*jsonschema.Schema]bool) error {
	if sch == nil {
		return nil
	}
	if unionDepth > 1 {
		return fmt.Errorf("nested oneOf/anyOf at path %q cannot be flattened into a field catalog", prefix)
	}
	if sch.If != nil || sch.Then != nil || sch.Else != nil {
		return fmt.Errorf("if/then/else at path %q is not supported; express branches with oneOf discriminated by a type property", prefix)
	}
	if stack[sch] {
		return fmt.Errorf("recursive schema branch graph at path %q cannot be flattened into finite field paths", prefix)
	}
	stack[sch] = true
	defer delete(stack, sch)

	// A node with no nested properties is a value field: catalogue it whole so the
	// compiled schema (including $ref plus siblings) validates it as-is.
	if prefix != "" && len(sch.Properties) == 0 {
		c.add(prefix, sch, unionDepth > 0)
	}

	if sch.Ref != nil {
		if err := c.walk(prefix, sch.Ref, unionDepth, stack); err != nil {
			return err
		}
	}
	for _, sub := range sch.AllOf {
		if err := c.walk(prefix, sub, unionDepth, stack); err != nil {
			return err
		}
	}

	for _, group := range [][]*jsonschema.Schema{sch.AnyOf, sch.OneOf} {
		for _, branch := range group {
			if err := c.walk(prefix, branch, unionDepth+1, stack); err != nil {
				return err
			}
			keys := discriminatorValues(branch)
			if len(keys) == 0 {
				return fmt.Errorf("oneOf/anyOf at path %q has no type discriminator; a union without a type selector cannot be scoped to a selected event type", prefix)
			}
			discriminatorPath := "type"
			if prefix != "" {
				discriminatorPath = prefix + ".type"
			}
			if c.branchPath == "" {
				c.branchPath = discriminatorPath
			} else if c.branchPath != discriminatorPath {
				return fmt.Errorf("union at path %q uses discriminator %q but %q is already in use", prefix, discriminatorPath, c.branchPath)
			}
			sub := newCatalog()
			if err := sub.walk(prefix, branch, 1, map[*jsonschema.Schema]bool{}); err != nil {
				return err
			}
			for _, k := range keys {
				if existing, ok := c.branch[k]; ok {
					mergeCatalogs(existing, sub)
				} else {
					c.branch[k] = sub
				}
			}
		}
	}

	names := make([]string, 0, len(sch.Properties))
	for name := range sch.Properties {
		names = append(names, name)
	}
	sort.Strings(names)

	for _, name := range names {
		child := sch.Properties[name]
		if child == nil {
			continue
		}
		path := name
		if prefix != "" {
			path = prefix + "." + name
		}
		if err := c.walk(path, child, unionDepth, stack); err != nil {
			return err
		}
	}
	return nil
}

// discriminatorValues reads a union branch's `type` const/enum selector, following $ref.
func discriminatorValues(branch *jsonschema.Schema) []string {
	seen := map[*jsonschema.Schema]bool{}
	var values []string
	for cur := branch; cur != nil && !seen[cur]; {
		seen[cur] = true
		if typeProp, ok := cur.Properties["type"]; ok {
			for _, raw := range schemaEnum(typeProp) {
				var s string
				if json.Unmarshal(raw, &s) == nil {
					values = append(values, s)
				}
			}
		}
		cur = cur.Ref
	}
	return values
}

func mergeCatalogs(dst, src *catalog) {
	for path, v := range src.all {
		dst.all[path] = append(dst.all[path], v...)
	}
	for path, v := range src.any {
		dst.any[path] = append(dst.any[path], v...)
	}
	for path, set := range src.types {
		if dst.types[path] == nil {
			dst.types[path] = map[string]bool{}
		}
		for t := range set {
			dst.types[path][t] = true
		}
	}
	for path, v := range src.conj {
		dst.conj[path] = append(dst.conj[path], v...)
	}
	for path, v := range src.disj {
		dst.disj[path] = append(dst.disj[path], v...)
	}
	for path, d := range src.descrs {
		if dst.descrs[path] == "" {
			dst.descrs[path] = d
		}
	}
	for k, sub := range src.branch {
		if existing, ok := dst.branch[k]; ok {
			mergeCatalogs(existing, sub)
		} else {
			dst.branch[k] = sub
		}
	}
}

// deriveCatalog walks the compiled root and produces fields, event types, field
// validators, discriminated branch catalogs, and the paths declared outside every
// union branch.
func deriveCatalog(root *jsonschema.Schema) ([]model.Field, []string, map[string]*FieldValidator, map[string]map[string]*FieldValidator, string, map[string]bool, error) {
	c := newCatalog()
	if err := c.walk("", root, 0, map[*jsonschema.Schema]bool{}); err != nil {
		return nil, nil, nil, nil, "", nil, err
	}

	// A conjunctive contribution is declared outside every union branch: it holds
	// for every branch, so selecting one never makes the path unavailable.
	commonFields := make(map[string]bool, len(c.all))
	seen := map[string]bool{}
	var paths []string
	for p := range c.all {
		commonFields[p] = true
		if !seen[p] {
			seen[p] = true
			paths = append(paths, p)
		}
	}
	for p := range c.any {
		if !seen[p] {
			seen[p] = true
			paths = append(paths, p)
		}
	}
	sort.Strings(paths)

	validators := make(map[string]*FieldValidator, len(paths))
	fields := make([]model.Field, 0, len(paths))
	var eventTypes []string

	for _, path := range paths {
		types := sortedTypes(c.types[path])
		anySchemas := c.any[path]
		if commonFields[path] && path != c.branchPath {
			anySchemas = nil
		}
		validators[path] = &FieldValidator{All: c.all[path], Any: anySchemas}

		field := model.Field{
			Path:        path,
			Type:        primaryType(types),
			Types:       types,
			Description: c.descrs[path],
			Enum:        mergeEnums(c.conj[path], c.disj[path]),
		}
		fields = append(fields, field)

		if path == "type" {
			for _, raw := range field.Enum {
				var s string
				if json.Unmarshal(raw, &s) == nil {
					eventTypes = append(eventTypes, s)
				}
			}
		}
	}

	branches := map[string]map[string]*FieldValidator{}
	for key, sub := range c.branch {
		fv := map[string]*FieldValidator{}
		for path, all := range sub.all {
			fv[path] = &FieldValidator{All: all, Any: sub.any[path]}
		}
		for path, anyV := range sub.any {
			if _, ok := fv[path]; !ok {
				fv[path] = &FieldValidator{Any: anyV}
			}
		}
		if len(fv) > 0 {
			branches[key] = fv
		}
	}

	return fields, eventTypes, validators, branches, c.branchPath, commonFields, nil
}

// mergeEnums prefers conjunctive enum values; when a path only appears inside
// union branches, the deduplicated union of those branch enums is shown instead.
func mergeEnums(conj, disj []json.RawMessage) []json.RawMessage {
	src := conj
	if len(src) == 0 {
		src = disj
	}
	if len(src) == 0 {
		return nil
	}
	seen := map[string]bool{}
	out := make([]json.RawMessage, 0, len(src))
	for _, raw := range src {
		key := string(bytes.TrimSpace(raw))
		if seen[key] {
			continue
		}
		seen[key] = true
		out = append(out, raw)
	}
	return out
}

func schemaTypes(sch *jsonschema.Schema) []string {
	if sch.Types != nil && !sch.Types.IsEmpty() {
		return sch.Types.ToStrings()
	}
	set := map[string]bool{}
	for _, raw := range schemaEnum(sch) {
		if t := jsonKind(raw); t != "" {
			set[t] = true
		}
	}
	return sortedTypes(set)
}

func schemaEnum(sch *jsonschema.Schema) []json.RawMessage {
	var out []json.RawMessage
	if sch.Enum != nil {
		for _, v := range sch.Enum.Values {
			out = append(out, mustMarshal(v))
		}
	}
	if sch.Const != nil {
		out = append(out, mustMarshal(*sch.Const))
	}
	return out
}

func mustMarshal(v any) json.RawMessage {
	b, err := json.Marshal(v)
	if err != nil {
		return json.RawMessage("null")
	}
	return b
}

func jsonKind(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return ""
	}
	switch trimmed[0] {
	case '"':
		return "string"
	case '{':
		return "object"
	case '[':
		return "array"
	case 't', 'f':
		return "boolean"
	case 'n':
		return "null"
	}
	return "number"
}

var typeOrder = []string{"string", "number", "integer", "boolean", "object", "array"}

func primaryType(types []string) string {
	for _, want := range typeOrder {
		for _, t := range types {
			if t == want {
				return t
			}
		}
	}
	for _, t := range types {
		if t != "null" {
			return t
		}
	}
	if len(types) > 0 {
		return types[0]
	}
	return ""
}

func sortedTypes(set map[string]bool) []string {
	if len(set) == 0 {
		return nil
	}
	out := make([]string, 0, len(set))
	for t := range set {
		out = append(out, t)
	}
	sort.Strings(out)
	return out
}

// BuildEventInstance renders an Event as a JSON-shaped map for root-schema validation.
func BuildEventInstance(ev model.Event) map[string]any {
	instance := map[string]any{
		"id":          ev.ID,
		"app_id":      ev.AppID,
		"type":        ev.Type,
		"channel":     ev.Channel,
		"dedup_key":   ev.DedupKey,
		"merge_key":   ev.MergeKey,
		"occurred_at": ev.OccurredAt.Format("2006-01-02T15:04:05Z07:00"),
		"received_at": ev.ReceivedAt.Format("2006-01-02T15:04:05Z07:00"),
		"summary": map[string]any{
			"title": ev.Summary.Title,
			"body":  ev.Summary.Body,
		},
		"source": map[string]any{
			"platform": ev.Source.Platform,
			"verified": ev.Source.Verified,
			"headers":  ev.Source.Headers,
		},
	}

	if len(ev.Data) > 0 {
		dec := json.NewDecoder(bytes.NewReader(ev.Data))
		dec.UseNumber()
		var data any
		if err := dec.Decode(&data); err == nil {
			instance["data"] = data
		} else {
			instance["data"] = string(ev.Data)
		}
	} else {
		instance["data"] = map[string]any{}
	}
	return instance
}
