package plugin

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/arcadia/amg/pkg/model"
	"github.com/santhosh-tekuri/jsonschema/v6"
)

// Draft202012 is the only supported dialect. Apps must declare it explicitly.
const Draft202012 = "https://json-schema.org/draft/2020-12/schema"

// maxBotChannelIdempotencyWindowSeconds caps the deduplication window a
// bot_channel provider may declare. Core resends an ambiguous attempt only
// inside that window, so the declaration is an authorization to duplicate a
// message; one day is the longest guarantee Core will act on.
const maxBotChannelIdempotencyWindowSeconds = 86400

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
	if err := validateAppCapabilities(&app, validators, eventTypes); err != nil {
		return nil, fmt.Errorf("app %q: %w", app.ID, err)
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

// validateAppCapabilities checks every declared capability against the App's
// own compiled schema and delivery. An unknown name is an error instead of a
// silently ignored promise. A bot_channel must name the conversation shapes it
// implements and the inbound event types that carry a human's message; a
// declaration containing core must also name the conversation and
// direct-conversation fields Core needs to judge a reply receipt, and its
// deduplication window is bounded so a manifest cannot authorize resends past
// any real provider guarantee. Modes without core are provider facts: Core
// reports them but has no reply contract to apply.
func validateAppCapabilities(app *model.App, validators map[string]*FieldValidator, eventTypes []string) error {
	seen := make(map[string]bool, len(app.Capabilities))
	for i := range app.Capabilities {
		capability := &app.Capabilities[i]
		name := strings.TrimSpace(capability.Name)
		if name == "" {
			return fmt.Errorf("capability declaration requires a name")
		}
		if seen[name] {
			return fmt.Errorf("duplicate capability %q", name)
		}
		seen[name] = true
		if name != model.BotChannelCapability {
			return fmt.Errorf("unsupported capability %q: only %q is defined", name, model.BotChannelCapability)
		}
		modes, err := validateBotChannelModes(name, capability.Modes)
		if err != nil {
			return err
		}
		capability.Modes = modes
		core := slices.Contains(modes, model.BotChannelModeCore)

		if len(capability.InboundEventTypes) == 0 {
			return fmt.Errorf("capability %q requires inbound_event_types: the event types that carry a human's message", name)
		}
		inbound := make(map[string]bool, len(capability.InboundEventTypes))
		for _, eventType := range capability.InboundEventTypes {
			eventType = strings.TrimSpace(eventType)
			if eventType == "" {
				return fmt.Errorf("capability %q has an empty inbound event type", name)
			}
			if inbound[eventType] {
				return fmt.Errorf("capability %q declares inbound event type %q twice", name, eventType)
			}
			inbound[eventType] = true
			if len(eventTypes) > 0 && !slices.Contains(eventTypes, eventType) {
				return fmt.Errorf("capability %q inbound event type %q is not declared by the App schema", name, eventType)
			}
			// Core answers a core mode from an already running session, so a
			// type override to new-session-only cannot carry that contract.
			if core && !app.Delivery.SupportsMode(model.SubscriptionModeInSession, eventType) {
				return fmt.Errorf("capability %q inbound event type %q cannot be delivered in-session, so an active session cannot be woken by it", name, eventType)
			}
		}
		// Thread, group and group-thread routing is the App's own composition,
		// so Core does not demand fields it would never read. A value the
		// provider states anyway must still be real, and each half of a stated
		// reply contract is judged on its own: a provider that names only the
		// conversation is not claiming a direct-conversation proof.
		if conversation := strings.TrimSpace(capability.ConversationField); core || conversation != "" {
			if err := validateDataStringPath(capability.ConversationField, validators); err != nil {
				return fmt.Errorf("capability %q conversation_field: %w", name, err)
			}
		}
		if core || strings.TrimSpace(capability.DirectField) != "" || len(capability.DirectValues) > 0 {
			if err := validateDirectDeclaration(name, capability, validators); err != nil {
				return err
			}
		}
		// The deduplication window is what lets Core resend an attempt whose
		// outcome is unknown, so it is an authorization rather than a hint: a
		// negative value means nothing and a window beyond a day would outlive
		// any provider guarantee the declaration claims to rest on.
		window := capability.IdempotencyWindowSeconds
		if window < 0 {
			return fmt.Errorf("capability %q idempotency_window_seconds must not be negative, got %d", name, window)
		}
		if window > maxBotChannelIdempotencyWindowSeconds {
			return fmt.Errorf("capability %q idempotency_window_seconds %d exceeds the %d-second maximum", name, window, maxBotChannelIdempotencyWindowSeconds)
		}
	}
	return nil
}

// validateBotChannelModes normalizes the declared conversation shapes. The list
// is required and every entry must be a shape Core knows: advertising a shape
// Core cannot report would be a promise nothing reads.
func validateBotChannelModes(name string, raw []string) ([]string, error) {
	if len(raw) == 0 {
		return nil, fmt.Errorf("capability %q requires modes: %s", name, botChannelModeChoice())
	}
	seen := make(map[string]bool, len(raw))
	modes := make([]string, 0, len(raw))
	for _, declared := range raw {
		mode := strings.TrimSpace(declared)
		if !model.IsBotChannelMode(mode) {
			return nil, fmt.Errorf("capability %q has unsupported mode %q: %s", name, declared, botChannelModeChoice())
		}
		if seen[mode] {
			return nil, fmt.Errorf("capability %q declares mode %q twice", name, mode)
		}
		seen[mode] = true
		modes = append(modes, mode)
	}
	return modes, nil
}

// validateDirectDeclaration checks the pair that proves a one-to-one
// conversation: both halves must exist, name a string path below data, and hold
// non-empty distinct values.
func validateDirectDeclaration(name string, capability *model.AppCapability, validators map[string]*FieldValidator) error {
	directField := strings.TrimSpace(capability.DirectField)
	if directField == "" || len(capability.DirectValues) == 0 {
		return fmt.Errorf("capability %q requires direct_field and direct_values: without both, no inbound event can prove a direct conversation and every reply is refused", name)
	}
	if err := validateDataStringPath(capability.DirectField, validators); err != nil {
		return fmt.Errorf("capability %q direct_field: %w", name, err)
	}
	directValues := make(map[string]bool, len(capability.DirectValues))
	for _, value := range capability.DirectValues {
		value = strings.TrimSpace(value)
		if value == "" {
			return fmt.Errorf("capability %q direct_values contains an empty value", name)
		}
		if directValues[value] {
			return fmt.Errorf("capability %q declares direct value %q twice", name, value)
		}
		directValues[value] = true
	}
	return nil
}

func botChannelModeChoice() string {
	quoted := make([]string, 0, len(model.BotChannelModes()))
	for _, mode := range model.BotChannelModes() {
		quoted = append(quoted, fmt.Sprintf("%q", mode))
	}
	return "must be one of " + strings.Join(quoted, ", ")
}

// validateDataStringPath accepts one capability field path. It must be a dotted
// path below "data", declared by the App schema, and typed so it can actually
// yield the string Core compares. Whitespace is trimmed once and a path with
// inner whitespace or an empty segment is refused, so validation and
// consumption read the same value instead of one trimming what the other keeps.
func validateDataStringPath(raw string, validators map[string]*FieldValidator) error {
	path := strings.TrimSpace(raw)
	if path == "" {
		return fmt.Errorf("requires a data path naming a string property")
	}
	if path != raw || strings.ContainsAny(path, " \t\r\n") {
		return fmt.Errorf("%q must not contain whitespace", path)
	}
	if !strings.HasPrefix(path, "data.") {
		return fmt.Errorf("%q must be a data path below \"data\"", path)
	}
	for _, part := range strings.Split(strings.TrimPrefix(path, "data."), ".") {
		if part == "" {
			return fmt.Errorf("%q has an empty path segment", path)
		}
	}
	validator, ok := validators[path]
	if !ok {
		return fmt.Errorf("%q is not a declared schema property", path)
	}
	if !validatorAllowsString(validator) {
		return fmt.Errorf("%q is not declared as a string property", path)
	}
	return nil
}

// validatorAllowsString reports whether every conjunctive schema admits a
// string and, when a union exists, at least one member does too.
func validatorAllowsString(validator *FieldValidator) bool {
	allows := func(sch *jsonschema.Schema) bool {
		return slices.Contains(schemaTypes(sch), "string")
	}
	for _, sch := range validator.All {
		if !allows(sch) {
			return false
		}
	}
	if len(validator.Any) == 0 {
		return len(validator.All) > 0
	}
	for _, sch := range validator.Any {
		if allows(sch) {
			return true
		}
	}
	return false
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
