package smokelib

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
)

// ---------------------------------------------------------------------------
// CLI surface
// ---------------------------------------------------------------------------

func (r *runner) checkCLI(e *env, f *fixture) {
	if !r.group("cli.transport") {
		return
	}
	evidence := map[string]any{}

	register := map[string]any{
		"id":        "smoke-cli-session",
		"kind":      "session",
		"title":     "Smoke CLI Session",
		"harness":   "omp",
		"workspace": e.workspace,
		"status":    "active",
		"connected": true,
	}
	raw, err := json.Marshal(register)
	if err != nil {
		r.fail("cli.session_register_end", "marshal session: "+err.Error(), nil)
		return
	}
	out, err := e.cli("session", "register", "--url", e.gw.url, "--json", string(raw))
	if err != nil {
		r.fail("cli.session_register_end", "cli session register: "+err.Error(), nil)
		return
	}
	evidence["register_output"] = strings.TrimSpace(string(out))
	if _, err := e.cli("session", "end", "smoke-cli-session", "--url", e.gw.url); err != nil {
		r.fail("cli.session_register_end", "cli session end: "+err.Error(), evidence)
		return
	}
	subs, err := e.uiSubscribers()
	if err != nil {
		r.fail("cli.session_register_end", "read subscribers: "+err.Error(), evidence)
		return
	}
	ended := false
	for _, sub := range subs {
		if sub.ID == "smoke-cli-session" && sub.Status == "ended" {
			ended = true
		}
	}
	if !ended {
		r.fail("cli.session_register_end", "session registered through the CLI is not ended after `amg session end`", evidence)
		return
	}
	r.pass("cli.session_register_end", "amg session register/end created and ended smoke-cli-session", evidence)

	agentSettings := map[string]any{
		"title":    "Smoke CLI Agent",
		"settings": map[string]any{"harness": "omp", "workspace": e.workspace, "args": []string{}},
	}
	raw, err = json.Marshal(agentSettings)
	if err != nil {
		r.fail("cli.agent_set", "marshal agent: "+err.Error(), nil)
		return
	}
	if _, err := e.cli("agent", "set", "smoke-cli-agent", "--url", e.gw.url, "--json", string(raw)); err != nil {
		r.fail("cli.agent_set", "cli agent set: "+err.Error(), nil)
		return
	}
	subs, err = e.uiSubscribers()
	if err != nil {
		r.fail("cli.agent_set", "read subscribers: "+err.Error(), nil)
		return
	}
	foundAgent := false
	for _, sub := range subs {
		if sub.ID == "smoke-cli-agent" && sub.Kind == "agent" {
			foundAgent = true
		}
	}
	if !foundAgent {
		r.fail("cli.agent_set", "amg agent set did not register an agent subscriber", nil)
		return
	}
	r.pass("cli.agent_set", "amg agent set registered smoke-cli-agent with harness/workspace/args", map[string]any{"subscribers": len(subs)})

	// The unified management route replaces `rule put/delete` with
	// `subscription put/delete` for the same durable rows, and every newly
	// created new-session snapshot names the Runtime target.
	if e.runtime.id == "" {
		r.unconfirmed("cli.subscription_put_delete", runtimePrereqReason)
		return
	}
	subscriptionBody := durableNewSessionBody("smoke-cli-agent", "github",
		[]any{eqCondition("type", "push")}, false, false, e.runtime.id, e.runtime.harness, e.ompWS, "cli subscription smoke check")
	raw, err = json.Marshal(subscriptionBody)
	if err != nil {
		r.fail("cli.subscription_put_delete", "marshal subscription: "+err.Error(), nil)
		return
	}
	if _, err := e.cli("subscription", "put", "smoke-cli-subscription", "--url", e.gw.url, "--json", string(raw)); err != nil {
		r.fail("cli.subscription_put_delete", "cli subscription put: "+err.Error(), nil)
		return
	}
	stored, found, err := e.subscriptionByID("smoke-cli-subscription")
	evidence = map[string]any{"stored": stored, "found": found}
	if err != nil {
		r.fail("cli.subscription_put_delete", "read subscriptions: "+err.Error(), evidence)
		return
	}
	switch {
	case !found:
		r.fail("cli.subscription_put_delete",
			"amg subscription put did not make the durable row visible on GET /api/v1/subscriptions", evidence)
		return
	case stored.Mode != modeNewSession || stored.App != "github" || stored.OwnerID != "smoke-cli-agent":
		r.fail("cli.subscription_put_delete",
			fmt.Sprintf("stored row is mode=%q app=%q owner=%q", stored.Mode, stored.App, stored.OwnerID), evidence)
		return
	case stored.Enabled:
		r.fail("cli.subscription_put_delete", "amg subscription put ignored enabled=false", evidence)
		return
	case stored.NewSessionSetup == nil || stored.NewSessionSetup.Harness != "omp" ||
		stored.NewSessionSetup.Workspace != e.ompWS || stored.NewSessionSetup.Instruction == "":
		r.fail("cli.subscription_put_delete", "the durable row did not keep its new-session setup snapshot", evidence)
		return
	}
	// The retired management route must be gone: the unified route is the only
	// one a local operator can drive.
	legacyStatus, _, legacyErr := e.getJSON("/api/v1/persistent-rules", nil)
	evidence["legacy_route_status"] = legacyStatus
	evidence["legacy_route_error"] = errText(legacyErr)
	if legacyErr != nil || legacyStatus != http.StatusNotFound {
		r.fail("cli.subscription_put_delete",
			fmt.Sprintf("the removed legacy management route must answer 404, got status=%d err=%v", legacyStatus, legacyErr), evidence)
		return
	}
	if _, err := e.cli("subscription", "delete", "smoke-cli-subscription", "--url", e.gw.url); err != nil {
		r.fail("cli.subscription_put_delete", "cli subscription delete: "+err.Error(), nil)
		return
	}
	cancelled, stillThere, err := e.subscriptionByID("smoke-cli-subscription")
	evidence["after_delete"] = cancelled
	if err != nil {
		r.fail("cli.subscription_put_delete", "re-read subscriptions: "+err.Error(), evidence)
		return
	}
	if !stillThere || cancelled.Status != "cancelled" || cancelled.Enabled || cancelled.TerminatedAt == "" {
		r.fail("cli.subscription_put_delete", "amg subscription delete did not retain a disabled cancelled fact with terminated_at", evidence)
		return
	}
	r.pass("cli.subscription_put_delete",
		"amg subscription put/delete created and cancelled smoke-cli-subscription through the unified management route", evidence)
}

// ---------------------------------------------------------------------------
// sessions
// ---------------------------------------------------------------------------

func (r *runner) checkSessions(e *env, f *fixture) {
	if !r.group("session.register") {
		return
	}
	evidence := map[string]any{}
	type want struct {
		id    string
		title string
		dest  *string
	}
	targets := []want{
		{"smoke-sess-a", "Smoke Session A", &f.sessA},
		{"smoke-sess-b", "Smoke Session B", &f.sessB},
		{"smoke-sess-c", "Smoke Session C (number precision)", &f.sessC},
		{"smoke-sess-e", "Smoke Session E (number control)", &f.sessE},
		{"smoke-sess-d", "Smoke Session D (template exact match)", &f.sessD},
	}
	registered := []string{}
	for _, target := range targets {
		sub, err := e.registerSession(target.id, target.title)
		if err != nil {
			r.fail("session.register_independent_sessions", fmt.Sprintf("register %s: %v", target.id, err), evidence)
			return
		}
		if sub.Kind != "session" || sub.Status != "active" || !sub.Connected {
			r.fail("session.register_independent_sessions",
				fmt.Sprintf("session %s registered as kind=%q status=%q connected=%v", sub.ID, sub.Kind, sub.Status, sub.Connected), evidence)
			return
		}
		*target.dest = sub.ID
		registered = append(registered, sub.ID)
	}

	subs, err := e.uiSubscribers()
	if err != nil {
		r.fail("session.register_independent_sessions", "read subscribers: "+err.Error(), evidence)
		return
	}
	seen := map[string]bool{}
	for _, sub := range subs {
		for _, id := range registered {
			if sub.ID == id && sub.Kind == "session" && sub.Status == "active" {
				seen[id] = true
			}
		}
	}
	evidence["registered"] = registered
	evidence["subscribers"] = len(subs)
	if len(seen) != len(registered) {
		r.fail("session.register_independent_sessions", fmt.Sprintf("only %d of %d sessions are visible as active sessions", len(seen), len(registered)), evidence)
		return
	}
	for _, id := range registered {
		badges, err := e.uiBadges(id)
		if err != nil {
			r.fail("session.register_independent_sessions", fmt.Sprintf("read badges for %s: %v", id, err), evidence)
			return
		}
		for _, badge := range badges {
			if badge.UnreadCount != 0 {
				r.fail("session.register_independent_sessions",
					fmt.Sprintf("fresh session %s starts with %d unread in app %s", id, badge.UnreadCount, badge.App.ID), evidence)
				return
			}
		}
	}
	r.pass("session.register_independent_sessions",
		fmt.Sprintf("registered %d sessions (%s) and each starts with zero unread badges", len(registered), strings.Join(registered, ", ")), evidence)

	// Registration carries launch_settings and the stable owner. A reconnect
	// must not silently replace either, and the refusal must leave the first
	// registration exactly as it was.
	registrationEvidence := map[string]any{
		"base":                     e.registration(f.sessA, "Smoke Session A", "", "", "", nil, false),
		"launch_settings_conflict": e.registrationWithSettings(f.sessA, "Smoke Session A (conflicting launch settings)", map[string]any{"harness": "pi", "workspace": e.workspace}, ""),
		"owner_replacement":        e.registration(f.sessA, "Smoke Session A (other owner)", "smoke-owner-other", "", "", nil, false),
	}
	conflictStatus, conflictBody, conflictErr := e.registerSessionBody(registrationEvidence["launch_settings_conflict"].(map[string]any))
	ownerStatus, ownerBody, ownerErr := e.registerSessionBody(registrationEvidence["owner_replacement"].(map[string]any))
	registrationEvidence["launch_settings_status"] = conflictStatus
	registrationEvidence["launch_settings_error"] = errorText(conflictBody)
	registrationEvidence["owner_status"] = ownerStatus
	registrationEvidence["owner_error"] = errorText(ownerBody)
	// Repeating the original registration must still be accepted, which proves
	// the refused bodies changed nothing.
	againStatus, againBody, againErr := e.registerSessionBody(registrationEvidence["base"].(map[string]any))
	registrationEvidence["base_replay_status"] = againStatus
	registrationEvidence["base_replay_error"] = errText(againErr)
	registrationEvidence["base_replay_body"] = errorText(againBody)
	var replay wireSubscriber
	if againErr == nil && againStatus < 300 {
		_ = json.Unmarshal(againBody, &replay)
	}
	registrationEvidence["resolved_owner"] = replay.OwnerID
	switch {
	case conflictErr != nil || ownerErr != nil:
		r.fail("session.reregister_conflicts_rejected",
			fmt.Sprintf("a conflicting reconnect failed at the transport level (launch_settings=%v owner=%v)", conflictErr, ownerErr), registrationEvidence)
	case conflictStatus < 300:
		r.fail("session.reregister_conflicts_rejected",
			fmt.Sprintf("a reconnect with conflicting launch_settings was accepted (HTTP %d): %s", conflictStatus, errorText(conflictBody)), registrationEvidence)
	case ownerStatus < 300:
		r.fail("session.reregister_conflicts_rejected",
			fmt.Sprintf("a reconnect that replaces the persisted owner was accepted (HTTP %d): %s", ownerStatus, errorText(ownerBody)), registrationEvidence)
	case againErr != nil || againStatus >= 300 || replay.ID != f.sessA || replay.Status != "active":
		r.fail("session.reregister_conflicts_rejected",
			fmt.Sprintf("the original registration no longer replays cleanly (status=%d err=%v id=%q state=%q)", againStatus, againErr, replay.ID, replay.Status), registrationEvidence)
	default:
		r.pass("session.reregister_conflicts_rejected",
			"a reconnect with conflicting launch_settings or a replacement owner is refused and the persisted registration still replays unchanged", registrationEvidence)
	}
}

// ---------------------------------------------------------------------------
// catalog, schema and templates
// ---------------------------------------------------------------------------

func (r *runner) checkCatalogAndSchema(e *env, f *fixture) {
	if !r.group("catalog.schema") {
		return
	}
	evidence := map[string]any{}
	apps, err := e.uiApps()
	if err != nil {
		r.fail("catalog.declared_apps_and_schemas", "read apps: "+err.Error(), nil)
		return
	}
	byID := map[string]wireApp{}
	for _, app := range apps {
		byID[app.ID] = app
	}
	github, hasGitHub := byID["github"]
	linear, hasLinear := byID["linear"]
	_, hasInbox := byID["inbox"]
	unrecognized, hasUnrecognized := byID["unrecognized"]
	_, hasRetiredAgentMessage := byID["agent_message"]
	_, hasRetiredWebhook := byID["webhook"]
	evidence["apps"] = len(apps)
	if !hasGitHub || !hasLinear || !hasInbox || !hasUnrecognized {
		r.fail("catalog.declared_apps_and_schemas",
			fmt.Sprintf("catalog is missing declared apps: github=%v linear=%v inbox=%v unrecognized=%v", hasGitHub, hasLinear, hasInbox, hasUnrecognized), evidence)
		return
	}
	// The FAC-23 cutover removed the agent_message and webhook Apps: they must not
	// reappear as living catalog entries.
	if hasRetiredAgentMessage || hasRetiredWebhook {
		r.fail("catalog.declared_apps_and_schemas",
			fmt.Sprintf("retired Apps must not be declared: agent_message=%v webhook=%v", hasRetiredAgentMessage, hasRetiredWebhook), evidence)
		return
	}
	var schema map[string]any
	if err := json.Unmarshal(github.Schema, &schema); err != nil {
		r.fail("catalog.declared_apps_and_schemas", "github schema is not JSON: "+err.Error(), evidence)
		return
	}
	dialect, _ := schema["$schema"].(string)
	fieldPaths := []string{}
	for _, field := range github.Fields {
		fieldPaths = append(fieldPaths, field.Path)
	}
	evidence["github_event_types"] = github.EventTypes
	evidence["github_field_paths"] = fieldPaths
	evidence["schema_dialect"] = dialect
	evidence["linear_templates"] = len(linear.Templates)
	evidence["unrecognized_delivery"] = unrecognized.Delivery
	if !strings.Contains(dialect, "2020-12") {
		r.fail("catalog.declared_apps_and_schemas", "github schema does not declare JSON Schema 2020-12: "+dialect, evidence)
		return
	}
	if len(github.EventTypes) == 0 || len(github.Fields) == 0 || len(linear.Templates) == 0 {
		r.fail("catalog.declared_apps_and_schemas", "catalog views derived from the schema are empty", evidence)
		return
	}
	if len(unrecognized.Delivery.Modes) != 1 || unrecognized.Delivery.Modes[0] != "in-session" || unrecognized.Delivery.DefaultNotify {
		r.fail("catalog.declared_apps_and_schemas", fmt.Sprintf("the unrecognized App must declare in-session-only, silent delivery, got %+v", unrecognized.Delivery), evidence)
		return
	}
	r.pass("catalog.declared_apps_and_schemas",
		fmt.Sprintf("github/linear/inbox/unrecognized declare JSON Schema 2020-12 with %d github event types and %d fields; the retired Apps are gone", len(github.EventTypes), len(github.Fields)), evidence)

	// The gateway schema is the single tool-definition source. The subscribe
	// input must declare the unified parameters (including catalog-derived
	// filter values) and must no longer declare the removed legacy ones.
	schemaEntry, schemaText, schemaErr := e.toolSchema("amg_subscribe")
	schemaEvidence := map[string]any{"schema_error": errText(schemaErr), "schema": schemaText}
	properties := map[string]any{}
	required := []string{}
	schemaKey := ""
	if schemaErr == nil {
		// The declared input object may be nested under any of these container
		// keys; the assertion below is about the declared parameters, not the
		// wrapper name, so the first container carrying properties is used.
		for _, key := range []string{"inputSchema", "input_schema", "schema"} {
			schema, ok := schemaEntry[key].(map[string]any)
			if !ok {
				continue
			}
			props, ok := schema["properties"].(map[string]any)
			if !ok {
				continue
			}
			properties = props
			schemaKey = key
			if req, ok := schema["required"].([]any); ok {
				for _, item := range req {
					if name, ok := item.(string); ok {
						required = append(required, name)
					}
				}
			}
			break
		}
	}
	declared := []string{}
	undeclared := []string{}
	for _, name := range []string{subscribeAppArg, subscribeModeArg, subscribeFiltersArg, subscribeNotifyArg, subscribeSetupArg} {
		if _, ok := properties[name]; ok {
			declared = append(declared, name)
		} else {
			undeclared = append(undeclared, name)
		}
	}
	legacy := []string{}
	for _, name := range []string{"app_id", "conditions", "notify"} {
		if _, ok := properties[name]; ok {
			legacy = append(legacy, name)
		}
	}
	appRequired := false
	for _, name := range required {
		if name == subscribeAppArg {
			appRequired = true
		}
	}
	modeEnum := strings.Contains(schemaText, modeInSession) && strings.Contains(schemaText, modeNewSession)
	catalogLiteral := ""
	for _, field := range github.Fields {
		if len(field.Enum) == 0 {
			continue
		}
		var literal any
		if err := json.Unmarshal(field.Enum[0], &literal); err != nil {
			continue
		}
		text := fmt.Sprintf("%v", literal)
		if text == "" {
			continue
		}
		catalogLiteral = text
		if strings.Contains(schemaText, text) {
			break
		}
	}
	catalogEnum := catalogLiteral != "" && strings.Contains(schemaText, catalogLiteral)
	schemaEvidence["schema_container"] = schemaKey
	schemaEvidence["declared_parameters"] = declared
	schemaEvidence["undeclared_parameters"] = undeclared
	schemaEvidence["legacy_parameters"] = legacy
	schemaEvidence["required"] = required
	schemaEvidence["mode_enum_present"] = modeEnum
	schemaEvidence["catalog_literal"] = catalogLiteral
	switch {
	case schemaErr != nil:
		r.fail("schema.subscribe_input_contract", "amg_subscribe is not declared by /api/v1/tool-schemas: "+schemaErr.Error(), schemaEvidence)
	case schemaKey == "":
		r.fail("schema.subscribe_input_contract",
			"the subscribe tool entry declares no input object with properties", schemaEvidence)
	case len(undeclared) > 0:
		r.fail("schema.subscribe_input_contract",
			fmt.Sprintf("the subscribe schema does not declare %s", strings.Join(undeclared, ", ")), schemaEvidence)
	case len(legacy) > 0:
		r.fail("schema.subscribe_input_contract",
			fmt.Sprintf("the subscribe schema still declares the removed parameters %s", strings.Join(legacy, ", ")), schemaEvidence)
	case !appRequired:
		r.fail("schema.subscribe_input_contract", "app is not a required subscribe parameter", schemaEvidence)
	case !modeEnum:
		r.fail("schema.subscribe_input_contract",
			fmt.Sprintf("the subscribe schema does not declare both %s and %s", modeInSession, modeNewSession), schemaEvidence)
	case !catalogEnum:
		r.fail("schema.subscribe_input_contract",
			"the subscribe schema carries no catalog-derived filter value for the github app", schemaEvidence)
	default:
		r.pass("schema.subscribe_input_contract",
			fmt.Sprintf("the subscribe schema declares %s with a catalog-derived enum value and no legacy parameters", strings.Join(declared, ", ")), schemaEvidence)
	}
	// The published filter schema must keep up with the runtime operator
	// registry: a schema that lags the matcher makes a valid subscription
	// inexpressible for an Agent that follows the published contract.
	if schemaErr != nil {
		r.unconfirmed("schema.filter_operator_contract", "amg_subscribe is not served: "+errText(schemaErr))
	} else {
		r.checkSubscribeFilterOperators(schemaEntry, github.Fields)
	}
	// amg_send input schema contract
	sendEntry, sendText, sendErr := e.toolSchema("amg_send")
	sendEvidence := map[string]any{"schema_error": errText(sendErr), "schema": sendText}
	sendProps := map[string]any{}
	sendRequired := []string{}
	sendKey := ""
	if sendErr == nil {
		for _, key := range []string{"inputSchema", "input_schema", "schema"} {
			s, ok := sendEntry[key].(map[string]any)
			if !ok {
				continue
			}
			props, ok := s["properties"].(map[string]any)
			if !ok {
				continue
			}
			sendProps = props
			sendKey = key
			if req, ok := s["required"].([]any); ok {
				for _, item := range req {
					if name, ok := item.(string); ok {
						sendRequired = append(sendRequired, name)
					}
				}
			}
			break
		}
	}
	sendDeclared := []string{}
	sendUndeclared := []string{}
	for _, name := range []string{"format", "target", "title", "content", "data"} {
		if _, ok := sendProps[name]; ok {
			sendDeclared = append(sendDeclared, name)
		} else {
			sendUndeclared = append(sendUndeclared, name)
		}
	}
	sendLegacy := []string{}
	for _, name := range []string{"app", "channel", "dedup_key", "mentions", "from"} {
		if _, ok := sendProps[name]; ok {
			sendLegacy = append(sendLegacy, name)
		}
	}
	hasFormatReq, hasTargetReq, hasContentReq := false, false, false
	for _, name := range sendRequired {
		switch name {
		case "format":
			hasFormatReq = true
		case "target":
			hasTargetReq = true
		case "content":
			hasContentReq = true
		}
	}
	sendEvidence["schema_container"] = sendKey
	sendEvidence["declared"] = sendDeclared
	sendEvidence["undeclared"] = sendUndeclared
	sendEvidence["legacy"] = sendLegacy
	sendEvidence["required"] = sendRequired
	switch {
	case sendErr != nil:
		r.fail("schema.send_input_contract", "amg_send is not declared by /api/v1/tool-schemas: "+sendErr.Error(), sendEvidence)
	case sendKey == "":
		r.fail("schema.send_input_contract", "the send tool entry declares no input object with properties", sendEvidence)
	case len(sendUndeclared) > 0:
		r.fail("schema.send_input_contract", fmt.Sprintf("the send schema does not declare %s", strings.Join(sendUndeclared, ", ")), sendEvidence)
	case len(sendLegacy) > 0:
		r.fail("schema.send_input_contract", fmt.Sprintf("the send schema still declares removed parameters: %s", strings.Join(sendLegacy, ", ")), sendEvidence)
	case !hasFormatReq || !hasTargetReq || !hasContentReq:
		r.fail("schema.send_input_contract", fmt.Sprintf("format, target, and content must be required in amg_send (required: %v)", sendRequired), sendEvidence)
	default:
		r.pass("schema.send_input_contract", "amg_send schema declares exactly the five parameters (format, target, title, content, data) with no legacy parameters", sendEvidence)
	}

	if f.sessA == "" {
		r.unconfirmed("schema.accept_valid_enum", "session A was not registered")
		return
	}

	validArgs := map[string]any{"app_id": "github", "conditions": []any{eqCondition("type", "pull_request.opened")}}
	var validated wireValidate
	raw, err := e.tool(f.sessA, "amg_validate", validArgs)
	if err != nil {
		r.fail("schema.accept_valid_enum", "amg_validate rejected a declared enum value: "+err.Error(), nil)
	} else if err := json.Unmarshal(raw, &validated); err != nil {
		r.fail("schema.accept_valid_enum", "decode amg_validate: "+err.Error(), map[string]any{"raw": string(raw)})
	} else if !validated.Valid {
		r.fail("schema.accept_valid_enum", "amg_validate did not report valid", map[string]any{"raw": string(raw)})
	} else {
		r.pass("schema.accept_valid_enum", "declared enum value accepted by amg_validate", map[string]any{"raw": string(raw)})
	}

	rejects := []struct {
		name     string
		args     map[string]any
		contains string
	}{
		{"schema.reject_invalid_enum", map[string]any{"app_id": "github", "conditions": []any{eqCondition("type", "pull_request.exploded")}}, "violates schema"},
		{"schema.reject_type_mismatch", map[string]any{"app_id": "github", "conditions": []any{eqCondition("data.pull_request.number", "123")}}, "violates schema"},
		{"schema.reject_bool_for_string_field", map[string]any{"app_id": "github", "conditions": []any{eqCondition("data.action", true)}}, "violates schema"},
		{"schema.reject_unknown_field", map[string]any{"app_id": "github", "conditions": []any{eqCondition("data.pull_request.bogus", "x")}}, "unknown field path"},
		{"schema.reject_mixed_in_array", map[string]any{"app_id": "github", "conditions": []any{map[string]any{"path": "data.action", "op": "in", "value": []any{"opened", 5}}}}, "violates schema"},
		{"schema.reject_invalid_operator", map[string]any{"app_id": "github", "conditions": []any{map[string]any{"path": "data.action", "op": "gt", "value": "opened"}}}, "invalid operator"},
	}
	for _, tc := range rejects {
		text := e.toolErrorText(f.sessA, "amg_validate", tc.args)
		switch {
		case text == "":
			r.fail(tc.name, "amg_validate accepted a condition that the app schema must reject", map[string]any{"args": tc.args})
		case !strings.Contains(text, tc.contains):
			r.fail(tc.name, fmt.Sprintf("error does not mention %q: %s", tc.contains, text), nil)
		default:
			r.pass(tc.name, text, nil)
		}
	}

	if f.sessA != "" {
		before, _ := e.uiSubscriptions(f.sessA)
		text := e.toolErrorText(f.sessA, "amg_subscribe", map[string]any{
			subscribeAppArg:     "github",
			subscribeFiltersArg: []any{eqCondition("data.action", "not-a-real-action")},
		})
		after, _ := e.uiSubscriptions(f.sessA)
		if text == "" {
			r.fail("schema.subscribe_rejects_invalid_condition", "amg_subscribe accepted an out-of-enum filter value", nil)
		} else if len(after) != len(before) {
			r.fail("schema.subscribe_rejects_invalid_condition", "rejected subscription was persisted anyway", map[string]any{"before": len(before), "after": len(after)})
		} else {
			r.pass("schema.subscribe_rejects_invalid_condition", text, map[string]any{"subscriptions": len(after)})
		}
	}

	// Rule templates come from the declared catalog: no template id is hardcoded
	// here, and the parameter paths come from the declaration itself.
	app, catalogErr := e.catalogApp(f.sessA, "github")
	if catalogErr != nil {
		r.fail("catalog.template_expand_exact_match", "amg_catalog failed: "+catalogErr.Error(), nil)
		r.unconfirmed("catalog.template_missing_param_rejected", "no declared template was available")
		r.unconfirmed("catalog.validate_template_conditions_exclusive", "no declared template was available")
		return
	}
	declaredIDs := make([]string, 0, len(app.Templates))
	picked := -1
	for i, tmpl := range app.Templates {
		declaredIDs = append(declaredIDs, tmpl.ID)
		if picked < 0 && len(tmpl.Parameters) > 0 {
			picked = i
		}
	}
	if picked < 0 {
		r.fail("catalog.template_expand_exact_match",
			"the declared catalog exposes no parameterized rule template to expand",
			map[string]any{"declared_templates": declaredIDs, "templates": app.Templates})
		r.unconfirmed("catalog.template_missing_param_rejected", "no parameterized template was declared")
		r.unconfirmed("catalog.validate_template_conditions_exclusive", "no parameterized template was declared")
		return
	}
	tmpl := app.Templates[picked]
	params := templateParameters(tmpl)
	f.templateID = tmpl.ID

	raw, err = e.tool(f.sessA, "amg_validate", map[string]any{
		"app_id":      "github",
		"template_id": tmpl.ID,
		"parameters":  params,
	})
	expandEvidence := map[string]any{
		"declared_templates":  declaredIDs,
		"template_id":         tmpl.ID,
		"parameters":          params,
		"declared_conditions": tmpl.Conditions,
	}
	if err != nil {
		r.fail("catalog.template_expand_exact_match", "amg_validate with the declared template_id failed: "+err.Error(), expandEvidence)
	} else {
		var expanded wireValidate
		if err := json.Unmarshal(raw, &expanded); err != nil {
			r.fail("catalog.template_expand_exact_match", "decode expanded template: "+err.Error(), map[string]any{"raw": string(raw)})
		} else {
			expandEvidence["expanded_conditions"] = expanded.Conditions
			expandEvidence["matches_declaration"] = conditionsMatchDeclaration(tmpl.Conditions, expanded.Conditions)
			ok, detail := expansionVerdict(tmpl, expanded, params)
			if ok {
				r.pass("catalog.template_expand_exact_match",
					fmt.Sprintf("the declared template %s expanded to %d conditions with every declared parameter substituted", tmpl.ID, len(expanded.Conditions)), expandEvidence)
			} else {
				r.fail("catalog.template_expand_exact_match", detail, expandEvidence)
			}
		}
	}

	missing := templateParameters(tmpl)
	firstParam := tmpl.Parameters[0].Path
	delete(missing, firstParam)
	missingEvidence := map[string]any{"template_id": tmpl.ID, "dropped_parameter": firstParam, "parameters": missing}
	if text := e.toolErrorText(f.sessA, "amg_validate", map[string]any{
		"app_id":      "github",
		"template_id": tmpl.ID,
		"parameters":  missing,
	}); text == "" {
		r.fail("catalog.template_missing_param_rejected",
			"template expansion accepted a missing required parameter "+firstParam, missingEvidence)
	} else if !strings.Contains(text, "required parameter") && !strings.Contains(text, firstParam) {
		r.fail("catalog.template_missing_param_rejected", "error does not name the missing required parameter: "+text, missingEvidence)
	} else {
		r.pass("catalog.template_missing_param_rejected", text, missingEvidence)
	}

	if text := e.toolErrorText(f.sessA, "amg_validate", map[string]any{
		"app_id":      "github",
		"template_id": tmpl.ID,
		"parameters":  params,
		"conditions":  []any{eqCondition("type", "pull_request.opened")},
	}); text == "" {
		r.fail("catalog.validate_template_conditions_exclusive",
			"amg_validate accepted template_id and conditions together for "+tmpl.ID, nil)
	} else if !strings.Contains(text, "template") && !strings.Contains(text, "exclusive") && !strings.Contains(text, "conditions") {
		r.fail("catalog.validate_template_conditions_exclusive", "error does not explain the mutual exclusion: "+text, nil)
	} else {
		r.pass("catalog.validate_template_conditions_exclusive", text, nil)
	}
}

// ---------------------------------------------------------------------------
// subscriptions
// ---------------------------------------------------------------------------

func (r *runner) checkSubscriptions(e *env, f *fixture) {
	if !r.group("subscription.setup") {
		return
	}
	if f.sessA == "" || f.sessB == "" {
		r.unconfirmed("subscription.notify_versus_silent", "sessions were not registered")
		return
	}
	evidence := map[string]any{}
	filters := []any{eqCondition("data.action", "opened")}
	notifySub, err := e.subscribe(f.sessA, inSessionArgs("github", true, filters))
	if err != nil {
		r.fail("subscription.notify_versus_silent", "notify subscription failed: "+err.Error(), nil)
		return
	}
	silentSub, err := e.subscribe(f.sessB, inSessionArgs("github", false, filters))
	if err != nil {
		r.fail("subscription.notify_versus_silent", "silent subscription failed: "+err.Error(), nil)
		return
	}
	evidence["notify_subscription"] = notifySub
	evidence["silent_subscription"] = silentSub
	switch {
	case !notifySub.EnableNotify:
		r.fail("subscription.notify_versus_silent", "amg_subscribe enable-notify=true did not persist the notification flag", evidence)
		return
	case silentSub.EnableNotify:
		r.fail("subscription.notify_versus_silent", "amg_subscribe enable-notify=false persisted a notification flag", evidence)
		return
	case notifySub.Mode != modeInSession || silentSub.Mode != modeInSession:
		r.fail("subscription.notify_versus_silent",
			fmt.Sprintf("omitting mode must default to %s, got %q and %q", modeInSession, notifySub.Mode, silentSub.Mode), evidence)
		return
	case notifySub.OwnerID != f.sessA || silentSub.OwnerID != f.sessB:
		r.fail("subscription.notify_versus_silent",
			fmt.Sprintf("an in-session subscription must belong to its caller (owner=%q/%q callers=%q/%q)",
				notifySub.OwnerID, silentSub.OwnerID, f.sessA, f.sessB), evidence)
		return
	case notifySub.CreatedBySessionID != f.sessA || silentSub.CreatedBySessionID != f.sessB:
		r.fail("subscription.notify_versus_silent",
			fmt.Sprintf("created_by_session_id is %q/%q instead of %q/%q",
				notifySub.CreatedBySessionID, silentSub.CreatedBySessionID, f.sessA, f.sessB), evidence)
		return
	case notifySub.App != "github" || silentSub.App != "github" || len(notifySub.Filters) != 1 ||
		notifySub.Filters[0].Path != "data.action" || notifySub.Filters[0].Op != "eq":
		r.fail("subscription.notify_versus_silent",
			fmt.Sprintf("the unified record did not keep app=%q filters=%v", notifySub.App, notifySub.Filters), evidence)
		return
	}

	// Cross check: the linear notification subscription used by the replacement
	// and clear checks. The template-derived subscription is created later from
	// the declared catalog so that no template id is baked into this script.
	if _, err := e.subscribe(f.sessB, inSessionArgs("linear", true,
		[]any{map[string]any{"path": "data.action", "op": "in", "value": []any{"create", "update"}}})); err != nil {
		r.fail("subscription.notify_versus_silent", "linear subscription failed: "+err.Error(), evidence)
		return
	}
	r.pass("subscription.notify_versus_silent",
		fmt.Sprintf("enable-notify=%v on session A and enable-notify=%v on session B for the same github filters; both records are unified in-session rows owned by their caller",
			notifySub.EnableNotify, silentSub.EnableNotify), evidence)
}

// ---------------------------------------------------------------------------
// webhook ingest
// ---------------------------------------------------------------------------

func githubPullRequestPayload(action string, number int64, repo string, title string) map[string]any {
	return map[string]any{
		"action": action,
		"number": number,
		"repository": map[string]any{
			"full_name": repo,
			"name":      repo,
			"owner":     map[string]any{"login": "arcadia"},
		},
		"pull_request": map[string]any{
			"number": number,
			"title":  title,
			"state":  "open",
		},
		"sender": map[string]any{"login": "arcadia"},
	}
}

func githubIssuePayload(action string, number int64, repo string, title string) map[string]any {
	return map[string]any{
		"action": action,
		"issue": map[string]any{
			"number": number,
			"title":  title,
			"state":  "open",
		},
		"repository": map[string]any{"full_name": repo},
		"sender":     map[string]any{"login": "arcadia"},
	}
}

// githubHeaders names the source metadata of one GitHub delivery. It never carries
// signature material: the gateway performs no inbound verification, and the checks
// below post an unsigned and a wrongly signed delivery to prove what is recorded.
func githubHeaders(event, delivery string) map[string]string {
	return map[string]string{
		"X-GitHub-Event":    event,
		"X-GitHub-Delivery": delivery,
		"X-GitHub-Hook-ID":  "4242",
	}
}

func linearPayload(action, resource, id, identifier, title, teamKey, stateType string) map[string]any {
	return map[string]any{
		"action": action,
		"type":   resource,
		"data": map[string]any{
			"id":         id,
			"identifier": identifier,
			"title":      title,
			"priority":   float64(3),
			"state":      map[string]any{"name": "In Progress", "type": stateType},
			"team":       map[string]any{"key": teamKey},
		},
	}
}

func linearHeaders(delivery string) map[string]string {
	return map[string]string{
		"Linear-Event":    "Issue",
		"Linear-Delivery": delivery,
	}
}

func (r *runner) checkWebhookIngest(e *env, f *fixture) {
	if !r.group("webhook.ingest") {
		return
	}
	payload := githubPullRequestPayload("opened", 7, "arcadia/amg", "Add blackbox smoke 黑盒分页校验")
	headers := githubHeaders("pull_request", "smoke-gh-opened")
	event, status, rawBody, err := e.postWebhook(payload, headers)
	if err != nil {
		r.fail("webhook.github_original_body_headers", fmt.Sprintf("github webhook rejected (HTTP %d): %v", status, err),
			map[string]any{"response": string(rawBody)})
	} else {
		evidence := map[string]any{
			"id":      event.ID,
			"app_id":  event.AppID,
			"type":    event.Type,
			"summary": event.Summary,
			"source":  event.Source,
		}
		var got map[string]any
		var want map[string]any
		_ = json.Unmarshal(event.Data, &got)
		wantRaw, _ := json.Marshal(payload)
		_ = json.Unmarshal(wantRaw, &want)
		eventHeader, hasEventHeader := headerValue(event.Source.Headers, "x-github-event")
		delivery, hasDelivery := headerValue(event.Source.Headers, "x-github-delivery")
		ok := true
		detail := ""
		switch {
		case event.AppID != "github":
			ok, detail = false, "event is not attributed to the github app: "+event.AppID
		case event.Type != "pull_request.opened":
			ok, detail = false, "normalized type is "+event.Type
		case !sameJSON(got, want):
			ok, detail = false, "data does not preserve the original body byte-for-byte semantics"
		case event.Source.Platform != "github":
			ok, detail = false, "source platform is "+event.Source.Platform
		case event.Source.Verified:
			ok, detail = false, "the gateway runs no inbound verification, so a recognized delivery must stay unverified"
		case !hasEventHeader || eventHeader != "pull_request":
			ok, detail = false, fmt.Sprintf("x-github-event header not preserved (present=%v value=%q)", hasEventHeader, eventHeader)
		case !hasDelivery || delivery != "smoke-gh-opened":
			ok, detail = false, fmt.Sprintf("x-github-delivery header not preserved (present=%v value=%q)", hasDelivery, delivery)
		case event.Summary.Title == "" || event.Summary.Body == "":
			ok, detail = false, "summary was not derived from the payload/templates"
		}
		f.githubOpened = event.ID
		f.githubOpenedAt = event.ReceivedAt
		if ok {
			r.pass("webhook.github_original_body_headers", "github webhook normalized to pull_request.opened with original data and headers preserved", evidence)
		} else {
			r.fail("webhook.github_original_body_headers", detail, evidence)
		}
	}

	linear := linearPayload("create", "Issue", "lin-uuid-1", "TACO-1", "Linear smoke issue", "TACO", "started")
	headers = linearHeaders("smoke-lin-1")
	linearEvent, status, rawBody, err := e.postWebhook(linear, headers)
	if err != nil {
		r.fail("webhook.linear_original_body_headers", fmt.Sprintf("linear webhook rejected (HTTP %d): %v", status, err),
			map[string]any{"response": string(rawBody)})
	} else {
		var got map[string]any
		var want map[string]any
		_ = json.Unmarshal(linearEvent.Data, &got)
		wantRaw, _ := json.Marshal(linear)
		_ = json.Unmarshal(wantRaw, &want)
		evidence := map[string]any{"id": linearEvent.ID, "app_id": linearEvent.AppID, "type": linearEvent.Type, "merge_key": linearEvent.MergeKey}
		ok := linearEvent.AppID == "linear" && linearEvent.Type == "Issue.create" && sameJSON(got, want)
		detail := ""
		switch {
		case !ok:
			detail = fmt.Sprintf("app_id=%q type=%q data preserved=%v", linearEvent.AppID, linearEvent.Type, sameJSON(got, want))
		case linearEvent.Source.Verified:
			ok, detail = false, "the gateway runs no inbound verification, so a recognized delivery must stay unverified"
		}
		if ok {
			f.linearKeep = linearEvent.ID
			r.pass("webhook.linear_original_body_headers", "linear webhook normalized to Issue.create with the original body preserved", evidence)
		} else {
			r.fail("webhook.linear_original_body_headers", detail, evidence)
		}
	}

	// No inbound signature gate exists. A delivery that carries no signature header
	// is accepted and recorded as an unverified source - that is the fact, not a
	// degraded result.
	unsignedPayload := githubPullRequestPayload("opened", 99, "arcadia/amg", "Unsigned delivery")
	unsignedEvent, status, rawBody, err := e.postWebhook(unsignedPayload, githubHeaders("pull_request", "smoke-gh-unsigned"))
	unsignedEvidence := map[string]any{"status": status, "response": string(rawBody)}
	switch {
	case err != nil:
		r.fail("webhook.unsigned_accepted", "the unsigned delivery was not accepted: "+err.Error(), unsignedEvidence)
	case unsignedEvent.AppID != "github":
		r.fail("webhook.unsigned_accepted", "the unsigned delivery is not attributed to the github app: "+unsignedEvent.AppID, unsignedEvidence)
	case unsignedEvent.Source.Verified:
		r.fail("webhook.unsigned_accepted", "an unsigned delivery must be stored unverified", unsignedEvidence)
	default:
		r.pass("webhook.unsigned_accepted", fmt.Sprintf("HTTP %d: an unsigned GitHub delivery is accepted and recorded unverified", status), unsignedEvidence)
	}

	// Signature material itself is still credential material: whatever a sender puts
	// in X-Hub-Signature-256 is stripped before recognition and never persisted.
	badSignature := githubHeaders("pull_request", "smoke-gh-bad-signature")
	badSignature["X-Hub-Signature-256"] = "sha256=" + strings.Repeat("0", 64)
	signedEvent, status, rawBody, err := e.postWebhook(unsignedPayload, badSignature)
	signatureEvidence := map[string]any{"status": status, "response": string(rawBody), "source_headers": signedEvent.Source.Headers}
	_, leaked := headerValue(signedEvent.Source.Headers, "x-hub-signature-256")
	switch {
	case err != nil:
		r.fail("webhook.bad_signature_accepted", "a delivery carrying a wrong signature was not accepted: "+err.Error(), signatureEvidence)
	case signedEvent.AppID != "github":
		r.fail("webhook.bad_signature_accepted", "the bad-signature delivery is not attributed to the github app: "+signedEvent.AppID, signatureEvidence)
	case signedEvent.Source.Verified:
		r.fail("webhook.bad_signature_accepted", "a wrong signature proves nothing, so the source must stay unverified", signatureEvidence)
	case leaked:
		r.fail("webhook.bad_signature_accepted", "the signature header reached event persistence", signatureEvidence)
	default:
		r.pass("webhook.bad_signature_accepted", fmt.Sprintf("HTTP %d: a wrong signature is accepted, recorded unverified, and the signature header is dropped", status), signatureEvidence)
	}

	// The unclaimed payload is no longer delivered as a fallback webhook event:
	// it is staged under the Unrecognized App with its failure reason, its bytes
	// and an unverified source, and it wakes nothing.
	unmatched := map[string]any{"hello": "world", "count": 3}
	event, status, rawBody, err = e.postWebhook(unmatched, map[string]string{"X-Custom-Source": "smoke"})
	if err != nil {
		r.fail("unrecognized.staging_no_claim", fmt.Sprintf("unclaimed webhook rejected (HTTP %d): %v", status, err), map[string]any{"response": string(rawBody)})
	} else {
		evidence := map[string]any{"id": event.ID, "app_id": event.AppID, "type": event.Type, "source": event.Source, "data": string(event.Data)}
		var staged struct {
			Reason          string          `json:"reason"`
			ContentType     string          `json:"content_type"`
			PayloadEncoding string          `json:"payload_encoding"`
			Payload         json.RawMessage `json:"payload"`
		}
		decodeErr := json.Unmarshal(event.Data, &staged)
		switch {
		case staged.Reason != "no_plugin_claimed":
			r.fail("unrecognized.staging_no_claim", fmt.Sprintf("expected reason no_plugin_claimed, got %q (decode %v)", staged.Reason, decodeErr), evidence)
		case event.AppID != "unrecognized" || event.Source.Verified:
			r.fail("unrecognized.staging_no_claim", fmt.Sprintf("app_id=%q verified=%v", event.AppID, event.Source.Verified), evidence)
		case staged.PayloadEncoding != "json" || !bytes.Equal(staged.Payload, mustJSON(unmatched)):
			r.fail("unrecognized.staging_no_claim", fmt.Sprintf("expected the JSON payload preserved, got %q %s", staged.PayloadEncoding, staged.Payload), evidence)
		default:
			r.pass("unrecognized.staging_no_claim", "an unclaimed inbound request is staged under the Unrecognized App with its reason, bytes and an unverified source", evidence)
		}
	}

	// A non-JSON body is preserved for debugging instead of being rejected.
	status, rawBody, err = e.do(http.MethodPost, "/webhook", []byte("this is not json"), map[string]string{"Content-Type": "text/plain"})
	if err != nil {
		r.fail("unrecognized.staging_non_json", "request failed: "+err.Error(), nil)
	} else if status >= 300 {
		r.fail("unrecognized.staging_non_json", fmt.Sprintf("non-JSON webhook body rejected with HTTP %d", status), map[string]any{"response": string(rawBody)})
	} else {
		var stagedEvent wireEvent
		if decodeErr := json.Unmarshal(rawBody, &stagedEvent); decodeErr != nil {
			r.fail("unrecognized.staging_non_json", "decode staged event: "+decodeErr.Error(), nil)
		} else {
			var staged struct {
				Reason          string          `json:"reason"`
				PayloadEncoding string          `json:"payload_encoding"`
				Payload         json.RawMessage `json:"payload"`
			}
			decodeErr = json.Unmarshal(stagedEvent.Data, &staged)
			switch {
			case stagedEvent.AppID != "unrecognized" || stagedEvent.Source.Verified:
				r.fail("unrecognized.staging_non_json", fmt.Sprintf("app_id=%q verified=%v", stagedEvent.AppID, stagedEvent.Source.Verified), map[string]any{"event": stagedEvent})
			case staged.PayloadEncoding != "text" || string(staged.Payload) != `"this is not json"`:
				r.fail("unrecognized.staging_non_json", fmt.Sprintf("expected the text body preserved, got %q %s (decode %v)", staged.PayloadEncoding, staged.Payload, decodeErr), map[string]any{"encoding": staged.PayloadEncoding})
			default:
				r.pass("unrecognized.staging_non_json", "a non-JSON inbound body is staged losslessly as text instead of being rejected", map[string]any{"event_id": stagedEvent.ID, "encoding": staged.PayloadEncoding})
			}
		}
	}
}
