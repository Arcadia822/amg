package main

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/arcadia/amg/internal/plugin"
	"github.com/arcadia/amg/pkg/model"
)

// issueBody renders the documented Sentry issue webhook payload: the action
// rides at the top level and every issue fact lives under data.issue.
func issueBody(action, substatus, issueID string) json.RawMessage {
	body := map[string]any{
		"action": action,
		"data": map[string]any{
			"issue": map[string]any{
				"id":        issueID,
				"shortId":   "AMG-1",
				"title":     "checkout panic",
				"culprit":   "checkout()",
				"level":     "fatal",
				"status":    "unresolved",
				"substatus": substatus,
				"lastSeen":  "2026-10-25T09:00:00Z",
				"metadata":  map[string]any{"title": "checkout panic", "value": "boom"},
				"project":   map[string]any{"slug": "amg"},
			},
		},
		"installation": map[string]any{"uuid": "installation-1"},
	}
	raw, err := json.Marshal(body)
	if err != nil {
		panic(err)
	}
	return raw
}

func issueHeaders(delivery string) map[string]string {
	return map[string]string{
		"Sentry-Hook-Resource": "issue",
		"Sentry-Delivery":      delivery,
	}
}

// schemaAt walks one JSON Schema object path, failing when a step is missing.
func schemaAt(t *testing.T, root map[string]any, path ...string) map[string]any {
	t.Helper()
	cur := root
	for _, key := range path {
		next, ok := cur[key].(map[string]any)
		if !ok {
			t.Fatalf("schema path %v is missing at %q", path, key)
		}
		cur = next
	}
	return cur
}

func enumValues(t *testing.T, prop map[string]any) []string {
	t.Helper()
	raw, ok := prop["enum"].([]any)
	if !ok {
		t.Fatalf("property declares no enum: %+v", prop)
	}
	values := make([]string, 0, len(raw))
	for _, v := range raw {
		s, ok := v.(string)
		if !ok {
			t.Fatalf("enum value is not a string: %+v", v)
		}
		values = append(values, s)
	}
	return values
}

// TestManifestDeclaresTheWholeApp pins the embedded manifest as the single source
// of the App declaration: the schema the gateway compiles keeps the official
// data.data.issue fields and the actor id union, and all three templates,
// delivery defaults and summary templates survive the migration.
func TestManifestDeclaresTheWholeApp(t *testing.T) {
	var m manifest
	if err := json.Unmarshal(manifestJSON, &m); err != nil {
		t.Fatalf("decode embedded plugin.json: %v", err)
	}
	if m.ID != "sentry" || len(m.Apps) == 0 {
		t.Fatalf("embedded plugin.json declares id %q with %d apps", m.ID, len(m.Apps))
	}
	var apps []model.App
	if err := json.Unmarshal(m.Apps, &apps); err != nil {
		t.Fatalf("decode declared apps: %v", err)
	}
	if len(apps) != 1 {
		t.Fatalf("expected one app declaration, got %d", len(apps))
	}
	app := apps[0]
	// The gateway compiles the manifest as-is: a schema or delivery the catalog
	// would refuse is an install regression, not a documentation nuance.
	if _, err := plugin.CompileApp(app); err != nil {
		t.Fatalf("the gateway must compile this manifest as-is: %v", err)
	}

	wantTemplates := []string{"issue_created_watch", "issue_regressed_watch", "issue_resolved_track"}
	if len(app.Templates) != len(wantTemplates) {
		t.Fatalf("expected %d templates, got %d", len(wantTemplates), len(app.Templates))
	}
	for i, id := range wantTemplates {
		if app.Templates[i].ID != id {
			t.Fatalf("template %d is %q, want %q", i, app.Templates[i].ID, id)
		}
	}
	if !strings.Contains(app.TitleTemplate, "data.data.issue") || !strings.Contains(app.BodyTemplate, "data.data.issue") {
		t.Fatalf("summary templates must read the official issue path: %q %q", app.TitleTemplate, app.BodyTemplate)
	}

	if len(app.Delivery.Modes) != 2 || app.Delivery.DefaultMode != model.SubscriptionModeInSession || app.Delivery.DefaultNotify {
		t.Fatalf("unexpected delivery declaration: %+v", app.Delivery)
	}
	if got := app.Delivery.ByEventType["issue.resolved"]; len(got) != 1 || got[0] != model.SubscriptionModeInSession {
		t.Fatalf("issue.resolved must stay in-session only, got %+v", app.Delivery.ByEventType)
	}

	var schema map[string]any
	if err := json.Unmarshal(app.Schema, &schema); err != nil {
		t.Fatalf("decode declared schema: %v", err)
	}
	props := schemaAt(t, schema, "properties")
	eventTypes := enumValues(t, schemaAt(t, props, "type"))
	for _, want := range []string{"issue.created", "issue.regressed", "issue.resolved"} {
		found := false
		for _, got := range eventTypes {
			if got == want {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("declared event types %v lack %q", eventTypes, want)
		}
	}
	actions := enumValues(t, schemaAt(t, props, "data", "properties", "action"))
	if len(actions) != 3 {
		t.Fatalf("expected the three translated actions, got %v", actions)
	}
	dataProps := schemaAt(t, props, "data", "properties")
	issueProps := schemaAt(t, dataProps, "data", "properties", "issue", "properties")
	for _, field := range []string{"id", "title", "level", "substatus", "lastSeen", "project"} {
		if _, ok := issueProps[field]; !ok {
			t.Fatalf("official data.data.issue field %q is not declared", field)
		}
	}
	actorID := schemaAt(t, dataProps, "actor", "properties", "id")
	types, ok := actorID["type"].([]any)
	if !ok || len(types) != 2 {
		t.Fatalf("data.actor.id must stay a string|integer union, got %+v", actorID["type"])
	}
	if types[0] != "string" || types[1] != "integer" {
		t.Fatalf("data.actor.id union is %v", types)
	}
}

// TestEventTypeFollowsActionAndSubstatus pins the documented translation: only
// created, resolved and unresolved+regressed become Sentry events, and every
// other official action falls through to the generic webhook App.
func TestEventTypeFollowsActionAndSubstatus(t *testing.T) {
	cases := []struct {
		action     string
		substatus  string
		want       string
		recognized bool
	}{
		{"created", "new", "issue.created", true},
		{"resolved", "ongoing", "issue.resolved", true},
		{"unresolved", "regressed", "issue.regressed", true},
		{"unresolved", "ongoing", "", false},
		{"assigned", "ongoing", "", false},
		{"archived", "archived_forever", "", false},
	}
	for _, tc := range cases {
		got, ok := eventTypeFor(tc.action, tc.substatus)
		if ok != tc.recognized || got != tc.want {
			t.Fatalf("eventTypeFor(%q, %q) = %q, %v; want %q, %v",
				tc.action, tc.substatus, got, ok, tc.want, tc.recognized)
		}
	}
}

// TestRecognizeReadsTheNestedIssue pins where the facts live: an official
// payload carries them under data.issue, so recognizing one must not produce an
// event with an empty issue identity.
func TestRecognizeReadsTheNestedIssue(t *testing.T) {
	body := issueBody("created", "new", "issue-42")
	event, ok := recognizeEvent(issueHeaders("delivery-1"), body)
	if !ok {
		t.Fatal("the documented issue payload must be recognized")
	}
	if event["app_id"] != "sentry" || event["type"] != "issue.created" {
		t.Fatalf("unexpected event identity: %+v", event)
	}
	stored, ok := event["data"].(json.RawMessage)
	if !ok || string(stored) != string(body) {
		t.Fatalf("the raw payload must be stored verbatim, got %T %s", event["data"], stored)
	}

	if _, ok := recognizeEvent(map[string]string{"Sentry-Hook-Resource": "event_alert"}, body); ok {
		t.Fatal("a non-issue Sentry resource must not be claimed")
	}
	// A relay may drop the resource header; the documented shape and a
	// translated action still identify the request.
	if _, ok := recognizeEvent(nil, body); !ok {
		t.Fatal("the documented payload must be recognized without the resource header")
	}
	if _, ok := recognizeEvent(issueHeaders("delivery-1"), issueBody("assigned", "ongoing", "issue-42")); ok {
		t.Fatal("an untranslated action must fall through to the generic webhook App")
	}
	if _, ok := recognizeEvent(issueHeaders("delivery-1"), json.RawMessage(`{"action":"created","data":{"issue":{}}}`)); ok {
		t.Fatal("a payload without an issue id has no merge identity and must not be claimed")
	}
	if _, err := decodeIssue(json.RawMessage(`{"action":"created"}`)); err == nil {
		t.Fatal("decodeIssue must require data.issue.id")
	}
}

// normalizeRecognized runs the gateway's own two steps over one payload: the
// recognized event is re-encoded and decoded exactly like a wire frame, then
// normalized.
func normalizeRecognized(t *testing.T, headers map[string]string, body json.RawMessage) eventEnvelope {
	t.Helper()
	recognized, ok := recognizeEvent(headers, body)
	if !ok {
		t.Fatalf("expected a recognized Sentry issue payload: %s", body)
	}
	encoded, err := json.Marshal(recognized)
	if err != nil {
		t.Fatalf("encode recognized event: %v", err)
	}
	var event eventEnvelope
	if err := json.Unmarshal(encoded, &event); err != nil {
		t.Fatalf("decode recognized event: %v", err)
	}
	normalized, err := normalizeEvent(event)
	if err != nil {
		t.Fatalf("normalize event: %v", err)
	}
	return normalized
}

// TestNormalizeAnchorsIssueAndDelivery pins the two identities: the merge key is
// the Sentry issue id, and the dedup key is the delivery id, so a replay of one
// delivery stays idempotent while a later state change of the same issue is its
// own event. A request without a delivery id is not deduplicated at all.
func TestNormalizeAnchorsIssueAndDelivery(t *testing.T) {
	created := normalizeRecognized(t, issueHeaders("delivery-1"), issueBody("created", "new", "issue-42"))
	if created.MergeKey != "sentry:issue:issue-42" {
		t.Fatalf("merge key must anchor the issue id, got %q", created.MergeKey)
	}
	if created.DedupKey != "sentry:issue:issue-42:delivery:delivery-1" {
		t.Fatalf("dedup key must anchor the delivery, got %q", created.DedupKey)
	}
	if created.Type != typeCreated {
		t.Fatalf("created action became %q", created.Type)
	}
	if !strings.Contains(created.Summary.Title, "fatal") || !strings.Contains(created.Summary.Body, "checkout panic") {
		t.Fatalf("unexpected summary: %+v", created.Summary)
	}

	replay := normalizeRecognized(t, issueHeaders("delivery-1"), issueBody("created", "new", "issue-42"))
	if replay.DedupKey != created.DedupKey {
		t.Fatalf("a replayed delivery must keep its identity: %q vs %q", replay.DedupKey, created.DedupKey)
	}

	// A genuine state change of the same issue is a new delivery, so it must
	// not collapse into the earlier event.
	resolved := normalizeRecognized(t, issueHeaders("delivery-2"), issueBody("resolved", "ongoing", "issue-42"))
	if resolved.Type != typeResolved {
		t.Fatalf("resolved action became %q", resolved.Type)
	}
	if resolved.MergeKey != created.MergeKey {
		t.Fatalf("one issue keeps one merge identity: %q vs %q", resolved.MergeKey, created.MergeKey)
	}
	if resolved.DedupKey == created.DedupKey {
		t.Fatal("a later resolution must be its own event, not a replay")
	}

	regressed := normalizeRecognized(t, issueHeaders("delivery-3"), issueBody("unresolved", "regressed", "issue-42"))
	if regressed.Type != typeRegressed {
		t.Fatalf("unresolved regressed became %q", regressed.Type)
	}

	// Without a delivery identity nothing can tell a retry from a real
	// transition, so the app prefers a duplicate over losing one.
	noDelivery := normalizeRecognized(t, map[string]string{"Sentry-Hook-Resource": "issue"}, issueBody("created", "new", "issue-42"))
	if noDelivery.DedupKey != "" {
		t.Fatalf("a request without a delivery id must not deduplicate, got %q", noDelivery.DedupKey)
	}

	if _, err := normalizeEvent(eventEnvelope{Data: issueBody("assigned", "ongoing", "issue-42")}); err == nil {
		t.Fatal("an untranslated action must be refused during normalization")
	}
}

// TestSafeHeadersDropsCredentials keeps credential material out of the stored
// event source; the gateway already strips it, this is the direct-call guard.
func TestSafeHeadersDropsCredentials(t *testing.T) {
	headers := issueHeaders("delivery-1")
	headers["Sentry-Signature"] = "deadbeef"
	headers["Authorization"] = "Bearer secret"
	safe := safeHeaders(headers)
	if _, ok := safe["Sentry-Signature"]; ok {
		t.Fatal("a signature header must not be persisted")
	}
	if _, ok := safe["Authorization"]; ok {
		t.Fatal("an authorization header must not be persisted")
	}
	if safe["Sentry-Delivery"] != "delivery-1" {
		t.Fatalf("the delivery identity must survive, got %+v", safe)
	}

	event, ok := recognizeEvent(headers, issueBody("created", "new", "issue-42"))
	if !ok {
		t.Fatal("the payload must still be recognized")
	}
	source, ok := event["source"].(map[string]any)
	if !ok {
		t.Fatalf("unexpected source: %+v", event["source"])
	}
	if verified, _ := source["verified"].(bool); verified {
		t.Fatal("the plugin never verifies a signature")
	}
	stored, _ := source["headers"].(map[string]string)
	if _, leaked := stored["Sentry-Signature"]; leaked {
		t.Fatal("the normalized source must not carry credential headers")
	}
}
