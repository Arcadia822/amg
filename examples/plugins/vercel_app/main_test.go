package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/arcadia/amg/internal/model"
	"github.com/arcadia/amg/internal/plugin"
)

const officialCommit = "0123456789abcdef0123456789abcdef01234567"

// officialBody renders a body with the documented Vercel webhook envelope and
// deployment payload fields (https://vercel.com/docs/webhooks/webhooks-api#payload).
// A nil target omits payload.target, which is what deployment.promoted carries.
func officialBody(eventType, deliveryID string, createdAt json.RawMessage, target json.RawMessage, deploymentID string) json.RawMessage {
	targetField := ""
	if len(bytes.TrimSpace(target)) > 0 {
		targetField = `,"target":` + string(target)
	}
	return json.RawMessage(fmt.Sprintf(
		`{"type":%q,"id":%q,"createdAt":%s,"region":"iad1","payload":{"team":{"id":"team_1"},"user":{"id":"user_1"},"project":{"id":"prj_taco"}%s,"plan":"pro","links":{"deployment":"https://vercel.com/taco/%s","project":"https://vercel.com/taco"},"regions":["iad1"],"deployment":{"id":%q,"name":"taco","url":"https://taco-abc.vercel.app","meta":{"githubCommitSha":%q}}}}`,
		eventType, deliveryID, createdAt, targetField, deploymentID, deploymentID, officialCommit,
	))
}

func mustRecognize(t *testing.T, headers map[string]string, body json.RawMessage, state *orderState) wireEvent {
	t.Helper()
	ev, ok := recognize(headers, body, state)
	if !ok {
		t.Fatalf("expected the official shape to be recognized: %s", body)
	}
	return ev
}

func TestManifestAppsCompile(t *testing.T) {
	raw, err := loadApps(manifestFile)
	if err != nil {
		t.Fatalf("loadApps: %v", err)
	}
	var apps []model.App
	if err := json.Unmarshal(raw, &apps); err != nil {
		t.Fatalf("decode apps: %v", err)
	}
	if len(apps) != 1 {
		t.Fatalf("expected one app declaration, got %d", len(apps))
	}
	app := apps[0]
	if app.ID != appID || app.Name != "Vercel" {
		t.Fatalf("unexpected app identity: %q %q", app.ID, app.Name)
	}

	compiled, err := plugin.CompileApp(app)
	if err != nil {
		t.Fatalf("the gateway must compile this manifest as-is: %v", err)
	}

	wantTypes := []string{"deployment.created", "deployment.ready", "deployment.error", "deployment.canceled", "deployment.promoted"}
	if len(compiled.App.EventTypes) != len(wantTypes) {
		t.Fatalf("event types = %v, want %v", compiled.App.EventTypes, wantTypes)
	}
	for i, want := range wantTypes {
		if compiled.App.EventTypes[i] != want {
			t.Fatalf("event types = %v, want %v", compiled.App.EventTypes, wantTypes)
		}
	}

	for _, path := range []string{
		"type",
		"data.type",
		"data.id",
		"data.createdAt",
		"data.payload.project.id",
		"data.payload.target",
		"data.payload.deployment.id",
		"data.payload.deployment.url",
		"data.payload.deployment.meta.githubCommitSha",
	} {
		if _, ok := compiled.Fields[path]; !ok {
			t.Errorf("schema must declare %q so filters and summaries share one source", path)
		}
	}

	delivery := compiled.App.Delivery
	if !delivery.SupportsMode(model.SubscriptionModeInSession, "") || !delivery.SupportsMode(model.SubscriptionModeNewSession, "") {
		t.Fatalf("delivery modes = %v, want both in-session and new-session", delivery.Modes)
	}
	if delivery.DefaultMode != model.SubscriptionModeInSession {
		t.Fatalf("default mode = %q", delivery.DefaultMode)
	}

	filters := []model.Condition{
		{Path: "type", Op: "eq", Value: json.RawMessage(`"deployment.error"`)},
		{Path: "data.payload.target", Op: "eq", Value: json.RawMessage(`"production"`)},
		{Path: "data.payload.project.id", Op: "eq", Value: json.RawMessage(`"prj_taco"`)},
	}
	if err := plugin.ValidateCompiledConditions(compiled, filters); err != nil {
		t.Fatalf("production failure filter must validate: %v", err)
	}
	preview := []model.Condition{
		{Path: "type", Op: "eq", Value: json.RawMessage(`"deployment.ready"`)},
		{Path: "data.payload.target", Op: "eq", Value: json.RawMessage(`null`)},
	}
	if err := plugin.ValidateCompiledConditions(compiled, preview); err != nil {
		t.Fatalf("preview (target null) filter must validate: %v", err)
	}
	if err := plugin.ValidateCompiledConditions(compiled, []model.Condition{
		{Path: "data.payload.no_such_field", Op: "eq", Value: json.RawMessage(`"x"`)},
	}); err == nil {
		t.Fatal("a filter outside the declared schema must be rejected")
	}

	conditions, err := plugin.ExpandTemplateCompiled(compiled, "preview_deployment_failed", map[string]json.RawMessage{
		"data.payload.project.id": json.RawMessage(`"prj_taco"`),
	})
	if err != nil {
		t.Fatalf("preview failure template must expand: %v", err)
	}
	if len(conditions) != 3 {
		t.Fatalf("template conditions = %+v", conditions)
	}
}

func TestRecognizeOfficialDeploymentEvents(t *testing.T) {
	created := json.RawMessage(`1662718047744`)
	for _, eventType := range []string{
		"deployment.created",
		"deployment.ready",
		"deployment.error",
		"deployment.canceled",
		"deployment.promoted",
	} {
		t.Run(eventType, func(t *testing.T) {
			body := officialBody(eventType, "wh_delivery_1", created, json.RawMessage(`null`), "dpl_1")
			state := &orderState{}
			ev := mustRecognize(t, map[string]string{"X-Vercel-Event": eventType}, body, state)

			if ev.AppID != appID || ev.Type != eventType {
				t.Fatalf("event identity = %q/%q", ev.AppID, ev.Type)
			}
			if ev.DedupKey != "vercel:wh_delivery_1" {
				t.Fatalf("dedup key = %q, want the official delivery id", ev.DedupKey)
			}
			wantMergeKey := "vercel:deployment:prj_taco:preview"
			if eventType == "deployment.promoted" {
				// The official promoted event states production traffic, not preview.
				wantMergeKey = "vercel:deployment:prj_taco:production"
			}
			if ev.MergeKey != wantMergeKey {
				t.Fatalf("merge key = %q, want %q", ev.MergeKey, wantMergeKey)
			}
			if !ev.OccurredAt.Equal(time.UnixMilli(1662718047744).UTC()) {
				t.Fatalf("occurred_at = %s, want the official createdAt", ev.OccurredAt)
			}
			if ev.Source.Platform != "vercel" || ev.Source.Verified {
				t.Fatalf("source = %+v, must be unverified until the inbound boundary verifies it", ev.Source)
			}
			if !bytes.Equal(ev.Data, body) {
				t.Fatalf("data must stay the original bytes:\n got %s\nwant %s", ev.Data, body)
			}
			if ev.Summary.Title == "" || ev.Summary.Body == "" {
				t.Fatalf("summary must be deterministic and non-empty: %+v", ev.Summary)
			}
		})
	}
}

func TestRecognizeRejectsWrongShapes(t *testing.T) {
	created := json.RawMessage(`1662718047744`)
	cases := []struct {
		name    string
		headers map[string]string
		body    json.RawMessage
	}{
		{name: "empty body", body: nil},
		{name: "array body", body: json.RawMessage(`[]`)},
		{name: "scalar body", body: json.RawMessage(`"deployment.ready"`)},
		{name: "github-shaped body", body: json.RawMessage(`{"action":"opened","repository":{"full_name":"acme/amg"},"pull_request":{"number":1}}`)},
		{name: "unknown vercel type", body: officialBody("project.created", "wh_1", created, json.RawMessage(`null`), "dpl_1")},
		{name: "legacy dash type", body: officialBody("deployment-error", "wh_1", created, json.RawMessage(`null`), "dpl_1")},
		{name: "missing payload", body: json.RawMessage(`{"type":"deployment.ready","id":"wh_1","createdAt":1662718047744}`)},
		{name: "missing deployment id", body: json.RawMessage(`{"type":"deployment.ready","id":"wh_1","createdAt":1662718047744,"payload":{"project":{"id":"prj_taco"},"deployment":{"url":"https://x.vercel.app"}}}`)},
		{name: "missing delivery id", body: json.RawMessage(`{"type":"deployment.ready","createdAt":1662718047744,"payload":{"project":{"id":"prj_taco"},"deployment":{"id":"dpl_1"}}}`)},
		{name: "deployment is not an object", body: json.RawMessage(`{"type":"deployment.ready","id":"wh_1","payload":{"deployment":"dpl_1"}}`)},
		{
			name:    "header and body disagree",
			headers: map[string]string{"x-vercel-event": "deployment.error"},
			body:    officialBody("deployment.ready", "wh_1", created, json.RawMessage(`null`), "dpl_1"),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if ev, ok := recognize(tc.headers, tc.body, &orderState{}); ok {
				t.Fatalf("wrong shape must not be recognized as a Vercel event, got %+v", ev)
			}
		})
	}
}

func TestNormalizeMergeScopeByProjectAndEnvironment(t *testing.T) {
	state := &orderState{}
	created := json.RawMessage(`1662718047744`)

	preview := mustRecognize(t, nil, officialBody("deployment.created", "wh_1", created, json.RawMessage(`null`), "dpl_1"), state)
	ready := mustRecognize(t, nil, officialBody("deployment.ready", "wh_2", json.RawMessage(`1662718047750`), json.RawMessage(`null`), "dpl_1"), state)
	if preview.MergeKey != ready.MergeKey {
		t.Fatalf("created and ready of the same preview environment must merge: %q vs %q", preview.MergeKey, ready.MergeKey)
	}

	production := mustRecognize(t, nil, officialBody("deployment.error", "wh_3", created, json.RawMessage(`"production"`), "dpl_2"), state)
	if production.MergeKey != "vercel:deployment:prj_taco:production" {
		t.Fatalf("production merge key = %q", production.MergeKey)
	}
	if production.MergeKey == preview.MergeKey {
		t.Fatal("production and preview must not share a current-state slot")
	}

	staging := mustRecognize(t, nil, officialBody("deployment.ready", "wh_4", created, json.RawMessage(`"staging"`), "dpl_3"), state)
	if staging.MergeKey != "vercel:deployment:prj_taco:staging" {
		t.Fatalf("staging merge key = %q", staging.MergeKey)
	}
}

func TestLateOldFailureDoesNotReplaceCurrentState(t *testing.T) {
	state := &orderState{}

	oldFailureAt := json.RawMessage(`1662718047000`)
	newReadyAt := json.RawMessage(`1662718049000`)

	newReady := mustRecognize(t, nil, officialBody("deployment.ready", "wh_new", newReadyAt, json.RawMessage(`null`), "dpl_new"), state)
	if newReady.MergeKey != "vercel:deployment:prj_taco:preview" {
		t.Fatalf("the newer deployment must own the current-state slot, got %q", newReady.MergeKey)
	}

	// The old deployment's failure arrives late: it belongs to another
	// deployment and carries an older official time.
	lateOld := mustRecognize(t, nil, officialBody("deployment.error", "wh_old", oldFailureAt, json.RawMessage(`null`), "dpl_old"), state)
	if lateOld.MergeKey == newReady.MergeKey {
		t.Fatal("a late failure of an older deployment must not replace the current state")
	}
	if lateOld.MergeKey != "vercel:deployment:prj_taco:preview:dpl_old" {
		t.Fatalf("the stale event must merge only with its own deployment, got %q", lateOld.MergeKey)
	}
	if !strings.Contains(lateOld.Summary.Title, "(stale)") {
		t.Fatalf("a superseded signal must say so, got %q", lateOld.Summary.Title)
	}

	// The newer deployment keeps the slot: its own later event still merges.
	laterReady := mustRecognize(t, nil, officialBody("deployment.ready", "wh_newer", json.RawMessage(`1662718050000`), json.RawMessage(`null`), "dpl_new"), state)
	if laterReady.MergeKey != newReady.MergeKey {
		t.Fatalf("the current deployment must keep the slot, got %q", laterReady.MergeKey)
	}
}

// A replaced deployment can send a failure with a newer event time than the
// ready state that replaced it. The slot remembers its occupant, so that
// failure stays in history instead of turning the environment failed.
func TestLateFailureFromReplacedDeploymentStaysHistory(t *testing.T) {
	state := &orderState{}
	const previewScope = "vercel:deployment:prj_taco:preview"

	createdA := mustRecognize(t, nil, officialBody("deployment.created", "wh_a_created", json.RawMessage(`1662718008000`), json.RawMessage(`null`), "dpl_a"), state)
	if createdA.MergeKey != previewScope {
		t.Fatalf("created merge key = %q", createdA.MergeKey)
	}
	readyB := mustRecognize(t, nil, officialBody("deployment.ready", "wh_b_ready", json.RawMessage(`1662718009000`), json.RawMessage(`null`), "dpl_b"), state)
	if readyB.MergeKey != previewScope {
		t.Fatalf("the newer deployment must own the slot, got %q", readyB.MergeKey)
	}

	// dpl_a was replaced by dpl_b; this failure is newer than dpl_b's ready but
	// still belongs to the replaced deployment.
	failedA := mustRecognize(t, nil, officialBody("deployment.error", "wh_a_error", json.RawMessage(`1662718009500`), json.RawMessage(`null`), "dpl_a"), state)
	if failedA.MergeKey != previewScope+":dpl_a" {
		t.Fatalf("a replaced deployment's failure must go to history, got %q", failedA.MergeKey)
	}
	if !strings.Contains(failedA.Summary.Title, "(stale)") {
		t.Fatalf("the history signal must say it is stale, got %q", failedA.Summary.Title)
	}

	// The state still belongs to dpl_b.
	canceledB := mustRecognize(t, nil, officialBody("deployment.canceled", "wh_b_canceled", json.RawMessage(`1662718010000`), json.RawMessage(`null`), "dpl_b"), state)
	if canceledB.MergeKey != previewScope {
		t.Fatalf("the current deployment must keep the slot, got %q", canceledB.MergeKey)
	}
}

func TestPromotedBelongsToProduction(t *testing.T) {
	state := &orderState{}
	ready := mustRecognize(t, nil, officialBody("deployment.ready", "wh_ready", json.RawMessage(`1662718009000`), json.RawMessage(`"production"`), "dpl_p"), state)
	if ready.MergeKey != "vercel:deployment:prj_taco:production" {
		t.Fatalf("production ready merge key = %q", ready.MergeKey)
	}

	// The official promoted event has no payload.target: it states that the
	// deployment started serving production traffic, so it composes the same
	// production state.
	promoted := mustRecognize(t, nil, officialBody("deployment.promoted", "wh_promoted", json.RawMessage(`1662718010000`), nil, "dpl_p"), state)
	if promoted.MergeKey != ready.MergeKey {
		t.Fatalf("promoted must compose the production state, got %q vs %q", promoted.MergeKey, ready.MergeKey)
	}
	if promoted.Summary.Title != "[Vercel] promoted taco production" {
		t.Fatalf("promoted summary = %q", promoted.Summary.Title)
	}

	// An explicit promotion of a replaced deployment with a newer event time is
	// a new traffic statement and takes the production slot.
	oldReady := mustRecognize(t, nil, officialBody("deployment.ready", "wh_old_ready", json.RawMessage(`1662718011000`), json.RawMessage(`"production"`), "dpl_old"), state)
	newReady := mustRecognize(t, nil, officialBody("deployment.ready", "wh_new_ready", json.RawMessage(`1662718012000`), json.RawMessage(`"production"`), "dpl_new"), state)
	if newReady.MergeKey != oldReady.MergeKey {
		t.Fatalf("production deployments must share one state, got %q vs %q", newReady.MergeKey, oldReady.MergeKey)
	}
	rollback := mustRecognize(t, nil, officialBody("deployment.promoted", "wh_old_promoted", json.RawMessage(`1662718013000`), nil, "dpl_old"), state)
	if rollback.MergeKey != oldReady.MergeKey {
		t.Fatalf("a newer promotion must take the production slot, got %q", rollback.MergeKey)
	}

	// A retried promotion keeps its old createdAt, so it cannot roll the state back.
	retried := mustRecognize(t, nil, officialBody("deployment.promoted", "wh_new_promoted_retry", json.RawMessage(`1662718012500`), nil, "dpl_new"), state)
	if retried.MergeKey != oldReady.MergeKey+":dpl_new" {
		t.Fatalf("an older retried promotion must stay in history, got %q", retried.MergeKey)
	}
	if !strings.Contains(retried.Summary.Title, "(stale)") {
		t.Fatalf("the retried promotion must be marked stale, got %q", retried.Summary.Title)
	}
}

func TestStaleMarkerSurvivesLongProjectName(t *testing.T) {
	state := &orderState{}
	current := json.RawMessage(`{"type":"deployment.ready","id":"wh_current","createdAt":1662718009000,"payload":{"project":{"id":"prj_long"},"target":null,"deployment":{"id":"dpl_current","name":"project-with-a-very-long-name-123456789","url":"https://long.vercel.app"}}}`)
	mustRecognize(t, nil, current, state)

	staleBody := json.RawMessage(`{"type":"deployment.error","id":"wh_old","createdAt":1662718008000,"payload":{"project":{"id":"prj_long"},"target":null,"deployment":{"id":"dpl_old","name":"project-with-a-very-long-name-123456789","url":"https://long.vercel.app"}}}`)
	stale := mustRecognize(t, nil, staleBody, state)
	if stale.MergeKey != "vercel:deployment:prj_long:preview:dpl_old" {
		t.Fatalf("stale merge key = %q", stale.MergeKey)
	}
	title := stale.Summary.Title
	if !strings.HasSuffix(title, " (stale)") {
		t.Fatalf("a long project name must not truncate the stale marker away, got %q", title)
	}
	if n := len([]rune(title)); n > maxTitleRunes {
		t.Fatalf("title has %d runes, want <= %d", n, maxTitleRunes)
	}
}

// The plugin splices the payload into the response frame instead of re-encoding
// it. The frame transport is newline-delimited, so a pretty-printed payload is
// whitespace-normalized (numbers and keys untouched) while a single-line
// payload is forwarded byte for byte.
func TestWireFramesForwardPayloadBytes(t *testing.T) {
	pretty := json.RawMessage("{\n  \"type\": \"deployment.ready\",\n  \"id\": \"wh_raw\",\n  \"createdAt\": 1662718009000,\n  \"payload\": {\n    \"project\": {\"id\": \"prj_taco\"},\n    \"target\": null,\n    \"deployment\": {\"id\": \"dpl_1\", \"name\": \"taco\", \"url\": \"https://taco.vercel.app\", \"meta\": {\"buildId\": 987654321098765432109876543210}}\n  }\n}")
	prettyEvent, ok := recognize(nil, pretty, &orderState{})
	if !ok {
		t.Fatalf("expected the official shape to be recognized: %s", pretty)
	}
	prettyFrame := frameFor(11, recognizedResult(prettyEvent))
	if bytes.Contains(prettyFrame, []byte("\n")) {
		t.Fatal("a response frame must stay one line")
	}
	var compacted bytes.Buffer
	if err := json.Compact(&compacted, pretty); err != nil {
		t.Fatalf("compact expectation: %v", err)
	}
	prettyData := decodedEventData(t, prettyFrame)
	if !bytes.Equal(prettyData, compacted.Bytes()) {
		t.Fatalf("decoded data = %s, want %s", prettyData, compacted.Bytes())
	}
	if !bytes.Contains(prettyData, []byte("987654321098765432109876543210")) {
		t.Fatal("metadata numbers must not be rounded")
	}

	oneLine := json.RawMessage(`{"type":"deployment.ready","id":"wh_one","createdAt":1662718009000,"payload":{"project":{"id":"prj_taco"},"target":null,"deployment":{"id":"dpl_1","name":"taco","url":"https://taco.vercel.app"}}}`)
	oneLineEvent := mustRecognize(t, nil, oneLine, &orderState{})
	oneLineFrame := frameFor(13, recognizedResult(oneLineEvent))
	if !bytes.Contains(oneLineFrame, oneLine) {
		t.Fatalf("a single-line payload must be forwarded byte for byte:\nframe %s\nbody  %s", oneLineFrame, oneLine)
	}
	if !bytes.Equal(decodedEventData(t, oneLineFrame), oneLine) {
		t.Fatal("the decoded single-line payload must equal the input bytes")
	}

	apps, err := loadApps(manifestFile)
	if err != nil {
		t.Fatalf("loadApps: %v", err)
	}
	appsFrame := frameFor(12, singleLine(apps))
	if bytes.Contains(appsFrame, []byte("\n")) {
		t.Fatal("the apps frame must stay one line")
	}
	var rawResult struct {
		Result json.RawMessage `json:"result"`
	}
	if err := json.Unmarshal(appsFrame, &rawResult); err != nil {
		t.Fatalf("decode apps frame: %v", err)
	}
	var wantApps, gotApps bytes.Buffer
	if err := json.Compact(&wantApps, apps); err != nil {
		t.Fatalf("compact apps: %v", err)
	}
	if err := json.Compact(&gotApps, rawResult.Result); err != nil {
		t.Fatalf("compact apps result: %v", err)
	}
	if !bytes.Equal(wantApps.Bytes(), gotApps.Bytes()) {
		t.Fatalf("the apps result = %s, want the manifest declaration %s", gotApps.Bytes(), wantApps.Bytes())
	}
}

func decodedEventData(t *testing.T, frame []byte) json.RawMessage {
	t.Helper()
	var decoded struct {
		Result struct {
			Event struct {
				Data json.RawMessage `json:"data"`
			} `json:"event"`
		} `json:"result"`
	}
	if err := json.Unmarshal(frame, &decoded); err != nil {
		t.Fatalf("decode frame: %v", err)
	}
	return decoded.Result.Event.Data
}

func TestUnknownTimestampHonest(t *testing.T) {
	state := &orderState{}

	// A missing createdAt is reported as unknown rather than replaced by now.
	body := json.RawMessage(`{"type":"deployment.ready","id":"wh_1","payload":{"project":{"id":"prj_taco"},"target":null,"deployment":{"id":"dpl_1","name":"taco","url":"https://taco-abc.vercel.app"}}}`)
	ev := mustRecognize(t, nil, body, state)
	if !ev.OccurredAt.IsZero() {
		t.Fatalf("occurred_at = %s, want the honest zero value when the platform sent no time", ev.OccurredAt)
	}
	if ev.MergeKey != "vercel:deployment:prj_taco:preview" {
		t.Fatalf("the first event of an empty slot is the current state, got %q", ev.MergeKey)
	}

	// A later signal of a different deployment without a time cannot prove it is
	// newer than a current state whose time is known.
	state = &orderState{}
	known := mustRecognize(t, nil, officialBody("deployment.ready", "wh_known", json.RawMessage(`1662718049000`), json.RawMessage(`null`), "dpl_known"), state)
	unknown := mustRecognize(t, nil, json.RawMessage(`{"type":"deployment.error","id":"wh_unknown","payload":{"project":{"id":"prj_taco"},"target":null,"deployment":{"id":"dpl_9","name":"taco","url":"https://taco-old.vercel.app"}}}`), state)
	if unknown.MergeKey == known.MergeKey {
		t.Fatal("an untimed signal must not replace a current state with a known newer time")
	}
	if !strings.Contains(unknown.Summary.Title, "(stale)") {
		t.Fatalf("the untimed superseded signal must be marked stale, got %q", unknown.Summary.Title)
	}
}

func TestBigNumericDeliveryIDAndRawDataPreserved(t *testing.T) {
	// A numeric delivery id beyond float64's exact range must keep every digit.
	body := json.RawMessage(`{"type":"deployment.ready","id":123456789012345678901234567890,"createdAt":1662718049000,"payload":{"project":{"id":"prj_taco"},"target":null,"deployment":{"id":"dpl_1","name":"taco","url":"https://taco-abc.vercel.app","meta":{"buildId":987654321098765432109876543210}}}}`)
	ev := mustRecognize(t, nil, body, &orderState{})
	if ev.DedupKey != "vercel:123456789012345678901234567890" {
		t.Fatalf("dedup key = %q, want the exact digits", ev.DedupKey)
	}
	if !bytes.Equal(ev.Data, body) {
		t.Fatal("the original payload bytes must survive recognition unchanged")
	}
	if !bytes.Contains(ev.Data, []byte("987654321098765432109876543210")) {
		t.Fatal("unknown metadata numbers must not be rounded")
	}
}

func TestSummaryDeterministicAndBounded(t *testing.T) {
	body := officialBody("deployment.error", "wh_1", json.RawMessage(`1662718047744`), json.RawMessage(`"production"`), "dpl_prod")
	first := mustRecognize(t, nil, body, &orderState{})
	second := mustRecognize(t, nil, body, &orderState{})
	if first.Summary != second.Summary {
		t.Fatalf("summary must be deterministic, got %+v vs %+v", first.Summary, second.Summary)
	}
	if first.Summary.Title != "[Vercel] failed taco production" {
		t.Fatalf("title = %q", first.Summary.Title)
	}
	if !strings.Contains(first.Summary.Body, "https://taco-abc.vercel.app") || !strings.Contains(first.Summary.Body, "commit 0123456") || !strings.Contains(first.Summary.Body, "dpl_prod") {
		t.Fatalf("body = %q, want URL, short commit and deployment id", first.Summary.Body)
	}

	long := json.RawMessage(`{"type":"deployment.ready","id":"wh_2","createdAt":1662718047744,"payload":{"project":{"id":"prj_taco"},"target":null,"deployment":{"id":"dpl_2","name":"taco","url":"https://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.vercel.app"}}}`)
	ev := mustRecognize(t, nil, long, &orderState{})
	if n := len([]rune(ev.Summary.Title)); n > maxTitleRunes {
		t.Fatalf("title has %d runes, want <= %d", n, maxTitleRunes)
	}
	if n := len([]rune(ev.Summary.Body)); n > maxBodyRunes {
		t.Fatalf("body has %d runes, want <= %d", n, maxBodyRunes)
	}
}

func TestVerifiedComesFromInboundContextOnly(t *testing.T) {
	body := officialBody("deployment.ready", "wh_1", json.RawMessage(`1662718047744`), json.RawMessage(`null`), "dpl_1")

	recognized := mustRecognize(t, nil, body, &orderState{})
	if recognized.Source.Verified {
		t.Fatal("the plugin must never self-report a verified source")
	}

	// A gateway that verified the inbound signature may pass verified=true; the
	// normalizer must not downgrade that trusted statement.
	trusted := recognized
	trusted.Source.Verified = true
	normalized, err := normalizeEvent(trusted, &orderState{})
	if err != nil {
		t.Fatalf("normalize: %v", err)
	}
	if !normalized.Source.Verified {
		t.Fatal("normalization must preserve the inbound context's verified statement")
	}
}

func TestMergeScopeRequiresProjectIdentity(t *testing.T) {
	body := json.RawMessage(`{"type":"deployment.ready","id":"wh_1","createdAt":1662718047744,"payload":{"target":null,"deployment":{"id":"dpl_1","url":"https://x.vercel.app"}}}`)
	ev := mustRecognize(t, nil, body, &orderState{})
	if ev.MergeKey != "" {
		t.Fatalf("without a project identity there is no current-state claim, got %q", ev.MergeKey)
	}
	if ev.Summary.Title == "" {
		t.Fatal("the event is still a signal with a deterministic summary")
	}
}
