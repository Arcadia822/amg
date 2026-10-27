package api

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/plugin"
	"github.com/arcadia/amg/internal/runtime"
	"github.com/arcadia/amg/pkg/model"
)

// TestVercelDeploymentSignalsThroughGateway installs the real Vercel App plugin
// (an external stdio JSON-RPC process) into a real registry and posts
// official-shape webhook bodies through the gateway's POST /webhook route. It
// proves the catalog, filter validation, deterministic summaries, delivery-id
// dedup, the project-environment current-state merge and retained history
// without contacting Vercel.
func TestVercelDeploymentSignalsThroughGateway(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()

	registry, err := plugin.New(ctx, plugin.Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("failed to create plugin registry: %v", err)
	}
	t.Cleanup(func() { registry.Close() })
	// The runtime directory is the single owner of runtime ids on this gateway,
	// so it is built before the plugin install claims any id.
	runtimes, err := runtime.NewDirectory(runtime.Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("failed to create the runtime directory: %v", err)
	}
	t.Cleanup(func() { runtimes.Close() })
	registry.SetRuntimeOwner(runtimes)

	pluginDir, err := filepath.Abs(filepath.Join("..", "..", "examples", "plugins", "vercel_app"))
	if err != nil {
		t.Fatalf("resolve plugin dir: %v", err)
	}
	if err := registry.Install(ctx, pluginDir); err != nil {
		t.Fatalf("install the vercel plugin: %v", err)
	}

	svc, err := core.New(ctx, core.Options{
		DataDir:         dataDir,
		Catalog:         registry,
		AppAuthorizer:   registry,
		MessageComposer: registry,
		Runtimes:        runtimes,
	})
	if err != nil {
		t.Fatalf("failed to create core service: %v", err)
	}
	t.Cleanup(func() { svc.Close() })

	server, err := New(svc, registry)
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}
	handler := server.Handler()

	// The installed external App appears in the ordinary catalog with the
	// schema-derived event types, fields and both delivery modes.
	status, body := gatewayRequest(t, handler, http.MethodGet, "/api/v1/apps", nil, nil)
	if status != http.StatusOK {
		t.Fatalf("GET /api/v1/apps: HTTP %d: %s", status, body)
	}
	var apps []model.App
	if err := json.Unmarshal(body, &apps); err != nil {
		t.Fatalf("decode apps: %v", err)
	}
	vercel := findApp(apps, "vercel")
	if vercel == nil {
		t.Fatalf("installed app missing from catalog: %s", body)
	}
	if !vercel.Delivery.SupportsMode(model.SubscriptionModeInSession, "") || !vercel.Delivery.SupportsMode(model.SubscriptionModeNewSession, "") {
		t.Fatalf("delivery modes = %v, want both", vercel.Delivery.Modes)
	}
	for _, want := range []string{"deployment.created", "deployment.ready", "deployment.error", "deployment.canceled", "deployment.promoted"} {
		if !containsString(vercel.EventTypes, want) {
			t.Fatalf("event types = %v, want %q", vercel.EventTypes, want)
		}
	}
	for _, path := range []string{
		"data.payload.deployment.url",
		"data.payload.deployment.id",
		"data.payload.project.id",
		"data.payload.target",
		"data.payload.deployment.meta.githubCommitSha",
	} {
		if !hasFieldPath(vercel.Fields, path) {
			t.Fatalf("catalog fields must declare %q", path)
		}
	}

	// A subscription outside the declared schema is refused; a real one is accepted.
	bogus := map[string]any{
		"mode":     "in-session",
		"owner_id": "sess_vercel",
		"app":      "vercel",
		"filters": []map[string]any{
			{"path": "data.payload.no_such_field", "op": "eq", "value": "x"},
		},
	}
	status, body = gatewayRequest(t, handler, http.MethodPost, "/api/v1/subscriptions", bogus, nil)
	if status != http.StatusBadRequest || !strings.Contains(string(body), "unknown field path") {
		t.Fatalf("a filter outside the app schema must be rejected, got HTTP %d: %s", status, body)
	}

	status, body = gatewayRequest(t, handler, http.MethodPost, "/api/v1/sessions", map[string]any{
		"id":    "sess_vercel",
		"kind":  "session",
		"title": "Vercel watcher",
	}, nil)
	if status != http.StatusOK {
		t.Fatalf("register session: HTTP %d: %s", status, body)
	}

	productionFilters := []map[string]any{
		{"path": "type", "op": "eq", "value": "deployment.error"},
		{"path": "data.payload.target", "op": "eq", "value": "production"},
		{"path": "data.payload.project.id", "op": "eq", "value": "prj_taco"},
	}
	status, body = gatewayRequest(t, handler, http.MethodPost, "/api/v1/subscriptions", map[string]any{
		"mode":          "in-session",
		"owner_id":      "sess_vercel",
		"app":           "vercel",
		"filters":       productionFilters,
		"enabled":       false,
		"enable-notify": true,
	}, nil)
	if status != http.StatusOK {
		t.Fatalf("the declared production filter must validate, got HTTP %d: %s", status, body)
	}
	var filterSub model.Subscription
	if err := json.Unmarshal(body, &filterSub); err != nil {
		t.Fatalf("decode subscription: %v", err)
	}
	if status, body = gatewayRequest(t, handler, http.MethodDelete, "/api/v1/subscriptions/"+filterSub.ID, nil, nil); status != http.StatusOK {
		t.Fatalf("delete the disabled filter subscription: HTTP %d: %s", status, body)
	}

	// One ordinary subscription receives every deployment signal of this App so
	// notification replacement is observable.
	status, body = gatewayRequest(t, handler, http.MethodPost, "/api/v1/subscriptions", map[string]any{
		"mode":          "in-session",
		"owner_id":      "sess_vercel",
		"app":           "vercel",
		"filters":       []map[string]any{},
		"enabled":       true,
		"enable-notify": true,
	}, nil)
	if status != http.StatusOK {
		t.Fatalf("subscribe to the vercel app: HTTP %d: %s", status, body)
	}

	const (
		base      = 1662718000000
		created   = base + 1000
		readyA    = base + 2000
		readyB    = base + 4000
		lateA     = base + 4500
		prodReady = base + 5000
		promoted  = base + 5100
	)

	// Official-shape deliveries. The signature header must be stripped by the
	// gateway before recognition, and no header can by itself mark the source
	// verified.
	createdEvent := postVercelWebhook(t, handler, "deployment.created", "wh_created", created, "null", "dpl_a")
	if createdEvent.AppID != "vercel" || createdEvent.Type != "deployment.created" {
		t.Fatalf("created event = %q/%q", createdEvent.AppID, createdEvent.Type)
	}
	if createdEvent.MergeKey != "vercel:deployment:prj_taco:preview" {
		t.Fatalf("created merge key = %q", createdEvent.MergeKey)
	}
	if createdEvent.Source.Verified {
		t.Fatal("the gateway verifies no inbound signature, so a delivery must stay unverified")
	}
	if _, ok := createdEvent.Source.Headers["X-Vercel-Signature"]; ok {
		t.Fatal("signature material must never reach recognition or persistence")
	}
	if !createdEvent.OccurredAt.Equal(timeMilli(created)) {
		t.Fatalf("occurred_at = %s, want the official createdAt", createdEvent.OccurredAt)
	}

	readyEventA := postVercelWebhook(t, handler, "deployment.ready", "wh_ready_a", readyA, "null", "dpl_a")
	if readyEventA.MergeKey != createdEvent.MergeKey {
		t.Fatalf("ready must compose the same preview state, got %q", readyEventA.MergeKey)
	}
	if readyEventA.Summary.Title != "[Vercel] ready taco preview" {
		t.Fatalf("summary title = %q, want the deterministic ready state", readyEventA.Summary.Title)
	}
	if !strings.Contains(readyEventA.Summary.Body, "https://taco-abc.vercel.app") || !strings.Contains(readyEventA.Summary.Body, "commit 0123456") {
		t.Fatalf("summary body = %q", readyEventA.Summary.Body)
	}

	readyEventB := postVercelWebhook(t, handler, "deployment.ready", "wh_ready_b", readyB, "null", "dpl_b")
	if readyEventB.MergeKey != "vercel:deployment:prj_taco:preview" {
		t.Fatalf("the newer deployment must own the current state, got %q", readyEventB.MergeKey)
	}

	// The replaced deployment's failure arrives after the newer deployment is
	// ready, and with a newer event time than that ready: the slot remembers its
	// occupant, so the failure stays in history and never becomes the state.
	lateEvent := postVercelWebhook(t, handler, "deployment.error", "wh_late_a", lateA, "null", "dpl_a")
	if lateEvent.MergeKey == readyEventB.MergeKey {
		t.Fatal("a late failure of a replaced deployment must not replace the current state")
	}
	if lateEvent.MergeKey != "vercel:deployment:prj_taco:preview:dpl_a" {
		t.Fatalf("stale merge key = %q", lateEvent.MergeKey)
	}
	if !strings.Contains(lateEvent.Summary.Title, "(stale)") {
		t.Fatalf("stale summary = %q", lateEvent.Summary.Title)
	}

	// A redelivery of the same official event id is deduplicated by the gateway.
	duplicate := postVercelWebhook(t, handler, "deployment.ready", "wh_ready_b", readyB, "null", "dpl_b")
	if duplicate.ID != readyEventB.ID {
		t.Fatalf("redelivery produced a new event %q, want dedup to %q", duplicate.ID, readyEventB.ID)
	}

	productionReady := postVercelWebhook(t, handler, "deployment.ready", "wh_prod_ready", prodReady, `"production"`, "dpl_c")
	if productionReady.MergeKey != "vercel:deployment:prj_taco:production" {
		t.Fatalf("production merge key = %q", productionReady.MergeKey)
	}
	if productionReady.Summary.Title != "[Vercel] ready taco production" {
		t.Fatalf("production ready summary = %q", productionReady.Summary.Title)
	}

	// The official promoted event carries no payload.target; it states that the
	// deployment now serves production traffic and composes the same state.
	promotedEvent := postVercelWebhook(t, handler, "deployment.promoted", "wh_prod_promoted", promoted, "", "dpl_c")
	if promotedEvent.MergeKey != productionReady.MergeKey {
		t.Fatalf("promoted must compose the production state, got %q vs %q", promotedEvent.MergeKey, productionReady.MergeKey)
	}
	if promotedEvent.Summary.Title != "[Vercel] promoted taco production" {
		t.Fatalf("promoted summary = %q", promotedEvent.Summary.Title)
	}

	// A body outside the official deployment shape is not claimed by this App.
	status, body = gatewayRequest(t, handler, http.MethodPost, "/webhook", json.RawMessage(`{"type":"project.created","id":"wh_project","payload":{"project":{"id":"prj_taco"}}}`), map[string]string{"x-vercel-event": "project.created"})
	if status != http.StatusOK {
		t.Fatalf("unrecognized body: HTTP %d: %s", status, body)
	}
	var fallback model.Event
	if err := json.Unmarshal(body, &fallback); err != nil {
		t.Fatalf("decode fallback: %v", err)
	}
	if fallback.AppID != plugin.UnrecognizedAppID {
		t.Fatalf("a non-deployment Vercel body must be staged under the unrecognized App, got %q", fallback.AppID)
	}
	var staged struct {
		Format string `json:"format"`
		Reason string `json:"reason"`
	}
	if err := json.Unmarshal(fallback.Data, &staged); err != nil {
		t.Fatalf("decode staged envelope: %v", err)
	}
	if staged.Format != plugin.UnrecognizedEnvelopeFormat || staged.Reason != plugin.UnrecognizedReasonNoPluginClaimed {
		t.Fatalf("staged envelope = %+v, want the unclaimed-request record", staged)
	}

	// The current-state notification of one project environment is replaced;
	// the superseded deployment stays readable in history, never as the state.
	status, body = gatewayRequest(t, handler, http.MethodGet, "/api/v1/subscribers/sess_vercel/notifications", nil, nil)
	if status != http.StatusOK {
		t.Fatalf("notifications: HTTP %d: %s", status, body)
	}
	var notifications []model.Notification
	if err := json.Unmarshal(body, &notifications); err != nil {
		t.Fatalf("decode notifications: %v", err)
	}
	if len(notifications) != 3 {
		t.Fatalf("notifications = %d, want the preview current state, the stale deployment and the production state: %s", len(notifications), body)
	}
	titles := map[string]int{}
	for _, n := range notifications {
		titles[n.Summary.Title]++
	}
	if titles["[Vercel] ready taco preview"] != 1 {
		t.Fatalf("preview current state = %v, want the newer deployment's ready notice", titles)
	}
	if titles["[Vercel] failed taco preview (stale)"] != 1 {
		t.Fatalf("stale preview failure missing from history notifications: %v", titles)
	}
	if titles["[Vercel] promoted taco production"] != 1 {
		t.Fatalf("production current state must be the promotion: %v", titles)
	}
	if titles["[Vercel] created taco preview"] != 0 {
		t.Fatalf("the created signal must be replaced by the ready state: %v", titles)
	}

	// History keeps every admitted event, including the stale failure.
	status, body = gatewayRequest(t, handler, http.MethodGet, "/api/v1/subscribers/sess_vercel/apps/vercel/events?limit=100", nil, nil)
	if status != http.StatusOK {
		t.Fatalf("events: HTTP %d: %s", status, body)
	}
	var page model.EventPage
	if err := json.Unmarshal(body, &page); err != nil {
		t.Fatalf("decode events: %v", err)
	}
	if len(page.Events) != 6 {
		t.Fatalf("retained events = %d, want created/readyA/readyB/staleA/prodReady/promoted: %s", len(page.Events), body)
	}
	if !hasEventID(page.Events, lateEvent.ID) {
		t.Fatalf("the stale failure must stay in history: %s", body)
	}
	if hasEventID(page.Events, fallback.ID) {
		t.Fatal("the generic webhook fallback must not appear in the vercel app history")
	}

	// Big numeric ids keep every digit through storage, and a missing timestamp
	// stays honestly unknown.
	big := json.RawMessage(`{"type":"deployment.ready","id":123456789012345678901234567890,"payload":{"project":{"id":"prj_taco"},"target":null,"deployment":{"id":"dpl_big","name":"taco","url":"https://taco-big.vercel.app","meta":{"buildId":987654321098765432109876543210}}}}`)
	status, body = gatewayRequest(t, handler, http.MethodPost, "/webhook", big, map[string]string{"x-vercel-event": "deployment.ready"})
	if status != http.StatusOK {
		t.Fatalf("big-id webhook: HTTP %d: %s", status, body)
	}
	var bigEvent model.Event
	if err := json.Unmarshal(body, &bigEvent); err != nil {
		t.Fatalf("decode big event: %v", err)
	}
	if bigEvent.DedupKey != "vercel:123456789012345678901234567890" {
		t.Fatalf("dedup key = %q, want every digit", bigEvent.DedupKey)
	}
	if !bigEvent.OccurredAt.Equal(bigEvent.ReceivedAt) {
		t.Fatalf("a missing createdAt stays unknown at the plugin and the gateway stamps its own reception time, got occurred=%s received=%s", bigEvent.OccurredAt, bigEvent.ReceivedAt)
	}

	status, body = gatewayRequest(t, handler, http.MethodGet, "/api/v1/subscribers/sess_vercel/events/"+bigEvent.ID, nil, nil)
	if status != http.StatusOK {
		t.Fatalf("big event detail: HTTP %d: %s", status, body)
	}
	var bigDetail model.EventDetail
	if err := json.Unmarshal(body, &bigDetail); err != nil {
		t.Fatalf("decode big event detail: %v", err)
	}
	if !bytes.Contains(bigDetail.Event.Data, []byte("987654321098765432109876543210")) {
		t.Fatalf("stored data lost precision: %s", bigDetail.Event.Data)
	}
	if !bytes.Contains(bigDetail.Event.Data, []byte("123456789012345678901234567890")) {
		t.Fatalf("stored data lost the big delivery id: %s", bigDetail.Event.Data)
	}

	status, body = gatewayRequest(t, handler, http.MethodGet, "/api/v1/subscribers/sess_vercel/events/"+lateEvent.ID, nil, nil)
	if status != http.StatusOK {
		t.Fatalf("late event detail: HTTP %d: %s", status, body)
	}
	var lateDetail model.EventDetail
	if err := json.Unmarshal(body, &lateDetail); err != nil {
		t.Fatalf("decode late event detail: %v", err)
	}
	if lateDetail.Event.MergeKey != lateEvent.MergeKey {
		t.Fatalf("stored merge key = %q, want %q", lateDetail.Event.MergeKey, lateEvent.MergeKey)
	}
	if !strings.Contains(string(lateDetail.Event.Data), `"deployment":{"id":"dpl_a"`) {
		t.Fatalf("stored data must carry the original payload: %s", lateDetail.Event.Data)
	}
}

func postVercelWebhook(t *testing.T, handler http.Handler, eventType, deliveryID string, createdAt int64, target, deploymentID string) model.Event {
	t.Helper()
	targetField := ""
	if target != "" {
		targetField = `,"target":` + target
	}
	body := json.RawMessage(`{"type":"` + eventType + `","id":"` + deliveryID + `","createdAt":` + jsonInt(createdAt) + `,"region":"iad1","payload":{"team":{"id":"team_1"},"user":{"id":"user_1"},"project":{"id":"prj_taco"}` + targetField + `,"links":{"deployment":"https://vercel.com/taco/` + deploymentID + `","project":"https://vercel.com/taco"},"deployment":{"id":"` + deploymentID + `","name":"taco","url":"https://taco-abc.vercel.app","meta":{"githubCommitSha":"0123456789abcdef0123456789abcdef01234567"}}}}`)
	status, response := gatewayRequest(t, handler, http.MethodPost, "/webhook", body, map[string]string{
		"x-vercel-event":     eventType,
		"x-vercel-signature": "unverified-test-signature",
	})
	if status != http.StatusOK {
		t.Fatalf("POST /webhook %s: HTTP %d: %s", eventType, status, response)
	}
	var ev model.Event
	if err := json.Unmarshal(response, &ev); err != nil {
		t.Fatalf("decode %s event: %v", eventType, err)
	}
	return ev
}

func gatewayRequest(t *testing.T, handler http.Handler, method, path string, body any, headers map[string]string) (int, []byte) {
	t.Helper()
	var reader io.Reader
	switch value := body.(type) {
	case nil:
	case []byte:
		reader = bytes.NewReader(value)
	case json.RawMessage:
		reader = bytes.NewReader(value)
	default:
		raw, err := json.Marshal(value)
		if err != nil {
			t.Fatalf("marshal request body: %v", err)
		}
		reader = bytes.NewReader(raw)
	}
	req := httptest.NewRequest(method, path, reader)
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec.Code, rec.Body.Bytes()
}

func jsonInt(value int64) string {
	return strconv.FormatInt(value, 10)
}

func findApp(apps []model.App, id string) *model.App {
	for i := range apps {
		if apps[i].ID == id {
			return &apps[i]
		}
	}
	return nil
}

func containsString(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

func hasFieldPath(fields []model.Field, path string) bool {
	for _, field := range fields {
		if field.Path == path {
			return true
		}
	}
	return false
}

func hasEventID(events []model.EventRow, id string) bool {
	for _, event := range events {
		if event.ID == id {
			return true
		}
	}
	return false
}

func timeMilli(ms int64) time.Time {
	return time.UnixMilli(ms).UTC()
}
