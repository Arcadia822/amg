package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/plugin"
	"github.com/arcadia/amg/pkg/model"
)

func TestResourceOwnerHTTPBindingAndHistoryIsolation(t *testing.T) {
	ctx := context.Background()
	catalog := catalogFixture()
	catalog.apps[0].RetainedHistory = true
	catalog.apps[0].Resources = []model.AppResource{
		{ID: "res_owner_journey", Name: "Concrete App", BindingMode: "explicit-owner", Status: "active"},
		{ID: "res_other_journey", Name: "Other concrete App", BindingMode: "explicit-owner", Status: "active"},
	}
	_, svc, owner := newToolEnvWith(t, catalog)
	foreign, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_owner_http_foreign", Harness: "omp", Workspace: "/tmp/foreign-owner-http"})
	if err != nil {
		t.Fatal(err)
	}
	for _, session := range []model.Subscriber{owner, foreign} {
		if err := svc.PutAgent(ctx, model.Subscriber{ID: session.OwnerID, Title: session.OwnerID}, model.AgentSettings{Harness: session.Harness, Workspace: session.Workspace}); err != nil {
			t.Fatalf("register the fixture's actual stable Agent identity: %v", err)
		}
		if _, err := svc.CreateSubscription(ctx, model.Subscription{App: "github", Mode: model.SubscriptionModeInSession, CreatedBySessionID: session.ID, Enabled: true}); err != nil {
			t.Fatalf("create pre-binding broad subscription: %v", err)
		}
	}
	registry, err := plugin.New(ctx, plugin.Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = registry.Close() })
	server, err := New(svc, registry)
	if err != nil {
		t.Fatal(err)
	}
	handler := server.Handler()
	const ownerPath = "/api/v1/apps/github/resources/res_owner_journey/owner"
	ownerBody := `{"owner_id":"` + owner.OwnerID + `"}`
	foreignBody := `{"owner_id":"` + foreign.OwnerID + `"}`

	initial := ownerHTTPResource(t, ownerHTTPDo(t, handler, http.MethodGet, ownerPath, "", "", http.StatusOK))
	if initial.ID != "res_owner_journey" || initial.OwnerID != "" {
		t.Fatalf("declared resource must be discoverable without implicit ownership: %+v", initial)
	}
	for _, sessionID := range []string{owner.ID, foreign.ID, "sess_unknown_owner_header"} {
		for _, method := range []string{http.MethodPut, http.MethodDelete} {
			ownerHTTPDo(t, handler, method, ownerPath, ownerBody, sessionID, http.StatusForbidden)
		}
	}
	if got := ownerHTTPResource(t, ownerHTTPDo(t, handler, http.MethodGet, ownerPath, "", "", http.StatusOK)); got.OwnerID != "" {
		t.Fatalf("session-bearing bind attempts changed ownership: %+v", got)
	}
	bound := ownerHTTPResource(t, ownerHTTPDo(t, handler, http.MethodPut, ownerPath, ownerBody, "", http.StatusOK))
	if bound.OwnerID != owner.OwnerID {
		t.Fatalf("management bind lost the stable owner: %+v", bound)
	}
	ownerHTTPDo(t, handler, http.MethodPut, ownerPath, ownerBody, "", http.StatusOK)
	ownerHTTPDo(t, handler, http.MethodPut, ownerPath, foreignBody, "", http.StatusForbidden)
	ownerHTTPDo(t, handler, http.MethodDelete, ownerPath, foreignBody, "", http.StatusForbidden)
	for _, sessionID := range []string{owner.ID, foreign.ID, "sess_unknown_owner_header"} {
		for _, method := range []string{http.MethodPut, http.MethodDelete} {
			ownerHTTPDo(t, handler, method, ownerPath, ownerBody, sessionID, http.StatusForbidden)
		}
	}
	if got := ownerHTTPResource(t, ownerHTTPDo(t, handler, http.MethodGet, ownerPath, "", "", http.StatusOK)); got.OwnerID != owner.OwnerID {
		t.Fatalf("conflicting or session-bearing writes changed the binding: %+v", got)
	}
	ownerHTTPDo(t, handler, http.MethodPut, "/api/v1/apps/github/resources/res_other_journey/owner", foreignBody, "", http.StatusOK)

	ownerAccess := model.WithAccessContext(ctx, model.AccessContext{SessionID: owner.ID})
	if _, err := svc.CreateSubscription(ownerAccess, model.Subscription{App: "github", ResourceID: initial.ID, Mode: model.SubscriptionModeInSession, CreatedBySessionID: owner.ID, Enabled: true}); err != nil {
		t.Fatalf("create the owner's explicit resource subscription: %v", err)
	}

	app, err := svc.AppContext("github")
	if err != nil {
		t.Fatal(err)
	}
	original, err := app.Publish(ctx, model.Event{ResourceID: initial.ID, Type: "pull_request", DedupKey: "owner-http-original", Summary: model.Summary{Title: "Owner private intake"}, Data: json.RawMessage(`{"action":"opened","number":1}`)})
	if err != nil {
		t.Fatal(err)
	}
	ownerHTTPExpectEvents(t, handler, owner.ID, "retained", "", original.ID)
	ownerHTTPExpectEvents(t, handler, owner.ID, "received", "", original.ID)
	ownerHTTPExpectEvents(t, handler, foreign.ID, "retained", "")
	ownerHTTPExpectEvents(t, handler, foreign.ID, "received", "")
	ownerHTTPPrivateDetail(t, handler, foreign.ID, "/api/v1/subscribers/"+foreign.ID+"/events/"+original.ID)
	ownerHTTPDo(t, handler, http.MethodGet, "/api/v1/subscribers/"+foreign.ID+"/apps/github/events?scope=retained&resource_id="+initial.ID, "", foreign.ID, http.StatusForbidden)
	ownerHTTPExpectEvents(t, handler, foreign.ID, "retained", "res_other_journey")
	ownerHTTPPrivateDetail(t, handler, foreign.ID, "/api/v1/subscribers/"+foreign.ID+"/events/"+original.ID+"?resource_id=res_other_journey")

	unbound := ownerHTTPResource(t, ownerHTTPDo(t, handler, http.MethodDelete, ownerPath, ownerBody, "", http.StatusOK))
	if unbound.OwnerID != "" {
		t.Fatalf("unbind left an owner: %+v", unbound)
	}
	ownerHTTPDo(t, handler, http.MethodDelete, ownerPath, ownerBody, "", http.StatusOK)
	ownerHTTPExpectEvents(t, handler, foreign.ID, "retained", initial.ID)
	ownerHTTPPrivateDetail(t, handler, foreign.ID, "/api/v1/subscribers/"+foreign.ID+"/events/"+original.ID)
	duplicate, err := app.Publish(ctx, model.Event{ResourceID: initial.ID, Type: "pull_request", DedupKey: "owner-http-original", Data: json.RawMessage(`{"action":"closed","number":999}`)})
	if err != nil || duplicate.ID != original.ID {
		t.Fatalf("unbind must not reinterpret a dedup retry: %+v, %v", duplicate, err)
	}
	ownerHTTPExpectEvents(t, handler, foreign.ID, "retained", initial.ID)
	ownerHTTPExpectEvents(t, handler, owner.ID, "retained", initial.ID, original.ID)
	ordinary, err := app.Publish(ctx, model.Event{ResourceID: initial.ID, Type: "pull_request", DedupKey: "owner-http-unbound", Data: json.RawMessage(`{"action":"opened","number":2}`)})
	if err != nil {
		t.Fatal(err)
	}
	ownerHTTPExpectEvents(t, handler, foreign.ID, "retained", initial.ID, ordinary.ID)
	ownerHTTPExpectEvents(t, handler, owner.ID, "retained", initial.ID, original.ID, ordinary.ID)

	ownerHTTPDo(t, handler, http.MethodPut, ownerPath, foreignBody, "", http.StatusOK)
	newOwnerEvent, err := app.Publish(ctx, model.Event{ResourceID: initial.ID, Type: "pull_request", DedupKey: "owner-http-new-owner", Data: json.RawMessage(`{"action":"opened","number":3}`)})
	if err != nil {
		t.Fatal(err)
	}
	ownerHTTPExpectEvents(t, handler, foreign.ID, "retained", initial.ID, ordinary.ID, newOwnerEvent.ID)
	ownerHTTPPrivateDetail(t, handler, foreign.ID, "/api/v1/subscribers/"+foreign.ID+"/events/"+original.ID)
}

func TestResourceOwnerBindingAndRetainedAudienceSurviveCoreReopen(t *testing.T) {
	ctx := context.Background()
	management := model.WithAccessContext(ctx, model.AccessContext{Management: true})
	catalog := catalogFixture()
	catalog.apps[0].RetainedHistory = true
	catalog.apps[0].Resources = []model.AppResource{{ID: "res_reopened_owner", BindingMode: "explicit-owner", Status: "active"}}
	dir := t.TempDir()
	svc, err := core.New(ctx, core.Options{DataDir: dir, Catalog: catalog})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	const ownerID = "agent_reopened_owner"
	if err := svc.PutAgent(ctx, model.Subscriber{ID: ownerID}, model.AgentSettings{Harness: "omp", Workspace: "/tmp/original-owner"}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.BindAppResource(management, "github", "res_reopened_owner", ownerID); err != nil {
		t.Fatal(err)
	}
	app, err := svc.AppContext("github")
	if err != nil {
		t.Fatal(err)
	}
	event, err := app.Publish(ctx, model.Event{ResourceID: "res_reopened_owner", Type: "pull_request", DedupKey: "reopen-original", Data: json.RawMessage(`{"action":"opened","number":4}`)})
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.Close(); err != nil {
		t.Fatal(err)
	}
	svc, err = core.New(ctx, core.Options{DataDir: dir, Catalog: catalog})
	if err != nil {
		t.Fatal(err)
	}
	binding, err := svc.AppResourceOwner(management, "github", "res_reopened_owner")
	if err != nil || binding.OwnerID != ownerID {
		t.Fatalf("Core reopen lost stable ownership: %+v, %v", binding, err)
	}
	replacement, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_reopened_owner", OwnerID: ownerID, Harness: "omp", Workspace: "/tmp/replacement-owner"})
	if err != nil {
		t.Fatal(err)
	}
	reader := model.WithAccessContext(ctx, model.AccessContext{SessionID: replacement.ID})
	page, err := svc.EventsRetained(reader, replacement.ID, "github", "", 100)
	if err != nil || len(page.Events) != 1 || page.Events[0].ID != event.ID {
		t.Fatalf("replacement must recover admitted intake after Core reopen: %+v, %v", page, err)
	}
	app, err = svc.AppContext("github")
	if err != nil {
		t.Fatal(err)
	}
	duplicate, err := app.Publish(ctx, model.Event{ResourceID: "res_reopened_owner", Type: "pull_request", DedupKey: "reopen-original", Data: json.RawMessage(`{"action":"closed","number":5}`)})
	if err != nil || duplicate.ID != event.ID {
		t.Fatalf("Core reopen must preserve source dedup identity: %+v, %v", duplicate, err)
	}
	foreign, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_reopened_foreign", Harness: "omp", Workspace: "/tmp/foreign-reopened"})
	if err != nil {
		t.Fatal(err)
	}
	foreignReader := model.WithAccessContext(ctx, model.AccessContext{SessionID: foreign.ID})
	foreignPage, err := svc.EventsRetained(foreignReader, foreign.ID, "github", "", 100)
	if err != nil || len(foreignPage.Events) != 0 {
		t.Fatalf("Core reopen exposed the frozen owner audience: %+v, %v", foreignPage, err)
	}
}

func ownerHTTPDo(t *testing.T, handler http.Handler, method, path, body, sessionID string, want int) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if sessionID != "" {
		req.Header.Set("X-AMG-Session-ID", sessionID)
	}
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, req)
	if recorder.Code != want {
		t.Fatalf("%s %s as %q returned %d, want %d: %s", method, path, sessionID, recorder.Code, want, recorder.Body.String())
	}
	return recorder
}

func ownerHTTPResource(t *testing.T, response *httptest.ResponseRecorder) model.AppResource {
	t.Helper()
	var resource model.AppResource
	if err := json.Unmarshal(response.Body.Bytes(), &resource); err != nil {
		t.Fatalf("decode resource response: %v", err)
	}
	return resource
}

func ownerHTTPExpectEvents(t *testing.T, handler http.Handler, sessionID, scope, resourceID string, eventIDs ...string) {
	t.Helper()
	path := "/api/v1/subscribers/" + sessionID + "/apps/github/events?scope=" + scope
	if resourceID != "" {
		path += "&resource_id=" + resourceID
	}
	response := ownerHTTPDo(t, handler, http.MethodGet, path, "", sessionID, http.StatusOK)
	var page model.EventPage
	if err := json.Unmarshal(response.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	if len(page.Events) != len(eventIDs) {
		t.Fatalf("%s returned %+v, want IDs %v", path, page.Events, eventIDs)
	}
	seen := make(map[string]bool, len(page.Events))
	for _, row := range page.Events {
		seen[row.ID] = true
	}
	for _, id := range eventIDs {
		if !seen[id] {
			t.Fatalf("%s omitted authorized event %s: %+v", path, id, page.Events)
		}
	}
}

func ownerHTTPPrivateDetail(t *testing.T, handler http.Handler, sessionID, path string) {
	t.Helper()
	response := ownerHTTPDo(t, handler, http.MethodGet, path, "", sessionID, http.StatusBadRequest)
	var refusal struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &refusal); err != nil || refusal.Error != core.ErrNotFound.Error() {
		t.Fatalf("private detail must be indistinguishable from a missing event: %s, %v", response.Body.String(), err)
	}
}

func TestResourceSelfClaimToolJourney(t *testing.T) {
	ctx := context.Background()
	catalog := catalogFixture()
	catalog.apps[0].Capabilities = []model.AppCapability{{
		Name:              model.BotChannelCapability,
		Modes:             []string{model.BotChannelModeCore},
		InboundEventTypes: []string{"message.received"},
		ConversationField: "data.chat_id",
		DirectField:       "data.chat_type",
		DirectValues:      []string{"p2p"},
	}}
	catalog.apps[0].Resources = []model.AppResource{
		{ID: "res_self_claim", Name: "Self Claim Bot", BindingMode: "explicit-owner", Status: "active"},
	}
	_, svc, owner := newToolEnvWith(t, catalog)
	foreign, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_self_claim_foreign", Harness: "omp", Workspace: "/tmp/foreign-self-claim"})
	if err != nil {
		t.Fatal(err)
	}
	registry, err := plugin.New(ctx, plugin.Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = registry.Close() })
	server, err := New(svc, registry)
	if err != nil {
		t.Fatal(err)
	}
	handler := server.Handler()

	claimBody := `{"app_id":"github","resource_id":"res_self_claim"}`
	bound := ownerHTTPResource(t, ownerHTTPDo(t, handler, http.MethodPost, "/api/v1/tools/amg_resource_bind", claimBody, owner.ID, http.StatusOK))
	if bound.OwnerID != owner.OwnerID {
		t.Fatalf("amg_resource_bind bound owner_id = %q, want %q", bound.OwnerID, owner.OwnerID)
	}

	// Idempotent repeat claim by the same owner succeeds.
	repeat := ownerHTTPResource(t, ownerHTTPDo(t, handler, http.MethodPost, "/api/v1/tools/amg_resource_bind", claimBody, owner.ID, http.StatusOK))
	if repeat.OwnerID != owner.OwnerID {
		t.Fatalf("repeat amg_resource_bind owner_id = %q, want %q", repeat.OwnerID, owner.OwnerID)
	}

	// amg_channels reports bound=true and owner_id.
	channelsResp := ownerHTTPDo(t, handler, http.MethodPost, "/api/v1/tools/amg_channels", `{}`, owner.ID, http.StatusOK)
	var channels []model.BotChannel
	if err := json.Unmarshal(channelsResp.Body.Bytes(), &channels); err != nil {
		t.Fatalf("decode amg_channels: %v", err)
	}
	if len(channels) != 1 || len(channels[0].Resources) != 1 || !channels[0].Resources[0].Bound || channels[0].Resources[0].OwnerID != owner.OwnerID {
		t.Fatalf("unexpected amg_channels output: %+v", channels)
	}

	// Foreign session cannot hijack an already-bound resource.
	ownerHTTPDo(t, handler, http.MethodPost, "/api/v1/tools/amg_resource_bind", claimBody, foreign.ID, http.StatusForbidden)
	managementCheck := ownerHTTPResource(t, ownerHTTPDo(t, handler, http.MethodGet, "/api/v1/apps/github/resources/res_self_claim/owner", "", "", http.StatusOK))
	if managementCheck.OwnerID != owner.OwnerID {
		t.Fatalf("foreign self-claim changed owner to %q", managementCheck.OwnerID)
	}
}
