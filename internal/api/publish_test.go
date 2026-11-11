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
	"github.com/arcadia/amg/internal/runtime"
	"github.com/arcadia/amg/pkg/model"
)

const protectedAppID = "sealed"

// protectedCatalog declares one credential-protected App and authorizes reading it
// only for the single token a test presents. It is the smallest catalog that can
// answer both questions the publish response asks: is this App protected, and may
// this request read it.
type protectedCatalog struct {
	*stubCatalog
	token string
}

func newProtectedCatalog(token string) *protectedCatalog {
	return &protectedCatalog{
		stubCatalog: &stubCatalog{apps: []model.App{{
			ID: protectedAppID, Name: "Sealed", Enabled: true, Protected: true, RetainedHistory: true,
			Fields: []model.Field{{Path: "data.inbox_id", Type: "string"}},
		}}},
		token: token,
	}
}

func (c *protectedCatalog) AuthorizeApp(ctx context.Context, req model.AppAccessRequest) (model.AppAccessScope, error) {
	if req.App != protectedAppID {
		return model.AppAccessScope{App: req.App, Unrestricted: true}, nil
	}
	switch token := model.AccessContextFrom(ctx).Token; {
	case token == "":
		return model.AppAccessScope{}, model.ErrUnauthorized
	case token != c.token:
		return model.AppAccessScope{}, model.ErrForbidden
	default:
		return model.AppAccessScope{App: protectedAppID, Channels: []string{"sealed"}, Retained: true}, nil
	}
}

// catalogAuthority answers the publish-response read question from a bare
// catalog, without a Core service: a public App is readable by anyone, and a
// protected App only with the credential the request actually presented. Core
// passes itself in production, which adds the caller facts an Agent credential
// is resolved against.
type catalogAuthority struct{ catalog model.Catalog }

func (a catalogAuthority) MayReadEvent(ctx context.Context, event model.Event) bool {
	appID, channel := event.AppID, event.Channel
	if !appProtected(a.catalog, appID) {
		return true
	}
	authorizer, ok := a.catalog.(model.AppAuthorizer)
	if !ok || authorizer == nil {
		return false
	}
	scope, err := authorizer.AuthorizeApp(ctx, model.AppAccessRequest{App: appID, Operation: appReadOperation, Channel: channel})
	if err != nil {
		return false
	}
	if scope.App != appID {
		return false
	}
	if scope.Unrestricted {
		return true
	}
	for _, allowed := range scope.Channels {
		if allowed == channel {
			return true
		}
	}
	return false
}

// appProtected reports whether the catalog declares one App as credential-protected.
func appProtected(catalog model.Catalog, appID string) bool {
	if catalog == nil {
		return false
	}
	for _, app := range catalog.Apps() {
		if app.ID == appID {
			return app.Protected
		}
	}
	return false
}

func protectedEvent() model.Event {
	return model.Event{
		ID:       "evt_sealed",
		AppID:    protectedAppID,
		Type:     "sealed.message",
		Channel:  "sealed",
		DedupKey: "sealed-key",
		Summary:  model.Summary{Title: "Sealed", Body: "sender payload"},
		Data:     json.RawMessage(`{"content":"sender payload"}`),
		Source:   model.Source{Platform: "sealed"},
	}
}

// callInboxCreate goes through the same Core binding a real tool call gets: a
// registered session, the catalog-resolved App and a released scope.
func callInboxCreate(ctx context.Context, t *testing.T, svc *core.Service, registry *plugin.Registry, sessionID, name string) (any, error) {
	t.Helper()
	scope, err := svc.ToolCall(model.WithAccessContext(ctx, model.AccessContext{SessionID: sessionID}), plugin.InboxAppID)
	if err != nil {
		return nil, err
	}
	defer scope.Release()
	return registry.CallAppTool(ctx, model.AppToolCall{Name: "amg_inbox_create", App: plugin.InboxAppID, Scope: scope}, json.RawMessage(`{"name":"`+name+`"}`))
}

// TestPublishAdmissionWithholdsProtectedContent verifies the publish response policy:
// an event of a protected App is returned only to a request that may read that App,
// and every other publisher receives the admission facts without the summary, the
// Data or the source descriptor that a duplicate publication would hand back.
func TestPublishAdmissionWithholdsProtectedContent(t *testing.T) {
	catalog := newProtectedCatalog("receiver-token")
	event := protectedEvent()

	for _, tc := range []struct {
		name  string
		scope model.AccessContext
	}{
		{"anonymous", model.AccessContext{}},
		{"wrong token", model.AccessContext{Token: "not-the-token"}},
		{"session only", model.AccessContext{SessionID: "sess_1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := model.WithAccessContext(context.Background(), tc.scope)
			receipt, ok := publishAdmission(catalogAuthority{catalog}, ctx, event).(map[string]any)
			if !ok {
				t.Fatalf("expected an admission receipt, got %#v", publishAdmission(catalogAuthority{catalog}, ctx, event))
			}
			if receipt["admitted"] != true || receipt["id"] != event.ID {
				t.Fatalf("expected the admitted event id, got %#v", receipt)
			}
			if receipt["app_id"] != protectedAppID || receipt["type"] != event.Type || receipt["channel"] != event.Channel {
				t.Fatalf("expected the admission identity, got %#v", receipt)
			}
			for _, withheld := range []string{"data", "summary", "source"} {
				if _, present := receipt[withheld]; present {
					t.Fatalf("the receipt must not carry %q: %#v", withheld, receipt)
				}
			}
			// The receipt is also honest about the payload it withheld: nothing in it
			// reproduces the sender's content.
			encoded, err := json.Marshal(receipt)
			if err != nil {
				t.Fatalf("failed to encode the receipt: %v", err)
			}
			if strings.Contains(string(encoded), "sender payload") {
				t.Fatalf("the receipt leaked the stored payload: %s", encoded)
			}
		})
	}

	authorized := model.WithAccessContext(context.Background(), model.AccessContext{Token: "receiver-token"})
	if got, ok := publishAdmission(catalogAuthority{catalog}, authorized, event).(model.Event); !ok || got.ID != event.ID {
		t.Fatalf("a credential that may read the App must receive the admitted event, got %#v", publishAdmission(catalogAuthority{catalog}, authorized, event))
	}

	// A public App keeps the existing response: its events are already readable
	// without a credential, so an echo discloses nothing new.
	public := catalogFixture()
	anonymous := model.WithAccessContext(context.Background(), model.AccessContext{})
	if _, ok := publishAdmission(catalogAuthority{public}, anonymous, protectedEvent()).(model.Event); !ok {
		t.Fatalf("an App this catalog does not declare must not be treated as protected")
	}
	if got, ok := publishAdmission(catalogAuthority{public}, anonymous, model.Event{ID: "evt_public", AppID: "github"}).(model.Event); !ok || got.ID != "evt_public" {
		t.Fatalf("a public App must keep the full response, got %#v", publishAdmission(catalogAuthority{public}, anonymous, model.Event{ID: "evt_public", AppID: "github"}))
	}
}

// TestDuplicatePublicPublishWithholdsStoredOriginal drives the reported path end to
// end against the real gateway and the real Inbox App: an independent, credential-less
// program publishes to one Inbox address twice with the same deduplication key and a
// different payload. The second publication still resolves to the stored original -
// the same stable event id - but the response carries neither the original nor the
// new payload, so the duplicate key is no longer a read path into history.
func TestDuplicatePublicPublishWithholdsStoredOriginal(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()

	registry, err := plugin.New(ctx, plugin.Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("failed to create the plugin registry: %v", err)
	}
	t.Cleanup(func() { registry.Close() })

	runtimes, err := runtime.NewDirectory(runtime.Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("failed to create the runtime directory: %v", err)
	}
	t.Cleanup(func() { runtimes.Close() })
	registry.SetRuntimeOwner(runtimes)
	svc, err := core.New(ctx, core.Options{
		DataDir:         dataDir,
		Catalog:         registry,
		AppAuthorizer:   registry,
		MessageComposer: registry,
		Runtimes:        runtimes,
	})
	if err != nil {
		t.Fatalf("failed to create the core service: %v", err)
	}
	registry.Activate(svc)
	t.Cleanup(func() { svc.Close() })
	publisher, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_pub_probe", Title: "Publisher", Harness: "omp", Workspace: "/tmp/pub-ws"})
	if err != nil {
		t.Fatalf("failed to register the publishing session: %v", err)
	}

	created, err := callInboxCreate(ctx, t, svc, registry, publisher.ID, "publish-probe")
	if err != nil {
		t.Fatalf("failed to create the Inbox: %v", err)
	}
	raw, err := json.Marshal(created)
	if err != nil {
		t.Fatalf("failed to encode the creation result: %v", err)
	}
	var creation struct {
		Inbox model.AppResource `json:"inbox"`
	}
	if err := json.Unmarshal(raw, &creation); err != nil || creation.Inbox.ID == "" {
		t.Fatalf("failed to read the created Inbox from %s: %v", raw, err)
	}

	server, err := New(svc, registry)
	if err != nil {
		t.Fatalf("failed to build the gateway surface: %v", err)
	}
	handler := server.Handler()

	publish := func(content string) (model.Event, map[string]any) {
		t.Helper()
		body, err := json.Marshal(map[string]any{
			"app_id":    "inbox",
			"dedup_key": creation.Inbox.ID + ":shared-message",
			"data": map[string]any{
				"format":   "amg.message.v1",
				"inbox_id": creation.Inbox.ID,
				"message": map[string]any{
					"title":   "",
					"content": content,
					"data":    map[string]any{},
				},
			},
		})
		if err != nil {
			t.Fatalf("failed to encode the publication: %v", err)
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/events", strings.NewReader(string(body))))
		if rec.Code != http.StatusOK {
			t.Fatalf("publication to a named Inbox must be accepted, got HTTP %d: %s", rec.Code, rec.Body.String())
		}
		var envelope map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &envelope); err != nil {
			t.Fatalf("expected a JSON response, got %q", rec.Body.String())
		}
		var admitted model.Event
		if err := json.Unmarshal(rec.Body.Bytes(), &admitted); err != nil {
			t.Fatalf("failed to decode the admission response: %v", err)
		}
		return admitted, envelope
	}

	first, firstEnvelope := publish("first report")
	if first.ID == "" {
		t.Fatalf("expected a stable event id, got %s", firstEnvelope)
	}
	if firstEnvelope["admitted"] != true {
		t.Fatalf("expected an admission receipt, got %s", firstEnvelope)
	}
	for _, withheld := range []string{"data", "summary", "source"} {
		if _, present := firstEnvelope[withheld]; present {
			t.Fatalf("a credential-less publisher must not receive %q: %s", withheld, firstEnvelope)
		}
	}

	second, secondEnvelope := publish("changed body")
	if second.ID != first.ID {
		t.Fatalf("the duplicate must resolve to the stored original %q, got %q", first.ID, second.ID)
	}
	for _, withheld := range []string{"data", "summary", "source"} {
		if _, present := secondEnvelope[withheld]; present {
			t.Fatalf("the duplicate publication leaked the stored %q: %s", withheld, secondEnvelope)
		}
	}
	encoded, err := json.Marshal(secondEnvelope)
	if err != nil {
		t.Fatalf("failed to encode the receipt: %v", err)
	}
	for _, secret := range []string{"first report", "changed body"} {
		if strings.Contains(string(encoded), secret) {
			t.Fatalf("the duplicate response leaked a stored payload: %s", encoded)
		}
	}
}

// TestDuplicatePublishAcrossInboxesRequiresEventChannelAuthority drives the
// reported cross-Inbox path end to end: a publisher holding a valid Inbox A
// credential publishes to Inbox B with a duplicate deduplication key. The stored
// original is another sender's payload on Inbox B, and the A credential is scoped
// to A's channel only, so the response must be the admission receipt. The same
// duplicate publication with Inbox B's own credential keeps the readable response.
func TestDuplicatePublishAcrossInboxesRequiresEventChannelAuthority(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()

	registry, err := plugin.New(ctx, plugin.Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("failed to create the plugin registry: %v", err)
	}
	t.Cleanup(func() { registry.Close() })

	runtimes, err := runtime.NewDirectory(runtime.Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("failed to create the runtime directory: %v", err)
	}
	t.Cleanup(func() { runtimes.Close() })
	registry.SetRuntimeOwner(runtimes)
	svc, err := core.New(ctx, core.Options{
		DataDir:         dataDir,
		Catalog:         registry,
		AppAuthorizer:   registry,
		MessageComposer: registry,
		Runtimes:        runtimes,
	})
	if err != nil {
		t.Fatalf("failed to create the core service: %v", err)
	}
	registry.Activate(svc)
	t.Cleanup(func() { svc.Close() })
	publisher, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_pub_across", Title: "Publisher", Harness: "omp", Workspace: "/tmp/pub-ws"})
	if err != nil {
		t.Fatalf("failed to register the publishing session: %v", err)
	}

	createInbox := func(name string) (model.AppResource, string) {
		t.Helper()
		created, err := callInboxCreate(ctx, t, svc, registry, publisher.ID, name)
		if err != nil {
			t.Fatalf("failed to create the Inbox %q: %v", name, err)
		}
		raw, err := json.Marshal(created)
		if err != nil {
			t.Fatalf("failed to encode the creation result: %v", err)
		}
		var creation struct {
			Inbox model.AppResource `json:"inbox"`
			Token string            `json:"token"`
		}
		if err := json.Unmarshal(raw, &creation); err != nil || creation.Inbox.ID == "" || creation.Token == "" {
			t.Fatalf("failed to read the created Inbox from %s: %v", raw, err)
		}
		return creation.Inbox, creation.Token
	}
	_, tokenA := createInbox("publish-cross-a")
	inboxB, tokenB := createInbox("publish-cross-b")

	server, err := New(svc, registry)
	if err != nil {
		t.Fatalf("failed to build the gateway surface: %v", err)
	}
	handler := server.Handler()

	publish := func(token string, session string, content string) map[string]any {
		t.Helper()
		body, err := json.Marshal(map[string]any{
			"app_id":    "inbox",
			"type":      "inbox.message",
			"dedup_key": inboxB.ID + ":cross-message",
			"data": map[string]any{
				"format":   "amg.message.v1",
				"inbox_id": inboxB.ID,
				"message": map[string]any{
					"title":   "",
					"content": content,
					"data":    map[string]any{},
				},
			},
		})
		if err != nil {
			t.Fatalf("failed to encode the publication: %v", err)
		}
		req := httptest.NewRequest(http.MethodPost, "/api/v1/events", strings.NewReader(string(body)))
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		if session != "" {
			req.Header.Set("X-AMG-Session-ID", session)
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("publication must be accepted, got HTTP %d: %s", rec.Code, rec.Body.String())
		}
		var envelope map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &envelope); err != nil {
			t.Fatalf("expected a JSON response, got %q", rec.Body.String())
		}
		return envelope
	}

	// The original payload lands on Inbox B from an independent, credential-less sender.
	original := publish("", "", "original B payload")
	if original["admitted"] != true {
		t.Fatalf("a credential-less publisher must receive an admission receipt, got %s", original)
	}

	// A valid Inbox A credential is scoped to A's channel: it must not disclose the
	// stored original of Inbox B, and still gets the admission facts only.
	cross := publish(tokenA, "", "changed body")
	if cross["admitted"] != true {
		t.Fatalf("an Inbox A credential must not receive Inbox B's stored original, got %s", cross)
	}
	if channel, _ := cross["channel"].(string); channel != inboxB.Channel {
		t.Fatalf("the receipt must be honest about the returned event's channel %q, got %#v", inboxB.Channel, cross["channel"])
	}
	for _, withheld := range []string{"data", "summary", "source"} {
		if _, present := cross[withheld]; present {
			t.Fatalf("the cross-Inbox response leaked %q: %s", withheld, cross)
		}
	}
	encoded, err := json.Marshal(cross)
	if err != nil {
		t.Fatalf("failed to encode the receipt: %v", err)
	}
	for _, secret := range []string{"original B payload", "changed body"} {
		if strings.Contains(string(encoded), secret) {
			t.Fatalf("the cross-Inbox response leaked a stored payload: %s", encoded)
		}
	}

	// The same duplicate publication with Inbox B's credential keeps the readable
	// response: the stored original is B's earliest event, not the new payload.
	// The authorized duplicate names the publisher's own session, which is the
	// profile the Inbox is bound to; a token alone is not a readable identity.
	fullBody, err := json.Marshal(publish(tokenB, "sess_pub_across", "changed body"))
	if err != nil {
		t.Fatalf("failed to encode the authorized response: %v", err)
	}
	var fullEvent model.Event
	if err := json.Unmarshal(fullBody, &fullEvent); err != nil || fullEvent.ID == "" {
		t.Fatalf("Inbox B's credential must receive the admitted event, got %s", fullBody)
	}
	if got := string(fullEvent.Data); !strings.Contains(got, "original B payload") || strings.Contains(got, "changed body") {
		t.Fatalf("the authorized duplicate must resolve to Inbox B's stored original, got %s", got)
	}
}
