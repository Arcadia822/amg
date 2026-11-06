package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/plugin"
	"github.com/arcadia/amg/pkg/model"
)

// A bearer token identifies one Inbox, but never replaces its registered reader
// profile or authorizes a caller to impersonate another subscriber's URL.
func TestInboxProfileAndSubscriberReadIdentity(t *testing.T) {
	ctx := context.Background()
	tools, svc, catalog, reader := newTaskJourneyEnv(t)
	inbox, token := createInboxTool(ctx, t, tools, reader.ID, "profile-isolation")
	readerCtx := model.WithAccessContext(ctx, model.AccessContext{SessionID: reader.ID, Token: token})
	if _, err := tools.Call(readerCtx, reader.ID, "amg_subscribe", json.RawMessage(`{"app":"inbox","channel":"`+inbox.Channel+`","enable-notify":true}`)); err != nil {
		t.Fatal(err)
	}
	event, err := svc.Send(ctx, reader.ID, model.SendRequest{Target: inbox.ID, Content: "private profile body"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Detail(readerCtx, reader.ID, event.ID, false); err != nil {
		t.Fatalf("matching reader must open its Inbox: %v", err)
	}
	server, err := New(svc, catalog.Registry)
	if err != nil {
		t.Fatal(err)
	}
	for _, mismatch := range []struct {
		name, owner, harness, workspace string
	}{
		{"owner", "other-owner", reader.Harness, reader.Workspace},
		{"harness", reader.OwnerID, "pi", reader.Workspace},
		{"workspace", reader.OwnerID, reader.Harness, "/tmp/other-profile"},
	} {
		t.Run(mismatch.name, func(t *testing.T) {
			other, err := svc.RegisterSession(ctx, model.Subscriber{
				ID: "profile-mismatch-" + mismatch.name, OwnerID: mismatch.owner,
				Harness: mismatch.harness, Workspace: mismatch.workspace,
			})
			if err != nil {
				t.Fatal(err)
			}
			access := model.WithAccessContext(ctx, model.AccessContext{SessionID: other.ID, Token: token})
			if _, err := tools.Call(access, other.ID, "amg_subscribe", json.RawMessage(`{"app":"inbox","channel":"`+inbox.Channel+`"}`)); err == nil {
				t.Fatal("a mismatched profile must not subscribe with a valid token")
			}
			if _, err := svc.Detail(access, other.ID, event.ID, true); err == nil {
				t.Fatal("a mismatched profile must not open or mark the event seen")
			}
			for _, route := range []string{
				"/api/v1/subscribers/" + reader.ID + "/apps/inbox/events?scope=retained",
				"/api/v1/subscribers/" + reader.ID + "/events/" + event.ID,
			} {
				req := httptest.NewRequest(http.MethodGet, route, nil)
				req.Header.Set("X-AMG-Session-ID", other.ID)
				req.Header.Set("Authorization", "Bearer "+token)
				recorder := httptest.NewRecorder()
				server.Handler().ServeHTTP(recorder, req)
				if recorder.Code != http.StatusForbidden {
					t.Fatalf("subscriber impersonation must be forbidden: HTTP %d %s", recorder.Code, recorder.Body.String())
				}
			}
		})
	}
	if detail, err := svc.Detail(readerCtx, reader.ID, event.ID, false); err != nil || detail.State.Seen {
		t.Fatalf("refused reads must leave the legitimate reader's event unread: %+v, %v", detail.State, err)
	}
}

// A newly registered sibling has no own cutover grant. Its preserved owner
// relation still permits old session-address history without a named Inbox token.
func TestInboxCutoverPreservesSiblingHistoryWithoutToken(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	legacy, err := core.New(ctx, core.Options{DataDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { legacy.Close() })
	origin, err := legacy.RegisterSession(ctx, model.Subscriber{ID: "legacy-origin", OwnerID: "legacy-owner", Harness: "omp", Workspace: "/tmp/legacy-profile"})
	if err != nil {
		t.Fatal(err)
	}
	channel := "session." + origin.ID
	if _, err := legacy.CreateSubscription(ctx, model.Subscription{Mode: model.SubscriptionModeInSession, OwnerID: origin.ID, App: "inbox", Channel: channel, Enabled: true}); err != nil {
		t.Fatal(err)
	}
	event, err := legacy.Ingest(ctx, model.Event{AppID: "inbox", Type: "inbox.message", Channel: channel,
		Data: json.RawMessage(`{"format":"amg.message.v1","inbox_id":"` + channel + `","message":{"content":"old retained receipt","data":{}}}`)})
	if err != nil {
		t.Fatal(err)
	}
	if err := legacy.Close(); err != nil {
		t.Fatal(err)
	}
	registry, err := plugin.New(ctx, plugin.Options{DataDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { registry.Close() })
	svc, err := core.New(ctx, core.Options{DataDir: dir, Catalog: registry, AppAuthorizer: registry, MessageComposer: registry})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { svc.Close() })
	registry.Activate(svc)
	if err := svc.CutoverInboxDefaultRoutes(ctx); err != nil {
		t.Fatal(err)
	}
	sibling, err := svc.RegisterSession(ctx, model.Subscriber{ID: "legacy-successor", OwnerID: origin.OwnerID, Harness: "omp", Workspace: origin.Workspace})
	if err != nil {
		t.Fatal(err)
	}
	readCtx := model.WithAccessContext(ctx, model.AccessContext{SessionID: sibling.ID})
	page, err := svc.EventsRetained(readCtx, sibling.ID, "inbox", "", 50)
	if err != nil || len(page.Events) != 1 || page.Events[0].ID != event.ID {
		t.Fatalf("tokenless sibling listing must preserve the exact old event: %+v, %v", page, err)
	}
	if _, err := svc.Detail(readCtx, sibling.ID, event.ID, false); err != nil {
		t.Fatalf("sibling must open the retained legacy event: %v", err)
	}
	other, err := svc.RegisterSession(ctx, model.Subscriber{ID: "legacy-other", OwnerID: "other-owner", Harness: "omp", Workspace: origin.Workspace})
	if err != nil {
		t.Fatal(err)
	}
	otherCtx := model.WithAccessContext(ctx, model.AccessContext{SessionID: other.ID})
	if _, err := svc.EventsRetained(otherCtx, other.ID, "inbox", "", 50); err == nil {
		t.Fatal("a fresh unrelated owner without a token must not list Inbox history")
	}
	if _, err := svc.Detail(otherCtx, other.ID, event.ID, false); err == nil {
		t.Fatal("an unrelated owner must not open legacy Inbox history")
	}
}
