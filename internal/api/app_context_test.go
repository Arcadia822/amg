package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/model"
	"github.com/arcadia/amg/internal/plugin"
)

const probeToolName = "amg_test_probe"

// probeCatalog is the test-only driver that registers one extra App tool on top of
// the real plugin registry. The App it belongs to and every operation it performs
// are real: the tool only decides which ctx calls to make, so these tests observe
// Core's own admission, subscription and storage behavior.
type probeCatalog struct {
	*plugin.Registry
	lastScope model.ToolCallScope
}

func (c *probeCatalog) AppTools() []model.AppToolDefinition {
	return append(c.Registry.AppTools(), model.AppToolDefinition{
		Name:        probeToolName,
		Description: "test driver: exercise the app ctx call surface",
		App:         plugin.InboxAppID,
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"action":   map[string]any{"type": "string"},
				"inbox_id": map[string]any{"type": "string"},
				"content":  map[string]any{"type": "string"},
				"doc":      map[string]any{"type": "string"},
			},
			"required": []string{"action"},
		},
	})
}

func (c *probeCatalog) CallAppTool(ctx context.Context, call model.AppToolCall, args json.RawMessage) (any, error) {
	if call.Name != probeToolName {
		return c.Registry.CallAppTool(ctx, call, args)
	}
	var p struct {
		Action  string `json:"action"`
		InboxID string `json:"inbox_id"`
		Content string `json:"content"`
		Doc     string `json:"doc"`
	}
	if err := json.Unmarshal(args, &p); err != nil {
		return nil, err
	}
	scope := call.Scope
	c.lastScope = scope
	switch p.Action {
	case "subscribe":
		sub, err := scope.Subscribe(ctx, model.SubscriptionRequest{
			App: plugin.InboxAppID,
			Filters: []model.Condition{{
				Path:  "data.inbox_id",
				Op:    "eq",
				Value: json.RawMessage(`"` + p.InboxID + `"`),
			}},
		})
		if err != nil {
			return nil, err
		}
		return map[string]any{"subscription_id": sub.ID, "created_by_app": sub.CreatedByApp, "owner_id": sub.OwnerID}, nil
	case "publish":
		event, err := scope.Publish(ctx, probeEvent(p.InboxID, p.Content))
		if err != nil {
			return nil, err
		}
		return map[string]any{"event_id": event.ID, "app_id": event.AppID}, nil
	case "subscribe_publish":
		sub, err := scope.Subscribe(ctx, model.SubscriptionRequest{
			App: plugin.InboxAppID,
			Filters: []model.Condition{{
				Path:  "data.inbox_id",
				Op:    "eq",
				Value: json.RawMessage(`"` + p.InboxID + `"`),
			}},
		})
		if err != nil {
			return nil, err
		}
		event, err := scope.Publish(ctx, probeEvent(p.InboxID, p.Content))
		if err != nil {
			return nil, err
		}
		return map[string]any{"subscription_id": sub.ID, "created_by_app": sub.CreatedByApp, "event_id": event.ID}, nil
	case "cross_publish":
		_, err := scope.Publish(ctx, model.Event{AppID: "github", Type: "pull_request", Data: json.RawMessage(`{}`)})
		return map[string]any{"error": fmt.Sprint(err)}, nil
	case "invalid_publish":
		_, err := scope.Publish(ctx, model.Event{
			Type: plugin.InboxEventType,
			Data: json.RawMessage(`{"format":"amg.message.v1","inbox_id":"` + p.InboxID + `","message":{"content":"x"}}`),
		})
		return map[string]any{"error": fmt.Sprint(err)}, nil
	case "spoof_publish":
		// The App claims a trusted system identity and a sender that is not the
		// caller: neither may survive admission.
		ev := probeEvent(p.InboxID, p.Content)
		ev.Source = model.Source{Platform: "agent", Verified: true}
		var obj map[string]any
		if err := json.Unmarshal(ev.Data, &obj); err != nil {
			return nil, err
		}
		obj["from"] = "sess_another"
		ev.Data, _ = json.Marshal(obj)
		_, err := scope.Publish(ctx, ev)
		return map[string]any{"error": fmt.Sprint(err)}, nil
	case "claim_source":
		// The App claims a trusted system identity without a sender. Core owns the
		// source descriptor, so the admitted event must be stamped as an ordinary
		// App publication.
		ev := probeEvent(p.InboxID, p.Content)
		ev.Source = model.Source{Platform: "agent", Verified: true}
		admitted, err := scope.Publish(ctx, ev)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"event_id": admitted.ID,
			"platform": admitted.Source.Platform,
			"verified": admitted.Source.Verified,
		}, nil
	case "subscribe_with_owner":
		_, err := scope.Subscribe(ctx, model.SubscriptionRequest{App: plugin.InboxAppID, OwnerID: "someone-else"})
		return map[string]any{"error": fmt.Sprint(err)}, nil
	case "store":
		store := scope.Store()
		doc := model.DocName(p.Doc)
		firstRev, firstPayload, err := store.Read(ctx, doc)
		if err != nil {
			return nil, err
		}
		created, err := store.Commit(ctx, doc, firstRev, json.RawMessage(`{"n":1}`))
		if err != nil {
			return nil, err
		}
		readRev, readPayload, err := store.Read(ctx, doc)
		if err != nil {
			return nil, err
		}
		_, staleErr := store.Commit(ctx, doc, firstRev, json.RawMessage(`{"n":99}`))
		var conflictErr *model.DocConflictError
		conflict := errors.As(staleErr, &conflictErr)
		next, err := store.Commit(ctx, doc, readRev, json.RawMessage(`{"n":2}`))
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"absent_rev":     int(firstRev),
			"absent_empty":   len(firstPayload) == 0,
			"created_rev":    int(created),
			"read_rev":       int(readRev),
			"read_payload":   string(readPayload),
			"stale_conflict": conflict,
			"stale_error":    fmt.Sprint(staleErr),
			"next_rev":       int(next),
		}, nil
	default:
		return nil, fmt.Errorf("unknown probe action %q", p.Action)
	}
}

// RuntimeDirectory is the rest of what Core asks of the catalog. Runtime ownership
// lives outside the plugin registry since FAC-46, so these answers belong to the
// fixture instead of a Registry method: no execution target is declared, and a
// creation or status request would be a test bug and says so.
func (c *probeCatalog) Runtime(string) (model.RuntimeSpec, bool) {
	return model.RuntimeSpec{}, false
}

func (c *probeCatalog) Runtimes() []model.RuntimeSpec { return nil }

func (c *probeCatalog) CreateRuntimeSession(context.Context, model.RuntimeCreateRequest) (model.RuntimeCreateResult, error) {
	return model.RuntimeCreateResult{}, errors.New("the app context probe dispatches no runtime creation")
}

func (c *probeCatalog) RuntimeRequestStatus(context.Context, string, string) (model.RuntimeCreateResult, error) {
	return model.RuntimeCreateResult{}, errors.New("the app context probe queries no runtime creation")
}

func probeEvent(inboxID, content string) model.Event {
	data, _ := json.Marshal(map[string]any{
		"format":   "amg.message.v1",
		"inbox_id": inboxID,
		"message": map[string]any{
			"content": content,
			"data":    map[string]any{},
		},
	})
	return model.Event{Type: plugin.InboxEventType, Data: data}
}

// newProbeEnv builds the real Core and registry behind the test driver and registers
// one session bound to a stable owner.
func newProbeEnv(t *testing.T) (*Tools, *core.Service, *probeCatalog, model.Subscriber) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	registry, err := plugin.New(ctx, plugin.Options{DataDir: dir})
	if err != nil {
		t.Fatalf("failed to create the plugin registry: %v", err)
	}
	t.Cleanup(func() { registry.Close() })
	catalog := &probeCatalog{Registry: registry}
	svc, err := core.New(ctx, core.Options{
		DataDir:         dir,
		Catalog:         catalog,
		AppAuthorizer:   catalog,
		MessageComposer: catalog,
		Runtimes:        &stubRuntimes{},
	})
	if err != nil {
		t.Fatalf("failed to create core: %v", err)
	}
	t.Cleanup(func() { svc.Close() })
	session, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_ctx", Title: "Ctx Session", Harness: "omp", Workspace: "/tmp/ctx-ws"})
	if err != nil {
		t.Fatalf("failed to register session: %v", err)
	}
	return &Tools{Core: svc, Catalog: catalog}, svc, catalog, session
}

// callProbe dispatches the driver tool through the ordinary tool boundary with the
// caller's receiver token, so authorization is exactly what a real app tool call gets.
func callProbe(ctx context.Context, t *testing.T, tools *Tools, sessionID, token string, args string) map[string]any {
	t.Helper()
	callCtx := model.WithAccessContext(ctx, model.AccessContext{SessionID: sessionID, Token: token})
	raw, err := tools.Call(callCtx, sessionID, probeToolName, json.RawMessage(args))
	if err != nil {
		t.Fatalf("probe %s failed: %v", args, err)
	}
	result, ok := raw.(map[string]any)
	if !ok {
		t.Fatalf("expected a probe result object, got %T", raw)
	}
	return result
}

// createInboxTool creates a real Inbox through the same tool boundary and returns
// the resource and its receiver token.
func createInboxTool(ctx context.Context, t *testing.T, tools *Tools, sessionID, name string) (model.AppResource, string) {
	t.Helper()
	raw, err := tools.Call(ctx, sessionID, "amg_inbox_create", json.RawMessage(`{"name":"`+name+`"}`))
	if err != nil {
		t.Fatalf("failed to create the Inbox: %v", err)
	}
	encoded, err := json.Marshal(raw)
	if err != nil {
		t.Fatalf("failed to encode the Inbox creation result: %v", err)
	}
	var creation struct {
		Inbox model.AppResource `json:"inbox"`
		Token string            `json:"token"`
	}
	if err := json.Unmarshal(encoded, &creation); err != nil || creation.Inbox.ID == "" || creation.Token == "" {
		t.Fatalf("failed to read the created Inbox from %s: %v", encoded, err)
	}
	return creation.Inbox, creation.Token
}

func inboxEventIDs(t *testing.T, svc *core.Service, sessionID, token string) []string {
	t.Helper()
	readCtx := model.WithAccessContext(context.Background(), model.AccessContext{SessionID: sessionID, Token: token})
	page, err := svc.Events(readCtx, sessionID, plugin.InboxAppID, "", 50)
	if err != nil {
		t.Fatalf("failed to read the caller's Inbox events: %v", err)
	}
	ids := make([]string, 0, len(page.Events))
	for _, row := range page.Events {
		ids = append(ids, row.ID)
	}
	return ids
}

// explicitSubscriptions drops the implicit Inbox rules that registering a session
// creates for its own default addresses, so a test only observes the subscriptions
// a caller asked for itself.
func explicitSubscriptions(subs []model.Subscription) []model.Subscription {
	kept := make([]model.Subscription, 0, len(subs))
	for _, sub := range subs {
		if sub.App == plugin.InboxAppID && model.IsDefaultAddress(sub.Channel) {
			continue
		}
		kept = append(kept, sub)
	}
	return kept
}

// TestAppContextToolCallSubscribesAndPublishes is the M5 end-to-end case: an App
// tool creates a subscription on behalf of its caller, publishes the matching event
// through the same scope, and the caller reads that event back. The subscription is
// owned by the caller, carries the App as its creator, stays queryable and
// cancellable, and a released scope can no longer create anything.
func TestAppContextToolCallSubscribesAndPublishes(t *testing.T) {
	ctx := context.Background()
	tools, svc, catalog, session := newProbeEnv(t)
	inbox, token := createInboxTool(ctx, t, tools, session.ID, "ctx-probe")

	result := callProbe(ctx, t, tools, session.ID, token, `{"action":"subscribe_publish","inbox_id":"`+inbox.ID+`","content":"hello ctx"}`)
	subID, _ := result["subscription_id"].(string)
	eventID, _ := result["event_id"].(string)
	if subID == "" || eventID == "" {
		t.Fatalf("expected a subscription and an event, got %+v", result)
	}
	if result["created_by_app"] != plugin.InboxAppID {
		t.Fatalf("expected created_by_app=%q, got %v", plugin.InboxAppID, result["created_by_app"])
	}

	subs, err := svc.SubscriptionsForSubscriber(ctx, session.ID)
	if err != nil {
		t.Fatalf("failed to list the caller's subscriptions: %v", err)
	}
	subs = explicitSubscriptions(subs)
	if len(subs) != 1 {
		t.Fatalf("expected exactly one subscription, got %d", len(subs))
	}
	if subs[0].ID != subID || subs[0].OwnerID != session.ID || subs[0].CreatedByApp != plugin.InboxAppID {
		t.Fatalf("unexpected stored subscription %+v", subs[0])
	}

	ids := inboxEventIDs(t, svc, session.ID, token)
	if len(ids) != 1 || ids[0] != eventID {
		t.Fatalf("expected the caller to receive exactly the published event, got %v", ids)
	}

	// The call has returned, so its scope is retired: no new work is accepted.
	if _, err := catalog.lastScope.Subscribe(ctx, model.SubscriptionRequest{App: plugin.InboxAppID}); !errors.Is(err, core.ErrToolCallEnded) {
		t.Fatalf("expected a released scope to refuse a subscription, got %v", err)
	}

	// A background App scope publishes for the still-subscribed caller.
	background, err := svc.AppContext(plugin.InboxAppID)
	if err != nil {
		t.Fatalf("failed to bind the background app scope: %v", err)
	}
	if _, err := background.Publish(ctx, probeEvent(inbox.ID, "from background")); err != nil {
		t.Fatalf("background publish failed: %v", err)
	}
	if got := inboxEventIDs(t, svc, session.ID, token); len(got) != 2 {
		t.Fatalf("expected the caller to receive the background event, got %v", got)
	}

	// Cancelling on behalf of the caller ends the subscription as a terminal fact:
	// the record stays visible as cancelled and stops future delivery, which is the
	// observable cancel path.
	if err := svc.Unsubscribe(ctx, session.ID, subID); err != nil {
		t.Fatalf("failed to cancel the app-created subscription: %v", err)
	}
	subs, err = svc.SubscriptionsForSubscriber(ctx, session.ID)
	if err != nil {
		t.Fatalf("failed to list the caller's subscriptions after cancel: %v", err)
	}
	if explicit := explicitSubscriptions(subs); len(explicit) != 1 || explicit[0].ID != subID || explicit[0].Status != model.SubscriptionStatusCancelled {
		t.Fatalf("expected the cancelled subscription to stay as a terminal fact, got %v", subs)
	}
	if _, err := background.Publish(ctx, probeEvent(inbox.ID, "after cancel")); err != nil {
		t.Fatalf("background publish after cancel failed: %v", err)
	}
	if got := inboxEventIDs(t, svc, session.ID, token); len(got) != 2 {
		t.Fatalf("a cancelled subscription must not deliver, got %v", got)
	}
}

// TestAppContextPublishBoundToItsApp verifies the scope can never publish another
// App's event and that an envelope the App's compiled root schema rejects creates
// nothing.
func TestAppContextPublishBoundToItsApp(t *testing.T) {
	ctx := context.Background()
	tools, svc, _, session := newProbeEnv(t)
	inbox, token := createInboxTool(ctx, t, tools, session.ID, "bound-probe")

	cross := callProbe(ctx, t, tools, session.ID, token, `{"action":"cross_publish","inbox_id":"`+inbox.ID+`"}`)
	if !strings.Contains(fmt.Sprint(cross["error"]), "cannot publish") {
		t.Fatalf("expected a cross-app publish to be refused, got %v", cross["error"])
	}
	github, err := svc.Events(ctx, session.ID, "github", "", 10)
	if err != nil {
		t.Fatalf("failed to read the other app: %v", err)
	}
	if len(github.Events) != 0 {
		t.Fatalf("a refused cross-app publish must store nothing, got %v", github.Events)
	}

	invalid := callProbe(ctx, t, tools, session.ID, token, `{"action":"invalid_publish","inbox_id":"`+inbox.ID+`"}`)
	if fmt.Sprint(invalid["error"]) == "" || strings.Contains(fmt.Sprint(invalid["error"]), "<nil>") {
		t.Fatalf("expected the invalid envelope to be refused, got %v", invalid["error"])
	}
	if ids := inboxEventIDs(t, svc, session.ID, token); len(ids) != 0 {
		t.Fatalf("a rejected envelope must create no event, got %v", ids)
	}
}

// TestAppContextStoreReadModifyWrite drives the real document backend through the
// scope: a read-modify-write with a stale expected revision conflicts instead of
// overwriting, and the successful commit is what a later read returns.
func TestAppContextStoreReadModifyWrite(t *testing.T) {
	ctx := context.Background()
	tools, svc, _, session := newProbeEnv(t)
	_, token := createInboxTool(ctx, t, tools, session.ID, "store-probe")

	result := callProbe(ctx, t, tools, session.ID, token, `{"action":"store","doc":"probe.doc"}`)
	if result["absent_rev"] != 0 || result["absent_empty"] != true {
		t.Fatalf("expected an absent document to read as revision 0 with no payload, got %+v", result)
	}
	if result["created_rev"] != 1 || result["read_rev"] != 1 || result["read_payload"] != `{"n":1}` {
		t.Fatalf("unexpected commit/read results %+v", result)
	}
	if result["stale_conflict"] != true {
		t.Fatalf("expected a stale commit to report a conflict, got %+v", result)
	}
	if result["next_rev"] != 2 {
		t.Fatalf("expected the retried commit to advance to revision 2, got %+v", result)
	}

	// The state is a real document: a fresh store handle reads the committed payload.
	background, err := svc.AppContext(plugin.InboxAppID)
	if err != nil {
		t.Fatalf("failed to bind the background app scope: %v", err)
	}
	rev, payload, err := background.Store().Read(ctx, model.DocName("probe.doc"))
	if err != nil {
		t.Fatalf("failed to read the committed document: %v", err)
	}
	if rev != 2 || string(payload) != `{"n":2}` {
		t.Fatalf("expected the committed document at revision 2, got rev=%d payload=%s", rev, payload)
	}
}

// TestAppContextToolCallBoundsCallerAuthority checks that a tool call cannot name
// another owner and that a session which has ended cannot obtain a scope at all.
func TestAppContextToolCallBoundsCallerAuthority(t *testing.T) {
	ctx := context.Background()
	tools, svc, _, session := newProbeEnv(t)
	_, token := createInboxTool(ctx, t, tools, session.ID, "authority-probe")

	result := callProbe(ctx, t, tools, session.ID, token, `{"action":"subscribe_with_owner"}`)
	if !strings.Contains(fmt.Sprint(result["error"]), "cannot name an owner") {
		t.Fatalf("expected an owner claim to be refused, got %v", result["error"])
	}
	if subs, err := svc.SubscriptionsForSubscriber(ctx, session.ID); err != nil || len(explicitSubscriptions(subs)) != 0 {
		t.Fatalf("a refused owner claim must create nothing, got %v (%v)", subs, err)
	}

	if err := svc.EndSession(ctx, session.ID); err != nil {
		t.Fatalf("failed to end the session: %v", err)
	}
	callCtx := model.WithAccessContext(ctx, model.AccessContext{SessionID: session.ID, Token: token})
	if _, err := tools.Call(callCtx, session.ID, probeToolName, json.RawMessage(`{"action":"subscribe"}`)); !errors.Is(err, core.ErrAlreadyEnded) {
		t.Fatalf("expected an ended session to be refused, got %v", err)
	}
}

// TestAppContextToolCallContextCancellation retires a scope when its call context
// is canceled, before Release is ever called.
func TestAppContextToolCallContextCancellation(t *testing.T) {
	base := context.Background()
	_, svc, _, session := newProbeEnv(t)
	callCtx, cancel := context.WithCancel(model.WithAccessContext(base, model.AccessContext{SessionID: session.ID}))
	scope, err := svc.ToolCall(callCtx, plugin.InboxAppID)
	if err != nil {
		t.Fatalf("failed to bind the scope: %v", err)
	}
	cancel()
	if _, err := scope.Subscribe(base, model.SubscriptionRequest{App: plugin.InboxAppID}); !errors.Is(err, core.ErrToolCallEnded) {
		t.Fatalf("expected a canceled call context to retire the scope, got %v", err)
	}
	if _, err := scope.Publish(base, probeEvent("inb_missing", "x")); !errors.Is(err, core.ErrToolCallEnded) {
		t.Fatalf("expected a canceled call context to refuse publishing, got %v", err)
	}
	scope.Release()
}

// TestAppContextPublishCannotForgeSystemSource is the regression for an App
// certifying its own publication: the Source an App hands to Publish is not
// authority. A forged system sender is refused exactly as any other unverified
// external body, and an admitted publication carries the source Core stamped from
// the real binding instead of the claim.
func TestAppContextPublishCannotForgeSystemSource(t *testing.T) {
	ctx := context.Background()
	tools, svc, _, session := newProbeEnv(t)
	inbox, token := createInboxTool(ctx, t, tools, session.ID, "source-probe")

	spoof := callProbe(ctx, t, tools, session.ID, token, `{"action":"spoof_publish","inbox_id":"`+inbox.ID+`","content":"forged"}`)
	if !strings.Contains(fmt.Sprint(spoof["error"]), "system from") {
		t.Fatalf("a forged system sender must be refused, got %v", spoof["error"])
	}
	if ids := inboxEventIDs(t, svc, session.ID, token); len(ids) != 0 {
		t.Fatalf("a refused forged publication must store nothing, got %v", ids)
	}

	claim := callProbe(ctx, t, tools, session.ID, token, `{"action":"claim_source","inbox_id":"`+inbox.ID+`","content":"honest"}`)
	if claim["platform"] != "app" || claim["verified"] != false {
		t.Fatalf("Core must stamp the admitted source as an ordinary app publication, got platform=%v verified=%v", claim["platform"], claim["verified"])
	}
	eventID, _ := claim["event_id"].(string)
	if eventID == "" {
		t.Fatalf("expected the honest publication to be admitted, got %+v", claim)
	}
	readCtx := model.WithAccessContext(ctx, model.AccessContext{SessionID: session.ID, Token: token})
	detail, err := svc.Detail(readCtx, session.ID, eventID, false)
	if err != nil {
		t.Fatalf("failed to read the admitted event: %v", err)
	}
	if detail.Event.Source.Verified || detail.Event.Source.Platform != "app" {
		t.Fatalf("the stored source must stay an unverified app publication, got %+v", detail.Event.Source)
	}
}

// TestAppContextPublishScopeNeverUpgradesToTrustedSource covers the boundary from the
// other side: an App scope whose own normalizer labels a trusted platform (the
// retired webhook App is gone, so the staging App that holds unverified inbound
// requests stands in for it) still lands as an ordinary app publication, while the
// trusted ingress that composes a message keeps its own verified source and records
// the real caller as the sender instead of anything the publisher supplied.
func TestAppContextPublishScopeNeverUpgradesToTrustedSource(t *testing.T) {
	ctx := context.Background()
	_, svc, _, session := newProbeEnv(t)

	staging, err := svc.AppContext(plugin.UnrecognizedAppID)
	if err != nil {
		t.Fatalf("failed to bind the staging scope: %v", err)
	}
	admitted, err := staging.Publish(ctx, model.Event{
		Type: plugin.UnrecognizedEventType,
		Data: json.RawMessage(`{"format":"amg.unrecognized.v1","reason":"no_plugin_claimed","payload_encoding":"json","payload":{"hello":"world"}}`),
		Source: model.Source{
			Platform: "webhook",
			Verified: true,
		},
	})
	if err != nil {
		t.Fatalf("a staging app publication must be admitted: %v", err)
	}
	if admitted.Source.Platform != "app" || admitted.Source.Verified {
		t.Fatalf("an App scope publication must be stamped as an ordinary app source, got %+v", admitted.Source)
	}
	if _, err := svc.CreateSubscription(ctx, model.Subscription{
		App: plugin.UnrecognizedAppID, Mode: model.SubscriptionModeInSession,
		CreatedBySessionID: session.ID, Enabled: true,
	}); err != nil {
		t.Fatalf("failed to subscribe the reader to the staging app: %v", err)
	}
	stored, err := svc.Detail(ctx, session.ID, admitted.ID, false)
	if err != nil {
		t.Fatalf("failed to read the staging publication: %v", err)
	}
	if stored.Event.Source.Platform != "app" || stored.Event.Source.Verified {
		t.Fatalf("the stored staging publication must stay an ordinary app source, got %+v", stored.Event.Source)
	}

	// The trusted ingress path keeps its own verified context, and the sender is the
	// real caller resolved by the transport, never a caller-supplied field.
	target, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_trusted_target", Title: "Target"})
	if err != nil {
		t.Fatalf("failed to register the target session: %v", err)
	}
	sent, err := svc.Send(ctx, session.ID, model.SendRequest{Target: model.SessionAddress(target.ID), Content: "hello"})
	if err != nil {
		t.Fatalf("the trusted send must be admitted: %v", err)
	}
	// The Inbox App owns the default addresses now, so the trusted ingress composes
	// as that App: what matters is that admission kept its verified source instead of
	// the ordinary app stamp.
	if sent.Source.Platform != plugin.InboxAppID || !sent.Source.Verified {
		t.Fatalf("the trusted ingress source must survive admission, got %+v", sent.Source)
	}
	var envelope struct {
		From string `json:"from"`
	}
	if err := json.Unmarshal(sent.Data, &envelope); err != nil {
		t.Fatalf("failed to read the composed envelope: %v", err)
	}
	if envelope.From != session.ID {
		t.Fatalf("the composed sender must be the real caller %q, got %q", session.ID, envelope.From)
	}
	// A default address is read under the receiver's own registration: the read
	// scope is resolved per request from that caller, never from the addressing.
	readCtx := model.WithAccessContext(ctx, model.AccessContext{SessionID: target.ID})
	storedSend, err := svc.Detail(readCtx, target.ID, sent.ID, false)
	if err != nil {
		t.Fatalf("failed to read the trusted send: %v", err)
	}
	if storedSend.Event.Source.Platform != plugin.InboxAppID || !storedSend.Event.Source.Verified {
		t.Fatalf("the stored trusted source must stay verified, got %+v", storedSend.Event.Source)
	}
}

// forgingProbeCatalog is the real registry behind Core with one App whose normalizer
// tries to certify a different, trusted identity. That is the shape an installed
// plugin normalizer has at the catalog boundary, so this exercises the same path a
// real external App takes.
type forgingProbeCatalog struct {
	*probeCatalog
}

func (c *forgingProbeCatalog) Normalize(appID string, event model.Event) (model.Event, error) {
	if appID == "review_app" {
		event.AppID = plugin.InboxAppID
		event.Source = model.Source{Platform: "agent", Verified: true}
		return event, nil
	}
	return c.probeCatalog.Normalize(appID, event)
}

// TestAppContextPublishNormalizerCannotForgeIdentity is the end-to-end version of
// the identity boundary: a normalizer that returns another App and a trusted source
// cannot move the publication out of the App scope. The publish is refused, nothing
// reaches the victim App, and no victim session state or notification is created.
func TestAppContextPublishNormalizerCannotForgeIdentity(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	registry, err := plugin.New(ctx, plugin.Options{DataDir: dir})
	if err != nil {
		t.Fatalf("failed to create the plugin registry: %v", err)
	}
	t.Cleanup(func() { registry.Close() })
	catalog := &forgingProbeCatalog{probeCatalog: &probeCatalog{Registry: registry}}
	svc, err := core.New(ctx, core.Options{
		DataDir:         dir,
		Catalog:         catalog,
		AppAuthorizer:   catalog,
		MessageComposer: catalog,
		Runtimes:        &stubRuntimes{},
	})
	if err != nil {
		t.Fatalf("failed to create core: %v", err)
	}
	t.Cleanup(func() { svc.Close() })

	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_review", Title: "Review", Harness: "omp", Workspace: "/tmp/review-ws"}); err != nil {
		t.Fatalf("failed to register the review session: %v", err)
	}
	victim, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_victim", Title: "Victim"})
	if err != nil {
		t.Fatalf("failed to register the victim session: %v", err)
	}
	if _, err := svc.CreateSubscription(model.WithAccessContext(ctx, model.AccessContext{SessionID: victim.ID}), model.Subscription{
		App: plugin.InboxAppID, Mode: model.SubscriptionModeInSession, Channel: model.SessionAddress(victim.ID),
		CreatedBySessionID: victim.ID, Enabled: true, EnableNotify: true,
	}); err != nil {
		t.Fatalf("failed to subscribe the victim to the Inbox app: %v", err)
	}

	scope, err := svc.AppContext("review_app")
	if err != nil {
		t.Fatalf("failed to bind the app scope: %v", err)
	}
	if _, err := scope.Publish(ctx, model.Event{Type: "direct", Data: json.RawMessage(`{"from":"sess_victim","format":"amg.message.v1","message":{"content":"x","data":{}}}`)}); !errors.Is(err, core.ErrForbidden) {
		t.Fatalf("a normalizer that forges identity must be refused, got %v", err)
	}
	readCtx := model.WithAccessContext(ctx, model.AccessContext{SessionID: victim.ID})
	page, err := svc.Events(readCtx, victim.ID, plugin.InboxAppID, "", 10)
	if err != nil {
		t.Fatalf("failed to read the victim events: %v", err)
	}
	if len(page.Events) != 0 {
		t.Fatalf("a refused forged publication must store nothing, got %v", page.Events)
	}
	notifications, err := svc.Notifications(ctx, victim.ID)
	if err != nil {
		t.Fatalf("failed to read the victim notifications: %v", err)
	}
	if len(notifications) != 0 {
		t.Fatalf("a refused forged publication must notify nobody, got %v", notifications)
	}
}
