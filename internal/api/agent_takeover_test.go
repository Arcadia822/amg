package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/plugin"
	"github.com/arcadia/amg/internal/runtime"
	"github.com/arcadia/amg/internal/timerapp"
	"github.com/arcadia/amg/pkg/model"
)

type takeoverCatalog struct {
	*plugin.Registry
	extra []model.App
}

func (c *takeoverCatalog) Apps() []model.App {
	apps := c.Registry.Apps()
	return append(apps, c.extra...)
}

func (c *takeoverCatalog) Validate(appID string, conditions []model.Condition) error {
	for _, app := range c.extra {
		if app.ID == appID {
			return nil
		}
	}
	return c.Registry.Validate(appID, conditions)
}

func (c *takeoverCatalog) AuthorizeApp(ctx context.Context, req model.AppAccessRequest) (model.AppAccessScope, error) {
	for _, app := range c.extra {
		if app.ID == req.App {
			return model.AppAccessScope{App: req.App, Unrestricted: true}, nil
		}
	}
	return c.Registry.AuthorizeApp(ctx, req)
}

func (c *takeoverCatalog) ValidateResourceBinding(ctx context.Context, appID, resourceID string) error {
	for _, app := range c.extra {
		if app.ID == appID {
			return nil
		}
	}
	return c.Registry.ValidateResourceBinding(ctx, appID, resourceID)
}

func newTakeoverEnv(t *testing.T, ttl time.Duration) (string, *core.Service, func(method, path, body, sessionHeader string) (int, string)) {
	t.Helper()
	ctx := context.Background()
	dataDir := t.TempDir()

	registry, err := plugin.New(ctx, plugin.Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("failed to create plugin registry: %v", err)
	}
	t.Cleanup(func() { registry.Close() })
	runtimes, err := runtime.NewDirectory(runtime.Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("failed to create runtime directory: %v", err)
	}
	t.Cleanup(func() { runtimes.Close() })
	registry.SetRuntimeOwner(runtimes)

	catalog := &takeoverCatalog{
		Registry: registry,
		extra: []model.App{
			{
				ID:      "lark",
				Name:    "Lark",
				Enabled: true,
				Delivery: model.AppDelivery{
					Modes:       []string{model.SubscriptionModeInSession, model.SubscriptionModeNewSession},
					DefaultMode: model.SubscriptionModeInSession,
				},
			},
			{
				ID:      "lark_res",
				Name:    "Lark Resources",
				Enabled: true,
				Delivery: model.AppDelivery{
					Modes:       []string{model.SubscriptionModeInSession, model.SubscriptionModeNewSession},
					DefaultMode: model.SubscriptionModeInSession,
				},
				Resources: []model.AppResource{
					{ID: "feishu_a", Name: "Feishu A", BindingMode: "explicit-owner", Status: "active"},
					{ID: "feishu_b", Name: "Feishu B", BindingMode: "explicit-owner", Status: "active"},
				},
			},
		},
	}

	svc, err := core.New(ctx, core.Options{
		DataDir:          dataDir,
		Catalog:          catalog,
		AppAuthorizer:    catalog,
		MessageComposer:  registry,
		Runtimes:         runtimes,
		AgentTakeoverTTL: ttl,
	})
	if err != nil {
		t.Fatalf("failed to create core service: %v", err)
	}
	t.Cleanup(func() { _ = svc.Close() })

	registry.Activate(svc)
	for _, app := range registry.BackgroundApps() {
		handler, attachErr := app.Attach(ctx, svc)
		if attachErr != nil {
			t.Fatalf("attach background app %s: %v", app.AppID(), attachErr)
		}
		if err := svc.SetScheduleHandler(core.WithAppScope(ctx, app.AppID()), core.ModelScheduleHandler(handler)); err != nil {
			t.Fatalf("bind schedule handler %s: %v", app.AppID(), err)
		}
		if err := app.Recover(ctx); err != nil {
			t.Fatalf("recover background app %s: %v", app.AppID(), err)
		}
	}

	srv, err := New(svc, registry)
	if err != nil {
		t.Fatalf("failed to create api server: %v", err)
	}
	srv.Tools.Catalog = catalog
	httpSrv := httptest.NewServer(srv.Handler())
	t.Cleanup(httpSrv.Close)
	baseURL := httpSrv.URL

	call := func(method, path, body, sessionHeader string) (int, string) {
		t.Helper()
		req, err := http.NewRequest(method, baseURL+path, strings.NewReader(body))
		if err != nil {
			t.Fatalf("new request %s %s: %v", method, path, err)
		}
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		if sessionHeader != "" {
			req.Header.Set("X-AMG-Session-ID", sessionHeader)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("do request %s %s: %v", method, path, err)
		}
		defer resp.Body.Close()
		var out strings.Builder
		buf := make([]byte, 4096)
		for {
			n, readErr := resp.Body.Read(buf)
			if n > 0 {
				out.Write(buf[:n])
			}
			if readErr != nil {
				break
			}
		}
		return resp.StatusCode, out.String()
	}
	return baseURL, svc, call
}

func TestSessionAgentClaimHeartbeatAndStaleTakeover(t *testing.T) {
	ttl := 120 * time.Millisecond
	baseURL, svc, call := newTakeoverEnv(t, ttl)
	ctx := context.Background()

	if _, err := svc.RegisterSession(ctx, model.Subscriber{
		ID: "sess_alpha", Title: "Alpha", Harness: "codex", Workspace: "/tmp/proj",
	}); err != nil {
		t.Fatalf("register sess_alpha: %v", err)
	}
	if _, err := svc.RegisterSession(ctx, model.Subscriber{
		ID: "sess_beta", Title: "Beta", Harness: "agy", Workspace: "/tmp/proj",
	}); err != nil {
		t.Fatalf("register sess_beta: %v", err)
	}

	// 1. Any session can claim a brand-new name (auto-creates agent row).
	status, body := call(http.MethodPut, "/api/v1/sessions/sess_alpha/agent", `{"name":"proj.luna"}`, "sess_alpha")
	if status != http.StatusOK {
		t.Fatalf("sess_alpha claim failed: HTTP %d %s", status, body)
	}
	var claimed model.SessionAgentAttachment
	if err := json.Unmarshal([]byte(body), &claimed); err != nil {
		t.Fatalf("decode claim: %v", err)
	}
	if claimed.OwnerID != "proj.luna" || claimed.Name != "proj.luna" {
		t.Fatalf("unexpected claim response: %+v", claimed)
	}

	// Create an active in-session subscription on sess_alpha so we verify cleanup on takeover.
	status, inboxBody := call(http.MethodPost, "/api/v1/tools/amg_inbox_create", `{"name":"luna-box"}`, "sess_alpha")
	if status != http.StatusOK {
		t.Fatalf("amg_inbox_create failed: HTTP %d %s", status, inboxBody)
	}
	var inboxResp struct {
		Inbox struct {
			Channel string `json:"channel"`
		} `json:"inbox"`
		Token string `json:"token"`
	}
	if err := json.Unmarshal([]byte(inboxBody), &inboxResp); err != nil {
		t.Fatalf("decode inbox: %v", err)
	}

	subReq, err := http.NewRequest(
		http.MethodPost,
		baseURL+"/api/v1/tools/amg_subscribe",
		strings.NewReader(`{"app":"inbox","mode":"in-session","channel":"`+inboxResp.Inbox.Channel+`"}`),
	)
	if err != nil {
		t.Fatalf("build subscribe request: %v", err)
	}
	subReq.Header.Set("X-AMG-Session-ID", "sess_alpha")
	subReq.Header.Set("Authorization", "Bearer "+inboxResp.Token)
	subResp, err := http.DefaultClient.Do(subReq)
	if err != nil {
		t.Fatalf("amg_subscribe failed: %v", err)
	}
	subResp.Body.Close()
	if subResp.StatusCode != http.StatusOK {
		t.Fatalf("amg_subscribe failed: HTTP %d", subResp.StatusCode)
	}

	// 2. Heartbeat keeps sess_alpha fresh and exposes last_heartbeat_at in amg_session_facts.
	status, hbBody := call(http.MethodPost, "/api/v1/sessions/sess_alpha/heartbeat", `{}`, "sess_alpha")
	if status != http.StatusOK {
		t.Fatalf("heartbeat failed: HTTP %d %s", status, hbBody)
	}
	facts := callSessionFacts(t, call, "sess_alpha")
	if facts.Session.OwnerID != "proj.luna" || facts.Session.ActiveSubscriptions != 1 {
		t.Fatalf("expected proj.luna with 1 sub, got %+v", facts.Session)
	}

	// 3. While heartbeat is fresh (<= TTL), sess_beta is rejected with 409 Conflict via both HTTP & MCP tool.
	status, conflictBody := call(http.MethodPut, "/api/v1/sessions/sess_beta/agent", `{"name":"proj.luna"}`, "sess_beta")
	if status != http.StatusConflict || !strings.Contains(conflictBody, "sess_alpha") {
		t.Fatalf("expected 409 Conflict naming sess_alpha, got HTTP %d %s", status, conflictBody)
	}
	status, mcpConflict := call(http.MethodPost, "/api/v1/tools/amg_agent_claim", `{"name":"proj.luna"}`, "sess_beta")
	if status != http.StatusConflict || !strings.Contains(mcpConflict, "sess_alpha") {
		t.Fatalf("expected 409 Conflict from amg_agent_claim, got HTTP %d %s", status, mcpConflict)
	}

	// 4. Wait until heartbeat expires (> TTL), then sess_beta can take over proj.luna.
	time.Sleep(ttl + 40*time.Millisecond)
	status, takeoverBody := call(http.MethodPost, "/api/v1/tools/amg_agent_claim", `{"name":"proj.luna"}`, "sess_beta")
	if status != http.StatusOK {
		t.Fatalf("expected takeover after stale heartbeat, got HTTP %d %s", status, takeoverBody)
	}
	var takeover model.SessionAgentAttachment
	if err := json.Unmarshal([]byte(takeoverBody), &takeover); err != nil {
		t.Fatalf("decode takeover: %v", err)
	}
	if takeover.OwnerID != "proj.luna" || len(takeover.TakenOverSessions) != 1 || takeover.TakenOverSessions[0] != "sess_alpha" {
		t.Fatalf("unexpected takeover result: %+v", takeover)
	}
	if takeover.CancelledSubscriptions != 0 {
		t.Fatalf("expected 0 cancelled in-session subscriptions on default migration takeover, got %d", takeover.CancelledSubscriptions)
	}
	if len(takeover.MigratedSubscriptions) != 1 || takeover.MigratedSubscriptions[0].AppID != "inbox" || takeover.MigratedSubscriptions[0].Channel != inboxResp.Inbox.Channel {
		t.Fatalf("expected 1 migrated inbox subscription, got %+v", takeover.MigratedSubscriptions)
	}

	// Confirm sess_beta holds proj.luna with the migrated subscription and sess_alpha was moved off proj.luna with 0 active subs.
	betaFacts := callSessionFacts(t, call, "sess_beta")
	if betaFacts.Session.OwnerID != "proj.luna" || betaFacts.Session.ActiveSubscriptions != 1 {
		t.Fatalf("expected sess_beta owner proj.luna with 1 migrated sub, got %+v", betaFacts.Session)
	}
	alphaFacts := callSessionFacts(t, call, "sess_alpha")
	if alphaFacts.Session.OwnerID == "proj.luna" || alphaFacts.Session.ActiveSubscriptions != 0 {
		t.Fatalf("expected sess_alpha superseded with 0 active subs, got %+v", alphaFacts.Session)
	}

	// 5. Idempotent re-claim by sess_beta succeeds without error.
	status, idemBody := call(http.MethodPut, "/api/v1/sessions/sess_beta/agent", `{"agent_id":"proj.luna"}`, "sess_beta")
	if status != http.StatusOK {
		t.Fatalf("idempotent re-claim failed: HTTP %d %s", status, idemBody)
	}
}

func TestSessionAgentClaimImmediatelyReplacesAGYHolder(t *testing.T) {
	baseURL, svc, call := newTakeoverEnv(t, time.Hour)
	ctx := context.Background()
	for _, session := range []model.Subscriber{
		{ID: "agy-old", Harness: "agy", Workspace: "/tmp/proj"},
		{ID: "next", Harness: "omp", Workspace: "/tmp/proj"},
	} {
		if _, err := svc.RegisterSession(ctx, session); err != nil {
			t.Fatalf("register %s: %v", session.ID, err)
		}
	}
	const claim = `{"name":"proj.luna"}`
	status, body := call(http.MethodPut, "/api/v1/sessions/agy-old/agent", claim, "agy-old")
	if status != http.StatusOK {
		t.Fatalf("initial claim: HTTP %d %s", status, body)
	}
	status, body = call(http.MethodPost, "/api/v1/sessions/agy-old/heartbeat", `{}`, "agy-old")
	if status != http.StatusNotFound {
		t.Fatalf("legacy agy heartbeat must stop: HTTP %d %s", status, body)
	}
	endpoint := openClaimedEndpoint(t, baseURL, "agy-old", "agy-test-endpoint", "")
	endpoint.awaitEvent(t, "ready")
	if facts := callSessionFacts(t, call, "agy-old"); !facts.Session.EndpointOnline {
		t.Fatalf("agy endpoint did not come online: %+v", facts.Session)
	}

	status, body = call(http.MethodPost, "/api/v1/tools/amg_agent_claim", claim, "next")
	if status != http.StatusOK {
		t.Fatalf("immediate takeover: HTTP %d %s", status, body)
	}
	var takeover model.SessionAgentAttachment
	if err := json.Unmarshal([]byte(body), &takeover); err != nil {
		t.Fatalf("decode takeover: %v", err)
	}
	if takeover.OwnerID != "proj.luna" || len(takeover.TakenOverSessions) != 1 || takeover.TakenOverSessions[0] != "agy-old" {
		t.Fatalf("unexpected takeover: %+v", takeover)
	}
	endpoint.expectEnd(t)
	if facts := callSessionFacts(t, call, "agy-old"); facts.Session.OwnerID == "proj.luna" || facts.Session.EndpointOnline {
		t.Fatalf("old holder retains its name or endpoint: %+v", facts.Session)
	}
}

func TestSessionAgentTakeoverMigratesSubscriptionsDedupsAndDeliversTimer(t *testing.T) {
	baseURL, svc, call := newTakeoverEnv(t, time.Hour)
	ctx := context.Background()

	for _, s := range []model.Subscriber{
		{ID: "sess_alpha", Title: "Alpha", Harness: "agy", Workspace: "/tmp/mono"},
		{ID: "sess_beta", Title: "Beta", Harness: "agy", Workspace: "/tmp/mono"},
		{ID: "sess_stranger", Title: "Stranger", Harness: "agy", Workspace: "/tmp/other"},
	} {
		if _, err := svc.RegisterSession(ctx, s); err != nil {
			t.Fatalf("register %s: %v", s.ID, err)
		}
	}

	// sess_alpha claims factory-io-mono.luna.
	if status, body := call(http.MethodPost, "/api/v1/tools/amg_agent_claim", `{"name":"factory-io-mono.luna"}`, "sess_alpha"); status != http.StatusOK {
		t.Fatalf("alpha claim: HTTP %d %s", status, body)
	}
	if status, body := call(http.MethodPost, "/api/v1/tools/amg_agent_claim", `{"name":"other.agent"}`, "sess_stranger"); status != http.StatusOK {
		t.Fatalf("stranger claim: HTTP %d %s", status, body)
	}

	// 1. lark in-session subscription on sess_alpha (one unique, one duplicated on sess_beta).
	if status, body := call(http.MethodPost, "/api/v1/tools/amg_subscribe",
		`{"app":"lark","mode":"in-session","channel":"feishu_main","filters":[{"path":"type","op":"eq","value":"lark.message"}],"behaviors":["notify"]}`,
		"sess_alpha"); status != http.StatusOK {
		t.Fatalf("alpha lark unique sub: HTTP %d %s", status, body)
	}
	const dupLarkSub = `{"app":"lark","mode":"in-session","channel":"feishu_dup","filters":[{"path":"type","op":"eq","value":"lark.card"}],"behaviors":["notify"]}`
	if status, body := call(http.MethodPost, "/api/v1/tools/amg_subscribe", dupLarkSub, "sess_alpha"); status != http.StatusOK {
		t.Fatalf("alpha lark dup sub: HTTP %d %s", status, body)
	}
	if status, body := call(http.MethodPost, "/api/v1/tools/amg_subscribe", dupLarkSub, "sess_beta"); status != http.StatusOK {
		t.Fatalf("beta lark dup sub: HTTP %d %s", status, body)
	}

	// 2. Named inbox created by sess_alpha (owned by factory-io-mono.luna) + in-session subscription.
	status, inboxBody := call(http.MethodPost, "/api/v1/tools/amg_inbox_create", `{"name":"luna-watch"}`, "sess_alpha")
	if status != http.StatusOK {
		t.Fatalf("amg_inbox_create: HTTP %d %s", status, inboxBody)
	}
	var inboxResp struct {
		Inbox struct {
			ID      string `json:"id"`
			Channel string `json:"channel"`
			OwnerID string `json:"owner_id"`
		} `json:"inbox"`
		Token string `json:"token"`
	}
	if err := json.Unmarshal([]byte(inboxBody), &inboxResp); err != nil {
		t.Fatalf("decode inbox: %v", err)
	}
	if inboxResp.Inbox.OwnerID != "factory-io-mono.luna" {
		t.Fatalf("expected inbox owner factory-io-mono.luna, got %q", inboxResp.Inbox.OwnerID)
	}
	subReq, err := http.NewRequest(http.MethodPost, baseURL+"/api/v1/tools/amg_subscribe",
		strings.NewReader(`{"app":"inbox","mode":"in-session","channel":"`+inboxResp.Inbox.Channel+`","enable-notify":true}`))
	if err != nil {
		t.Fatalf("build inbox sub request: %v", err)
	}
	subReq.Header.Set("Content-Type", "application/json")
	subReq.Header.Set("X-AMG-Session-ID", "sess_alpha")
	subReq.Header.Set("Authorization", "Bearer "+inboxResp.Token)
	subResp, err := http.DefaultClient.Do(subReq)
	if err != nil {
		t.Fatalf("inbox subscribe: %v", err)
	}
	subResp.Body.Close()
	if subResp.StatusCode != http.StatusOK {
		t.Fatalf("inbox subscribe HTTP %d", subResp.StatusCode)
	}

	// 3. Timer created by sess_alpha (fires in 1s, AFTER sess_beta takes over).
	status, timerBody := call(http.MethodPost, "/api/v1/tools/amg_timer_set", `{"in":"1s","note":"after-takeover","data":{"seq":7}}`, "sess_alpha")
	if status != http.StatusOK {
		t.Fatalf("amg_timer_set: HTTP %d %s", status, timerBody)
	}
	var timerResp struct {
		TimerID        string `json:"timer_id"`
		SubscriptionID string `json:"subscription_id"`
	}
	if err := json.Unmarshal([]byte(timerBody), &timerResp); err != nil {
		t.Fatalf("decode timer: %v", err)
	}

	// 4. sess_beta takes over factory-io-mono.luna with default migrate_subscriptions (true).
	status, takeoverBody := call(http.MethodPost, "/api/v1/tools/amg_agent_claim", `{"name":"factory-io-mono.luna"}`, "sess_beta")
	if status != http.StatusOK {
		t.Fatalf("takeover: HTTP %d %s", status, takeoverBody)
	}
	var takeover model.SessionAgentAttachment
	if err := json.Unmarshal([]byte(takeoverBody), &takeover); err != nil {
		t.Fatalf("decode takeover: %v", err)
	}
	if takeover.OwnerID != "factory-io-mono.luna" || len(takeover.TakenOverSessions) != 1 || takeover.TakenOverSessions[0] != "sess_alpha" {
		t.Fatalf("unexpected takeover attachment: %+v", takeover)
	}
	// Duplicate lark sub cancelled, the other 3 (lark feishu_main, inbox.<id>, timer.sub.<id>) migrated!
	if takeover.CancelledSubscriptions != 1 {
		t.Fatalf("expected 1 cancelled duplicate subscription, got %d", takeover.CancelledSubscriptions)
	}
	if len(takeover.MigratedSubscriptions) != 3 {
		t.Fatalf("expected 3 migrated subscriptions (lark, inbox, timer), got %d: %+v", len(takeover.MigratedSubscriptions), takeover.MigratedSubscriptions)
	}
	migratedByApp := map[string]model.SubscriptionSummary{}
	for _, m := range takeover.MigratedSubscriptions {
		migratedByApp[m.AppID] = m
		if m.Mode != model.SubscriptionModeInSession || m.ID == "" {
			t.Fatalf("unexpected migrated summary: %+v", m)
		}
	}
	if larkSub, ok := migratedByApp["lark"]; !ok || larkSub.Channel != "feishu_main" || len(larkSub.Filters) != 1 || len(larkSub.Behaviors) != 1 {
		t.Fatalf("unexpected migrated lark summary: %+v", larkSub)
	}
	if inboxSub, ok := migratedByApp["inbox"]; !ok || inboxSub.Channel != inboxResp.Inbox.Channel {
		t.Fatalf("unexpected migrated inbox summary: %+v", inboxSub)
	}
	if timerSub, ok := migratedByApp[timerapp.AppID]; !ok || timerSub.ID != timerResp.SubscriptionID {
		t.Fatalf("unexpected migrated timer summary: %+v", timerSub)
	}

	// Verify active subscription counts: sess_alpha has 0, sess_beta has 4 (its original dupLarkSub + 3 migrated).
	if alphaFacts := callSessionFacts(t, call, "sess_alpha"); alphaFacts.Session.ActiveSubscriptions != 0 {
		t.Fatalf("expected sess_alpha 0 active subs, got %+v", alphaFacts.Session)
	}
	if betaFacts := callSessionFacts(t, call, "sess_beta"); betaFacts.Session.ActiveSubscriptions != 4 {
		t.Fatalf("expected sess_beta 4 active subs (1 existing + 3 migrated), got %+v", betaFacts.Session)
	}

	// 5. amg_timer_list across takeover: sess_beta sees timer created by sess_alpha; sess_stranger sees none.
	status, timerListBody := call(http.MethodPost, "/api/v1/tools/amg_timer_list", `{}`, "sess_beta")
	if status != http.StatusOK {
		t.Fatalf("amg_timer_list beta: HTTP %d %s", status, timerListBody)
	}
	var timerList struct {
		Timers []timerapp.TimerSummary `json:"timers"`
	}
	if err := json.Unmarshal([]byte(timerListBody), &timerList); err != nil {
		t.Fatalf("decode timer list: %v", err)
	}
	if len(timerList.Timers) != 1 || timerList.Timers[0].ID != timerResp.TimerID ||
		timerList.Timers[0].OwnerID != "factory-io-mono.luna" || timerList.Timers[0].SessionID != "sess_alpha" ||
		timerList.Timers[0].SubscriptionID != timerResp.SubscriptionID {
		t.Fatalf("unexpected timer list for sess_beta: %+v", timerList.Timers)
	}
	status, strangerTimerBody := call(http.MethodPost, "/api/v1/tools/amg_timer_list", `{"status":"all"}`, "sess_stranger")
	if status != http.StatusOK {
		t.Fatalf("amg_timer_list stranger: HTTP %d %s", status, strangerTimerBody)
	}
	var strangerTimers struct {
		Timers []timerapp.TimerSummary `json:"timers"`
	}
	_ = json.Unmarshal([]byte(strangerTimerBody), &strangerTimers)
	if len(strangerTimers.Timers) != 0 {
		t.Fatalf("stranger must not see luna timers, got %+v", strangerTimers.Timers)
	}

	// 6. amg_inbox_list across takeover: sess_beta sees inbox without token; sess_stranger sees none.
	status, inboxListBody := call(http.MethodPost, "/api/v1/tools/amg_inbox_list", `{}`, "sess_beta")
	if status != http.StatusOK {
		t.Fatalf("amg_inbox_list beta: HTTP %d %s", status, inboxListBody)
	}
	if strings.Contains(inboxListBody, inboxResp.Token) || strings.Contains(inboxListBody, `"token"`) {
		t.Fatalf("amg_inbox_list leaked token: %s", inboxListBody)
	}
	var inboxList struct {
		Inboxes []plugin.InboxSummary `json:"inboxes"`
	}
	if err := json.Unmarshal([]byte(inboxListBody), &inboxList); err != nil {
		t.Fatalf("decode inbox list: %v", err)
	}
	if len(inboxList.Inboxes) != 1 || inboxList.Inboxes[0].ID != inboxResp.Inbox.ID ||
		inboxList.Inboxes[0].Channel != inboxResp.Inbox.Channel || inboxList.Inboxes[0].OwnerID != "factory-io-mono.luna" {
		t.Fatalf("unexpected inbox list for sess_beta: %+v", inboxList.Inboxes)
	}
	status, strangerInboxBody := call(http.MethodPost, "/api/v1/tools/amg_inbox_list", `{"status":"all"}`, "sess_stranger")
	if status != http.StatusOK {
		t.Fatalf("amg_inbox_list stranger: HTTP %d %s", status, strangerInboxBody)
	}
	var strangerInboxes struct {
		Inboxes []plugin.InboxSummary `json:"inboxes"`
	}
	_ = json.Unmarshal([]byte(strangerInboxBody), &strangerInboxes)
	if len(strangerInboxes.Inboxes) != 0 {
		t.Fatalf("stranger must not see luna inboxes, got %+v", strangerInboxes.Inboxes)
	}

	// 7. Wait for timer to fire AFTER takeover: timer.fired must deliver to sess_beta, NOT sess_alpha!
	deadline := time.Now().Add(8 * time.Second)
	var betaTimerEvents []model.EventRow
	for time.Now().Before(deadline) {
		page, err := svc.Events(ctx, "sess_beta", timerapp.AppID, "", 20)
		if err != nil {
			t.Fatalf("beta timer events: %v", err)
		}
		if len(page.Events) > 0 {
			betaTimerEvents = page.Events
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if len(betaTimerEvents) != 1 {
		t.Fatalf("expected 1 timer.fired event delivered to sess_beta after takeover, got %d", len(betaTimerEvents))
	}
	alphaPage, err := svc.Events(ctx, "sess_alpha", timerapp.AppID, "", 20)
	if err != nil {
		t.Fatalf("alpha timer events: %v", err)
	}
	if len(alphaPage.Events) != 0 {
		t.Fatalf("superseded sess_alpha must not receive timer.fired after takeover, got %d events", len(alphaPage.Events))
	}

	// 8. Publish to the migrated named Inbox after takeover: must deliver to sess_beta!
	if status, sendBody := call(http.MethodPost, "/api/v1/tools/amg_send",
		`{"format":"amg.message.v1","target":"`+inboxResp.Inbox.Channel+`","content":"ping after takeover"}`,
		"sess_stranger"); status != http.StatusOK {
		t.Fatalf("amg_send to migrated inbox: HTTP %d %s", status, sendBody)
	}
	readReq, err := http.NewRequest(http.MethodPost, baseURL+"/api/v1/tools/amg_app", strings.NewReader(`{"app_id":"inbox"}`))
	if err != nil {
		t.Fatalf("build beta inbox read request: %v", err)
	}
	readReq.Header.Set("Content-Type", "application/json")
	readReq.Header.Set("X-AMG-Session-ID", "sess_beta")
	readReq.Header.Set("Authorization", "Bearer "+inboxResp.Token)
	readResp, err := http.DefaultClient.Do(readReq)
	if err != nil {
		t.Fatalf("beta amg_app inbox: %v", err)
	}
	defer readResp.Body.Close()
	if readResp.StatusCode != http.StatusOK {
		t.Fatalf("beta amg_app inbox: HTTP %d", readResp.StatusCode)
	}
	var betaInboxPage model.EventPage
	if err := json.NewDecoder(readResp.Body).Decode(&betaInboxPage); err != nil {
		t.Fatalf("decode beta inbox page: %v", err)
	}
	if len(betaInboxPage.Events) != 1 {
		t.Fatalf("expected 1 inbox event delivered to sess_beta after takeover, got %d", len(betaInboxPage.Events))
	}
}

func TestSessionAgentTakeoverOptOutCancelsSubscriptions(t *testing.T) {
	_, svc, call := newTakeoverEnv(t, time.Hour)
	ctx := context.Background()

	for _, s := range []model.Subscriber{
		{ID: "sess_1", Harness: "agy", Workspace: "/tmp/proj"},
		{ID: "sess_2", Harness: "agy", Workspace: "/tmp/proj"},
		{ID: "sess_3", Harness: "agy", Workspace: "/tmp/proj"},
	} {
		if _, err := svc.RegisterSession(ctx, s); err != nil {
			t.Fatalf("register %s: %v", s.ID, err)
		}
	}

	// Claim and subscribe on sess_1, then opt-out via amg_agent_claim (migrate_subscriptions: false).
	if status, body := call(http.MethodPut, "/api/v1/sessions/sess_1/agent", `{"name":"proj.optout"}`, "sess_1"); status != http.StatusOK {
		t.Fatalf("sess_1 claim: HTTP %d %s", status, body)
	}
	if status, body := call(http.MethodPost, "/api/v1/tools/amg_subscribe", `{"app":"lark","mode":"in-session","channel":"c1"}`, "sess_1"); status != http.StatusOK {
		t.Fatalf("sess_1 subscribe: HTTP %d %s", status, body)
	}
	status, body := call(http.MethodPost, "/api/v1/tools/amg_agent_claim", `{"name":"proj.optout","migrate_subscriptions":false}`, "sess_2")
	if status != http.StatusOK {
		t.Fatalf("sess_2 opt-out claim: HTTP %d %s", status, body)
	}
	var att model.SessionAgentAttachment
	if err := json.Unmarshal([]byte(body), &att); err != nil {
		t.Fatalf("decode opt-out claim: %v", err)
	}
	if att.CancelledSubscriptions != 1 || len(att.MigratedSubscriptions) != 0 {
		t.Fatalf("expected 1 cancelled and 0 migrated on tool opt-out, got %+v", att)
	}
	if facts := callSessionFacts(t, call, "sess_2"); facts.Session.ActiveSubscriptions != 0 {
		t.Fatalf("expected sess_2 0 active subs after opt-out, got %+v", facts.Session)
	}

	// Subscribe on sess_2, then opt-out via HTTP PUT /api/v1/sessions/sess_3/agent (migrate_subscriptions: false).
	if status, body := call(http.MethodPost, "/api/v1/tools/amg_subscribe", `{"app":"lark","mode":"in-session","channel":"c2"}`, "sess_2"); status != http.StatusOK {
		t.Fatalf("sess_2 subscribe: HTTP %d %s", status, body)
	}
	status, body = call(http.MethodPut, "/api/v1/sessions/sess_3/agent", `{"name":"proj.optout","migrate_subscriptions":false}`, "sess_3")
	if status != http.StatusOK {
		t.Fatalf("sess_3 HTTP opt-out claim: HTTP %d %s", status, body)
	}
	var attHTTP model.SessionAgentAttachment
	if err := json.Unmarshal([]byte(body), &attHTTP); err != nil {
		t.Fatalf("decode HTTP opt-out claim: %v", err)
	}
	if attHTTP.CancelledSubscriptions != 1 || len(attHTTP.MigratedSubscriptions) != 0 {
		t.Fatalf("expected 1 cancelled and 0 migrated on HTTP opt-out, got %+v", attHTTP)
	}
	if facts := callSessionFacts(t, call, "sess_3"); facts.Session.ActiveSubscriptions != 0 {
		t.Fatalf("expected sess_3 0 active subs after HTTP opt-out, got %+v", facts.Session)
	}
}

func TestSessionAgentTakeoverPreservesSessionScopedAndResourceNotifyDedup(t *testing.T) {
	_, svc, call := newTakeoverEnv(t, time.Hour)
	ctx := context.Background()

	for _, s := range []model.Subscriber{
		{ID: "sess_old", Harness: "agy", Workspace: "/tmp/mono"},
		{ID: "sess_new", Harness: "agy", Workspace: "/tmp/mono"},
	} {
		if _, err := svc.RegisterSession(ctx, s); err != nil {
			t.Fatalf("register %s: %v", s.ID, err)
		}
	}

	if status, body := call(http.MethodPost, "/api/v1/tools/amg_agent_claim", `{"name":"proj.invariants"}`, "sess_old"); status != http.StatusOK {
		t.Fatalf("old claim: HTTP %d %s", status, body)
	}
	mgmtCtx := model.WithAccessContext(ctx, model.AccessContext{Management: true})
	if _, err := svc.BindAppResource(mgmtCtx, "lark_res", "feishu_a", "proj.invariants"); err != nil {
		t.Fatalf("bind feishu_a: %v", err)
	}
	if _, err := svc.BindAppResource(mgmtCtx, "lark_res", "feishu_b", "proj.invariants"); err != nil {
		t.Fatalf("bind feishu_b: %v", err)
	}

	// 1. FAC-428: session_scoped=1 private worker thread on sess_old must be cancelled, NEVER migrated.
	oldScope, err := svc.ToolCall(model.WithAccessContext(ctx, model.AccessContext{SessionID: "sess_old"}), "lark_res")
	if err != nil {
		t.Fatalf("tool call scope: %v", err)
	}
	defer oldScope.Release()
	if _, err := oldScope.Subscribe(ctx, model.SubscriptionRequest{
		ID:            "private-thread-1",
		App:           "lark_res",
		ResourceID:    "feishu_a",
		Channel:       "thread.private.1",
		Mode:          model.SubscriptionModeInSession,
		SessionScoped: true,
	}); err != nil {
		t.Fatalf("create session_scoped sub: %v", err)
	}

	// 2. Two distinct resource_ids (feishu_a vs feishu_b) with empty channel & identical filters/behaviors
	// must BOTH migrate (must not collide on empty channel!).
	for _, resID := range []string{"feishu_a", "feishu_b"} {
		body := `{"app":"lark_res","resource_id":"` + resID + `","mode":"in-session","filters":[{"path":"type","op":"eq","value":"lark.message"}],"behaviors":["notify"],"enable-notify":true}`
		if status, resp := call(http.MethodPost, "/api/v1/tools/amg_subscribe", body, "sess_old"); status != http.StatusOK {
			t.Fatalf("subscribe %s: HTTP %d %s", resID, status, resp)
		}
	}

	// 3. Notify distinction: sess_new has enable-notify=false, sess_old has enable-notify=true on same channel -> NOT duplicate, must migrate!
	if status, resp := call(http.MethodPost, "/api/v1/tools/amg_subscribe",
		`{"app":"lark","mode":"in-session","channel":"notify_diff","enable-notify":false}`, "sess_new"); status != http.StatusOK {
		t.Fatalf("sess_new notify=false sub: HTTP %d %s", status, resp)
	}
	if status, resp := call(http.MethodPost, "/api/v1/tools/amg_subscribe",
		`{"app":"lark","mode":"in-session","channel":"notify_diff","enable-notify":true}`, "sess_old"); status != http.StatusOK {
		t.Fatalf("sess_old notify=true sub: HTTP %d %s", status, resp)
	}

	// 4. Unsorted filters & behaviors dedup: sess_new has [b, a], sess_old has [a, b] -> identical, old row cancelled!
	if status, resp := call(http.MethodPost, "/api/v1/tools/amg_subscribe",
		`{"app":"lark","mode":"in-session","channel":"order_dup","filters":[{"path":"data.z","op":"eq","value":"2"},{"path":"data.a","op":"eq","value":"1"}],"behaviors":["b","a"],"enable-notify":true}`,
		"sess_new"); status != http.StatusOK {
		t.Fatalf("sess_new order_dup sub: HTTP %d %s", status, resp)
	}
	if status, resp := call(http.MethodPost, "/api/v1/tools/amg_subscribe",
		`{"app":"lark","mode":"in-session","channel":"order_dup","filters":[{"path":"data.a","op":"eq","value":"1"},{"path":"data.z","op":"eq","value":"2"}],"behaviors":["a","b"],"enable-notify":true}`,
		"sess_old"); status != http.StatusOK {
		t.Fatalf("sess_old order_dup sub: HTTP %d %s", status, resp)
	}

	// Take over proj.invariants on sess_new.
	status, takeoverBody := call(http.MethodPost, "/api/v1/tools/amg_agent_claim", `{"name":"proj.invariants"}`, "sess_new")
	if status != http.StatusOK {
		t.Fatalf("takeover: HTTP %d %s", status, takeoverBody)
	}
	var att model.SessionAgentAttachment
	if err := json.Unmarshal([]byte(takeoverBody), &att); err != nil {
		t.Fatalf("decode takeover: %v", err)
	}

	// Expect 2 cancelled: private-thread-1 (session_scoped=1) + order_dup (deduplicated despite order).
	if att.CancelledSubscriptions != 2 {
		t.Fatalf("expected 2 cancelled subscriptions (session_scoped + unsorted dup), got %d (%+v)", att.CancelledSubscriptions, att)
	}
	// Expect 3 migrated: feishu_a, feishu_b, and notify_diff (notify=true).
	if len(att.MigratedSubscriptions) != 3 {
		t.Fatalf("expected 3 migrated subscriptions (feishu_a, feishu_b, notify_diff), got %d: %+v", len(att.MigratedSubscriptions), att.MigratedSubscriptions)
	}
	migratedResources := map[string]bool{}
	migratedNotifyDiff := false
	for _, m := range att.MigratedSubscriptions {
		if m.ID == "private-thread-1" {
			t.Fatalf("FAC-428 violation: session_scoped subscription was migrated: %+v", m)
		}
		if m.AppID == "lark_res" && m.ResourceID != "" {
			migratedResources[m.ResourceID] = true
		}
		if m.AppID == "lark" && m.Channel == "notify_diff" {
			migratedNotifyDiff = true
		}
	}
	if !migratedResources["feishu_a"] || !migratedResources["feishu_b"] {
		t.Fatalf("expected both feishu_a and feishu_b migrated with resource_id populated, got %+v", att.MigratedSubscriptions)
	}
	if !migratedNotifyDiff {
		t.Fatalf("expected notify_diff (notify=true) migrated rather than colliding with notify=false: %+v", att.MigratedSubscriptions)
	}

	// Verify private-thread-1 remains owned by sess_old with status=cancelled (terminal scope row preserved).
	oldSubs, err := svc.Subscriptions(ctx, "sess_old")
	if err != nil {
		t.Fatalf("list sess_old subs: %v", err)
	}
	foundPrivate := false
	for _, sub := range oldSubs {
		if sub.ID == "private-thread-1" {
			foundPrivate = true
			if sub.OwnerID != "sess_old" || sub.Status != model.SubscriptionStatusCancelled || sub.Enabled || !sub.SessionScoped {
				t.Fatalf("unexpected private-thread-1 state after takeover: %+v", sub)
			}
		}
	}
	if !foundPrivate {
		t.Fatalf("expected private-thread-1 terminal row retained on sess_old, got %+v", oldSubs)
	}
}
