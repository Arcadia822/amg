package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/arcadia/amg/examples/plugins/channels/internal/channel"
	"github.com/arcadia/amg/examples/plugins/channels/internal/fakelark"
	"github.com/arcadia/amg/pkg/model"
	plugin "github.com/arcadia/amg/pkg/plugin"

	lark "github.com/larksuite/oapi-sdk-go/v3"
	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

type groupFakeApp struct {
	*fakeApp
	schedMu   sync.Mutex
	seq       int
	schedules map[string]model.ScheduleRequest
	cancelled []string
}

func newGroupFakeApp() *groupFakeApp {
	return &groupFakeApp{
		fakeApp:   newFakeApp(),
		schedules: map[string]model.ScheduleRequest{},
	}
}

func (g *groupFakeApp) Publish(_ context.Context, event model.Event) (model.Event, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.publishErr != nil {
		return model.Event{}, g.publishErr
	}
	if event.DedupKey != "" {
		for _, prev := range g.published {
			if prev.DedupKey == event.DedupKey {
				return prev, nil
			}
		}
	}
	event.AppID = "lark"
	event.Source.Platform = "amg_app"
	if event.ID == "" {
		event.ID = fmt.Sprintf("evt_test_%d", len(g.published)+1)
	}
	if event.ReceivedAt.IsZero() {
		event.ReceivedAt = time.Now().UTC()
	}
	g.published = append(g.published, event)
	return event, nil
}

func (g *groupFakeApp) Schedule(_ context.Context, req model.ScheduleRequest) (model.ScheduleReceipt, error) {
	g.schedMu.Lock()
	defer g.schedMu.Unlock()
	g.seq++
	id := fmt.Sprintf("sched_test_%d", g.seq)
	g.schedules[id] = req
	next := req.At
	if next.IsZero() && req.In > 0 {
		next = time.Now().UTC().Add(req.In)
	}
	return model.ScheduleReceipt{ID: id, NextFireAt: next}, nil
}

func (g *groupFakeApp) CancelSchedule(_ context.Context, id string) error {
	g.schedMu.Lock()
	defer g.schedMu.Unlock()
	if _, ok := g.schedules[id]; !ok {
		return model.ErrScheduleAbsent
	}
	delete(g.schedules, id)
	g.cancelled = append(g.cancelled, id)
	return nil
}

type groupToolCall struct {
	*groupFakeApp
	caller model.CallerRef
}

func newGroupToolCall(app *groupFakeApp, sessionID, ownerID string) *groupToolCall {
	return &groupToolCall{
		groupFakeApp: app,
		caller:       model.CallerRef{SessionID: sessionID, OwnerID: ownerID},
	}
}

func (c *groupToolCall) Caller() model.CallerRef { return c.caller }
func (c *groupToolCall) Subscribe(context.Context, model.SubscriptionRequest) (model.Subscription, error) {
	return model.Subscription{}, nil
}
func (c *groupToolCall) Release() {}

func newGroupTestBridge(t *testing.T, platform *fakelark.Server, app model.AppContext, seeds []customerGroupSeed, optInOnly bool) *bridge {
	t.Helper()
	loadedApp, err := loadApp()
	if err != nil {
		t.Fatalf("loadApp: %v", err)
	}
	cfg := config{
		appID:          "cli_test_group",
		appSecret:      "sec_test_group",
		domain:         platform.URL(),
		botOpenID:      "ou_bot_test",
		ownerOpenID:    "ou_human_owner",
		customerGroups: seeds,
		groupOptInOnly: optInOnly,
	}
	res, err := concreteResource(cfg)
	if err != nil {
		t.Fatalf("concreteResource: %v", err)
	}
	b := &bridge{
		logger:         channel.NewLogger(nil),
		cfg:            cfg,
		app:            loadedApp,
		resource:       res,
		groupResources: groupResources(cfg, res),
	}
	client := &http.Client{Timeout: sendBudget}
	b.tokens = newTokenSource(client, cfg.domain, cfg.appID, cfg.appSecret)
	b.identity = newBotIdentity(cfg, b.tokens, client, b.logger)
	b.api = lark.NewClient(cfg.appID, cfg.appSecret,
		lark.WithOpenBaseUrl(cfg.domain),
		lark.WithHttpClient(client),
		lark.WithLogger(b.logger),
		lark.WithLogLevel(larkcore.LogLevelWarn),
	)
	b.bindScope(app)
	return b
}

func groupMessageEnvelope(chatID, messageID, senderID, senderType, threadID, rootID, text string, mentions ...*larkim.MentionEvent) *larkim.P2MessageReceiveV1 {
	msg := larkim.EventMessage{
		MessageId:   &messageID,
		ChatId:      &chatID,
		ChatType:    new("group"),
		MessageType: new("text"),
		Content:     textContent(text),
		Mentions:    mentions,
	}
	if threadID != "" {
		msg.ThreadId = &threadID
	}
	if rootID != "" {
		msg.RootId = &rootID
	}
	sender := &larkim.EventSender{
		SenderId:   &larkim.UserId{OpenId: &senderID},
		SenderType: &senderType,
	}
	return &larkim.P2MessageReceiveV1{
		Event: &larkim.P2MessageReceiveV1Data{
			Sender:  sender,
			Message: &msg,
		},
	}
}

func callGroupTool(t *testing.T, tool plugin.Tool, scope model.ToolCallScope, args any) (any, error) {
	t.Helper()
	raw, err := json.Marshal(args)
	if err != nil {
		t.Fatalf("marshal args: %v", err)
	}
	return tool.Handler(context.Background(), scope, raw)
}

func TestCustomerGroupOptInFailClosedAndNoReaction(t *testing.T) {
	ctx := context.Background()
	platform := fakelark.New(t)
	app := newGroupFakeApp()
	b := newGroupTestBridge(t, platform, app, []customerGroupSeed{
		{ChatID: "oc_cust_a", Name: "Customer A", OwnerID: "agent_grp_a"},
	}, true)

	if err := b.reconcileGroupSeeds(ctx, app); err != nil {
		t.Fatalf("reconcileGroupSeeds: %v", err)
	}

	// 1. Unlisted group must fail closed before storage and emit no reactions.
	if err := b.onMessage(ctx, groupMessageEnvelope("oc_unlisted", "om_unlisted_1", "ou_user1", "user", "", "", "hello")); err != nil {
		t.Fatalf("unlisted group should ack cleanly without error: %v", err)
	}
	if got := app.events(); len(got) != 0 {
		t.Fatalf("unlisted group must not store events, got %+v", got)
	}
	if got := platform.Reactions("om_unlisted_1"); len(got) != 0 {
		t.Fatalf("unlisted group must not react: %+v", got)
	}

	// 2. Declared/bound (not yet verified/armed) group must fail closed.
	if err := b.onMessage(ctx, groupMessageEnvelope("oc_cust_a", "om_unbound_1", "ou_user1", "user", "", "", "hi")); err != nil {
		t.Fatalf("unbound group onMessage: %v", err)
	}
	if got := app.events(); len(got) != 0 {
		t.Fatalf("unarmed group must not store events, got %+v", got)
	}

	// 3. Bot join event must NOT arm observation.
	if err := b.onChatBotAdded(ctx, &larkim.P2ChatMemberBotAddedV1{
		Event: &larkim.P2ChatMemberBotAddedV1Data{ChatId: new("oc_cust_a")},
	}); err != nil {
		t.Fatalf("onChatBotAdded: %v", err)
	}
	if err := b.onMessage(ctx, groupMessageEnvelope("oc_cust_a", "om_joined_1", "ou_user1", "user", "", "", "still not armed")); err != nil {
		t.Fatalf("onMessage after join: %v", err)
	}
	if got := app.events(); len(got) != 0 {
		t.Fatalf("join event alone must not arm observation, got %+v", got)
	}

	// 4. Verify and arm Customer A.
	if _, err := b.verifyGroup(ctx, app.Store(), "oc_cust_a"); err != nil {
		t.Fatalf("verifyGroup: %v", err)
	}
	armed, err := b.armGroup(ctx, app.Store(), "oc_cust_a", "agent_grp_a")
	if err != nil || armed.State != GroupStateArmed {
		t.Fatalf("armGroup: %+v %v", armed, err)
	}

	// 5. Malformed (missing message_id) and bot messages are dropped before storage.
	if err := b.onMessage(ctx, groupMessageEnvelope("oc_cust_a", "", "ou_user1", "user", "", "", "missing id")); err != nil {
		t.Fatalf("missing message_id: %v", err)
	}
	if err := b.onMessage(ctx, groupMessageEnvelope("oc_cust_a", "om_bot_1", "ou_other_bot", "bot", "", "", "bot chatter")); err != nil {
		t.Fatalf("bot message: %v", err)
	}
	if got := app.events(); len(got) != 0 {
		t.Fatalf("malformed/bot messages must not be stored, got %+v", got)
	}

	// 6. Armed group human message admits ONLY under child group resource, preserves native_thread_id, and suppresses reactions on intake AND read.
	if err := b.onMessage(ctx, groupMessageEnvelope("oc_cust_a", "om_a_1", "ou_user1", "user", "omt_native_1", "om_root_1", "bug report")); err != nil {
		t.Fatalf("armed group onMessage: %v", err)
	}
	events := app.events()
	if len(events) != 1 {
		t.Fatalf("expected 1 event admitted under group child resource, got %d", len(events))
	}
	ev := events[0]
	if ev.ResourceID != armed.ResourceID || ev.ResourceID == b.resource.ID {
		t.Fatalf("expected group child resource %s, got %s (parent=%s)", armed.ResourceID, ev.ResourceID, b.resource.ID)
	}
	var data larkData
	if err := json.Unmarshal(ev.Data, &data); err != nil {
		t.Fatalf("unmarshal event data: %v", err)
	}
	if data.NativeThreadID != "omt_native_1" || data.ThreadID != "omt_native_1" {
		t.Fatalf("expected native_thread_id=omt_native_1, got %+v", data)
	}
	b.refreshReceipts(ctx, app)
	if err := b.eventRead(ctx, ev); err != nil {
		t.Fatalf("eventRead: %v", err)
	}
	b.refreshReceipts(ctx, app)
	if got := platform.Reactions("om_a_1"); len(got) != 0 {
		t.Fatalf("passive observer group must emit no intake or read reactions, got %+v", got)
	}

	// 7. Direct P2P chat continues to work on parent bot-instance resource.
	p2p := messageEnvelope(userSender("ou_human_owner"), larkim.EventMessage{
		MessageId: new("om_p2p_1"), ChatId: new("oc_p2p"), ChatType: new("p2p"),
		MessageType: new("text"), Content: textContent("owner dm"),
	})
	if err := b.onMessage(ctx, p2p); err != nil {
		t.Fatalf("p2p onMessage: %v", err)
	}
	events = app.events()
	if len(events) != 2 || events[1].ResourceID != b.resource.ID {
		t.Fatalf("p2p message must use parent bot resource %s, got %+v", b.resource.ID, events)
	}

	// 8. Customer-group caller cannot open owner DM thread via lark_thread_open.
	app.setFact(model.SessionFact{SessionID: "sess_grp_a", OwnerID: "agent_grp_a", Status: "active"})
	grpScope := newGroupToolCall(app, "sess_grp_a", "agent_grp_a")
	if _, err := callGroupTool(t, b.threadTool(), grpScope, threadArgs{Content: "leak to owner"}); !errors.Is(err, model.ErrForbidden) {
		t.Fatalf("customer-group caller must be forbidden from lark_thread_open, got %v", err)
	}

	// 9. Bot removal immediately stops intake.
	if err := b.onChatBotDeleted(ctx, &larkim.P2ChatMemberBotDeletedV1{
		Event: &larkim.P2ChatMemberBotDeletedV1Data{ChatId: new("oc_cust_a")},
	}); err != nil {
		t.Fatalf("onChatBotDeleted: %v", err)
	}
	if err := b.onMessage(ctx, groupMessageEnvelope("oc_cust_a", "om_a_after_remove", "ou_user1", "user", "", "", "after remove")); err != nil {
		t.Fatalf("onMessage after bot removed: %v", err)
	}
	if got := len(app.events()); got != 2 {
		t.Fatalf("removed group must fail closed, got %d events", got)
	}
}

func TestCustomerGroupActorSingleSessionAndGenerationLifecycle(t *testing.T) {
	ctx := context.Background()
	platform := fakelark.New(t)
	app := newGroupFakeApp()
	b := newGroupTestBridge(t, platform, app, []customerGroupSeed{
		{ChatID: "oc_cust_a", Name: "Customer A", OwnerID: "agent_grp_a"},
		{ChatID: "oc_cust_b", Name: "Customer B", OwnerID: "agent_grp_b"},
	}, true)
	if err := b.reconcileGroupSeeds(ctx, app); err != nil {
		t.Fatal(err)
	}
	// Dedicated owner uniqueness: binding Group B to Group A's owner must fail.
	if _, err := b.bindGroupOwner(ctx, app.Store(), "oc_cust_b", "agent_grp_a"); !errors.Is(err, model.ErrForbidden) {
		t.Fatalf("expected dedicated owner uniqueness enforcement, got %v", err)
	}
	if _, err := b.verifyGroup(ctx, app.Store(), "oc_cust_a"); err != nil {
		t.Fatal(err)
	}
	if _, err := b.armGroup(ctx, app.Store(), "oc_cust_a", "agent_grp_a"); err != nil {
		t.Fatal(err)
	}

	app.setFact(model.SessionFact{SessionID: "sess_a1", OwnerID: "agent_grp_a", Status: "active"})
	app.setFact(model.SessionFact{SessionID: "sess_a2", OwnerID: "agent_grp_a", Status: "active"})
	app.setFact(model.SessionFact{SessionID: "sess_b1", OwnerID: "agent_grp_b", Status: "active"})

	// First session binds to generation 1.
	scopeA1 := newGroupToolCall(app, "sess_a1", "agent_grp_a")
	resolved, err := b.resolveGroupCaller(ctx, scopeA1)
	if err != nil || resolved.ActiveSessionID != "sess_a1" || resolved.ActiveGeneration != 1 {
		t.Fatalf("expected sess_a1 to bind gen 1, got %+v err=%v", resolved, err)
	}

	// Second concurrent active session for same group is refused.
	scopeA2 := newGroupToolCall(app, "sess_a2", "agent_grp_a")
	if _, err := b.resolveGroupCaller(ctx, scopeA2); !errors.Is(err, model.ErrForbidden) {
		t.Fatalf("expected concurrent second session to be refused, got %v", err)
	}

	// Foreign group caller cannot resolve Group A.
	scopeB1 := newGroupToolCall(app, "sess_b1", "agent_grp_b")
	if _, err := b.resolveGroupCaller(ctx, scopeB1); !errors.Is(err, model.ErrForbidden) {
		t.Fatalf("expected unarmed/foreign group caller to be refused, got %v", err)
	}

	// End sess_a1 -> reconcile advances generation to 2 and clears ActiveSessionID.
	app.setFact(model.SessionFact{SessionID: "sess_a1", OwnerID: "agent_grp_a", Status: "ended"})
	if err := b.reconcileGroupGenerations(ctx, app); err != nil {
		t.Fatalf("reconcileGroupGenerations: %v", err)
	}
	resolved2, err := b.resolveGroupCaller(ctx, scopeA2)
	if err != nil || resolved2.ActiveSessionID != "sess_a2" || resolved2.ActiveGeneration != 2 {
		t.Fatalf("expected sess_a2 to bind gen 2 after sess_a1 ended, got %+v err=%v", resolved2, err)
	}
}

func TestCustomerGroupBatchBoundsCursorAndReconcile(t *testing.T) {
	ctx := context.Background()
	platform := fakelark.New(t)
	app := newGroupFakeApp()
	b := newGroupTestBridge(t, platform, app, []customerGroupSeed{
		{
			ChatID: "oc_cust_a", OwnerID: "agent_grp_a",
			Bounds: &GroupBounds{
				WakeWindowSeconds:   60,
				MaxMessagesPerSlice: 3,
				MaxBytesPerSlice:    40,
				MaxPendingEvents:    5,
				ReplyCooldownSec:    300,
				RetentionDays:       7,
			},
		},
	}, true)
	if err := b.reconcileGroupSeeds(ctx, app); err != nil {
		t.Fatal(err)
	}
	if _, err := b.verifyGroup(ctx, app.Store(), "oc_cust_a"); err != nil {
		t.Fatal(err)
	}
	armed, err := b.armGroup(ctx, app.Store(), "oc_cust_a", "agent_grp_a")
	if err != nil {
		t.Fatal(err)
	}

	// Window boundary test.
	w1Start, w1End, w1Key := groupDeliveryWindow(time.Unix(120, 0).UTC(), 60)
	_, _, w2Key := groupDeliveryWindow(time.Unix(180, 0).UTC(), 60)
	if !w1End.Equal(time.Unix(180, 0).UTC()) || w1Start.Equal(time.Unix(180, 0).UTC()) || w1Key == w2Key {
		t.Fatalf("boundary message at 180s must belong to next window: w1=%s w2=%s", w1Key, w2Key)
	}

	// Send 6 messages (exceeding MaxPendingEvents=5) + 1 duplicate redelivery.
	for i := 1; i <= 6; i++ {
		msgID := fmt.Sprintf("om_b_%d", i)
		text := fmt.Sprintf("msg %d", i)
		if i == 1 {
			text = strings.Repeat("你", 20) // 60 UTF-8 bytes > MaxBytesPerSlice=40
		}
		if err := b.onMessage(ctx, groupMessageEnvelope("oc_cust_a", msgID, "ou_user1", "user", "", "", text)); err != nil {
			t.Fatalf("onMessage %d: %v", i, err)
		}
	}
	// Duplicate redelivery of om_b_2 must not duplicate in pending.
	if err := b.onMessage(ctx, groupMessageEnvelope("oc_cust_a", "om_b_2", "ou_user1", "user", "", "", "msg 2")); err != nil {
		t.Fatalf("duplicate redelivery: %v", err)
	}

	app.setFact(model.SessionFact{SessionID: "sess_a", OwnerID: "agent_grp_a", Status: "active"})
	scope := newGroupToolCall(app, "sess_a", "agent_grp_a")

	// First slice: oversized first message is UTF-8 truncated and surfaces gap count = 1.
	res, err := callGroupTool(t, b.groupBatchFetchTool(), scope, map[string]any{})
	if err != nil {
		t.Fatalf("fetch 1: %v", err)
	}
	batch1 := res.(*GroupBatchRecord)
	if len(batch1.Events) != 1 || !batch1.Events[0].Truncated || batch1.Events[0].OriginalBytes != 60 {
		t.Fatalf("expected UTF-8 truncated oversized message in slice 1, got %+v", batch1.Events)
	}
	if !batch1.HasMore || batch1.RemainingCount != 4 || batch1.GapCount != 1 {
		t.Fatalf("expected HasMore=true RemainingCount=4 GapCount=1, got %+v", batch1)
	}

	// Idempotent second fetch before decide returns the same claimed batch.
	resAgain, err := callGroupTool(t, b.groupBatchFetchTool(), scope, map[string]any{})
	if err != nil || resAgain.(*GroupBatchRecord).BatchID != batch1.BatchID {
		t.Fatalf("expected idempotent active claim %s, got %+v %v", batch1.BatchID, resAgain, err)
	}

	// Reject hallucinated evidence_id.
	if _, err := callGroupTool(t, b.groupBatchDecideTool(), scope, map[string]any{
		"batch_id": batch1.BatchID,
		"decisions": []TopicDecision{{
			Decision:    "ignore",
			EvidenceIDs: []string{"evt_hallucinated"},
			ReasonCodes: []string{"noise"},
		}},
	}); !errors.Is(err, model.ErrForbidden) {
		t.Fatalf("expected hallucinated evidence_id rejection, got %v", err)
	}

	// Decide slice 1 as ignore -> cursor advances, slice 2 becomes available.
	if _, err := callGroupTool(t, b.groupBatchDecideTool(), scope, map[string]any{
		"batch_id": batch1.BatchID,
		"decisions": []TopicDecision{{
			Decision:    "ignore",
			EvidenceIDs: []string{batch1.Events[0].EventID},
			ReasonCodes: []string{"casual"},
		}},
	}); err != nil {
		t.Fatalf("decide 1: %v", err)
	}

	// Fetch slice 2: bounded by MaxMessagesPerSlice=3.
	res2, err := callGroupTool(t, b.groupBatchFetchTool(), scope, map[string]any{})
	if err != nil {
		t.Fatalf("fetch 2: %v", err)
	}
	batch2 := res2.(*GroupBatchRecord)
	if len(batch2.Events) != 3 || !batch2.HasMore || batch2.RemainingCount != 1 {
		t.Fatalf("expected 3 events and RemainingCount=1, got len=%d rem=%d", len(batch2.Events), batch2.RemainingCount)
	}

	// Pause group while batch 2 is claimed -> decide must be fenced!
	if _, err := b.pauseGroup(ctx, app.Store(), "oc_cust_a", "maintenance"); err != nil {
		t.Fatal(err)
	}
	if _, err := callGroupTool(t, b.groupBatchDecideTool(), scope, map[string]any{
		"batch_id": batch2.BatchID,
		"decisions": []TopicDecision{{
			Decision:    "ignore",
			EvidenceIDs: []string{batch2.Events[0].EventID},
		}},
	}); !errors.Is(err, model.ErrForbidden) {
		t.Fatalf("expected paused group to fence pending claim, got %v", err)
	}

	// Re-arm and test scheduled reconciliation reminder.
	if _, err := b.armGroup(ctx, app.Store(), "oc_cust_a", "agent_grp_a"); err != nil {
		t.Fatal(err)
	}
	beforeCount := len(app.events())
	woken, err := b.reconcileGroupBatches(ctx, app, time.Now().UTC().Add(2*time.Minute))
	if err != nil || woken != 1 {
		t.Fatalf("expected 1 reconciled wake, got woken=%d err=%v", woken, err)
	}
	afterEvents := app.events()
	if len(afterEvents) != beforeCount+1 || afterEvents[len(afterEvents)-1].Type != groupReconcileEventType || afterEvents[len(afterEvents)-1].ResourceID != armed.ResourceID {
		t.Fatalf("expected group.reconcile event on %s, got %+v", armed.ResourceID, afterEvents[len(afterEvents)-1])
	}

	// Revoke is terminal until re-verified; direct arm must fail closed.
	if _, err := b.revokeGroup(ctx, app.Store(), "oc_cust_a", "customer opted out"); err != nil {
		t.Fatal(err)
	}
	if _, err := b.armGroup(ctx, app.Store(), "oc_cust_a", "agent_grp_a"); !errors.Is(err, model.ErrForbidden) {
		t.Fatalf("expected revoked group to refuse direct re-arm, got %v", err)
	}
}

func TestCustomerGroupScopedThreadReplyOutboxAndHornetEscalation(t *testing.T) {
	ctx := context.Background()
	platform := fakelark.New(t)
	app := newGroupFakeApp()
	b := newGroupTestBridge(t, platform, app, []customerGroupSeed{
		{ChatID: "oc_cust_a", OwnerID: "agent_grp_a", HornetOwnerID: "agent_hornet"},
		{ChatID: "oc_cust_b", OwnerID: "agent_grp_b", HornetOwnerID: "agent_hornet"},
	}, true)
	if err := b.reconcileGroupSeeds(ctx, app); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ chat, owner string }{{"oc_cust_a", "agent_grp_a"}, {"oc_cust_b", "agent_grp_b"}} {
		if _, err := b.verifyGroup(ctx, app.Store(), c.chat); err != nil {
			t.Fatal(err)
		}
		if _, err := b.armGroup(ctx, app.Store(), c.chat, c.owner); err != nil {
			t.Fatal(err)
		}
	}

	// Push real messages into fakelark so Message.Get knows their chat_id.
	platform.SetMessageChat("om_a_topic1", "oc_cust_a")
	platform.SetMessageChat("om_a_topic2", "oc_cust_a")
	platform.SetMessageChat("om_b_forged", "oc_cust_b")
	if err := b.onMessage(ctx, groupMessageEnvelope("oc_cust_a", "om_a_topic1", "ou_u1", "user", "", "", "issue 1")); err != nil {
		t.Fatal(err)
	}
	if err := b.onMessage(ctx, groupMessageEnvelope("oc_cust_a", "om_a_topic2", "ou_u2", "user", "", "", "issue 2")); err != nil {
		t.Fatal(err)
	}
	if err := b.onMessage(ctx, groupMessageEnvelope("oc_cust_b", "om_b_forged", "ou_u3", "user", "", "", "group B secret")); err != nil {
		t.Fatal(err)
	}

	app.setFact(model.SessionFact{SessionID: "sess_a", OwnerID: "agent_grp_a", Status: "active"})
	scopeA := newGroupToolCall(app, "sess_a", "agent_grp_a")

	res, err := callGroupTool(t, b.groupBatchFetchTool(), scopeA, map[string]any{})
	if err != nil {
		t.Fatal(err)
	}
	batch := res.(*GroupBatchRecord)

	// Forged cross-group anchor must be rejected at decide time.
	if _, err := callGroupTool(t, b.groupBatchDecideTool(), scopeA, map[string]any{
		"batch_id": batch.BatchID,
		"decisions": []TopicDecision{{
			Decision:        "reply",
			EvidenceIDs:     []string{batch.Events[0].EventID},
			AnchorMessageID: "om_b_forged",
			ReplyText:       "cross-group leak",
		}},
	}); !errors.Is(err, model.ErrForbidden) {
		t.Fatalf("expected forged cross-group anchor rejection, got %v", err)
	}

	// Decide topic 1 = reply, topic 2 = escalate.
	decidedRes, err := callGroupTool(t, b.groupBatchDecideTool(), scopeA, map[string]any{
		"batch_id": batch.BatchID,
		"decisions": []TopicDecision{
			{
				Decision:        "reply",
				EvidenceIDs:     []string{batch.Events[0].EventID},
				TopicRootID:     "om_a_topic1",
				AnchorMessageID: "om_a_topic1",
				ReplyText:       "Please upgrade to v2.1 to fix this.",
			},
			{
				Decision:    "escalate",
				EvidenceIDs: []string{batch.Events[1].EventID},
				TopicRootID: "om_a_topic2",
				Escalation: &EscalationDraft{
					EscalationKey: "esc-topic-2",
					Synopsis:      "Crash report",
					Severity:      "high",
					Confidence:    "high",
					RequestedHelp: "Need engineering check",
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("decide failed: %v", err)
	}
	decided := decidedRes.(*GroupBatchRecord)
	actionID := decided.Decisions[0].OutboxActionID
	if actionID == "" {
		t.Fatalf("expected prepared outbox_action_id")
	}

	// 1. Ambiguous post-write failure marks outbox Unknown and refuses blind resend!
	platform.SetSendMode(fakelark.SendDropAfterRead)
	if _, err := callGroupTool(t, b.groupReplyTool(), scopeA, map[string]any{"action_id": actionID}); err == nil || !strings.Contains(err.Error(), "unknown") {
		t.Fatalf("expected unknown outcome on drop after write, got %v", err)
	}
	sendsBefore := len(platform.Sends())
	if _, err := callGroupTool(t, b.groupReplyTool(), scopeA, map[string]any{"action_id": actionID}); err == nil || !strings.Contains(err.Error(), "unknown") {
		t.Fatalf("expected blind resend refusal for unknown outbox action, got %v", err)
	}
	if len(platform.Sends()) != sendsBefore {
		t.Fatalf("unknown outbox action must never trigger a second network send")
	}

	// 2. Prepare revision 2 for topic 2: test business refusal -> retry with same UUID -> success + idempotency.
	platform.SetSendMode(fakelark.SendBusinessRefusal)
	action2, err := b.prepareGroupOutboxAction(ctx, app.Store(), &GroupBinding{
		ResourceID:     decided.GroupResourceID,
		ChatID:         "oc_cust_a",
		PolicyRevision: decided.PolicyRevision,
	}, "dec_manual_2", "om_a_topic2", "om_a_topic2", "Workaround ready", 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(action2.UUID) > 50 || action2.UUID == "" {
		t.Fatalf("provider UUID must be <= 50 chars, got %q", action2.UUID)
	}
	// Body change on same action_revision must fail.
	if _, err := b.prepareGroupOutboxAction(ctx, app.Store(), &GroupBinding{
		ResourceID:     decided.GroupResourceID,
		ChatID:         "oc_cust_a",
		PolicyRevision: decided.PolicyRevision,
	}, "dec_manual_2", "om_a_topic2", "om_a_topic2", "Different body!", 1); !errors.Is(err, model.ErrForbidden) {
		t.Fatalf("expected conflict on body change without new revision, got %v", err)
	}
	// Definite refusal keeps state OutboxDefinitelyUnsent.
	if _, err := callGroupTool(t, b.groupReplyTool(), scopeA, map[string]any{"action_id": action2.ActionID}); err == nil {
		t.Fatalf("expected business refusal error")
	}
	// Clear refusal and retry: succeeds with reply_in_thread=true and same UUID!
	platform.SetSendMode(fakelark.SendOK)
	sentRes, err := callGroupTool(t, b.groupReplyTool(), scopeA, map[string]any{"action_id": action2.ActionID})
	if err != nil {
		t.Fatalf("retry after definite refusal failed: %v", err)
	}
	sentAct := sentRes.(*GroupOutboxAction)
	if sentAct.State != OutboxSent || sentAct.ProviderMessageID == "" || sentAct.ProviderThreadID == "" {
		t.Fatalf("expected OutboxSent with provider IDs, got %+v", sentAct)
	}
	sends := platform.Sends()
	lastSend := sends[len(sends)-1]
	if lastSend.Kind != "reply" || !lastSend.InThread || lastSend.UUID != action2.UUID {
		t.Fatalf("expected threaded reply with same UUID %s, got %+v", action2.UUID, lastSend)
	}
	// Idempotent repeat call does not send again.
	beforeRepeat := len(platform.Sends())
	if _, err := callGroupTool(t, b.groupReplyTool(), scopeA, map[string]any{"action_id": action2.ActionID}); err != nil {
		t.Fatalf("idempotent repeat call failed: %v", err)
	}
	if len(platform.Sends()) != beforeRepeat {
		t.Fatalf("idempotent repeat call must not send twice")
	}

	// 3. Recalled anchor fails closed.
	if err := b.onMessageRecalled(ctx, &larkim.P2MessageRecalledV1{
		Event: &larkim.P2MessageRecalledV1Data{ChatId: new("oc_cust_a"), MessageId: new("om_a_topic2")},
	}); err != nil {
		t.Fatal(err)
	}
	action3, err := b.prepareGroupOutboxAction(ctx, app.Store(), &GroupBinding{
		ResourceID:     decided.GroupResourceID,
		ChatID:         "oc_cust_a",
		PolicyRevision: decided.PolicyRevision,
	}, "dec_manual_3", "om_a_topic2", "om_a_topic2", "Late reply", 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := callGroupTool(t, b.groupReplyTool(), scopeA, map[string]any{"action_id": action3.ActionID}); !errors.Is(err, model.ErrForbidden) {
		t.Fatalf("expected recalled anchor to fail closed, got %v", err)
	}

	// 4. Hornet escalation: redaction, deduplication, and private_security flag.
	escRes, err := callGroupTool(t, b.groupEscalateTool(), scopeA, map[string]any{
		"escalation_key":   "sec-leak-1",
		"topic_root_id":    "om_a_topic2",
		"evidence_ids":     []string{batch.Events[1].EventID},
		"synopsis":         "Customer alice@example.com shared Bearer secret_token_12345 and sk-abcdefghijklmnop",
		"severity":         "critical",
		"confidence":       "high",
		"requested_help":   "Security triage",
		"private_security": true,
	})
	if err != nil {
		t.Fatalf("groupEscalate: %v", err)
	}
	escMap := escRes.(map[string]any)
	caseObj := escMap["case"].(*GroupEscalationCase)
	if !caseObj.PrivateOnly || caseObj.HornetReceiver != "agent:agent_hornet" {
		t.Fatalf("unexpected escalation case: %+v", caseObj)
	}
	if strings.Contains(caseObj.Synopsis, "alice@example.com") || strings.Contains(caseObj.Synopsis, "secret_token_12345") || strings.Contains(caseObj.Synopsis, "sk-abcdefghijklmnop") {
		t.Fatalf("escalation synopsis was not redacted: %s", caseObj.Synopsis)
	}
	// Duplicate key deduplicates to same case_id.
	escRes2, err := callGroupTool(t, b.groupEscalateTool(), scopeA, map[string]any{
		"escalation_key": "sec-leak-1",
		"evidence_ids":   []string{batch.Events[1].EventID},
		"synopsis":       "duplicate",
		"severity":       "critical",
		"confidence":     "high",
		"requested_help": "triage",
	})
	if err != nil || escRes2.(map[string]any)["deduped"] != true {
		t.Fatalf("expected deduplicated escalation, got %+v %v", escRes2, err)
	}
	// Foreign evidence_id must fail.
	if _, err := callGroupTool(t, b.groupEscalateTool(), scopeA, map[string]any{
		"escalation_key": "forged-esc",
		"evidence_ids":   []string{"om_b_forged"},
		"synopsis":       "forged",
		"severity":       "low",
		"confidence":     "low",
		"requested_help": "none",
	}); !errors.Is(err, model.ErrForbidden) {
		t.Fatalf("expected foreign evidence rejection in escalation, got %v", err)
	}
}

func TestCustomerGroupAnnouncementsSeparateConsentTimezoneAndLatePolicy(t *testing.T) {
	ctx := context.Background()
	platform := fakelark.New(t)
	app := newGroupFakeApp()
	b := newGroupTestBridge(t, platform, app, []customerGroupSeed{
		{ChatID: "oc_feedback_only", OwnerID: "agent_grp_1", AnnouncementConsent: false},
		{ChatID: "oc_both_consents", OwnerID: "agent_grp_2", AnnouncementConsent: true},
		{ChatID: "oc_refused_group", OwnerID: "agent_grp_3", AnnouncementConsent: true},
	}, true)
	if err := b.reconcileGroupSeeds(ctx, app); err != nil {
		t.Fatal(err)
	}
	for _, g := range []struct{ chat, owner string }{
		{"oc_feedback_only", "agent_grp_1"},
		{"oc_both_consents", "agent_grp_2"},
		{"oc_refused_group", "agent_grp_3"},
	} {
		if _, err := b.verifyGroup(ctx, app.Store(), g.chat); err != nil {
			t.Fatal(err)
		}
		if _, err := b.armGroup(ctx, app.Store(), g.chat, g.owner); err != nil {
			t.Fatal(err)
		}
	}

	// 1. Named timezone DST check: America/New_York winter (EST, UTC-5) vs summer (EDT, UTC-4).
	winterUTC, err := resolveNamedZoneTime("America/New_York", "2026-11-15T10:00:00")
	if err != nil || winterUTC.Hour() != 15 {
		t.Fatalf("expected 15:00 UTC for EST 10:00, got %v err=%v", winterUTC, err)
	}
	summerUTC, err := resolveNamedZoneTime("America/New_York", "2026-07-15T10:00:00")
	if err != nil || summerUTC.Hour() != 14 {
		t.Fatalf("expected 14:00 UTC for EDT 10:00, got %v err=%v", summerUTC, err)
	}

	// 2. Create three plans: one expired, one older backlog (should collapse), one newest eligible, plus one cancelled.
	expiredPlan, err := b.createAnnouncementPlan(ctx, app, createAnnouncementRequest{
		PlanID: "plan_expired", ReleaseVersion: "v1.0", Body: "Expired release",
		TargetChats: []string{"oc_both_consents"}, Timezone: "Asia/Shanghai",
		ScheduledLocal: "2026-11-12T10:00:00", ExpiresLocal: "2026-11-12T12:00:00",
	})
	if err != nil {
		t.Fatal(err)
	}
	collapsedPlan, err := b.createAnnouncementPlan(ctx, app, createAnnouncementRequest{
		PlanID: "plan_old", ReleaseVersion: "v1.1", Body: "Old release",
		TargetChats: []string{"oc_both_consents"}, Timezone: "Asia/Shanghai",
		ScheduledLocal: "2026-11-13T09:00:00",
	})
	if err != nil {
		t.Fatal(err)
	}
	latestPlan, err := b.createAnnouncementPlan(ctx, app, createAnnouncementRequest{
		PlanID: "plan_latest", ReleaseVersion: "v1.2", Title: "Release v1.2", Body: "New features shipped!",
		TargetChats: []string{"oc_feedback_only", "oc_both_consents"}, Timezone: "Asia/Shanghai",
		ScheduledLocal: "2026-11-13T10:00:00",
	})
	if err != nil {
		t.Fatal(err)
	}
	cancelPlan, err := b.createAnnouncementPlan(ctx, app, createAnnouncementRequest{
		PlanID: "plan_cancel", ReleaseVersion: "v1.3", Body: "Cancelled release",
		TargetChats: []string{"oc_both_consents"}, Timezone: "Asia/Shanghai",
		ScheduledLocal: "2026-11-13T10:05:00",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.cancelAnnouncementPlan(ctx, app, cancelPlan.PlanID, "pulled back"); err != nil {
		t.Fatal(err)
	}

	// Reconcile at 2026-11-13T03:00:00Z (11:00 Asia/Shanghai).
	fireAt := time.Date(2026, 11, 13, 3, 0, 0, 0, time.UTC)
	if err := b.reconcileAnnouncements(ctx, app, fireAt); err != nil {
		t.Fatalf("reconcileAnnouncements: %v", err)
	}

	_, plans, err := b.loadAnnouncementPlans(ctx, app.Store())
	if err != nil {
		t.Fatal(err)
	}
	if plans.Plans[expiredPlan.PlanID].Status != AnnouncementStatusExpired {
		t.Fatalf("expected expired status, got %s", plans.Plans[expiredPlan.PlanID].Status)
	}
	if plans.Plans[collapsedPlan.PlanID].Status != AnnouncementStatusCollapsed {
		t.Fatalf("expected collapsed status, got %s", plans.Plans[collapsedPlan.PlanID].Status)
	}
	if plans.Plans[cancelPlan.PlanID].Status != AnnouncementStatusCancelled {
		t.Fatalf("expected cancelled status, got %s", plans.Plans[cancelPlan.PlanID].Status)
	}
	if plans.Plans[latestPlan.PlanID].Status != AnnouncementStatusCompleted {
		t.Fatalf("expected completed status, got %s", plans.Plans[latestPlan.PlanID].Status)
	}

	// Verify only oc_both_consents received the create post (never oc_feedback_only).
	sends := platform.Sends()
	if len(sends) != 1 || sends[0].Kind != "create" || sends[0].ReceiveID != "oc_both_consents" {
		t.Fatalf("expected exactly 1 main-feed announcement to oc_both_consents, got %+v", sends)
	}

	// Verify separate per-group delivery ledger states.
	_, deliv, err := b.loadAnnouncementDeliveries(ctx, app.Store())
	if err != nil {
		t.Fatal(err)
	}
	kNoConsent := announcementDeliveryKey(latestPlan.PlanID, latestPlan.Revision, latestPlan.DueAtUTC, "oc_feedback_only")
	kSent := announcementDeliveryKey(latestPlan.PlanID, latestPlan.Revision, latestPlan.DueAtUTC, "oc_both_consents")
	if deliv.Deliveries[kNoConsent].State != DeliveryStateSkippedNoConsent {
		t.Fatalf("expected skipped_no_consent for feedback-only group, got %+v", deliv.Deliveries[kNoConsent])
	}
	if deliv.Deliveries[kSent].State != DeliveryStateSent {
		t.Fatalf("expected sent for consented group, got %+v", deliv.Deliveries[kSent])
	}
}
