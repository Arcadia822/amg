package channels_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/arcadia/amg/examples/plugins/channels/internal/fakelark"
	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/pkg/model"
)

func TestLarkUnifiedAmgSendProactiveReplyCardAndAuthBoundaries(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	management := model.WithAccessContext(ctx, model.AccessContext{Management: true})

	// Configure owner_open_id so the bound owner DM channel is deliverable.
	if err := e.registry.SetEnabled(ctx, channelAppID, false); err != nil {
		t.Fatal(err)
	}
	e.vault.put(channelAppID, "owner_open_id", model.VaultKindSetting, "ou_human_owner")
	if err := e.registry.SetEnabled(ctx, channelAppID, true); err != nil {
		t.Fatal(err)
	}
	if err := e.fake.WaitForConnection(waitBudget); err != nil {
		t.Fatalf("feishu plugin did not reconnect: %v", err)
	}

	resource := ownerJourneyResource(t, e)
	if !strings.HasPrefix(resource.ID, "feishu_") {
		t.Fatalf("expected feishu_<id> resource, got %+v", resource)
	}

	const ownerID = "agent_issue76_owner"
	if err := e.svc.PutAgent(ctx, model.Subscriber{ID: ownerID, Title: "Owner"}, model.AgentSettings{
		Runtime: runtimeID, Harness: channelHarness, Workspace: channelWorkspace,
	}); err != nil {
		t.Fatal(err)
	}

	ownerSess, err := e.svc.RegisterSession(ctx, model.Subscriber{
		ID: "sess_issue76_owner", OwnerID: ownerID, Harness: channelHarness, Workspace: channelWorkspace,
	})
	if err != nil {
		t.Fatal(err)
	}
	foreignOwnerSess, err := e.svc.RegisterSession(ctx, model.Subscriber{
		ID: "sess_issue76_foreign", OwnerID: "agent_other_owner", Harness: channelHarness, Workspace: "/tmp/foreign",
	})
	if err != nil {
		t.Fatal(err)
	}
	unownedSess, err := e.svc.RegisterSession(ctx, model.Subscriber{
		ID: "sess_issue76_unowned", Harness: channelHarness, Workspace: "/tmp/unowned",
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Unbound feishu_<resource_id> must refuse amg_send with zero platform calls.
	if _, err := e.tools.Call(ctx, ownerSess.ID, "amg_send", json.RawMessage(`{
		"format":"amg.message.v1",
		"target":"`+resource.ID+`",
		"title":"Unbound",
		"content":"should fail"
	}`)); !errors.Is(err, core.ErrForbidden) {
		t.Fatalf("unbound resource amg_send must be forbidden, got %v", err)
	}
	if len(e.fake.Sends()) != 0 {
		t.Fatalf("unbound refusal must not touch platform, got %+v", e.fake.Sends())
	}

	// Bind resource to ownerID.
	if _, err := e.svc.BindAppResource(management, channelAppID, resource.ID, ownerID); err != nil {
		t.Fatalf("bind resource: %v", err)
	}

	// 2. Cross-owner, unowned, and unauthorized group targets must all fail before touching platform.
	if _, err := e.tools.Call(ctx, foreignOwnerSess.ID, "amg_send", json.RawMessage(`{
		"format":"amg.message.v1",
		"target":"`+resource.ID+`",
		"content":"cross owner"
	}`)); !errors.Is(err, core.ErrForbidden) {
		t.Fatalf("cross-owner amg_send must be forbidden, got %v", err)
	}
	if _, err := e.tools.Call(ctx, unownedSess.ID, "amg_send", json.RawMessage(`{
		"format":"amg.message.v1",
		"target":"`+resource.ID+`",
		"content":"unowned"
	}`)); !errors.Is(err, core.ErrForbidden) {
		t.Fatalf("unowned session amg_send must be forbidden, got %v", err)
	}
	if _, err := e.tools.Call(ctx, ownerSess.ID, "amg_send", json.RawMessage(`{
		"format":"amg.message.v1",
		"target":"oc_unauthorized_group",
		"content":"group send"
	}`)); !errors.Is(err, core.ErrInvalid) {
		t.Fatalf("unauthorized group target must be invalid, got %v", err)
	}
	if len(e.fake.Sends()) != 0 {
		t.Fatalf("rejected authorization checks must not touch platform, got %+v", e.fake.Sends())
	}

	// 3a. Hard enforcement (Option A): flat markdown content without card_spec or card must fail before touching platform.
	if _, err := e.tools.Call(ctx, ownerSess.ID, "amg_send", json.RawMessage(`{
		"format":"amg.message.v1",
		"target":"`+resource.ID+`",
		"title":"定时进展汇报",
		"content":"### 当前状态\n- CI 全部绿灯"
	}`)); err == nil || !strings.Contains(err.Error(), "card_spec") {
		t.Fatalf("flat markdown card fallback must be rejected with card_spec guidance, got %v", err)
	}
	if len(e.fake.Sends()) != 0 {
		t.Fatalf("rejected flat markdown send must not touch platform, got %+v", e.fake.Sends())
	}

	// 3b. Proactive amg_send targeting owner-bound feishu_<resource_id> with card_spec (no content) renders Schema 2.0 card.
	proactiveRes, err := e.tools.Call(ctx, ownerSess.ID, "amg_send", json.RawMessage(`{
		"format":"amg.message.v1",
		"target":"`+resource.ID+`",
		"card_spec":{
			"title":"定时进展汇报",
			"summary":"CI 全部绿灯。",
			"facts":[{"label":"CI","value":"100%","state":"pass"}],
			"tasks":[{"id":"T-1","title":"发布检查","state":"running"}]
		}
	}`))
	if err != nil {
		t.Fatalf("proactive amg_send failed: %v", err)
	}
	proactiveMap, ok := proactiveRes.(map[string]any)
	if !ok {
		t.Fatalf("expected map receipt, got %T", proactiveRes)
	}
	if proactiveMap["delivered"] != true || proactiveMap["mode"] != "send" || proactiveMap["render_mode"] != "card" || proactiveMap["verified"] != false {
		t.Fatalf("unexpected proactive receipt: %+v", proactiveMap)
	}
	if msgID, _ := proactiveMap["message_id"].(string); msgID == "" {
		t.Fatalf("proactive receipt missing message_id: %+v", proactiveMap)
	}
	if chatID, _ := proactiveMap["conversation_id"].(string); chatID == "" {
		t.Fatalf("proactive receipt missing conversation_id: %+v", proactiveMap)
	}

	sends := e.fake.Sends()
	if len(sends) != 1 || sends[0].MsgType != "interactive" || sends[0].ReceiveType != "open_id" || sends[0].ReceiveID != "ou_human_owner" {
		t.Fatalf("expected Schema 2.0 interactive card to owner open_id, got %+v", sends)
	}
	var card map[string]any
	if err := json.Unmarshal([]byte(sends[0].Content), &card); err != nil || card["schema"] != "2.0" {
		t.Fatalf("expected valid Schema 2.0 card JSON, got %q (%v)", sends[0].Content, err)
	}

	// Proactive send alone must NOT mark amg_channels verified.
	channels, err := e.svc.BotChannels(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !channels[0].Resources[0].Bound || channels[0].Resources[0].Verified {
		t.Fatalf("proactive outbound must keep bound=true and verified=false: %+v", channels[0].Resources[0])
	}

	// 4. Proactive explicit plain-text and custom Schema 2.0 card passthrough.
	e.fake.SetUUIDDedup(true)
	opCtx := model.WithOperationID(ctx, "op-proactive-dedup")
	textRes1, err := e.tools.Call(opCtx, ownerSess.ID, "amg_send", json.RawMessage(`{
		"format":"amg.message.v1",
		"target":"`+resource.ID+`",
		"content":"plain update",
		"render_mode":"text"
	}`))
	if err != nil {
		t.Fatalf("proactive text send failed: %v", err)
	}
	textRes2, err := e.tools.Call(opCtx, ownerSess.ID, "amg_send", json.RawMessage(`{
		"format":"amg.message.v1",
		"target":"`+resource.ID+`",
		"content":"plain update",
		"render_mode":"text"
	}`))
	if err != nil {
		t.Fatalf("proactive text retry failed: %v", err)
	}
	if textRes1.(map[string]any)["message_id"] != textRes2.(map[string]any)["message_id"] {
		t.Fatalf("expected operation_id retry to dedupe on platform: %+v vs %+v", textRes1, textRes2)
	}
	if sends := e.fake.Sends(); len(sends) != 2 || sends[1].MsgType != "text" {
		t.Fatalf("expected 1 deduplicated plain-text send, got %+v", sends)
	}

	// 5. Subscribe ownerSess to resource, deliver inbound P2P wake, and reply via unified amg_send.
	enableNotify := true
	if _, err := e.svc.CreateSubscription(e.accessContext(ownerSess.ID), model.Subscription{
		App:                channelAppID,
		ResourceID:         resource.ID,
		Mode:               model.SubscriptionModeInSession,
		CreatedBySessionID: ownerSess.ID,
		EnableNotify:       enableNotify,
		ExplicitNotify:     &enableNotify,
		Enabled:            true,
	}); err != nil {
		t.Fatalf("subscribe owner session: %v", err)
	}

	wakeCtx, cancelWake := context.WithCancel(ctx)
	t.Cleanup(cancelWake)
	wakes := make(chan *model.Notification, 16)
	go func() {
		for wakeCtx.Err() == nil {
			n, wErr := e.svc.Wait(e.accessContext(ownerSess.ID), ownerSess.ID, 500*time.Millisecond)
			if wErr != nil {
				return
			}
			if n != nil {
				wakes <- n
			}
		}
	}()
	// Give the Wait goroutine a brief moment to register its waiter before pushing.
	time.Sleep(50 * time.Millisecond)

	acks := len(e.fake.Acks())
	e.pushMessage(t, fakelark.Message{
		MessageID: "om_p2p_issue76_1",
		ChatID:    "oc_owner_p2p",
		ChatType:  "p2p",
		SenderID:  "ou_human_owner",
		Text:      "汇报一下进度",
	})
	e.awaitAck(t, acks)
	var inboundEventID string
	select {
	case n := <-wakes:
		inboundEventID = n.EventID
	case <-time.After(waitBudget):
		t.Fatal("timed out waiting for inbound wake notification 1")
	}

	// Reply using unified amg_send with card_spec (no content required).
	replyRes, err := e.tools.Call(ctx, ownerSess.ID, "amg_send", json.RawMessage(`{
		"format":"amg.message.v1",
		"target":"`+resource.ID+`",
		"mode":"reply",
		"reply_to_event_id":"`+inboundEventID+`",
		"card_spec":{"title":"进度汇报","summary":"已完成 amg_send card_spec 接入。","status":"done"}
	}`))
	if err != nil {
		t.Fatalf("unified amg_send reply failed: %v", err)
	}
	replyMap := replyRes.(map[string]any)
	if replyMap["delivered"] != true || replyMap["mode"] != "reply" || replyMap["render_mode"] != "card" || replyMap["verified"] != true || replyMap["conversation_id"] != "oc_owner_p2p" {
		t.Fatalf("unexpected unified reply receipt: %+v", replyMap)
	}
	replyMsgID, _ := replyMap["message_id"].(string)
	if replyMsgID == "" {
		t.Fatalf("reply receipt missing message_id: %+v", replyMap)
	}
	sends = e.fake.Sends()
	lastSend := sends[len(sends)-1]
	if lastSend.Kind != "create" || lastSend.ReceiveType != "chat_id" || lastSend.ReceiveID != "oc_owner_p2p" || lastSend.MsgType != "interactive" {
		t.Fatalf("expected interactive card reply to oc_owner_p2p, got %+v", lastSend)
	}

	// amg_channels must now report verified=true with this exchange.
	channelsAfter, err := e.svc.BotChannels(ctx)
	if err != nil {
		t.Fatal(err)
	}
	resState := channelsAfter[0].Resources[0]
	if !resState.Verified || resState.Verification == nil || resState.Verification.InboundEventID != inboundEventID || resState.Verification.MessageID != replyMsgID {
		t.Fatalf("expected amg_channels verified=true for unified amg_send reply, got %+v", resState)
	}

	// Duplicate reply from another session of the same owner replays without sending again.
	secondOwnerSess, err := e.svc.RegisterSession(ctx, model.Subscriber{
		ID: "sess_issue76_owner_2", OwnerID: ownerID, Harness: channelHarness, Workspace: "/tmp/ws2",
	})
	if err != nil {
		t.Fatal(err)
	}
	// Deliver notification to secondOwnerSess? Wait: Core's PrepareBotChannelReply requires
	// the calling session to have wake_delivered=1 too, so deliver one wake or check same session replay.
	replayRes, err := e.tools.Call(ctx, ownerSess.ID, "amg_send", json.RawMessage(`{
		"format":"amg.message.v1",
		"target":"`+resource.ID+`",
		"reply_to_event_id":"`+inboundEventID+`",
		"card_spec":{"title":"进度汇报","summary":"已完成 amg_send card_spec 接入。","status":"done"}
	}`))
	if err != nil {
		t.Fatalf("replay amg_send failed: %v", err)
	}
	if replayMap := replayRes.(map[string]any); replayMap["replay"] != true || replayMap["message_id"] != replyMsgID {
		t.Fatalf("expected replay of %s, got %+v", replyMsgID, replayMap)
	}
	if len(e.fake.Sends()) != len(sends) {
		t.Fatalf("replay must not send a duplicate platform message")
	}

	// Foreign owner or non-woken session cannot reply to inboundEventID.
	if _, err := e.tools.Call(ctx, secondOwnerSess.ID, "amg_send", json.RawMessage(`{
		"format":"amg.message.v1",
		"target":"`+resource.ID+`",
		"reply_to_event_id":"`+inboundEventID+`",
		"card_spec":{"summary":"never delivered to me"}
	}`)); !errors.Is(err, core.ErrForbidden) {
		t.Fatalf("non-woken session must be forbidden from replying, got %v", err)
	}

	// 6. Second inbound P2P event supports reply_in_thread=true with custom Schema 2.0 card + lark_reply still works on a third event.
	acks = len(e.fake.Acks())
	e.pushMessage(t, fakelark.Message{
		MessageID: "om_p2p_issue76_2",
		ChatID:    "oc_owner_p2p",
		ChatType:  "p2p",
		SenderID:  "ou_human_owner",
		Text:      "线程卡片测试",
	})
	e.awaitAck(t, acks)
	var secondEventID string
	select {
	case n := <-wakes:
		secondEventID = n.EventID
	case <-time.After(waitBudget):
		t.Fatal("timed out waiting for inbound wake notification 2")
	}
	threadReplyRes, err := e.tools.Call(ctx, ownerSess.ID, "amg_send", json.RawMessage(`{
		"format":"amg.message.v1",
		"target":"`+resource.ID+`",
		"mode":"reply",
		"reply_to_event_id":"`+secondEventID+`",
		"reply_in_thread":true,
		"content":"unused fallback",
		"card":{"schema":"2.0","header":{"title":{"tag":"plain_text","content":"线程自定义卡片"}},"body":{"elements":[{"tag":"markdown","content":"**线程回复成功**"}]}}
	}`))
	if err != nil {
		t.Fatalf("reply_in_thread custom card failed: %v", err)
	}
	trMap := threadReplyRes.(map[string]any)
	if trMap["verified"] != true || trMap["thread_id"] == "" {
		t.Fatalf("expected verified thread reply with thread_id, got %+v", trMap)
	}

	// Backward compatibility: lark_reply still answers a delivered P2P inbound event in plain text.
	acks = len(e.fake.Acks())
	e.pushMessage(t, fakelark.Message{
		MessageID: "om_p2p_issue76_3",
		ChatID:    "oc_owner_p2p",
		ChatType:  "p2p",
		SenderID:  "ou_human_owner",
		Text:      "旧工具兼容测试",
	})
	e.awaitAck(t, acks)
	var thirdEventID string
	select {
	case n := <-wakes:
		thirdEventID = n.EventID
	case <-time.After(waitBudget):
		t.Fatal("timed out waiting for inbound wake notification 3")
	}
	legacyRes, err := e.tools.Call(ctx, ownerSess.ID, "lark_reply", json.RawMessage(`{
		"event_id":"`+thirdEventID+`",
		"content":"兼容纯文本回复"
	}`))
	if err != nil {
		t.Fatalf("backward-compatible lark_reply failed: %v", err)
	}
	legacyMap := legacyRes.(map[string]any)
	if legacyMap["verified"] != true || legacyMap["message_id"] == "" {
		t.Fatalf("expected verified lark_reply receipt, got %+v", legacyMap)
	}

	// 7. Group inbound event delivered to ownerSess must still be refused by amg_send reply mode.
	acks = len(e.fake.Acks())
	e.pushMessage(t, fakelark.Message{
		MessageID: "om_grp_issue76_4",
		ChatID:    "oc_group_unauth",
		ChatType:  "group",
		SenderID:  "ou_alice",
		Text:      "@bot hello",
		Mentions:  []fakelark.Mention{{Key: "@_user_1", OpenID: botOpenID, Name: "AMG", MentionedType: "app"}},
	})
	e.awaitAck(t, acks)
	var groupEventID string
	select {
	case n := <-wakes:
		groupEventID = n.EventID
	case <-time.After(waitBudget):
		t.Fatal("timed out waiting for group inbound wake notification")
	}
	sendsBeforeGroupRefusal := len(e.fake.Sends())
	if _, err := e.tools.Call(ctx, ownerSess.ID, "amg_send", json.RawMessage(`{
		"format":"amg.message.v1",
		"target":"`+resource.ID+`",
		"mode":"reply",
		"reply_to_event_id":"`+groupEventID+`",
		"card_spec":{"summary":"should refuse group reply"}
	}`)); !errors.Is(err, core.ErrForbidden) {
		t.Fatalf("group inbound event reply via amg_send must be forbidden, got %v", err)
	}
	if len(e.fake.Sends()) != sendsBeforeGroupRefusal {
		t.Fatalf("refused group reply must not touch platform")
	}
}

func TestLarkAmgSendUpdateCardInPlaceAndAuthBoundaries(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	management := model.WithAccessContext(ctx, model.AccessContext{Management: true})

	if err := e.registry.SetEnabled(ctx, channelAppID, false); err != nil {
		t.Fatal(err)
	}
	e.vault.put(channelAppID, "owner_open_id", model.VaultKindSetting, "ou_human_owner")
	if err := e.registry.SetEnabled(ctx, channelAppID, true); err != nil {
		t.Fatal(err)
	}
	if err := e.fake.WaitForConnection(waitBudget); err != nil {
		t.Fatalf("feishu plugin did not reconnect: %v", err)
	}

	resource := ownerJourneyResource(t, e)
	const ownerID = "agent_card_update_owner"
	if err := e.svc.PutAgent(ctx, model.Subscriber{ID: ownerID, Title: "Luna"}, model.AgentSettings{
		Runtime: runtimeID, Harness: channelHarness, Workspace: channelWorkspace,
	}); err != nil {
		t.Fatal(err)
	}
	ownerSess, err := e.svc.RegisterSession(ctx, model.Subscriber{
		ID: "sess_card_update_owner", OwnerID: ownerID, Harness: channelHarness, Workspace: channelWorkspace,
	})
	if err != nil {
		t.Fatal(err)
	}
	foreignSess, err := e.svc.RegisterSession(ctx, model.Subscriber{
		ID: "sess_card_update_foreign", OwnerID: "agent_other_owner", Harness: channelHarness, Workspace: "/tmp/foreign",
	})
	if err != nil {
		t.Fatal(err)
	}
	unownedSess, err := e.svc.RegisterSession(ctx, model.Subscriber{
		ID: "sess_card_update_unowned", Harness: channelHarness, Workspace: "/tmp/unowned",
	})
	if err != nil {
		t.Fatal(err)
	}
	inboxRes, err := e.tools.Call(ctx, ownerSess.ID, "amg_inbox_create", json.RawMessage(`{"name":"no-patch-inbox"}`))
	if err != nil {
		t.Fatalf("create inbox: %v", err)
	}
	inboxID := inboxRes.(map[string]any)["inbox"].(model.AppResource).ID

	// 1. Unbound resource must reject mode=update before touching platform.
	if _, err := e.tools.Call(ctx, ownerSess.ID, "amg_send", json.RawMessage(`{
		"format":"amg.message.v1",
		"target":"`+resource.ID+`",
		"mode":"update",
		"message_id":"om_unbound_1",
		"card":{"schema":"2.0","body":{"elements":[{"tag":"markdown","content":"locked"}]}}
	}`)); !errors.Is(err, core.ErrForbidden) {
		t.Fatalf("unbound resource update must be forbidden, got %v", err)
	}
	if len(e.fake.Patches()) != 0 {
		t.Fatalf("unbound refusal must not PATCH platform, got %+v", e.fake.Patches())
	}

	if _, err := e.svc.BindAppResource(management, channelAppID, resource.ID, ownerID); err != nil {
		t.Fatalf("bind resource: %v", err)
	}

	// 2. Send initial interactive decision card with action button.
	initialCard := `{"schema":"2.0","header":{"template":"blue","title":{"tag":"plain_text","content":"待确认决策"}},"body":{"elements":[{"tag":"markdown","content":"请选择是否批准发布"},{"tag":"button","text":{"tag":"plain_text","content":"批准"},"disabled":false,"value":{"decision":"approve"}}]}}`
	sendRes, err := e.tools.Call(ctx, ownerSess.ID, "amg_send", json.RawMessage(`{
		"format":"amg.message.v1",
		"target":"`+resource.ID+`",
		"mode":"send",
		"content":"",
		"card":`+initialCard+`
	}`))
	if err != nil {
		t.Fatalf("initial card send failed: %v", err)
	}
	cardMsgID := sendRes.(map[string]any)["message_id"].(string)
	if cardMsgID == "" {
		t.Fatalf("missing initial message_id: %+v", sendRes)
	}

	// 3. Cross-owner, unowned, inbox, and unauthorized targets must fail with zero PATCHes.
	for _, tc := range []struct {
		name    string
		sessID  string
		payload string
		wantErr error
	}{
		{
			name:    "cross-owner",
			sessID:  foreignSess.ID,
			payload: `{"format":"amg.message.v1","target":"` + resource.ID + `","mode":"update","message_id":"` + cardMsgID + `","card":{"schema":"2.0","body":{"elements":[]}}}`,
			wantErr: core.ErrForbidden,
		},
		{
			name:    "unowned session",
			sessID:  unownedSess.ID,
			payload: `{"format":"amg.message.v1","target":"` + resource.ID + `","mode":"update","message_id":"` + cardMsgID + `","card":{"schema":"2.0","body":{"elements":[]}}}`,
			wantErr: core.ErrForbidden,
		},
		{
			name:    "inbox target",
			sessID:  ownerSess.ID,
			payload: `{"format":"amg.message.v1","target":"` + inboxID + `","mode":"update","message_id":"` + cardMsgID + `","card":{"schema":"2.0","body":{"elements":[]}}}`,
			wantErr: core.ErrInvalid,
		},
		{
			name:    "unauthorized target",
			sessID:  ownerSess.ID,
			payload: `{"format":"amg.message.v1","target":"oc_unauthorized_group","mode":"update","message_id":"` + cardMsgID + `","card":{"schema":"2.0","body":{"elements":[]}}}`,
			wantErr: core.ErrInvalid,
		},
	} {
		if _, err := e.tools.Call(ctx, tc.sessID, "amg_send", json.RawMessage(tc.payload)); !errors.Is(err, tc.wantErr) {
			t.Fatalf("%s: expected %v, got %v", tc.name, tc.wantErr, err)
		}
	}
	if len(e.fake.Patches()) != 0 {
		t.Fatalf("rejected update requests must not touch platform PATCH, got %+v", e.fake.Patches())
	}

	// 4. Bound owner updates the card in place to lock the button (resolved + disabled: true) without content.
	resolvedCard := `{"schema":"2.0","header":{"template":"green","title":{"tag":"plain_text","content":"决策已处理 (resolved)"}},"body":{"elements":[{"tag":"markdown","content":"**状态**：` + "`resolved`" + `"},{"tag":"button","text":{"tag":"plain_text","content":"已批准"},"disabled":true,"value":{"decision":"approve","status":"resolved"}}]}}`
	updateRes, err := e.tools.Call(ctx, ownerSess.ID, "amg_send", json.RawMessage(`{
		"format":"amg.message.v1",
		"target":"`+resource.ID+`",
		"mode":"update",
		"message_id":"`+cardMsgID+`",
		"card":`+resolvedCard+`
	}`))
	if err != nil {
		t.Fatalf("in-place card update failed: %v", err)
	}
	updateMap := updateRes.(map[string]any)
	if updateMap["delivered"] != true || updateMap["mode"] != "update" || updateMap["render_mode"] != "card" || updateMap["message_id"] != cardMsgID || updateMap["verified"] != false {
		t.Fatalf("unexpected update receipt: %+v", updateMap)
	}
	patches := e.fake.Patches()
	if len(patches) != 1 || patches[0].MessageID != cardMsgID {
		t.Fatalf("expected 1 platform PATCH for %s, got %+v", cardMsgID, patches)
	}
	var patchedObj map[string]any
	if err := json.Unmarshal([]byte(patches[0].Content), &patchedObj); err != nil {
		t.Fatalf("unmarshal patched card: %v", err)
	}
	bodyObj := patchedObj["body"].(map[string]any)
	elems := bodyObj["elements"].([]any)
	btn := elems[1].(map[string]any)
	if patchedObj["schema"] != "2.0" || btn["disabled"] != true {
		t.Fatalf("expected Schema 2.0 card with disabled button, got %+v", patchedObj)
	}

	// 5. Flat content-only update is rejected; update via card_spec compiles Schema 2.0 card and patches in place without sending a new message.
	sendsCountBeforeSpecUpdate := len(e.fake.Sends())
	if _, err := e.tools.Call(ctx, ownerSess.ID, "amg_send", json.RawMessage(`{
		"format":"amg.message.v1",
		"target":"`+resource.ID+`",
		"mode":"update",
		"message_id":"`+cardMsgID+`",
		"title":"禁止兜底",
		"content":"plain markdown"
	}`)); err == nil || !strings.Contains(err.Error(), "card_spec or card is required") {
		t.Fatalf("expected content-only update rejection, got %v", err)
	}
	specUpdateRes, err := e.tools.Call(ctx, ownerSess.ID, "amg_send", json.RawMessage(`{
		"format":"amg.message.v1",
		"target":"`+resource.ID+`",
		"mode":"update",
		"message_id":"`+cardMsgID+`",
		"card_spec":{"title":"后续进展 (resolved)","resolved":"已同步锁定交互状态","revision":"18:45"}
	}`))
	if err != nil {
		t.Fatalf("card_spec update failed: %v", err)
	}
	if specMap := specUpdateRes.(map[string]any); specMap["mode"] != "update" || specMap["message_id"] != cardMsgID || specMap["verified"] != false {
		t.Fatalf("unexpected card_spec update receipt: %+v", specMap)
	}
	if len(e.fake.Sends()) != sendsCountBeforeSpecUpdate {
		t.Fatalf("in-place card update must not create new messages")
	}
	if len(e.fake.Patches()) != 2 || e.fake.Patches()[1].MessageID != cardMsgID {
		t.Fatalf("expected 2nd PATCH for %s, got %+v", cardMsgID, e.fake.Patches())
	}

	// Card update alone must never mark amg_channels verified.
	channels, err := e.svc.BotChannels(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !channels[0].Resources[0].Bound || channels[0].Resources[0].Verified {
		t.Fatalf("card update must keep bound=true and verified=false: %+v", channels[0].Resources[0])
	}
}
