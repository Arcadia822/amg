package main

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/arcadia/amg/examples/plugins/channels/internal/fakelark"
	"github.com/arcadia/amg/pkg/model"
)

func TestHandleSendProactiveCardSpecEnforcementAndPlainText(t *testing.T) {
	platform := fakelark.New(t)
	app := newFakeApp()
	b := newThreadBridge(t, platform, app)
	scope := newFakeToolCall(app, "sess_worker")
	scope.caller.OperationID = "op-proactive-1"

	// 1. Default card send with card_spec compiles to Feishu Schema 2.0 interactive card.
	raw, err := b.handleSend(context.Background(), scope, model.AppSendRequest{
		AppID:           "lark",
		ResourceID:      b.resource.ID,
		SenderSessionID: "sess_worker",
		SenderOwnerID:   "agent_owner",
		Request: model.SendRequest{
			Format:   "amg.message.v1",
			Target:   b.resource.ID,
			CardSpec: json.RawMessage(`{"title":"每日进展汇总","summary":"构建与测试均通过。","epics":[{"title":"发布检查","progress":90,"summary":"构建与测试通过"}],"tasks":[{"issue":"FAC-1","title":"发布检查","state":"running","progress":"90%"}]}`),
		},
	})
	if err != nil {
		t.Fatalf("proactive card_spec send failed: %v", err)
	}
	receipt, ok := raw.(outboundReceipt)
	if !ok {
		t.Fatalf("expected outboundReceipt, got %T", raw)
	}
	if !receipt.Delivered || receipt.Mode != sendModeProactive || receipt.RenderMode != renderModeCard || receipt.MessageID == "" || receipt.ConversationID != fakeDirectChatID || receipt.Verified {
		t.Fatalf("unexpected proactive receipt: %+v", receipt)
	}

	sends := platform.Sends()
	if len(sends) != 1 {
		t.Fatalf("expected 1 platform send, got %d", len(sends))
	}
	s := sends[0]
	if s.Kind != "create" || s.ReceiveType != receiveIDTypeOpen || s.ReceiveID != "ou_owner" || s.MsgType != msgTypeInteractive {
		t.Fatalf("unexpected platform send: %+v", s)
	}
	if !strings.HasPrefix(s.UUID, "send-") || len(s.UUID) > 50 {
		t.Fatalf("unexpected proactive UUID: %q", s.UUID)
	}
	var card map[string]any
	if err := json.Unmarshal([]byte(s.Content), &card); err != nil {
		t.Fatalf("card payload is not valid JSON: %v", err)
	}
	if card["schema"] != "2.0" {
		t.Fatalf("expected Feishu Schema 2.0 card, got %+v", card)
	}
	header, _ := card["header"].(map[string]any)
	titleObj, _ := header["title"].(map[string]any)
	if titleObj["content"] != "每日进展汇总" {
		t.Fatalf("expected card title, got %+v", card["header"])
	}

	// 2. Hard enforcement (Option A): flat markdown content without card_spec or card is REJECTED.
	scope.caller.OperationID = ""
	if _, err := b.handleSend(context.Background(), scope, model.AppSendRequest{
		AppID:      "lark",
		ResourceID: b.resource.ID,
		Request: model.SendRequest{
			Format:  "amg.message.v1",
			Target:  b.resource.ID,
			Title:   "禁止兜底",
			Content: "plain markdown body",
		},
	}); err == nil || !strings.Contains(err.Error(), "card_spec") || !strings.Contains(err.Error(), `render_mode:"text"`) {
		t.Fatalf("expected actionable card_spec hard enforcement error, got %v", err)
	}
	if len(platform.Sends()) != 1 {
		t.Fatalf("rejected flat markdown send must not touch platform, got %d sends", len(platform.Sends()))
	}

	// 2b. Reject combining card_spec with card, and card_spec with render_mode=text.
	if _, err := b.handleSend(context.Background(), scope, model.AppSendRequest{
		AppID:      "lark",
		ResourceID: b.resource.ID,
		Request: model.SendRequest{
			Format:   "amg.message.v1",
			Target:   b.resource.ID,
			CardSpec: json.RawMessage(`{"summary":"hi"}`),
			Card:     json.RawMessage(`{"schema":"2.0","body":{"elements":[]}}`),
		},
	}); err == nil || !strings.Contains(err.Error(), "cannot be combined") {
		t.Fatalf("expected card_spec+card rejection, got %v", err)
	}
	if _, err := b.handleSend(context.Background(), scope, model.AppSendRequest{
		AppID:      "lark",
		ResourceID: b.resource.ID,
		Request: model.SendRequest{
			Format:     "amg.message.v1",
			Target:     b.resource.ID,
			RenderMode: renderModeText,
			Content:    "ack",
			CardSpec:   json.RawMessage(`{"summary":"hi"}`),
		},
	}); err == nil || !strings.Contains(err.Error(), "cannot be combined") {
		t.Fatalf("expected card_spec+text rejection, got %v", err)
	}

	// 3. Explicit plain-text option.
	rawText, err := b.handleSend(context.Background(), scope, model.AppSendRequest{
		AppID:      "lark",
		ResourceID: b.resource.ID,
		Request: model.SendRequest{
			Format:     "amg.message.v1",
			Target:     b.resource.ID,
			Title:      "纯文本标题",
			Content:    "正文第一行",
			RenderMode: renderModeText,
		},
	})
	if err != nil {
		t.Fatalf("proactive plain-text send failed: %v", err)
	}
	textReceipt := rawText.(outboundReceipt)
	if textReceipt.RenderMode != renderModeText || textReceipt.MessageID == "" {
		t.Fatalf("unexpected plain-text receipt: %+v", textReceipt)
	}
	last := platform.Sends()[1]
	if last.MsgType != msgTypeText || !strings.Contains(last.Content, "纯文本标题") || !strings.Contains(last.Content, "正文第一行") {
		t.Fatalf("expected plain-text message, got %+v", last)
	}

	// 4. Custom Schema 2.0 card passthrough.
	customCard := `{"schema":"2.0","header":{"title":{"tag":"plain_text","content":"Custom"}},"body":{"elements":[{"tag":"markdown","content":"**ok**"}]}}`
	if _, err := b.handleSend(context.Background(), scope, model.AppSendRequest{
		AppID:      "lark",
		ResourceID: b.resource.ID,
		Request: model.SendRequest{
			Format:  "amg.message.v1",
			Target:  b.resource.ID,
			Content: "",
			Card:    json.RawMessage(customCard),
		},
	}); err != nil {
		t.Fatalf("custom card send failed: %v", err)
	}
	if got := platform.Sends()[2]; got.MsgType != msgTypeInteractive || got.Content != customCard {
		t.Fatalf("custom card must pass through verbatim, got %+v", got)
	}
}

func TestHandleSendReplyModeCardThreadAndReplay(t *testing.T) {
	platform := fakelark.New(t)
	app := newFakeApp()
	b := newThreadBridge(t, platform, app)
	scope := newFakeToolCall(app, "sess_worker")
	recorder := &replyRecorder{}
	scope.recorder = recorder

	// 1. Reply mode renders card_spec into Schema 2.0 card and records verified receipt.
	raw, err := b.handleSend(context.Background(), scope, model.AppSendRequest{
		AppID:      "lark",
		ResourceID: b.resource.ID,
		Request: model.SendRequest{
			Format:         "amg.message.v1",
			Target:         b.resource.ID,
			CardSpec:       json.RawMessage(`{"title":"任务回复","summary":"已完成全部两步。","status":"done"}`),
			Mode:           sendModeReply,
			ReplyToEventID: "evt_inbound_card_1",
		},
	})
	if err != nil {
		t.Fatalf("reply card send failed: %v", err)
	}
	receipt := raw.(outboundReceipt)
	if !receipt.Delivered || receipt.Mode != sendModeReply || receipt.RenderMode != renderModeCard || !receipt.Verified || receipt.ConversationID != fakeDirectChatID || receipt.ReplyToEventID != "evt_inbound_card_1" {
		t.Fatalf("unexpected reply card receipt: %+v", receipt)
	}
	if len(recorder.replies) != 1 || recorder.replies[0].InboundEventID != "evt_inbound_card_1" || recorder.replies[0].MessageID != receipt.MessageID {
		t.Fatalf("expected verified reply recording, got %+v", recorder.replies)
	}
	s := platform.Sends()[0]
	if s.Kind != "create" || s.ReceiveType != receiveIDTypeChat || s.ReceiveID != fakeDirectChatID || s.MsgType != msgTypeInteractive {
		t.Fatalf("unexpected reply send on platform: %+v", s)
	}

	// 2. Reply in thread uses Im.Message.Reply with ReplyInThread(true) and returns thread_id.
	platform.SetMessageChat("om_inbound_msg_2", fakeDirectChatID)
	scope.preparePlan = &model.BotChannelReplyPlan{
		AppID:            "lark",
		ResourceID:       b.resource.ID,
		InboundEventID:   "evt_inbound_thread_2",
		InboundMessageID: "om_inbound_msg_2",
		ConversationID:   fakeDirectChatID,
		IdempotencyKey:   "channel-reply-thread-2",
	}
	rawThread, err := b.handleSend(context.Background(), scope, model.AppSendRequest{
		AppID:      "lark",
		ResourceID: b.resource.ID,
		Request: model.SendRequest{
			Format:         "amg.message.v1",
			Target:         b.resource.ID,
			CardSpec:       json.RawMessage(`{"summary":"线程卡片回复"}`),
			ReplyToEventID: "evt_inbound_thread_2",
			ReplyInThread:  true,
		},
	})
	if err != nil {
		t.Fatalf("reply in thread failed: %v", err)
	}
	threadReceipt := rawThread.(outboundReceipt)
	if !threadReceipt.Verified || threadReceipt.ThreadID == "" || threadReceipt.MessageID == "" {
		t.Fatalf("expected thread reply verification and thread_id, got %+v", threadReceipt)
	}
	sThread := platform.Sends()[1]
	if sThread.Kind != "reply" || sThread.MessageID != "om_inbound_msg_2" || !sThread.InThread || sThread.MsgType != msgTypeInteractive {
		t.Fatalf("expected threaded interactive reply, got %+v", sThread)
	}

	// 3. Replay returns existing message without sending again.
	scope.preparePlan = &model.BotChannelReplyPlan{
		AppID:          "lark",
		ResourceID:     b.resource.ID,
		InboundEventID: "evt_inbound_replayed",
		ConversationID: fakeDirectChatID,
		IdempotencyKey: "channel-reply-replayed",
		Replay:         true,
		MessageID:      "om_replayed_1",
	}
	rawReplay, err := b.handleSend(context.Background(), scope, model.AppSendRequest{
		AppID:      "lark",
		ResourceID: b.resource.ID,
		Request: model.SendRequest{
			Format:         "amg.message.v1",
			Target:         b.resource.ID,
			CardSpec:       json.RawMessage(`{"summary":"retry wording"}`),
			ReplyToEventID: "evt_inbound_replayed",
		},
	})
	if err != nil {
		t.Fatalf("replay failed: %v", err)
	}
	replayReceipt := rawReplay.(outboundReceipt)
	if !replayReceipt.Replay || !replayReceipt.Verified || replayReceipt.MessageID != "om_replayed_1" {
		t.Fatalf("unexpected replay receipt: %+v", replayReceipt)
	}
	if len(platform.Sends()) != 2 {
		t.Fatalf("replay must not touch platform, got %d sends", len(platform.Sends()))
	}
}

func TestHandleSendRefusalsAndAbandonmentBoundaries(t *testing.T) {
	platform := fakelark.New(t)
	app := newFakeApp()
	b := newThreadBridge(t, platform, app)
	scope := newFakeToolCall(app, "sess_worker")

	// Reject customer-group resource or unknown resource.
	if _, err := b.handleSend(context.Background(), scope, model.AppSendRequest{
		AppID:      "lark",
		ResourceID: "feishu_grp_unauthorized",
		Request: model.SendRequest{
			Format:  "amg.message.v1",
			Target:  "feishu_grp_unauthorized",
			Content: "forbidden",
		},
	}); !errors.Is(err, model.ErrForbidden) {
		t.Fatalf("expected ErrForbidden for non-owner-DM resource, got %v", err)
	}

	// Reject Schema 1.0 custom card.
	if _, err := b.handleSend(context.Background(), scope, model.AppSendRequest{
		AppID:      "lark",
		ResourceID: b.resource.ID,
		Request: model.SendRequest{
			Format:  "amg.message.v1",
			Target:  b.resource.ID,
			Content: "",
			Card:    json.RawMessage(`{"elements":[]}`),
		},
	}); err == nil || !strings.Contains(err.Error(), "Schema 2.0") {
		t.Fatalf("expected Schema 2.0 rejection, got %v", err)
	}

	// Business refusal in reply mode abandons the claim; 500 does NOT abandon.
	platform.SetSendMode(fakelark.SendBusinessRefusal)
	if _, err := b.handleSend(context.Background(), scope, model.AppSendRequest{
		AppID:      "lark",
		ResourceID: b.resource.ID,
		Request: model.SendRequest{
			Format:         "amg.message.v1",
			Target:         b.resource.ID,
			CardSpec:       json.RawMessage(`{"summary":"will be refused"}`),
			ReplyToEventID: "evt_refused_1",
		},
	}); err == nil {
		t.Fatal("expected refusal error")
	}
	if ab := scope.abandonments(); len(ab) != 1 || ab[0].InboundEventID != "evt_refused_1" {
		t.Fatalf("business refusal must abandon reply claim, got %+v", ab)
	}

	platform.SetSendMode(fakelark.SendServerError)
	if _, err := b.handleSend(context.Background(), scope, model.AppSendRequest{
		AppID:      "lark",
		ResourceID: b.resource.ID,
		Request: model.SendRequest{
			Format:         "amg.message.v1",
			Target:         b.resource.ID,
			CardSpec:       json.RawMessage(`{"summary":"unknown outcome"}`),
			ReplyToEventID: "evt_500_1",
		},
	}); err == nil {
		t.Fatal("expected 500 error")
	}
	if ab := scope.abandonments(); len(ab) != 1 {
		t.Fatalf("500 must NOT abandon reply claim, got %+v", ab)
	}
	if len(platform.Sends()) != 2 {
		t.Fatalf("expected exactly 2 platform attempts (refusal + 500), got %+v", platform.Sends())
	}
}

func TestHandleSendUpdateCardViaPatchAndBoundaries(t *testing.T) {
	platform := fakelark.New(t)
	app := newFakeApp()
	b := newThreadBridge(t, platform, app)
	scope := newFakeToolCall(app, "sess_worker")

	// 1. Custom Schema 2.0 card update (e.g., locking resolved decision buttons) without content.
	lockedCard := `{"schema":"2.0","header":{"template":"green","title":{"tag":"plain_text","content":"已处理决策"}},"body":{"elements":[{"tag":"markdown","content":"**状态**：resolved"},{"tag":"button","text":{"tag":"plain_text","content":"已确认"},"disabled":true}]}}`
	raw, err := b.handleSend(context.Background(), scope, model.AppSendRequest{
		AppID:      "lark",
		ResourceID: b.resource.ID,
		Request: model.SendRequest{
			Format:    "amg.message.v1",
			Target:    b.resource.ID,
			Mode:      sendModeUpdate,
			MessageID: "om_decision_card_1",
			Card:      json.RawMessage(lockedCard),
		},
	})
	if err != nil {
		t.Fatalf("update custom card failed: %v", err)
	}
	receipt, ok := raw.(outboundReceipt)
	if !ok {
		t.Fatalf("expected outboundReceipt, got %T", raw)
	}
	if !receipt.Delivered || receipt.Mode != sendModeUpdate || receipt.RenderMode != renderModeCard || receipt.MessageID != "om_decision_card_1" || receipt.Verified {
		t.Fatalf("unexpected update receipt: %+v", receipt)
	}
	if len(platform.Sends()) != 0 {
		t.Fatalf("update mode must not call Message.Create/Reply, got %+v", platform.Sends())
	}
	patches := platform.Patches()
	if len(patches) != 1 || patches[0].MessageID != "om_decision_card_1" || patches[0].Content != lockedCard {
		t.Fatalf("unexpected platform patch: %+v", patches)
	}

	// 2. Omitted mode with message_id + card_spec compiles Schema 2.0 card and patches.
	rawSpec, err := b.handleSend(context.Background(), scope, model.AppSendRequest{
		AppID:      "lark",
		ResourceID: b.resource.ID,
		Request: model.SendRequest{
			Format:    "amg.message.v1",
			Target:    b.resource.ID,
			MessageID: "om_decision_card_2",
			CardSpec:  json.RawMessage(`{"title":"交接状态更新","resolved":"已处理，按钮已锁定","revision":"18:30"}`),
		},
	})
	if err != nil {
		t.Fatalf("update card_spec failed: %v", err)
	}
	specReceipt := rawSpec.(outboundReceipt)
	if specReceipt.Mode != sendModeUpdate || specReceipt.MessageID != "om_decision_card_2" || specReceipt.Verified {
		t.Fatalf("unexpected card_spec update receipt: %+v", specReceipt)
	}
	patches = platform.Patches()
	if len(patches) != 2 || patches[1].MessageID != "om_decision_card_2" {
		t.Fatalf("expected 2 patches, got %+v", patches)
	}
	var patchedCard map[string]any
	if err := json.Unmarshal([]byte(patches[1].Content), &patchedCard); err != nil || patchedCard["schema"] != "2.0" {
		t.Fatalf("expected valid Schema 2.0 patched card, got %q (%v)", patches[1].Content, err)
	}
	if patchedCard["header"].(map[string]any)["template"] != "grey" {
		t.Fatalf("expected grey resolved header on patched card, got %+v", patchedCard["header"])
	}

	// 3. Invalid update inputs must fail before any platform PATCH.
	for _, tc := range []struct {
		name string
		req  model.AppSendRequest
	}{
		{
			name: "update with flat content only rejected",
			req: model.AppSendRequest{
				AppID:      "lark",
				ResourceID: b.resource.ID,
				Request:    model.SendRequest{Format: "amg.message.v1", Target: b.resource.ID, Mode: sendModeUpdate, MessageID: "om_1", Title: "T", Content: "plain markdown"},
			},
		},
		{
			name: "non-owner-dm resource",
			req: model.AppSendRequest{
				AppID:      "lark",
				ResourceID: "feishu_grp_unauthorized",
				Request:    model.SendRequest{Format: "amg.message.v1", Target: "feishu_grp_unauthorized", Mode: sendModeUpdate, MessageID: "om_1", Card: json.RawMessage(lockedCard)},
			},
		},
		{
			name: "missing message_id",
			req: model.AppSendRequest{
				AppID:      "lark",
				ResourceID: b.resource.ID,
				Request:    model.SendRequest{Format: "amg.message.v1", Target: b.resource.ID, Mode: sendModeUpdate, Card: json.RawMessage(lockedCard)},
			},
		},
		{
			name: "invalid message_id with path traversal",
			req: model.AppSendRequest{
				AppID:      "lark",
				ResourceID: b.resource.ID,
				Request:    model.SendRequest{Format: "amg.message.v1", Target: b.resource.ID, Mode: sendModeUpdate, MessageID: "../chats/oc_1", Card: json.RawMessage(lockedCard)},
			},
		},
		{
			name: "render_mode text in update mode",
			req: model.AppSendRequest{
				AppID:      "lark",
				ResourceID: b.resource.ID,
				Request:    model.SendRequest{Format: "amg.message.v1", Target: b.resource.ID, Mode: sendModeUpdate, MessageID: "om_1", RenderMode: renderModeText, Content: "plain"},
			},
		},
		{
			name: "Schema 1.0 card rejected",
			req: model.AppSendRequest{
				AppID:      "lark",
				ResourceID: b.resource.ID,
				Request:    model.SendRequest{Format: "amg.message.v1", Target: b.resource.ID, Mode: sendModeUpdate, MessageID: "om_1", Card: json.RawMessage(`{"elements":[]}`)},
			},
		},
		{
			name: "reply_to_event_id combined with update",
			req: model.AppSendRequest{
				AppID:      "lark",
				ResourceID: b.resource.ID,
				Request:    model.SendRequest{Format: "amg.message.v1", Target: b.resource.ID, Mode: sendModeUpdate, MessageID: "om_1", ReplyToEventID: "evt_1", Card: json.RawMessage(lockedCard)},
			},
		},
	} {
		if _, err := b.handleSend(context.Background(), scope, tc.req); err == nil {
			t.Fatalf("%s: expected rejection, got nil", tc.name)
		}
	}
	if len(platform.Patches()) != 2 {
		t.Fatalf("rejected updates must not call platform PATCH, got %+v", platform.Patches())
	}

	// 4. Platform refusal and 500 surface explicit errors.
	platform.SetSendMode(fakelark.SendBusinessRefusal)
	if _, err := b.handleSend(context.Background(), scope, model.AppSendRequest{
		AppID:      "lark",
		ResourceID: b.resource.ID,
		Request:    model.SendRequest{Format: "amg.message.v1", Target: b.resource.ID, Mode: sendModeUpdate, MessageID: "om_refused", Card: json.RawMessage(lockedCard)},
	}); err == nil || !strings.Contains(err.Error(), "refused") {
		t.Fatalf("expected patch business refusal error, got %v", err)
	}

	platform.SetSendMode(fakelark.SendServerError)
	if _, err := b.handleSend(context.Background(), scope, model.AppSendRequest{
		AppID:      "lark",
		ResourceID: b.resource.ID,
		Request:    model.SendRequest{Format: "amg.message.v1", Target: b.resource.ID, Mode: sendModeUpdate, MessageID: "om_500", Card: json.RawMessage(lockedCard)},
	}); err == nil || !strings.Contains(err.Error(), "500") {
		t.Fatalf("expected patch 500 error, got %v", err)
	}
}
