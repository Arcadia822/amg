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

func TestCustomerGroupFeedbackAndAnnouncementEndToEnd(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	management := model.WithAccessContext(ctx, model.AccessContext{Management: true})

	seedsJSON, err := json.Marshal([]map[string]any{
		{
			"chat_id":              "oc_cust_a",
			"name":                 "Customer A",
			"owner_id":             "agent_cust_a",
			"feedback_consent":     true,
			"announcement_consent": true,
			"hornet_owner_id":      "agent_hornet_main",
			"bounds": map[string]any{
				"wake_window_seconds": 1,
			},
		},
		{
			"chat_id":              "oc_cust_b",
			"name":                 "Customer B",
			"owner_id":             "agent_cust_b",
			"feedback_consent":     true,
			"announcement_consent": false,
			"hornet_owner_id":      "agent_hornet_main",
			"bounds": map[string]any{
				"wake_window_seconds": 1,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := e.registry.SetEnabled(ctx, channelAppID, false); err != nil {
		t.Fatal(err)
	}
	e.vault.put(channelAppID, "owner_open_id", model.VaultKindSetting, "ou_human_owner")
	e.vault.put(channelAppID, "customer_groups", model.VaultKindSetting, string(seedsJSON))
	e.vault.put(channelAppID, "customer_group_opt_in_only", model.VaultKindSetting, "true")
	if err := e.registry.SetEnabled(ctx, channelAppID, true); err != nil {
		t.Fatal(err)
	}
	if err := e.fake.WaitForConnection(waitBudget); err != nil {
		t.Fatalf("lark reconnect: %v", err)
	}

	// Discover parent bot resource + two child group resources.
	apps, err := e.svc.CatalogApps(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var larkApp model.App
	for _, a := range apps {
		if a.ID == channelAppID {
			larkApp = a
			break
		}
	}
	if len(larkApp.Resources) != 3 {
		t.Fatalf("expected parent + 2 group resources, got %+v", larkApp.Resources)
	}
	var parentRes, resA, resB model.AppResource
	for _, r := range larkApp.Resources {
		switch {
		case strings.Contains(r.Name, "Customer A"):
			resA = r
		case strings.Contains(r.Name, "Customer B"):
			resB = r
		default:
			parentRes = r
		}
	}
	if parentRes.ID == "" || resA.ID == "" || resB.ID == "" {
		t.Fatalf("missing expected resources: parent=%+v A=%+v B=%+v", parentRes, resA, resB)
	}

	// Register dedicated group owners and Hornet escalation target.
	const ownerA = "agent_cust_a"
	const ownerB = "agent_cust_b"
	const hornetID = "agent_hornet_main"
	for _, id := range []string{ownerA, ownerB, hornetID} {
		if err := e.svc.PutAgent(ctx, model.Subscriber{ID: id, Title: id}, model.AgentSettings{
			Runtime:   runtimeID,
			Harness:   channelHarness,
			Workspace: "/tmp/" + id,
		}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := e.svc.CreateSubscription(management, model.Subscription{
		App:             "task",
		OwnerID:         hornetID,
		Mode:            model.SubscriptionModeNewSession,
		Enabled:         true,
		NewSessionSetup: &model.NewSessionSetup{Runtime: runtimeID, Instruction: "handle escalated customer cases"},
	}); err != nil {
		t.Fatalf("create hornet task subscription: %v", err)
	}

	// Unlisted and unbound groups must fail closed before storage and emit no reactions.
	acks := len(e.fake.Acks())
	e.pushMessage(t, fakelark.Message{MessageID: "om_unlisted_e2e", ChatID: "oc_unlisted", ChatType: "group", SenderID: "ou_x", Text: "stray"})
	e.awaitAck(t, acks)
	acks = len(e.fake.Acks())
	e.pushMessage(t, fakelark.Message{MessageID: "om_unbound_e2e", ChatID: "oc_cust_a", ChatType: "group", SenderID: "ou_a1", Text: "before arm"})
	e.awaitAck(t, acks)

	foreign := e.listener(t)
	if got := e.events(t, foreign); len(got) != 0 {
		t.Fatalf("unlisted/unbound customer groups must never store events, got %+v", got)
	}
	if got := len(e.fake.Reactions("om_unlisted_e2e")) + len(e.fake.Reactions("om_unbound_e2e")); got != 0 {
		t.Fatalf("unlisted/unbound customer groups must emit no reactions, got %d", got)
	}

	// Bind group resources in Core, then verify and arm via trusted management surface.
	if _, err := e.svc.BindAppResource(management, channelAppID, resA.ID, ownerA); err != nil {
		t.Fatalf("bind resA: %v", err)
	}
	if _, err := e.svc.BindAppResource(management, channelAppID, resB.ID, ownerB); err != nil {
		t.Fatalf("bind resB: %v", err)
	}
	// Non-management caller must be refused.
	if _, err := e.registry.ManageApp(e.accessContext(foreign), channelAppID, "group.arm", json.RawMessage(`{"chat_id":"oc_cust_a"}`)); !errors.Is(err, model.ErrForbidden) {
		t.Fatalf("session caller must be refused ManageApp, got %v", err)
	}
	for _, chatID := range []string{"oc_cust_a", "oc_cust_b"} {
		payload, _ := json.Marshal(map[string]string{"chat_id": chatID})
		if _, err := e.registry.ManageApp(management, channelAppID, "group.verify", payload); err != nil {
			t.Fatalf("group.verify %s: %v", chatID, err)
		}
		if _, err := e.registry.ManageApp(management, channelAppID, "group.arm", payload); err != nil {
			t.Fatalf("group.arm %s: %v", chatID, err)
		}
	}

	// One-shot bootstrap subscription per group (Once=true, 1s window) -> single active actor per group.
	for _, grp := range []struct {
		resID, ownerID, chatID string
	}{
		{resA.ID, ownerA, "oc_cust_a"},
		{resB.ID, ownerB, "oc_cust_b"},
	} {
		chatCond, _ := json.Marshal(grp.chatID)
		if _, err := e.svc.CreateSubscription(management, model.Subscription{
			App:             channelAppID,
			ResourceID:      grp.resID,
			OwnerID:         grp.ownerID,
			Mode:            model.SubscriptionModeNewSession,
			Enabled:         true,
			Once:            true,
			DeliveryPolicy: &model.DeliveryPolicy{WindowSeconds: 1},
			Filters: []model.Condition{
				{Path: "type", Op: "in", Value: json.RawMessage(`["message.received","message.mention","thread.reply"]`)},
				{Path: "data.chat_type", Op: "eq", Value: json.RawMessage(`"group"`)},
				{Path: "data.sender_type", Op: "eq", Value: json.RawMessage(`"user"`)},
				{Path: "data.chat_id", Op: "eq", Value: chatCond},
			},
			NewSessionSetup: &model.NewSessionSetup{Runtime: runtimeID, Instruction: "observe customer group " + grp.chatID},
		}); err != nil {
			t.Fatalf("create bootstrap sub for %s: %v", grp.chatID, err)
		}
	}

	// Push 3 concurrent messages across 2 topics in Group A, and 1 message in Group B.
	for _, m := range []fakelark.Message{
		{MessageID: "om_a_1", ChatID: "oc_cust_a", ChatType: "group", SenderID: "ou_a1", Text: "How do I configure SSO?"},
		{MessageID: "om_a_2", ChatID: "oc_cust_a", ChatType: "group", ThreadID: "omt_topic_2", RootID: "om_a_root2", SenderID: "ou_a2", Text: "Bug with Bearer sk-secret1234567890"},
		{MessageID: "om_a_3", ChatID: "oc_cust_a", ChatType: "group", SenderID: "ou_a1", Text: "Thanks!"},
		{MessageID: "om_b_1", ChatID: "oc_cust_b", ChatType: "group", SenderID: "ou_b1", Text: "Group B private feedback"},
	} {
		acks = len(e.fake.Acks())
		e.pushMessage(t, m)
		e.awaitAck(t, acks)
	}

	trigA := e.waitTrigger(t, ownerA, func(tr model.Trigger) bool { return tr.Status == core.TriggerStatusStarted })
	trigB := e.waitTrigger(t, ownerB, func(tr model.Trigger) bool { return tr.Status == core.TriggerStatusStarted })
	sessA := trigA.SessionID
	sessB := trigB.SessionID

	// Exactly ONE runtime creation request per group despite 3 concurrent messages in Group A!
	reqsA := 0
	for _, req := range e.runtimes.creationRequests() {
		if req.Event.ResourceID == resA.ID {
			reqsA++
		}
	}
	if reqsA != 1 {
		t.Fatalf("expected single-flight 1 actor launch for Group A burst, got %d", reqsA)
	}

	// Passive no-reaction guarantee on intake.
	if got := len(e.fake.Reactions("om_a_1")) + len(e.fake.Reactions("om_a_2")); got != 0 {
		t.Fatalf("passive observer group must emit no intake reactions, got %d", got)
	}

	// Cross-group isolation: sessA cannot read Group B retained history, detail, or subscribe to resB, nor open owner DM.
	if _, err := e.svc.EventsRetained(model.WithAccessContext(ctx, model.AccessContext{SessionID: sessA, ResourceID: resB.ID}), sessA, channelAppID, "", 10); !errors.Is(err, core.ErrForbidden) {
		t.Fatalf("sessA must be forbidden from reading Group B retained events, got %v", err)
	}
	evB := e.waitEventForMessage(t, sessB, "om_b_1")
	if _, err := e.svc.Detail(e.accessContext(sessA), sessA, evB.Event.ID, false); !errors.Is(err, core.ErrNotFound) {
		t.Fatalf("sessA must not read Group B event detail, got %v", err)
	}
	if _, err := e.svc.CreateSubscription(model.WithAccessContext(ctx, model.AccessContext{SessionID: sessA, ResourceID: resB.ID}), model.Subscription{
		App: channelAppID, ResourceID: resB.ID, Mode: model.SubscriptionModeInSession, CreatedBySessionID: sessA, Enabled: true,
	}); !errors.Is(err, core.ErrForbidden) {
		t.Fatalf("sessA must not subscribe to Group B resource, got %v", err)
	}
	if _, err := e.tools.Call(e.accessContext(sessA), sessA, "lark_thread_open", json.RawMessage(`{"content":"dm leak"}`)); !errors.Is(err, model.ErrForbidden) {
		t.Fatalf("sessA must be forbidden from lark_thread_open, got %v", err)
	}

	// Wait until all 3 Group A events are retained and recorded in the plugin's batch store, then fetch via real tool call!
	var batchMap map[string]any
	waitFor(t, "all 3 Group A events in batch slice", func() bool {
		rawRes, callErr := e.tools.Call(e.accessContext(sessA), sessA, "lark_group_batch_fetch", json.RawMessage(`{}`))
		if callErr != nil {
			return false
		}
		b, _ := json.Marshal(rawRes)
		var m map[string]any
		_ = json.Unmarshal(b, &m)
		evs, _ := m["events"].([]any)
		if len(evs) == 3 {
			batchMap = m
			return true
		}
		return false
	})
	batchID, _ := batchMap["batch_id"].(string)
	eventsRaw := batchMap["events"].([]any)
	evID1 := eventsRaw[0].(map[string]any)["event_id"].(string)
	evID2 := eventsRaw[1].(map[string]any)["event_id"].(string)
	evID3 := eventsRaw[2].(map[string]any)["event_id"].(string)

	// Decide: Topic 1 = reply, Topic 2 = escalate, msg 3 = ignore.
	decidePayload, _ := json.Marshal(map[string]any{
		"batch_id": batchID,
		"decisions": []map[string]any{
			{
				"decision":          "reply",
				"evidence_ids":      []string{evID1},
				"topic_root_id":     "om_a_1",
				"anchor_message_id": "om_a_1",
				"reply_text":        "See SSO setup guide in docs.",
				"reason_codes":      []string{"answerable_question"},
			},
			{
				"decision":      "escalate",
				"evidence_ids":  []string{evID2},
				"topic_root_id": "omt_topic_2",
				"reason_codes":  []string{"bug_report"},
				"escalation": map[string]any{
					"escalation_key": "e2e-bug-2",
					"synopsis":       "Bug with Bearer sk-secret1234567890",
					"severity":       "high",
					"confidence":     "high",
					"requested_help": "Investigate bug",
				},
			},
			{
				"decision":     "ignore",
				"evidence_ids": []string{evID3},
				"reason_codes": []string{"pleasantry"},
			},
		},
	})
	decidedRaw, err := e.tools.Call(e.accessContext(sessA), sessA, "lark_group_batch_decide", decidePayload)
	if err != nil {
		t.Fatalf("lark_group_batch_decide: %v", err)
	}
	decidedBytes, _ := json.Marshal(decidedRaw)
	var decidedMap map[string]any
	_ = json.Unmarshal(decidedBytes, &decidedMap)
	decisionsList := decidedMap["decisions"].([]any)
	actionID := decisionsList[0].(map[string]any)["outbox_action_id"].(string)

	// Send threaded reply via lark_group_reply -> verify reply_in_thread=true and no reaction on om_a_1.
	replyArgs, _ := json.Marshal(map[string]string{"action_id": actionID})
	if _, err := e.tools.Call(e.accessContext(sessA), sessA, "lark_group_reply", replyArgs); err != nil {
		t.Fatalf("lark_group_reply: %v", err)
	}
	sends := e.fake.Sends()
	if len(sends) != 1 || sends[0].Kind != "reply" || !sends[0].InThread || sends[0].MessageID != "om_a_1" {
		t.Fatalf("expected threaded reply to om_a_1, got %+v", sends)
	}
	if len(e.fake.Reactions("om_a_1")) != 0 {
		t.Fatalf("passive group must remain reaction-free after reply")
	}

	// Escalate to Hornet and dispatch participant-scoped Task App task.
	escArgs, _ := json.Marshal(map[string]any{
		"escalation_key": "e2e-bug-2",
		"topic_root_id":  "omt_topic_2",
		"evidence_ids":   []string{evID2},
		"synopsis":       "Bug with Bearer sk-secret1234567890",
		"severity":       "high",
		"confidence":     "high",
		"requested_help": "Investigate bug",
	})
	escRaw, err := e.tools.Call(e.accessContext(sessA), sessA, "lark_group_escalate", escArgs)
	if err != nil {
		t.Fatalf("lark_group_escalate: %v", err)
	}
	escBytes, _ := json.Marshal(escRaw)
	var escResp struct {
		TaskRequest json.RawMessage `json:"task_request"`
	}
	_ = json.Unmarshal(escBytes, &escResp)
	taskRaw, err := e.tools.Call(e.accessContext(sessA), sessA, "amg_task_create", escResp.TaskRequest)
	if err != nil {
		t.Fatalf("amg_task_create from escalation: %v", err)
	}
	taskBytes, _ := json.Marshal(taskRaw)
	var taskResp struct {
		TaskID string `json:"task_id"`
	}
	_ = json.Unmarshal(taskBytes, &taskResp)
	if !strings.HasPrefix(taskResp.TaskID, "tsk") {
		t.Fatalf("expected created task id, got %s", taskBytes)
	}
	// Participant-scoped task isolation: sessB must not be able to message sessA's escalated task.
	msgArgs, _ := json.Marshal(map[string]any{"task_id": taskResp.TaskID, "content": "forged cross-group task message"})
	if _, err := e.tools.Call(e.accessContext(sessB), sessB, "amg_task_message", msgArgs); err == nil {
		t.Fatalf("sessB must not access sessA's participant-scoped escalated task")
	}

	// Stage 4 + Stage 6 end-to-end: scheduled announcement via Core scheduler -> OnSchedule -> live lark plugin!
	dueUTC := time.Now().UTC().Add(3 * time.Second)
	loc, _ := time.LoadLocation("Asia/Shanghai")
	dueLocal := dueUTC.In(loc).Format("2006-01-02T15:04:05")
	annInput, _ := json.Marshal(map[string]any{
		"plan_id":         "ann_e2e_1",
		"release_version": "v2.5.0",
		"title":           "Release v2.5.0",
		"body":            "Customer release notes v2.5.0",
		"target_chats":    []string{"oc_cust_a", "oc_cust_b"},
		"timezone":        "Asia/Shanghai",
		"scheduled_local": dueLocal,
	})
	if _, err := e.registry.ManageApp(management, channelAppID, "announcement.create", annInput); err != nil {
		t.Fatalf("announcement.create: %v", err)
	}

	// Wait for Core's scheduler to fire OnSchedule in lark and deliver to oc_cust_a ONLY (oc_cust_b lacks announcement_consent).
	waitFor(t, "scheduled announcement delivery to oc_cust_a", func() bool {
		for _, s := range e.fake.Sends() {
			if s.Kind == "create" && s.ReceiveID == "oc_cust_a" {
				return true
			}
		}
		return false
	})
	for _, s := range e.fake.Sends() {
		if s.Kind == "create" && s.ReceiveID == "oc_cust_b" {
			t.Fatalf("Group B without announcement_consent must never receive scheduled announcement: %+v", s)
		}
	}
}
