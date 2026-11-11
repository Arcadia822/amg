package channels_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/arcadia/amg/examples/plugins/channels/internal/fakelark"
	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/pkg/model"
)

func TestFeishuResourceOwnerIntakeAndWorkerIsolation(t *testing.T) {
	for _, terminal := range []string{"end", "cancel"} {
		t.Run(terminal, func(t *testing.T) {
			e := newEnv(t)
			ctx := context.Background()
			management := model.WithAccessContext(ctx, model.AccessContext{Management: true})
			if err := e.registry.SetEnabled(ctx, channelAppID, false); err != nil {
				t.Fatal(err)
			}
			e.vault.put(channelAppID, "owner_open_id", model.VaultKindSetting, "ou_human_owner")
			botLookups := e.fake.BotInfoCalls()
			if err := e.registry.SetEnabled(ctx, channelAppID, true); err != nil {
				t.Fatal(err)
			}
			waitFor(t, "the configured Feishu process to activate", func() bool {
				return e.fake.BotInfoCalls() > botLookups
			})

			resource := ownerJourneyResource(t, e)
			if resource.OwnerID != "" || resource.BindingMode != "explicit-owner" {
				t.Fatalf("a discovered concrete instance must start unbound: %+v", resource)
			}
			toolFound := false
			for _, tool := range e.registry.AppTools() {
				if tool.Name == "lark_thread_open" {
					toolFound = tool.App == channelAppID && tool.ResourceID == resource.ID
				}
			}
			if !toolFound {
				t.Fatal("the official SDK must expose the discovered instance on its thread tool")
			}

			const ownerID = "agent_hornet_owner_journey"
			settings := model.AgentSettings{Runtime: runtimeID, Harness: channelHarness, Workspace: channelWorkspace, Args: []string{"--owner-journey"}}
			if err := e.svc.PutAgent(ctx, model.Subscriber{ID: ownerID, Title: "Hornet"}, settings); err != nil {
				t.Fatal(err)
			}
			foreign := e.listener(t)
			bound, err := e.svc.BindAppResource(management, channelAppID, resource.ID, ownerID)
			if err != nil || bound.OwnerID != ownerID {
				t.Fatalf("bind discovered instance: %+v, %v", bound, err)
			}
			if again, err := e.svc.BindAppResource(management, channelAppID, resource.ID, ownerID); err != nil || again.OwnerID != ownerID {
				t.Fatalf("same binding must converge: %+v, %v", again, err)
			}
			if got := ownerJourneyResource(t, e); got.ID != resource.ID || got.OwnerID != ownerID {
				t.Fatalf("discovery must project canonical ownership: %+v", got)
			}
			if _, err := e.svc.CreateSubscription(management, model.Subscription{
				App: channelAppID, ResourceID: resource.ID, Mode: model.SubscriptionModeNewSession,
				OwnerID: ownerID, Enabled: true,
				Filters: []model.Condition{{Path: "type", Op: "in", Value: json.RawMessage(`["message.received","message.mention","thread.reply"]`)}},
				NewSessionSetup: &model.NewSessionSetup{Instruction: "handle the owned Feishu intake"},
			}); err != nil {
				t.Fatalf("provision owner intake: %v", err)
			}
			changed := settings
			changed.Workspace = "/tmp/owner-settings-after-provisioning"
			changed.Args = []string{"--changed-after-provisioning"}
			if err := e.svc.PutAgent(ctx, model.Subscriber{ID: ownerID, Title: "Hornet"}, changed); err != nil {
				t.Fatal(err)
			}

			root := fakelark.Message{MessageID: "om_owned_root", ChatID: "oc_owner_intake", ChatType: "group", SenderID: "ou_alice", Text: "A new request without a worker thread"}
			acks := len(e.fake.Acks())
			waitFor(t, "the Feishu connection to accept owner intake", func() bool { return e.fake.PushMessage(root) == nil })
			e.awaitAck(t, acks)
			trigger := e.waitTrigger(t, ownerID, func(tr model.Trigger) bool { return tr.Status == core.TriggerStatusStarted })
			requests := e.runtimes.creationRequests()
			if len(requests) != 1 {
				t.Fatalf("one unscoped message must create one Runtime request, got %d", len(requests))
			}
			req := requests[0]
			if req.Runtime != runtimeID || req.Harness != channelHarness || req.Workspace != settings.Workspace || req.Instruction != "handle the owned Feishu intake" || len(req.Args) != 1 || req.Args[0] != settings.Args[0] {
				t.Fatalf("Runtime must receive the authorized frozen setup: %+v", req)
			}
			if req.GatewayURL != gatewayURL || req.TriggerID != trigger.ID || req.Event.ID != trigger.EventID || trigger.SessionID != e.runtimes.sessionFor(req.RequestID) || trigger.SessionID == "" {
				t.Fatalf("Runtime request and authoritative registration must reference the admitted event: %+v %+v", req, trigger)
			}
			rootDetail := e.detail(t, trigger.SessionID, trigger.EventID)
			if rootDetail.Event.ResourceID != resource.ID || rootDetail.Event.Type != "message.received" || decodeData(t, rootDetail).MessageID != root.MessageID {
				t.Fatalf("Runtime must read the original attributed intake: %+v", rootDetail.Event)
			}
			ownerJourneyAbsent(t, e, foreign, rootDetail.Event.ID)

			acks = len(e.fake.Acks())
			e.pushMessage(t, root)
			e.awaitAck(t, acks)
			if got := ownerJourneyRetained(t, e, trigger.SessionID); len(got) != 1 || got[0].ID != rootDetail.Event.ID {
				t.Fatalf("redelivery must retain the original message exactly once: %+v", got)
			}
			if got := len(e.runtimes.creationRequests()); got != 1 {
				t.Fatalf("redelivery launched again: %d", got)
			}
			if err := e.registry.SetEnabled(ctx, channelAppID, false); err != nil {
				t.Fatal(err)
			}
			botLookups = e.fake.BotInfoCalls()
			if err := e.registry.SetEnabled(ctx, channelAppID, true); err != nil {
				t.Fatal(err)
			}
			waitFor(t, "the reopened Feishu process to activate", func() bool {
				return e.fake.BotInfoCalls() > botLookups
			})
			if got := ownerJourneyResource(t, e); got.ID != resource.ID || got.OwnerID != ownerID {
				t.Fatalf("the same concrete Feishu process must reopen its stable binding: %+v", got)
			}
			acks = len(e.fake.Acks())
			waitFor(t, "the reopened Feishu connection to accept redelivery", func() bool { return e.fake.PushMessage(root) == nil })
			e.awaitAck(t, acks)
			if got := ownerJourneyRetained(t, e, trigger.SessionID); len(got) != 1 || got[0].ID != rootDetail.Event.ID || len(e.runtimes.creationRequests()) != 1 {
				t.Fatalf("Feishu reconnect must retain and deduplicate the original intake: %+v", got)
			}

			worker, err := e.svc.RegisterSession(ctx, model.Subscriber{ID: "sess_owned_worker", OwnerID: ownerID, Harness: channelHarness, Workspace: "/tmp/another-owner-workspace"})
			if err != nil {
				t.Fatal(err)
			}
			beforeTokens, beforeSends, beforePatches := e.fake.TokenCalls(), len(e.fake.Sends()), len(e.fake.Patches())
			if _, err := e.tools.Call(ctx, foreign, "lark_thread_open", json.RawMessage(`{"content":"foreign attempt"}`)); !errors.Is(err, core.ErrForbidden) {
				t.Fatalf("foreign owner must fail at the resource boundary: %v", err)
			}
			if e.fake.TokenCalls() != beforeTokens || len(e.fake.Sends()) != beforeSends || len(e.fake.Patches()) != beforePatches {
				t.Fatal("a foreign tool call reached the fake platform")
			}
			raw, err := e.tools.Call(ctx, worker.ID, "lark_thread_open", json.RawMessage(`{"content":"Worker question","title":"Scoped worker"}`))
			if err != nil {
				t.Fatalf("same owner in another workspace must open a worker thread: %v", err)
			}
			encoded, err := json.Marshal(raw)
			if err != nil {
				t.Fatal(err)
			}
			var lane struct {
				LaneID string `json:"lane_id"`
				ThreadID string `json:"thread_id"`
				Channel string `json:"channel"`
				RootMessageID string `json:"root_message_id"`
				ThreadMessageID string `json:"thread_message_id"`
			}
			if err := json.Unmarshal(encoded, &lane); err != nil || lane.LaneID == "" || lane.ThreadID == "" || lane.Channel == "" {
				t.Fatalf("thread tool must return the platform thread: %s, %v", encoded, err)
			}
			subs, err := e.svc.Subscriptions(e.accessContext(worker.ID), worker.ID)
			if err != nil {
				t.Fatal(err)
			}
			var claim model.Subscription
			for _, sub := range subs {
				if sub.App == channelAppID && sub.Channel == lane.Channel {
					claim = sub
				}
			}
			if claim.ID == "" || claim.ResourceID != resource.ID || !claim.SessionScoped || claim.OwnerID != worker.ID || claim.CreatedByApp != channelAppID {
				t.Fatalf("thread must create an exact App-owned session claim: %+v", claim)
			}
			if _, err := e.svc.CreateSubscription(e.accessContext(trigger.SessionID), model.Subscription{
				App: channelAppID, ResourceID: resource.ID, Channel: lane.Channel, Mode: model.SubscriptionModeInSession, CreatedBySessionID: trigger.SessionID, Enabled: true,
			}); err != nil {
				t.Fatalf("same-owner broad observer setup: %v", err)
			}
			reply := fakelark.Message{MessageID: "om_owned_worker_reply", ChatID: "oc_fake_chat", ChatType: "p2p", ThreadID: lane.ThreadID, RootID: lane.RootMessageID, ParentID: lane.ThreadMessageID, SenderID: "ou_human_owner", Text: "Only this worker may read the answer"}
			acks = len(e.fake.Acks())
			e.pushMessage(t, reply)
			e.awaitAck(t, acks)
			replyDetail := e.waitEventForMessage(t, worker.ID, reply.MessageID)
			if replyDetail.Event.Channel != lane.Channel || replyDetail.Event.ResourceID != resource.ID {
				t.Fatalf("worker reply attribution changed: %+v", replyDetail.Event)
			}
			ownerJourneyAbsent(t, e, trigger.SessionID, replyDetail.Event.ID)
			ownerJourneyAbsent(t, e, foreign, replyDetail.Event.ID)
			if len(e.runtimes.creationRequests()) != 1 || len(e.triggers(t, ownerID)) != 1 {
				t.Fatal("an exact worker reply launched the owner intake rule")
			}

			if terminal == "end" {
				if err := e.svc.EndSession(e.accessContext(worker.ID), worker.ID); err != nil {
					t.Fatal(err)
				}
			} else if err := e.svc.CancelSubscription(e.accessContext(worker.ID), claim.ID); err != nil {
				t.Fatal(err)
			}
			late := reply
			late.MessageID, late.Text = "om_owned_late_reply", "The worker already stopped listening"
			acks = len(e.fake.Acks())
			e.pushMessage(t, late)
			e.awaitAck(t, acks)
			workerHistory := ownerJourneyRetained(t, e, worker.ID)
			var lateID string
			for _, row := range workerHistory {
				detail := e.detail(t, worker.ID, row.ID)
				if decodeData(t, detail).MessageID == late.MessageID {
					lateID = row.ID
				}
			}
			if lateID == "" {
				t.Fatal("a late worker reply must still be centrally retained")
			}
			for _, row := range e.events(t, worker.ID) {
				if row.ID == lateID {
					t.Fatal("a terminal worker claim must not deliver a late reply")
				}
			}
			ownerJourneyAbsent(t, e, trigger.SessionID, lateID)
			if len(e.runtimes.creationRequests()) != 1 || len(e.triggers(t, ownerID)) != 1 {
				t.Fatal("terminal worker scope fell through to owner Runtime intake")
			}

			if err := e.svc.EndSession(e.accessContext(trigger.SessionID), trigger.SessionID); err != nil {
				t.Fatal(err)
			}
			replacement, err := e.svc.RegisterSession(ctx, model.Subscriber{ID: "sess_owner_replacement", OwnerID: ownerID, Harness: channelHarness, Workspace: "/tmp/replacement-owner-workspace"})
			if err != nil {
				t.Fatal(err)
			}
			retained := ownerJourneyRetained(t, e, replacement.ID)
			if len(retained) != 1 || retained[0].ID != rootDetail.Event.ID {
				t.Fatalf("replacement must recover owner intake without worker history: %+v", retained)
			}
			if got := e.detail(t, replacement.ID, rootDetail.Event.ID); decodeData(t, got).MessageID != root.MessageID {
				t.Fatal("replacement did not recover the original payload")
			}
			ownerJourneyAbsent(t, e, replacement.ID, replyDetail.Event.ID)
			ownerJourneyAbsent(t, e, replacement.ID, lateID)
			if _, err := e.svc.CreateSubscription(e.accessContext(replacement.ID), model.Subscription{
				App: channelAppID, ResourceID: resource.ID, Mode: model.SubscriptionModeInSession, CreatedBySessionID: replacement.ID, Enabled: true,
			}); err != nil {
				t.Fatalf("replacement may explicitly resume owner intake: %v", err)
			}
			acks = len(e.fake.Acks())
			e.pushMessage(t, root)
			e.awaitAck(t, acks)
			if got := ownerJourneyRetained(t, e, replacement.ID); len(got) != 1 || got[0].ID != rootDetail.Event.ID || len(e.runtimes.creationRequests()) != 1 {
				t.Fatalf("replacement and redelivery must preserve the original intake: %+v", got)
			}
		})
	}
}

func ownerJourneyResource(t *testing.T, e *env) model.AppResource {
	t.Helper()
	apps, err := e.svc.CatalogApps(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, app := range apps {
		if app.ID == channelAppID {
			if len(app.Resources) != 1 || app.Resources[0].ID == "" || !app.RetainedHistory {
				t.Fatalf("the real SDK must discover one retained concrete Feishu resource: %+v", app)
			}
			return app.Resources[0]
		}
	}
	t.Fatal("the installed Feishu App is absent from discovery")
	return model.AppResource{}
}

func ownerJourneyRetained(t *testing.T, e *env, sessionID string) []model.EventRow {
	t.Helper()
	page, err := e.svc.EventsRetained(e.accessContext(sessionID), sessionID, channelAppID, "", 100)
	if err != nil {
		t.Fatalf("read retained Feishu history for %s: %v", sessionID, err)
	}
	return page.Events
}

func ownerJourneyAbsent(t *testing.T, e *env, sessionID, eventID string) {
	t.Helper()
	for _, row := range e.events(t, sessionID) {
		if row.ID == eventID {
			t.Fatalf("session %s received private event %s", sessionID, eventID)
		}
	}
	for _, row := range ownerJourneyRetained(t, e, sessionID) {
		if row.ID == eventID {
			t.Fatalf("session %s retained-read private event %s", sessionID, eventID)
		}
	}
	if _, err := e.svc.Detail(e.accessContext(sessionID), sessionID, eventID, false); !errors.Is(err, core.ErrForbidden) && !errors.Is(err, core.ErrNotFound) {
		t.Fatalf("session %s must not read private detail %s: %v", sessionID, eventID, err)
	}
}
