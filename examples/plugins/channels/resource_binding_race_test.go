package channels_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/arcadia/amg/examples/plugins/channels/internal/fakelark"
	"github.com/arcadia/amg/pkg/model"
)

func TestFeishuOwnershipBindingWaitsForInFlightWorkerScope(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	if err := e.registry.SetEnabled(ctx, channelAppID, false); err != nil {
		t.Fatal(err)
	}
	e.vault.put(channelAppID, "owner_open_id", model.VaultKindSetting, "ou_human_owner")
	if err := e.registry.SetEnabled(ctx, channelAppID, true); err != nil {
		t.Fatal(err)
	}
	if err := e.fake.WaitForConnection(waitBudget); err != nil {
		t.Fatalf("configured Feishu process never opened its replacement connection: %v", err)
	}
	resource := ownerJourneyResource(t, e)
	if err := e.svc.PutAgent(ctx, model.Subscriber{ID: "hornet-binding-race", Title: "Hornet"}, model.AgentSettings{Runtime: runtimeID, Harness: channelHarness, Workspace: channelWorkspace}); err != nil {
		t.Fatal(err)
	}
	worker := e.session(t, "unbound-worker-in-flight")
	started, release := e.fake.BlockMessageSends()
	t.Cleanup(release)
	type toolResult struct {
		value any
		err   error
	}
	toolDone := make(chan toolResult, 1)
	go func() {
		value, err := e.tools.Call(ctx, worker, "lark_thread_open", json.RawMessage(`{"content":"unbound worker question"}`))
		toolDone <- toolResult{value, err}
	}()
	select {
	case <-started:
	case <-time.After(waitBudget):
		t.Fatal("worker never reached the platform send boundary")
	}
	bindStarted := make(chan struct{})
	bindDone := make(chan error, 1)
	go func() {
		close(bindStarted)
		_, err := e.svc.BindAppResource(model.WithAccessContext(ctx, model.AccessContext{Management: true}), channelAppID, resource.ID, "hornet-binding-race")
		bindDone <- err
	}()
	<-bindStarted
	select {
	case err := <-bindDone:
		t.Fatalf("binding must wait until the authorized worker tool establishes its exact scope: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	release()
	var result toolResult
	select {
	case result = <-toolDone:
	case <-time.After(waitBudget):
		t.Fatal("worker tool did not finish after the platform resumed")
	}
	if result.err != nil {
		t.Fatalf("binding must not orphan an already authorized worker thread: %v", result.err)
	}
	select {
	case err := <-bindDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(waitBudget):
		t.Fatal("binding did not complete after the tool released the resource operation")
	}
	raw, err := json.Marshal(result.value)
	if err != nil {
		t.Fatal(err)
	}
	var lane struct {
		ThreadID string `json:"thread_id"`
		Channel  string `json:"channel"`
	}
	if err := json.Unmarshal(raw, &lane); err != nil || lane.ThreadID == "" {
		t.Fatalf("worker tool returned no platform thread: %s %v", raw, err)
	}
	claims, err := e.svc.Subscriptions(e.accessContext(worker), worker)
	if err != nil {
		t.Fatal(err)
	}
	claimed := false
	for _, claim := range claims {
		if claim.ResourceID == resource.ID && claim.Channel == lane.Channel && claim.SessionScoped {
			claimed = true
		}
	}
	if !claimed {
		t.Fatal("the worker thread has no canonical exact-session claim")
	}
	if _, err := e.svc.CreateSubscription(model.WithAccessContext(ctx, model.AccessContext{Management: true}), model.Subscription{App: channelAppID, ResourceID: resource.ID, OwnerID: "hornet-binding-race", Mode: model.SubscriptionModeNewSession, Enabled: true, Filters: typeCondition("message.mention"), NewSessionSetup: &model.NewSessionSetup{Instruction: "handle owner intake"}}); err != nil {
		t.Fatal(err)
	}
	e.pushMessage(t, fakelark.Message{MessageID: "om_binding_race_reply", ChatID: "oc_worker", ChatType: "p2p", ThreadID: lane.ThreadID, SenderID: "ou_human_owner", Text: "reply to the original worker"})
	if got := e.waitEventForMessage(t, worker, "om_binding_race_reply"); got.Event.Channel != lane.Channel {
		t.Fatalf("reply lost its original worker channel: %+v", got)
	}
	if got := len(e.runtimes.creationRequests()); got != 0 {
		t.Fatalf("an in-flight worker reply fell through to owner Runtime intake: %d", got)
	}
}
