package main

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/arcadia/amg/examples/plugins/channels/internal/channel"
	"github.com/arcadia/amg/examples/plugins/channels/internal/fakelark"
)

func TestConcreteFeishuIdentitySurvivesCredentialAndPresentationChanges(t *testing.T) {
	first, err := concreteResource(config{appID: "cli_resource", appSecret: "first", domain: "https://OPEN.FEISHU.CN/"})
	if err != nil {
		t.Fatal(err)
	}
	same, err := concreteResource(config{appID: "cli_resource", appSecret: "replacement", domain: defaultDomain})
	if err != nil {
		t.Fatal(err)
	}
	if first.ID != same.ID || first.OwnerID != "" || first.BindingMode != "explicit-owner" {
		t.Fatalf("public resource identity must survive secret replacement and normalized origin spelling: %+v %+v", first, same)
	}
	for _, cfg := range []config{{appID: "cli_other", domain: defaultDomain}, {appID: "cli_resource", domain: "https://open.larksuite.com"}} {
		other, err := concreteResource(cfg)
		if err != nil || other.ID == first.ID {
			t.Fatalf("changed concrete application must declare a distinct unbound resource: %+v %v", other, err)
		}
	}
	raw, err := json.Marshal(first)
	if err != nil || strings.Contains(string(raw), "replacement") || strings.Contains(string(raw), "first") {
		t.Fatalf("discovery must contain no credential: %s %v", raw, err)
	}
}

func TestLegacyFeishuLaneRemainsUsableAndRefusesBindingEvenAfterEnd(t *testing.T) {
	ctx := context.Background()
	platform := fakelark.New(t)
	app := newFakeApp()
	b := newThreadBridge(t, platform, app)
	scope := newFakeToolCall(app, "legacy-worker")
	first, err := callThreadTool(t, b, scope, threadArgs{Content: "legacy conversation"})
	if err != nil {
		t.Fatal(err)
	}
	rev, raw, err := app.Store().Read(ctx, channel.LaneDoc)
	if err != nil {
		t.Fatal(err)
	}
	var document struct {
		Version int                     `json:"version"`
		Lanes   map[string]channel.Lane `json:"lanes"`
	}
	if err := json.Unmarshal(raw, &document); err != nil {
		t.Fatal(err)
	}
	lane := document.Lanes[first.LaneID]
	lane.ResourceID = ""
	document.Lanes[first.LaneID] = lane
	raw, err = json.Marshal(document)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := app.Store().Commit(ctx, channel.LaneDoc, rev, raw); err != nil {
		t.Fatal(err)
	}
	if err := b.validateResourceBinding(ctx, b.resource.ID); err == nil || !strings.Contains(err.Error(), "legacy") {
		t.Fatalf("unattributed worker metadata must require explicit reconciliation: %v", err)
	}
	before := len(platform.Sends())
	reused, err := callThreadTool(t, b, scope, threadArgs{Content: "continue the existing legacy thread"})
	if err != nil || !reused.Reused || reused.ThreadID != first.ThreadID || len(platform.Sends()) != before+1 {
		t.Fatalf("an unbound legacy lane must keep its original session conversation: %+v %v", reused, err)
	}
	subscriptions := scope.subscriptions()
	last := subscriptions[len(subscriptions)-1]
	if last.ResourceID != "" || last.SessionScoped {
		t.Fatalf("legacy use must not invent concrete instance attribution: %+v", last)
	}
	if _, err := channel.NewLaneBook(app.Store()).MarkRendered(ctx, lane.ID, channel.LaneStateEnded); err != nil {
		t.Fatal(err)
	}
	if err := b.validateResourceBinding(ctx, b.resource.ID); err == nil {
		t.Fatal("a closed or ended legacy lane must still prevent late replies from broadening into owner intake")
	}
}

func TestAnotherFeishuInstanceDoesNotReuseLaneOrReceiptEffects(t *testing.T) {
	ctx := context.Background()
	platform := fakelark.New(t)
	app := newFakeApp()
	first := newThreadBridge(t, platform, app)
	if _, err := callThreadTool(t, first, newFakeToolCall(app, "worker"), threadArgs{Content: "first concrete App"}); err != nil {
		t.Fatal(err)
	}
	second := newThreadBridge(t, platform, app)
	second.cfg.appID = "cli_replacement"
	var err error
	second.resource, err = concreteResource(second.cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, found, err := second.laneBook(app.Store()).OpenFor(ctx, "worker"); err != nil || found {
		t.Fatalf("another concrete App must not reuse bound lane effects: found=%v err=%v", found, err)
	}
	event := receiptEvent(t, first.resource.ID, "om_old_instance", channel.SenderTypeUser)
	if err := second.eventRead(ctx, event); err != nil {
		t.Fatal(err)
	}
	second.refreshReceipts(ctx, app)
	if got := platform.Reactions("om_old_instance"); len(got) != 0 {
		t.Fatalf("read receipt must never touch another configured App's source message: %+v", got)
	}
	if _, _, err := second.loadReceipts(ctx, app); err != nil {
		t.Fatal(err)
	}
}
