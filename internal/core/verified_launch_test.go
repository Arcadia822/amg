package core

import (
	"context"
	"testing"

	"github.com/arcadia/amg/internal/model"
)

// TestUnverifiedEventNeverLaunchesNewSession pins the launch rule: an event that no
// inbound boundary verified is still admitted and readable, but a new-session
// subscription is never spent on it.
func TestUnverifiedEventNeverLaunchesNewSession(t *testing.T) {
	svc := newTestService(t, Options{
		Catalog:  &stubCatalog{apps: []model.App{{ID: "github", Name: "GitHub", Enabled: true}}},
		Runtimes: newRuntimeStub(),
	})
	ctx := context.Background()

	reader, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_reader", Title: "Reader"})
	if err != nil {
		t.Fatalf("failed to register reader: %v", err)
	}
	if _, err := svc.CreateSubscription(ctx, model.Subscription{
		Mode: model.SubscriptionModeInSession, CreatedBySessionID: reader.ID, App: "github",
		Enabled: true, Filters: []model.Condition{},
	}); err != nil {
		t.Fatalf("failed to subscribe reader: %v", err)
	}
	agentID := "agent_unverified"
	if err := svc.PutAgent(ctx, model.Subscriber{ID: agentID, Title: "Agent"}, model.AgentSettings{
		Harness: "omp", Workspace: "/tmp/gate-ws",
	}); err != nil {
		t.Fatalf("failed to put agent: %v", err)
	}
	sub := subscribeNewSession(t, svc, agentID, model.Subscription{App: "github"})

	unverified, err := svc.Ingest(ctx, model.Event{
		AppID:   "github",
		Type:    "push",
		Summary: model.Summary{Title: "Unverified push", Body: "x"},
	})
	if err != nil {
		t.Fatalf("failed to ingest unverified event: %v", err)
	}
	if trgs, err := svc.Triggers(ctx, agentID); err != nil || len(trgs) != 0 {
		t.Fatalf("an unverified event must launch nothing, got %+v (err %v)", trgs, err)
	}
	page, err := svc.Events(ctx, reader.ID, "github", "", 10)
	if err != nil {
		t.Fatalf("failed to read events: %v", err)
	}
	if len(page.Events) != 1 || page.Events[0].ID != unverified.ID {
		t.Fatalf("the unverified event must stay stored and readable, got %+v", page.Events)
	}

	verified, err := svc.Ingest(ctx, model.Event{
		AppID:   "github",
		Type:    "push",
		Summary: model.Summary{Title: "Verified push", Body: "x"},
		Source:  model.Source{Platform: "github", Verified: true},
	})
	if err != nil {
		t.Fatalf("failed to ingest verified event: %v", err)
	}
	trgs, err := svc.Triggers(ctx, agentID)
	if err != nil || len(trgs) != 1 {
		t.Fatalf("a verified event must launch once, got %+v (err %v)", trgs, err)
	}
	if trgs[0].SubscriptionID != sub.ID || trgs[0].EventID != verified.ID {
		t.Fatalf("the trigger must name the subscription and the verified event, got %+v", trgs[0])
	}
}
