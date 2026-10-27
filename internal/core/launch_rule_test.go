package core

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/arcadia/amg/pkg/model"
)

// TestNewSessionLaunchFollowsSubscriptionRules pins the launch rule: whether an
// event launches a new session is decided by the subscription rules alone.
// `source.verified` records whether some boundary authenticated the source, and no
// inbound boundary does; it is never a launch precondition. A non-matching event
// launches nothing, and a matching one launches once whether or not its source was
// verified.
func TestNewSessionLaunchFollowsSubscriptionRules(t *testing.T) {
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
	agentID := "agent_launch_rule"
	if err := svc.PutAgent(ctx, model.Subscriber{ID: agentID, Title: "Agent"}, model.AgentSettings{
		Harness: "omp", Workspace: "/tmp/launch-rule-ws",
	}); err != nil {
		t.Fatalf("failed to put agent: %v", err)
	}
	// The rule names one action, so the same App also proves that a non-matching
	// event launches nothing.
	sub := subscribeNewSession(t, svc, agentID, model.Subscription{
		App: "github",
		Filters: []model.Condition{
			{Path: "data.action", Op: "eq", Value: json.RawMessage(`"opened"`)},
		},
	})

	// A. An event outside the rule launches nothing, whatever its source says.
	ignored, err := svc.Ingest(ctx, model.Event{
		AppID:   "github",
		Type:    "push",
		Summary: model.Summary{Title: "Unmatched push", Body: "x"},
		Data:    json.RawMessage(`{"action":"synchronize"}`),
		Source:  model.Source{Platform: "github", Verified: true},
	})
	if err != nil {
		t.Fatalf("failed to ingest the unmatched event: %v", err)
	}
	if trgs, err := svc.Triggers(ctx, agentID); err != nil || len(trgs) != 0 {
		t.Fatalf("an event outside the rule must launch nothing, got %+v (err %v)", trgs, err)
	}

	// B. An unverified event that the rule selects launches exactly once: the
	// unauthenticated source is recorded as such, not used as a launch gate.
	unverified, err := svc.Ingest(ctx, model.Event{
		AppID:   "github",
		Type:    "pull_request.opened",
		Summary: model.Summary{Title: "Unverified open", Body: "x"},
		Data:    json.RawMessage(`{"action":"opened"}`),
	})
	if err != nil {
		t.Fatalf("failed to ingest the unverified event: %v", err)
	}
	trgs, err := svc.Triggers(ctx, agentID)
	if err != nil || len(trgs) != 1 {
		t.Fatalf("an unverified event selected by the rule must launch once, got %+v (err %v)", trgs, err)
	}
	if trgs[0].SubscriptionID != sub.ID || trgs[0].EventID != unverified.ID {
		t.Fatalf("the trigger must name the subscription and the unverified event, got %+v", trgs[0])
	}
	page, err := svc.Events(ctx, reader.ID, "github", "", 10)
	if err != nil {
		t.Fatalf("failed to read events: %v", err)
	}
	stored := map[string]bool{}
	for _, row := range page.Events {
		stored[row.ID] = true
	}
	if !stored[ignored.ID] {
		t.Fatalf("the unmatched event must stay stored and readable, got %+v", page.Events)
	}
	if !stored[unverified.ID] {
		t.Fatalf("the unverified event must stay stored and readable, got %+v", page.Events)
	}
	detail, err := svc.Detail(ctx, reader.ID, unverified.ID, false)
	if err != nil {
		t.Fatalf("failed to read the unverified event detail: %v", err)
	}
	if detail.Event.Source.Verified {
		t.Fatalf("an unverified source must be recorded as unverified, got %+v", detail.Event.Source)
	}

	// C. A verified event the rule selects launches on the same terms: the source
	// record differs, the launch decision does not.
	verified, err := svc.Ingest(ctx, model.Event{
		AppID:   "github",
		Type:    "pull_request.opened",
		Summary: model.Summary{Title: "Verified open", Body: "x"},
		Data:    json.RawMessage(`{"action":"opened"}`),
		Source:  model.Source{Platform: "github", Verified: true},
	})
	if err != nil {
		t.Fatalf("failed to ingest the verified event: %v", err)
	}
	trgs, err = svc.Triggers(ctx, agentID)
	if err != nil || len(trgs) != 2 {
		t.Fatalf("a verified event selected by the rule must launch once more, got %+v (err %v)", trgs, err)
	}
	launched := map[string]model.Trigger{}
	for _, trg := range trgs {
		launched[trg.EventID] = trg
	}
	for _, evt := range []model.Event{unverified, verified} {
		trg, ok := launched[evt.ID]
		if !ok {
			t.Fatalf("event %s must own a trigger, got %+v", evt.ID, trgs)
		}
		if trg.SubscriptionID != sub.ID {
			t.Fatalf("trigger for %s names subscription %q, want %q", evt.ID, trg.SubscriptionID, sub.ID)
		}
	}
}
