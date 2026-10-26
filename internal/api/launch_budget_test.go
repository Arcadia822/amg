package api

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/model"
)

// budgetRuntimeID is the registered execution target of the gateway budget tests.
const budgetRuntimeID = "budget-runtime"

// budgetRuntime is the Runtime boundary of the isolated gateway tests: it records
// every creation request it receives and answers exactly what the test arranges, so
// the budget's own gating is what decides whether a request appears.
type budgetRuntime struct {
	mu       sync.Mutex
	create   func(model.RuntimeCreateRequest) (model.RuntimeCreateResult, error)
	requests []model.RuntimeCreateRequest
}

func (r *budgetRuntime) Runtime(id string) (model.RuntimeSpec, bool) {
	if id != budgetRuntimeID {
		return model.RuntimeSpec{}, false
	}
	return model.RuntimeSpec{
		ID: budgetRuntimeID, Name: budgetRuntimeID,
		Harnesses: []string{"omp"}, Enabled: true, Online: true,
	}, true
}

func (r *budgetRuntime) Runtimes() []model.RuntimeSpec {
	spec, _ := r.Runtime(budgetRuntimeID)
	return []model.RuntimeSpec{spec}
}

func (r *budgetRuntime) CreateRuntimeSession(_ context.Context, req model.RuntimeCreateRequest) (model.RuntimeCreateResult, error) {
	r.mu.Lock()
	r.requests = append(r.requests, req)
	create := r.create
	r.mu.Unlock()
	if create != nil {
		return create(req)
	}
	return model.RuntimeCreateResult{
		Status:     model.RuntimeStatusCreated,
		SessionRef: "rt-sess-" + req.TriggerID,
		Entry:      json.RawMessage(`{"kind":"url","url":"http://127.0.0.1:1/session"}`),
	}, nil
}

func (r *budgetRuntime) RuntimeRequestStatus(context.Context, string, string) (model.RuntimeCreateResult, error) {
	return model.RuntimeCreateResult{Status: model.RuntimeStatusUnknown}, nil
}

func (r *budgetRuntime) creationCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.requests)
}

// newBudgetGateway starts one isolated gateway (own data dir, own catalog, own
// Runtime boundary) with a session bound to that Runtime, so a new-session
// subscription created through the real tool surface resolves a real target.
func newBudgetGateway(t *testing.T) (*Tools, *core.Service, *budgetRuntime, model.Subscriber) {
	t.Helper()
	tmpDir, err := os.MkdirTemp("", "amg-gateway-budget-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	t.Cleanup(func() { os.RemoveAll(tmpDir) })

	catalog := catalogFixture()
	runtimes := &budgetRuntime{}
	svc, err := core.New(context.Background(), core.Options{DataDir: tmpDir, Catalog: catalog, Runtimes: runtimes})
	if err != nil {
		t.Fatalf("failed to create core service: %v", err)
	}
	t.Cleanup(func() { svc.Close() })

	launch := model.AgentSettings{Runtime: budgetRuntimeID, Harness: "omp", Workspace: "/tmp/budget-ws"}
	session, err := svc.RegisterSession(context.Background(), model.Subscriber{
		ID: "sess_budget_gateway", Title: "Budget Gateway", Harness: "omp", Workspace: "/tmp/budget-ws",
		LaunchSettings: &launch, LaunchBound: true,
	})
	if err != nil {
		t.Fatalf("failed to register session: %v", err)
	}
	return &Tools{Core: svc, Catalog: catalog}, svc, runtimes, session
}

// ingestGatewayEvent admits one matching github event through the gateway.
func ingestGatewayEvent(t *testing.T, svc *core.Service) model.Event {
	t.Helper()
	event, err := svc.Ingest(context.Background(), model.Event{
		AppID:   "github",
		Type:    "push",
		Summary: model.Summary{Title: "Push", Body: "gateway launch budget"},
		Data:    json.RawMessage(`{"action":"opened"}`),
	})
	if err != nil {
		t.Fatalf("failed to ingest event: %v", err)
	}
	return event
}

// waitGatewayCreations polls until the Runtime has recorded exactly the expected
// number of creation requests; more than expected fails immediately.
func waitGatewayCreations(t *testing.T, runtime *budgetRuntime, want int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		got := runtime.creationCount()
		switch {
		case got == want:
			return
		case got > want:
			t.Fatalf("expected at most %d creation requests, got %d", want, got)
		case time.Now().After(deadline):
			t.Fatalf("expected %d creation requests, got %d before the deadline", want, got)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// gatewayTriggerForEvent reports the trigger one event produced, as the operator
// reads it through the Service API.
func gatewayTriggerForEvent(t *testing.T, svc *core.Service, ownerID, eventID string) model.Trigger {
	t.Helper()
	triggers, err := svc.Triggers(context.Background(), ownerID)
	if err != nil {
		t.Fatalf("failed to list triggers: %v", err)
	}
	for _, trigger := range triggers {
		if trigger.EventID == eventID {
			return trigger
		}
	}
	t.Fatalf("no trigger recorded for event %s", eventID)
	return model.Trigger{}
}

// gatewayUnread reports the badge count of one subscriber for one App.
func gatewayUnread(t *testing.T, svc *core.Service, subscriberID, appID string) int {
	t.Helper()
	badges, err := svc.Apps(context.Background(), subscriberID)
	if err != nil {
		t.Fatalf("failed to list app badges: %v", err)
	}
	for _, badge := range badges {
		if badge.App.ID == appID {
			return badge.UnreadCount
		}
	}
	t.Fatalf("no badge for app %s, got %+v", appID, badges)
	return -1
}

// waitForGatewayTrigger polls until one event's trigger reaches the wanted status.
func waitForGatewayTrigger(t *testing.T, svc *core.Service, ownerID, eventID string, want string) model.Trigger {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		trigger := gatewayTriggerForEvent(t, svc, ownerID, eventID)
		if trigger.Status == want {
			return trigger
		}
		if time.Now().After(deadline) {
			t.Fatalf("trigger for event %s never reached %q, got %q (%s)", eventID, want, trigger.Status, trigger.Error)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestGatewayLaunchBudgetDegradesVisibly runs the budget end to end over the real
// gateway tool surface: a new-session subscription with an explicit budget, real
// events, and the visible degradation the budget owes the operator - no session
// past the limit with an unread badge and a visible refusal, no replay when the
// window resets, no match after cancel, and no refund for a dispatch nobody could
// answer.
func TestGatewayLaunchBudgetDegradesVisibly(t *testing.T) {
	ctx := context.Background()
	tools, svc, runtimes, session := newBudgetGateway(t)

	created, err := tools.Call(ctx, session.ID, "amg_subscribe", json.RawMessage(
		`{"app":"github","mode":"new-session","new-session-setup":{"instruction":"watch it"},"launch-budget":{"limit":1,"window":"1s"}}`,
	))
	if err != nil {
		t.Fatalf("failed to subscribe over the tool surface: %v", err)
	}
	record := created.(model.Subscription)
	if record.LaunchBudget == nil || record.LaunchBudget.Limit != 1 || record.LaunchBudget.Window != "1s" {
		t.Fatalf("expected the frozen budget {1 1s}, got %+v", record.LaunchBudget)
	}
	ownerID := record.OwnerID

	// The first dispatch loses its answer after the write: that charge must stand.
	var once sync.Once
	runtimes.create = func(req model.RuntimeCreateRequest) (model.RuntimeCreateResult, error) {
		lost := false
		once.Do(func() { lost = true })
		if lost {
			return model.RuntimeCreateResult{}, model.RuntimeDeliveryError{
				Dispatched: true, Err: errors.New("connection lost after the write"),
			}
		}
		return model.RuntimeCreateResult{
			Status:     model.RuntimeStatusCreated,
			SessionRef: "rt-sess-" + req.TriggerID,
			Entry:      json.RawMessage(`{"kind":"url","url":"http://127.0.0.1:1/session"}`),
		}, nil
	}

	// Align the first charge with the start of a fixed window, so the refusal and
	// the reset both land at known boundaries.
	start := time.Now().UTC().Truncate(time.Second).Add(time.Second)
	time.Sleep(time.Until(start.Add(200 * time.Millisecond)))

	first := ingestGatewayEvent(t, svc)
	second := ingestGatewayEvent(t, svc)

	blocked := gatewayTriggerForEvent(t, svc, ownerID, second.ID)
	if blocked.Status != core.TriggerStatusFailed ||
		!strings.Contains(blocked.Error, "launch budget exhausted") {
		t.Fatalf("the second event must be refused visibly, got status=%q error=%q", blocked.Status, blocked.Error)
	}
	if blocked.SessionID != "" {
		t.Fatalf("no session may start past the limit, got %q", blocked.SessionID)
	}
	waitGatewayCreations(t, runtimes, 1)

	// The unanswered dispatch is recorded as unknown and keeps its charge: the
	// refusal above is the evidence that the window still counted it.
	waitForGatewayTrigger(t, svc, ownerID, first.ID, core.TriggerStatusUnknown)

	// Degradation is visible, not silent: the owner's badge still counts both
	// events and neither one was marked read.
	if unread := gatewayUnread(t, svc, ownerID, "github"); unread != 2 {
		t.Fatalf("expected 2 unread events on the owner's pad, got %d", unread)
	}
	if detail, err := svc.Detail(ctx, ownerID, second.ID, false); err != nil || detail.State.Seen {
		t.Fatalf("the refused event must stay unread (err %v, state %+v)", err, detail.State)
	}

	// The window reset admits new events only: the refused event never launches.
	time.Sleep(time.Until(start.Add(1100 * time.Millisecond)))
	third := ingestGatewayEvent(t, svc)
	waitGatewayCreations(t, runtimes, 2)
	again := gatewayTriggerForEvent(t, svc, ownerID, second.ID)
	if again.Status != core.TriggerStatusFailed || again.SessionID != "" {
		t.Fatalf("a refused event must never launch after the reset, got status=%q session=%q",
			again.Status, again.SessionID)
	}
	if launch := gatewayTriggerForEvent(t, svc, ownerID, third.ID); launch.Status == core.TriggerStatusFailed {
		t.Fatalf("a new event must launch after the reset, got %q (%s)", launch.Status, launch.Error)
	}

	// Cancel stops future matching only: the dispatched launches stay as recorded
	// and the next event produces no trigger at all.
	if _, err := tools.Call(ctx, session.ID, "amg_unsubscribe", json.RawMessage(
		`{"subscription_id":"`+record.ID+`"}`,
	)); err != nil {
		t.Fatalf("failed to cancel the subscription: %v", err)
	}
	ingestGatewayEvent(t, svc)
	if triggers, err := svc.Triggers(ctx, ownerID); err != nil || len(triggers) != 3 {
		t.Fatalf("a cancelled subscription must match no future event, got %d triggers (err %v)", len(triggers), err)
	}
	time.Sleep(100 * time.Millisecond)
	if got := runtimes.creationCount(); got != 2 {
		t.Fatalf("cancel must not withdraw or re-issue any dispatch, got %d creation requests", got)
	}
}
