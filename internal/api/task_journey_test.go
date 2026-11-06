package api

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/plugin"
	"github.com/arcadia/amg/internal/taskapp"
	"github.com/arcadia/amg/pkg/model"
)

// journeyCatalog is the real registry plus one execution target Core can hand a
// creation request to. Core's real admission, indexing, subscription matching,
// trigger creation, scheduling and document storage all stay in the path; only
// the Harness process itself is out of scope here (FAC-55 owns it).
type journeyCatalog struct {
	*plugin.Registry
	requests []model.RuntimeCreateRequest
}

func (c *journeyCatalog) Runtimes() []model.RuntimeSpec {
	return []model.RuntimeSpec{{ID: "herdr", Name: "Herdr", Enabled: true, Online: true, Harnesses: []string{"omp"}}}
}

func (c *journeyCatalog) Runtime(id string) (model.RuntimeSpec, bool) {
	for _, spec := range c.Runtimes() {
		if spec.ID == id {
			return spec, true
		}
	}
	return model.RuntimeSpec{}, false
}

func (c *journeyCatalog) CreateRuntimeSession(_ context.Context, req model.RuntimeCreateRequest) (model.RuntimeCreateResult, error) {
	c.requests = append(c.requests, req)
	return model.RuntimeCreateResult{
		Status:     model.RuntimeStatusCreated,
		SessionRef: "rt-codex-1",
		Entry:      json.RawMessage(`{"kind":"url","url":"http://127.0.0.1:7717/entry"}`),
	}, nil
}

func (c *journeyCatalog) RuntimeRequestStatus(context.Context, string, string) (model.RuntimeCreateResult, error) {
	return model.RuntimeCreateResult{Status: model.RuntimeStatusCreated, SessionRef: "rt-codex-1"}, nil
}

func (c *journeyCatalog) recorded() []model.RuntimeCreateRequest {
	return c.requests
}

// newTaskJourneyEnv wires the real Core, the real registry and the Task domain
// exactly as cmd/amg does, and returns the tool boundary plus both callers.
func newTaskJourneyEnv(t *testing.T) (*Tools, *core.Service, *journeyCatalog, model.Subscriber) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	registry, err := plugin.New(ctx, plugin.Options{DataDir: dir})
	if err != nil {
		t.Fatalf("failed to create the plugin registry: %v", err)
	}
	t.Cleanup(func() { registry.Close() })
	catalog := &journeyCatalog{Registry: registry}
	svc, err := core.New(ctx, core.Options{
		DataDir:         dir,
		Catalog:         catalog,
		AppAuthorizer:   catalog,
		MessageComposer: catalog,
		Runtimes:        catalog,
	})
	if err != nil {
		t.Fatalf("failed to create core: %v", err)
	}
	t.Cleanup(func() { svc.Close() })

	task := registry.TaskApp()
	if task == nil {
		t.Fatalf("the registry must compile the task app")
	}
	handler, err := task.Attach(ctx, svc)
	if err != nil {
		t.Fatalf("failed to attach the task app: %v", err)
	}
	if err := svc.SetScheduleHandler(core.WithAppScope(ctx, task.AppID()), core.ModelScheduleHandler(handler)); err != nil {
		t.Fatalf("failed to bind the task deadline handler: %v", err)
	}
	if err := task.Recover(ctx); err != nil {
		t.Fatalf("failed to recover the task app: %v", err)
	}

	initiator, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_claude", Title: "Claude Code", Harness: "omp", Workspace: "/tmp/claude-ws"})
	if err != nil {
		t.Fatalf("failed to register the initiator: %v", err)
	}
	if err := svc.PutAgent(ctx, model.Subscriber{ID: "agent_codex", Title: "Codex"}, model.AgentSettings{Harness: "omp", Workspace: "/tmp/codex-ws"}); err != nil {
		t.Fatalf("failed to put the receiving agent: %v", err)
	}
	return &Tools{Core: svc, Catalog: catalog}, svc, catalog, initiator
}

func callTaskTool(t *testing.T, tools *Tools, sessionID, name, args string) map[string]any {
	t.Helper()
	ctx := model.WithAccessContext(context.Background(), model.AccessContext{SessionID: sessionID})
	raw, err := tools.Call(ctx, sessionID, name, json.RawMessage(args))
	if err != nil {
		t.Fatalf("%s failed: %v", name, err)
	}
	encoded, err := json.Marshal(raw)
	if err != nil {
		t.Fatalf("failed to encode the %s result: %v", name, err)
	}
	var out map[string]any
	if err := json.Unmarshal(encoded, &out); err != nil {
		t.Fatalf("failed to decode the %s result: %v", name, err)
	}
	return out
}

func callTaskToolWithOperation(t *testing.T, tools *Tools, sessionID, operationID, name, args string) (map[string]any, error) {
	t.Helper()
	ctx := model.WithAccessContext(context.Background(), model.AccessContext{SessionID: sessionID, OperationID: operationID})
	raw, err := tools.Call(ctx, sessionID, name, json.RawMessage(args))
	if err != nil {
		return nil, err
	}
	encoded, err := json.Marshal(raw)
	if err != nil {
		t.Fatalf("failed to encode the %s result: %v", name, err)
	}
	var out map[string]any
	if err := json.Unmarshal(encoded, &out); err != nil {
		t.Fatalf("failed to decode the %s result: %v", name, err)
	}
	return out, nil
}

// TestTaskJourneyClaudeToCodexRetainedReceipt is the FAC-33 end-to-end journey
// through the real tool boundary and the real Core pipelines: a Claude Code
// session dispatches work to a Codex-owned receiver rule, Core creates the
// launch trigger, the launched session accepts, reports progress and completes,
// and the initiating session reads the one original event chain back.
//
// The Harness process is the only stubbed edge: FAC-55 owns the real Codex
// launch, so this test drives Core's real delivery pipeline and registers the
// launched session the way a real Runtime would.
func TestTaskJourneyClaudeToCodexRetainedReceipt(t *testing.T) {
	ctx := context.Background()
	tools, svc, catalog, initiator := newTaskJourneyEnv(t)

	// The receiving side pre-subscribes: a new-session rule owned by the Codex
	// agent, pinned to the dispatch event type and the receiver address.
	notify := false
	rule, err := svc.CreateSubscription(ctx, model.Subscription{
		ID:      "sub_codex_tasks",
		Mode:    model.SubscriptionModeNewSession,
		OwnerID: "agent_codex",
		App:     taskapp.AppID,
		Filters: []model.Condition{
			{Path: "type", Op: "eq", Value: json.RawMessage(`"task.assigned"`)},
			{Path: "data.assignee", Op: "eq", Value: json.RawMessage(`"agent:agent_codex"`)},
		},
		EnableNotify:    notify,
		Enabled:         true,
		NewSessionSetup: &model.NewSessionSetup{Runtime: "herdr", Harness: "omp", Workspace: "/tmp/codex-ws", Instruction: "handle the assigned task"},
	})
	if err != nil {
		t.Fatalf("failed to create the receiver rule: %v", err)
	}

	// The caller dispatches with its real transport operation identity, and the
	// same identity plus the same payload replays instead of creating a second task.
	createArgs := `{"receiver":"agent:agent_codex","instruction":"Prepare the launch checklist","title":"Launch checklist"}`
	created, err := callTaskToolWithOperation(t, tools, initiator.ID, "op-create-1", "amg_task_create", createArgs)
	if err != nil {
		t.Fatalf("amg_task_create failed: %v", err)
	}
	if created["status"] != taskapp.StatusAssigned {
		t.Fatalf("expected an assigned task, got %+v", created)
	}
	taskID, _ := created["task_id"].(string)
	if taskID == "" || created["publish"] != "confirmed" {
		t.Fatalf("expected a committed, published task, got %+v", created)
	}
	replyTo, _ := created["reply_to"].(string)
	if replyTo != initiator.ID {
		t.Fatalf("reply_to must be the initiating session, got %q", replyTo)
	}
	replayed, err := callTaskToolWithOperation(t, tools, initiator.ID, "op-create-1", "amg_task_create", createArgs)
	if err != nil {
		t.Fatalf("the replayed create failed: %v", err)
	}
	if replayed["task_id"] != taskID {
		t.Fatalf("a retry under the same operation identity must recover the same task: %+v", replayed)
	}
	if _, err := callTaskToolWithOperation(t, tools, initiator.ID, "op-create-1", "amg_task_create", `{"receiver":"agent:agent_codex","instruction":"different"}`); err == nil {
		t.Fatalf("the same operation identity with a different payload must conflict")
	}

	// Core matched the receiver rule and created one launch trigger.
	trigger := waitForTrigger(t, svc, "agent_codex")
	if trigger.SubscriptionID != rule.ID {
		t.Fatalf("the trigger must point at the receiver rule: %+v", trigger)
	}
	if len(catalog.recorded()) != 1 {
		t.Fatalf("expected exactly one runtime creation request, got %d", len(catalog.recorded()))
	}

	// The launched Harness registers against the trigger: that registration is the
	// authoritative execution session Core records.
	executor, err := svc.RegisterSession(ctx, model.Subscriber{
		ID:        "sess_codex",
		Title:     "Codex",
		Harness:   "omp",
		Workspace: "/tmp/codex-ws",
		TriggerID: trigger.ID,
	})
	if err != nil {
		t.Fatalf("failed to register the launched session: %v", err)
	}

	accepted := callTaskTool(t, tools, executor.ID, "amg_task_update", `{"task_id":"`+taskID+`","status":"accepted"}`)
	if accepted["status"] != taskapp.StatusAccepted {
		t.Fatalf("expected accepted, got %+v", accepted)
	}
	progressed := callTaskTool(t, tools, executor.ID, "amg_task_update", `{"task_id":"`+taskID+`","status":"progress","note":"checklist drafted"}`)
	if progressed["status"] != taskapp.StatusAccepted {
		t.Fatalf("progress must keep the accepted status, got %+v", progressed)
	}
	completed := callTaskTool(t, tools, executor.ID, "amg_task_update", `{"task_id":"`+taskID+`","status":"completed","result":{"summary":"checklist ready","refs":["artifact://checklist"]}}`)
	if completed["status"] != taskapp.StatusCompleted {
		t.Fatalf("expected completed, got %+v", completed)
	}

	// The original event chain is the single receipt: exactly one event per
	// transition, no task.prepare, and the initiator reads them back retained.
	events := retainedTaskEvents(t, svc, initiator.ID)
	byType := map[string][]model.EventRow{}
	for _, row := range events {
		byType[row.Type] = append(byType[row.Type], row)
	}
	for _, eventType := range []string{"task.assigned", "task.accepted", "task.progress", "task.completed"} {
		if len(byType[eventType]) != 1 {
			t.Fatalf("expected exactly one %s event, got %d (%v)", eventType, len(byType[eventType]), eventTypes(events))
		}
	}
	for _, forbidden := range []string{"task.prepare"} {
		if len(byType[forbidden]) != 0 {
			t.Fatalf("%s must never be published", forbidden)
		}
	}
	detail, err := svc.Detail(model.WithAccessContext(ctx, model.AccessContext{SessionID: initiator.ID}), initiator.ID, byType["task.completed"][0].ID, false)
	if err != nil {
		t.Fatalf("failed to open the completion event: %v", err)
	}
	if detail.Event.Type != "task.completed" {
		t.Fatalf("unexpected detail event: %+v", detail.Event)
	}

	// The Task App's own document holds the same task, so a restart enumerates it.
	store, err := svc.AppContext(taskapp.AppID)
	if err != nil {
		t.Fatalf("failed to bind the task store scope: %v", err)
	}
	_, raw, err := store.Store().Read(ctx, taskapp.DocName)
	if err != nil {
		t.Fatalf("failed to read the task document: %v", err)
	}
	if !strings.Contains(string(raw), taskID) {
		t.Fatalf("the task document must hold the task: %s", raw)
	}

	// A new session with the same owner is not a Task participant. Retained
	// lifecycle receipts remain private to the exact initiating session.
	successor, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_claude_2", Title: "Claude Code (new)", Harness: "omp", Workspace: "/tmp/claude-ws", OwnerID: initiator.OwnerID})
	if err != nil {
		t.Fatalf("failed to register the successor session: %v", err)
	}
	successorEvents := retainedTaskEvents(t, svc, successor.ID)
	if len(successorEvents) != 0 {
		t.Fatalf("a sibling session must not read private Task receipts: %v", eventTypes(successorEvents))
	}
	successorCtx := model.WithAccessContext(ctx, model.AccessContext{SessionID: successor.ID})
	if _, err := svc.Detail(successorCtx, successor.ID, detail.Event.ID, false); err == nil {
		t.Fatal("a sibling session must not open a private Task receipt")
	}
	if _, err := svc.Subscriber(ctx, initiator.ID); err != nil {
		t.Fatalf("reading retained history must not drop the original session: %v", err)
	}
}

// waitForTrigger waits for Core's asynchronous launch delivery to record the
// trigger. It is the real pipeline, not a stub, so the wait is bounded.
func waitForTrigger(t *testing.T, svc *core.Service, agentID string) model.Trigger {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		triggers, err := svc.Triggers(context.Background(), agentID)
		if err != nil {
			t.Fatalf("failed to list triggers: %v", err)
		}
		if len(triggers) > 0 {
			return triggers[0]
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("no launch trigger was created for %s", agentID)
	return model.Trigger{}
}

func retainedTaskEvents(t *testing.T, svc *core.Service, sessionID string) []model.EventRow {
	t.Helper()
	readCtx := model.WithAccessContext(context.Background(), model.AccessContext{SessionID: sessionID})
	page, err := svc.EventsRetained(readCtx, sessionID, taskapp.AppID, "", 50)
	if err != nil {
		t.Fatalf("failed to read the retained task events: %v", err)
	}
	return page.Events
}

func eventTypes(events []model.EventRow) []string {
	out := make([]string, 0, len(events))
	for _, row := range events {
		out = append(out, row.Type)
	}
	return out
}
