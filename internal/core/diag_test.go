package core

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/arcadia/amg/pkg/model"
)

// TestDiagAgentRuleMatch is a diagnostic fixture kept in-tree on request: it dumps
// the persisted subscription revision row and then proves the M7 admission query
// finds that same rule through a real tool-call scope. Adaptation note: the model
// package moved to pkg/model, and a new-session snapshot only resolves against a
// registered runtime, so the service is built with the package's runtime stub
// (runtime "herdr" accepting harness "omp").
func TestDiagAgentRuleMatch(t *testing.T) {
	svc := newTestService(t, Options{Catalog: taskCatalog(), Runtimes: newRuntimeStub()})
	ctx := context.Background()
	if err := svc.PutAgent(ctx, model.Subscriber{ID: "agent_codex", Title: "Codex"}, model.AgentSettings{Harness: "omp", Workspace: "/tmp/codex-ws"}); err != nil {
		t.Fatalf("put agent: %v", err)
	}
	sub, err := svc.CreateSubscription(ctx, model.Subscription{
		ID: "sub_codex_tasks", Mode: model.SubscriptionModeNewSession, OwnerID: "agent_codex", App: "task", Enabled: true,
		Filters: []model.Condition{
			{Path: "type", Op: "eq", Value: json.RawMessage(`"task.assigned"`)},
			{Path: "data.assignee", Op: "eq", Value: json.RawMessage(`"agent:codex"`)},
		},
		NewSessionSetup: &model.NewSessionSetup{Runtime: "herdr", Harness: "omp", Workspace: "/tmp/codex-ws", Instruction: "x"},
	})
	if err != nil {
		t.Fatalf("create sub: %v", err)
	}
	t.Logf("stored sub: %+v", sub)
	if sub.OwnerID != "agent_codex" || sub.Mode != model.SubscriptionModeNewSession {
		t.Fatalf("unexpected stored subscription: %+v", sub)
	}
	if sub.NewSessionSetup == nil || sub.NewSessionSetup.Runtime != "herdr" || sub.NewSessionSetup.Harness != "omp" {
		t.Fatalf("launch snapshot not frozen as requested: %+v", sub.NewSessionSetup)
	}
	rows, err := svc.db.Query(`SELECT subscription_id, revision, owner_id, app_id, COALESCE(channel,''), filters_json, enabled, effective_at FROM subscription_revisions`)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	defer rows.Close()
	revisions := 0
	for rows.Next() {
		var id string
		var rev, enabled int
		var owner, app, ch, filters string
		var eff interface{}
		if err := rows.Scan(&id, &rev, &owner, &app, &ch, &filters, &enabled, &eff); err != nil {
			t.Fatalf("scan: %v", err)
		}
		if id == "sub_codex_tasks" {
			revisions++
			if owner != "agent_codex" || app != "task" || enabled != 1 {
				t.Fatalf("unexpected persisted revision: id=%s rev=%d owner=%s app=%s enabled=%d", id, rev, owner, app, enabled)
			}
		}
		t.Logf("rev id=%s rev=%d owner=%s app=%s ch=%q filters=%s enabled=%d eff=%v", id, rev, owner, app, ch, filters, enabled, eff)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows: %v", err)
	}
	if revisions != 1 {
		t.Fatalf("expected exactly one persisted revision for sub_codex_tasks, got %d", revisions)
	}
	// now MatchReceiverRules via a tool scope bound to any session
	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_x", Title: "x"}); err != nil {
		t.Fatalf("reg: %v", err)
	}
	callCtx := model.WithAccessContext(ctx, model.AccessContext{SessionID: "sess_x"})
	scope, err := svc.ToolCall(callCtx, "task")
	if err != nil {
		t.Fatalf("scope: %v", err)
	}
	defer scope.Release()
	facts, err := scope.MatchReceiverRules(ctx, model.ReceiverTarget{Kind: "agent", ID: "agent_codex"}, taskDraftEvent())
	if err != nil {
		t.Fatalf("match: %v", err)
	}
	t.Logf("facts: %+v", facts)
	if len(facts) != 1 {
		t.Fatalf("expected one match, got %d: %+v", len(facts), facts)
	}
	if facts[0].SubscriptionID != "sub_codex_tasks" || facts[0].OwnerID != "agent_codex" ||
		facts[0].Mode != model.SubscriptionModeNewSession || !facts[0].Enabled {
		t.Fatalf("unexpected receiver rule fact: %+v", facts[0])
	}
}
