package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/plugin"
	"github.com/arcadia/amg/pkg/model"
)

type fakeOverviewCatalog struct {
	*stubCatalog
	tools        []model.AppToolDefinition
	repos        []string
	failRepo     string
	sawWriteFail bool
	sawReadOK    bool
	calls        []string
}

func (f *fakeOverviewCatalog) AppTools() []model.AppToolDefinition { return f.tools }

func (f *fakeOverviewCatalog) CallAppTool(ctx context.Context, call model.AppToolCall, args json.RawMessage) (any, error) {
	f.calls = append(f.calls, call.Name)
	if call.Scope == nil {
		return nil, errors.New("missing scope")
	}

	// Prove ManagementReadScope refuses writes while allowing store reads without a session.
	if _, err := call.Scope.Publish(ctx, model.Event{Type: "factory.test"}); !errors.Is(err, core.ErrForbidden) {
		return nil, errors.New("expected read-only scope Publish to fail with ErrForbidden")
	}
	if _, err := call.Scope.Subscribe(ctx, model.SubscriptionRequest{App: "factory"}); !errors.Is(err, core.ErrForbidden) {
		return nil, errors.New("expected read-only scope Subscribe to fail with ErrForbidden")
	}
	if _, err := call.Scope.Store().Commit(ctx, "heartbeat", model.RevisionAbsent, []byte(`{}`)); !errors.Is(err, core.ErrForbidden) {
		return nil, errors.New("expected read-only scope Store.Commit to fail with ErrForbidden")
	}
	f.sawWriteFail = true

	if _, _, err := call.Scope.Store().Read(ctx, "heartbeat"); err != nil {
		return nil, err
	}
	f.sawReadOK = true

	switch call.Name {
	case "factory_heartbeat_repos":
		return map[string]any{"repos": f.repos}, nil
	case "factory_overview":
		var in struct {
			Repo string `json:"repo"`
		}
		if err := json.Unmarshal(args, &in); err != nil {
			return nil, err
		}
		if f.failRepo != "" && in.Repo == f.failRepo {
			return nil, errors.New("state dir unreadable")
		}
		if in.Repo == "/repo/alpha" || in.Repo == "/custom/repo" {
			return map[string]any{
				"schema":    "factory.overview.v1",
				"repo":      in.Repo,
				"read_only": true,
				"headline":  "Needs You: 1 item(s)",
				"counts": map[string]any{
					"total_runs":          3,
					"active_runs":         2,
					"completed_runs":      1,
					"threads":             2,
					"needs_you":           1,
					"waiting_coordinator": 1,
					"pending_proposals":   1,
				},
				"needs_you": []map[string]any{
					{
						"kind":        "human_gate",
						"thread_id":   "FAC-479",
						"run_id":      "run-alpha-1",
						"workflow_id": "deliver-feature",
						"node_id":     "human_review",
						"stall_class": "human_gate_blocked",
						"summary":     "等待人工确认 Pad 总览交互方案",
						"updated_at":  "2026-11-22T15:00:00Z",
					},
				},
				"waiting_coordinator": []map[string]any{
					{
						"thread_id":          "FAC-478",
						"latest_run_id":      "run-alpha-2",
						"status":             "running",
						"node_id":            "verify",
						"owner_bucket":       "waiting_coordinator",
						"recommended_target": "hornet",
						"active_count":       1,
						"summary":            "Hornet 正在跟进测试收口",
					},
				},
				"recent_journal": []map[string]any{
					{
						"month":       "2026-11",
						"timestamp":   "2026-11-22T14:30:00Z",
						"status":      "completed",
						"workflow_id": "deliver-feature",
						"run_id":      "run-alpha-0",
						"summary":     "FAC-476 merged cleanly",
						"key":         "run-alpha-0@r2:completed",
					},
				},
			}, nil
		}
		return map[string]any{
			"schema":    "factory.overview.v1",
			"repo":      in.Repo,
			"read_only": true,
			"headline":  "All clear",
			"counts":    map[string]any{"total_runs": 1, "completed_runs": 1, "settled": 1},
		}, nil
	default:
		return nil, errors.New("unexpected tool")
	}
}

func TestOverviewDegradedWithoutFactoryPlugin(t *testing.T) {
	ctx := t.Context()
	svc, err := core.New(ctx, core.Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.Close() })

	if _, err := svc.CreateGroup(ctx, model.GroupCreateRequest{
		Key:   "team-alpha",
		Kind:  model.GroupKindPersistent,
		Title: "Team Alpha",
		Members: []model.GroupMember{
			{Handle: "alice", OwnerID: "alice"},
			{Handle: "bob", OwnerID: "bob"},
		},
	}); err != nil {
		t.Fatal(err)
	}

	srv, err := New(svc, &plugin.Registry{})
	if err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/overview", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/overview = %d (%s)", rec.Code, rec.Body.String())
	}

	var resp OverviewResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if resp.Available || !resp.ReadOnly || resp.Reason != "factory_plugin_not_installed" {
		t.Fatalf("unexpected degraded response: %#v", resp)
	}
	if resp.InstallHint == "" {
		t.Fatal("expected non-empty install_hint when factory plugin is absent")
	}
	if len(resp.Groups) != 1 || resp.Groups[0].Key != "team-alpha" {
		t.Fatalf("expected groups even when factory plugin absent, got %#v", resp.Groups)
	}
}

func TestOverviewProjectsFactoryDataAndReadOnlyScope(t *testing.T) {
	ctx := t.Context()
	svc, err := core.New(ctx, core.Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.Close() })

	if _, err := svc.CreateGroup(ctx, model.GroupCreateRequest{
		Key:     "team-alpha",
		Kind:    model.GroupKindPersistent,
		Title:   "Team Alpha",
		Members: []model.GroupMember{{Handle: "alice", OwnerID: "alice"}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.CreateGroup(ctx, model.GroupCreateRequest{
		Key:         "scratch-sync",
		Kind:        model.GroupKindTemporary,
		Title:       "Scratch Sync",
		ClosePolicy: model.GroupClosePolicyManual,
		Members:     []model.GroupMember{{Handle: "worker-1", OwnerID: "worker-1"}},
	}); err != nil {
		t.Fatal(err)
	}

	cat := &fakeOverviewCatalog{
		stubCatalog: catalogFixture(),
		repos:       []string{"/repo/alpha", "/repo/broken"},
		failRepo:    "/repo/broken",
		tools: []model.AppToolDefinition{
			{Name: "factory_heartbeat_repos", App: "github"},
			{Name: "factory_overview", App: "github"},
		},
	}

	srv, err := New(svc, &plugin.Registry{})
	if err != nil {
		t.Fatal(err)
	}
	srv.Tools.Catalog = cat

	// 1) Enrolled repos aggregation + per-repo error isolation
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/overview", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/overview = %d (%s)", rec.Code, rec.Body.String())
	}
	var resp OverviewResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if !cat.sawWriteFail || !cat.sawReadOK {
		t.Fatalf("expected read-only scope check to run (writeFail=%v readOK=%v)", cat.sawWriteFail, cat.sawReadOK)
	}
	if !resp.Available || !resp.ReadOnly {
		t.Fatalf("expected available read-only response, got %#v", resp)
	}
	if len(resp.Projects) != 2 || resp.Projects[1].Error == "" {
		t.Fatalf("expected 2 projects with error isolated on broken repo, got %#v", resp.Projects)
	}
	if resp.Totals.NeedsYou != 1 || resp.Totals.WaitingCoordinator != 1 || resp.Totals.TotalRuns != 3 {
		t.Fatalf("unexpected totals: %#v", resp.Totals)
	}
	if len(resp.NeedsYou) != 1 || resp.NeedsYou[0].ThreadID != "FAC-479" || resp.NeedsYou[0].Repo != "/repo/alpha" {
		t.Fatalf("unexpected needs_you: %#v", resp.NeedsYou)
	}
	if len(resp.Waiting) != 1 || resp.Waiting[0].RecommendedTarget != "hornet" {
		t.Fatalf("unexpected waiting_coordinator: %#v", resp.Waiting)
	}
	if len(resp.RecentJournal) != 1 || resp.RecentJournal[0].Key != "run-alpha-0@r2:completed" {
		t.Fatalf("unexpected recent_journal: %#v", resp.RecentJournal)
	}
	if len(resp.Groups) != 2 {
		t.Fatalf("expected 2 groups preserved, got %#v", resp.Groups)
	}

	// 2) Explicit ?repo= query bypasses factory_heartbeat_repos
	cat.calls = nil
	qRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(qRec, httptest.NewRequest(http.MethodGet, "/api/v1/overview?repo=/custom/repo", nil))
	if qRec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/overview?repo=... = %d (%s)", qRec.Code, qRec.Body.String())
	}
	var qResp OverviewResponse
	if err := json.Unmarshal(qRec.Body.Bytes(), &qResp); err != nil {
		t.Fatal(err)
	}
	if qResp.QueryRepo != "/custom/repo" || len(qResp.Projects) != 1 || len(cat.calls) != 1 || cat.calls[0] != "factory_overview" {
		t.Fatalf("unexpected filtered query response: resp=%#v calls=%v", qResp, cat.calls)
	}
}
