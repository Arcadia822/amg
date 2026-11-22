package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

const overviewJournalCap = 20

// OverviewResponse is the strictly read-only projection served to AMG Pad via
// GET /api/v1/overview, combining Factory Outcome Threads / Needs You facts
// (when the external factory plugin is installed) with AMG persistent ops groups.
type OverviewResponse struct {
	Available     bool                  `json:"available"`
	ReadOnly      bool                  `json:"read_only"`
	Reason        string                `json:"reason,omitempty"`
	InstallHint   string                `json:"install_hint,omitempty"`
	QueryRepo     string                `json:"query_repo,omitempty"`
	Headline      string                `json:"headline"`
	Totals        OverviewTotals        `json:"totals"`
	Projects      []OverviewProject     `json:"projects"`
	NeedsYou      []OverviewNeedsItem   `json:"needs_you"`
	Waiting       []OverviewThread      `json:"waiting_coordinator"`
	RecentJournal []OverviewJournalItem `json:"recent_journal"`
	OpsGroups     []model.OpsGroup      `json:"ops_groups"`
	GeneratedAt   time.Time             `json:"generated_at"`
}

type OverviewTotals struct {
	Projects           int `json:"projects"`
	TotalRuns          int `json:"total_runs"`
	ActiveRuns         int `json:"active_runs"`
	CompletedRuns      int `json:"completed_runs"`
	FailedRuns         int `json:"failed_runs"`
	CancelledRuns      int `json:"cancelled_runs"`
	Threads            int `json:"threads"`
	NeedsYou           int `json:"needs_you"`
	WaitingCoordinator int `json:"waiting_coordinator"`
	Settled            int `json:"settled"`
	Anomalies          int `json:"anomalies"`
	PendingCallbacks   int `json:"pending_callbacks"`
	StaleCallbacks     int `json:"stale_callbacks"`
	PendingProposals   int `json:"pending_proposals"`
	WatchTrippedCount  int `json:"watch_tripped_count"`
}

type OverviewProject struct {
	Repo             string                `json:"repo"`
	Error            string                `json:"error,omitempty"`
	Headline         string                `json:"headline,omitempty"`
	Counts           OverviewProjectCounts `json:"counts,omitempty"`
	NeedsYou         []OverviewNeedsItem   `json:"needs_you,omitempty"`
	Waiting          []OverviewThread      `json:"waiting_coordinator,omitempty"`
	Threads          []OverviewThread      `json:"threads,omitempty"`
	PendingProposals []json.RawMessage     `json:"pending_proposals,omitempty"`
	RecentJournal    []OverviewJournalItem `json:"recent_journal,omitempty"`
	WatchCircuit     *OverviewWatchCircuit `json:"watch_circuit,omitempty"`
	Monitor          *OverviewMonitor      `json:"monitor,omitempty"`
}

type OverviewProjectCounts struct {
	TotalRuns          int  `json:"total_runs"`
	ActiveRuns         int  `json:"active_runs"`
	CompletedRuns      int  `json:"completed_runs"`
	FailedRuns         int  `json:"failed_runs"`
	CancelledRuns      int  `json:"cancelled_runs"`
	Threads            int  `json:"threads"`
	NeedsYou           int  `json:"needs_you"`
	WaitingCoordinator int  `json:"waiting_coordinator"`
	Settled            int  `json:"settled"`
	Anomalies          int  `json:"anomalies"`
	PendingCallbacks   int  `json:"pending_callbacks"`
	StaleCallbacks     int  `json:"stale_callbacks"`
	PendingProposals   int  `json:"pending_proposals"`
	WatchTripped       bool `json:"watch_circuit_tripped"`
}

type OverviewNeedsItem struct {
	Repo                string `json:"repo,omitempty"`
	Kind                string `json:"kind"`
	ThreadID            string `json:"thread_id,omitempty"`
	RunID               string `json:"run_id,omitempty"`
	WorkflowID          string `json:"workflow_id,omitempty"`
	NodeID              string `json:"node_id,omitempty"`
	StallClass          string `json:"stall_class,omitempty"`
	ID                  string `json:"id,omitempty"`
	Source              string `json:"source,omitempty"`
	Severity            string `json:"severity,omitempty"`
	Target              string `json:"target,omitempty"`
	ConsecutiveFailures int    `json:"consecutive_failures,omitempty"`
	LastError           string `json:"last_error,omitempty"`
	Summary             string `json:"summary"`
	UpdatedAt           string `json:"updated_at,omitempty"`
}

type OverviewThread struct {
	Repo              string `json:"repo,omitempty"`
	ThreadID          string `json:"thread_id"`
	TaskKey           string `json:"task_key,omitempty"`
	WorkflowID        string `json:"workflow_id,omitempty"`
	LatestRunID       string `json:"latest_run_id,omitempty"`
	Status            string `json:"status,omitempty"`
	NodeID            string `json:"node_id,omitempty"`
	OwnerBucket       string `json:"owner_bucket"`
	RecommendedTarget string `json:"recommended_target,omitempty"`
	StallClass        string `json:"stall_class,omitempty"`
	RunsCount         int    `json:"runs_count"`
	ActiveCount       int    `json:"active_count"`
	AnomaliesCount    int    `json:"anomalies_count"`
	PendingCallbacks  int    `json:"pending_callbacks_count"`
	Summary           string `json:"summary"`
	UpdatedAt         string `json:"updated_at,omitempty"`
}

type OverviewJournalItem struct {
	Repo       string `json:"repo,omitempty"`
	Month      string `json:"month,omitempty"`
	Timestamp  string `json:"timestamp,omitempty"`
	Status     string `json:"status,omitempty"`
	WorkflowID string `json:"workflow_id,omitempty"`
	RunID      string `json:"run_id,omitempty"`
	Rev        *int   `json:"rev,omitempty"`
	NodeID     string `json:"node_id,omitempty"`
	TaskKey    string `json:"task_key,omitempty"`
	Summary    string `json:"summary"`
	Key        string `json:"key,omitempty"`
}

type OverviewWatchCircuit struct {
	Tripped             bool   `json:"tripped"`
	ConsecutiveFailures int    `json:"consecutive_failures"`
	LastError           string `json:"last_error,omitempty"`
	DisabledReason      string `json:"disabled_reason,omitempty"`
}

type OverviewMonitor struct {
	Dormant   bool `json:"dormant"`
	IdleTicks int  `json:"idle_ticks"`
}

type rawFactoryOverview struct {
	Schema           string                `json:"schema"`
	Repo             string                `json:"repo"`
	ReadOnly         bool                  `json:"read_only"`
	Headline         string                `json:"headline"`
	Counts           OverviewProjectCounts `json:"counts"`
	NeedsYou         []OverviewNeedsItem   `json:"needs_you"`
	Waiting          []OverviewThread      `json:"waiting_coordinator"`
	Threads          []OverviewThread      `json:"threads"`
	PendingProposals []json.RawMessage     `json:"pending_proposals"`
	RecentJournal    []OverviewJournalItem `json:"recent_journal"`
	WatchCircuit     *OverviewWatchCircuit `json:"watch_circuit"`
	Monitor          *OverviewMonitor      `json:"monitor"`
}

func decodeToolResult(v any, dst any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, dst)
}

func (s *Server) callReadOnlyAppTool(ctx context.Context, catalog model.AppToolCatalog, def model.AppToolDefinition, input any) (any, error) {
	scope, err := s.Core.ManagementReadScope(ctx, def.App)
	if err != nil {
		return nil, err
	}
	defer scope.Release()

	args, err := json.Marshal(input)
	if err != nil {
		return nil, err
	}
	return catalog.CallAppTool(ctx, model.AppToolCall{
		Name:  def.Name,
		App:   def.App,
		Scope: scope,
	}, args)
}

func (s *Server) handleOverview(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	opsGroups, err := s.Core.ListOpsGroups(ctx)
	if err != nil {
		reply(w, r, nil, err)
		return
	}
	if opsGroups == nil {
		opsGroups = []model.OpsGroup{}
	}

	resp := OverviewResponse{
		Available:     false,
		ReadOnly:      true,
		Projects:      []OverviewProject{},
		NeedsYou:      []OverviewNeedsItem{},
		Waiting:       []OverviewThread{},
		RecentJournal: []OverviewJournalItem{},
		OpsGroups:     opsGroups,
		GeneratedAt:   time.Now().UTC(),
	}

	var (
		appCatalog   model.AppToolCatalog
		overviewTool *model.AppToolDefinition
		reposTool    *model.AppToolDefinition
	)
	if s.Tools != nil {
		if cat, ok := s.Tools.Catalog.(model.AppToolCatalog); ok && cat != nil {
			appCatalog = cat
			for _, def := range cat.AppTools() {
				switch def.Name {
				case "factory_overview":
					if overviewTool == nil {
						copied := def
						overviewTool = &copied
					}
				case "factory_heartbeat_repos":
					if reposTool == nil {
						copied := def
						reposTool = &copied
					}
				}
			}
		}
	}

	if overviewTool == nil {
		resp.Reason = "factory_plugin_not_installed"
		resp.InstallHint = "amg plugin install <factory-skill-dir>/assets/amg-plugin"
		resp.Headline = "Factory 插件未安装（仅展示 AMG 持久运维群）"
		reply(w, r, resp, nil)
		return
	}

	resp.Available = true
	var repos []string
	if qRepo := strings.TrimSpace(r.URL.Query().Get("repo")); qRepo != "" {
		resp.QueryRepo = qRepo
		repos = []string{qRepo}
	} else if reposTool != nil {
		rawRepos, repoErr := s.callReadOnlyAppTool(ctx, appCatalog, *reposTool, struct{}{})
		if repoErr != nil {
			resp.Reason = fmt.Sprintf("heartbeat_repos_unavailable: %v", repoErr)
		} else {
			var decoded struct {
				Repos []string `json:"repos"`
			}
			if decErr := decodeToolResult(rawRepos, &decoded); decErr != nil {
				resp.Reason = fmt.Sprintf("heartbeat_repos_decode_error: %v", decErr)
			} else {
				repos = decoded.Repos
			}
		}
	}

	for _, repo := range repos {
		rawProj, callErr := s.callReadOnlyAppTool(ctx, appCatalog, *overviewTool, map[string]string{"repo": repo})
		if callErr != nil {
			resp.Projects = append(resp.Projects, OverviewProject{
				Repo:  repo,
				Error: callErr.Error(),
			})
			continue
		}
		var raw rawFactoryOverview
		if decErr := decodeToolResult(rawProj, &raw); decErr != nil {
			resp.Projects = append(resp.Projects, OverviewProject{
				Repo:  repo,
				Error: fmt.Sprintf("decode overview payload: %v", decErr),
			})
			continue
		}

		proj := OverviewProject{
			Repo:             repo,
			Headline:         raw.Headline,
			Counts:           raw.Counts,
			NeedsYou:         raw.NeedsYou,
			Waiting:          raw.Waiting,
			Threads:          raw.Threads,
			PendingProposals: raw.PendingProposals,
			RecentJournal:    raw.RecentJournal,
			WatchCircuit:     raw.WatchCircuit,
			Monitor:          raw.Monitor,
		}
		resp.Projects = append(resp.Projects, proj)

		resp.Totals.Projects++
		resp.Totals.TotalRuns += raw.Counts.TotalRuns
		resp.Totals.ActiveRuns += raw.Counts.ActiveRuns
		resp.Totals.CompletedRuns += raw.Counts.CompletedRuns
		resp.Totals.FailedRuns += raw.Counts.FailedRuns
		resp.Totals.CancelledRuns += raw.Counts.CancelledRuns
		resp.Totals.Threads += raw.Counts.Threads
		resp.Totals.NeedsYou += raw.Counts.NeedsYou
		resp.Totals.WaitingCoordinator += raw.Counts.WaitingCoordinator
		resp.Totals.Settled += raw.Counts.Settled
		resp.Totals.Anomalies += raw.Counts.Anomalies
		resp.Totals.PendingCallbacks += raw.Counts.PendingCallbacks
		resp.Totals.StaleCallbacks += raw.Counts.StaleCallbacks
		resp.Totals.PendingProposals += raw.Counts.PendingProposals
		if raw.Counts.WatchTripped || (raw.WatchCircuit != nil && raw.WatchCircuit.Tripped) {
			resp.Totals.WatchTrippedCount++
		}

		for _, item := range raw.NeedsYou {
			if item.Repo == "" {
				item.Repo = repo
			}
			resp.NeedsYou = append(resp.NeedsYou, item)
		}
		for _, th := range raw.Waiting {
			if th.Repo == "" {
				th.Repo = repo
			}
			resp.Waiting = append(resp.Waiting, th)
		}
		for _, entry := range raw.RecentJournal {
			if entry.Repo == "" {
				entry.Repo = repo
			}
			resp.RecentJournal = append(resp.RecentJournal, entry)
		}
	}

	if len(resp.RecentJournal) > overviewJournalCap {
		resp.RecentJournal = resp.RecentJournal[:overviewJournalCap]
	}

	switch {
	case len(repos) == 0:
		resp.Headline = "已安装 Factory 插件，尚未注册心跳仓库"
	case resp.Totals.NeedsYou > 0:
		resp.Headline = fmt.Sprintf("Needs You: %d 项待人工决策或授权（%d 个项目）", resp.Totals.NeedsYou, len(repos))
	case resp.Totals.WaitingCoordinator > 0:
		resp.Headline = fmt.Sprintf("进行中：%d 条后台主线由协调者推进，0 项人工阻塞", resp.Totals.WaitingCoordinator)
	default:
		resp.Headline = fmt.Sprintf("全部清空：0 项人工阻塞（%d 个项目，%d 条历史运行）", len(repos), resp.Totals.TotalRuns)
	}

	reply(w, r, resp, nil)
}
