package api

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/taskapp"
	"github.com/arcadia/amg/pkg/model"
)

func (s *Server) handleTrace(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	callerSessionID := strings.TrimSpace(model.AccessContextFrom(r.Context()).SessionID)

	var opts core.TraceOptions
	if s.Plugins != nil {
		if tasks := s.Plugins.TaskApp(); tasks != nil {
			opts.LookupTask = func(ctx context.Context, taskID string) (*core.TaskTraceSnapshot, bool, error) {
				rec, ok, err := tasks.LookupTask(ctx, taskID)
				if err != nil || !ok || rec == nil {
					return nil, ok, err
				}
				return taskRecordToTraceSnapshot(rec), true, nil
			}
		}
	}

	report, err := s.Core.TraceWithOptions(r.Context(), callerSessionID, id, opts)
	if err != nil {
		if errors.Is(err, core.ErrNotFound) || errors.Is(err, core.ErrSessionNotFound) {
			replyErrorWithStatus(w, r, http.StatusNotFound, "not_found", false, "Check the trace ID and try again.", err)
			return
		}
		reply(w, r, nil, err)
		return
	}
	trimmed := strings.TrimSpace(id)
	if tid, ok := report.Summary["task_id"].(string); ok && tid == trimmed {
		report.MatchedKind = "task"
	} else if tkey, ok := report.Summary["task_key"].(string); ok && tkey == trimmed {
		report.MatchedKind = "task"
	}
	reply(w, r, report, nil)
}

func taskRecordToTraceSnapshot(rec *taskapp.TaskRecord) *core.TaskTraceSnapshot {
	snap := &core.TaskTraceSnapshot{
		ID:              rec.ID,
		Key:             rec.Key,
		Status:          rec.Status,
		CallerSessionID: rec.Caller.SessionID,
		CallerOwnerID:   rec.Caller.OwnerID,
		AssigneeKind:    rec.Assignee.Kind,
		AssigneeID:      rec.Assignee.ID,
		Title:           rec.Title,
		CreatedAt:       rec.CreatedAt,
		UpdatedAt:       rec.UpdatedAt,
		TerminalAt:      rec.TerminalAt,
	}
	if rec.Accept != nil {
		snap.AcceptSessionID = rec.Accept.SessionID
	}

	target := rec.Assignee.Address()
	if !rec.CreatedAt.IsZero() {
		snap.Timeline = append(snap.Timeline, core.TraceTimelineEntry{
			At:     rec.CreatedAt.UTC(),
			Stage:  "task_state",
			Status: "created",
			Actor:  rec.Caller.SessionID,
			Target: target,
			RefID:  rec.ID,
			Detail: rec.Title,
		})
	}
	if rec.Accept != nil && !rec.Accept.At.IsZero() {
		snap.Timeline = append(snap.Timeline, core.TraceTimelineEntry{
			At:     rec.Accept.At.UTC(),
			Stage:  "task_state",
			Status: taskapp.StatusAccepted,
			Actor:  rec.Accept.SessionID,
			Target: rec.ID,
			RefID:  rec.ID,
			Detail: "accepted",
		})
	}
	if rec.Progress != nil && !rec.Progress.At.IsZero() {
		snap.Timeline = append(snap.Timeline, core.TraceTimelineEntry{
			At:     rec.Progress.At.UTC(),
			Stage:  "task_state",
			Status: "progress",
			Actor:  snap.AcceptSessionID,
			Target: rec.ID,
			RefID:  rec.ID,
			Detail: rec.Progress.Note,
		})
	}
	for _, eff := range rec.Effects {
		if eff == nil {
			continue
		}
		at := eff.OccurredAt
		if at.IsZero() {
			at = rec.UpdatedAt
		}
		detail := eff.Type
		if eff.LastError != "" {
			detail = strings.TrimSpace(detail + ": " + eff.LastError)
		}
		snap.Timeline = append(snap.Timeline, core.TraceTimelineEntry{
			At:     at.UTC(),
			Stage:  "task_effect",
			Status: eff.State,
			Actor:  taskapp.AppID,
			Target: target,
			RefID:  eff.EffectID,
			Detail: detail,
		})
	}
	if rec.TerminalAt != nil && !rec.TerminalAt.IsZero() {
		detail := rec.Status
		if rec.Error != nil && (rec.Error.Code != "" || rec.Error.Message != "") {
			detail = strings.TrimSpace(rec.Error.Code + ": " + rec.Error.Message)
		} else if rec.Result != nil && rec.Result.Summary != "" {
			detail = rec.Result.Summary
		}
		snap.Timeline = append(snap.Timeline, core.TraceTimelineEntry{
			At:     rec.TerminalAt.UTC(),
			Stage:  "task_state",
			Status: rec.Status,
			Actor:  snap.AcceptSessionID,
			Target: rec.Caller.SessionID,
			RefID:  rec.ID,
			Detail: detail,
		})
	}
	if len(snap.Timeline) == 0 {
		at := rec.UpdatedAt
		if at.IsZero() {
			at = rec.CreatedAt
		}
		snap.Timeline = append(snap.Timeline, core.TraceTimelineEntry{
			At:     at.UTC(),
			Stage:  "task_state",
			Status: rec.Status,
			Actor:  rec.Caller.SessionID,
			Target: target,
			RefID:  rec.ID,
			Detail: rec.Title,
		})
	}
	return snap
}
