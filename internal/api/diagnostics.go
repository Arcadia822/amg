package api

import (
	"context"
	"net/http"
	"strings"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/pkg/model"
)

func (s *Server) handleDiagnosticsSummary(w http.ResponseWriter, r *http.Request) {
	callerSessionID := strings.TrimSpace(model.AccessContextFrom(r.Context()).SessionID)

	var opts core.DiagnosticsOptions
	if s.Plugins != nil {
		if tasks := s.Plugins.TaskApp(); tasks != nil {
			opts.Tasks = func(ctx context.Context) (core.TaskDiagnostics, error) {
				snap, err := tasks.DiagnosticsCounts(ctx)
				if err != nil {
					return core.TaskDiagnostics{}, err
				}
				return core.TaskDiagnostics{
					Active:         snap.Active,
					Preparing:      snap.Preparing,
					Orphaned24h:    snap.Orphaned24h,
					PendingEffects: snap.PendingEffects,
					UnknownEffects: snap.UnknownEffects,
				}, nil
			}
		}
	}

	report, err := s.Core.DiagnosticsSummaryWithOptions(r.Context(), callerSessionID, opts)
	if err != nil {
		reply(w, r, nil, err)
		return
	}
	reply(w, r, report, nil)
}
