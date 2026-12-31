package core

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

// VaultDiagnostics summarizes vault readiness without ever exposing secrets.
type VaultDiagnostics struct {
	State string `json:"state"`
	Error string `json:"error,omitempty"`
}

// MailHoldDiagnostics reports currently held owner mail counts.
type MailHoldDiagnostics struct {
	HeldTotal int            `json:"held_total"`
	ByOwner   map[string]int `json:"by_owner"`
}

// TaskDiagnostics summarizes active and unhealthy tasks. An outer layer (such
// as internal/api) supplies this snapshot through DiagnosticsOptions.
type TaskDiagnostics struct {
	Active         int `json:"active"`
	Preparing      int `json:"preparing"`
	Orphaned24h    int `json:"orphaned_24h"`
	PendingEffects int `json:"pending_effects"`
	UnknownEffects int `json:"unknown_effects"`
}

// TriggerDiagnostics24h summarizes failed or unknown triggers over the last 24h.
type TriggerDiagnostics24h struct {
	Failed  int      `json:"failed"`
	Unknown int      `json:"unknown"`
	IDs     []string `json:"ids"`
}

// StorageDiagnostics reports SQLite and JetStream health and lag.
type StorageDiagnostics struct {
	SQLiteOK      bool   `json:"sqlite_ok"`
	JetStreamOK   bool   `json:"jetstream_ok"`
	StreamMsgs    uint64 `json:"stream_msgs"`
	StreamBytes   uint64 `json:"stream_bytes"`
	CheckpointSeq uint64 `json:"checkpoint_seq"`
	LastSeq       uint64 `json:"last_seq"`
}

// UnreadDiagnostics reports the caller session's unread event count.
type UnreadDiagnostics struct {
	Total int `json:"total"`
}

// DiagnosticsReport is the read-only payload returned by DiagnosticsSummary
// (backing GET /api/v1/diagnostics/summary).
type DiagnosticsReport struct {
	Vault       VaultDiagnostics      `json:"vault"`
	MailHolds   MailHoldDiagnostics   `json:"mail_holds"`
	Tasks       TaskDiagnostics       `json:"tasks"`
	Triggers24h TriggerDiagnostics24h `json:"triggers_24h"`
	Storage     StorageDiagnostics    `json:"storage"`
	Unread      UnreadDiagnostics     `json:"unread"`
	ActiveDMs   int                   `json:"active_dms,omitempty"`
}

// DiagnosticsOptions carries optional domain hooks for DiagnosticsSummaryWithOptions.
type DiagnosticsOptions struct {
	Tasks func(ctx context.Context) (TaskDiagnostics, error)
}

const maxDiagnosticTriggerIDs = 25

// DiagnosticsSummary collects read-only gateway diagnostics with zero secrets.
// When callerSessionID is non-empty, triggers_24h, mail_holds, and unread are
// scoped to that session (and its stable owner_id).
func (s *Service) DiagnosticsSummary(ctx context.Context, callerSessionID string) (DiagnosticsReport, error) {
	return s.DiagnosticsSummaryWithOptions(ctx, callerSessionID, DiagnosticsOptions{})
}

// DiagnosticsSummaryWithOptions collects DiagnosticsSummary with optional hooks
// (such as taskapp snapshot supplied by the API layer).
func (s *Service) DiagnosticsSummaryWithOptions(ctx context.Context, callerSessionID string, opts DiagnosticsOptions) (DiagnosticsReport, error) {
	callerSessionID = strings.TrimSpace(callerSessionID)
	report := DiagnosticsReport{
		Vault: VaultDiagnostics{State: "unknown"},
		MailHolds: MailHoldDiagnostics{
			ByOwner: map[string]int{},
		},
		Triggers24h: TriggerDiagnostics24h{
			IDs: []string{},
		},
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return DiagnosticsReport{}, ErrClosed
	}
	vault := s.vault
	db := s.db
	js := s.js
	now := s.currentUTC()
	callerOwnerID := ""
	if callerSessionID != "" {
		err := db.QueryRowContext(ctx, `SELECT COALESCE(owner_id, '') FROM subscribers WHERE id = ?`, callerSessionID).Scan(&callerOwnerID)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			s.mu.Unlock()
			return DiagnosticsReport{}, err
		}
		callerOwnerID = strings.TrimSpace(callerOwnerID)
	}
	s.mu.Unlock()

	// Vault status (safe message only; never contains secret values).
	if vault == nil {
		report.Vault.State = "unknown"
		report.Vault.Error = "no vault configured"
	} else if statusChecker, ok := vault.(interface{ Status() error }); ok {
		err := statusChecker.Status()
		switch {
		case err == nil:
			report.Vault.State = "ready"
		case errors.Is(err, model.ErrVaultClosed):
			report.Vault.State = "closed"
			report.Vault.Error = err.Error()
		case errors.Is(err, model.ErrVaultSealed), errors.Is(err, model.ErrVaultCorrupt):
			report.Vault.State = "sealed"
			report.Vault.Error = err.Error()
		default:
			report.Vault.State = "unknown"
			report.Vault.Error = err.Error()
		}
	} else {
		report.Vault.State = "ready"
	}

	// Mail holds (held rows only).
	var holdRows *sql.Rows
	var err error
	if callerSessionID != "" {
		if callerOwnerID != "" {
			holdRows, err = db.QueryContext(ctx, `SELECT owner_id, COUNT(*) FROM owner_mail_holds WHERE status = 'held' AND owner_id = ? GROUP BY owner_id`, callerOwnerID)
		}
	} else {
		holdRows, err = db.QueryContext(ctx, `SELECT owner_id, COUNT(*) FROM owner_mail_holds WHERE status = 'held' GROUP BY owner_id`)
	}
	if err == nil && holdRows != nil {
		for holdRows.Next() {
			var owner string
			var count int
			if scanErr := holdRows.Scan(&owner, &count); scanErr == nil {
				report.MailHolds.ByOwner[owner] = count
				report.MailHolds.HeldTotal += count
			}
		}
		_ = holdRows.Close()
	}

	// Triggers over last 24h (failed / unknown).
	since := now.Add(-24 * time.Hour)
	var trigRows *sql.Rows
	if callerSessionID != "" {
		if callerOwnerID != "" {
			trigRows, err = db.QueryContext(ctx, `
				SELECT id, status FROM triggers
				WHERE created_at >= ? AND status IN ('failed', 'unknown')
				  AND (session_id = ? OR agent_id = ?)
				ORDER BY created_at DESC
			`, since, callerSessionID, callerOwnerID)
		} else {
			trigRows, err = db.QueryContext(ctx, `
				SELECT id, status FROM triggers
				WHERE created_at >= ? AND status IN ('failed', 'unknown')
				  AND session_id = ?
				ORDER BY created_at DESC
			`, since, callerSessionID)
		}
	} else {
		trigRows, err = db.QueryContext(ctx, `
			SELECT id, status FROM triggers
			WHERE created_at >= ? AND status IN ('failed', 'unknown')
			ORDER BY created_at DESC
		`, since)
	}
	if err == nil && trigRows != nil {
		for trigRows.Next() {
			var id, status string
			if scanErr := trigRows.Scan(&id, &status); scanErr == nil {
				switch status {
				case "failed":
					report.Triggers24h.Failed++
				case "unknown":
					report.Triggers24h.Unknown++
				}
				if len(report.Triggers24h.IDs) < maxDiagnosticTriggerIDs {
					report.Triggers24h.IDs = append(report.Triggers24h.IDs, id)
				}
			}
		}
		_ = trigRows.Close()
	}

	// Storage health (SQLite ping + checkpoint + JetStream stream info).
	if pingErr := db.PingContext(ctx); pingErr == nil {
		report.Storage.SQLiteOK = true
		var cp uint64
		if scanErr := db.QueryRowContext(ctx, `SELECT COALESCE(last_processed_seq, 0) FROM stream_checkpoints WHERE stream_name = ?`, "AMG_EVENTS").Scan(&cp); scanErr == nil {
			report.Storage.CheckpointSeq = cp
		}
	}
	if js != nil {
		if info, jsErr := js.StreamInfo("AMG_EVENTS"); jsErr == nil && info != nil {
			report.Storage.JetStreamOK = true
			report.Storage.StreamMsgs = info.State.Msgs
			report.Storage.StreamBytes = info.State.Bytes
			report.Storage.LastSeq = info.State.LastSeq
		}
	}

	// Optional task diagnostics snapshot.
	if opts.Tasks != nil {
		if td, taskErr := opts.Tasks(ctx); taskErr == nil {
			report.Tasks = td
		}
	}

	// Unread count for caller session via Core's authorized Apps reader.
	if callerSessionID != "" {
		if badges, appsErr := s.Apps(ctx, callerSessionID); appsErr == nil {
			total := 0
			for _, b := range badges {
				total += b.UnreadCount
			}
			report.Unread.Total = total
		}
	}

	// Active DM count scoped strictly to caller session when provided.
	if dms, dmErr := s.ListDMs(ctx, callerSessionID, model.DMListFilter{Status: string(model.DMStatusActive)}); dmErr == nil {
		report.ActiveDMs = len(dms)
	}

	return report, nil
}
