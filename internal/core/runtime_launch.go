package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"

	"github.com/arcadia/amg/internal/model"
)

// Trigger lifecycle. A trigger is 'launching' while its creation request has been
// dispatched and no authority has yet established what happened: a creation receipt
// is recorded on the same row but never advances it, because only a Harness
// registration against the trigger id proves a session actually started. An outcome
// no authority can state stays 'unknown' and is never retried.
const (
	TriggerStatusLaunching = "launching"
	TriggerStatusStarted   = "started"
	TriggerStatusFailed    = "failed"
	TriggerStatusUnknown   = "unknown"
)

// unknownLaunchOutcome is the operator-facing wording of a dispatch whose final
// outcome no runtime could state. It names the original request id, which is the
// only handle the outcome may be queried by.
const unknownLaunchOutcome = "启动结果未知：请用原请求 ID 查询 runtime.request_status，服务不会自动重试或回退"

// Runtimes returns the registered execution targets exactly as the runtime directory
// reports them. It is a snapshot read: Core never infers Online or LastHeartbeatAt
// and never rewrites a registration fact.
func (s *Service) Runtimes() []model.RuntimeSpec {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.runtimes == nil {
		return nil
	}
	return s.runtimes.Runtimes()
}

// pendingLaunch is one trigger row a reconciliation may still settle: the row,
// the runtime its frozen snapshot names, and the original creation request id.
type pendingLaunch struct {
	triggerID string
	runtime   string
	requestID string
}

// reconcileInterruptedLaunches resolves every trigger a previous process left
// unresolved. Each row is resolved against its own original request id: a runtime
// that reports the creation keeps its receipt, one that reports a rejection fails,
// and anything else - including a runtime that cannot be reached or is no longer
// registered - is recorded as explicitly unknown. No creation request is issued
// again, so a restart can never re-execute a historical launch.
//
// A row persisted as 'unknown' is reconciled too: it stayed unknown only because
// nobody could state the outcome when the runtime's answer was lost, and the
// runtime that owns the original request id may be able to state it now. The row
// is still settled by that same original request id, never by a new one.
func (s *Service) reconcileInterruptedLaunches(ctx context.Context) {
	for _, p := range s.pendingLaunches(ctx, nil) {
		s.resolveInterruptedLaunch(ctx, p.triggerID, p.runtime, p.requestID)
	}
}

// ReconcileRuntimes resolves every unresolved launch whose frozen target is one
// of runtimeIDs, each against its own original request id. It is the entry the
// runtime directory calls when a host becomes ready again: it never issues a
// creation request, never rewrites the frozen launch and never changes the
// runtime. The single outcome transition in this file settles every row.
func (s *Service) ReconcileRuntimes(ctx context.Context, runtimeIDs []string) {
	if len(runtimeIDs) == 0 {
		return
	}
	for _, p := range s.pendingLaunches(ctx, runtimeIDs) {
		s.resolveInterruptedLaunch(ctx, p.triggerID, p.runtime, p.requestID)
	}
}

// pendingLaunches reads the trigger rows a reconciliation may still settle.
// runtimeIDs narrows the read to the targets that just came back; an empty set
// means every unresolved row.
func (s *Service) pendingLaunches(ctx context.Context, runtimeIDs []string) []pendingLaunch {
	query := `SELECT id, runtime, runtime_request_id FROM triggers WHERE status IN (?, ?)`
	args := []any{TriggerStatusLaunching, TriggerStatusUnknown}
	if len(runtimeIDs) > 0 {
		marks := make([]string, len(runtimeIDs))
		for i, id := range runtimeIDs {
			marks[i] = "?"
			args = append(args, id)
		}
		query += " AND runtime IN (" + strings.Join(marks, ", ") + ")"
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil
	}
	defer rows.Close()
	var pending []pendingLaunch
	for rows.Next() {
		var p pendingLaunch
		var runtimeID, requestID sql.NullString
		if err := rows.Scan(&p.triggerID, &runtimeID, &requestID); err != nil {
			continue
		}
		p.runtime = runtimeID.String
		p.requestID = requestID.String
		pending = append(pending, p)
	}
	return pending
}

// resolveInterruptedLaunch asks the runtime that owns one request what happened to
// it, and records exactly that answer. The frozen launch recorded on the row is
// never rewritten, and an unanswerable request stays unknown rather than being
// resolved by a guess.
func (s *Service) resolveInterruptedLaunch(ctx context.Context, triggerID, runtimeID, requestID string) {
	if strings.TrimSpace(requestID) == "" {
		s.recordLaunchUnknown(triggerID, unknownLaunchOutcome)
		return
	}
	if strings.TrimSpace(runtimeID) == "" {
		s.recordLaunchUnknown(triggerID, "启动结果未知：冻结快照未记录 runtime，无法解析原请求")
		return
	}

	s.mu.Lock()
	directory := s.runtimes
	s.mu.Unlock()
	if directory == nil {
		s.recordLaunchUnknown(triggerID, "启动结果未知：本网关未注册 runtime 目录，无法解析原请求")
		return
	}

	result, err := directory.RuntimeRequestStatus(ctx, runtimeID, requestID)
	if err != nil {
		s.recordLaunchUnknown(triggerID, fmt.Sprintf("启动结果未知：查询原请求失败（%v）", err))
		return
	}
	s.recordLaunchOutcome(triggerID, result)
}

// recordLaunchOutcome records one runtime answer for a trigger left mid-dispatch. A
// created receipt is validated before it is trusted: it must name the runtime's own
// session and a well-formed interaction entry. A malformed or partial receipt is an
// outcome nobody can state, so it is recorded as unknown, never as started. A valid
// receipt never starts a session either - it is a creation fact - and a receipt that
// disagrees with the session already recorded on the row is reported as a conflict
// instead of replacing the recorded one.
func (s *Service) recordLaunchOutcome(triggerID string, result model.RuntimeCreateResult) {
	switch result.Status {
	case model.RuntimeStatusCreated:
		entry, err := validatedRuntimeEntry(result.Entry)
		if err != nil || strings.TrimSpace(result.SessionRef) == "" {
			reason := "创建回执缺少真实 session_ref 或合法 entry"
			if err != nil {
				reason = fmt.Sprintf("创建回执的 entry 非法（%v）", err)
			}
			s.recordLaunchUnknown(triggerID, fmt.Sprintf("启动结果未知：%s", reason))
			return
		}
		// A receipt is a creation fact, never a started session: it is recorded
		// while the row keeps awaiting the Harness registration that alone
		// establishes one. A receipt that arrives after that registration may not
		// downgrade the row, an identical repeat receipt is a no-op, and a receipt
		// naming a different session than the one already recorded never replaces
		// it - the conflict is merged after the diagnostics the row records, and
		// the receipt's own diagnostic with them. applyLaunchTransition holds that
		// one rule and documents the race it closes.
		s.applyLaunchTransition(triggerID, launchTransition{
			Status:     TriggerStatusLaunching,
			Diagnostic: result.Error,
			SessionRef: result.SessionRef,
			Entry:      entry,
		})
	case model.RuntimeStatusRejected:
		s.recordLaunchFailure(triggerID, result.Error)
	default:
		message := strings.TrimSpace(result.Error)
		if message == "" {
			message = unknownLaunchOutcome
		}
		s.recordLaunchUnknown(triggerID, message)
	}
}

// recordLaunchFailure records an outcome a runtime explicitly refused. The row keeps
// its frozen launch so the refusal can be audited against what was asked for; a row a
// Harness already started keeps its authoritative session and records the late
// refusal as a diagnostic only.
func (s *Service) recordLaunchFailure(triggerID, message string) {
	s.applyLaunchTransition(triggerID, launchTransition{Status: TriggerStatusFailed, Diagnostic: message})
}

// recordLaunchUnknown records a dispatch whose outcome nobody could state. The
// request id and the frozen launch stay on the row, so the human can query the
// original request; nothing here can start, retry or re-request a session, and a row
// a Harness already started records the unknown outcome as a diagnostic only.
func (s *Service) recordLaunchUnknown(triggerID, message string) {
	if strings.TrimSpace(message) == "" {
		message = unknownLaunchOutcome
	}
	s.applyLaunchTransition(triggerID, launchTransition{Status: TriggerStatusUnknown, Diagnostic: message})
}

// launchTransition is one late answer about a dispatched creation request, as Core
// records it: the status that answer establishes for a trigger no Harness has started
// yet, the delivery diagnostic it carries, and - only for a creation receipt - the
// session the runtime says it created.
type launchTransition struct {
	// Status is what the answer means for a row that is not started yet.
	Status string
	// Diagnostic is what the answer says about delivery. An empty diagnostic says
	// nothing new and never erases one already recorded on the row.
	Diagnostic string
	// SessionRef and Entry are a creation receipt's own facts.
	SessionRef string
	Entry      json.RawMessage
}

// applyLaunchTransition is the one write every late launch answer goes through, so a
// runtime answer that arrives after the fact is never judged by a second rule.
//
// The race it exists for: a Runtime's answer can arrive after the Harness has already
// registered against the trigger id - a lost transport reply, a rejection, or an
// outcome nobody can state. Registration is the only proof that a session started, so
// such an answer may never downgrade a 'started' row and never touch its authoritative
// session id; the diagnostic is still worth recording, and it may never erase a
// diagnostic already on the row, because a silent write would hide a real delivery
// fault. Only a row nobody has started is resolved by the answer: a still launching
// row, or one persisted as unknown whose runtime can state the outcome now. A receipt
// re-establishes that the creation happened and leaves the row awaiting its
// registration again; an identical repeat receipt is idempotent, and a receipt naming
// a different session than the recorded one keeps the recorded fact and merges the
// conflict after the diagnostics already on the row, so the receipt conflict is one
// more recorded fact, never a replacement of the delivery faults recorded before it.
// A failed row is a settled fact and is never touched again.
func (s *Service) applyLaunchTransition(triggerID string, outcome launchTransition) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	// One statement, so the row's own status decides the transition: a concurrent
	// Harness registration either lands before this write - and is then preserved -
	// or lands after it, and its own guarded transition still finds a launching row.
	_, _ = s.db.Exec(`
		UPDATE triggers
		SET status = CASE WHEN status = ? THEN status ELSE ? END,
		    runtime_session_ref = CASE WHEN ? <> '' AND COALESCE(runtime_session_ref, '') = '' THEN ? ELSE runtime_session_ref END,
		    runtime_entry_json = CASE WHEN ? <> '' AND COALESCE(runtime_session_ref, '') = '' THEN ? ELSE runtime_entry_json END,
	    error = CASE
	        WHEN ? <> '' AND COALESCE(runtime_session_ref, '') <> '' AND runtime_session_ref <> ?
	            THEN CASE
	                WHEN COALESCE(error, '') = ''
	                    THEN 'runtime_receipt_conflict: kept recorded session_ref "' || runtime_session_ref || '", runtime reported "' || ? || '"'
	                    || CASE WHEN ? = '' THEN '' ELSE ' | ' || ? END
	                WHEN instr(error, 'runtime_receipt_conflict: kept recorded session_ref "' || runtime_session_ref || '", runtime reported "' || ? || '"') > 0
	                    THEN CASE WHEN ? = '' OR instr(error, ?) > 0 THEN error ELSE error || ' | ' || ? END
	                ELSE CASE WHEN ? = '' OR instr(error || 'runtime_receipt_conflict: kept recorded session_ref "' || runtime_session_ref || '", runtime reported "' || ? || '"', ?) > 0
	                    THEN error || ' | ' || 'runtime_receipt_conflict: kept recorded session_ref "' || runtime_session_ref || '", runtime reported "' || ? || '"'
	                    ELSE error || ' | ' || 'runtime_receipt_conflict: kept recorded session_ref "' || runtime_session_ref || '", runtime reported "' || ? || '"' || ' | ' || ?
	                END
	            END
	        WHEN ? = '' THEN error
	        WHEN COALESCE(error, '') = '' THEN ?
	        WHEN instr(error, ?) > 0 THEN error
	        ELSE error || ' | ' || ?
	    END
		WHERE id = ? AND status IN (?, ?, ?)
	`,
		TriggerStatusStarted, outcome.Status,
		outcome.SessionRef, outcome.SessionRef,
		outcome.SessionRef, outcome.Entry,
		outcome.SessionRef, outcome.SessionRef,
		outcome.SessionRef, outcome.Diagnostic, outcome.Diagnostic,
		outcome.SessionRef, outcome.Diagnostic, outcome.Diagnostic, outcome.Diagnostic,
		outcome.Diagnostic, outcome.SessionRef, outcome.Diagnostic,
		outcome.SessionRef, outcome.SessionRef, outcome.Diagnostic,
		outcome.Diagnostic, outcome.Diagnostic, outcome.Diagnostic, outcome.Diagnostic,
		triggerID,
		TriggerStatusLaunching, TriggerStatusStarted, TriggerStatusUnknown,
	)
}

// applyLaunchTransition merges diagnostics instead of overwriting them: an empty
// answer never touches the recorded one, a first answer is stored as it is, an
// answer already recorded is idempotent, and a genuinely new answer is merged after
// the recorded one. A receipt conflict is merged the same way: the recorded receipt,
// entry and session identity stay, and the conflict note joins the diagnostics the
// row already carries - including a known instruction-delivery fault - with identical
// notes deduplicated. A known delivery fault therefore survives both a later
// status-lookup failure and a receipt conflict, and neither fact is ever recreated
// or retried away.

// triggerColumns is the one projection of a trigger every read path uses, so the
// runtime identity and the creation request id are never dropped by a reader that
// happened to select a narrower column list.
const triggerColumns = `id, event_id, rule_id, agent_id, settings_json, summary_json, instruction, status, session_id, error, created_at, runtime, runtime_request_id, runtime_session_ref, runtime_entry_json, batch_id`

// scanTrigger reads one trigger row as the public record. The runtime identity is
// part of that record: which target was asked, by which request id, and what receipt
// came back are what a human needs to follow up an outcome nobody could state.
func scanTrigger(rows *sql.Rows) (model.Trigger, error) {
	var t model.Trigger
	var setJSON, sumJSON string
	var sessID, errStr, runtimeID, requestID, sessionRef sql.NullString
	var entryJSON, batchID sql.NullString
	if err := rows.Scan(
		&t.ID, &t.EventID, &t.SubscriptionID, &t.AgentID, &setJSON, &sumJSON, &t.Instruction,
		&t.Status, &sessID, &errStr, &t.CreatedAt,
		&runtimeID, &requestID, &sessionRef, &entryJSON, &batchID,
	); err != nil {
		return model.Trigger{}, err
	}
	_ = json.Unmarshal([]byte(setJSON), &t.Settings)
	_ = json.Unmarshal([]byte(sumJSON), &t.Summary)
	if sessID.Valid {
		t.SessionID = sessID.String
	}
	if errStr.Valid {
		t.Error = errStr.String
	}
	t.BatchID = batchID.String
	t.Runtime = runtimeID.String
	t.RuntimeRequestID = requestID.String
	t.RuntimeSessionRef = sessionRef.String
	if entryJSON.Valid && entryJSON.String != "" {
		t.Entry = json.RawMessage(entryJSON.String)
	}
	return t, nil
}

// validatedRuntimeEntry checks the interaction entry a creation receipt names. An
// entry is a description of what a user opens, never something the gateway runs:
// only a well-formed URL or argv is accepted, and the gateway never executes it.
func validatedRuntimeEntry(raw json.RawMessage) (json.RawMessage, error) {
	if len(raw) == 0 {
		return nil, errors.New("entry is empty")
	}
	var entry model.RuntimeEntry
	if err := json.Unmarshal(raw, &entry); err != nil {
		return nil, fmt.Errorf("entry is not a runtime entry: %w", err)
	}
	switch strings.TrimSpace(entry.Kind) {
	case "url":
		parsed, err := url.Parse(strings.TrimSpace(entry.URL))
		if err != nil {
			return nil, fmt.Errorf("entry url is not a URL: %w", err)
		}
		if parsed.Scheme != "http" && parsed.Scheme != "https" {
			return nil, fmt.Errorf("entry url scheme %q is not http or https", parsed.Scheme)
		}
		if parsed.Host == "" {
			return nil, errors.New("entry url has no host")
		}
	case "command":
		if len(entry.Command) == 0 || strings.TrimSpace(entry.Command[0]) == "" {
			return nil, errors.New("entry command is empty")
		}
	default:
		return nil, fmt.Errorf("entry kind %q is neither url nor command", entry.Kind)
	}
	return raw, nil
}
