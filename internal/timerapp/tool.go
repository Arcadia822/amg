package timerapp

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/arcadia/amg/internal/canonicaljson"
	"github.com/arcadia/amg/pkg/model"
)

const (
	toolSet    = "amg_timer_set"
	toolCancel = "amg_timer_cancel"
	toolList   = "amg_timer_list"
)

// ToolDefinitions is the single declaration of the Timer's tools. The
// property sets here and the argument structs below are checked against each
// other by TestToolSchemasMatchTheirArguments.
func ToolDefinitions() []model.AppToolDefinition {
	return []model.AppToolDefinition{
		{
			Name:        toolSet,
			App:         AppID,
			Description: "Schedule one timer for the calling session (or its stable owner) and receive a timer.fired event when an occurrence comes due.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"id": map[string]any{
						"type":        "string",
						"description": "Optional readable timer slug identifier (^[a-z0-9][a-z0-9_-]{0,63}$). Must be unique; omitted generates tmr_<hex>.",
					},
					"at": map[string]any{
						"type":        "string",
						"description": "Absolute RFC 3339 time of a one-shot occurrence",
					},
					"in": map[string]any{
						"type":        "string",
						"description": "Delay before a one-shot occurrence, as a duration such as 30m",
					},
					"every": map[string]any{
						"type":        "string",
						"description": "Repeat gap such as 15m; the first occurrence is one gap from now",
					},
					"cron": map[string]any{
						"type":        "string",
						"description": "Standard five-field cron expression, evaluated in the gateway's local time zone",
					},
					"note": map[string]any{
						"type":        "string",
						"maxLength":   maxNoteBytes,
						"description": "Short human note carried into the fired event",
					},
					"data": map[string]any{
						"description": "Opaque JSON value delivered unchanged in the fired event",
					},
					"target": map[string]any{
						"type":        "string",
						"enum":        []string{"session", "agent"},
						"default":     "session",
						"description": "Deliver to the calling session, or to a new session of the caller's stable owner",
					},
				},
				"oneOf": []any{
					map[string]any{"required": []string{"at"}},
					map[string]any{"required": []string{"in"}},
					map[string]any{"required": []string{"every"}},
					map[string]any{"required": []string{"cron"}},
				},
				"additionalProperties": false,
			},
		},
		{
			Name:        toolCancel,
			App:         AppID,
			Description: "Cancel one timer you created. Future occurrences stop; an occurrence already claimed by the scheduler is not rolled back.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"id": map[string]any{
						"type":        "string",
						"description": "Timer identifier returned by amg_timer_set",
					},
				},
				"required":             []string{"id"},
				"additionalProperties": false,
			},
		},
		{
			Name:        toolList,
			App:         AppID,
			Description: "List timers owned by the calling session or its stable owner.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"status": map[string]any{
						"type":        "string",
						"enum":        []string{"active", "all"},
						"default":     "active",
						"description": "Filter timers by lifecycle state: active (armed/preparing, default) or all (includes fired and cancelled)",
					},
				},
				"additionalProperties": false,
			},
		},
	}
}

// setArgs is the typed form of amg_timer_set. Pointer fields make an omitted
// schedule field distinguishable from an empty one.
type setArgs struct {
	ID     string          `json:"id"`
	At     *string         `json:"at"`
	In     *string         `json:"in"`
	Every  *string         `json:"every"`
	Cron   *string         `json:"cron"`
	Note   string          `json:"note"`
	Data   json.RawMessage `json:"data"`
	Target string          `json:"target"`
}

type cancelArgs struct {
	ID string `json:"id"`
}

type listArgs struct {
	Status string `json:"status"`
}

// Call dispatches one Timer tool call. The caller comes from the bound scope;
// nothing in the arguments can restate it.
func (a *App) Call(ctx context.Context, call model.AppToolCall, args json.RawMessage) (any, error) {
	switch call.Name {
	case toolSet:
		return a.set(ctx, call, args)
	case toolCancel:
		return a.cancel(ctx, call, args)
	case toolList:
		return a.list(ctx, call, args)
	default:
		return nil, fmt.Errorf("unknown timer tool %q", call.Name)
	}
}

func decodeArgs(args json.RawMessage, target any) error {
	if len(bytes.TrimSpace(args)) == 0 {
		args = json.RawMessage(`{}`)
	}
	dec := json.NewDecoder(bytes.NewReader(args))
	dec.DisallowUnknownFields()
	if err := dec.Decode(target); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidSchedule, err)
	}
	return nil
}

// set registers one timer: the operation record and a preparing timer are
// committed first, then the caller-owned subscription, then the App-owned
// schedule, and only then is the timer armed. Any step can be resumed by the
// same caller retrying the same operation.
//
// An operation that already reported its timer is answered from the stored
// receipt before any input or deadline validation runs. The request bytes are
// already proven identical, so an absolute `at` that has passed since the first
// call must not turn a successful timer into an error.
func (a *App) set(ctx context.Context, call model.AppToolCall, args json.RawMessage) (any, error) {
	if call.Scope == nil {
		return nil, fmt.Errorf("%w: a timer tool call requires the caller's scope", model.ErrForbidden)
	}
	caller := callerOf(call.Scope)
	now := time.Now().UTC()
	opKey, reqHash, err := operationIdentity(toolSet, caller, args)
	if err != nil {
		return nil, err
	}

	var replay json.RawMessage
	var record *Record
	if _, err := a.transact(ctx, func(doc *document) (bool, error) {
		var err error
		replay, record, err = existingOperation(doc, opKey, reqHash, args, caller.OperationID)
		return false, err
	}); err != nil {
		return nil, err
	}
	if len(replay) > 0 {
		return replay, nil
	}
	if record != nil {
		return a.finishPreparation(ctx, call, record)
	}

	request, err := parseSetArgs(args)
	if err != nil {
		return nil, err
	}
	if _, err := a.transact(ctx, func(doc *document) (bool, error) {
		// Another caller may have committed the same operation between the
		// lookup and this transaction; converge on it instead of arming a
		// second timer.
		replay, record, err = existingOperation(doc, opKey, reqHash, args, caller.OperationID)
		if err != nil || len(replay) > 0 || record != nil {
			return false, err
		}
		var id string
		if request.ID != "" {
			if _, exists := doc.Timers[request.ID]; exists {
				return false, fmt.Errorf("%w: %w: timer %q already exists", ErrConflict, model.ErrConflict, request.ID)
			}
			id = request.ID
		} else {
			var err error
			id, err = newTimerID()
			if err != nil {
				return false, err
			}
		}
		if err := checkCapacity(doc, now, true, opKey != ""); err != nil {
			return false, err
		}
		record = &Record{
			ID:        id,
			Status:    StatusPreparing,
			CreatedAt: now,
			UpdatedAt: now,
			Caller:    caller,
			Mode:      request.Mode,
			Kind:      request.Kind,
			Spec:      request.Spec,
			Note:      request.Note,
			Data:      request.Data,
			Prepare: Prepare{
				Step: stepCreated,
				// The same identity Core replays the registration under, so a
				// retried call converges instead of arming a second schedule.
				OperationID: opKey,
			},
		}
		doc.Timers[id] = record
		if opKey != "" {
			doc.Ops[opKey] = &OpRecord{Tool: toolSet, Caller: caller, ReqHash: reqHash, TimerID: id, At: now}
		}
		return true, nil
	}); err != nil {
		return nil, err
	}
	if len(replay) > 0 {
		return replay, nil
	}
	return a.finishPreparation(ctx, call, record)
}

// existingOperation resolves one operation key against the stored record. A
// committed result wins outright; otherwise the timer it created is returned so
// its remaining preparation steps can run. A different request under the same
// operation is a conflict, and a vanished timer is not silently recreated.
func existingOperation(doc *document, opKey, reqHash string, args json.RawMessage, operationID string) (json.RawMessage, *Record, error) {
	if opKey == "" {
		return nil, nil, nil
	}
	existing, ok := doc.Ops[opKey]
	if !ok {
		return nil, nil, nil
	}
	if !matchCanonicalHash(existing.ReqHash, reqHash, args) {
		return nil, nil, fmt.Errorf("%w: operation %s already registered a different timer request", ErrConflict, operationID)
	}
	if len(existing.Result) > 0 {
		return existing.Result, nil, nil
	}
	record := findTimer(doc, existing.TimerID)
	if record == nil {
		return nil, nil, fmt.Errorf("%w: the timer of operation %s is no longer stored", ErrConflict, operationID)
	}
	return nil, record, nil
}

// finishPreparation runs only the steps a recorded operation has not reached
// yet. The stored record supplies every value, so an expired relative deadline
// is not re-derived from this retry's clock.
func (a *App) finishPreparation(ctx context.Context, call model.AppToolCall, record *Record) (any, error) {
	if record.Status != StatusPreparing {
		return responseFor(record), nil
	}
	var err error
	if record.Prepare.Step == stepCreated {
		record, err = a.subscribe(ctx, call, record.ID)
		if err != nil {
			return nil, err
		}
	}
	if record.Prepare.Step == stepSubscribed {
		record, err = a.arm(ctx, record.ID)
		if err != nil {
			return nil, err
		}
	}
	return responseFor(record), nil
}

type setRequest struct {
	ID   string
	Mode string
	Kind model.ScheduleKind
	Spec ScheduleSpec
	Note string
	Data json.RawMessage
}

func parseSetArgs(args json.RawMessage) (setRequest, error) {
	var in setArgs
	if err := decodeArgs(args, &in); err != nil {
		return setRequest{}, err
	}
	if in.ID != "" {
		validatedID, err := model.ValidateSlug(in.ID)
		if err != nil {
			return setRequest{}, fmt.Errorf("%w: timer %v", ErrInvalidSchedule, err)
		}
		in.ID = validatedID
	}
	present := 0
	for _, field := range []*string{in.At, in.In, in.Every, in.Cron} {
		if field != nil {
			present++
		}
	}
	if present != 1 {
		return setRequest{}, fmt.Errorf("%w: exactly one of at, in, every or cron is required", ErrInvalidSchedule)
	}
	request := setRequest{ID: in.ID, Note: strings.TrimSpace(in.Note), Mode: modeSession}
	switch strings.TrimSpace(in.Target) {
	case "", "session":
		request.Mode = modeSession
	case "agent":
		request.Mode = modeAgent
	default:
		return setRequest{}, fmt.Errorf("%w: target must be session or agent", ErrInvalidSchedule)
	}
	if len(request.Note) > maxNoteBytes {
		return setRequest{}, fmt.Errorf("%w: note exceeds %d bytes", ErrStoreFull, maxNoteBytes)
	}
	if data := bytes.TrimSpace(in.Data); len(data) > 0 {
		if !json.Valid(data) {
			return setRequest{}, fmt.Errorf("%w: data must be valid JSON", ErrInvalidSchedule)
		}
		if len(data) > maxDataBytes {
			return setRequest{}, fmt.Errorf("%w: data exceeds %d bytes", ErrStoreFull, maxDataBytes)
		}
		if string(data) != "null" {
			request.Data = json.RawMessage(data)
		}
	}
	switch {
	case in.At != nil:
		at, err := time.Parse(time.RFC3339, strings.TrimSpace(*in.At))
		if err != nil {
			return setRequest{}, fmt.Errorf("%w: at must be an RFC 3339 time: %v", ErrInvalidSchedule, err)
		}
		if at.Before(time.Now().Add(time.Second)) {
			return setRequest{}, fmt.Errorf("%w: at must be at least one second in the future", ErrInvalidSchedule)
		}
		request.Kind = model.ScheduleKindAt
		request.Spec.At = at.UTC()
	case in.In != nil:
		delay, err := positiveDuration(*in.In)
		if err != nil {
			return setRequest{}, fmt.Errorf("%w: in %v", ErrInvalidSchedule, err)
		}
		request.Kind = model.ScheduleKindAt
		request.Spec.In = delay
	case in.Every != nil:
		every, err := positiveDuration(*in.Every)
		if err != nil {
			return setRequest{}, fmt.Errorf("%w: every %v", ErrInvalidSchedule, err)
		}
		request.Kind = model.ScheduleKindInterval
		request.Spec.Every = every
	case in.Cron != nil:
		expr := strings.TrimSpace(*in.Cron)
		if expr == "" || len(expr) > 256 {
			return setRequest{}, fmt.Errorf("%w: cron must be a non-empty expression", ErrInvalidSchedule)
		}
		request.Kind = model.ScheduleKindCron
		request.Spec.Cron = expr
	}
	return request, nil
}

func positiveDuration(raw string) (time.Duration, error) {
	duration, err := time.ParseDuration(strings.TrimSpace(raw))
	if err != nil {
		return 0, fmt.Errorf("must be a duration such as 30m: %v", err)
	}
	if duration < time.Second {
		return 0, fmt.Errorf("must be at least one second")
	}
	return duration, nil
}

// subscribe creates the caller-owned subscription that receives this timer's
// events. Its identity is fixed, so a retry adopts the existing record instead
// of creating a second rule; the caller scope refuses an owner the caller does
// not have.
func (a *App) subscribe(ctx context.Context, call model.AppToolCall, timerID string) (*Record, error) {
	var record *Record
	if _, err := a.transact(ctx, func(doc *document) (bool, error) {
		record = findTimer(doc, timerID)
		if record == nil {
			return false, fmt.Errorf("%w: timer %s is no longer stored", ErrNotFound, timerID)
		}
		return false, nil
	}); err != nil {
		return nil, err
	}
	request := model.SubscriptionRequest{
		ID:   subscriptionID(record.ID),
		App:  AppID,
		Mode: record.Mode,
		Filters: []model.Condition{
			{Path: "type", Op: "eq", Value: json.RawMessage(`"` + EventType + `"`)},
			{Path: "data.timer_id", Op: "eq", Value: quoteJSON(record.ID)},
		},
	}
	if record.Mode == modeAgent {
		request.NewSessionSetup = &model.NewSessionSetup{Instruction: newSessionInstruction()}
	}
	sub, err := call.Scope.Subscribe(ctx, request)
	if err != nil {
		a.recordPrepareError(ctx, timerID, "subscribe: "+err.Error())
		return nil, err
	}
	var updated *Record
	if _, err := a.transact(ctx, func(doc *document) (bool, error) {
		record = findTimer(doc, timerID)
		if record == nil {
			return false, fmt.Errorf("%w: timer %s is no longer stored", ErrNotFound, timerID)
		}
		updated = record
		if record.Prepare.Step != stepCreated {
			return false, nil
		}
		record.Prepare.Step = stepSubscribed
		record.Prepare.SubscriptionID = sub.ID
		record.Prepare.LastError = ""
		record.UpdatedAt = time.Now().UTC()
		record.Rev++
		return true, nil
	}); err != nil {
		return nil, err
	}
	return updated, nil
}

// arm registers the App-owned schedule and commits the timer as armed. The
// schedule's operation identity is derived from the caller's operation, so a
// retried call replays the original registration instead of arming a second
// timer; the background App scope is what makes a recurring kind legal.
func (a *App) arm(ctx context.Context, timerID string) (*Record, error) {
	scope, err := a.boundScope()
	if err != nil {
		return nil, err
	}
	var record *Record
	if _, err := a.transact(ctx, func(doc *document) (bool, error) {
		record = findTimer(doc, timerID)
		if record == nil {
			return false, fmt.Errorf("%w: timer %s is no longer stored", ErrNotFound, timerID)
		}
		return false, nil
	}); err != nil {
		return nil, err
	}
	receipt, err := scope.Schedule(ctx, model.ScheduleRequest{
		Kind:        record.Kind,
		At:          record.Spec.At,
		In:          record.Spec.In,
		Every:       record.Spec.Every,
		Cron:        record.Spec.Cron,
		Payload:     payloadFor(record.ID),
		OperationID: record.Prepare.OperationID,
	})
	if err != nil {
		a.recordPrepareError(ctx, timerID, "schedule: "+err.Error())
		return nil, err
	}
	var updated *Record
	if _, err := a.transact(ctx, func(doc *document) (bool, error) {
		record = findTimer(doc, timerID)
		if record == nil {
			return false, fmt.Errorf("%w: timer %s is no longer stored", ErrNotFound, timerID)
		}
		updated = record
		if record.Prepare.Step != stepSubscribed {
			return false, nil
		}
		record.Prepare.Step = stepArmed
		record.Prepare.ScheduleID = receipt.ID
		record.Prepare.LastError = ""
		record.DueAt = receipt.NextFireAt.UTC()
		record.Status = StatusArmed
		record.UpdatedAt = time.Now().UTC()
		record.Rev++
		if op := opForTimer(doc, record.ID); op != nil {
			result, err := json.Marshal(responseFor(record))
			if err != nil {
				return false, err
			}
			op.Result = result
		}
		return true, nil
	}); err != nil {
		return nil, err
	}
	return updated, nil
}

// cancel stops future occurrences of one timer the caller owns. The schedule is
// retired first as a tombstone, then the record is committed as cancelled; a
// retry finishes either half. A claimed occurrence is never rolled back.
func (a *App) cancel(ctx context.Context, call model.AppToolCall, args json.RawMessage) (any, error) {
	if call.Scope == nil {
		return nil, fmt.Errorf("%w: a timer tool call requires the caller's scope", model.ErrForbidden)
	}
	caller := callerOf(call.Scope)
	var in cancelArgs
	if err := decodeArgs(args, &in); err != nil {
		return nil, err
	}
	timerID := strings.TrimSpace(in.ID)
	if timerID == "" {
		return nil, fmt.Errorf("%w: id is required", ErrNotFound)
	}
	var record *Record
	if _, err := a.transact(ctx, func(doc *document) (bool, error) {
		record = findTimer(doc, timerID)
		return false, nil
	}); err != nil {
		return nil, err
	}
	if record == nil || !ownedBy(caller, record) {
		return nil, fmt.Errorf("%w: %s", ErrNotFound, timerID)
	}
	scope, err := a.boundScope()
	if err != nil {
		return nil, err
	}
	scheduleID := record.Prepare.ScheduleID
	if scheduleID == "" && record.Prepare.Step == stepSubscribed && record.Prepare.OperationID != "" {
		// The crash that lost the id happened between the registration and
		// recording it. Replaying the registration returns the scheduler's own
		// receipt instead of arming a second timer, so the row can still be
		// retired before it fires.
		receipt, err := scope.Schedule(ctx, scheduleRequestFor(record))
		if err != nil {
			return nil, fmt.Errorf("timer_cancel: %w", err)
		}
		scheduleID = receipt.ID
	}
	if scheduleID != "" {
		if err := scope.CancelSchedule(ctx, scheduleID); err != nil && !isScheduleAbsent(err) {
			return nil, fmt.Errorf("timer_cancel: %w", err)
		}
	}
	cancelledAt := time.Now().UTC()
	var updated *Record
	if _, err := a.transact(ctx, func(doc *document) (bool, error) {
		record = findTimer(doc, timerID)
		if record == nil || !ownedBy(caller, record) {
			return false, fmt.Errorf("%w: %s", ErrNotFound, timerID)
		}
		if record.Status == StatusCancelled {
			updated = record
			return false, nil
		}
		record.Status = StatusCancelled
		record.TerminalAt = cancelledAt
		record.UpdatedAt = cancelledAt
		record.Rev++
		updated = record
		return true, nil
	}); err != nil {
		return nil, err
	}
	result := responseFor(updated)
	result.SubscriptionRetained = updated.Prepare.SubscriptionID != ""
	return result, nil
}

// list returns timers owned by the calling session or its stable owner.
func (a *App) list(ctx context.Context, call model.AppToolCall, args json.RawMessage) (any, error) {
	if call.Scope == nil {
		return nil, fmt.Errorf("%w: a timer tool call requires the caller's scope", model.ErrForbidden)
	}
	caller := callerOf(call.Scope)
	var in listArgs
	if err := decodeArgs(args, &in); err != nil {
		return nil, err
	}
	status := strings.TrimSpace(in.Status)
	if status == "" {
		status = "active"
	}
	if status != "active" && status != "all" {
		return nil, fmt.Errorf("%w: status must be active or all", ErrInvalidSchedule)
	}

	var records []*Record
	if _, err := a.transact(ctx, func(doc *document) (bool, error) {
		for _, record := range doc.Timers {
			if !ownedBy(caller, record) {
				continue
			}
			if status == "active" && (record.Status == StatusFired || record.Status == StatusCancelled) {
				continue
			}
			snapshot := *record
			records = append(records, &snapshot)
		}
		return false, nil
	}); err != nil {
		return nil, err
	}

	sort.Slice(records, func(i, j int) bool {
		if !records[i].CreatedAt.Equal(records[j].CreatedAt) {
			return records[i].CreatedAt.Before(records[j].CreatedAt)
		}
		return records[i].ID < records[j].ID
	})
	timers := make([]TimerSummary, 0, len(records))
	for _, record := range records {
		timers = append(timers, summaryFor(record))
	}
	return ListResponse{Timers: timers}, nil
}

func isScheduleAbsent(err error) bool {
	return errors.Is(err, model.ErrScheduleAbsent)
}

// ownedBy reports whether the caller may act on this timer: the session that
// created it, or a session of the same stable owner. Nobody else learns it exists.
func ownedBy(caller CallerRef, record *Record) bool {
	if record.Caller.SessionID != "" && record.Caller.SessionID == caller.SessionID {
		return true
	}
	return caller.OwnerID != "" && record.Caller.OwnerID != "" && caller.OwnerID == record.Caller.OwnerID
}

// recordPrepareError keeps a failed step visible on the timer without changing
// what is known to have happened.
func (a *App) recordPrepareError(ctx context.Context, timerID, message string) {
	_, _ = a.transact(ctx, func(doc *document) (bool, error) {
		record := findTimer(doc, timerID)
		if record == nil || record.Status != StatusPreparing {
			return false, nil
		}
		record.Prepare.LastError = message
		record.UpdatedAt = time.Now().UTC()
		record.Rev++
		return true, nil
	})
}

func opForTimer(doc *document, timerID string) *OpRecord {
	for _, op := range doc.Ops {
		if op.TimerID == timerID {
			return op
		}
	}
	return nil
}

// operationKey is the retry identity of one tool call, and the same value is the
// scheduler's registration identity for the timer it creates. Without a
// transport operation id there is no key, and a retried call is a new timer by
// design instead of a guessed duplicate.
func operationKey(tool string, caller CallerRef) string {
	if strings.TrimSpace(caller.OperationID) == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(tool + "\x00" + caller.SessionID + "\x00" + caller.OperationID))
	return hex.EncodeToString(sum[:])
}

func operationIdentity(tool string, caller CallerRef, args json.RawMessage) (string, string, error) {
	requestHash, err := canonicalHash(args)
	if err != nil {
		return "", "", err
	}
	return operationKey(tool, caller), requestHash, nil
}

// canonicalHash returns the versioned recursive canonical hash ("c1:<hex>")
// of the request object with object keys sorted at every depth and exact
// number literals preserved, so a reordered retry converges and a changed value
// does not.
func canonicalHash(args json.RawMessage) (string, error) {
	if len(bytes.TrimSpace(args)) == 0 {
		args = json.RawMessage(`{}`)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(args, &fields); err != nil {
		return "", fmt.Errorf("%w: %v", ErrInvalidSchedule, err)
	}
	hash, err := canonicaljson.Hash(args)
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrInvalidSchedule, err)
	}
	return hash, nil
}

// legacyCanonicalHash preserves the pre-c1 hash calculation (top-level keys
// sorted only) so in-flight retries against unprefixed OpRecord.ReqHash
// entries never falsely conflict across upgrade.
func legacyCanonicalHash(args json.RawMessage) (string, error) {
	if len(bytes.TrimSpace(args)) == 0 {
		args = json.RawMessage(`{}`)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(args, &fields); err != nil {
		return "", fmt.Errorf("%w: %v", ErrInvalidSchedule, err)
	}
	canonical, err := json.Marshal(fields)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(canonical)
	return hex.EncodeToString(sum[:]), nil
}

// matchCanonicalHash checks a stored OpRecord.ReqHash against the incoming
// request using canonical comparison for c1:-prefixed hashes and legacy
// comparison for unprefixed hashes.
func matchCanonicalHash(stored, current string, args json.RawMessage) bool {
	if canonicaljson.IsCanonical(stored) {
		return stored == current
	}
	legacy, err := legacyCanonicalHash(args)
	if err != nil {
		return false
	}
	return stored == legacy
}

func subscriptionID(timerID string) string { return "timer.sub." + timerID }

func payloadFor(timerID string) json.RawMessage {
	payload, _ := json.Marshal(struct {
		TimerID string `json:"timer_id"`
	}{TimerID: timerID})
	return payload
}

// newSessionInstruction is the fixed instruction a launched session receives.
// The event itself carries the note and data, so the instruction only tells the
// session how to read it.
func newSessionInstruction() string {
	return "A timer you scheduled has fired. Read its event with amg_open and act on the timer note and data."
}

func quoteJSON(value string) json.RawMessage {
	raw, _ := json.Marshal(value)
	return raw
}

// callerOf copies the transport identity Core bound into the domain's record
// type. Tool arguments never contribute to it.
func callerOf(scope model.ToolCallScope) CallerRef {
	ref := scope.Caller()
	return CallerRef{SessionID: ref.SessionID, OwnerID: ref.OwnerID, OperationID: ref.OperationID}
}
