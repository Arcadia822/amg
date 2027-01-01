package core

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/arcadia/amg/pkg/model"
	nats "github.com/nats-io/nats.go"
)

// Ingest admits an event at Core's trusted boundary. Transport adapters and
// internal composition call it after their own verification established the source;
// an App publishing through its own scope enters through publishScoped, which
// re-derives identity after normalization instead of trusting it.
func (s *Service) Ingest(ctx context.Context, event model.Event) (model.Event, error) {
	return s.ingest(ctx, event, nil)
}

// appSourcePlatform is the one source platform Core stamps on events an App
// publishes through its own scope. Source metadata is gateway-owned: an App never
// declares its own verification or platform, so a publication through an App scope
// can never pass itself off as a verified system entry (the agent channel, a signed
// third-party webhook, or a trusted Inbox composition). Those entries keep their own
// trusted context because they build the source after their own check instead of
// publishing through this scope.
const appSourcePlatform = "app"

// publishScoped admits one event an App published through its own scope. Core
// owns identity on both sides of normalization: the ordinary source descriptor is
// applied before the catalog normalizer runs, so its trust gate treats the body as
// an unverified external publication (a system "from" stays refused), and the
// binding and descriptor are re-derived afterwards, so a normalizer that writes
// them is overridden. A normalized event that names another App is refused rather
// than silently rewritten. A normalizer may shape the payload, type and summary;
// it never gets a channel to write identity.
func (s *Service) publishScoped(ctx context.Context, appID string, event model.Event) (model.Event, error) {
	ctx = context.WithValue(ctx, appPublicationKey{}, appID)
	resourceID := event.ResourceID
	event.Source.Platform = appSourcePlatform
	event.Source.Verified = false
	return s.ingest(ctx, event, func(normalized model.Event) (model.Event, error) {
		if bound := strings.TrimSpace(normalized.AppID); bound != "" && bound != appID {
			return normalized, fmt.Errorf("%w: app scope %q cannot publish an event normalized for app %q", ErrForbidden, appID, bound)
		}
		normalized.AppID = appID
		if normalized.ResourceID != resourceID {
			return normalized, fmt.Errorf("%w: normalization cannot replace concrete resource identity", ErrForbidden)
		}
		normalized.Source.Platform = appSourcePlatform
		normalized.Source.Verified = false
		return normalized, nil
	})
}

// ingest admits one event: normalize, authorize the publication, deduplicate,
// publish to JetStream, then index and distribute it. The publish -> checkpoint ->
// index pipeline is serialized by pipelineMu so the persistent checkpoint always
// advances strictly in stream order.
//
// Only that pipeline holds the lock. The external work an admission selects - waiter
// wakeups, behavior dispatches and runtime creation requests - is queued as one turn
// while the lock is still held, so the queue is in stream order, and a single worker
// drains it after the lock is released. A behavior may therefore publish through an
// App context: that publication queues its own turn behind the events already queued
// and returns its admission result, so it can neither overtake them nor wait for a
// turn only it could dispatch.
func (s *Service) ingest(ctx context.Context, event model.Event, afterNormalize func(model.Event) (model.Event, error)) (model.Event, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return event, ErrClosed
	}
	s.mu.Unlock()

	s.pipelineMu.Lock()
	admitted, batches, err := s.admitLocked(ctx, event, afterNormalize)
	var turn *dispatchTurn
	if len(batches) > 0 {
		s.deliveryWG.Add(dispatchRuntimeCount(batches))
		// The queued turn must outlive the admitting call: a behavior may publish
		// with a context it cancels on return, and the caller of Publish may cancel
		// as soon as the admission is back. Values still come from the admitting
		// context, but cancellation is bounded by the service lifetime instead.
		turn = &dispatchTurn{
			ctx:     dispatchContext{values: ctx, lifetime: s.ctx},
			batches: batches,
			done:    make(chan struct{}),
		}
		s.dispatchMu.Lock()
		s.dispatchQ = append(s.dispatchQ, turn)
		s.dispatchMu.Unlock()
		s.dispatchWG.Add(1)
		s.wakeDispatch()
	}
	s.pipelineMu.Unlock()

	if turn == nil {
		return admitted, err
	}
	if inDispatchTurn(ctx) {
		// A publication made from inside a behavior owns its admission, not the turn
		// it is already running in: it is queued after the events that were already
		// queued and returns now, so it can neither overtake them nor wait on itself.
		return admitted, err
	}
	<-turn.done
	return admitted, err
}

// dispatchTurn is the external work one committed sequence selected, waiting to be
// drained in stream order by the dispatch worker.
type dispatchTurn struct {
	ctx     context.Context
	batches []dispatchBatch
	done    chan struct{}
}

// dispatchContext keeps the values of the admitting context but not its
// cancellation: a caller may cancel right after Publish returns, while the queued
// turn still has to run and record its results. Only the service lifetime bounds it,
// which is also what lets Close cancel in-flight dispatches.
type dispatchContext struct {
	values   context.Context
	lifetime context.Context
}

func (c dispatchContext) Deadline() (time.Time, bool) { return c.lifetime.Deadline() }
func (c dispatchContext) Done() <-chan struct{}       { return c.lifetime.Done() }
func (c dispatchContext) Err() error                  { return c.lifetime.Err() }
func (c dispatchContext) Value(key any) any           { return c.values.Value(key) }

// wakeDispatch nudges the worker without ever blocking an admission.
func (s *Service) wakeDispatch() {
	select {
	case s.dispatchWake <- struct{}{}:
	default:
	}
}

// dispatchLoop drains queued turns one at a time. It stops only when Close has
// stopped new work and every registered turn has been dispatched, which is what
// keeps Close from closing the database under a live dispatch.
func (s *Service) dispatchLoop() {
	for {
		s.dispatchMu.Lock()
		if len(s.dispatchQ) == 0 {
			s.dispatchMu.Unlock()
			select {
			case <-s.dispatchWake:
				continue
			case <-s.dispatchStop:
				return
			}
		}
		turn := s.dispatchQ[0]
		s.dispatchQ[0] = nil
		s.dispatchQ = s.dispatchQ[1:]
		s.dispatchMu.Unlock()

		s.dispatchBatches(turn.ctx, turn.batches)
		close(turn.done)
		s.dispatchWG.Done()
	}
}

// dispatchBatch is the external work one committed sequence selected. Keeping one
// batch per sequence, instead of grouping tasks by kind, is what keeps an earlier
// event's notification observable to its own behavior but never to a later event's.
type dispatchBatch struct {
	notify   []notifyTask
	behavior []dispatchTask
	runtime  []runtimeTask
}

// dispatchTurnKey marks the context a behavior dispatch runs with, so a publication
// made from that behavior is recognised as nested and is queued instead of waited on.
type dispatchTurnKey struct{}

func inDispatchTurn(ctx context.Context) bool {
	turn, _ := ctx.Value(dispatchTurnKey{}).(bool)
	return turn
}

// dispatchBatches runs one admitted event's external work in sequence order. The
// worker is the only caller, so batches never run alongside another admission's, no
// pipeline lock is held, and a behavior may publish again through an App scope.
// Results are still recorded synchronously and in order.
func (s *Service) dispatchBatches(ctx context.Context, batches []dispatchBatch) {
	turnCtx := context.WithValue(ctx, dispatchTurnKey{}, true)
	for _, batch := range batches {
		for _, task := range batch.notify {
			if task.suppress {
				continue
			}
			if task.sessionID == "" && task.ownerID != "" {
				s.holdUndeliveredNotificationForOwner(task.ownerID, &task.notification, task.eventIDs, "no_active_owner_session")
				continue
			}
			s.notifyWaiters(task.sessionID, &task.notification, task.eventIDs)
		}
		s.runBehaviors(turnCtx, batch.behavior)
		s.deliverRuntimeRequests(batch.runtime)
	}
}

// dispatchRuntimeCount reports how many runtime delivery credits the batches owe.
// The admitting caller registers them while it still holds the pipeline lock.
func dispatchRuntimeCount(batches []dispatchBatch) int {
	count := 0
	for _, batch := range batches {
		count += len(batch.runtime)
	}
	return count
}

// admitLocked runs the serialized admission pipeline. It indexes the event, closes
// every earlier unindexed sequence first, and collects the external work the
// committed sequences selected, one batch per sequence in stream order. The caller
// holds pipelineMu and registers the batch work before releasing it.
func (s *Service) admitLocked(ctx context.Context, event model.Event, afterNormalize func(model.Event) (model.Event, error)) (model.Event, []dispatchBatch, error) {
	// Close may have run while we were queued behind the pipeline lock.
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return event, nil, ErrClosed
	}
	s.mu.Unlock()

	var batches []dispatchBatch

	if s.catalog != nil && event.AppID != "" {
		normalized, err := s.catalog.Normalize(event.AppID, event)
		if err != nil {
			return event, nil, fmt.Errorf("%w: normalize failed: %v", ErrAdmissionRejected, err)
		}
		event = normalized
	}
	// Identity is Core's, not the catalog's: a normalizer shapes the payload, type
	// and summary, and whatever it wrote into the binding or the source descriptor is
	// re-derived here from the entry point that admitted the event.
	if afterNormalize != nil {
		rebound, err := afterNormalize(event)
		if err != nil {
			return event, nil, err
		}
		event = rebound
	}
	// The Task App is not an ordinary publisher. Its Events carry private
	// audiences and exact delivery facts that only the Task-App-scoped targeted
	// surface can compute, so a raw publication into it is refused here instead of
	// becoming a schema-valid Event no one could authorize.
	if strings.EqualFold(strings.TrimSpace(event.AppID), taskAppID) {
		return event, nil, fmt.Errorf("%w: Task App events are published only through the Task-App-scoped targeted surface", ErrAdmissionRejected)
	}
	// A profile-bound Event gets its private audience from the App's own binding
	// state before authorization, deduplication or append. A sender can never
	// choose it, and a publication the binding refuses never becomes an Event.
	if audienceEvent, err := s.resolveInboxAudience(ctx, event); err != nil {
		return event, nil, err
	} else {
		event = audienceEvent
	}
	if resourceEvent, err := s.resolveResourceAudience(ctx, event); err != nil {
		return event, nil, err
	} else {
		event = resourceEvent
	}

	// The publication itself is authorized before anything is deduplicated, published
	// or stored: the App that owns the target decides whether this caller may put an
	// event there, and a protected App without an authorizer is closed rather than
	// accepting an anonymous event. The request names the App and the channel the
	// normalized event actually carries - the same shared authorization every other
	// entry point asks - so authority over one resource never becomes authority over
	// another's. An App no catalog declares keeps the public behavior it had, because
	// Core owns no rule that could prove it protected, and reading the stored event
	// stays a separate decision: a publisher learns nothing it could not already read.
	protectedApp := false
	if event.AppID != "" {
		s.mu.Lock()
		publishAccess := model.AccessContextFrom(ctx)
		publishAccess.ResourceID = event.ResourceID
		ctx = model.WithAccessContext(ctx, publishAccess)
		_, publishErr := s.authorizePublish(ctx, event.AppID, event.Channel)
		if app, declared := s.catalogAppLocked(event.AppID); declared {
			protectedApp = app.Protected
		}
		s.mu.Unlock()
		if publishErr != nil {
			return event, nil, fmt.Errorf("%w: %w", ErrAdmissionRejected, publishErr)
		}
	}

	// Inbound timestamps are never trusted: the gateway stamps reception.
	event.ReceivedAt = time.Now().UTC()
	if event.ID == "" {
		event.ID = generateID("evt")
	}
	if event.OccurredAt.IsZero() || event.OccurredAt.After(event.ReceivedAt) {
		event.OccurredAt = event.ReceivedAt
	}
	if validator, ok := s.catalog.(model.AppEventValidator); ok && validator != nil {
		if err := validator.ValidateEvent(event.AppID, event); err != nil {
			// The App's compiled root schema is the same admission every publisher
			// gets: a rejected envelope creates no event, no notification and no
			// trigger, and "it came from this App" is never a substitute.
			return event, nil, fmt.Errorf("event envelope rejected by app %q schema: %w", event.AppID, err)
		}
	} else if protectedApp {
		// A protected App owes structural admission as well as the credential gate:
		// authorization answers who may publish, never what may be published. A
		// catalog that declares protection but provides no compiled root schema
		// cannot prove the envelope, so the gateway fails closed instead of skipping
		// the check. An App that declares no protection keeps the public behavior it
		// had, because Core owns no rule that would make its body structural.
		return event, nil, fmt.Errorf("protected app %q admits no event: the catalog provides no schema validation: %w", event.AppID, ErrForbidden)
	}

	// Admission sanitizes the caller-supplied source before anything is published or
	// stored. A published payload may carry arbitrary opaque Data, but the source
	// descriptor is gateway metadata and must never retain a credential a caller
	// smuggled into it: an Authorization, Cookie, proxy-authorization or session
	// header would otherwise be replayed to every reader of the retained event.
	event.Source.Headers = sanitizeSourceHeaders(event.Source.Headers)

	cutoff := time.Now().UTC().Add(-s.retention)

	if event.DedupKey != "" {
		var existing model.Event
		var summaryJSON, sourceJSON string
		var jsSeq uint64
		err := s.db.QueryRowContext(ctx, `
			SELECT id, app_id, type, channel, dedup_key, merge_key, occurred_at, received_at, summary_json, source_json, js_seq, resource_id, audience_mode, audience_key
			FROM events
			WHERE app_id = ? AND dedup_key = ? AND received_at >= ?
		`, event.AppID, event.DedupKey, cutoff).Scan(
			&existing.ID, &existing.AppID, &existing.Type, &existing.Channel,
			&existing.DedupKey, &existing.MergeKey, &existing.OccurredAt,
			&existing.ReceivedAt, &summaryJSON, &sourceJSON, &jsSeq, &existing.ResourceID, &existing.AudienceMode, &existing.AudienceKey,
		)
		if err == nil {
			_ = json.Unmarshal([]byte(summaryJSON), &existing.Summary)
			_ = json.Unmarshal([]byte(sourceJSON), &existing.Source)
			rawMsg, jsErr := s.js.GetMsg("AMG_EVENTS", jsSeq)
			if jsErr != nil {
				return event, nil, fmt.Errorf("failed to fetch deduplicated event payload from jetstream: %w", jsErr)
			}
			var fullEvt model.Event
			if unmarshalErr := json.Unmarshal(rawMsg.Data, &fullEvt); unmarshalErr != nil {
				return event, nil, fmt.Errorf("failed to unmarshal deduplicated event payload: %w", unmarshalErr)
			}
			existing.Data = fullEvt.Data
			existing.CorrelationID = fullEvt.CorrelationID
			existing.ReplyTo = fullEvt.ReplyTo
			if conflictErr := dedupEventPayloadConflict(existing, event, model.AccessContextFrom(ctx).OperationID); conflictErr != nil {
				return event, nil, conflictErr
			}
			return existing, nil, nil
		} else if !errors.Is(err, sql.ErrNoRows) {
			return event, nil, fmt.Errorf("failed to query dedup: %w", err)
		}
	}
	if frozen, err := s.ensureResourceAdmission(ctx, event); err != nil {
		return event, nil, err
	} else {
		event = frozen
	}

	// The durable profile admission is written only for an Event that survived
	// authorization, schema admission and deduplication, under its final stable
	// Event ID: a repeated attempt therefore stores one row instead of one per
	// try, and a deduplicated publication creates none.
	if event.AudienceMode == model.AudienceModeProfile && event.AppID == "inbox" {
		if err := s.ensureInboxProfileAdmission(ctx, event); err != nil {
			return event, nil, err
		}
	}

	subj := fmt.Sprintf("amg.events.%s.%s", event.AppID, event.Type)
	msg := nats.NewMsg(subj)
	msgBytes, err := json.Marshal(event)
	if err != nil {
		return event, nil, fmt.Errorf("failed to marshal event: %w", err)
	}
	msg.Data = msgBytes
	if event.DedupKey != "" {
		msg.Header.Set("Nats-Msg-Id", fmt.Sprintf("%s:%s", event.AppID, event.DedupKey))
	} else {
		msg.Header.Set("Nats-Msg-Id", fmt.Sprintf("%s:%s", event.AppID, event.ID))
	}

	pubAck, err := s.js.PublishMsg(msg)
	if err != nil {
		return event, nil, fmt.Errorf("jetstream publish failed: %w", err)
	}

	if pubAck.Duplicate {
		// The message is already in JetStream but this attempt must still guarantee
		// it ends up indexed: an earlier attempt may have published successfully and
		// then failed before indexing. Complete it in strict order first. Recovery
		// restores local state only, so it selects no external work.
		rawMsg, jsErr := s.js.GetMsg("AMG_EVENTS", pubAck.Sequence)
		if jsErr != nil {
			return event, nil, fmt.Errorf("failed to fetch duplicate pubAck original payload: %w", jsErr)
		}
		var origEvt model.Event
		if unmarshalErr := json.Unmarshal(rawMsg.Data, &origEvt); unmarshalErr != nil {
			return event, nil, fmt.Errorf("failed to unmarshal duplicate pubAck original payload: %w", unmarshalErr)
		}
		if _, catchUpErr := s.catchUpToSeq(ctx, pubAck.Sequence, cutoff, modeRecovery); catchUpErr != nil {
			return origEvt, nil, fmt.Errorf("failed to complete duplicate admission at seq %d: %w", pubAck.Sequence, catchUpErr)
		}
		if conflictErr := dedupEventPayloadConflict(origEvt, event, model.AccessContextFrom(ctx).OperationID); conflictErr != nil {
			return event, nil, conflictErr
		}
		return origEvt, nil, nil
	}

	jsSeq := pubAck.Sequence

	// Never bypass an unindexed sequence: close every earlier gap first, then
	// index this event. The checkpoint therefore advances strictly by one.
	if jsSeq > 1 {
		gapBatches, catchUpErr := s.catchUpToSeq(ctx, jsSeq-1, cutoff, modeAdmission)
		batches = append(batches, gapBatches...)
		if catchUpErr != nil {
			return event, batches, fmt.Errorf("failed to catch up gaps before sequence %d: %w", jsSeq, catchUpErr)
		}
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return event, batches, fmt.Errorf("failed to begin ingest tx: %w", err)
	}

	ownNotify, ownDispatch, ownRuntime, err := s.dispatchAndIndexTx(ctx, tx, jsSeq, event, cutoff, modeAdmission)
	if err != nil {
		_ = tx.Rollback()
		return event, batches, err
	}

	if err := tx.Commit(); err != nil {
		return event, batches, fmt.Errorf("failed to commit ingest tx: %w", err)
	}

	if len(ownNotify)+len(ownDispatch)+len(ownRuntime) > 0 {
		batches = append(batches, dispatchBatch{notify: ownNotify, behavior: ownDispatch, runtime: ownRuntime})
	}

	return event, batches, nil
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

// compactStrings trims and drops empty entries, so a stored list never carries
// blank identifiers.
func compactStrings(values []string) []string {
	out := []string{}
	for _, value := range values {
		if trimmed := strings.TrimSpace(value); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

// workspacesEquivalent compares the configured target workspace identities.
// Only the Runtime interprets relative paths and expands a target's home directory.
func workspacesEquivalent(a, b string) bool {
	return strings.TrimSpace(a) == strings.TrimSpace(b)
}

// stableOwnerID derives the durable owner identity of a session that registered no
// owner of its own: one harness plus one target workspace literal always resolve to
// the same identity, so a later session of that context is the same owner on any
// host that derives it. An incomplete context yields no identity rather than a
// shared placeholder, and the raw workspace decides whether the context is complete
// at all: canonicalizing a missing one into "." would hand every unbound caller of
// one harness the same identity, and with it the authority to list and cancel
// another's durable subscriptions.
func stableOwnerID(harness, workspace string) string {
	harness = strings.TrimSpace(harness)
	workspace = strings.TrimSpace(workspace)
	if harness == "" || workspace == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(harness + "\x00" + filepath.Clean(workspace)))
	return "agent_" + hex.EncodeToString(sum[:8])
}

// launchRuntime reports the execution target a session inherited from its launch
// binding. A session that never recorded one has none, and its subscriptions fall
// back to the owner Agent's default rather than to a locally invented target.
func launchRuntime(session *model.Subscriber) string {
	if session == nil || session.LaunchSettings == nil {
		return ""
	}
	return strings.TrimSpace(session.LaunchSettings.Runtime)
}

// launchHarness and launchWorkspace report the launch context a session inherited
// from its binding, falling back to its registered harness and workspace.
func launchHarness(session *model.Subscriber) string {
	if session == nil {
		return ""
	}
	if session.LaunchSettings != nil && strings.TrimSpace(session.LaunchSettings.Harness) != "" {
		return strings.TrimSpace(session.LaunchSettings.Harness)
	}
	return strings.TrimSpace(session.Harness)
}

// launchWorkspace reports the workspace a session inherited from its binding,
// falling back to its registered workspace. The literal is the target's own path
// spelling: the runtime that owns the machine expands it, so the gateway neither
// rewrites it here nor when it freezes a snapshot from it.
func launchWorkspace(session *model.Subscriber) string {
	if session == nil {
		return ""
	}
	if session.LaunchSettings != nil && strings.TrimSpace(session.LaunchSettings.Workspace) != "" {
		return strings.TrimSpace(session.LaunchSettings.Workspace)
	}
	return strings.TrimSpace(session.Workspace)
}

// containsString reports membership for the small identifier lists the launch
// contract compares (declared harnesses of a runtime).
func containsString(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

// emptyJSONList reports whether a stored JSON list holds no entries, so a
// re-submitted empty list never counts as a configuration change.
func emptyJSONList(raw string) bool {
	return raw == "" || raw == "null" || raw == "[]"
}
