package core

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

// privateAudienceApps are the Apps whose retained history never falls back to
// App-wide delivery. The Task App publishes exclusively through the targeted
// surface, and its pre-targeted history is stamped with an explicit audience by
// the TaskStore migration; an Event of one of these Apps with no audience is a
// legacy row whose participants could not be proven, so it stays private.
var privateAudienceApps = []string{taskAppID}

// privateAudienceAppSQL renders privateAudienceApps as one SQL literal list.
func privateAudienceAppSQL() string {
	quoted := make([]string, 0, len(privateAudienceApps))
	for _, appID := range privateAudienceApps {
		quoted = append(quoted, "'"+appID+"'")
	}
	return strings.Join(quoted, ",")
}

// eventAudienceAllows reports whether one subscriber may see an Event under its
// private audience. An ordinary Event has no audience and stays App-wide; an
// Event of a private App without one is read by nobody.
func eventAudienceAllows(ctx context.Context, db rowQuerier, appID, subscriberID, eventID, mode, key string) (bool, error) {
	switch mode {
	case "":
		return !isPrivateAudienceApp(appID), nil
	case model.AudienceModeOwner:
		owner, err := audienceOwner(ctx, db, subscriberID)
		return owner != "" && owner == key, err
	case model.AudienceModeProfile:
		profile, ok, err := sessionProfileDB(ctx, db, subscriberID)
		if err != nil || !ok {
			return false, err
		}
		return profile.Matches(key), nil
	case model.AudienceModeExplicitSessions:
		var one int
		err := db.QueryRowContext(ctx, `SELECT 1 FROM event_audience WHERE event_id = ? AND session_id = ?`, eventID, subscriberID).Scan(&one)
		if err == sql.ErrNoRows {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		return true, nil
	default:
		return false, nil
	}
}

// isPrivateAudienceApp reports whether an App's Events are private by default.
func isPrivateAudienceApp(appID string) bool {
	for _, private := range privateAudienceApps {
		if strings.EqualFold(strings.TrimSpace(appID), private) {
			return true
		}
	}
	return false
}

// audienceVisibleEventsTx drops the collected Events of one delivery window the
// reader may no longer open under its private audience. A profile binding can
// land between collection and the window's close, and the aggregate that closes
// it must then carry only what the reader is still authorized to read.
func audienceVisibleEventsTx(ctx context.Context, tx *sql.Tx, subscriberID string, events []deliveryEventFact) ([]deliveryEventFact, error) {
	visible := make([]deliveryEventFact, 0, len(events))
	for _, event := range events {
		allowed, err := eventAudienceAllows(ctx, txDB{tx}, event.AppID, subscriberID, event.ID, event.AudienceMode, event.AudienceKey)
		if err != nil {
			return nil, err
		}
		if allowed {
			visible = append(visible, event)
		}
	}
	return visible, nil
}

// audiencePredicate is the SQL twin of eventAudienceAllows, applied before any
// listing or unread count can expose a row.
func audiencePredicate(ctx context.Context, db *sql.DB, subscriberID, alias string) (string, []any, error) {
	profile, ok, err := sessionProfileDB(ctx, db, subscriberID)
	if err != nil {
		return "", nil, err
	}
	key := ""
	if ok {
		key = profile.Key
	}
	owner, err := audienceOwner(ctx, db, subscriberID)
	if err != nil {
		return "", nil, err
	}
	clause := fmt.Sprintf(` AND ((%s.audience_mode = '' AND %s.app_id NOT IN (%s))`+
		` OR (%s.audience_mode = 'profile' AND %s.audience_key = ? AND ? != '')`+
		` OR (%s.audience_mode = 'owner' AND %s.audience_key = ? AND ? != '')`+
		` OR (%s.audience_mode = 'explicit_sessions' AND EXISTS (`+
		`SELECT 1 FROM event_audience ea WHERE ea.event_id = %s.id AND ea.session_id = ?)))`,
		alias, alias, privateAudienceAppSQL(), alias, alias, alias, alias, alias, alias)
	return clause, []any{key, key, owner, owner, subscriberID}, nil
}

func audienceOwner(ctx context.Context, db rowQuerier, subscriberID string) (string, error) {
	var owner string
	err := db.QueryRowContext(ctx, `SELECT CASE WHEN kind = 'agent' THEN id ELSE COALESCE(owner_id, '') END FROM subscribers WHERE id = ?`, subscriberID).Scan(&owner)
	if err == sql.ErrNoRows {
		return "", nil
	}
	return owner, err
}

type rowQuerier interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func sessionProfileDB(ctx context.Context, db rowQuerier, sessionID string) (model.SessionProfile, bool, error) {
	var owner, harness, workspace string
	err := db.QueryRowContext(ctx, `
		SELECT COALESCE(owner_id, ''), harness, workspace FROM subscribers WHERE id = ? AND kind = 'session'
	`, strings.TrimSpace(sessionID)).Scan(&owner, &harness, &workspace)
	if err == sql.ErrNoRows {
		return model.SessionProfile{}, false, nil
	}
	if err != nil {
		return model.SessionProfile{}, false, fmt.Errorf("failed to read subscriber profile: %w", err)
	}
	return model.NewSessionProfile(owner, harness, workspace), true, nil
}

// resolveInboxAudience asks the catalog's Inbox binding for the private
// audience a publication must carry. A binding that refuses the publication is
// an admission rejection, never a silent fallback to App-wide delivery.
func (s *Service) resolveInboxAudience(ctx context.Context, event model.Event) (model.Event, error) {
	resolver, ok := s.catalog.(model.EventAudienceResolver)
	if !ok || resolver == nil {
		return event, nil
	}
	audience, named, err := resolver.ResolveEventAudience(ctx, event.AppID, event.Channel)
	if err != nil {
		return event, fmt.Errorf("%w: %w", ErrAdmissionRejected, err)
	}
	if !named {
		return event, nil
	}
	event.AudienceMode = audience.Mode
	event.AudienceKey = audience.Key
	return event, nil
}

// bindInboxProfileLocked stamps every retained Event of one named Inbox with the
// bound profile audience and removes incompatible reader state. The caller holds
// s.mu; this method performs no service-lock acquisition itself.
func (s *Service) bindInboxProfileLocked(ctx context.Context, inboxID string, profile model.SessionProfile) error {
	if !profile.Complete() {
		return fmt.Errorf("%w: a profile binding requires owner, harness and workspace", ErrInvalid)
	}
	inboxID = strings.TrimSpace(inboxID)
	if inboxID == "" {
		return fmt.Errorf("%w: inbox id is required", ErrInvalid)
	}
	channel := "inbox." + inboxID
	now := time.Now().UTC()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to begin inbox binding tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO core_migrations (version, applied_at) VALUES (?, ?) ON CONFLICT(version) DO NOTHING
	`, "inbox.profile."+inboxID, now); err != nil {
		return fmt.Errorf("failed to record inbox binding: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE events SET audience_mode = ?, audience_key = ?
		WHERE app_id = 'inbox' AND channel = ? AND (audience_mode = '' OR audience_key != ?)
	`, model.AudienceModeProfile, profile.Key, channel, profile.Key); err != nil {
		return fmt.Errorf("failed to stamp inbox audience: %w", err)
	}

	// Drop every EventState and notification an incompatible Session acquired for
	// this inbox's messages. A pre-existing subscription may stay stored; it
	// simply receives no content.
	rows, err := tx.QueryContext(ctx, `
		SELECT DISTINCT es.subscriber_id
		FROM event_states es JOIN events e ON es.event_id = e.id
		WHERE e.app_id = 'inbox' AND e.channel = ?
	`, channel)
	if err != nil {
		return fmt.Errorf("failed to query inbox readers: %w", err)
	}
	var incompatible []string
	for rows.Next() {
		var sessionID string
		if err := rows.Scan(&sessionID); err != nil {
			rows.Close()
			return fmt.Errorf("failed to scan inbox reader: %w", err)
		}
		readerProfile, ok, err := sessionProfileDB(ctx, txDB{tx}, sessionID)
		if err != nil {
			rows.Close()
			return err
		}
		if !ok || !readerProfile.Matches(profile.Key) {
			incompatible = append(incompatible, sessionID)
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return fmt.Errorf("inbox reader rows error: %w", err)
	}
	rows.Close()
	for _, sessionID := range incompatible {
		if _, err := tx.ExecContext(ctx, `
			DELETE FROM notifications WHERE subscriber_id = ? AND event_id IN (
				SELECT id FROM events WHERE app_id = 'inbox' AND channel = ?
			);
			DELETE FROM event_states WHERE subscriber_id = ? AND event_id IN (
				SELECT id FROM events WHERE app_id = 'inbox' AND channel = ?
			);
		`, sessionID, channel, sessionID, channel); err != nil {
			return fmt.Errorf("failed to suppress incompatible inbox reader: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit inbox binding: %w", err)
	}
	if len(incompatible) > 0 {
		blocked := make(map[string]bool, len(incompatible))
		for _, sessionID := range incompatible {
			blocked[sessionID] = true
		}
		// Only the frames this cutover invalidates are dropped: an unrelated Task
		// message or control frame queued for the same session stays deliverable.
		affected := map[string]bool{}
		eventRows, queryErr := s.db.QueryContext(ctx, `
			SELECT id FROM events WHERE app_id = 'inbox' AND channel = ?
		`, channel)
		if queryErr == nil {
			for eventRows.Next() {
				var eventID string
				if eventRows.Scan(&eventID) == nil && eventID != "" {
					affected[eventID] = true
				}
			}
			eventRows.Close()
		}
		s.dropQueuedFrames(blocked, func(frame model.EndpointFrame) bool {
			return frame.Kind == model.EndpointFrameNotification && frame.Notification != nil && affected[frame.Notification.EventID]
		})
	}
	return nil
}

// BindInboxProfile is the startup/lifecycle wrapper used by the host wiring.
func (s *Service) BindInboxProfile(ctx context.Context, inboxID string, profile model.SessionProfile) error {
	s.pipelineMu.Lock()
	defer s.pipelineMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	return s.bindInboxProfileLocked(ctx, inboxID, profile)
}

// txDB adapts *sql.Tx to the narrow query shape sessionProfileDB needs.
type txDB struct{ tx *sql.Tx }

func (t txDB) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	return t.tx.QueryRowContext(ctx, query, args...)
}

// profileJSON is the private binding record Core keeps for one named Inbox. It
// is never exposed by an Event or a read.
type profileJSON struct {
	OwnerID   string `json:"owner_id"`
	Harness   string `json:"harness"`
	Workspace string `json:"workspace"`
	Key       string `json:"key"`
}

func decodeProfile(raw string) (model.SessionProfile, error) {
	var p profileJSON
	if err := json.Unmarshal([]byte(raw), &p); err != nil {
		return model.SessionProfile{}, err
	}
	return model.NewSessionProfile(p.OwnerID, p.Harness, p.Workspace), nil
}

// ensureInboxProfileAdmission records the durable admission row before a
// profile-bound Inbox Event is appended. Recovery then reconciles the Event by
// its stored profile audience through Core's Inbox branch, never by ordinary
// App-wide matching.
func (s *Service) ensureInboxProfileAdmission(ctx context.Context, event model.Event) error {
	envelope, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("failed to encode inbox event: %w", err)
	}
	sum := sha256.Sum256(envelope)
	inboxID := strings.TrimPrefix(event.Channel, "inbox.")
	now := time.Now().UTC()
	_, err = s.db.ExecContext(ctx, `
		INSERT INTO targeted_event_admissions (
			operation_id, payload_hash, event_id, app_id, event_type, dispatch_kind, inbox_id,
			receiver_subscription_id, receiver_revision, receiver_profile_generation, receiver_session_id,
			receipt_subscription_id, audience_mode, audience_key, audience_json, envelope_json, js_sequence,
			admission_state, live_delivery_state, result, reason, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, '', 0, '', '', '', ?, ?, '[]', ?, 0, ?, 'not_attempted', '', '', ?, ?)
		ON CONFLICT(operation_id) DO NOTHING
	`, event.ID, hex.EncodeToString(sum[:]), event.ID, event.AppID, event.Type, model.TargetedKindInboxProfile, inboxID,
		event.AudienceMode, event.AudienceKey, string(envelope), model.TargetedAdmissionPrepared, now, now)
	if err != nil {
		return fmt.Errorf("failed to prepare inbox profile admission: %w", err)
	}
	return nil
}

// AuthorizeTargetedAssignment is the Task-App-authorized dispatch of one already
// indexed or still-prepared assignment admission. The Task App calls it only
// after re-reading current Task status, deadline, effect state and receiver
// revision under the per-Task gate.
func (s *Service) AuthorizeTargetedAssignment(ctx context.Context, operationID string) (model.TargetedPublishResult, error) {
	s.pipelineMu.Lock()
	defer s.pipelineMu.Unlock()
	// The receiver fact is revalidated and its trigger recorded under the same
	// service lock that guards subscription edits, so the rule cannot change
	// between them. The lock is released before any Runtime delivery, because that
	// path takes the service lock itself and would otherwise deadlock.
	s.mu.Lock()
	serviceLocked := true
	releaseServiceLock := func() {
		if serviceLocked {
			serviceLocked = false
			s.mu.Unlock()
		}
	}
	defer releaseServiceLock()
	admission, err := s.targetedAdmission(ctx, operationID)
	if err != nil {
		return model.TargetedPublishResult{}, err
	}
	if admission == nil {
		return model.TargetedPublishResult{Status: model.TargetedResultRejected, Reason: "assignment admission is absent"}, nil
	}
	if admission.DispatchKind != model.TargetedKindTaskAssigned {
		return model.TargetedPublishResult{Status: model.TargetedResultRejected, Reason: "admission is not an assignment"}, nil
	}
	if admission.AdmissionState == model.TargetedAdmissionRejected {
		return model.TargetedPublishResult{Status: model.TargetedResultRejected, Reason: admission.Reason}, nil
	}
	var event model.Event
	if err := json.Unmarshal([]byte(admission.EnvelopeJSON), &event); err != nil {
		return model.TargetedPublishResult{}, err
	}
	if admission.JetStreamSequence == 0 {
		return model.TargetedPublishResult{Status: model.TargetedResultUnknown, EventID: admission.EventID, Reason: "assignment Event was never durably appended"}, nil
	}
	var existing int
	if err := s.db.QueryRowContext(ctx, `SELECT 1 FROM triggers WHERE event_id = ? AND rule_id = ?`, admission.EventID, admission.ReceiverSubscriptionID).Scan(&existing); err == nil {
		return model.TargetedPublishResult{Status: model.TargetedResultConfirmed, EventID: admission.EventID, LiveDelivery: model.TargetedLiveNotAttempted}, nil
	}
	route := model.ReceiverRoute{
		SubscriptionID:    admission.ReceiverSubscriptionID,
		Revision:          admission.ReceiverRevision,
		ProfileGeneration: admission.ReceiverProfileGen,
		TargetSessionID:   admission.ReceiverSessionID,
	}
	req := model.TargetedPublishRequest{OperationID: operationID, Kind: model.TargetedKindTaskAssigned, Event: event, Receiver: &route, TaskID: admission.TaskID, EffectID: admission.EffectID}
	routeFact, err := s.validatedReceiver(ctx, route, event)
	if err != nil {
		return model.TargetedPublishResult{Status: model.TargetedResultRejected, EventID: admission.EventID, Reason: err.Error()}, nil
	}
	if routeFact.Mode == model.SubscriptionModeInSession {
		// A session route launches nothing: indexing the appended Event already
		// recorded its exact audience and the target's read state, so the admitted
		// assignment is complete.
		return model.TargetedPublishResult{Status: model.TargetedResultConfirmed, EventID: admission.EventID}, nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.TargetedPublishResult{}, err
	}
	defer func() { _ = tx.Rollback() }()
	assignmentTask, err := s.buildTargetedRuntimeTaskTx(ctx, tx, req, routeFact)
	if err != nil {
		return model.TargetedPublishResult{}, err
	}
	if err := tx.Commit(); err != nil {
		return model.TargetedPublishResult{}, err
	}
	releaseServiceLock()
	if assignmentTask != nil {
		s.deliveryWG.Add(1)
		s.deliverRuntimeRequests([]runtimeTask{*assignmentTask})
	}
	return model.TargetedPublishResult{Status: model.TargetedResultConfirmed, EventID: admission.EventID}, nil
}

func (s *Service) validatedReceiver(ctx context.Context, route model.ReceiverRoute, event model.Event) (*resolvedReceiver, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	fact, err := s.validateReceiverRouteTx(ctx, tx, route, event)
	if err != nil {
		return nil, err
	}
	return fact, tx.Commit()
}

// RejectTargetedAssignmentInTx marks an unappended assignment admission rejected.
func (s *Service) RejectTargetedAssignment(ctx context.Context, operationID, reason string) error {
	s.pipelineMu.Lock()
	defer s.pipelineMu.Unlock()
	admission, err := s.targetedAdmission(ctx, operationID)
	if err != nil || admission == nil {
		return err
	}
	if admission.JetStreamSequence != 0 {
		// An appended Event cannot be recalled; the Task App must leave it indexed
		// and simply not authorize dispatch.
		return nil
	}
	return s.finishTargetedAdmission(ctx, operationID, 0, model.TargetedAdmissionRejected, model.TargetedResultRejected, reason)
}

// GrantTaskEventAudience stamps the retained history of one legacy Task with the
// exact private audience its TaskStore and Core delivery facts prove. It never
// widens an Event that already carries an audience, so a directly messaged Event
// keeps its participant pair, and an Event whose participants cannot be proven
// stays private.
func (s *Service) GrantTaskEventAudience(ctx context.Context, req model.TaskHistoryAudienceRequest) error {
	taskID := strings.TrimSpace(req.TaskID)
	parent := strings.TrimSpace(req.ParentSessionID)
	child := strings.TrimSpace(req.ChildSessionID)
	if taskID == "" || parent == "" {
		return fmt.Errorf("%w: a task history audience needs the task and its initiating session", ErrInvalid)
	}
	audience := []string{parent}
	if child != "" && child != parent {
		audience = append(audience, child)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to begin task history audience tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	// Every Task effect's stored dedup key is `<event type>.<task id>.<revision>`,
	// which is the one task identity a pre-targeted Event row still carries besides
	// correlation_id; matching both keeps the v1 backfill exact.
	rows, err := tx.QueryContext(ctx, `
		SELECT id FROM events
		WHERE app_id = ? AND audience_mode = ''
		  AND (correlation_id = ? OR instr(dedup_key, ?) > 0)
	`, taskAppID, taskID, "."+taskID+".")
	if err != nil {
		return fmt.Errorf("failed to read task history: %w", err)
	}
	var eventIDs []string
	for rows.Next() {
		var eventID string
		if err := rows.Scan(&eventID); err != nil {
			rows.Close()
			return fmt.Errorf("failed to scan task history: %w", err)
		}
		eventIDs = append(eventIDs, eventID)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return fmt.Errorf("task history rows error: %w", err)
	}
	rows.Close()
	for _, eventID := range eventIDs {
		if _, err := tx.ExecContext(ctx, `
			UPDATE events SET audience_mode = ?, audience_key = '' WHERE id = ? AND audience_mode = ''
		`, model.AudienceModeExplicitSessions, eventID); err != nil {
			return fmt.Errorf("failed to stamp task history audience: %w", err)
		}
		for _, sessionID := range audience {
			if _, err := tx.ExecContext(ctx, `
				INSERT OR IGNORE INTO event_audience (event_id, session_id) VALUES (?, ?)
			`, eventID, sessionID); err != nil {
				return fmt.Errorf("failed to store task history audience: %w", err)
			}
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit task history audience: %w", err)
	}
	return nil
}
