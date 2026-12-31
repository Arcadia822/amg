package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

const resourceAdmissionKind = "resource.event"
const explicitOwnerBinding = "explicit-owner"

type resourceGateKey struct{ appID, resourceID string }

func (s *Service) resourceGate(appID, resourceID string) *sync.RWMutex {
	s.resourceGateMu.Lock()
	defer s.resourceGateMu.Unlock()
	if s.resourceGates == nil {
		s.resourceGates = make(map[resourceGateKey]*sync.RWMutex)
	}
	key := resourceGateKey{appID, resourceID}
	gate := s.resourceGates[key]
	if gate == nil {
		gate = &sync.RWMutex{}
		s.resourceGates[key] = gate
	}
	return gate
}

func (s *Service) AcquireResourceTool(ctx context.Context, appID, resourceID string) (func(), error) {
	gate := s.resourceGate(appID, resourceID)
	gate.RLock()
	if err := s.AuthorizeResourceTool(ctx, appID, resourceID); err != nil {
		gate.RUnlock()
		return nil, err
	}
	return gate.RUnlock, nil
}

type appPublicationKey struct{}

type resourceEventReadKey struct{}

func (s *Service) declaredResourceLocked(appID, resourceID string) (model.AppResource, bool) {
	app, ok := s.catalogAppLocked(appID)
	if !ok || !app.Enabled {
		return model.AppResource{}, false
	}
	for _, resource := range app.Resources {
		if resource.ID == resourceID && resource.BindingMode == explicitOwnerBinding {
			return resource, true
		}
	}
	return model.AppResource{}, false
}

func (s *Service) reconcileResourcesLocked(ctx context.Context, appID string) error {
	app, ok := s.catalogAppLocked(appID)
	if !ok {
		return nil
	}
	for _, resource := range app.Resources {
		if resource.BindingMode != explicitOwnerBinding {
			continue
		}
		if strings.TrimSpace(resource.ID) == "" {
			return fmt.Errorf("%w: explicit-owner resource requires an id", ErrInvalid)
		}
		resource.OwnerID = ""
		if resource.CreatedAt.IsZero() {
			resource.CreatedAt = time.Now().UTC()
		}
		raw, err := json.Marshal(resource)
		if err != nil {
			return err
		}
		if _, err := s.db.ExecContext(ctx, `INSERT INTO app_resources(app_id, resource_id, resource_json) VALUES (?, ?, ?) ON CONFLICT(app_id, resource_id) DO NOTHING`, appID, resource.ID, string(raw)); err != nil {
			return fmt.Errorf("record declared resource: %w", err)
		}
	}
	return nil
}

func (s *Service) resourceLocked(ctx context.Context, appID, resourceID string) (model.AppResource, error) {
	var raw, owner string
	err := s.db.QueryRowContext(ctx, `SELECT resource_json, owner_id FROM app_resources WHERE app_id = ? AND resource_id = ?`, appID, resourceID).Scan(&raw, &owner)
	if errors.Is(err, sql.ErrNoRows) {
		return model.AppResource{}, ErrNotFound
	}
	if err != nil {
		return model.AppResource{}, err
	}
	var resource model.AppResource
	if err := json.Unmarshal([]byte(raw), &resource); err != nil {
		return resource, err
	}
	resource.OwnerID = owner
	return resource, nil
}

func resourceManagement(ctx context.Context) error {
	access := model.AccessContextFrom(ctx)
	if !access.Management || access.SessionID != "" || access.Token != "" {
		return fmt.Errorf("%w: resource ownership requires a management request without a session or bearer credential", ErrForbidden)
	}
	return nil
}

func (s *Service) AppResourceOwner(ctx context.Context, appID, resourceID string) (model.AppResource, error) {
	if err := resourceManagement(ctx); err != nil {
		return model.AppResource{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return model.AppResource{}, ErrClosed
	}
	if err := s.reconcileResourcesLocked(ctx, appID); err != nil {
		return model.AppResource{}, err
	}
	return s.resourceLocked(ctx, appID, resourceID)
}

// ResolveResource resolves an App resource by exact resource_id first, then by
// exact case-insensitive Name or Channel. When multiple resources match the
// readable name/channel (or resource_id across apps when appID is empty), it
// returns an *AmbiguousError listing the candidate IDs.
func (s *Service) ResolveResource(ctx context.Context, appID, idOrName string) (model.AppResource, error) {
	appID = strings.TrimSpace(appID)
	query := strings.TrimSpace(idOrName)
	if query == "" {
		return model.AppResource{}, ErrNotFound
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return model.AppResource{}, ErrClosed
	}

	type candidate struct {
		appID    string
		resource model.AppResource
	}
	seen := make(map[resourceGateKey]struct{})
	var all []candidate
	add := func(aid string, res model.AppResource) {
		key := resourceGateKey{appID: aid, resourceID: res.ID}
		if _, ok := seen[key]; ok {
			return
		}
		seen[key] = struct{}{}
		all = append(all, candidate{appID: aid, resource: res})
	}

	if appID != "" {
		if err := s.reconcileResourcesLocked(ctx, appID); err != nil {
			return model.AppResource{}, err
		}
	}
	querySQL := `SELECT app_id, resource_json, owner_id FROM app_resources`
	var args []any
	if appID != "" {
		querySQL += ` WHERE app_id = ?`
		args = append(args, appID)
	}
	rows, err := s.db.QueryContext(ctx, querySQL, args...)
	if err != nil {
		return model.AppResource{}, err
	}
	defer rows.Close()
	for rows.Next() {
		var rowAppID, raw, owner string
		if scanErr := rows.Scan(&rowAppID, &raw, &owner); scanErr != nil {
			return model.AppResource{}, scanErr
		}
		var res model.AppResource
		if unmarshalErr := json.Unmarshal([]byte(raw), &res); unmarshalErr != nil {
			return model.AppResource{}, unmarshalErr
		}
		res.OwnerID = owner
		add(rowAppID, res)
	}
	if err := rows.Err(); err != nil {
		return model.AppResource{}, err
	}

	if s.catalog != nil {
		for _, app := range s.catalog.Apps() {
			if appID != "" && app.ID != appID {
				continue
			}
			for _, res := range app.Resources {
				add(app.ID, res)
			}
		}
	}

	formatCandidate := func(c candidate) string {
		if appID != "" {
			return c.resource.ID
		}
		return c.appID + ":" + c.resource.ID
	}

	var exact []candidate
	for _, c := range all {
		if c.resource.ID == query {
			exact = append(exact, c)
		}
	}
	if len(exact) == 1 {
		return exact[0].resource, nil
	}
	if len(exact) > 1 {
		ids := make([]string, len(exact))
		for i, c := range exact {
			ids[i] = formatCandidate(c)
		}
		sort.Strings(ids)
		return model.AppResource{}, &AmbiguousError{Query: query, Kind: "resource", Candidates: ids}
	}

	var matched []candidate
	for _, c := range all {
		if strings.EqualFold(c.resource.Name, query) || (c.resource.Channel != "" && strings.EqualFold(c.resource.Channel, query)) {
			matched = append(matched, c)
		}
	}
	switch len(matched) {
	case 0:
		return model.AppResource{}, fmt.Errorf("%w: resource %q", ErrNotFound, query)
	case 1:
		return matched[0].resource, nil
	default:
		ids := make([]string, len(matched))
		for i, c := range matched {
			ids[i] = formatCandidate(c)
		}
		sort.Strings(ids)
		return model.AppResource{}, &AmbiguousError{Query: query, Kind: "resource", Candidates: ids}
	}
}

func (s *Service) BindAppResource(ctx context.Context, appID, resourceID, ownerID string) (model.AppResource, error) {
	return s.setAppResourceOwner(ctx, appID, resourceID, ownerID, false)
}

func (s *Service) UnbindAppResource(ctx context.Context, appID, resourceID, expectedOwnerID string) (model.AppResource, error) {
	return s.setAppResourceOwner(ctx, appID, resourceID, expectedOwnerID, true)
}

func (s *Service) claimSessionOwnerLocked(ctx context.Context, sessionID string) (string, error) {
	if s.closed {
		return "", ErrClosed
	}
	var kind, status, ownerID string
	err := s.db.QueryRowContext(ctx, `SELECT kind, status, COALESCE(owner_id, '') FROM subscribers WHERE id = ?`, sessionID).Scan(&kind, &status, &ownerID)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return "", ErrSessionNotFound
	case err != nil:
		return "", fmt.Errorf("failed to read session %s: %w", sessionID, err)
	}
	if kind != "session" {
		return "", fmt.Errorf("%w: subscriber %s is a %s, not a session", ErrInvalid, sessionID, kind)
	}
	if status == "ended" {
		return "", ErrAlreadyEnded
	}
	ownerID = strings.TrimSpace(ownerID)
	if ownerID == "" {
		return "", fmt.Errorf("%w: session has no stable owner_id; claim an Agent name via amg_agent_claim first", ErrInvalid)
	}
	return ownerID, nil
}

// ClaimAppResource lets an active session claim an unbound concrete App
// resource for its own stable owner_id. It is idempotent when the resource is
// already bound to the same owner_id and refuses with ErrForbidden when bound
// to a different owner.
func (s *Service) ClaimAppResource(ctx context.Context, sessionID, appID, resourceID string) (model.AppResource, error) {
	sessionID = strings.TrimSpace(sessionID)
	appID = strings.TrimSpace(appID)
	resourceID = strings.TrimSpace(resourceID)
	if sessionID == "" {
		return model.AppResource{}, fmt.Errorf("%w: session_id is required", ErrInvalid)
	}
	if appID == "" {
		return model.AppResource{}, fmt.Errorf("%w: app_id is required", ErrInvalid)
	}
	if resourceID == "" {
		return model.AppResource{}, fmt.Errorf("%w: resource_id is required", ErrInvalid)
	}

	s.mu.Lock()
	_, err := s.claimSessionOwnerLocked(ctx, sessionID)
	s.mu.Unlock()
	if err != nil {
		return model.AppResource{}, err
	}

	if validator, ok := s.catalog.(model.AppResourceBindingValidator); ok {
		if err := validator.ValidateResourceBinding(ctx, appID, resourceID); err != nil {
			return model.AppResource{}, fmt.Errorf("%w: resource binding preflight: %v", ErrInvalid, err)
		}
	}

	gate := s.resourceGate(appID, resourceID)
	gate.Lock()
	defer gate.Unlock()
	s.pipelineMu.Lock()
	defer s.pipelineMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()

	ownerID, err := s.claimSessionOwnerLocked(ctx, sessionID)
	if err != nil {
		return model.AppResource{}, err
	}
	if _, ok := s.declaredResourceLocked(appID, resourceID); !ok {
		return model.AppResource{}, fmt.Errorf("%w: resource is not declared by an enabled App", ErrNotFound)
	}
	if err := s.reconcileResourcesLocked(ctx, appID); err != nil {
		return model.AppResource{}, err
	}
	resource, err := s.resourceLocked(ctx, appID, resourceID)
	if err != nil {
		return resource, err
	}
	if resource.OwnerID == ownerID {
		return resource, nil
	}
	if resource.OwnerID != "" {
		return resource, fmt.Errorf("%w: resource already belongs to another owner (%s)", ErrForbidden, resource.OwnerID)
	}

	var legacy int
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM subscriptions WHERE app_id = ? AND created_by_app = ? AND resource_id = '' AND COALESCE(channel, '') != '' AND mode = ? AND status = ?`, appID, appID, model.SubscriptionModeInSession, model.SubscriptionStatusActive).Scan(&legacy); err != nil {
		return resource, err
	}
	if legacy != 0 {
		return resource, fmt.Errorf("%w: reconcile legacy App-created worker subscriptions before binding this concrete resource", ErrInvalid)
	}

	createAgent := false
	owner, err := s.subscriberLocked(ctx, ownerID)
	switch {
	case err == nil:
		if owner.Kind != "agent" {
			return resource, fmt.Errorf("%w: owner_id must name an Agent identity", ErrInvalid)
		}
	case errors.Is(err, ErrNotFound):
		createAgent = true
	default:
		return resource, err
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return resource, fmt.Errorf("failed to begin resource claim tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if createAgent {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO subscribers (id, kind, title, harness, workspace, status, connected, created_at, settings_json, trigger_id)
			VALUES (?, 'agent', ?, '', '', 'active', 1, ?, '{}', '')
		`, ownerID, ownerID, s.now().UTC()); err != nil {
			return resource, fmt.Errorf("failed to create agent %q: %w", ownerID, err)
		}
	}
	if _, err := tx.ExecContext(ctx, `UPDATE app_resources SET owner_id = ? WHERE app_id = ? AND resource_id = ?`, ownerID, appID, resourceID); err != nil {
		return resource, err
	}
	if err := tx.Commit(); err != nil {
		return resource, fmt.Errorf("failed to commit resource claim: %w", err)
	}
	resource.OwnerID = ownerID
	return resource, nil
}

func (s *Service) setAppResourceOwner(ctx context.Context, appID, resourceID, ownerID string, unbind bool) (model.AppResource, error) {
	if err := resourceManagement(ctx); err != nil {
		return model.AppResource{}, err
	}
	ownerID = strings.TrimSpace(ownerID)
	if ownerID == "" {
		return model.AppResource{}, fmt.Errorf("%w: owner_id is required", ErrInvalid)
	}
	if !unbind {
		if validator, ok := s.catalog.(model.AppResourceBindingValidator); ok {
			if err := validator.ValidateResourceBinding(ctx, appID, resourceID); err != nil {
				return model.AppResource{}, fmt.Errorf("%w: resource binding preflight: %v", ErrInvalid, err)
			}
		}
	}
	gate := s.resourceGate(appID, resourceID)
	gate.Lock()
	defer gate.Unlock()
	s.pipelineMu.Lock()
	defer s.pipelineMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return model.AppResource{}, ErrClosed
	}
	if _, ok := s.declaredResourceLocked(appID, resourceID); !ok && !unbind {
		return model.AppResource{}, fmt.Errorf("%w: resource is not declared by an enabled App", ErrNotFound)
	}
	if err := s.reconcileResourcesLocked(ctx, appID); err != nil {
		return model.AppResource{}, err
	}
	resource, err := s.resourceLocked(ctx, appID, resourceID)
	if err != nil {
		return resource, err
	}
	if unbind {
		if resource.OwnerID == "" {
			return resource, nil
		}
		if resource.OwnerID != ownerID {
			return resource, fmt.Errorf("%w: expected owner does not match resource owner", ErrForbidden)
		}
		ownerID = ""
	} else {
		if resource.OwnerID == ownerID {
			return resource, nil
		}
		if resource.OwnerID != "" {
			return resource, fmt.Errorf("%w: resource already belongs to another owner", ErrForbidden)
		}
		owner, err := s.subscriberLocked(ctx, ownerID)
		if err != nil || owner.Kind != "agent" {
			return resource, fmt.Errorf("%w: owner_id must name an existing Agent identity", ErrInvalid)
		}
		var legacy int
		if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM subscriptions WHERE app_id = ? AND created_by_app = ? AND resource_id = '' AND COALESCE(channel, '') != '' AND mode = ? AND status = ?`, appID, appID, model.SubscriptionModeInSession, model.SubscriptionStatusActive).Scan(&legacy); err != nil {
			return resource, err
		}
		if legacy != 0 {
			return resource, fmt.Errorf("%w: reconcile legacy App-created worker subscriptions before binding this concrete resource", ErrInvalid)
		}
	}
	if _, err := s.db.ExecContext(ctx, `UPDATE app_resources SET owner_id = ? WHERE app_id = ? AND resource_id = ?`, ownerID, appID, resourceID); err != nil {
		return resource, err
	}
	resource.OwnerID = ownerID
	return resource, nil
}

func (s *Service) catalogAppsLocked(ctx context.Context) ([]model.App, error) {
	if s.catalog == nil {
		return nil, nil
	}
	apps := append([]model.App(nil), s.catalog.Apps()...)
	for i := range apps {
		if err := s.reconcileResourcesLocked(ctx, apps[i].ID); err != nil {
			return nil, err
		}
		apps[i].Resources = append([]model.AppResource(nil), apps[i].Resources...)
		for j := range apps[i].Resources {
			if apps[i].Resources[j].BindingMode != explicitOwnerBinding {
				continue
			}
			resource, err := s.resourceLocked(ctx, apps[i].ID, apps[i].Resources[j].ID)
			if err != nil {
				return nil, err
			}
			apps[i].Resources[j] = resource
		}
		known := make(map[string]bool, len(apps[i].Resources))
		for _, resource := range apps[i].Resources {
			known[resource.ID] = true
		}
		rows, err := s.db.QueryContext(ctx, `SELECT resource_id, resource_json, owner_id FROM app_resources WHERE app_id = ? ORDER BY resource_id`, apps[i].ID)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var id, raw, owner string
			if err := rows.Scan(&id, &raw, &owner); err != nil {
				rows.Close()
				return nil, err
			}
			if known[id] {
				continue
			}
			var resource model.AppResource
			if err := json.Unmarshal([]byte(raw), &resource); err != nil {
				rows.Close()
				return nil, err
			}
			resource.OwnerID, resource.Status = owner, "inactive"
			apps[i].Resources = append(apps[i].Resources, resource)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return nil, err
		}
	}
	return apps, nil
}

func (s *Service) CatalogApps(ctx context.Context) ([]model.App, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}
	return s.catalogAppsLocked(ctx)
}

func (s *Service) resourceAccessLocked(ctx context.Context, req model.AppAccessRequest) (model.AppAccessScope, bool, error) {
	var records []model.AppResource
	rows, err := s.db.QueryContext(ctx, `SELECT resource_json, owner_id FROM app_resources WHERE app_id = ? ORDER BY resource_id`, req.App)
	if err != nil {
		return model.AppAccessScope{}, true, err
	}
	for rows.Next() {
		var raw, owner string
		if err := rows.Scan(&raw, &owner); err != nil {
			rows.Close()
			return model.AppAccessScope{}, true, err
		}
		var resource model.AppResource
		if err := json.Unmarshal([]byte(raw), &resource); err != nil {
			rows.Close()
			return model.AppAccessScope{}, true, err
		}
		resource.OwnerID = owner
		records = append(records, resource)
	}
	err = rows.Err()
	rows.Close()
	if err != nil || len(records) == 0 {
		return model.AppAccessScope{}, err != nil, err
	}
	access := model.AccessContextFrom(ctx)
	resourceID := req.ResourceID
	if resourceID == "" {
		resourceID = access.ResourceID
	}
	ownerID := req.Caller.OwnerID
	management := access.Management && access.SessionID == "" && access.Token == ""
	if req.Operation == "publish" {
		if resourceID == "" {
			return model.AppAccessScope{}, false, nil
		}
		if ctx.Value(appPublicationKey{}) != req.App {
			return model.AppAccessScope{}, true, fmt.Errorf("%w: concrete resource publication requires its App scope", ErrForbidden)
		}
		if _, ok := s.declaredResourceLocked(req.App, resourceID); !ok {
			return model.AppAccessScope{}, true, ErrForbidden
		}
	}
	app, _ := s.catalogAppLocked(req.App)
	scope := model.AppAccessScope{App: req.App, Unrestricted: true, Retained: app.RetainedHistory, ResourceIDs: []string{""}, AudienceOwner: ownerID}
	found := resourceID == ""
	bound := false
	for _, resource := range records {
		if resource.OwnerID != "" {
			bound = true
		}
		readableHistory := req.Operation == "read" && (resourceID == "" || ctx.Value(resourceEventReadKey{}) == true)
		allowed := readableHistory || resource.OwnerID == "" || resource.OwnerID == ownerID || management || (req.Operation == "publish" && access.SessionID == "")
		if resource.ID == resourceID {
			found = true
			if !allowed {
				return scope, true, fmt.Errorf("%w: resource belongs to another stable owner", ErrForbidden)
			}
		}
		if allowed {
			scope.ResourceIDs = append(scope.ResourceIDs, resource.ID)
		}
	}
	if !found {
		return scope, true, fmt.Errorf("%w: unknown concrete resource", ErrForbidden)
	}
	if req.Operation == "subscribe" && resourceID == "" && bound {
		return scope, true, fmt.Errorf("%w: bound App subscriptions require resource_id", ErrForbidden)
	}
	if resourceID != "" {
		scope.ResourceIDs = []string{resourceID}
		if req.Operation != "read" {
			if _, ok := s.declaredResourceLocked(req.App, resourceID); !ok {
				return scope, true, ErrForbidden
			}
		}
	}
	return scope, true, nil
}

func (s *Service) AuthorizeResourceTool(ctx context.Context, appID, resourceID string) error {
	if resourceID == "" {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	caller := s.appCallerFacts(ctx, model.AccessContextFrom(ctx).SessionID, appID)
	if !caller.Registered {
		return ErrForbidden
	}
	_, handled, err := s.resourceAccessLocked(ctx, model.AppAccessRequest{App: appID, Operation: "tool", ResourceID: resourceID, Caller: caller})
	if !handled && err == nil {
		return ErrForbidden
	}
	return err
}

func (s *Service) resolveResourceAudience(ctx context.Context, event model.Event) (model.Event, error) {
	if err := s.rejectIsolatedLegacyThread(ctx, event); err != nil {
		return event, err
	}
	if event.ResourceID == "" {
		return event, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	resource, err := s.resourceLocked(ctx, event.AppID, event.ResourceID)
	if err != nil {
		return event, fmt.Errorf("%w: undeclared concrete resource", ErrAdmissionRejected)
	}
	var sessionID string
	if event.Channel != "" {
		err = s.db.QueryRowContext(ctx, `SELECT owner_id FROM subscriptions WHERE app_id = ? AND resource_id = ? AND channel = ? AND session_scoped = 1`, event.AppID, event.ResourceID, event.Channel).Scan(&sessionID)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return event, err
		}
	}
	event.AudienceMode, event.AudienceKey = "", ""
	if sessionID != "" {
		event.AudienceMode, event.AudienceKey = model.AudienceModeExplicitSessions, sessionID
	} else if resource.OwnerID != "" {
		event.AudienceMode, event.AudienceKey = model.AudienceModeOwner, resource.OwnerID
	}
	return event, nil
}

func resourcePublisherHash(event model.Event) string {
	event.AudienceMode, event.AudienceKey = "", ""
	return targetedPayloadHash(model.TargetedPublishRequest{Event: event, Kind: resourceAdmissionKind})
}

func (s *Service) ensureResourceAdmission(ctx context.Context, event model.Event) (model.Event, error) {
	if event.ResourceID == "" {
		return event, nil
	}
	existing, err := s.targetedAdmission(ctx, event.ID)
	if err != nil {
		return event, err
	}
	if existing != nil {
		var frozen model.Event
		if err := json.Unmarshal([]byte(existing.EnvelopeJSON), &frozen); err != nil {
			return event, err
		}
		if existing.DispatchKind != resourceAdmissionKind || existing.AppID != event.AppID || resourcePublisherHash(frozen) != resourcePublisherHash(event) {
			return event, fmt.Errorf("%w: resource event id already names another publication", ErrInvalid)
		}
		return frozen, nil
	}
	req := model.TargetedPublishRequest{OperationID: event.ID, Event: event, Kind: resourceAdmissionKind}
	if event.AudienceMode == model.AudienceModeExplicitSessions && event.AudienceKey != "" {
		req.Audience = []string{event.AudienceKey}
	}
	return event, s.insertTargetedAdmission(ctx, req, resourcePublisherHash(event))
}

func resourceSubscriptionMatches(event model.Event, resourceID string, scoped bool, sessionID string) bool {
	if resourceID != "" && resourceID != event.ResourceID {
		return false
	}
	if event.ResourceID == "" {
		return !scoped
	}
	if event.AudienceMode == model.AudienceModeExplicitSessions {
		return scoped && resourceID == event.ResourceID && event.AudienceKey == sessionID
	}
	if scoped {
		return false
	}
	return event.AudienceMode != model.AudienceModeOwner || resourceID == event.ResourceID
}
