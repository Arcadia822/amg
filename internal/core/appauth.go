package core

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

// The App access operations Core asks an authorizer for. Core holds no App-specific
// rule of its own: it only distinguishes the lifecycle it is authorizing, so an App
// may decide one operation differently from another.
const (
	appReadOperation      = "read"
	appSubscribeOperation = "subscribe"
	appPublishOperation   = "publish"
)

// authorizeApp resolves one request's access scope against the App catalog. Core
// owns no App-specific knowledge: a protected App is decided either by the supplied
// authorizer or, without one, by the App's own declaration in the catalog. An App
// that is neither declared protected nor claimed by an authorizer is public, and a
// declared App that is switched off keeps what a disabled App still serves - the
// history it already holds - while new work into it, a subscription or a
// publication, is refused.
func (s *Service) authorizeApp(ctx context.Context, req model.AppAccessRequest) (model.AppAccessScope, error) {
	req.App = strings.TrimSpace(req.App)
	if req.App == "" {
		return model.AppAccessScope{}, fmt.Errorf("%w: app is required", ErrInvalid)
	}
	if req.ResourceID == "" {
		req.ResourceID = model.AccessContextFrom(ctx).ResourceID
	}
	if access := model.AccessContextFrom(ctx); access.SessionID != "" {
		req.Caller = s.appCallerFacts(ctx, access.SessionID, req.App)
	}
	if scope, handled, err := s.resourceAccessLocked(ctx, req); handled {
		return scope, err
	}
	if s.apps != nil {
		if access := model.AccessContextFrom(ctx); access.SessionID != "" && s.appUsesCallerFacts(req.App) {
			req.Caller = s.appCallerFacts(ctx, access.SessionID, req.App)
			// A read of one specific address is authorized by fact: the owner
			// relation decides whether that address belongs to a same-owner
			// session, so a known older address inside retention never falls out
			// of a bounded sibling list.
			if req.Operation == appReadOperation && req.Channel != "" && req.Caller.Registered && req.Caller.OwnerID != "" {
				req.SameOwnerSessionChannel = s.ownerSessionChannelLocked(ctx, model.SameOwnerSessions{
					Owner:  req.Caller.OwnerID,
					Caller: req.Caller.SessionID,
				}, req.Channel)
			}
		}
		scope, err := s.apps.AuthorizeApp(ctx, req)
		if err != nil {
			return model.AppAccessScope{}, err
		}
		// An authorizer that refuses answers with no error and a scope that grants
		// nothing. Such an answer is never authority: it fails closed here, so every
		// read, subscription and publication asks the same question and gets the same
		// answer instead of each path deciding for itself.
		if !scopeGrantsAccess(scope) {
			return model.AppAccessScope{}, fmt.Errorf("app %q authorized no access: %w", req.App, ErrForbidden)
		}
		// A binding intent from the Inbox authorizer is applied before the caller
		// proceeds: retained Events get the profile audience and incompatible
		// reader state is suppressed while the request still holds s.mu, so a
		// concurrent publication is wholly pre- or post-bind.
		if scope.BindInboxID != "" {
			if err := s.bindInboxProfileLocked(ctx, scope.BindInboxID, scope.BindProfile); err != nil {
				return model.AppAccessScope{}, err
			}
		}
		return scope, nil
	}
	if app, ok := s.catalogAppLocked(req.App); ok {
		if app.Protected {
			return model.AppAccessScope{}, fmt.Errorf("protected app %q has no authorizer: %w", req.App, ErrForbidden)
		}
		// A disabled App is not a protected one: its retained history stays readable,
		// and only the future it can no longer serve is refused.
		if !app.Enabled && req.Operation != appReadOperation {
			return model.AppAccessScope{}, fmt.Errorf("app %q is disabled: %w", req.App, ErrForbidden)
		}
	}
	return model.AppAccessScope{App: req.App, Unrestricted: true}, nil
}

// appCallerFacts resolves one access request's registration facts: the owner the
// session is bound to, whether the gateway still holds it as a live session, and
// the canonical channels of its active in-session rules for this App. An unknown
// session answers with nothing but its own id, so an App that requires a
// registered caller or a rule scope refuses instead of trusting a self-stated id.
func (s *Service) appCallerFacts(ctx context.Context, sessionID, appID string) model.AppAccessCaller {
	facts := model.AppAccessCaller{SessionID: sessionID}
	var ownerID, status, harness, workspace string
	err := s.db.QueryRowContext(ctx, `
		SELECT owner_id, status, harness, workspace FROM subscribers WHERE id = ? AND kind = 'session'
	`, sessionID).Scan(&ownerID, &status, &harness, &workspace)
	if err != nil {
		return facts
	}
	facts.OwnerID = ownerID
	facts.Harness = harness
	facts.Workspace = model.CanonicalWorkspace(workspace)
	facts.Registered = status != "ended"
	// The owner's other sessions are not materialized here: a read scope carries
	// the owner relation instead, which Core resolves in SQL, so same-owner
	// history inside retention is never capped by a sibling count.
	rows, err := s.db.QueryContext(ctx, `
		SELECT channel FROM subscriptions
		WHERE mode = ? AND owner_id = ? AND app_id = ? AND enabled = 1 AND status = ?
		  AND channel IS NOT NULL AND channel != ''
	`, model.SubscriptionModeInSession, sessionID, appID, model.SubscriptionStatusActive)
	if err != nil {
		return facts
	}
	defer rows.Close()
	for rows.Next() {
		var channel string
		if err := rows.Scan(&channel); err != nil {
			return facts
		}
		facts.RuleChannels = append(facts.RuleChannels, channel)
	}
	// A default-rule grant is keyed by the session that owned the rule, so the
	// caller's own grants and the grants of every session under the same owner are
	// both its preserved history. That is the same owner relation a channel-less
	// read carries, resolved once here.
	grantArgs := []any{sessionID}
	grantQuery := `SELECT DISTINCT channel FROM legacy_inbox_read_grants WHERE owner_id IN (` + placeholders(1) + `)`
	if ownerID != "" {
		grantQuery += ` OR owner_id IN (SELECT id FROM subscribers WHERE kind = 'session' AND owner_id = ?)`
		grantArgs = append(grantArgs, ownerID)
	}
	grantRows, grantErr := s.db.QueryContext(ctx, grantQuery, grantArgs...)
	if grantErr == nil {
		defer grantRows.Close()
		for grantRows.Next() {
			var channel string
			if grantRows.Scan(&channel) == nil {
				facts.LegacyReadChannels = append(facts.LegacyReadChannels, channel)
			}
		}
	}
	return facts
}

// appUsesCallerFacts reports whether one App's authorizer may act on the caller's
// registration facts. A protected App decides its addresses and rules through
// them; a public App answers without looking at the caller at all, and an App the
// catalog does not declare keeps the facts because only its authorizer knows what
// it needs.
func (s *Service) appUsesCallerFacts(appID string) bool {
	app, ok := s.catalogAppLocked(appID)
	return !ok || app.Protected
}

// catalogAppLocked reports the catalog record of one App. The caller must hold s.mu.
func (s *Service) catalogAppLocked(appID string) (model.App, bool) {
	if s.catalog == nil {
		return model.App{}, false
	}
	for _, app := range s.catalog.Apps() {
		if app.ID == appID {
			return app, true
		}
	}
	return model.App{}, false
}

// readGrants is the read authority of one request, resolved once so a single
// request applies one consistent decision to every row it returns.
type readGrants struct {
	// all is set when no App restricts the request, so the common public case pays
	// no per-row work.
	all bool
	// scopes is the authorized scope of every App the request may read.
	scopes map[string]model.AppAccessScope
}

// scopeFor reports the authorized scope of one App. A missing entry means the
// request may not read that App at all.
func (g readGrants) scopeFor(appID string) (model.AppAccessScope, bool) {
	if g.all {
		return model.AppAccessScope{App: appID, Unrestricted: true}, true
	}
	scope, ok := g.scopes[appID]
	return scope, ok
}

// placeholders renders n comma-separated SQL bind markers for an IN list whose
// values are bound separately.
func placeholders(n int) string {
	if n <= 0 {
		return ""
	}
	out := strings.Repeat("?,", n)
	return out[:len(out)-1]
}

// scopeChannelPredicate renders the SQL restriction one authorized scope places
// over an events channel column: its canonical channels, plus - when the scope
// carries the owner relation - every session address that relation resolves in
// the subscribers table, so same-owner history never needs a materialized
// sibling list. alias is the events table alias, empty when the statement names
// the column unqualified. An empty restriction means the scope restricts
// nothing.
func scopeChannelPredicate(scope model.AppAccessScope, alias string) (string, []any) {
	resourcePredicate, resourceArgs := scopeResourcePredicate(scope, alias)
	if scope.Unrestricted {
		return resourcePredicate, resourceArgs
	}
	column := "channel"
	if alias != "" {
		column = alias + ".channel"
	}
	var (
		terms []string
		args  []any
	)
	if len(scope.Channels) > 0 {
		terms = append(terms, column+" IN ("+placeholders(len(scope.Channels))+")")
		for _, channel := range scope.Channels {
			args = append(args, channel)
		}
	}
	if scope.SameOwnerSessions.Owner != "" {
		terms = append(terms, column+" IN (SELECT '"+model.SessionAddressPrefix+"' || id FROM subscribers WHERE kind = 'session' AND owner_id = ? AND id != ?)")
		args = append(args, scope.SameOwnerSessions.Owner, scope.SameOwnerSessions.Caller)
	}
	if len(terms) == 0 {
		return resourcePredicate, resourceArgs
	}
	return " AND (" + strings.Join(terms, " OR ") + ")" + resourcePredicate, append(args, resourceArgs...)
}

func scopeResourcePredicate(scope model.AppAccessScope, alias string) (string, []any) {
	if scope.ResourceIDs == nil {
		return "", nil
	}
	column := "resource_id"
	if alias != "" {
		column = alias + ".resource_id"
	}
	if len(scope.ResourceIDs) == 0 {
		return " AND 0", nil
	}
	args := make([]any, len(scope.ResourceIDs))
	for i, id := range scope.ResourceIDs {
		args[i] = id
	}
	return " AND " + column + " IN (" + placeholders(len(args)) + ")", args
}

// authorizedEventScopeLocked builds the SQL predicate restricting an event-keyed
// statement to the events one request is authorized to read. It returns an empty
// predicate when nothing restricts the request. An explicit app must itself be
// authorized: a caller cannot narrow a write into an App it cannot read. The
// caller must hold s.mu.
func (s *Service) authorizedEventScopeLocked(ctx context.Context, appID string) (string, []any, error) {
	return s.eventScopePredicateLocked(ctx, appID, "")
}

// eventScopePredicateLocked renders the same restriction over an events row a
// joined statement reaches through alias, so a read can resolve its scope once -
// before a result set owns the single database connection - instead of
// authorizing row by row while that connection is busy. The caller must hold
// s.mu.
func (s *Service) eventScopePredicateLocked(ctx context.Context, appID, alias string) (string, []any, error) {
	appColumn := "app_id"
	if alias != "" {
		appColumn = alias + ".app_id"
	}
	if appID = strings.TrimSpace(appID); appID != "" {
		scope, err := s.authorizeAppRead(ctx, appID, "", nil)
		if err != nil {
			return "", nil, err
		}
		restriction, restrictionArgs := scopeChannelPredicate(scope, alias)
		return appColumn + " = ?" + restriction, append([]any{appID}, restrictionArgs...), nil
	}

	grants := s.resolveReadGrants(ctx)
	if grants.all {
		return "", nil, nil
	}
	var (
		clauses []string
		args    []any
	)
	for grantedApp := range grants.scopes {
		appScope := grants.scopes[grantedApp]
		restriction, restrictionArgs := scopeChannelPredicate(appScope, alias)
		clauses = append(clauses, "("+appColumn+" = ?"+restriction+")")
		args = append(args, grantedApp)
		args = append(args, restrictionArgs...)
	}
	if len(clauses) == 0 {
		// Nothing is authorized, so the predicate must match nothing.
		return "0", nil, nil
	}
	return strings.Join(clauses, " OR "), args, nil
}

// grantAllowsChannelLocked reports whether the read grants of one request may
// read one App channel. The caller must hold s.mu.
func (s *Service) grantAllowsChannelLocked(ctx context.Context, g readGrants, appID, channel string) bool {
	if g.all {
		return true
	}
	scope, ok := g.scopes[appID]
	if !ok {
		return false
	}
	return s.scopeAllowsChannelLocked(ctx, scope, channel)
}

// scopeAllowsChannelLocked reports whether an authorized scope covers one
// channel. An unrestricted scope covers every channel of its App; a restricted
// scope covers its canonical channels and, when it carries the owner relation,
// the session addresses that relation resolves in the subscribers table - the
// same fact the scope's SQL restriction evaluates. The caller must hold s.mu.
func (s *Service) scopeAllowsChannelLocked(ctx context.Context, scope model.AppAccessScope, channel string) bool {
	if scope.Unrestricted {
		return true
	}
	for _, allowed := range scope.Channels {
		if allowed == channel {
			return true
		}
	}
	return s.ownerSessionChannelLocked(ctx, scope.SameOwnerSessions, channel)
}

// ownerSessionChannelLocked reports whether one channel is the default session
// address of a session registered under this owner relation, other than the
// relation's own caller. The owner relation is a general fact Core owns, so the
// answer is one indexed lookup instead of a bounded sibling list.
func (s *Service) ownerSessionChannelLocked(ctx context.Context, relation model.SameOwnerSessions, channel string) bool {
	if relation.Owner == "" {
		return false
	}
	kind, id, ok := model.DefaultAddressParts(channel)
	if !ok || kind != "session" || id == relation.Caller {
		return false
	}
	var owner string
	if err := s.db.QueryRowContext(ctx, `
		SELECT owner_id FROM subscribers WHERE id = ? AND kind = 'session'
	`, id).Scan(&owner); err != nil {
		return false
	}
	return owner == relation.Owner
}

// scopeGrantsAccess reports whether an authorized scope grants anything at all. An
// authorizer answers a refusal with an empty scope and no error, so a scope that
// neither widens to every channel nor names one is no grant over the App: it is
// refused wherever a scope is consumed rather than read as authority.
func scopeGrantsAccess(scope model.AppAccessScope) bool {
	return scope.Unrestricted || len(scope.Channels) > 0 || scope.SameOwnerSessions.Owner != ""
}

// resolveReadGrants resolves the read authority of one request over the whole App
// catalog. A protected App the request does not authorize is simply not readable,
// so a listing never leaks it and never becomes an error for the caller.
func (s *Service) resolveReadGrants(ctx context.Context) readGrants {
	grants := readGrants{scopes: map[string]model.AppAccessScope{}}
	if s.apps == nil && s.catalog == nil {
		grants.all = true
		return grants
	}
	declared := map[string]model.App{}
	if s.catalog != nil {
		for _, app := range s.catalog.Apps() {
			declared[app.ID] = app
		}
	}
	if s.apps == nil {
		// Without an authorizer only a declared protected App is denied; every other
		// App keeps the public behavior it had before authorization existed, and a
		// disabled App keeps the history it still holds while a new subscription or
		// publication into it is refused.
		for id, app := range declared {
			if app.Protected {
				continue
			}
			grants.scopes[id] = model.AppAccessScope{App: id, Unrestricted: true}
		}
		// An App no catalog declares cannot be proven protected, and core owns no
		// App-specific knowledge to decide otherwise.
		for _, appID := range s.seenAppIDsLocked() {
			if _, ok := grants.scopes[appID]; ok {
				continue
			}
			if _, ok := declared[appID]; ok {
				// Declared and still unauthorized: unreadable, never a fallback.
				continue
			}
			grants.scopes[appID] = model.AppAccessScope{App: appID, Unrestricted: true}
		}
		return grants
	}
	for id := range declared {
		scope, err := s.authorizeApp(ctx, model.AppAccessRequest{App: id, Operation: appReadOperation})
		if err != nil || !scopeGrantsAccess(scope) {
			continue
		}
		grants.scopes[id] = scope
	}
	for _, appID := range s.seenAppIDsLocked() {
		if _, ok := grants.scopes[appID]; ok {
			continue
		}
		if _, ok := declared[appID]; ok {
			// Declared and still unauthorized: unreadable, never a fallback.
			continue
		}
		scope, err := s.authorizeApp(ctx, model.AppAccessRequest{App: appID, Operation: appReadOperation})
		if err != nil || !scopeGrantsAccess(scope) {
			continue
		}
		grants.scopes[appID] = scope
	}
	return grants
}

// seenAppIDsLocked lists every App that has a retained event in the current
// retention window, so an App no catalog declares is still authorized explicitly
// instead of being silently readable. The caller must hold s.mu.
func (s *Service) seenAppIDsLocked() []string {
	cutoff := s.retentionCutoff()
	rows, err := s.db.Query(`SELECT DISTINCT app_id FROM events WHERE received_at >= ?`, cutoff)
	if err != nil {
		return nil
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err == nil && id != "" {
			ids = append(ids, id)
		}
	}
	return ids
}

// authorizeAppRead resolves the read scope of one App and one channel. A missing
// credential is ErrUnauthorized and a credential that does not cover the requested
// channel is ErrForbidden, so the two stay distinguishable to the caller.
func (s *Service) authorizeAppRead(ctx context.Context, appID, channel string, filters []model.Condition) (model.AppAccessScope, error) {
	return s.authorizeApp(ctx, model.AppAccessRequest{
		App:       appID,
		Operation: appReadOperation,
		Channel:   channel,
		Filters:   filters,
	})
}

// authorizeSubscribe resolves the authority of one subscription request and returns
// the canonical channel the subscription must be stored with. An authorized App
// scope is the only source of that channel, so a subscription can never be stored
// against a resource the request's credential does not authorize.
//
// The mode is part of the request because a resource-scoped App may authorize one
// lifecycle and not the other; Core enforces whatever scope comes back without
// knowing which App it is.
func (s *Service) authorizeSubscribe(ctx context.Context, appID, mode, channel string, filters []model.Condition) (model.AppAccessScope, string, error) {
	scope, err := s.authorizeApp(ctx, model.AppAccessRequest{
		App:       appID,
		Operation: appSubscribeOperation,
		Channel:   channel,
		Filters:   filters,
		Mode:      mode,
	})
	if err != nil {
		return model.AppAccessScope{}, "", err
	}
	canonical := strings.TrimSpace(channel)
	if scope.Unrestricted {
		return scope, canonical, nil
	}
	if len(scope.Channels) != 1 {
		// A restricted scope that does not name exactly one canonical channel cannot
		// be bound to one subscription row.
		return model.AppAccessScope{}, "", fmt.Errorf("subscription scope for app %q does not name one channel: %w", appID, ErrForbidden)
	}
	if canonical != "" && canonical != scope.Channels[0] {
		return model.AppAccessScope{}, "", fmt.Errorf("subscription channel %q is not the authorized channel %q: %w", canonical, scope.Channels[0], ErrForbidden)
	}
	return scope, scope.Channels[0], nil
}

// authorizePublish resolves the authority of one publication into an App and returns
// the scope that authorized it. The request names the App and the channel the event
// actually carries, and the answer must cover that channel: an authorized scope is
// the only source of that authority, so a scope that names other channels - or none
// at all, which is not authority over a channel-less event either - refuses the
// publication instead of storing an event under a resource it never held.
//
// The caller must hold s.mu.
func (s *Service) authorizePublish(ctx context.Context, appID, channel string) (model.AppAccessScope, error) {
	scope, err := s.authorizeApp(ctx, model.AppAccessRequest{
		App:       appID,
		Operation: appPublishOperation,
		Channel:   channel,
	})
	if err != nil {
		return model.AppAccessScope{}, err
	}
	if scope.Unrestricted {
		return scope, nil
	}
	canonical := strings.TrimSpace(channel)
	for _, allowed := range scope.Channels {
		if allowed == canonical && canonical != "" {
			return scope, nil
		}
	}
	return model.AppAccessScope{}, fmt.Errorf("channel %q is outside the authorized scope of app %q: %w", channel, appID, ErrForbidden)
}

// appRetainsHistoryLocked reports whether an App's own declaration opts into
// retained history. An App that never opted in keeps the read boundary it had: only
// the events delivered to the reader, never its full historical stream.
func (s *Service) appRetainsHistoryLocked(appID string) bool {
	app, ok := s.catalogAppLocked(appID)
	return ok && app.RetainedHistory
}

// authorizeRetained resolves the retained-history authority of one request. Read
// authorization is necessary but not sufficient: retained history is a capability
// the App grants either through its authorized scope or through its own declaration.
func (s *Service) authorizeRetained(ctx context.Context, appID, channel string, filters []model.Condition) (model.AppAccessScope, error) {
	scope, err := s.authorizeAppRead(ctx, appID, channel, filters)
	if err != nil {
		return model.AppAccessScope{}, err
	}
	if !scope.Retained && !s.appRetainsHistoryLocked(appID) {
		return model.AppAccessScope{}, fmt.Errorf("app %q does not retain history: %w", appID, ErrForbidden)
	}
	return scope, nil
}

// MayReadEvent reports whether the request behind ctx may read one stored Event of
// one App and channel. It asks the read path's own authorization, so the publish
// response can never disclose more about an Event than the caller could already
// open: the same caller facts, credential, owner relation and audience rules
// decide both questions.
func (s *Service) MayReadEvent(ctx context.Context, event model.Event) bool {
	appID, channel := event.AppID, event.Channel
	if strings.TrimSpace(appID) == "" {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false
	}
	access := model.AccessContextFrom(ctx)
	if access.ResourceID != "" && access.ResourceID != event.ResourceID {
		return false
	}
	access.ResourceID = event.ResourceID
	ctx = model.WithAccessContext(ctx, access)
	if event.AudienceMode != "" {
		allowed, err := eventAudienceAllows(ctx, s.db, event.AppID, access.SessionID, event.ID, event.AudienceMode, event.AudienceKey)
		if err != nil || !allowed {
			return false
		}
	}
	scope, err := s.authorizeAppRead(ctx, appID, channel, nil)
	if err != nil || !scopeGrantsAccess(scope) {
		return false
	}
	return s.scopeAllowsChannelLocked(ctx, scope, channel)
}

// retainedCursor is one page boundary of a retained history read. It is bound to the
// App and to the scope that authorized the page - its canonical channels and the
// owner relation it carries - so a cursor can only ever continue the stream it
// was issued for: reusing another resource's cursor is rejected instead of
// silently skipping or mis-gapping that resource's history.
type retainedCursor struct {
	App               string                  `json:"app"`
	Channels          []string                `json:"channels,omitempty"`
	SameOwnerSessions model.SameOwnerSessions `json:"same_owner_sessions"`
	Seq               int64                   `json:"seq"`
	ResourceIDs []string `json:"resource_ids,omitempty"`
	OwnerID string `json:"owner_id,omitempty"`
}

// encodeRetainedCursor renders one page boundary as an opaque token.
func encodeRetainedCursor(appID string, scope model.AppAccessScope, seq int64) string {
	payload, err := json.Marshal(retainedCursor{
		App:               appID,
		Channels:          scope.Channels,
		ResourceIDs: scope.ResourceIDs,
		OwnerID: scope.AudienceOwner,
		SameOwnerSessions: scope.SameOwnerSessions,
		Seq:               seq,
	})
	if err != nil {
		// A cursor that cannot be marshalled would be a programming error; the
		// sequence alone is still a usable, verifiable boundary for this App.
		return strconv.FormatInt(seq, 10)
	}
	return base64.RawURLEncoding.EncodeToString(payload)
}

// decodeRetainedCursor reads one opaque page boundary and verifies it belongs to the
// App and scope asking to continue.
func decodeRetainedCursor(raw, appID string, scope model.AppAccessScope) (int64, error) {
	payload, err := base64.RawURLEncoding.DecodeString(strings.TrimSpace(raw))
	if err != nil {
		return 0, fmt.Errorf("%w: retained cursor is not a retained-history cursor", ErrInvalid)
	}
	var cursor retainedCursor
	if err := json.Unmarshal(payload, &cursor); err != nil {
		return 0, fmt.Errorf("%w: retained cursor is malformed", ErrInvalid)
	}
	if cursor.App != appID {
		return 0, fmt.Errorf("%w: retained cursor belongs to app %q, not %q", ErrForbidden, cursor.App, appID)
	}
	if !sameStringSet(cursor.ResourceIDs, scope.ResourceIDs) || cursor.OwnerID != scope.AudienceOwner {
		return 0, fmt.Errorf("%w: retained cursor was issued for another resource or owner", ErrForbidden)
	}
	if !sameStringSet(cursor.Channels, scope.Channels) || cursor.SameOwnerSessions != scope.SameOwnerSessions {
		return 0, fmt.Errorf("%w: retained cursor was issued for a different channel scope", ErrForbidden)
	}
	return cursor.Seq, nil
}

// sameStringSet compares two channel sets irrespective of order.
func sameStringSet(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	seen := make(map[string]int, len(a))
	for _, value := range a {
		seen[value]++
	}
	for _, value := range b {
		seen[value]--
		if seen[value] < 0 {
			return false
		}
	}
	for _, count := range seen {
		if count != 0 {
			return false
		}
	}
	return true
}

// retentionCutoff is the oldest instant the current retention window serves.
func (s *Service) retentionCutoff() time.Time {
	return time.Now().UTC().Add(-s.retention)
}
