package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

// stubCatalog declares the Apps these tests exercise. Nothing here is Inbox
// specific: an App is public unless its own record says it is protected.
type stubCatalog struct {
	apps []model.App
}

func (c *stubCatalog) Apps() []model.App { return c.apps }
func (c *stubCatalog) Validate(string, []model.Condition) error {
	return nil
}
func (c *stubCatalog) Normalize(_ string, event model.Event) (model.Event, error) {
	return event, nil
}
func (c *stubCatalog) RecognizeInbound(context.Context, map[string]string, []byte) (*model.Event, model.InboundFailure) {
	return nil, model.InboundFailure{Reason: "no_plugin_claimed"}
}
func (c *stubCatalog) Dispatch(context.Context, model.BehaviorEvent) error { return nil }

// ValidateEvent is the same optional root-schema capability the real catalog
// provides. These tests exercise authorization and lifecycle, not schema branches,
// and a protected App requires this capability to admit anything at all, so the
// stub answers the way an unconstrained real schema would: every envelope passes.
// A test that needs the fail-closed path uses a catalog without this method.
func (c *stubCatalog) ValidateEvent(string, model.Event) error { return nil }

var errStubUnsupported = errors.New("stub does not support this operation")

// stubResourceAuthorizer stands in for an App that protects its own resources with
// one receiver credential per resource, exactly as a plugin-owned App would. It
// knows nothing the Core package knows: it reads the credential from the shared
// access context and answers with a canonical channel.
type stubResourceAuthorizer struct {
	resourceID string
	channel    string
	token      string
}

func (a stubResourceAuthorizer) AuthorizeApp(ctx context.Context, req model.AppAccessRequest) (model.AppAccessScope, error) {
	if req.App != "inbox" {
		return model.AppAccessScope{App: req.App, Unrestricted: true}, nil
	}
	access := model.AccessContextFrom(ctx)
	switch req.Operation {
	case "subscribe":
		if strings.TrimSpace(access.Token) == "" {
			return model.AppAccessScope{}, model.ErrUnauthorized
		}
		if access.Token != a.token {
			return model.AppAccessScope{}, model.ErrForbidden
		}
		if !hasResourceFilter(req.Filters, a.resourceID) {
			return model.AppAccessScope{}, fmt.Errorf("subscription requires the resource filter: %w", model.ErrForbidden)
		}
		if req.Channel != "" && req.Channel != a.channel {
			return model.AppAccessScope{}, model.ErrForbidden
		}
		return model.AppAccessScope{App: req.App, Channels: []string{a.channel}, Retained: true}, nil
	case "read":
		if access.Management {
			return model.AppAccessScope{App: req.App, Channels: []string{a.channel}, Retained: true}, nil
		}
		if strings.TrimSpace(access.Token) == "" {
			return model.AppAccessScope{}, model.ErrUnauthorized
		}
		if access.Token != a.token {
			return model.AppAccessScope{}, model.ErrForbidden
		}
		return model.AppAccessScope{App: req.App, Channels: []string{a.channel}, Retained: true}, nil
	default:
		return model.AppAccessScope{App: req.App, Unrestricted: true}, nil
	}
}

func hasResourceFilter(filters []model.Condition, resourceID string) bool {
	for _, cond := range filters {
		if cond.Path != "data.inbox_id" || cond.Op != "eq" {
			continue
		}
		var id string
		if err := json.Unmarshal(cond.Value, &id); err == nil && id == resourceID {
			return true
		}
	}
	return false
}

func resourceFilter(resourceID string) []model.Condition {
	value, _ := json.Marshal(resourceID)
	return []model.Condition{{Path: "data.inbox_id", Op: "eq", Value: value}}
}

// stubRuntimeDirectory is a legitimate runtime boundary double: it records the
// creation requests it receives and answers exactly what the test arranges. It
// never runs a Harness, which is the point - Core must not depend on one.
type stubRuntimeDirectory struct {
	mu       sync.Mutex
	requests []model.RuntimeCreateRequest
	create   func(context.Context, model.RuntimeCreateRequest) (model.RuntimeCreateResult, error)
	status   func(context.Context, string, string) (model.RuntimeCreateResult, error)
}

func (d *stubRuntimeDirectory) Runtime(id string) (model.RuntimeSpec, bool) {
	return model.RuntimeSpec{ID: id, Name: id, Enabled: true, Online: true}, true
}

func (d *stubRuntimeDirectory) Runtimes() []model.RuntimeSpec {
	return []model.RuntimeSpec{{ID: "herdr", Name: "Herdr", Enabled: true, Online: true}}
}

func (d *stubRuntimeDirectory) CreateRuntimeSession(ctx context.Context, req model.RuntimeCreateRequest) (model.RuntimeCreateResult, error) {
	d.mu.Lock()
	d.requests = append(d.requests, req)
	create := d.create
	d.mu.Unlock()
	if create == nil {
		return model.RuntimeCreateResult{Status: model.RuntimeStatusCreated, SessionRef: "rt-1", Entry: validEntry()}, nil
	}
	return create(ctx, req)
}

func (d *stubRuntimeDirectory) RuntimeRequestStatus(ctx context.Context, runtimeID, requestID string) (model.RuntimeCreateResult, error) {
	d.mu.Lock()
	status := d.status
	d.mu.Unlock()
	if status == nil {
		return model.RuntimeCreateResult{Status: model.RuntimeStatusUnknown}, nil
	}
	return status(ctx, runtimeID, requestID)
}

func (d *stubRuntimeDirectory) recorded() []model.RuntimeCreateRequest {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]model.RuntimeCreateRequest, len(d.requests))
	copy(out, d.requests)
	return out
}

func validEntry() json.RawMessage {
	return json.RawMessage(`{"kind":"url","url":"http://127.0.0.1:7717/entry"}`)
}

func newTestService(t *testing.T, opts Options) *Service {
	t.Helper()
	if opts.DataDir == "" {
		opts.DataDir = t.TempDir()
	}
	svc, err := New(context.Background(), opts)
	if err != nil {
		t.Fatalf("failed to create core service: %v", err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	return svc
}

func ingestInboxEvent(t *testing.T, svc *Service, channel, messageID string) model.Event {
	t.Helper()
	event, err := svc.Ingest(context.Background(), model.Event{
		AppID:    "inbox",
		Type:     "inbox.message",
		Channel:  channel,
		DedupKey: channel + ":" + messageID,
		Summary:  model.Summary{Title: "Inbox", Body: "payload " + messageID},
		Data:     json.RawMessage(`{"inbox_id":"res1","message_id":"` + messageID + `","content":"hello"}`),
	})
	if err != nil {
		t.Fatalf("failed to ingest inbox event: %v", err)
	}
	return event
}

func tokenContext(token string) context.Context {
	return model.WithAccessContext(context.Background(), model.AccessContext{SessionID: "sess_receiver", Token: token})
}

// TestEventScopedBadgeClearMarksOnlyThatEvent verifies the event-scoped badge clear:
// exactly the named authorized event is marked seen, every other authorized event
// stays unread, the notification surface is untouched, and the unscoped clear still
// marks all authorized events.
func TestEventScopedBadgeClearMarksOnlyThatEvent(t *testing.T) {
	svc := newTestService(t, Options{
		Catalog: &stubCatalog{apps: []model.App{{ID: "github", Name: "GitHub", Enabled: true}}},
	})
	ctx := context.Background()

	sess, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_scoped", Title: "Scoped"})
	if err != nil {
		t.Fatalf("failed to register session: %v", err)
	}
	subscribeInSession(t, svc, sess.ID, model.Subscription{App: "github", EnableNotify: true})

	first, err := svc.Ingest(ctx, model.Event{AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "push", Channel: "main",
		Summary: model.Summary{Title: "First", Body: "b"}, Data: json.RawMessage(`{"n":1}`)})
	if err != nil {
		t.Fatalf("failed to ingest first event: %v", err)
	}
	second, err := svc.Ingest(ctx, model.Event{AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "push", Channel: "main",
		Summary: model.Summary{Title: "Second", Body: "b"}, Data: json.RawMessage(`{"n":2}`)})
	if err != nil {
		t.Fatalf("failed to ingest second event: %v", err)
	}
	notifications, err := svc.Notifications(ctx, sess.ID)
	if err != nil || len(notifications) != 2 {
		t.Fatalf("enable-notify must have delivered both notifications, got %+v (err %v)", notifications, err)
	}

	// The event-scoped clear marks exactly that one event.
	if err := svc.Clear(ctx, sess.ID, model.ClearRequest{Target: "badges", AppID: "github", EventID: first.ID}); err != nil {
		t.Fatalf("failed to clear one badge: %v", err)
	}
	page, err := svc.Events(ctx, sess.ID, "github", "", 10)
	if err != nil {
		t.Fatalf("failed to list events: %v", err)
	}
	states := map[string]bool{}
	for _, row := range page.Events {
		states[row.ID] = row.State.Seen
	}
	if len(states) != 2 || !states[first.ID] || states[second.ID] {
		t.Fatalf("an event-scoped badge clear must leave every other authorized event unread, got %+v", states)
	}
	remaining, err := svc.Notifications(ctx, sess.ID)
	if err != nil || len(remaining) != 2 {
		t.Fatalf("clearing one badge must not touch the notification surface, got %+v (err %v)", remaining, err)
	}

	// The unscoped clear still marks every authorized event.
	if err := svc.Clear(ctx, sess.ID, model.ClearRequest{Target: "badges", AppID: "github"}); err != nil {
		t.Fatalf("failed to clear all badges: %v", err)
	}
	page, err = svc.Events(ctx, sess.ID, "github", "", 10)
	if err != nil {
		t.Fatalf("failed to list events after fan-out clear: %v", err)
	}
	for _, row := range page.Events {
		if !row.State.Seen {
			t.Fatalf("the fan-out clear must mark every authorized event seen, got %+v", row.State)
		}
		if row.State.NotificationCleared {
			t.Fatalf("clearing badges must never clear the notification surface, got %+v", row.State)
		}
	}
}

// TestClearBadgesMarksSeenAndKeepsNotificationsIndependent verifies the redefined
// badge semantics: clearing badges marks the selected authorized events seen, and a
// notification clear is a separate surface that never marks an event read.
func TestClearBadgesMarksSeenAndKeepsNotificationsIndependent(t *testing.T) {
	svc := newTestService(t, Options{
		Catalog:       &stubCatalog{apps: []model.App{{ID: "github", Name: "GitHub", Enabled: true}}},
		AppAuthorizer: stubResourceAuthorizer{resourceID: "res1", channel: "inbox.res1", token: "tok-1"},
	})
	ctx := context.Background()

	sess, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_badge", Title: "Badge"})
	if err != nil {
		t.Fatalf("failed to register session: %v", err)
	}
	// The session subscribes before the activity arrives: a delivered event is the
	// one that owns a state row, and badge clearing is defined on that state.
	subscribeInSession(t, svc, sess.ID, model.Subscription{App: "github", EnableNotify: true})

	event, err := svc.Ingest(ctx, model.Event{AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "push", Channel: "main",
		Summary: model.Summary{Title: "Push", Body: "b"}, Data: json.RawMessage(`{"n":1}`)})
	if err != nil {
		t.Fatalf("failed to ingest event: %v", err)
	}
	page, err := svc.Events(ctx, sess.ID, "github", "", 10)
	if err != nil {
		t.Fatalf("failed to list events: %v", err)
	}
	if len(page.Events) != 1 || page.Events[0].State.Seen {
		t.Fatalf("expected one unseen delivered event, got %+v", page.Events)
	}
	notifications, err := svc.Notifications(ctx, sess.ID)
	if err != nil {
		t.Fatalf("failed to list notifications: %v", err)
	}
	if len(notifications) != 1 || notifications[0].EventID != event.ID {
		t.Fatalf("enable-notify must have produced the real notification, got %+v", notifications)
	}

	if err := svc.Clear(ctx, sess.ID, model.ClearRequest{Target: "badges", AppID: "github"}); err != nil {
		t.Fatalf("failed to clear badges: %v", err)
	}
	page, err = svc.Events(ctx, sess.ID, "github", "", 10)
	if err != nil {
		t.Fatalf("failed to list events after badge clear: %v", err)
	}
	if !page.Events[0].State.Seen {
		t.Fatalf("clearing badges must mark the event seen, got %+v", page.Events[0].State)
	}
	if page.Events[0].State.NotificationCleared {
		t.Fatalf("clearing badges must not clear the notification surface, got %+v", page.Events[0].State)
	}

	// A notification clear is independent, and it is exercised against the
	// notification the delivery actually produced rather than a seeded row.
	if err := svc.Clear(ctx, sess.ID, model.ClearRequest{Target: "notifications", AppID: "github"}); err != nil {
		t.Fatalf("failed to clear notifications: %v", err)
	}
	remaining, err := svc.Notifications(ctx, sess.ID)
	if err != nil {
		t.Fatalf("failed to list notifications after clear: %v", err)
	}
	if len(remaining) != 0 {
		t.Fatalf("clearing notifications must remove the delivered notification, got %+v", remaining)
	}
	detail, err := svc.Detail(ctx, sess.ID, event.ID, false)
	if err != nil {
		t.Fatalf("failed to read detail: %v", err)
	}
	if !detail.State.Seen {
		t.Fatalf("clearing notifications must not un-read the event, got %+v", detail.State)
	}
	if !detail.State.NotificationCleared {
		t.Fatalf("clearing notifications must mark the notification surface, got %+v", detail.State)
	}
}

// TestBadgeClearedMigrationORsIntoTSeenThenDropsColumn verifies the one-shot schema
// migration: an old database's four seen/badge combinations are collapsed with OR
// and the obsolete column is gone afterwards.
func TestBadgeClearedMigrationORsIntoTSeenThenDropsColumn(t *testing.T) {
	dataDir := t.TempDir()
	svc := newTestService(t, Options{DataDir: dataDir})
	if err := svc.Close(); err != nil {
		t.Fatalf("failed to close first service: %v", err)
	}

	dbPath := filepath.Join(dataDir, "amg.db")
	raw, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("failed to open database: %v", err)
	}
	if _, err := raw.Exec(`ALTER TABLE event_states ADD COLUMN badge_cleared INTEGER NOT NULL DEFAULT 0`); err != nil {
		t.Fatalf("failed to add legacy column: %v", err)
	}
	if _, err := raw.Exec(`
		INSERT INTO event_states (subscriber_id, event_id, seen, badge_cleared, notification_cleared, notification_replaced, notify)
		VALUES ('sub_a', 'evt_badge_only', 0, 1, 0, 0, 0),
		       ('sub_b', 'evt_seen_only', 1, 0, 0, 0, 0),
		       ('sub_c', 'evt_neither', 0, 0, 0, 0, 0)
	`); err != nil {
		t.Fatalf("failed to seed legacy states: %v", err)
	}
	if err := raw.Close(); err != nil {
		t.Fatalf("failed to close raw database: %v", err)
	}

	migrated := newTestService(t, Options{DataDir: dataDir})
	defer func() { _ = migrated.Close() }()

	raw, err = sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("failed to reopen database: %v", err)
	}
	defer func() { _ = raw.Close() }()

	var seen int
	if err := raw.QueryRow(`SELECT seen FROM event_states WHERE subscriber_id = 'sub_a'`).Scan(&seen); err != nil {
		t.Fatalf("failed to read migrated state: %v", err)
	}
	if seen != 1 {
		t.Fatalf("badge-only state must migrate to seen, got %d", seen)
	}
	if err := raw.QueryRow(`SELECT seen FROM event_states WHERE subscriber_id = 'sub_b'`).Scan(&seen); err != nil {
		t.Fatalf("failed to read seen state: %v", err)
	}
	if seen != 1 {
		t.Fatalf("already-seen state must stay seen, got %d", seen)
	}
	if err := raw.QueryRow(`SELECT seen FROM event_states WHERE subscriber_id = 'sub_c'`).Scan(&seen); err != nil {
		t.Fatalf("failed to read untouched state: %v", err)
	}
	if seen != 0 {
		t.Fatalf("a state with neither flag must stay unread, got %d", seen)
	}

	columns, err := tableColumns(raw, "event_states")
	if err != nil {
		t.Fatalf("failed to read columns: %v", err)
	}
	if columns["badge_cleared"] {
		t.Fatalf("the obsolete badge_cleared column must be dropped after migration")
	}
}

// TestProtectedAppAuthorizationGuardsEveryReadPath verifies that possessing an
// event state row never bypasses authorization: lists omit an unreadable App,
// retained history refuses, and a clear refuses before writing.
func TestProtectedAppAuthorizationGuardsEveryReadPath(t *testing.T) {
	svc := newTestService(t, Options{
		Catalog:       &stubCatalog{apps: []model.App{{ID: "inbox", Name: "Inbox", Enabled: true, Protected: true, RetainedHistory: true}}},
		AppAuthorizer: stubResourceAuthorizer{resourceID: "res1", channel: "inbox.res1", token: "tok-1"},
	})
	ctx := context.Background()

	sess, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_receiver", Title: "Receiver"})
	if err != nil {
		t.Fatalf("failed to register session: %v", err)
	}
	sub, err := svc.CreateSubscription(tokenContext("tok-1"), model.Subscription{
		App: "inbox", Channel: "inbox.res1", Filters: resourceFilter("res1"),
		Mode: model.SubscriptionModeInSession, CreatedBySessionID: sess.ID,
		Enabled: true,
	})
	if err != nil {
		t.Fatalf("authorized subscription must be created: %v", err)
	}
	if sub.Channel != "inbox.res1" {
		t.Fatalf("the subscription must keep the authorized canonical channel, got %q", sub.Channel)
	}

	if _, err := svc.CreateSubscription(ctx, model.Subscription{
		App: "inbox", Channel: "inbox.res1", Filters: resourceFilter("res1"),
		Mode: model.SubscriptionModeInSession, CreatedBySessionID: sess.ID,
	}); !errors.Is(err, model.ErrUnauthorized) {
		t.Fatalf("a credential-less protected subscription must be unauthorized, got %v", err)
	}
	if _, err := svc.CreateSubscription(model.WithAccessContext(ctx, model.AccessContext{Management: true}), model.Subscription{
		App: "inbox", Channel: "inbox.res1", Filters: resourceFilter("res1"),
		Mode: model.SubscriptionModeInSession, CreatedBySessionID: sess.ID,
	}); !errors.Is(err, model.ErrUnauthorized) {
		t.Fatalf("a management credential must not stand in for subscribe authority, got %v", err)
	}
	if _, err := svc.CreateSubscription(tokenContext("tok-wrong"), model.Subscription{
		App: "inbox", Channel: "inbox.res1", Filters: resourceFilter("res1"),
		Mode: model.SubscriptionModeInSession, CreatedBySessionID: sess.ID,
	}); !errors.Is(err, model.ErrForbidden) {
		t.Fatalf("a wrong credential must be forbidden, got %v", err)
	}

	event := ingestInboxEvent(t, svc, "inbox.res1", "m1")

	badges, err := svc.Apps(ctx, sess.ID)
	if err != nil {
		t.Fatalf("failed to list apps: %v", err)
	}
	for _, badge := range badges {
		if badge.App.ID == "inbox" {
			t.Fatalf("an unauthorized list must not disclose the protected app: %+v", badge)
		}
	}
	authorized, err := svc.Apps(tokenContext("tok-1"), sess.ID)
	if err != nil {
		t.Fatalf("failed to list apps with a credential: %v", err)
	}
	found := false
	for _, badge := range authorized {
		if badge.App.ID == "inbox" {
			found = true
			if badge.UnreadCount != 1 {
				t.Fatalf("authorized unread count must see the delivered event, got %d", badge.UnreadCount)
			}
		}
	}
	if !found {
		t.Fatalf("an authorized list must disclose the protected app, got %+v", authorized)
	}

	if _, err := svc.EventsRetained(ctx, sess.ID, "inbox", "", 10); !errors.Is(err, model.ErrUnauthorized) {
		t.Fatalf("retained history without a credential must be unauthorized, got %v", err)
	}
	if _, err := svc.Detail(ctx, sess.ID, event.ID, true); !errors.Is(err, model.ErrUnauthorized) {
		t.Fatalf("an unauthorized detail must be refused before it marks seen, got %v", err)
	}
	if err := svc.Clear(ctx, sess.ID, model.ClearRequest{Target: "badges", AppID: "inbox"}); !errors.Is(err, model.ErrUnauthorized) {
		t.Fatalf("an unauthorized clear must be refused, got %v", err)
	}
	detail, err := svc.Detail(tokenContext("tok-1"), sess.ID, event.ID, false)
	if err != nil {
		t.Fatalf("authorized detail must succeed: %v", err)
	}
	if detail.State.Seen {
		t.Fatalf("a refused detail must not have marked the event seen, got %+v", detail.State)
	}
}

// TestEventsRetainedPaginatesAscendingWithExplicitGap verifies the retained read:
// ascending index order, a cursor that continues forward, and an explicit gap when
// the history it would continue has expired - never an implicit replay.
func TestEventsRetainedPaginatesAscendingWithExplicitGap(t *testing.T) {
	svc := newTestService(t, Options{
		Catalog:       &stubCatalog{apps: []model.App{{ID: "inbox", Name: "Inbox", Enabled: true, Protected: true, RetainedHistory: true}}},
		AppAuthorizer: stubResourceAuthorizer{resourceID: "res1", channel: "inbox.res1", token: "tok-1"},
		Retention:     time.Hour,
	})
	ctx := tokenContext("tok-1")

	sess, err := svc.RegisterSession(context.Background(), model.Subscriber{ID: "sess_receiver", Title: "Receiver"})
	if err != nil {
		t.Fatalf("failed to register session: %v", err)
	}
	for _, id := range []string{"m1", "m2", "m3"} {
		ingestInboxEvent(t, svc, "inbox.res1", id)
	}

	first, err := svc.EventsRetained(ctx, sess.ID, "inbox", "", 2)
	if err != nil {
		t.Fatalf("failed to read retained history: %v", err)
	}
	if len(first.Events) != 2 {
		t.Fatalf("expected 2 retained events, got %d", len(first.Events))
	}
	if first.Events[0].ID == first.Events[1].ID {
		t.Fatalf("retained page must not repeat one event twice: %+v", first.Events)
	}
	if first.NextCursor == "" {
		t.Fatalf("a full retained page must hand back a cursor")
	}

	second, err := svc.EventsRetained(ctx, sess.ID, "inbox", first.NextCursor, 2)
	if err != nil {
		t.Fatalf("failed to continue retained history: %v", err)
	}
	if len(second.Events) != 1 {
		t.Fatalf("expected the final retained event, got %d", len(second.Events))
	}
	for _, earlier := range first.Events {
		if earlier.ID == second.Events[0].ID {
			t.Fatalf("the continued page must not re-serve %s", earlier.ID)
		}
	}
	// Retained history carries no read-side notification state of its own.
	if second.Events[0].State.Notify && !second.Events[0].State.NotificationCleared {
		t.Fatalf("retained history must not inject a notification, got %+v", second.Events[0].State)
	}

	// A cursor is bound to the App and the channel scope that issued it: another
	// resource's cursor is refused rather than silently continuing this stream from
	// an unrelated position.
	if _, err := svc.EventsRetained(ctx, sess.ID, "inbox", first.NextCursor, 2); err != nil {
		t.Fatalf("the issuing scope must still be able to continue: %v", err)
	}
	otherScope := newTestService(t, Options{
		Catalog:       &stubCatalog{apps: []model.App{{ID: "inbox", Name: "Inbox", Enabled: true, Protected: true, RetainedHistory: true}}},
		AppAuthorizer: stubResourceAuthorizer{resourceID: "res2", channel: "inbox.res2", token: "tok-2"},
		Retention:     time.Hour,
	})
	foreign, err := otherScope.EventsRetained(tokenContext("tok-2"), sess.ID, "inbox", first.NextCursor, 2)
	if !errors.Is(err, model.ErrForbidden) {
		t.Fatalf("a cursor issued for another channel scope must be refused, got page=%+v err=%v", foreign, err)
	}
	if _, err := svc.EventsRetained(ctx, sess.ID, "inbox", "not-a-cursor", 2); !errors.Is(err, ErrInvalid) {
		t.Fatalf("a malformed retained cursor must be invalid, got %v", err)
	}

	// History that has left the window is an explicit gap, not a silent restart. The
	// cursor below is a genuine page boundary whose whole window has since expired.
	if _, err := svc.db.Exec(`UPDATE events SET received_at = ? WHERE app_id = ?`,
		time.Now().UTC().Add(-2*time.Hour), "inbox"); err != nil {
		t.Fatalf("failed to expire the retained window: %v", err)
	}
	if _, err := svc.EventsRetained(ctx, sess.ID, "inbox", first.NextCursor, 2); !errors.Is(err, model.ErrHistoryGap) {
		t.Fatalf("an expired cursor must report a history gap, got %v", err)
	}
}

// TestRetainedHistoryRequiresTheAppCapability verifies that retained history is a
// capability, not a synonym for read: a publicly readable App that never opted into
// historical access still serves only the events delivered to the reader.
func TestRetainedHistoryRequiresTheAppCapability(t *testing.T) {
	svc := newTestService(t, Options{
		Catalog: &stubCatalog{apps: []model.App{{ID: "github", Name: "GitHub", Enabled: true}}},
	})
	ctx := context.Background()

	sess, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_reader", Title: "Reader"})
	if err != nil {
		t.Fatalf("failed to register session: %v", err)
	}
	subscribeInSession(t, svc, sess.ID, model.Subscription{App: "github"})
	if _, err := svc.Ingest(ctx, model.Event{AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "push", Channel: "main",
		Summary: model.Summary{Title: "Push", Body: "b"}, Data: json.RawMessage(`{"n":1}`)}); err != nil {
		t.Fatalf("failed to ingest event: %v", err)
	}

	// The ordinary delivered read is unaffected.
	if _, err := svc.Events(ctx, sess.ID, "github", "", 10); err != nil {
		t.Fatalf("the delivered read must keep working: %v", err)
	}
	if _, err := svc.EventsRetained(ctx, sess.ID, "github", "", 10); !errors.Is(err, model.ErrForbidden) {
		t.Fatalf("an App without the retained capability must refuse retained history, got %v", err)
	}
}

// countEvents reports how many retained events one App has, so a boundary test can
// prove a refused publication was never stored.
func countEvents(t *testing.T, svc *Service, appID string) int {
	t.Helper()
	var stored int
	if err := svc.db.QueryRow(`SELECT count(*) FROM events WHERE app_id = ?`, appID).Scan(&stored); err != nil {
		t.Fatalf("failed to count %s events: %v", appID, err)
	}
	return stored
}

// TestDisabledAppKeepsHistoryButRefusesNewWork verifies the disabled-App boundary: an
// App that is switched off keeps serving the history it already holds - its retained
// page, the detail of a stored event and its place in the badge list - while the work
// it can no longer serve, a subscription or a publication, is refused.
func TestDisabledAppKeepsHistoryButRefusesNewWork(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	// The App is declared enabled while its history is written; the same history is read
	// back through a gateway that declares it disabled.
	enabled := newTestService(t, Options{
		DataDir:  dir,
		Catalog:  &stubCatalog{apps: []model.App{{ID: "news", Name: "News", Enabled: true, RetainedHistory: true}}},
		Runtimes: newRuntimeStub(),
	})
	event, err := enabled.Ingest(ctx, model.Event{
		AppID: "news", Type: "news.item", Channel: "news.tech",
		Summary: model.Summary{Title: "Item", Body: "b"}, Data: json.RawMessage(`{"n":1}`),
	})
	if err != nil {
		t.Fatalf("failed to ingest: %v", err)
	}
	if err := enabled.Close(); err != nil {
		t.Fatalf("failed to close the first gateway: %v", err)
	}

	svc := newTestService(t, Options{
		DataDir:  dir,
		Catalog:  &stubCatalog{apps: []model.App{{ID: "news", Name: "News", Enabled: false, RetainedHistory: true}}},
		Runtimes: newRuntimeStub(),
	})
	sess, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_news_reader", Title: "Reader"})
	if err != nil {
		t.Fatalf("failed to register session: %v", err)
	}

	badges, err := svc.Apps(ctx, sess.ID)
	if err != nil {
		t.Fatalf("failed to list apps: %v", err)
	}
	listed := false
	for _, badge := range badges {
		if badge.App.ID == "news" {
			listed = true
		}
	}
	if !listed {
		t.Fatalf("a disabled app's readable history must stay listed, got %+v", badges)
	}
	page, err := svc.EventsRetained(ctx, sess.ID, "news", "", 10)
	if err != nil {
		t.Fatalf("a disabled app must still serve its retained history: %v", err)
	}
	if len(page.Events) != 1 || page.Events[0].ID != event.ID {
		t.Fatalf("expected the stored event, got %+v", page.Events)
	}
	if _, err := svc.Detail(ctx, sess.ID, event.ID, false); err != nil {
		t.Fatalf("a disabled app must still serve the detail of a stored event: %v", err)
	}

	if _, err := svc.CreateSubscription(ctx, model.Subscription{
		Mode: model.SubscriptionModeInSession, CreatedBySessionID: sess.ID, App: "news", Enabled: true,
	}); !errors.Is(err, model.ErrForbidden) {
		t.Fatalf("a subscription to a disabled app must be refused, got %v", err)
	}
	if _, err := svc.Ingest(ctx, model.Event{
		AppID: "news", Type: "news.item", Channel: "news.tech",
		Summary: model.Summary{Title: "Item", Body: "b"}, Data: json.RawMessage(`{"n":2}`),
	}); !errors.Is(err, model.ErrForbidden) {
		t.Fatalf("a publication into a disabled app must be refused, got %v", err)
	}
	if stored := countEvents(t, svc, "news"); stored != 1 {
		t.Fatalf("a refused publication must not be stored, got %d events", stored)
	}
}

// TestIngestRefusesProtectedAppWithoutAuthorizer verifies the publication boundary: an
// App the catalog declares credential-protected is closed without an authorizer, so a
// credential-less publication is refused before anything is stored, while a declared
// public App and an App the catalog does not declare keep publishing.
func TestIngestRefusesProtectedAppWithoutAuthorizer(t *testing.T) {
	svc := newTestService(t, Options{
		Catalog: &stubCatalog{apps: []model.App{
			{ID: "sealed", Name: "Sealed", Enabled: true, Protected: true},
			{ID: "open", Name: "Open", Enabled: true},
		}},
	})
	ctx := context.Background()

	if _, err := svc.Ingest(ctx, model.Event{
		AppID: "sealed", Type: "sealed.message", Channel: "sealed",
		Summary: model.Summary{Title: "Sealed", Body: "payload"}, Data: json.RawMessage(`{"content":"payload"}`),
	}); !errors.Is(err, model.ErrForbidden) {
		t.Fatalf("a protected app without an authorizer must refuse publication, got %v", err)
	}
	if stored := countEvents(t, svc, "sealed"); stored != 0 {
		t.Fatalf("a refused publication must not be stored, got %d events", stored)
	}

	for _, appID := range []string{"open", "unlisted"} {
		if _, err := svc.Ingest(ctx, model.Event{
			AppID: appID, Type: "open.message", Channel: "open",
			Summary: model.Summary{Title: "Open", Body: "b"}, Data: json.RawMessage(`{"n":1}`),
		}); err != nil {
			t.Fatalf("app %q must keep its public publication policy, got %v", appID, err)
		}
		if stored := countEvents(t, svc, appID); stored != 1 {
			t.Fatalf("app %q must have stored its publication, got %d events", appID, stored)
		}
	}
}

// addressScopeAuthorizer answers for one App with the single canonical channel it
// governs, the way a resource-scoped App authorizes the address it owns, and raises no
// error of its own. Core must still enforce that scope against the event it admitted.
type addressScopeAuthorizer struct {
	app     string
	channel string
}

func (a addressScopeAuthorizer) AuthorizeApp(_ context.Context, req model.AppAccessRequest) (model.AppAccessScope, error) {
	if req.App != a.app {
		return model.AppAccessScope{App: req.App, Unrestricted: true}, nil
	}
	return model.AppAccessScope{App: req.App, Channels: []string{a.channel}}, nil
}

// TestIngestEnforcesTheAuthorizedPublishChannel verifies that publication authority is
// per channel: a credential-less publisher keeps reaching the address the App
// authorizes - the policy a named Inbox address relies on - while an event for another
// channel of that App, or one that names no channel at all, is refused unpersisted.
func TestIngestEnforcesTheAuthorizedPublishChannel(t *testing.T) {
	svc := newTestService(t, Options{
		Catalog:       &stubCatalog{apps: []model.App{{ID: "sealed", Name: "Sealed", Enabled: true, Protected: true, RetainedHistory: true}}},
		AppAuthorizer: addressScopeAuthorizer{app: "sealed", channel: "sealed.res1"},
	})
	ctx := context.Background()

	admitted, err := svc.Ingest(ctx, model.Event{
		AppID: "sealed", Type: "sealed.message", Channel: "sealed.res1",
		Summary: model.Summary{Title: "Sealed", Body: "b"}, Data: json.RawMessage(`{"n":1}`),
	})
	if err != nil {
		t.Fatalf("a publication to the authorized address must be admitted, got %v", err)
	}
	if admitted.Channel != "sealed.res1" {
		t.Fatalf("expected the admitted event to keep its channel, got %q", admitted.Channel)
	}

	for _, tc := range []struct {
		name    string
		channel string
	}{
		{"another channel of the same app", "sealed.res2"},
		{"no channel at all", ""},
	} {
		if _, err := svc.Ingest(ctx, model.Event{
			AppID: "sealed", Type: "sealed.message", Channel: tc.channel,
			Summary: model.Summary{Title: "Sealed", Body: "b"}, Data: json.RawMessage(`{"n":2}`),
		}); !errors.Is(err, model.ErrForbidden) {
			t.Fatalf("%s must be refused, got %v", tc.name, err)
		}
	}
	if stored := countEvents(t, svc, "sealed"); stored != 1 {
		t.Fatalf("a refused publication must not be stored, got %d events", stored)
	}
}

// zeroScopeAuthorizer models an authorizer that answers with an empty scope and no
// error for a caller without the correct credential, rather than returning an explicit
// error. Core must treat that empty scope as an absolute denial: an App whose
// authorizer names no channels and grants no unrestricted access is unreadable.
type zeroScopeAuthorizer struct {
	validToken string
}

func (a zeroScopeAuthorizer) AuthorizeApp(ctx context.Context, req model.AppAccessRequest) (model.AppAccessScope, error) {
	if req.App == "public" {
		return model.AppAccessScope{App: "public", Unrestricted: true}, nil
	}
	if req.App != "vault" {
		return model.AppAccessScope{}, model.ErrForbidden
	}
	if req.Operation == "publish" {
		return model.AppAccessScope{App: "vault", Channels: []string{"vault.ch"}}, nil
	}
	access := model.AccessContextFrom(ctx)
	if access.Token == a.validToken {
		return model.AppAccessScope{
			App:      "vault",
			Channels: []string{"vault.ch"},
			Retained: true,
		}, nil
	}
	// The caller presented no valid credential: the authorizer answers with an
	// empty scope and nil error. Core must not treat this as access.
	return model.AppAccessScope{App: "vault"}, nil
}

// TestZeroGrantScopeFailsClosed verifies that an authorizer's empty restricted scope
// (nil error, Unrestricted=false, Channels empty) never grants access: retained
// history refuses, detail reads refuse, listings omit the unreadable App, and event
// mutations are blocked before touching state, while explicit unrestricted reads stay
// open.
func TestZeroGrantScopeFailsClosed(t *testing.T) {
	auth := zeroScopeAuthorizer{validToken: "tok-valid"}
	svc := newTestService(t, Options{
		Catalog: &stubCatalog{apps: []model.App{
			{ID: "vault", Name: "Vault", Enabled: true, Protected: true, RetainedHistory: true},
			{ID: "public", Name: "Public", Enabled: true, RetainedHistory: true},
		}},
		AppAuthorizer: auth,
	})
	ctx := context.Background()

	sess, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_zero_reader", Title: "ZeroReader"})
	if err != nil {
		t.Fatalf("failed to register session: %v", err)
	}

	vaultEvt, err := svc.Ingest(ctx, model.Event{
		AppID: "vault", Type: "vault.secret", Channel: "vault.ch",
		Summary: model.Summary{Title: "Secret", Body: "hidden"}, Data: json.RawMessage(`{"v":1}`),
	})
	if err != nil {
		t.Fatalf("failed to ingest vault event: %v", err)
	}

	pubEvt, err := svc.Ingest(ctx, model.Event{
		AppID: "public", Type: "public.notice", Channel: "main",
		Summary: model.Summary{Title: "Notice", Body: "open"}, Data: json.RawMessage(`{"v":2}`),
	})
	if err != nil {
		t.Fatalf("failed to ingest public event: %v", err)
	}

	zeroCtx := model.WithAccessContext(ctx, model.AccessContext{SessionID: sess.ID, Token: ""})
	validCtx := model.WithAccessContext(ctx, model.AccessContext{SessionID: sess.ID, Token: "tok-valid"})

	// 1. Listing: resolveReadGrants must skip the zero-grant scope.
	badges, err := svc.Apps(zeroCtx, sess.ID)
	if err != nil {
		t.Fatalf("failed to list apps: %v", err)
	}
	for _, b := range badges {
		if b.App.ID == "vault" {
			t.Fatalf("zero-grant protected app must be absent from listing, got %+v", b)
		}
	}
	// Public explicit unrestricted read stays listed.
	hasPublic := false
	for _, b := range badges {
		if b.App.ID == "public" {
			hasPublic = true
		}
	}
	if !hasPublic {
		t.Fatalf("explicitly unrestricted public app must stay listed in badges")
	}

	// 2. Retained history: zero grant must refuse with ErrForbidden.
	if _, err := svc.EventsRetained(zeroCtx, sess.ID, "vault", "", 10); !errors.Is(err, model.ErrForbidden) {
		t.Fatalf("retained history with zero grant must be ErrForbidden, got %v", err)
	}
	// Public retained history stays working.
	pubPage, err := svc.EventsRetained(zeroCtx, sess.ID, "public", "", 10)
	if err != nil || len(pubPage.Events) != 1 {
		t.Fatalf("public retained history must succeed, got page=%+v err=%v", pubPage, err)
	}

	// 3. Detail read: zero grant must refuse with ErrForbidden.
	if _, err := svc.Detail(zeroCtx, sess.ID, vaultEvt.ID, false); !errors.Is(err, model.ErrForbidden) {
		t.Fatalf("detail read with zero grant must be ErrForbidden, got %v", err)
	}
	// Public detail stays working.
	if _, err := svc.Detail(zeroCtx, sess.ID, pubEvt.ID, false); err != nil {
		t.Fatalf("public detail read must succeed, got %v", err)
	}

	// 4. Event mutations: Clear with target badges and Detail with markSeen=true must refuse.
	if err := svc.Clear(zeroCtx, sess.ID, model.ClearRequest{Target: "badges", AppID: "vault"}); !errors.Is(err, model.ErrForbidden) {
		t.Fatalf("badge clear with zero grant must be ErrForbidden, got %v", err)
	}
	if _, err := svc.Detail(zeroCtx, sess.ID, vaultEvt.ID, true); !errors.Is(err, model.ErrForbidden) {
		t.Fatalf("detail markSeen with zero grant must be ErrForbidden, got %v", err)
	}

	// 5. Positive control: valid token grants access to retained, detail, and listing.
	validBadges, err := svc.Apps(validCtx, sess.ID)
	if err != nil {
		t.Fatalf("valid listing failed: %v", err)
	}
	hasVault := false
	for _, b := range validBadges {
		if b.App.ID == "vault" {
			hasVault = true
		}
	}
	if !hasVault {
		t.Fatalf("authorized vault must be present in listing with valid token")
	}

	validPage, err := svc.EventsRetained(validCtx, sess.ID, "vault", "", 10)
	if err != nil || len(validPage.Events) != 1 || validPage.Events[0].ID != vaultEvt.ID {
		t.Fatalf("authorized retained history must return the event, got %+v (err %v)", validPage, err)
	}

	validDetail, err := svc.Detail(validCtx, sess.ID, vaultEvt.ID, false)
	if err != nil || validDetail.Event.ID != vaultEvt.ID {
		t.Fatalf("authorized detail read must succeed, got %+v (err %v)", validDetail, err)
	}
}

// TestSubscribePassesModeAndStoresCanonicalChannel verifies the generic lifecycle
// hook: the authorizer sees the subscription mode, and the stored channel is the
// canonical one the authorization returned.
func TestSubscribePassesModeAndStoresCanonicalChannel(t *testing.T) {
	authorizer := &recordingAuthorizer{delegate: stubResourceAuthorizer{resourceID: "res1", channel: "inbox.res1", token: "tok-1"}}
	svc := newTestService(t, Options{
		Catalog:       &stubCatalog{apps: []model.App{{ID: "inbox", Name: "Inbox", Enabled: true, Protected: true, RetainedHistory: true}}},
		AppAuthorizer: authorizer,
	})
	ctx := context.Background()

	sess, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_receiver", Title: "Receiver"})
	if err != nil {
		t.Fatalf("failed to register session: %v", err)
	}
	created, err := svc.CreateSubscription(tokenContext("tok-1"), model.Subscription{
		App: "inbox", Channel: "inbox.res1", Filters: resourceFilter("res1"),
		Mode: model.SubscriptionModeInSession, CreatedBySessionID: sess.ID,
		Enabled: true,
	})
	if err != nil {
		t.Fatalf("authorized subscription must be created: %v", err)
	}
	if created.Channel != "inbox.res1" {
		t.Fatalf("the canonical authorized channel must be stored, got %q", created.Channel)
	}
	request, ok := authorizer.lastSubscribe()
	if !ok {
		t.Fatalf("the authorizer must have seen the subscribe request")
	}
	if request.Mode != model.SubscriptionModeInSession {
		t.Fatalf("the authorizer must receive the subscription mode, got %q", request.Mode)
	}
	if request.Channel != "inbox.res1" || !hasResourceFilter(request.Filters, "res1") {
		t.Fatalf("the authorizer must receive the requested channel and filters, got %+v", request)
	}
}

// recordingAuthorizer records the subscribe requests it answers while delegating the
// actual decision, so a test can prove what Core asked without changing the answer.
type recordingAuthorizer struct {
	delegate stubResourceAuthorizer

	mu         sync.Mutex
	subscribes []model.AppAccessRequest
}

func (a *recordingAuthorizer) AuthorizeApp(ctx context.Context, req model.AppAccessRequest) (model.AppAccessScope, error) {
	if req.Operation == "subscribe" {
		a.mu.Lock()
		a.subscribes = append(a.subscribes, req)
		a.mu.Unlock()
	}
	return a.delegate.AuthorizeApp(ctx, req)
}

func (a *recordingAuthorizer) lastSubscribe() (model.AppAccessRequest, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.subscribes) == 0 {
		return model.AppAccessRequest{}, false
	}
	return a.subscribes[len(a.subscribes)-1], true
}

// TestWaitNeverHandsOutUnauthorizedNotification verifies the long poll is not a
// side door: a notification whose App the request cannot read is skipped.
func TestWaitNeverHandsOutUnauthorizedNotification(t *testing.T) {
	svc := newTestService(t, Options{
		Catalog:       &stubCatalog{apps: []model.App{{ID: "inbox", Name: "Inbox", Enabled: true, Protected: true, RetainedHistory: true}}},
		AppAuthorizer: stubResourceAuthorizer{resourceID: "res1", channel: "inbox.res1", token: "tok-1"},
	})
	ctx := context.Background()

	sess, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_receiver", Title: "Receiver"})
	if err != nil {
		t.Fatalf("failed to register session: %v", err)
	}
	if _, err := svc.CreateSubscription(tokenContext("tok-1"), model.Subscription{
		App: "inbox", Channel: "inbox.res1", Filters: resourceFilter("res1"), EnableNotify: true,
		Mode: model.SubscriptionModeInSession, CreatedBySessionID: sess.ID,
		Enabled: true,
	}); err != nil {
		t.Fatalf("authorized subscription must be created: %v", err)
	}

	// The waiter is registered before the event arrives, because a notification is
	// delivered to a live waiter only: this is a long poll, not a replay queue.
	unauthorized := make(chan *model.Notification, 1)
	go func() {
		notif, _ := svc.Wait(ctx, sess.ID, 300*time.Millisecond)
		unauthorized <- notif
	}()
	waitForWaiter(t, svc, sess.ID)

	ingestInboxEvent(t, svc, "inbox.res1", "m1")

	if notif := <-unauthorized; notif != nil {
		t.Fatalf("an unauthorized waiter must not receive %+v", notif)
	}

	authorized := make(chan *model.Notification, 1)
	go func() {
		notif, _ := svc.Wait(tokenContext("tok-1"), sess.ID, time.Second)
		authorized <- notif
	}()
	waitForWaiter(t, svc, sess.ID)

	ingestInboxEvent(t, svc, "inbox.res1", "m2")

	select {
	case notif := <-authorized:
		if notif == nil || notif.AppID != "inbox" {
			t.Fatalf("an authorized waiter must receive the notification, got %+v", notif)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("an authorized waiter never received its notification")
	}
}

// waitForWaiter blocks until the service has a live waiter registered for one
// subscriber, so a test never races its own long poll.
func waitForWaiter(t *testing.T, svc *Service, subscriberID string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		svc.waitersMu.Lock()
		live := len(svc.waiters[subscriberID])
		svc.waitersMu.Unlock()
		if live > 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("no waiter registered for %s", subscriberID)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestIngestStripsSourceCredentialsAndKeepsOpaqueData verifies the shared admission
// boundary removes credential headers from the caller-supplied source while keeping
// the opaque business Data byte-for-byte.
func TestIngestStripsSourceCredentialsAndKeepsOpaqueData(t *testing.T) {
	svc := newTestService(t, Options{
		Catalog: &stubCatalog{apps: []model.App{{ID: "github", Name: "GitHub", Enabled: true}}},
	})
	ctx := context.Background()

	sess, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_reader", Title: "Reader"})
	if err != nil {
		t.Fatalf("failed to register session: %v", err)
	}
	data := json.RawMessage(`{"secret":"kept-in-data","nested":{"n":1}}`)
	event, err := svc.Ingest(ctx, model.Event{AppID: "github", Type: "push", Channel: "main",
		Summary: model.Summary{Title: "Push", Body: "b"},
		Data:    data,
		Source: model.Source{Platform: "webhook", Headers: map[string]string{
			"Authorization":        "Bearer attacker-token",
			"authorization":        "Bearer attacker-token-2",
			"Cookie":               "amg_session=attacker",
			"X-AMG-Session-ID":     "sess-stolen",
			"X-Api-Key":            "k-1",
			"X-AMG-Management-Key": "mgmt",
			"X-Request-Id":         "req-1",
			"X-GitHub-Delivery":    "delivery-1",
		}}})
	if err != nil {
		t.Fatalf("failed to ingest event: %v", err)
	}

	detail, err := svc.Detail(ctx, sess.ID, event.ID, false)
	if err != nil {
		t.Fatalf("failed to read detail: %v", err)
	}
	for name := range detail.Event.Source.Headers {
		if sourceHeaderCredential(name) {
			t.Fatalf("a credential header survived admission: %q=%q", name, detail.Event.Source.Headers[name])
		}
	}
	if detail.Event.Source.Headers["X-Request-Id"] != "req-1" || detail.Event.Source.Headers["X-GitHub-Delivery"] != "delivery-1" {
		t.Fatalf("non-credential headers must be retained, got %+v", detail.Event.Source.Headers)
	}
	if string(detail.Event.Data) != string(data) {
		t.Fatalf("opaque Data must be preserved byte-for-byte, got %s", detail.Event.Data)
	}
}

// TestRuntimeReceiptNeverDowngradesStartedSession verifies the response/registration
// race: a Harness that registered before the creation reply arrived keeps its
// authoritative session id, and a receipt that reports a partial delivery failure
// keeps that visible fact instead of silently clearing it.
func TestRuntimeReceiptNeverDowngradesStartedSession(t *testing.T) {
	runtimes := &stubRuntimeDirectory{}
	svc := newTestService(t, Options{
		Catalog:  &stubCatalog{apps: []model.App{{ID: "github", Name: "GitHub", Enabled: true}}},
		Runtimes: runtimes,
	})
	ctx := context.Background()

	if err := svc.PutAgent(ctx, model.Subscriber{ID: "agent_race", Title: "Agent"}, model.AgentSettings{
		Runtime: "herdr", Harness: "omp", Workspace: "/tmp/race-ws",
	}); err != nil {
		t.Fatalf("failed to put agent: %v", err)
	}
	if _, err := svc.CreateSubscription(ctx, model.Subscription{
		App: "github", Mode: model.SubscriptionModeNewSession, OwnerID: "agent_race",
		Enabled: true,
		NewSessionSetup: &model.NewSessionSetup{
			Runtime: "herdr", Harness: "omp", Workspace: "/tmp/race-ws", Instruction: "handle it",
		},
	}); err != nil {
		t.Fatalf("failed to create subscription: %v", err)
	}

	runtimes.create = func(ctx context.Context, req model.RuntimeCreateRequest) (model.RuntimeCreateResult, error) {
		// The Harness registers before the creation reply comes back, which is the
		// ordering a real provider can produce.
		if _, err := svc.RegisterSession(ctx, model.Subscriber{
			ID: "sess_raced", Title: "Raced", Harness: "omp", Workspace: "/tmp/race-ws",
			TriggerID: req.TriggerID,
		}); err != nil {
			return model.RuntimeCreateResult{}, err
		}
		return model.RuntimeCreateResult{
			Status:     model.RuntimeStatusCreated,
			SessionRef: "rt-session-1",
			Entry:      validEntry(),
			Error:      "session created but initial instruction was not delivered: prompt rejected",
		}, nil
	}

	event, err := svc.Ingest(ctx, model.Event{AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "push", Channel: "main",
		Summary: model.Summary{Title: "Push", Body: "b"}, Data: json.RawMessage(`{"n":1}`)})
	if err != nil {
		t.Fatalf("failed to ingest event: %v", err)
	}

	status, sessionID, receiptRef, deliveryErr := waitForTrigger(t, svc, func(status, sessionID, receiptRef, deliveryErr string) bool {
		return status == TriggerStatusStarted && receiptRef == "rt-session-1"
	})
	if status != TriggerStatusStarted {
		t.Fatalf("a late receipt must never downgrade a started trigger, got %q", status)
	}
	if sessionID != "sess_raced" {
		t.Fatalf("the authoritative session id must survive a late receipt, got %q", sessionID)
	}
	if receiptRef != "rt-session-1" {
		t.Fatalf("the runtime receipt must be recorded, got %q", receiptRef)
	}
	if !strings.Contains(deliveryErr, "initial instruction was not delivered") {
		t.Fatalf("a known partial delivery failure must stay visible, got %q", deliveryErr)
	}
	requests := runtimes.recorded()
	if len(requests) != 1 {
		t.Fatalf("exactly one creation request must be sent, got %d", len(requests))
	}
	if requests[0].Runtime != "herdr" || requests[0].Harness != "omp" || requests[0].Workspace != "/tmp/race-ws" || requests[0].Instruction != "handle it" {
		t.Fatalf("the creation request must carry the frozen launch, got %+v", requests[0])
	}

	// The identity must be readable through the service API, not only in the table:
	// the operator's only handle on an unknown outcome is the request id, and the
	// native entry is what a UI opens.
	triggers, err := svc.Triggers(ctx, "agent_race")
	if err != nil {
		t.Fatalf("failed to list triggers: %v", err)
	}
	if len(triggers) != 1 {
		t.Fatalf("expected one trigger, got %d", len(triggers))
	}
	listed := triggers[0]
	if listed.Runtime != "herdr" {
		t.Fatalf("the trigger must expose its execution target, got %q", listed.Runtime)
	}
	if listed.RuntimeRequestID == "" || listed.RuntimeRequestID != runtimes.recorded()[0].RequestID {
		t.Fatalf("the trigger must expose the original request id, got %q", listed.RuntimeRequestID)
	}
	if listed.RuntimeSessionRef != "rt-session-1" {
		t.Fatalf("the trigger must expose the runtime receipt, got %q", listed.RuntimeSessionRef)
	}
	if string(listed.Entry) != string(validEntry()) {
		t.Fatalf("the trigger must expose the native entry, got %s", listed.Entry)
	}
	if listed.SessionID != "sess_raced" || listed.Status != TriggerStatusStarted {
		t.Fatalf("the trigger must expose the started session, got status=%q session=%q", listed.Status, listed.SessionID)
	}

	detail, err := svc.Detail(ctx, "sess_raced", event.ID, false)
	if err != nil {
		t.Fatalf("failed to read event detail: %v", err)
	}
	if len(detail.Triggers) != 1 {
		t.Fatalf("expected the detail to embed one trigger, got %d", len(detail.Triggers))
	}
	embedded := detail.Triggers[0]
	if embedded.Runtime != "herdr" || embedded.RuntimeRequestID != listed.RuntimeRequestID || embedded.RuntimeSessionRef != "rt-session-1" {
		t.Fatalf("detail must carry the same runtime identity as the listing, got %+v", embedded)
	}
	if string(embedded.Entry) != string(validEntry()) {
		t.Fatalf("detail must carry the native entry, got %s", embedded.Entry)
	}
	if embedded.Error != listed.Error {
		t.Fatalf("detail must carry the same delivery error as the listing, got %q vs %q", embedded.Error, listed.Error)
	}
}

// TestRuntimeDispatchUncertaintyIsUnknownNotFailed verifies that a transport
// uncertainty after dispatch is recorded as unknown - the request may have been
// accepted - while a plain pre-dispatch failure stays failed. Neither is retried.
func TestRuntimeDispatchUncertaintyIsUnknownNotFailed(t *testing.T) {
	cases := []struct {
		name       string
		create     func(context.Context, model.RuntimeCreateRequest) (model.RuntimeCreateResult, error)
		wantStatus string
	}{
		{
			name: "dispatched",
			create: func(context.Context, model.RuntimeCreateRequest) (model.RuntimeCreateResult, error) {
				return model.RuntimeCreateResult{}, model.RuntimeDeliveryError{Dispatched: true, Err: errors.New("connection reset after write")}
			},
			wantStatus: TriggerStatusUnknown,
		},
		{
			name: "not-dispatched",
			create: func(context.Context, model.RuntimeCreateRequest) (model.RuntimeCreateResult, error) {
				return model.RuntimeCreateResult{}, model.RuntimeDeliveryError{Err: errors.New("no route to runtime")}
			},
			wantStatus: TriggerStatusFailed,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			runtimes := &stubRuntimeDirectory{create: tc.create}
			svc := newTestService(t, Options{
				Catalog:  &stubCatalog{apps: []model.App{{ID: "github", Name: "GitHub", Enabled: true}}},
				Runtimes: runtimes,
			})
			ctx := context.Background()

			if err := svc.PutAgent(ctx, model.Subscriber{ID: "agent_uncertain", Title: "Agent"}, model.AgentSettings{
				Runtime: "herdr", Harness: "omp", Workspace: "/tmp/uncertain-ws",
			}); err != nil {
				t.Fatalf("failed to put agent: %v", err)
			}
			if _, err := svc.CreateSubscription(ctx, model.Subscription{
				App: "github", Mode: model.SubscriptionModeNewSession, OwnerID: "agent_uncertain",
				Enabled: true,
				NewSessionSetup: &model.NewSessionSetup{
					Runtime: "herdr", Harness: "omp", Workspace: "/tmp/uncertain-ws", Instruction: "handle it",
				},
			}); err != nil {
				t.Fatalf("failed to create subscription: %v", err)
			}
			if _, err := svc.Ingest(ctx, model.Event{AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "push", Channel: "main",
				Summary: model.Summary{Title: "Push", Body: "b"}, Data: json.RawMessage(`{"n":1}`)}); err != nil {
				t.Fatalf("failed to ingest event: %v", err)
			}

			status, _, _, _ := waitForTrigger(t, svc, func(status, _, _, _ string) bool {
				return status != TriggerStatusLaunching
			})
			if status != tc.wantStatus {
				t.Fatalf("expected trigger status %q, got %q", tc.wantStatus, status)
			}
			if got := len(runtimes.recorded()); got != 1 {
				t.Fatalf("an uncertain dispatch must never be re-sent, got %d requests", got)
			}
			// Nothing about an uncertain outcome may start a session in the gateway.
			sessions, err := svc.Subscribers(ctx)
			if err != nil {
				t.Fatalf("failed to list subscribers: %v", err)
			}
			for _, subscriber := range sessions {
				if subscriber.Kind == "session" {
					t.Fatalf("a failed or unknown dispatch must not create a session, got %+v", subscriber)
				}
			}
		})
	}
}

// TestInterruptedLaunchResolvedByOriginalRequestOnly verifies restart recovery: a
// trigger left mid-dispatch is resolved by querying its original request id, its
// frozen launch is preserved, and no second creation request is ever issued.
func TestInterruptedLaunchResolvedByOriginalRequestOnly(t *testing.T) {
	dataDir := t.TempDir()
	first := newTestService(t, Options{DataDir: dataDir})
	if _, err := first.db.Exec(`
		INSERT INTO triggers (id, event_id, rule_id, agent_id, settings_json, summary_json, instruction, status, error, runtime, runtime_request_id, notify, created_at)
		VALUES ('trg_interrupted', 'evt_x', 'sub_x', 'agent_x', '{"runtime":"herdr","harness":"omp","workspace":"/tmp/frozen-ws","args":[]}',
		        '{"title":"T","body":"B"}', 'frozen instruction', ?, '', 'herdr', 'rtreq_frozen', 0, ?)
	`, TriggerStatusLaunching, time.Now().UTC()); err != nil {
		t.Fatalf("failed to seed interrupted trigger: %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("failed to close first service: %v", err)
	}

	rejected := &stubRuntimeDirectory{status: func(_ context.Context, runtimeID, requestID string) (model.RuntimeCreateResult, error) {
		if runtimeID != "herdr" || requestID != "rtreq_frozen" {
			t.Fatalf("reconciliation must query the frozen original request, got runtime=%q request=%q", runtimeID, requestID)
		}
		return model.RuntimeCreateResult{Status: model.RuntimeStatusRejected, Error: "runtime is offline"}, nil
	}}
	second := newTestService(t, Options{DataDir: dataDir, Runtimes: rejected})
	status, sessionID, _, deliveryErr := readTrigger(t, second, "trg_interrupted")
	if status != TriggerStatusFailed {
		t.Fatalf("a rejected original request must resolve to failed, got %q", status)
	}
	if sessionID != "" {
		t.Fatalf("a rejected original request must not produce a session, got %q", sessionID)
	}
	if !strings.Contains(deliveryErr, "runtime is offline") {
		t.Fatalf("the runtime's own rejection reason must be preserved, got %q", deliveryErr)
	}
	if got := len(rejected.recorded()); got != 0 {
		t.Fatalf("restart recovery must never re-issue a creation request, got %d", got)
	}
	var workspace, instruction string
	if err := second.db.QueryRow(`SELECT settings_json, instruction FROM triggers WHERE id = 'trg_interrupted'`).Scan(&workspace, &instruction); err != nil {
		t.Fatalf("failed to read the frozen launch: %v", err)
	}
	if !strings.Contains(workspace, "/tmp/frozen-ws") || instruction != "frozen instruction" {
		t.Fatalf("the frozen launch must be preserved, got %q / %q", workspace, instruction)
	}
	_ = second.Close()

	// A request the runtime can answer with a receipt stays awaiting its Harness,
	// and the receipt itself never counts as a started session.
	created := &stubRuntimeDirectory{status: func(context.Context, string, string) (model.RuntimeCreateResult, error) {
		return model.RuntimeCreateResult{Status: model.RuntimeStatusCreated, SessionRef: "rt-after-restart", Entry: validEntry()}, nil
	}}
	dataDir2 := t.TempDir()
	seed := newTestService(t, Options{DataDir: dataDir2})
	if _, err := seed.db.Exec(`
		INSERT INTO triggers (id, event_id, rule_id, agent_id, settings_json, summary_json, instruction, status, error, runtime, runtime_request_id, notify, created_at)
		VALUES ('trg_receipt', 'evt_y', 'sub_y', 'agent_y', '{}', '{}', 'instruction', ?, '', 'herdr', 'rtreq_receipt', 0, ?)
	`, TriggerStatusLaunching, time.Now().UTC()); err != nil {
		t.Fatalf("failed to seed interrupted trigger: %v", err)
	}
	if err := seed.Close(); err != nil {
		t.Fatalf("failed to close seed service: %v", err)
	}
	third := newTestService(t, Options{DataDir: dataDir2, Runtimes: created})
	status, sessionID, receiptRef, _ := readTrigger(t, third, "trg_receipt")
	if status != TriggerStatusLaunching {
		t.Fatalf("a receipt is not a started session, got status %q", status)
	}
	if sessionID != "" || receiptRef != "rt-after-restart" {
		t.Fatalf("expected a receipt without a session id, got session=%q receipt=%q", sessionID, receiptRef)
	}
}

// TestUnknownOutcomeStaysUnknownWithoutRuntimeDirectory verifies the documented
// failure of a gateway that owns no runtime: the row is explicitly unknown with a
// reason, never silently pending and never locally launched.
func TestUnknownOutcomeStaysUnknownWithoutRuntimeDirectory(t *testing.T) {
	svc := newTestService(t, Options{})
	if _, err := svc.db.Exec(`
		INSERT INTO triggers (id, event_id, rule_id, agent_id, settings_json, summary_json, instruction, status, error, runtime, runtime_request_id, notify, created_at)
		VALUES ('trg_nodir', 'evt_z', 'sub_z', 'agent_z', '{}', '{}', 'instruction', ?, '', 'herdr', 'rtreq_nodir', 0, ?)
	`, TriggerStatusLaunching, time.Now().UTC()); err != nil {
		t.Fatalf("failed to seed trigger: %v", err)
	}
	svc.reconcileInterruptedLaunches(context.Background())
	status, _, _, deliveryErr := readTrigger(t, svc, "trg_nodir")
	if status != TriggerStatusUnknown {
		t.Fatalf("a request no runtime can resolve must stay unknown, got %q", status)
	}
	if deliveryErr == "" {
		t.Fatalf("an unknown outcome must record why it is unknown")
	}
}

func readTrigger(t *testing.T, svc *Service, triggerID string) (status, sessionID, receiptRef, deliveryErr string) {
	t.Helper()
	var session, receipt, errText sql.NullString
	if err := svc.db.QueryRow(`
		SELECT status, session_id, runtime_session_ref, error FROM triggers WHERE id = ?
	`, triggerID).Scan(&status, &session, &receipt, &errText); err != nil {
		t.Fatalf("failed to read trigger %s: %v", triggerID, err)
	}
	return status, session.String, receipt.String, errText.String
}

// waitForTrigger polls a trigger row until it satisfies the predicate, because the
// delivery path is asynchronous and the test must observe a settled outcome rather
// than a timing guess.
func waitForTrigger(t *testing.T, svc *Service, done func(status, sessionID, receiptRef, deliveryErr string) bool) (status, sessionID, receiptRef, deliveryErr string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		var triggerID string
		if err := svc.db.QueryRow(`SELECT id FROM triggers ORDER BY created_at DESC LIMIT 1`).Scan(&triggerID); err == nil {
			status, sessionID, receiptRef, deliveryErr = readTrigger(t, svc, triggerID)
			if done(status, sessionID, receiptRef, deliveryErr) {
				return status, sessionID, receiptRef, deliveryErr
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("trigger never settled, last observed status=%q session=%q receipt=%q err=%q", status, sessionID, receiptRef, deliveryErr)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// composerStub is a legitimate App-side composer double: it builds the event the App
// owns and nothing else. Core must admit whatever it returns.
type composerStub struct {
	err   error
	event model.Event

	mu       sync.Mutex
	requests []model.SendRequest
}

func (c *composerStub) ComposeMessage(_ context.Context, app, sender string, req model.SendRequest) (model.Event, error) {
	c.mu.Lock()
	c.requests = append(c.requests, req)
	c.mu.Unlock()
	if c.err != nil {
		return model.Event{}, c.err
	}
	event := c.event
	event.AppID = app
	event.Source = model.Source{Platform: app, Verified: true}
	return event, nil
}

func (c *composerStub) composed() []model.SendRequest {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]model.SendRequest, len(c.requests))
	copy(out, c.requests)
	return out
}

// TestAppSendAdmitsTheComposedEvent verifies that an App-composed message is admitted
// like any other event: an envelope that is returned but never ingested would look
// like a successful send while nothing was retained, delivered or notified.
func TestAppSendAdmitsTheComposedEvent(t *testing.T) {
	composer := &composerStub{event: model.Event{
		Type: "inbox.message", Channel: "inbox.res1",
		Summary: model.Summary{Title: "Composed", Body: "hello"},
		Data:    json.RawMessage(`{"inbox_id":"res1","content":"hello"}`),
	}}
	svc := newTestService(t, Options{
		Catalog:         &stubCatalog{apps: []model.App{{ID: "inbox", Name: "Inbox", Enabled: true, Protected: true, RetainedHistory: true}}},
		AppAuthorizer:   stubResourceAuthorizer{resourceID: "res1", channel: "inbox.res1", token: "tok-1"},
		MessageComposer: composer,
	})
	ctx := tokenContext("tok-1")

	sess, err := svc.RegisterSession(context.Background(), model.Subscriber{ID: "sess_receiver", Title: "Receiver"})
	if err != nil {
		t.Fatalf("failed to register session: %v", err)
	}
	if _, err := svc.CreateSubscription(ctx, model.Subscription{
		App: "inbox", Channel: "inbox.res1", Filters: resourceFilter("res1"),
		Mode: model.SubscriptionModeInSession, CreatedBySessionID: sess.ID,
		Enabled: true,
	}); err != nil {
		t.Fatalf("authorized subscription must be created: %v", err)
	}

	event, err := svc.Send(ctx, sess.ID, model.SendRequest{
		Format: "amg.message.v1", Target: "inbox.res1", Content: "hello", Data: json.RawMessage(`{"k":"v"}`),
	})
	if err != nil {
		t.Fatalf("app send must succeed: %v", err)
	}
	if event.ID == "" || event.AppID != "inbox" {
		t.Fatalf("the composed event must be admitted as a real event, got %+v", event)
	}
	if _, err := svc.Detail(ctx, sess.ID, event.ID, false); err != nil {
		t.Fatalf("the composed event must be readable after admission: %v", err)
	}
	page, err := svc.Events(ctx, sess.ID, "inbox", "", 10)
	if err != nil {
		t.Fatalf("failed to list events: %v", err)
	}
	if len(page.Events) != 1 || page.Events[0].ID != event.ID {
		t.Fatalf("the admitted event must appear in delivered events, got %+v", page.Events)
	}
	if request := composer.composed(); len(request) != 1 || request[0].Target != "inbox.res1" {
		t.Fatalf("the composer must receive the unchanged request, got %+v", request)
	}

	// A composition failure is the App's answer and is never admitted.
	failing := newTestService(t, Options{MessageComposer: &composerStub{err: errors.New("target closed")}})
	if _, err := failing.RegisterSession(context.Background(), model.Subscriber{ID: "sess_any", Title: "Any"}); err != nil {
		t.Fatalf("failed to register sess_any: %v", err)
	}
	if _, err := failing.Send(context.Background(), "sess_any", model.SendRequest{Format: "amg.message.v1", Target: "inbox.res1", Content: "x"}); err == nil {
		t.Fatalf("a composer failure must reach the caller")
	}
	// An App with no composer is refused rather than silently re-interpreted.
	uncomposed := newTestService(t, Options{})
	if _, err := uncomposed.RegisterSession(context.Background(), model.Subscriber{ID: "sess_any", Title: "Any"}); err != nil {
		t.Fatalf("failed to register sess_any: %v", err)
	}
	if _, err := uncomposed.Send(context.Background(), "sess_any", model.SendRequest{Format: "amg.message.v1", Target: "inbox.res1", Content: "x"}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("an App without a composer must be refused, got %v", err)
	}

	// Sender verification: unknown sender or ended session is refused.
	if _, err := svc.Send(ctx, "sess_unknown", model.SendRequest{Format: "amg.message.v1", Target: "inbox.res1", Content: "x"}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("unregistered sender must be refused, got %v", err)
	}
	if err := svc.EndSession(ctx, sess.ID); err != nil {
		t.Fatalf("failed to end session: %v", err)
	}
	if _, err := svc.Send(ctx, sess.ID, model.SendRequest{Format: "amg.message.v1", Target: "inbox.res1", Content: "x"}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("ended session must be refused from sending, got %v", err)
	}

	// Re-register an active session for target checks.
	activeSess, err := svc.RegisterSession(context.Background(), model.Subscriber{ID: "sess_sender2", Title: "Sender 2"})
	if err != nil {
		t.Fatalf("failed to register sender2: %v", err)
	}
	// Target verification: empty channel name is refused.
	if _, err := svc.Send(ctx, activeSess.ID, model.SendRequest{Format: "amg.message.v1", Target: "channel:", Content: "x"}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("empty channel target must be refused, got %v", err)
	}
	if _, err := svc.Send(ctx, activeSess.ID, model.SendRequest{Format: "amg.message.v1", Target: "channel:   ", Content: "x"}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("whitespace channel target must be refused, got %v", err)
	}
	// Direct target to unknown session must be refused.
	if _, err := svc.Send(ctx, activeSess.ID, model.SendRequest{Format: "amg.message.v1", Target: "sess_nonexistent", Content: "x"}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("unknown target session must be refused, got %v", err)
	}
}

type outboundComposerStub struct {
	composerStub
	app        string
	resourceID string
	receipt    any
	sendErr    error
	sent       []model.AppSendRequest
}

func (o *outboundComposerStub) ResolveTarget(target string) (string, string) {
	if target == o.resourceID {
		return o.app, o.resourceID
	}
	return "", ""
}

func (o *outboundComposerStub) ResolveTargetApp(target string) string {
	app, _ := o.ResolveTarget(target)
	return app
}

func (o *outboundComposerStub) SupportsOutboundSend(app string) bool {
	return app == o.app
}

func (o *outboundComposerStub) SendAppMessage(_ context.Context, scope model.ToolCallScope, req model.AppSendRequest) (any, error) {
	if scope == nil || scope.AppID() != o.app {
		return nil, fmt.Errorf("missing scope")
	}
	o.sent = append(o.sent, req)
	if o.sendErr != nil {
		return nil, o.sendErr
	}
	return o.receipt, nil
}

func TestSendWithOutcomeEnforcesOwnerBoundResourceAuthorization(t *testing.T) {
	ctx := context.Background()
	management := model.WithAccessContext(ctx, model.AccessContext{Management: true})
	outbound := &outboundComposerStub{
		app:        "lark",
		resourceID: "feishu_test_1",
		receipt:    map[string]any{"message_id": "om_test_1"},
	}
	svc := newTestService(t, Options{
		Catalog: &stubCatalog{apps: []model.App{{
			ID:      "lark",
			Name:    "Feishu",
			Enabled: true,
			Resources: []model.AppResource{{
				ID:          "feishu_test_1",
				Name:        "Feishu Test",
				Channel:     "instance.feishu_test_1",
				BindingMode: explicitOwnerBinding,
				Status:      "active",
			}},
		}}},
		MessageComposer: outbound,
	})
	if err := svc.PutAgent(ctx, model.Subscriber{ID: "agent_owner", Title: "Owner"}, model.AgentSettings{Harness: "omp", Workspace: "/tmp/w"}); err != nil {
		t.Fatal(err)
	}
	ownerSess, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_owner", OwnerID: "agent_owner"})
	if err != nil {
		t.Fatal(err)
	}
	foreignSess, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_foreign", OwnerID: "agent_other"})
	if err != nil {
		t.Fatal(err)
	}

	// Unbound resource must be rejected.
	if _, err := svc.SendWithOutcome(ctx, ownerSess.ID, model.SendRequest{Target: "feishu_test_1", Content: "hi"}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("unbound resource must be forbidden, got %v", err)
	}
	if len(outbound.sent) != 0 {
		t.Fatalf("unbound resource must not invoke outbound sender")
	}

	if _, err := svc.BindAppResource(management, "lark", "feishu_test_1", "agent_owner"); err != nil {
		t.Fatal(err)
	}

	// Cross-owner must be rejected.
	if _, err := svc.SendWithOutcome(ctx, foreignSess.ID, model.SendRequest{Target: "feishu_test_1", Content: "hi"}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("cross-owner must be forbidden, got %v", err)
	}
	if len(outbound.sent) != 0 {
		t.Fatalf("cross-owner must not invoke outbound sender")
	}

	// Matching owner succeeds.
	outcome, err := svc.SendWithOutcome(ctx, ownerSess.ID, model.SendRequest{
		Target: "feishu_test_1", Title: "T", Content: "hi", Mode: "send", RenderMode: "card",
	})
	if err != nil {
		t.Fatalf("owner send must succeed: %v", err)
	}
	if outcome.Receipt == nil || len(outbound.sent) != 1 || outbound.sent[0].ResourceID != "feishu_test_1" || outbound.sent[0].SenderOwnerID != "agent_owner" {
		t.Fatalf("unexpected outbound outcome/request: %+v %+v", outcome, outbound.sent)
	}

	// Update & card_spec validation: missing message_id, missing card_spec/card, content-only update,
	// render_mode=text with card_spec/card, combining card_spec+card, reply_to_event_id combination,
	// and message_id in send/reply must fail before reaching outbound sender.
	for _, tc := range []struct {
		name string
		req  model.SendRequest
	}{
		{"update missing message_id", model.SendRequest{Target: "feishu_test_1", Mode: "update", Card: json.RawMessage(`{"schema":"2.0"}`)}},
		{"update missing card and card_spec", model.SendRequest{Target: "feishu_test_1", Mode: "update", MessageID: "om_1"}},
		{"update content only rejected", model.SendRequest{Target: "feishu_test_1", Mode: "update", MessageID: "om_1", Content: "plain"}},
		{"update render_mode text", model.SendRequest{Target: "feishu_test_1", Mode: "update", MessageID: "om_1", RenderMode: "text", Content: "hi"}},
		{"update with reply_to_event_id", model.SendRequest{Target: "feishu_test_1", Mode: "update", MessageID: "om_1", ReplyToEventID: "evt_1", Card: json.RawMessage(`{"schema":"2.0"}`)}},
		{"update with reply_in_thread", model.SendRequest{Target: "feishu_test_1", Mode: "update", MessageID: "om_1", ReplyInThread: true, Card: json.RawMessage(`{"schema":"2.0"}`)}},
		{"send with message_id", model.SendRequest{Target: "feishu_test_1", Mode: "send", MessageID: "om_1", Content: "hi"}},
		{"reply with message_id", model.SendRequest{Target: "feishu_test_1", Mode: "reply", ReplyToEventID: "evt_1", MessageID: "om_1", Content: "hi"}},
		{"omitted mode combining reply_to_event_id and message_id", model.SendRequest{Target: "feishu_test_1", ReplyToEventID: "evt_1", MessageID: "om_1", Content: "hi"}},
		{"card_spec combined with card", model.SendRequest{Target: "feishu_test_1", CardSpec: json.RawMessage(`{"summary":"hi"}`), Card: json.RawMessage(`{"schema":"2.0"}`)}},
		{"card_spec combined with render_mode text", model.SendRequest{Target: "feishu_test_1", RenderMode: "text", Content: "hi", CardSpec: json.RawMessage(`{"summary":"hi"}`)}},
		{"non-object card_spec", model.SendRequest{Target: "feishu_test_1", CardSpec: json.RawMessage(`[1,2]`)}},
	} {
		if _, err := svc.SendWithOutcome(ctx, ownerSess.ID, tc.req); !errors.Is(err, ErrInvalid) {
			t.Fatalf("%s: expected ErrInvalid, got %v", tc.name, err)
		}
	}
	if len(outbound.sent) != 1 {
		t.Fatalf("invalid update requests must not invoke outbound sender, got %+v", outbound.sent)
	}

	// Cross-owner update must be forbidden before reaching outbound sender.
	if _, err := svc.SendWithOutcome(ctx, foreignSess.ID, model.SendRequest{
		Target: "feishu_test_1", Mode: "update", MessageID: "om_1", Card: json.RawMessage(`{"schema":"2.0"}`),
	}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("cross-owner update must be forbidden, got %v", err)
	}
	if len(outbound.sent) != 1 {
		t.Fatalf("cross-owner update must not invoke outbound sender")
	}

	// Matching owner update with custom card (and without content) succeeds.
	updateCard := json.RawMessage(`{"schema":"2.0","body":{"elements":[{"tag":"markdown","content":"resolved"}]}}`)
	updateOutcome, err := svc.SendWithOutcome(ctx, ownerSess.ID, model.SendRequest{
		Target: "feishu_test_1", Mode: "update", MessageID: "om_target_1", Card: updateCard,
	})
	if err != nil {
		t.Fatalf("owner update with card must succeed: %v", err)
	}
	if updateOutcome.Receipt == nil || len(outbound.sent) != 2 || outbound.sent[1].Request.Mode != "update" || outbound.sent[1].Request.MessageID != "om_target_1" {
		t.Fatalf("unexpected update outcome/request: %+v %+v", updateOutcome, outbound.sent)
	}

	// Omitted mode with message_id + card_spec auto-resolves to mode=update and propagates card_spec.
	inferredOutcome, err := svc.SendWithOutcome(ctx, ownerSess.ID, model.SendRequest{
		Target: "feishu_test_1", MessageID: "om_target_2", CardSpec: json.RawMessage(`{"title":"Resolved","resolved":"Done"}`),
	})
	if err != nil {
		t.Fatalf("inferred update with card_spec must succeed: %v", err)
	}
	if inferredOutcome.Receipt == nil || len(outbound.sent) != 3 || outbound.sent[2].Request.Mode != "update" || outbound.sent[2].Request.MessageID != "om_target_2" || len(outbound.sent[2].Request.CardSpec) == 0 {
		t.Fatalf("unexpected inferred update outcome/request: %+v %+v", inferredOutcome, outbound.sent)
	}
}

// TestClearWithoutAppScopeAuthorizesOnlyReadableApps verifies the fan-out clear path
// resolves its authorization before opening the write transaction, and touches
// exactly the Apps the request may read: a credential-less request still reads a
// public App, so that one is cleared while the protected App it cannot read stays
// untouched. A resolver that queried the database inside the transaction would
// deadlock on the single pooled connection.
func TestClearWithoutAppScopeAuthorizesOnlyReadableApps(t *testing.T) {
	svc := newTestService(t, Options{
		Catalog: &stubCatalog{apps: []model.App{
			{ID: "github", Name: "GitHub", Enabled: true},
			{ID: "inbox", Name: "Inbox", Enabled: true, Protected: true, RetainedHistory: true},
		}},
		AppAuthorizer: stubResourceAuthorizer{resourceID: "res1", channel: "inbox.res1", token: "tok-1"},
	})
	ctx := context.Background()

	sess, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_receiver", Title: "Receiver"})
	if err != nil {
		t.Fatalf("failed to register session: %v", err)
	}
	subscribeInSession(t, svc, sess.ID, model.Subscription{App: "github"})
	if _, err := svc.Ingest(ctx, model.Event{AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "push", Channel: "main",
		Summary: model.Summary{Title: "Push", Body: "b"}, Data: json.RawMessage(`{"n":1}`)}); err != nil {
		t.Fatalf("failed to ingest event: %v", err)
	}
	if _, err := svc.CreateSubscription(tokenContext("tok-1"), model.Subscription{
		App: "inbox", Channel: "inbox.res1", Filters: resourceFilter("res1"), EnableNotify: true,
		Mode: model.SubscriptionModeInSession, CreatedBySessionID: sess.ID,
		Enabled: true,
	}); err != nil {
		t.Fatalf("authorized subscription must be created: %v", err)
	}
	inboxEvent := ingestInboxEvent(t, svc, "inbox.res1", "m1")

	// A credential-less fan-out clear resolves readability per App: a public App is
	// readable without a credential, so its delivered event is marked seen, while
	// the protected App is not part of this request's scope and stays unread.
	if err := svc.Clear(ctx, sess.ID, model.ClearRequest{Target: "badges"}); err != nil {
		t.Fatalf("an unauthorized fan-out clear must not deadlock or fail: %v", err)
	}
	page, err := svc.Events(ctx, sess.ID, "github", "", 10)
	if err != nil {
		t.Fatalf("failed to list events: %v", err)
	}
	if len(page.Events) == 0 || !page.Events[0].State.Seen {
		t.Fatalf("a fan-out clear must mark the readable public app seen, got %+v", page.Events)
	}
	protected, err := svc.Detail(tokenContext("tok-1"), sess.ID, inboxEvent.ID, false)
	if err != nil {
		t.Fatalf("failed to read the protected event: %v", err)
	}
	if protected.State.Seen {
		t.Fatalf("a credential-less fan-out clear must leave the protected app unread, got %+v", protected.State)
	}

	// An authorized fan-out clear reaches the protected App too, and the public App
	// it already covered stays read.
	if err := svc.Clear(tokenContext("tok-1"), sess.ID, model.ClearRequest{Target: "badges"}); err != nil {
		t.Fatalf("an authorized fan-out clear must succeed: %v", err)
	}
	page, err = svc.Events(ctx, sess.ID, "github", "", 10)
	if err != nil {
		t.Fatalf("failed to list events after clear: %v", err)
	}
	if !page.Events[0].State.Seen {
		t.Fatalf("the fan-out clear must mark the readable app seen, got %+v", page.Events[0].State)
	}
	protected, err = svc.Detail(tokenContext("tok-1"), sess.ID, inboxEvent.ID, false)
	if err != nil {
		t.Fatalf("failed to read the protected event after clear: %v", err)
	}
	if !protected.State.Seen {
		t.Fatalf("the authorized fan-out clear must mark the protected app seen, got %+v", protected.State)
	}
}

// TestFirstRegistrationBindsAnUnknownDispatch verifies the lost-answer race: a
// Runtime that accepted the request but never answered leaves the trigger unknown,
// and the first real Harness registration still binds it with the authoritative
// session id. A second registration never replaces an established session.
func TestFirstRegistrationBindsAnUnknownDispatch(t *testing.T) {
	runtimes := &stubRuntimeDirectory{create: func(context.Context, model.RuntimeCreateRequest) (model.RuntimeCreateResult, error) {
		return model.RuntimeCreateResult{}, model.RuntimeDeliveryError{Dispatched: true, Err: errors.New("connection reset after write")}
	}}
	svc := newTestService(t, Options{
		Catalog:  &stubCatalog{apps: []model.App{{ID: "github", Name: "GitHub", Enabled: true}}},
		Runtimes: runtimes,
	})
	ctx := context.Background()

	if err := svc.PutAgent(ctx, model.Subscriber{ID: "agent_lost", Title: "Agent"}, model.AgentSettings{
		Runtime: "herdr", Harness: "omp", Workspace: "/tmp/lost-ws",
	}); err != nil {
		t.Fatalf("failed to put agent: %v", err)
	}
	if _, err := svc.CreateSubscription(ctx, model.Subscription{
		App: "github", Mode: model.SubscriptionModeNewSession, OwnerID: "agent_lost",
		Enabled: true,
		NewSessionSetup: &model.NewSessionSetup{
			Runtime: "herdr", Harness: "omp", Workspace: "/tmp/lost-ws", Instruction: "handle it",
		},
	}); err != nil {
		t.Fatalf("failed to create subscription: %v", err)
	}
	if _, err := svc.Ingest(ctx, model.Event{AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "push", Channel: "main",
		Summary: model.Summary{Title: "Push", Body: "b"}, Data: json.RawMessage(`{"n":1}`)}); err != nil {
		t.Fatalf("failed to ingest event: %v", err)
	}

	status, _, _, _ := waitForTrigger(t, svc, func(status, _, _, _ string) bool {
		return status == TriggerStatusUnknown
	})
	if status != TriggerStatusUnknown {
		t.Fatalf("a lost answer must be recorded as unknown, got %q", status)
	}
	triggerID := newestTriggerID(t, svc)

	registered, err := svc.RegisterSession(ctx, model.Subscriber{
		ID: "sess_late", Title: "Late", Harness: "omp", Workspace: "/tmp/lost-ws", TriggerID: triggerID,
	})
	if err != nil {
		t.Fatalf("the first real registration must bind an unknown dispatch: %v", err)
	}
	status, sessionID, _, deliveryErr := readTrigger(t, svc, triggerID)
	if status != TriggerStatusStarted || sessionID != registered.ID {
		t.Fatalf("an unknown dispatch must resolve to the registered session, got status=%q session=%q", status, sessionID)
	}
	if deliveryErr == "" {
		t.Fatalf("the unknown dispatch diagnostic must stay visible after registration")
	}

	// A later registration can never re-point an established session.
	if _, err := svc.RegisterSession(ctx, model.Subscriber{
		ID: "sess_other", Title: "Other", Harness: "omp", Workspace: "/tmp/lost-ws", TriggerID: triggerID,
	}); err != nil {
		t.Fatalf("a later registration must not fail the caller: %v", err)
	}
	status, sessionID, _, _ = readTrigger(t, svc, triggerID)
	if status != TriggerStatusStarted || sessionID != registered.ID {
		t.Fatalf("an established session must never be replaced, got status=%q session=%q", status, sessionID)
	}
	if got := len(runtimes.recorded()); got != 1 {
		t.Fatalf("binding an unknown dispatch must never re-issue a creation request, got %d", got)
	}
}

// TestManagedRegistrationRejectsRuntimeConflict verifies that a managed registration
// cannot re-point a launched session - or the subscriptions that inherit from it - at
// a different execution target than the one that launched it.
func TestManagedRegistrationRejectsRuntimeConflict(t *testing.T) {
	runtimes := &stubRuntimeDirectory{create: func(context.Context, model.RuntimeCreateRequest) (model.RuntimeCreateResult, error) {
		return model.RuntimeCreateResult{Status: model.RuntimeStatusCreated, SessionRef: "rt-9", Entry: validEntry()}, nil
	}}
	svc := newTestService(t, Options{
		Catalog:  &stubCatalog{apps: []model.App{{ID: "github", Name: "GitHub", Enabled: true}}},
		Runtimes: runtimes,
	})
	ctx := context.Background()

	if err := svc.PutAgent(ctx, model.Subscriber{ID: "agent_conflict", Title: "Agent"}, model.AgentSettings{
		Runtime: "herdr", Harness: "omp", Workspace: "/tmp/conflict-ws",
	}); err != nil {
		t.Fatalf("failed to put agent: %v", err)
	}
	if _, err := svc.CreateSubscription(ctx, model.Subscription{
		App: "github", Mode: model.SubscriptionModeNewSession, OwnerID: "agent_conflict",
		Enabled: true,
		NewSessionSetup: &model.NewSessionSetup{
			Runtime: "herdr", Harness: "omp", Workspace: "/tmp/conflict-ws", Instruction: "handle it",
		},
	}); err != nil {
		t.Fatalf("failed to create subscription: %v", err)
	}
	if _, err := svc.Ingest(ctx, model.Event{AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "push", Channel: "main",
		Summary: model.Summary{Title: "Push", Body: "b"}, Data: json.RawMessage(`{"n":1}`)}); err != nil {
		t.Fatalf("failed to ingest event: %v", err)
	}
	waitForTrigger(t, svc, func(status, _, _, _ string) bool { return status == TriggerStatusLaunching })
	triggerID := newestTriggerID(t, svc)

	if _, err := svc.RegisterSession(ctx, model.Subscriber{
		ID: "sess_conflict", Title: "Conflict", Harness: "omp", Workspace: "/tmp/conflict-ws",
		TriggerID:      triggerID,
		LaunchSettings: &model.AgentSettings{Runtime: "other-runtime"},
	}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("a contradictory launch runtime must be refused, got %v", err)
	}
	if _, err := svc.RegisterSession(ctx, model.Subscriber{
		ID: "sess_conflict", Title: "Conflict", Harness: "omp", Workspace: "/tmp/conflict-ws",
		TriggerID:      triggerID,
		LaunchSettings: &model.AgentSettings{Runtime: "herdr"},
	}); err != nil {
		t.Fatalf("restating the frozen runtime must be accepted: %v", err)
	}
	_, sessionID, _, _ := readTrigger(t, svc, triggerID)
	if sessionID != "sess_conflict" {
		t.Fatalf("a consistent registration must bind the session, got %q", sessionID)
	}
}

// newestTriggerID reports the id of the most recently created trigger.
func newestTriggerID(t *testing.T, svc *Service) string {
	t.Helper()
	var triggerID string
	if err := svc.db.QueryRow(`SELECT id FROM triggers ORDER BY created_at DESC LIMIT 1`).Scan(&triggerID); err != nil {
		t.Fatalf("failed to read the newest trigger: %v", err)
	}
	return triggerID
}

// TestNewSessionSetupKeepsTargetWorkspaceLiteral verifies that the frozen snapshot
// records the workspace the caller named: the workspace belongs to the execution
// target, and a leading `~` is expanded by the runtime that owns the machine, never
// by the gateway that froze the snapshot.
func TestNewSessionSetupKeepsTargetWorkspaceLiteral(t *testing.T) {
	runtimes := &stubRuntimeDirectory{}
	svc := newTestService(t, Options{
		Catalog:  &stubCatalog{apps: []model.App{{ID: "github", Name: "GitHub", Enabled: true}}},
		Runtimes: runtimes,
	})
	ctx := context.Background()

	if err := svc.PutAgent(ctx, model.Subscriber{ID: "agent_target", Title: "Agent"}, model.AgentSettings{
		Runtime: "herdr", Harness: "omp", Workspace: "~/amg-check",
	}); err != nil {
		t.Fatalf("failed to put agent: %v", err)
	}
	created, err := svc.CreateSubscription(ctx, model.Subscription{
		App: "github", Mode: model.SubscriptionModeNewSession, OwnerID: "agent_target",
		Enabled: true,
		NewSessionSetup: &model.NewSessionSetup{
			Runtime: "herdr", Harness: "omp", Workspace: "~/amg-check", Instruction: "handle it",
		},
	})
	if err != nil {
		t.Fatalf("failed to create subscription: %v", err)
	}
	if created.NewSessionSetup == nil || created.NewSessionSetup.Workspace != "~/amg-check" {
		t.Fatalf("the frozen snapshot must record the target workspace literal, got %+v", created.NewSessionSetup)
	}

	if _, err := svc.Ingest(ctx, model.Event{AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "push", Channel: "main",
		Summary: model.Summary{Title: "Push", Body: "b"}, Data: json.RawMessage(`{"n":1}`)}); err != nil {
		t.Fatalf("failed to ingest event: %v", err)
	}
	waitForTrigger(t, svc, func(status, _, receiptRef, _ string) bool {
		return status == TriggerStatusLaunching && receiptRef != ""
	})
	triggers, err := svc.Triggers(ctx, "agent_target")
	if err != nil || len(triggers) != 1 {
		t.Fatalf("failed to read the trigger: %v", err)
	}
	if triggers[0].Settings.Workspace != "~/amg-check" {
		t.Fatalf("the frozen launch must carry the workspace literal, got %q", triggers[0].Settings.Workspace)
	}
	if requests := runtimes.recorded(); len(requests) != 1 || requests[0].Workspace != "~/amg-check" {
		t.Fatalf("the creation request must carry the target workspace literal, got %+v", requests)
	}
}

// Workspace registration must preserve the configured target identity. A gateway
// cannot infer whether a relative spelling and an absolute path name the same place.
func TestWorkspaceBindingsCompareWithoutHostResolution(t *testing.T) {
	svc := newTestService(t, Options{})
	ctx := context.Background()

	seedTrigger := func(triggerID, workspaceLiteral string) {
		t.Helper()
		settings, err := json.Marshal(model.AgentSettings{Runtime: "herdr", Harness: "omp", Workspace: workspaceLiteral})
		if err != nil {
			t.Fatalf("failed to marshal settings: %v", err)
		}
		// Each seeded trigger names its own event: an event launches one session per
		// subscription, so the identity is per trigger and never shared.
		if _, err := svc.db.Exec(`
			INSERT INTO triggers (id, event_id, rule_id, agent_id, settings_json, summary_json, instruction, status, error, runtime, runtime_request_id, notify, created_at)
			VALUES (?, ?, 'sub_ws', 'agent_ws', ?, '{}', 'instruction', ?, '', 'herdr', ?, 0, ?)
		`, triggerID, "evt_"+triggerID, string(settings), TriggerStatusLaunching, "rtreq_"+triggerID, time.Now().UTC()); err != nil {
			t.Fatalf("failed to seed trigger: %v", err)
		}
	}

	// The binding restated exactly as it was recorded is accepted.
	seedTrigger("trg_ws_same", "~/amg-check")
	if _, err := svc.RegisterSession(ctx, model.Subscriber{
		ID: "sess_ws_same", Title: "Same", Harness: "omp", Workspace: "~/amg-check",
		TriggerID:      "trg_ws_same",
		LaunchSettings: &model.AgentSettings{Harness: "omp", Workspace: "~/amg-check"},
	}); err != nil {
		t.Fatalf("restating the target workspace literal must be accepted: %v", err)
	}

	// A gateway-expanded path is a different binding; it must not silently authorize
	// the literal on an execution target with a different filesystem.
	expanded, err := filepath.Abs(filepath.Clean("~/amg-check"))
	if err != nil {
		t.Fatalf("failed to expand the workspace: %v", err)
	}
	seedTrigger("trg_ws_expanded", expanded)
	if _, err := svc.RegisterSession(ctx, model.Subscriber{
		ID: "sess_ws_expanded", Title: "Expanded", Harness: "omp", Workspace: "~/amg-check",
		TriggerID:      "trg_ws_expanded",
		LaunchSettings: &model.AgentSettings{Harness: "omp", Workspace: "~/amg-check"},
	}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("a gateway-expanded workspace must not authorize a different target binding: %v", err)
	}

	// A genuinely different workspace is still a contradiction.
	seedTrigger("trg_ws_other", "~/other-check")
	if _, err := svc.RegisterSession(ctx, model.Subscriber{
		ID: "sess_ws_other", Title: "Other", Harness: "omp", Workspace: "~/amg-check",
		TriggerID:      "trg_ws_other",
		LaunchSettings: &model.AgentSettings{Harness: "omp", Workspace: "~/amg-check"},
	}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("a different target workspace must be refused, got %v", err)
	}
}

// TestLaunchDiagnosticsMergeWithoutErasing verifies that a known delivery fault
// survives a later status-lookup failure: the diagnostics are merged, the recorded
// receipt is preserved, and repeating the same failure records nothing new.
func TestLaunchDiagnosticsMergeWithoutErasing(t *testing.T) {
	runtimes := &stubRuntimeDirectory{}
	svc := newTestService(t, Options{
		Catalog:  &stubCatalog{apps: []model.App{{ID: "github", Name: "GitHub", Enabled: true}}},
		Runtimes: runtimes,
	})
	ctx := context.Background()

	if err := svc.PutAgent(ctx, model.Subscriber{ID: "agent_merge", Title: "Agent"}, model.AgentSettings{
		Runtime: "herdr", Harness: "omp", Workspace: "/tmp/merge-ws",
	}); err != nil {
		t.Fatalf("failed to put agent: %v", err)
	}
	if _, err := svc.CreateSubscription(ctx, model.Subscription{
		App: "github", Mode: model.SubscriptionModeNewSession, OwnerID: "agent_merge",
		Enabled: true,
		NewSessionSetup: &model.NewSessionSetup{
			Runtime: "herdr", Harness: "omp", Workspace: "/tmp/merge-ws", Instruction: "handle it",
		},
	}); err != nil {
		t.Fatalf("failed to create subscription: %v", err)
	}

	runtimes.create = func(ctx context.Context, req model.RuntimeCreateRequest) (model.RuntimeCreateResult, error) {
		if _, err := svc.RegisterSession(ctx, model.Subscriber{
			ID: "sess_merge", Title: "Merge", Harness: "omp", Workspace: "/tmp/merge-ws",
			TriggerID: req.TriggerID,
		}); err != nil {
			return model.RuntimeCreateResult{}, err
		}
		return model.RuntimeCreateResult{
			Status:     model.RuntimeStatusCreated,
			SessionRef: "rt-merge-1",
			Entry:      validEntry(),
			Error:      "session created but initial instruction was not delivered: prompt rejected",
		}, nil
	}
	if _, err := svc.Ingest(ctx, model.Event{AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "push", Channel: "main",
		Summary: model.Summary{Title: "Push", Body: "b"}, Data: json.RawMessage(`{"n":1}`)}); err != nil {
		t.Fatalf("failed to ingest event: %v", err)
	}
	waitForTrigger(t, svc, func(status, sessionID, receiptRef, deliveryErr string) bool {
		return status == TriggerStatusStarted && receiptRef == "rt-merge-1"
	})
	triggerID := newestTriggerID(t, svc)

	// The runtime becomes unreachable and the status lookup fails. The known
	// delivery fault and the lookup failure are both recorded, and the receipt stays.
	svc.recordLaunchUnknown(triggerID, "启动结果未知：查询原请求失败（dial herdr: connection refused）")
	status, sessionID, receiptRef, deliveryErr := readTrigger(t, svc, triggerID)
	if status != TriggerStatusStarted || sessionID != "sess_merge" || receiptRef != "rt-merge-1" {
		t.Fatalf("a lookup failure must not downgrade the started session, got status=%q session=%q receipt=%q", status, sessionID, receiptRef)
	}
	if !strings.Contains(deliveryErr, "initial instruction was not delivered") || !strings.Contains(deliveryErr, "dial herdr: connection refused") {
		t.Fatalf("the recorded diagnostics must be merged, not overwritten, got %q", deliveryErr)
	}

	// Repeating the same lookup failure records nothing new.
	svc.recordLaunchUnknown(triggerID, "启动结果未知：查询原请求失败（dial herdr: connection refused）")
	_, _, _, merged := readTrigger(t, svc, triggerID)
	if merged != deliveryErr {
		t.Fatalf("a repeated diagnostic must be idempotent, got %q vs %q", merged, deliveryErr)
	}
}

// TestSubscriptionDeliveryContract pins the Core-side delivery declaration gate:
// unknown modes and modes the App or a selected event type does not declare are
// refused with the supported modes named, and only omitted mode/notify fields take
// the App defaults while explicit choices stay untouched.
func TestSubscriptionDeliveryContract(t *testing.T) {
	alerts := model.App{
		ID: "alerts", Name: "Alerts", Enabled: true,
		EventTypes: []string{"alert.created", "alert.resolved"},
		Delivery: model.AppDelivery{
			Modes:         []string{model.SubscriptionModeInSession, model.SubscriptionModeNewSession},
			DefaultMode:   model.SubscriptionModeInSession,
			DefaultNotify: true,
			ByEventType: map[string][]string{
				"alert.created":  {model.SubscriptionModeInSession, model.SubscriptionModeNewSession},
				"alert.resolved": {model.SubscriptionModeInSession},
			},
		},
	}
	inbox := model.App{ID: "inbox", Name: "Inbox", Enabled: true, Delivery: model.AppDelivery{
		Modes: []string{model.SubscriptionModeInSession}, DefaultMode: model.SubscriptionModeInSession,
	}}
	svc := newTestService(t, Options{
		Catalog:  &stubCatalog{apps: []model.App{alerts, inbox}},
		Runtimes: newRuntimeStub(),
	})
	ctx := context.Background()

	sess, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_delivery", Title: "Delivery"})
	if err != nil {
		t.Fatalf("register session: %v", err)
	}

	// An unknown mode is refused before any App logic, and the refusal names both known modes.
	_, err = svc.CreateSubscription(ctx, model.Subscription{
		App: "inbox", Mode: "sometimes", CreatedBySessionID: sess.ID,
	})
	if !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), model.SubscriptionModeInSession) || !strings.Contains(err.Error(), model.SubscriptionModeNewSession) {
		t.Fatalf("an unknown mode must be refused with the supported modes listed, got %v", err)
	}

	// The Inbox declaration is in-session only, so new-session is refused by its own contract.
	_, err = svc.CreateSubscription(ctx, model.Subscription{
		App: "inbox", Mode: model.SubscriptionModeNewSession, CreatedBySessionID: sess.ID,
	})
	if !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), "supported modes") {
		t.Fatalf("inbox new-session must be refused by its declaration, got %v", err)
	}

	// An omitted mode takes the App's declared default.
	defaulted, err := svc.CreateSubscription(ctx, model.Subscription{
		App: "inbox", CreatedBySessionID: sess.ID, Enabled: true,
	})
	if err != nil {
		t.Fatalf("default-mode inbox subscription: %v", err)
	}
	if defaulted.Mode != model.SubscriptionModeInSession {
		t.Fatalf("expected the app default mode %q, got %q", model.SubscriptionModeInSession, defaulted.Mode)
	}

	// A new-session mode must be supported by every event type the filters reach:
	// selecting both types reaches alert.resolved, which declares in-session only.
	conflictFilters := []model.Condition{{Path: "type", Op: "in", Value: json.RawMessage(`["alert.created","alert.resolved"]`)}}
	_, err = svc.CreateSubscription(ctx, model.Subscription{
		App: "alerts", Mode: model.SubscriptionModeNewSession, OwnerID: "agent_delivery",
		Filters: conflictFilters, Enabled: true,
		NewSessionSetup: &model.NewSessionSetup{Runtime: testRuntimeID, Instruction: "handle"},
	})
	if !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), "alert.resolved") {
		t.Fatalf("a filter selecting an event type without the mode must be refused, got %v", err)
	}

	// Without a type filter the subscription reaches every declared event type, so the
	// same conflict applies even though no filter names it.
	_, err = svc.CreateSubscription(ctx, model.Subscription{
		App: "alerts", Mode: model.SubscriptionModeNewSession, OwnerID: "agent_delivery",
		Enabled:         true,
		NewSessionSetup: &model.NewSessionSetup{Runtime: testRuntimeID, Instruction: "handle"},
	})
	if !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), "alert.resolved") {
		t.Fatalf("an unfiltered new-session subscription must cover every event type, got %v", err)
	}

	// The event type that declares the mode is accepted.
	if err := svc.PutAgent(ctx, model.Subscriber{ID: "agent_delivery", Kind: "agent", Title: "Delivery Agent"}, model.AgentSettings{Harness: "omp", Workspace: "/tmp/delivery-ws"}); err != nil {
		t.Fatalf("put agent: %v", err)
	}
	accepted := subscribeNewSession(t, svc, "agent_delivery", model.Subscription{
		App:     "alerts",
		Filters: []model.Condition{{Path: "type", Op: "eq", Value: json.RawMessage(`"alert.created"`)}},
	})
	if accepted.Mode != model.SubscriptionModeNewSession {
		t.Fatalf("the declaring event type must accept the mode, got %q", accepted.Mode)
	}

	// Omitted enable-notify takes the App default; explicit choices stay untouched.
	notified, err := svc.CreateSubscription(ctx, model.Subscription{
		App: "alerts", CreatedBySessionID: sess.ID, Enabled: true,
	})
	if err != nil {
		t.Fatalf("default-notify subscription: %v", err)
	}
	if !notified.EnableNotify {
		t.Fatal("an omitted enable-notify must take the app default notify=true")
	}
	explicitFalse := false
	quiet, err := svc.CreateSubscription(ctx, model.Subscription{
		App: "alerts", CreatedBySessionID: sess.ID, Enabled: true,
		EnableNotify: false, ExplicitNotify: &explicitFalse,
	})
	if err != nil {
		t.Fatalf("explicit-false subscription: %v", err)
	}
	if quiet.EnableNotify {
		t.Fatal("an explicit enable-notify=false must never be overridden by the app default")
	}
}
