package core

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/arcadia/amg/internal/model"
	"github.com/arcadia/amg/internal/plugin"
)

// TestRetiredDirectRuleMovesToInboxDefaultAddress pins the FAC-23 subscription
// mapping: an in-session direct agent_message rule moves to the owning session's
// Inbox default address, keeping its mode, filters and notify flag and appending
// one new revision; the original revision stays. The moved rule delivers, and a
// second restart is a no-op.
func TestRetiredDirectRuleMovesToInboxDefaultAddress(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	svc, err := New(ctx, Options{DataDir: dir})
	if err != nil {
		t.Fatalf("service: %v", err)
	}
	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_receiver", Title: "R", Harness: "omp", Workspace: "/tmp/w"}); err != nil {
		t.Fatalf("register: %v", err)
	}
	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_disabled", Title: "D", Harness: "omp", Workspace: "/tmp/w"}); err != nil {
		t.Fatalf("register disabled receiver: %v", err)
	}
	now := time.Now().UTC()
	filters := `[{"path":"data.message.data.kind","op":"eq","value":"ping"}]`
	if _, err := svc.db.ExecContext(ctx, `
		INSERT INTO subscriptions (id, mode, owner_id, created_by_session_id, app_id, channel, filters_json, notify, behaviors_json, enabled, created_at, enabled_at, revision, setup_json, instruction)
		VALUES ('sub_direct', ?, 'sess_receiver', 'sess_receiver', 'agent_message', 'direct', ?, 1, '[]', 1, ?, ?, 1, NULL, '')
	`, model.SubscriptionModeInSession, filters, now, now); err != nil {
		t.Fatalf("seed subscription: %v", err)
	}
	if _, err := svc.db.ExecContext(ctx, `
		INSERT INTO subscription_revisions (subscription_id, revision, owner_id, app_id, channel, filters_json, notify, behaviors_json, instruction, enabled, setup_json, effective_at)
		VALUES ('sub_direct', 1, 'sess_receiver', 'agent_message', 'direct', ?, 1, '[]', '', 1, NULL, ?)
	`, filters, now); err != nil {
		t.Fatalf("seed revision: %v", err)
	}
	// A rule the user had disabled must stay disabled after the move: dispatch
	// follows the revision, so an appended revision that claims enabled would
	// revive it.
	if _, err := svc.db.ExecContext(ctx, `
		INSERT INTO subscriptions (id, mode, owner_id, created_by_session_id, app_id, channel, filters_json, notify, behaviors_json, enabled, created_at, enabled_at, revision, setup_json, instruction)
		VALUES ('sub_direct_disabled', ?, 'sess_disabled', 'sess_disabled', 'agent_message', 'direct', ?, 0, '[]', 0, ?, ?, 1, NULL, '')
	`, model.SubscriptionModeInSession, filters, now, now); err != nil {
		t.Fatalf("seed disabled subscription: %v", err)
	}
	if _, err := svc.db.ExecContext(ctx, `
		INSERT INTO subscription_revisions (subscription_id, revision, owner_id, app_id, channel, filters_json, notify, behaviors_json, instruction, enabled, setup_json, effective_at)
		VALUES ('sub_direct_disabled', 1, 'sess_disabled', 'agent_message', 'direct', ?, 0, '[]', '', 0, NULL, ?)
	`, filters, now); err != nil {
		t.Fatalf("seed disabled revision: %v", err)
	}
	if err := svc.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	reg, regErr := plugin.New(ctx, plugin.Options{DataDir: dir})
	if regErr != nil {
		t.Fatalf("registry: %v", regErr)
	}
	t.Cleanup(func() { _ = reg.Close() })
	svc, err = New(ctx, Options{DataDir: dir, Catalog: reg, AppAuthorizer: reg, MessageComposer: reg})
	if err != nil {
		t.Fatalf("restart: %v", err)
	}
	defer svc.Close()

	var app, channel, mode, keptFilters string
	var notify, enabled, revision int
	if err := svc.db.QueryRowContext(ctx, `
		SELECT app_id, COALESCE(channel,''), mode, filters_json, notify, enabled, revision
		FROM subscriptions WHERE id = 'sub_direct'`).Scan(&app, &channel, &mode, &keptFilters, &notify, &enabled, &revision); err != nil {
		t.Fatalf("read moved rule: %v", err)
	}
	if app != "inbox" || channel != model.SessionAddress("sess_receiver") {
		t.Fatalf("expected app=inbox channel=%s, got %q/%q", model.SessionAddress("sess_receiver"), app, channel)
	}
	if mode != model.SubscriptionModeInSession || notify != 1 || enabled != 1 {
		t.Fatalf("expected mode/notify/enabled kept, got %q/%d/%d", mode, notify, enabled)
	}
	if keptFilters != filters {
		t.Fatalf("expected filters preserved, got %s", keptFilters)
	}
	if revision != 2 {
		t.Fatalf("expected revision 2, got %d", revision)
	}
	var count int
	if err := svc.db.QueryRowContext(ctx, `SELECT count(*) FROM subscription_revisions WHERE subscription_id = 'sub_direct'`).Scan(&count); err != nil {
		t.Fatalf("count revisions: %v", err)
	}
	if count != 2 {
		t.Fatalf("expected the original plus one moved revision, got %d", count)
	}
	var rev1App string
	var rev2App, rev2Channel string
	if err := svc.db.QueryRowContext(ctx, `SELECT app_id FROM subscription_revisions WHERE subscription_id='sub_direct' AND revision=1`).Scan(&rev1App); err != nil {
		t.Fatalf("rev1: %v", err)
	}
	if err := svc.db.QueryRowContext(ctx, `SELECT app_id, COALESCE(channel,'') FROM subscription_revisions WHERE subscription_id='sub_direct' AND revision=2`).Scan(&rev2App, &rev2Channel); err != nil {
		t.Fatalf("rev2: %v", err)
	}
	if rev1App != "agent_message" || rev2App != "inbox" || rev2Channel != model.SessionAddress("sess_receiver") {
		t.Fatalf("unexpected revisions: rev1=%q rev2=%q/%q", rev1App, rev2App, rev2Channel)
	}
	// The disabled rule moves to the same shape but stays disabled, row and
	// latest revision alike.
	var disabledChannel, disabledMode string
	var disabledEnabled, disabledRevision int
	if err := svc.db.QueryRowContext(ctx, `
		SELECT COALESCE(channel,''), mode, enabled, revision
		FROM subscriptions WHERE id = 'sub_direct_disabled'`).Scan(&disabledChannel, &disabledMode, &disabledEnabled, &disabledRevision); err != nil {
		t.Fatalf("read moved disabled rule: %v", err)
	}
	if disabledChannel != model.SessionAddress("sess_disabled") || disabledMode != model.SubscriptionModeInSession {
		t.Fatalf("expected the disabled rule to keep its mode and gain the default address, got %q/%q", disabledMode, disabledChannel)
	}
	if disabledEnabled != 0 || disabledRevision != 2 {
		t.Fatalf("expected a disabled row at revision 2, got enabled=%d revision=%d", disabledEnabled, disabledRevision)
	}
	var disabledRevEnabled int
	if err := svc.db.QueryRowContext(ctx, `
		SELECT enabled FROM subscription_revisions WHERE subscription_id = 'sub_direct_disabled' AND revision = 2`).Scan(&disabledRevEnabled); err != nil {
		t.Fatalf("read the moved disabled revision: %v", err)
	}
	if disabledRevEnabled != 0 {
		t.Fatalf("the moved revision revived a disabled rule (enabled=%d)", disabledRevEnabled)
	}
	// The rule now watches the receiver's address, so a message addressed to the
	// session is delivered to it, and a second restart changes nothing.
	if _, err := svc.Send(ctx, "sess_receiver", model.SendRequest{Target: model.SessionAddress("sess_receiver"), Content: "direct probe", Data: json.RawMessage(`{"kind":"ping"}`)}); err != nil {
		t.Fatalf("send to default address: %v", err)
	}
	access := model.WithAccessContext(ctx, model.AccessContext{SessionID: "sess_receiver"})
	page, err := svc.Events(access, "sess_receiver", "inbox", "", 10)
	if err != nil || len(page.Events) != 1 {
		t.Fatalf("expected the moved rule to deliver one event, got %+v (err %v)", page.Events, err)
	}
	unread := 0
	for _, b := range historicalInboxBadges(t, svc, access, "sess_receiver") {
		if b.App.ID == "inbox" {
			unread = b.UnreadCount
		}
	}
	if unread != 1 {
		t.Fatalf("expected one unread event under inbox, got %d", unread)
	}
	// A message addressed to the disabled rule's session is not delivered: with
	// the registration's own default rules removed, the migrated rule is the only
	// one left and a disabled revision must not participate.
	if _, err := svc.db.ExecContext(ctx, `
		DELETE FROM subscriptions
		WHERE (owner_id = 'sess_disabled' OR created_by_session_id = 'sess_disabled') AND id != 'sub_direct_disabled'`); err != nil {
		t.Fatalf("remove the disabled session's default rules: %v", err)
	}
	if _, err := svc.Send(ctx, "sess_receiver", model.SendRequest{Target: model.SessionAddress("sess_disabled"), Content: "disabled probe", Data: json.RawMessage(`{"kind":"ping"}`)}); err != nil {
		t.Fatalf("send to the disabled rule's address: %v", err)
	}
	disabledAccess := model.WithAccessContext(ctx, model.AccessContext{SessionID: "sess_disabled"})
	if page, err := svc.Events(disabledAccess, "sess_disabled", "inbox", "", 10); err != nil || len(page.Events) != 0 {
		t.Fatalf("a disabled rule delivered an event, got %+v (err %v)", page.Events, err)
	}
	for _, b := range historicalInboxBadges(t, svc, disabledAccess, "sess_disabled") {
		if b.App.ID == "inbox" && b.UnreadCount != 0 {
			t.Fatalf("a disabled rule raised an unread badge, got %d", b.UnreadCount)
		}
	}
	if err := svc.Close(); err != nil {
		t.Fatalf("close2: %v", err)
	}
	svc, err = New(ctx, Options{DataDir: dir, Catalog: reg, AppAuthorizer: reg, MessageComposer: reg})
	if err != nil {
		t.Fatalf("restart2: %v", err)
	}
	if err := svc.db.QueryRowContext(ctx, `SELECT revision FROM subscriptions WHERE id='sub_direct'`).Scan(&revision); err != nil {
		t.Fatalf("revision after restart: %v", err)
	}
	if revision != 2 {
		t.Fatalf("second restart must not add a revision, got %d", revision)
	}
	if err := svc.db.QueryRowContext(ctx, `SELECT count(*) FROM subscription_revisions WHERE subscription_id='sub_direct'`).Scan(&count); err != nil {
		t.Fatalf("count after restart: %v", err)
	}
	if count != 2 {
		t.Fatalf("second restart must not add a revision, got %d", count)
	}
	if err := svc.db.QueryRowContext(ctx, `
		SELECT enabled, revision FROM subscriptions WHERE id = 'sub_direct_disabled'`).Scan(&disabledEnabled, &disabledRevision); err != nil {
		t.Fatalf("disabled rule after restart: %v", err)
	}
	if disabledEnabled != 0 || disabledRevision != 2 {
		t.Fatalf("second restart changed the disabled rule: enabled=%d revision=%d", disabledEnabled, disabledRevision)
	}
}

// historicalInboxBadges reads the subscriber's badge list for the assertions
// above without shadowing the production read path.
func historicalInboxBadges(t *testing.T, svc *Service, ctx context.Context, subscriberID string) []model.AppBadge {
	t.Helper()
	badges, err := svc.Apps(ctx, subscriberID)
	if err != nil {
		t.Fatalf("badges: %v", err)
	}
	return badges
}
