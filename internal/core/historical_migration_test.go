package core

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/arcadia/amg/internal/model"
	"github.com/arcadia/amg/internal/plugin"
)

// TestRetiredEventArchiveKeepsFactsReadable drives the FAC-23 fact move through
// a real Service and its embedded stream: a database written with the retired
// App identities is restarted on the cutover binary, and every stored fact has
// to survive - the event id, the payload bytes, the channel the event really
// arrived on, the unread state, the trigger row and the notification - while the
// archive stays readable through the ordinary detail and retained reads. A
// second restart must move nothing and duplicate nothing.
func TestRetiredEventArchiveKeepsFactsReadable(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	directData := json.RawMessage(`{"format":"amg.message.v1","from":"sess_a","target":"sess_b","message":{"title":"Legacy direct","content":"hello","data":{"order_id":9007199254740993}}}`)
	channelData := json.RawMessage(`{"format":"amg.message.v1","from":"sess_a","message":{"title":"Legacy broadcast","content":"ops","data":{}}}`)
	webhookData := json.RawMessage(`{"ping":true}`)

	// 1. The pre-cutover database: events of the retired Apps, one unread state,
	// one notification and one historical trigger.
	legacy, err := New(ctx, Options{DataDir: dir})
	if err != nil {
		t.Fatalf("start pre-cutover service: %v", err)
	}
	direct, err := legacy.Ingest(ctx, model.Event{
		AppID: "agent_message", Type: "direct", Channel: "direct", DedupKey: "del-1",
		Data:   directData,
		Source: model.Source{Platform: "agent", Verified: true},
	})
	if err != nil {
		t.Fatalf("ingest legacy direct event: %v", err)
	}
	channel, err := legacy.Ingest(ctx, model.Event{
		AppID: "agent_message", Type: "channel", Channel: "ops.team",
		Data:   channelData,
		Source: model.Source{Platform: "agent", Verified: true},
	})
	if err != nil {
		t.Fatalf("ingest legacy channel event: %v", err)
	}
	webhook, err := legacy.Ingest(ctx, model.Event{
		AppID: "webhook", Type: "webhook.received",
		Data:   webhookData,
		Source: model.Source{Platform: "webhook", Verified: false},
	})
	if err != nil {
		t.Fatalf("ingest legacy webhook event: %v", err)
	}
	now := time.Now().UTC()
	if _, err := legacy.db.ExecContext(ctx, `
		INSERT INTO event_states (subscriber_id, event_id, seen, notification_cleared, notification_replaced, notify)
		VALUES ('sess_b', ?, 0, 0, 0, 1)
	`, direct.ID); err != nil {
		t.Fatalf("seed legacy event state: %v", err)
	}
	if _, err := legacy.db.ExecContext(ctx, `
		INSERT INTO event_states (subscriber_id, event_id, seen, notification_cleared, notification_replaced, notify)
		VALUES ('sess_b', ?, 1, 0, 0, 1)
	`, webhook.ID); err != nil {
		t.Fatalf("seed legacy notification state: %v", err)
	}
	if _, err := legacy.db.ExecContext(ctx, `
		INSERT INTO notifications (id, subscriber_id, event_id, app_id, summary_json, received_at, merge_key)
		VALUES ('notif_legacy', 'sess_b', ?, 'webhook', '{"title":"Webhook","body":"kept"}', ?, '')
	`, webhook.ID, now); err != nil {
		t.Fatalf("seed legacy notification: %v", err)
	}
	if _, err := legacy.db.ExecContext(ctx, `
		INSERT INTO triggers (id, event_id, rule_id, agent_id, settings_json, summary_json, instruction, status, notify, error, created_at)
		VALUES ('trg_legacy', ?, 'rule-1', 'agent-1', '{}', '{"title":"Legacy"}', 'handle it', 'failed', 0, 'kept error', ?)
	`, channel.ID, now); err != nil {
		t.Fatalf("seed legacy trigger: %v", err)
	}
	beforeStream, err := legacy.js.StreamInfo("AMG_EVENTS")
	if err != nil {
		t.Fatalf("read pre-cutover stream: %v", err)
	}
	if err := legacy.Close(); err != nil {
		t.Fatalf("close pre-cutover service: %v", err)
	}

	// 2. Startup on the cutover archives every retired event and keeps its facts.
	// The real plugin registry is the catalog and App authorizer, so the archive
	// read goes through the production retired-App grant instead of a test stub.
	reg, regErr := plugin.New(ctx, plugin.Options{DataDir: dir})
	if regErr != nil {
		t.Fatalf("build plugin registry: %v", regErr)
	}
	t.Cleanup(func() { _ = reg.Close() })
	svc, err := New(ctx, Options{DataDir: dir, Catalog: reg, AppAuthorizer: reg})
	if err != nil {
		t.Fatalf("start cutover service: %v", err)
	}

	for _, tc := range []struct {
		id     string
		appID  string
		typ    string
		chanID string
		data   json.RawMessage
	}{
		{direct.ID, "agent_message", "direct", "direct", directData},
		{channel.ID, "agent_message", "channel", "ops.team", channelData},
		{webhook.ID, "webhook", "webhook.received", "", webhookData},
	} {
		detail, err := svc.Detail(ctx, "sess_b", tc.id, false)
		if err != nil {
			t.Fatalf("read archived event %s by its original id: %v", tc.id, err)
		}
		if detail.Event.ID != tc.id || detail.Event.AppID != model.HistoricalAppID {
			t.Fatalf("expected %s archived as %s, got %+v", tc.id, model.HistoricalAppID, detail.Event)
		}
		if detail.Event.Channel != tc.chanID || detail.Event.Type != tc.typ {
			t.Fatalf("expected the real channel/type of %s preserved (%q/%q), got %q/%q", tc.id, tc.chanID, tc.typ, detail.Event.Channel, detail.Event.Type)
		}
		var env historicalEnvelope
		if err := json.Unmarshal(detail.Event.Data, &env); err != nil {
			t.Fatalf("decode archived envelope for %s: %v", tc.id, err)
		}
		if env.Format != model.HistoricalEnvelopeFormat {
			t.Fatalf("expected envelope %q for %s, got %q", model.HistoricalEnvelopeFormat, tc.id, env.Format)
		}
		if env.Original.AppID != tc.appID || env.Original.Type != tc.typ || env.Original.Channel != tc.chanID {
			t.Fatalf("expected data.original to keep %s/%s/%q, got %+v", tc.appID, tc.typ, tc.chanID, env.Original)
		}
		if !bytes.Equal(compactJSON(t, env.Payload), compactJSON(t, tc.data)) {
			t.Fatalf("expected the original payload bytes of %s preserved, got %s want %s", tc.id, env.Payload, tc.data)
		}
	}

	// The archive is discoverable through the ordinary read paths: retained
	// paging lists it and the badge counts the state that already existed.
	page, err := svc.EventsRetained(ctx, "sess_b", model.HistoricalAppID, "", 10)
	if err != nil {
		t.Fatalf("list retained archive events: %v", err)
	}
	if len(page.Events) != 3 {
		t.Fatalf("expected three archived events in retained history, got %d", len(page.Events))
	}
	badges, err := svc.Apps(ctx, "sess_b")
	if err != nil {
		t.Fatalf("list archive badges: %v", err)
	}
	archiveUnread := -1
	for _, badge := range badges {
		if badge.App.ID == model.HistoricalAppID {
			archiveUnread = badge.UnreadCount
		}
		if badge.App.ID == "agent_message" || badge.App.ID == "webhook" {
			t.Fatalf("expected no retired App badge after the move, got %+v", badge)
		}
	}
	if archiveUnread != 1 {
		t.Fatalf("expected the one pre-existing unread event to stay unread, got %d", archiveUnread)
	}

	// Stored state and history rows are facts the move never rewrites.
	var seen, notify int
	if err := svc.db.QueryRowContext(ctx, `
		SELECT seen, notify FROM event_states WHERE subscriber_id = 'sess_b' AND event_id = ?`, direct.ID).Scan(&seen, &notify); err != nil {
		t.Fatalf("read preserved event state: %v", err)
	}
	if seen != 0 || notify != 1 {
		t.Fatalf("expected the unseen notified state preserved, got seen=%d notify=%d", seen, notify)
	}
	var triggerStatus, triggerErr, triggerInstruction string
	if err := svc.db.QueryRowContext(ctx, `
		SELECT status, error, instruction FROM triggers WHERE id = 'trg_legacy'`).Scan(&triggerStatus, &triggerErr, &triggerInstruction); err != nil {
		t.Fatalf("read preserved trigger: %v", err)
	}
	if triggerStatus != "failed" || triggerErr != "kept error" || triggerInstruction != "handle it" {
		t.Fatalf("expected the trigger history untouched, got %q/%q/%q", triggerStatus, triggerErr, triggerInstruction)
	}
	var notifApp string
	if err := svc.db.QueryRowContext(ctx, `SELECT app_id FROM notifications WHERE id = 'notif_legacy'`).Scan(&notifApp); err != nil {
		t.Fatalf("read re-homed notification: %v", err)
	}
	if notifApp != model.HistoricalAppID {
		t.Fatalf("expected the notification to follow its event into the archive, got app %q", notifApp)
	}
	notifs, err := svc.Notifications(ctx, "sess_b")
	if err != nil || len(notifs) != 1 || notifs[0].ID != "notif_legacy" {
		t.Fatalf("expected the archived notification readable, got %+v (err %v)", notifs, err)
	}
	var legacyRows int
	if err := svc.db.QueryRowContext(ctx, `SELECT count(*) FROM events WHERE app_id IN ('agent_message','webhook')`).Scan(&legacyRows); err != nil {
		t.Fatalf("count retired event rows: %v", err)
	}
	if legacyRows != 0 {
		t.Fatalf("expected no event left under a retired App id, got %d", legacyRows)
	}
	archivedStream, err := svc.js.StreamInfo("AMG_EVENTS")
	if err != nil {
		t.Fatalf("read archived stream: %v", err)
	}
	if archivedStream.State.LastSeq <= beforeStream.State.LastSeq {
		t.Fatalf("expected the archive to re-publish the events to the stream, %d -> %d", beforeStream.State.LastSeq, archivedStream.State.LastSeq)
	}
	if err := svc.Close(); err != nil {
		t.Fatalf("close cutover service: %v", err)
	}

	// 3. A second restart moves nothing: the migration is a one-shot fact move.
	restarted, err := New(ctx, Options{DataDir: dir, Catalog: reg, AppAuthorizer: reg})
	if err != nil {
		t.Fatalf("restart cutover service: %v", err)
	}
	defer restarted.Close()
	restartedStream, err := restarted.js.StreamInfo("AMG_EVENTS")
	if err != nil {
		t.Fatalf("read restarted stream: %v", err)
	}
	if restartedStream.State.LastSeq != archivedStream.State.LastSeq {
		t.Fatalf("expected the second start to publish nothing, stream moved %d -> %d", archivedStream.State.LastSeq, restartedStream.State.LastSeq)
	}
	var archivedRows int
	if err := restarted.db.QueryRowContext(ctx, `SELECT count(*) FROM events WHERE app_id = ?`, model.HistoricalAppID).Scan(&archivedRows); err != nil {
		t.Fatalf("count archived rows after restart: %v", err)
	}
	if archivedRows != 3 {
		t.Fatalf("expected exactly three archived rows after restart, got %d", archivedRows)
	}
}

// compactJSON renders one JSON document without insignificant whitespace so two
// spellings of the same payload compare byte for byte.
func compactJSON(t *testing.T, raw []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := json.Compact(&buf, raw); err != nil {
		t.Fatalf("compact JSON %s: %v", raw, err)
	}
	return buf.Bytes()
}
