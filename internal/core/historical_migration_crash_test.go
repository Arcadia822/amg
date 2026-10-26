package core

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	nats "github.com/nats-io/nats.go"

	"github.com/arcadia/amg/internal/model"
)

// TestHistoricalMigrationResumesAfterCrash emulates a run that published the
// archive message for one event and died before committing the row swap: the
// next startup must reuse that published message (stable Nats-Msg-Id) instead of
// producing a second copy, and still archive both rows.
func TestHistoricalMigrationResumesAfterCrash(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	payload := json.RawMessage(`{"format":"amg.message.v1","from":"sess_a","message":{"title":"Legacy","content":"hi","data":{}}}`)

	legacy, err := New(ctx, Options{DataDir: dir})
	if err != nil {
		t.Fatalf("legacy service: %v", err)
	}
	first, err := legacy.Ingest(ctx, model.Event{
		AppID: "agent_message", Type: "direct", Channel: "direct",
		Data: payload, Source: model.Source{Platform: "agent", Verified: true},
	})
	if err != nil {
		t.Fatalf("ingest first: %v", err)
	}
	second, err := legacy.Ingest(ctx, model.Event{
		AppID: "agent_message", Type: "direct", Channel: "direct",
		Data: payload, Source: model.Source{Platform: "agent", Verified: true},
	})
	if err != nil {
		t.Fatalf("ingest second: %v", err)
	}
	// Emulate the crashed attempt: publish the archive message for the first
	// event with its stable message id, and leave the row unswapped.
	rawMsg, err := legacy.js.GetMsg("AMG_EVENTS", 1)
	if err != nil {
		t.Fatalf("read original msg: %v", err)
	}
	var source model.Event
	if err := json.Unmarshal(rawMsg.Data, &source); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	rewritten := source
	rewritten.AppID = model.HistoricalAppID
	rewritten.Data, _ = json.Marshal(historicalEnvelope{
		Format:   model.HistoricalEnvelopeFormat,
		Original: historicalOriginal{AppID: "agent_message", Type: "direct", Channel: "direct"},
		Payload:  source.Data,
	})
	ack, err := legacy.js.PublishMsg(historicalArchiveMsg(t, rewritten, "historical:migrate:"+first.ID))
	if err != nil {
		t.Fatalf("publish crashed-attempt archive: %v", err)
	}
	beforeSeq := ack.Sequence
	if err := legacy.Close(); err != nil {
		t.Fatalf("close legacy: %v", err)
	}

	svc, err := New(ctx, Options{DataDir: dir})
	if err != nil {
		t.Fatalf("cutover service: %v", err)
	}
	defer svc.Close()

	info, err := svc.js.StreamInfo("AMG_EVENTS")
	if err != nil {
		t.Fatalf("stream info: %v", err)
	}
	// 2 originals + 2 archived messages. A duplicate archive publish would make 5.
	if got, want := info.State.Msgs, uint64(4); got != want {
		t.Fatalf("expected %d stream messages after resume (no duplicate), got %d", want, got)
	}
	for _, id := range []string{first.ID, second.ID} {
		var appID string
		var jsSeq uint64
		if err := svc.db.QueryRowContext(ctx, `SELECT app_id, js_seq FROM events WHERE id = ?`, id).Scan(&appID, &jsSeq); err != nil {
			t.Fatalf("row %s: %v", id, err)
		}
		if appID != model.HistoricalAppID {
			t.Fatalf("expected %s archived, got %q", id, appID)
		}
		if id == first.ID && jsSeq != beforeSeq {
			t.Fatalf("expected the resumed row to reuse the crashed attempt's sequence %d, got %d", beforeSeq, jsSeq)
		}
	}
}

// historicalArchiveMsg renders one archive publication with the stable message
// id the migration uses, so a re-run is answered as a duplicate.
func historicalArchiveMsg(t *testing.T, ev model.Event, msgID string) *nats.Msg {
	t.Helper()
	body, err := json.Marshal(ev)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	msg := nats.NewMsg("amg.events." + model.HistoricalAppID + "." + ev.Type)
	msg.Data = body
	msg.Header.Set("Nats-Msg-Id", msgID)
	return msg
}

// TestHistoricalMigrationReclaimsAfterDedupWindow covers the same interrupted
// attempt with the stream's duplicate window already expired: the stable
// Nats-Msg-Id can no longer answer the replay, so the durable publish intent and
// the archive scan must reclaim the message an earlier attempt published. A
// second copy of the fact would raise the stream message count.
func TestHistoricalMigrationReclaimsAfterDedupWindow(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	payload := json.RawMessage(`{"format":"amg.message.v1","from":"sess_a","message":{"title":"Legacy","content":"hi","data":{}}}`)

	legacy, err := New(ctx, Options{DataDir: dir})
	if err != nil {
		t.Fatalf("legacy service: %v", err)
	}
	first, err := legacy.Ingest(ctx, model.Event{
		AppID: "agent_message", Type: "direct", Channel: "direct",
		Data: payload, Source: model.Source{Platform: "agent", Verified: true},
	})
	if err != nil {
		t.Fatalf("ingest first: %v", err)
	}
	if _, err := legacy.Ingest(ctx, model.Event{
		AppID: "agent_message", Type: "direct", Channel: "direct",
		Data: payload, Source: model.Source{Platform: "agent", Verified: true},
	}); err != nil {
		t.Fatalf("ingest second: %v", err)
	}
	// Shrink the duplicate window before the interrupted publish, so the same
	// Nats-Msg-Id is no longer answered as a duplicate by the time the next
	// startup runs.
	info, err := legacy.js.StreamInfo("AMG_EVENTS")
	if err != nil {
		t.Fatalf("stream info: %v", err)
	}
	cfg := info.Config
	cfg.Duplicates = time.Second
	if _, err := legacy.js.UpdateStream(&cfg); err != nil {
		t.Fatalf("shrink duplicate window: %v", err)
	}
	var firstSeq uint64
	if err := legacy.db.QueryRowContext(ctx, `SELECT js_seq FROM events WHERE id = ?`, first.ID).Scan(&firstSeq); err != nil {
		t.Fatalf("read first sequence: %v", err)
	}
	rawMsg, err := legacy.js.GetMsg("AMG_EVENTS", firstSeq)
	if err != nil {
		t.Fatalf("read original msg: %v", err)
	}
	var source model.Event
	if err := json.Unmarshal(rawMsg.Data, &source); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	rewritten := source
	rewritten.AppID = model.HistoricalAppID
	rewritten.Data, _ = json.Marshal(historicalEnvelope{
		Format:   model.HistoricalEnvelopeFormat,
		Original: historicalOriginal{AppID: "agent_message", Type: "direct", Channel: "direct"},
		Payload:  source.Data,
	})
	// The interrupted attempt: durable intent committed, message published, row
	// swap never committed.
	if _, err := legacy.db.ExecContext(ctx, `
		INSERT INTO historical_archive_pending (event_id, created_at) VALUES (?, ?)`,
		first.ID, time.Now().UTC()); err != nil {
		t.Fatalf("record interrupted intent: %v", err)
	}
	ack, err := legacy.js.PublishMsg(historicalArchiveMsg(t, rewritten, "historical:migrate:"+first.ID))
	if err != nil {
		t.Fatalf("publish interrupted archive: %v", err)
	}
	beforeSeq := ack.Sequence
	time.Sleep(1200 * time.Millisecond)
	if err := legacy.Close(); err != nil {
		t.Fatalf("close legacy: %v", err)
	}

	svc, err := New(ctx, Options{DataDir: dir})
	if err != nil {
		t.Fatalf("cutover service: %v", err)
	}
	defer svc.Close()

	info, err = svc.js.StreamInfo("AMG_EVENTS")
	if err != nil {
		t.Fatalf("stream info after resume: %v", err)
	}
	// 2 originals + the interrupted archive + one archive for the second event.
	// Republishing the first event beyond the duplicate window would make 5.
	if got, want := info.State.Msgs, uint64(4); got != want {
		t.Fatalf("expected %d stream messages after an out-of-window resume (no duplicate), got %d", want, got)
	}
	var appID string
	var jsSeq uint64
	if err := svc.db.QueryRowContext(ctx, `SELECT app_id, js_seq FROM events WHERE id = ?`, first.ID).Scan(&appID, &jsSeq); err != nil {
		t.Fatalf("row %s: %v", first.ID, err)
	}
	if appID != model.HistoricalAppID {
		t.Fatalf("expected %s archived, got %q", first.ID, appID)
	}
	if jsSeq != beforeSeq {
		t.Fatalf("expected the resumed row to reuse the interrupted sequence %d, got %d", beforeSeq, jsSeq)
	}
	var intents int
	if err := svc.db.QueryRowContext(ctx, `SELECT count(*) FROM historical_archive_pending`).Scan(&intents); err != nil {
		t.Fatalf("count publish intents: %v", err)
	}
	if intents != 0 {
		t.Fatalf("expected the publish intent settled after the move, got %d", intents)
	}
}
