package core

import (
	"context"
	"encoding/json"
	"testing"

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
