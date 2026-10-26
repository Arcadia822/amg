package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/arcadia/amg/internal/model"
)

type sendCall struct {
	sessionID   string
	operationID string
	payload     json.RawMessage
}

type fakeGateway struct {
	receipts   map[string]model.OperationReceipt
	receiptErr error
	retention  int64
	send       func(ctx context.Context, sessionID, operationID string, payload json.RawMessage) (SendResult, error)
	onSend     func()
	sends      []sendCall
}

func (g *fakeGateway) Receipt(_ context.Context, _, operationID string) (model.OperationReceipt, error) {
	if g.receiptErr != nil {
		return model.OperationReceipt{}, g.receiptErr
	}
	if receipt, ok := g.receipts[operationID]; ok {
		if receipt.RetentionSeconds == 0 {
			receipt.RetentionSeconds = 3600
		}
		return receipt, nil
	}
	retention := g.retention
	if retention == 0 {
		retention = 3600
	}
	return model.OperationReceipt{RetentionSeconds: retention}, nil
}

func (g *fakeGateway) Send(ctx context.Context, sessionID, operationID string, payload json.RawMessage) (SendResult, error) {
	g.sends = append(g.sends, sendCall{sessionID: sessionID, operationID: operationID, payload: payload})
	if g.onSend != nil {
		g.onSend()
	}
	if g.send != nil {
		return g.send(ctx, sessionID, operationID, payload)
	}
	return SendResult{EventID: "evt_" + operationID}, nil
}

func entryByID(t *testing.T, store *Store, id string) Entry {
	t.Helper()
	entries, err := store.Entries(context.Background())
	if err != nil {
		t.Fatalf("entries: %v", err)
	}
	for _, entry := range entries {
		if entry.ID == id {
			return entry
		}
	}
	t.Fatalf("entry %q not found", id)
	return Entry{}
}

func TestFlushConfirmsFromReceiptWithoutResend(t *testing.T) {
	store, _ := openTestStore(t)
	entry := enqueue(t, store, "inbox.inb_1", 1, "").Entry
	gateway := &fakeGateway{receipts: map[string]model.OperationReceipt{
		entry.OperationID: {Found: true, EventID: "evt_recovered", Matches: 1, ReceivedAt: time.Now().UTC()},
	}}
	report, err := Flush(context.Background(), store, gateway, FlushOptions{})
	if err != nil {
		t.Fatalf("flush: %v", err)
	}
	if report.Confirmed != 1 || len(gateway.sends) != 0 {
		t.Fatalf("report = %+v, sends = %d; want a confirmation without a resend", report, len(gateway.sends))
	}
	stored := entryByID(t, store, entry.ID)
	if stored.State != StateConfirmed || stored.ConfirmedEventID != "evt_recovered" {
		t.Fatalf("stored entry = %+v", stored)
	}
}

func TestFlushRecordsAttemptBeforeSending(t *testing.T) {
	store, _ := openTestStore(t)
	entry := enqueue(t, store, "inbox.inb_1", 1, "").Entry
	var stateAtSend State
	var attemptAtSend *time.Time
	gateway := &fakeGateway{onSend: func() {
		entries, err := store.Entries(context.Background())
		if err != nil {
			t.Errorf("entries during send: %v", err)
			return
		}
		stateAtSend = entries[0].State
		attemptAtSend = entries[0].FirstAttemptAt
	}}
	if _, err := Flush(context.Background(), store, gateway, FlushOptions{}); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if stateAtSend != StateUnknown || attemptAtSend == nil {
		t.Fatalf("attempt was not durable before the network call: state=%q attempt=%v", stateAtSend, attemptAtSend)
	}
	if len(gateway.sends) != 1 || gateway.sends[0].operationID != entry.OperationID || gateway.sends[0].sessionID != "sess-1" {
		t.Fatalf("send calls = %+v, want one under operation %q", gateway.sends, entry.OperationID)
	}
	if string(gateway.sends[0].payload) != entry.Payload {
		t.Fatalf("replayed payload changed: %s", gateway.sends[0].payload)
	}
	if stored := entryByID(t, store, entry.ID); stored.State != StateConfirmed || stored.ConfirmedEventID == "" {
		t.Fatalf("stored entry = %+v", stored)
	}
}

func TestFlushNeverAttemptedEntryStillEligibleWhenOld(t *testing.T) {
	store, _ := openTestStore(t)
	enqueued := enqueue(t, store, "inbox.inb_1", 1, "").Entry
	old := time.Now().Add(-1000 * time.Hour).UTC()
	if _, err := store.Update(context.Background(), enqueued.ID, func(e *Entry) error {
		e.EnqueuedAt = old
		return nil
	}); err != nil {
		t.Fatalf("update: %v", err)
	}
	gateway := &fakeGateway{retention: 60}
	report, err := Flush(context.Background(), store, gateway, FlushOptions{})
	if err != nil {
		t.Fatalf("flush: %v", err)
	}
	if report.Confirmed != 1 || report.Gap != 0 || len(gateway.sends) != 1 {
		t.Fatalf("report = %+v, sends = %d; a never-attempted entry must still get its first send", report, len(gateway.sends))
	}
}

func TestFlushAttemptedBeyondRetentionReportsGap(t *testing.T) {
	store, _ := openTestStore(t)
	enqueued := enqueue(t, store, "inbox.inb_1", 1, "").Entry
	attempted := time.Now().Add(-2 * time.Hour).UTC()
	if _, err := store.Update(context.Background(), enqueued.ID, func(e *Entry) error {
		e.State = StateUnknown
		e.FirstAttemptAt = &attempted
		return nil
	}); err != nil {
		t.Fatalf("update: %v", err)
	}
	gateway := &fakeGateway{retention: 3600}
	report, err := Flush(context.Background(), store, gateway, FlushOptions{})
	if err != nil {
		t.Fatalf("flush: %v", err)
	}
	if report.Gap != 1 || len(gateway.sends) != 0 {
		t.Fatalf("report = %+v, sends = %d; an unverifiable attempt must not be resent", report, len(gateway.sends))
	}
	report.Results[0].Error = ""
	stored := entryByID(t, store, enqueued.ID)
	if stored.State != StateUnknown || !strings.Contains(stored.LastError, "gap") {
		t.Fatalf("stored entry = %+v, want an unknown gap record", stored)
	}
}

func TestFlushRejectionIsTerminalFailure(t *testing.T) {
	store, _ := openTestStore(t)
	enqueued := enqueue(t, store, "inbox.inb_1", 1, "").Entry
	gateway := &fakeGateway{send: func(context.Context, string, string, json.RawMessage) (SendResult, error) {
		return SendResult{}, &RejectionError{Status: 400, Message: "session has ended"}
	}}
	report, err := Flush(context.Background(), store, gateway, FlushOptions{})
	if err != nil {
		t.Fatalf("flush: %v", err)
	}
	if report.Failure != 1 || report.Confirmed != 0 {
		t.Fatalf("report = %+v", report)
	}
	stored := entryByID(t, store, enqueued.ID)
	if stored.State != StateFailure || !strings.Contains(stored.LastError, "session has ended") {
		t.Fatalf("stored entry = %+v, want a visible terminal failure", stored)
	}

	again, err := Flush(context.Background(), store, gateway, FlushOptions{})
	if err != nil {
		t.Fatalf("second flush: %v", err)
	}
	if again.Processed != 0 || len(gateway.sends) != 1 {
		t.Fatalf("second flush processed %d with %d sends; a failure must not be retried automatically", again.Processed, len(gateway.sends))
	}
}

func TestFlushTransportErrorStopsRun(t *testing.T) {
	store, _ := openTestStore(t)
	first := enqueue(t, store, "inbox.inb_1", 1, "").Entry
	second := enqueue(t, store, "inbox.inb_2", 2, "").Entry
	gateway := &fakeGateway{send: func(context.Context, string, string, json.RawMessage) (SendResult, error) {
		return SendResult{}, errors.New("dial tcp 127.0.0.1:17890: connect: connection refused")
	}}
	report, err := Flush(context.Background(), store, gateway, FlushOptions{})
	if err != nil {
		t.Fatalf("flush: %v", err)
	}
	if report.Stopped == "" || report.Unknown != 1 || len(gateway.sends) != 1 {
		t.Fatalf("report = %+v, sends = %d; a transport failure must stop the run", report, len(gateway.sends))
	}
	if stored := entryByID(t, store, first.ID); stored.State != StateUnknown || stored.LastError == "" {
		t.Fatalf("first entry = %+v, want an unknown attempt record", stored)
	}
	if stored := entryByID(t, store, second.ID); stored.State != StatePending || stored.FirstAttemptAt != nil {
		t.Fatalf("second entry = %+v, want it untouched", stored)
	}
}

func TestFlushReceiptTransportErrorLeavesQueueUntouched(t *testing.T) {
	store, _ := openTestStore(t)
	enqueued := enqueue(t, store, "inbox.inb_1", 1, "").Entry
	gateway := &fakeGateway{receiptErr: errors.New("connection refused")}
	report, err := Flush(context.Background(), store, gateway, FlushOptions{})
	if err != nil {
		t.Fatalf("flush: %v", err)
	}
	if report.Stopped == "" || len(gateway.sends) != 0 {
		t.Fatalf("report = %+v, sends = %d", report, len(gateway.sends))
	}
	stored := entryByID(t, store, enqueued.ID)
	if stored.State != StatePending || stored.FirstAttemptAt != nil {
		t.Fatalf("stored entry = %+v; nothing was proven, so nothing may be written", stored)
	}
}

func TestFlushAmbiguousOperationIdentityConflicts(t *testing.T) {
	store, _ := openTestStore(t)
	enqueued := enqueue(t, store, "inbox.inb_1", 1, "").Entry
	gateway := &fakeGateway{receipts: map[string]model.OperationReceipt{
		enqueued.OperationID: {Found: true, EventID: "evt_1", Matches: 2},
	}}
	report, err := Flush(context.Background(), store, gateway, FlushOptions{})
	if err != nil {
		t.Fatalf("flush: %v", err)
	}
	if report.Failure != 1 || report.Confirmed != 0 || len(gateway.sends) != 0 {
		t.Fatalf("report = %+v, sends = %d; an ambiguous identity must be an explicit conflict", report, len(gateway.sends))
	}
	stored := entryByID(t, store, enqueued.ID)
	if stored.State != StateFailure || !strings.Contains(stored.LastError, "cannot be proven") {
		t.Fatalf("stored entry = %+v", stored)
	}
}

func TestFlushLimitCapsProcessed(t *testing.T) {
	store, _ := openTestStore(t)
	for i := range 3 {
		enqueue(t, store, "inbox.inb_1", i, "")
	}
	gateway := &fakeGateway{}
	report, err := Flush(context.Background(), store, gateway, FlushOptions{Limit: 2})
	if err != nil {
		t.Fatalf("flush: %v", err)
	}
	if report.Processed != 2 || len(gateway.sends) != 2 {
		t.Fatalf("report = %+v, sends = %d; the cap was not honoured", report, len(gateway.sends))
	}
	entries, err := store.Entries(context.Background())
	if err != nil {
		t.Fatalf("entries: %v", err)
	}
	if entries[2].State != StatePending {
		t.Fatalf("third entry = %+v, want it untouched by the cap", entries[2])
	}
}

func TestEnqueueReservesTransitionHeadroomAndFlushStillCommits(t *testing.T) {
	store, _ := openTestStore(t)
	small := enqueue(t, store, "inbox.inb_1", 1, "").Entry
	_, current, err := store.docs.Read(context.Background(), docName)
	if err != nil {
		t.Fatalf("read queue: %v", err)
	}
	// Fill the queue as far as the enqueue contract allows: the document may reach
	// the limit only with the per-entry transition reserve still free, because the
	// attempt and confirmation writes come later.
	filler := strings.Repeat("x", model.MaxDocBytes-2*transitionReserveBytes-len(current)-512)
	huge := fmt.Sprintf(`{"format":"amg.message.v1","target":"inbox.inb_1","content":%q}`, filler)
	big, err := store.Enqueue(context.Background(), EnqueueRequest{SessionID: "sess-1", Tool: SendTool, Args: json.RawMessage(huge)})
	if err != nil {
		t.Fatalf("enqueue at the reserved limit: %v", err)
	}
	// Anything that would eat the reserve is refused instead of becoming a queue
	// that cannot record its own flush.
	tooBig := fmt.Sprintf(`{"format":"amg.message.v1","target":"inbox.inb_1","content":%q}`, filler+strings.Repeat("y", 2*transitionReserveBytes))
	if _, err := store.Enqueue(context.Background(), EnqueueRequest{SessionID: "sess-1", Tool: SendTool, Args: json.RawMessage(tooBig)}); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("enqueue into the reserve = %v, want ErrQueueFull", err)
	}
	gateway := &fakeGateway{}
	report, err := Flush(context.Background(), store, gateway, FlushOptions{})
	if err != nil {
		t.Fatalf("flush: %v", err)
	}
	if report.Confirmed != 2 || len(gateway.sends) != 2 {
		t.Fatalf("report = %+v, sends = %d; a near-limit queue must still deliver", report, len(gateway.sends))
	}
	for _, id := range []string{small.ID, big.Entry.ID} {
		stored := entryByID(t, store, id)
		if stored.State != StateConfirmed || stored.FirstAttemptAt == nil || stored.ConfirmedEventID == "" {
			t.Fatalf("stored entry %q = %+v, want the attempt and confirmation committed", id, stored)
		}
	}
	if _, payload, err := store.docs.Read(context.Background(), docName); err != nil || len(payload) > model.MaxDocBytes {
		t.Fatalf("queue document after flush = %d bytes, err %v", len(payload), err)
	}
}
