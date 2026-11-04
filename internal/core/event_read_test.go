package core

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

type readObserverCatalog struct {
	*mockCatalog
	svc            *Service
	calls          int
	seenAtCallback bool
}

func (c *readObserverCatalog) EventRead(ctx context.Context, event model.Event) error {
	c.calls++
	// A reentrant read proves the callback runs after releasing Core's mutex.
	detail, err := c.svc.Detail(ctx, "sess_read_receipt", event.ID, false)
	if err != nil {
		return err
	}
	c.seenAtCallback = detail.State.Seen
	return errors.New("source App unavailable")
}

func TestReadReceiptFailureDoesNotRollBackCommittedRead(t *testing.T) {
	ctx := context.Background()
	catalog := &readObserverCatalog{mockCatalog: &mockCatalog{apps: []model.App{{ID: "lark", Enabled: true}}}}
	svc, err := New(ctx, Options{DataDir: t.TempDir(), Catalog: catalog})
	if err != nil {
		t.Fatal(err)
	}
	defer svc.Close()
	catalog.svc = svc
	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_read_receipt", Title: "reader"}); err != nil {
		t.Fatal(err)
	}
	event, err := svc.Ingest(ctx, model.Event{AppID: "lark", Type: "message.received", OccurredAt: time.Now().UTC(), Data: json.RawMessage(`{"message_id":"om_read"}`)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Detail(ctx, "sess_read_receipt", event.ID, false); err != nil {
		t.Fatal(err)
	}
	if catalog.calls != 0 {
		t.Fatal("ordinary detail reads must not report an Agent read")
	}
	detail, err := svc.Detail(ctx, "sess_read_receipt", event.ID, true)
	if err != nil {
		t.Fatalf("source App failure changed the read result: %v", err)
	}
	if !detail.State.Seen || !catalog.seenAtCallback || catalog.calls != 1 {
		t.Fatalf("receipt must observe the committed read: seen=%v callback_seen=%v calls=%d", detail.State.Seen, catalog.seenAtCallback, catalog.calls)
	}
	if _, err := svc.Detail(ctx, "sess_read_receipt", "missing_event", true); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing event: %v", err)
	}
	if catalog.calls != 1 {
		t.Fatal("a failed read must not call the source App")
	}
}
