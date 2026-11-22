package core

import (
	"context"
	"testing"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

func TestOwnerMailHoldReplaysToReplacementWithoutDuplicateWakeDelivered(t *testing.T) {
	now := time.Date(2026, 11, 22, 10, 0, 0, 0, time.UTC)
	svc := ownerInboxCore(t)
	svc.now = func() time.Time { return now }
	bindOwnerInbox(t, svc)

	ctx := context.Background()
	first := registerResourceSession(t, svc, "hornet-s1", "hornet", "/repo")
	// Attach and then end unexpectedly before incoming mail arrives.
	s1Stream, err := svc.AttachEndpoint(ctx, first.ID)
	if err != nil {
		t.Fatal(err)
	}
	_ = svc.DetachEndpoint(ctx, s1Stream)
	if err := svc.EndSession(ctx, first.ID); err != nil {
		t.Fatal(err)
	}

	ev1 := publishOwnerInbox(t, svc, "hold-ev-1")
	ev2 := publishOwnerInbox(t, svc, "hold-ev-2")

	holds, err := svc.ListOwnerMailHolds(ctx, "hornet", false)
	if err != nil {
		t.Fatal(err)
	}
	if len(holds) != 2 {
		t.Fatalf("expected 2 held items after offline delivery, got %d", len(holds))
	}
	if holds[0].EventID != ev1.ID || holds[1].EventID != ev2.ID {
		t.Fatalf("unexpected held order: %#v", holds)
	}
	if delivered, err := svc.allEventsWakeDeliveredForOwnerLocked(ctx, "hornet", []string{ev1.ID}); err != nil || delivered {
		t.Fatalf("held item must not set wake_delivered early (delivered=%v err=%v)", delivered, err)
	}

	// Register a replacement session for the same persistent owner and attach its endpoint.
	replacement := registerResourceSession(t, svc, "hornet-s2", "hornet", "/repo")
	stream, err := svc.AttachEndpoint(ctx, replacement.ID)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.DetachEndpoint(ctx, stream) })

	var replayed []model.EndpointFrame
	for i := 0; i < 2; i++ {
		select {
		case frame := <-stream.Frames:
			replayed = append(replayed, frame)
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for replayed held frame %d", i+1)
		}
	}
	if replayed[0].Notification.EventID != ev1.ID || replayed[1].Notification.EventID != ev2.ID {
		t.Fatalf("expected FIFO replay [%s, %s], got %#v", ev1.ID, ev2.ID, replayed)
	}

	// Boundary claim sets wake_delivered once; re-draining never duplicates or re-sends.
	receipt, err := svc.ClaimEndpointWake(ctx, stream, []string{ev1.ID, ev2.ID})
	if err != nil {
		t.Fatal(err)
	}
	if len(receipt.EventIDs) != 2 {
		t.Fatalf("expected 2 wake receipt ids, got %v", receipt.EventIDs)
	}

	remaining, err := svc.ListOwnerMailHolds(ctx, "hornet", false)
	if err != nil {
		t.Fatal(err)
	}
	if len(remaining) != 0 {
		t.Fatalf("expected 0 unresolved holds after replay, got %d", len(remaining))
	}

	third := registerResourceSession(t, svc, "hornet-s3", "hornet", "/repo")
	s3Stream, err := svc.AttachEndpoint(ctx, third.ID)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.DetachEndpoint(ctx, s3Stream) })
	select {
	case extra := <-s3Stream.Frames:
		t.Fatalf("already-delivered mail must not replay again: %#v", extra)
	case <-time.After(50 * time.Millisecond):
	}
}

func TestOwnerMailHoldRespectsTTLAndMaxCap(t *testing.T) {
	now := time.Date(2026, 11, 22, 10, 0, 0, 0, time.UTC)
	svc := ownerInboxCore(t)
	svc.now = func() time.Time { return now }
	ctx := context.Background()

	// Exceeding DefaultMailHoldMaxPerOwner evicts oldest entries.
	for i := 0; i < DefaultMailHoldMaxPerOwner+5; i++ {
		eid := generateID("ev")
		if err := svc.holdOwnerMailLocked(ctx, "hornet", "s-old", model.EndpointFrame{
			Kind:             model.EndpointFrameNotification,
			Notification:     &model.Notification{ID: generateID("n"), EventID: eid, AppID: "lark"},
			DeliveryEventIDs: []string{eid},
		}, "offline"); err != nil {
			t.Fatal(err)
		}
		now = now.Add(time.Second)
	}
	active, err := svc.ListOwnerMailHolds(ctx, "hornet", false)
	if err != nil {
		t.Fatal(err)
	}
	if len(active) != DefaultMailHoldMaxPerOwner {
		t.Fatalf("expected %d active holds under cap, got %d", DefaultMailHoldMaxPerOwner, len(active))
	}

	// Advancing past DefaultMailHoldTTL expires remaining holds.
	now = now.Add(DefaultMailHoldTTL + time.Minute)
	afterTTL, err := svc.ListOwnerMailHolds(ctx, "hornet", false)
	if err != nil {
		t.Fatal(err)
	}
	if len(afterTTL) != 0 {
		t.Fatalf("expected 0 active holds after TTL expiration, got %d", len(afterTTL))
	}
}
