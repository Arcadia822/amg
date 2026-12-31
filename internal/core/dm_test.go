package core

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

func TestCanonicalDMPairKeyAndValidation(t *testing.T) {
	key1, a1, b1, err := model.CanonicalDMPairKey(
		model.DMPeer{Kind: model.DMPeerKindOwner, ID: "nova"},
		model.DMPeer{Kind: model.DMPeerKindOwner, ID: "luna"},
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if key1 != "owner:luna|owner:nova" || a1.Key() != "owner:luna" || b1.Key() != "owner:nova" {
		t.Fatalf("unexpected canonical pair: key=%q a=%+v b=%+v", key1, a1, b1)
	}
	key2, _, _, err := model.CanonicalDMPairKey(
		model.DMPeer{Kind: model.DMPeerKindOwner, ID: "luna"},
		model.DMPeer{Kind: model.DMPeerKindOwner, ID: "nova"},
	)
	if err != nil || key2 != key1 {
		t.Fatalf("expected symmetric key %q, got %q (%v)", key1, key2, err)
	}

	mixed, ma, mb, err := model.CanonicalDMPairKey(
		model.DMPeer{Kind: model.DMPeerKindSession, ID: "sess_1"},
		model.DMPeer{Kind: model.DMPeerKindOwner, ID: "luna"},
	)
	if err != nil || mixed != "owner:luna|session:sess_1" || ma.Kind != model.DMPeerKindOwner || mb.Kind != model.DMPeerKindSession {
		t.Fatalf("unexpected mixed key: key=%q a=%+v b=%+v err=%v", mixed, ma, mb, err)
	}

	// Self-DM rejected.
	if _, _, _, err := model.CanonicalDMPairKey(
		model.DMPeer{Kind: model.DMPeerKindOwner, ID: "luna"},
		model.DMPeer{Kind: model.DMPeerKindOwner, ID: "luna"},
	); err == nil {
		t.Fatal("expected self-DM owner error")
	}
	if _, _, _, err := model.CanonicalDMPairKey(
		model.DMPeer{Kind: model.DMPeerKindSession, ID: "s1"},
		model.DMPeer{Kind: model.DMPeerKindSession, ID: "s1"},
	); err == nil {
		t.Fatal("expected self-DM session error")
	}

	// Invalid peers rejected.
	cases := [][2]model.DMPeer{
		{{Kind: "group", ID: "g1"}, {Kind: model.DMPeerKindOwner, ID: "a"}},
		{{Kind: model.DMPeerKindOwner, ID: ""}, {Kind: model.DMPeerKindOwner, ID: "a"}},
		{{Kind: model.DMPeerKindOwner, ID: "bad|id"}, {Kind: model.DMPeerKindOwner, ID: "a"}},
		{{Kind: model.DMPeerKindOwner, ID: "superseded:s1"}, {Kind: model.DMPeerKindOwner, ID: "a"}},
		{{Kind: model.DMPeerKindOwner, ID: "has space"}, {Kind: model.DMPeerKindOwner, ID: "a"}},
	}
	for _, tc := range cases {
		if _, _, _, err := model.CanonicalDMPairKey(tc[0], tc[1]); err == nil {
			t.Errorf("expected error for invalid pair %+v / %+v", tc[0], tc[1])
		}
	}
}

func TestDMOpenReuseReadableSlugAndConflicts(t *testing.T) {
	ctx := context.Background()
	svc := ownerInboxCore(t)
	registerTestAgent(t, svc, "luna")
	registerTestAgent(t, svc, "nova")
	registerTestAgent(t, svc, "orion")

	sLuna := registerResourceSession(t, svc, "sess_dm_luna", "luna", "/repo")
	sNova := registerResourceSession(t, svc, "sess_dm_nova", "nova", "/repo")

	// Reject invalid slug.
	if _, err := svc.OpenDM(ctx, sLuna.ID, model.DMOpenRequest{
		ID:    "Bad.Slug",
		PeerA: model.DMPeer{Kind: model.DMPeerKindOwner, ID: "luna"},
		PeerB: model.DMPeer{Kind: model.DMPeerKindOwner, ID: "nova"},
	}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected ErrInvalid for bad slug, got %v", err)
	}

	// Self-DM rejected.
	if _, err := svc.OpenDM(ctx, sLuna.ID, model.DMOpenRequest{
		PeerA: model.DMPeer{Kind: model.DMPeerKindOwner, ID: "luna"},
		PeerB: model.DMPeer{Kind: model.DMPeerKindOwner, ID: "luna"},
	}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected ErrInvalid for self-DM, got %v", err)
	}

	// Open with readable slug.
	dm1, err := svc.OpenDM(ctx, sLuna.ID, model.DMOpenRequest{
		ID:    "luna-nova",
		PeerA: model.DMPeer{Kind: model.DMPeerKindOwner, ID: "luna"},
		PeerB: model.DMPeer{Kind: model.DMPeerKindOwner, ID: "nova"},
		Title: "Companion chat",
	})
	if err != nil {
		t.Fatalf("OpenDM failed: %v", err)
	}
	if dm1.ID != "luna-nova" || dm1.PairKey != "owner:luna|owner:nova" || dm1.Status != model.DMStatusActive {
		t.Fatalf("unexpected dm1: %+v", dm1)
	}

	// Reopening reversed pair without ID or with matching ID reuses active DM.
	reused, err := svc.OpenDM(ctx, sNova.ID, model.DMOpenRequest{
		PeerA: model.DMPeer{Kind: model.DMPeerKindOwner, ID: "nova"},
		PeerB: model.DMPeer{Kind: model.DMPeerKindOwner, ID: "luna"},
	})
	if err != nil || reused.ID != dm1.ID {
		t.Fatalf("expected reuse of %s, got %+v (%v)", dm1.ID, reused, err)
	}
	reusedSameID, err := svc.OpenDM(ctx, sNova.ID, model.DMOpenRequest{
		ID:    "luna-nova",
		PeerA: model.DMPeer{Kind: model.DMPeerKindOwner, ID: "nova"},
		PeerB: model.DMPeer{Kind: model.DMPeerKindOwner, ID: "luna"},
	})
	if err != nil || reusedSameID.ID != dm1.ID {
		t.Fatalf("expected reuse with matching id %s, got %+v (%v)", dm1.ID, reusedSameID, err)
	}

	// Reopening active pair with a DIFFERENT explicit readable id -> ErrConflict.
	if _, err := svc.OpenDM(ctx, sNova.ID, model.DMOpenRequest{
		ID:    "other-slug",
		PeerA: model.DMPeer{Kind: model.DMPeerKindOwner, ID: "luna"},
		PeerB: model.DMPeer{Kind: model.DMPeerKindOwner, ID: "nova"},
	}); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict for conflicting readable id on active pair, got %v", err)
	}

	// Readable resolver: exact id, agent:<id>, bare agent slug.
	for _, ref := range []string{"luna-nova", "agent:nova", "owner:nova", "nova"} {
		got, gErr := svc.GetDM(ctx, sLuna.ID, ref)
		if gErr != nil || got.ID != dm1.ID {
			t.Fatalf("GetDM(%q) = %+v (%v), want %s", ref, got, gErr, dm1.ID)
		}
	}

	// Duplicate readable id across a different pair -> ErrConflict.
	if _, err := svc.OpenDM(ctx, sLuna.ID, model.DMOpenRequest{
		ID:    "luna-nova",
		PeerA: model.DMPeer{Kind: model.DMPeerKindOwner, ID: "luna"},
		PeerB: model.DMPeer{Kind: model.DMPeerKindOwner, ID: "orion"},
	}); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict for duplicate id on different pair, got %v", err)
	}

	// Closing allows opening a new active DM for the same canonical pair.
	closed, err := svc.CloseDM(ctx, sLuna.ID, dm1.ID, "", "done")
	if err != nil || closed.Status != model.DMStatusClosed {
		t.Fatalf("CloseDM failed: %+v (%v)", closed, err)
	}
	dm2, err := svc.OpenDM(ctx, sLuna.ID, model.DMOpenRequest{
		PeerA: model.DMPeer{Kind: model.DMPeerKindOwner, ID: "luna"},
		PeerB: model.DMPeer{Kind: model.DMPeerKindOwner, ID: "nova"},
	})
	if err != nil || dm2.ID == dm1.ID || dm2.Status != model.DMStatusActive {
		t.Fatalf("expected fresh active DM after close, got %+v (%v)", dm2, err)
	}

	// Ambiguity check: caller active as owner:luna has DM with owner:nova AND
	// another DM as session:sLuna with owner:nova -> GetDM("agent:nova") returns ErrAmbiguous.
	if _, err := svc.OpenDM(ctx, sLuna.ID, model.DMOpenRequest{
		ID:    "luna-sess-nova",
		PeerA: model.DMPeer{Kind: model.DMPeerKindSession, ID: sLuna.ID},
		PeerB: model.DMPeer{Kind: model.DMPeerKindOwner, ID: "nova"},
	}); err != nil {
		t.Fatalf("OpenDM session-typed failed: %v", err)
	}
	_, err = svc.GetDM(ctx, sLuna.ID, "agent:nova")
	if !errors.Is(err, ErrAmbiguous) {
		t.Fatalf("expected ErrAmbiguous for two active DMs with nova, got %v", err)
	}
	var amb *AmbiguousError
	if !errors.As(err, &amb) || len(amb.Candidates) != 2 {
		t.Fatalf("expected AmbiguousError with 2 candidates, got %#v", err)
	}
}

func TestDMFAC52StrictIsolation(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)
	svc := ownerInboxCore(t)
	svc.now = func() time.Time { return now }
	svc.agentTakeoverTTL = time.Minute

	registerTestAgent(t, svc, "alice")
	registerTestAgent(t, svc, "bob")
	registerTestAgent(t, svc, "eve")

	sAlice1 := registerResourceSession(t, svc, "sess_alice_1", "alice", "/repo")
	sAlice2 := registerResourceSession(t, svc, "sess_alice_2", "alice", "/repo")
	sBob := registerResourceSession(t, svc, "sess_bob", "bob", "/repo")
	sEve := registerResourceSession(t, svc, "sess_eve", "eve", "/repo")

	// 1. Third-party isolation on owner-typed DM.
	ownerDM, err := svc.OpenDM(ctx, sAlice1.ID, model.DMOpenRequest{
		ID:    "alice-bob",
		PeerA: model.DMPeer{Kind: model.DMPeerKindOwner, ID: "alice"},
		PeerB: model.DMPeer{Kind: model.DMPeerKindOwner, ID: "bob"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.OpenDM(ctx, sEve.ID, model.DMOpenRequest{
		PeerA: model.DMPeer{Kind: model.DMPeerKindOwner, ID: "alice"},
		PeerB: model.DMPeer{Kind: model.DMPeerKindOwner, ID: "bob"},
	}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("3rd party OpenDM err = %v, want ErrForbidden", err)
	}
	if _, err := svc.GetDM(ctx, sEve.ID, ownerDM.ID); !errors.Is(err, ErrForbidden) {
		t.Fatalf("3rd party GetDM err = %v, want ErrForbidden", err)
	}
	if _, err := svc.SendDMMessage(ctx, sEve.ID, model.DMSendRequest{DMID: ownerDM.ID, Body: "snoop"}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("3rd party SendDMMessage err = %v, want ErrForbidden", err)
	}
	if _, err := svc.ListDMMessages(ctx, sEve.ID, ownerDM.ID, 0, 50); !errors.Is(err, ErrForbidden) {
		t.Fatalf("3rd party ListDMMessages err = %v, want ErrForbidden", err)
	}
	if _, err := svc.SetDMStopped(ctx, sEve.ID, ownerDM.ID, true, ""); !errors.Is(err, ErrForbidden) {
		t.Fatalf("3rd party SetDMStopped err = %v, want ErrForbidden", err)
	}
	if _, err := svc.CloseDM(ctx, sEve.ID, ownerDM.ID, "", "hijack"); !errors.Is(err, ErrForbidden) {
		t.Fatalf("3rd party CloseDM err = %v, want ErrForbidden", err)
	}
	if err := svc.DeleteDM(ctx, sEve.ID, ownerDM.ID); !errors.Is(err, ErrForbidden) {
		t.Fatalf("3rd party DeleteDM err = %v, want ErrForbidden", err)
	}
	if eveList, err := svc.ListDMs(ctx, sEve.ID, model.DMListFilter{}); err != nil || len(eveList) != 0 {
		t.Fatalf("3rd party ListDMs = %+v (%v), want empty", eveList, err)
	}

	// 2. Session-typed peer: sibling sharing owner_id MUST get ErrForbidden,
	// and offline delivery marks undelivered with NO owner_mail_holds.
	sessDM, err := svc.OpenDM(ctx, sAlice1.ID, model.DMOpenRequest{
		ID:    "alice1-bob",
		PeerA: model.DMPeer{Kind: model.DMPeerKindSession, ID: sAlice1.ID},
		PeerB: model.DMPeer{Kind: model.DMPeerKindOwner, ID: "bob"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.GetDM(ctx, sAlice2.ID, sessDM.ID); !errors.Is(err, ErrForbidden) {
		t.Fatalf("sibling GetDM err = %v, want ErrForbidden", err)
	}
	if _, err := svc.SendDMMessage(ctx, sAlice2.ID, model.DMSendRequest{DMID: sessDM.ID, Body: "impostor"}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("sibling SendDMMessage err = %v, want ErrForbidden", err)
	}
	if _, err := svc.ListDMMessages(ctx, sAlice2.ID, sessDM.ID, 0, 50); !errors.Is(err, ErrForbidden) {
		t.Fatalf("sibling ListDMMessages err = %v, want ErrForbidden", err)
	}
	if _, err := svc.CloseDM(ctx, sAlice2.ID, sessDM.ID, "", "impostor"); !errors.Is(err, ErrForbidden) {
		t.Fatalf("sibling CloseDM err = %v, want ErrForbidden", err)
	}
	if _, err := svc.SetDMStopped(ctx, sAlice2.ID, sessDM.ID, true, ""); !errors.Is(err, ErrForbidden) {
		t.Fatalf("sibling SetDMStopped err = %v, want ErrForbidden", err)
	}
	if err := svc.DeleteDM(ctx, sAlice2.ID, sessDM.ID); !errors.Is(err, ErrForbidden) {
		t.Fatalf("sibling DeleteDM err = %v, want ErrForbidden", err)
	}
	// Offline send from bob -> session:sAlice1 => undelivered, 0 mail holds!
	msgSess, err := svc.SendDMMessage(ctx, sBob.ID, model.DMSendRequest{DMID: sessDM.ID, Body: "direct only to sAlice1"})
	if err != nil {
		t.Fatal(err)
	}
	if msgSess.DeliveryState != model.DMDeliveryUndelivered {
		t.Fatalf("session-typed offline delivery = %q, want undelivered", msgSess.DeliveryState)
	}
	if holds, err := svc.ListOwnerMailHolds(ctx, "alice", true); err != nil || len(holds) != 0 {
		t.Fatalf("session-typed offline DM must NOT create owner_mail_holds, got %+v (%v)", holds, err)
	}

	// 3. Superseded old holder on owner-typed DM MUST get ErrForbidden.
	now = now.Add(2 * time.Minute)
	sAliceNew, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_alice_new", Title: "Alice New", Harness: "omp", Workspace: "/repo"})
	if err != nil {
		t.Fatal(err)
	}
	// Also age sAlice2 so takeover replaces both stale holders cleanly.
	if _, err := svc.AttachSessionAgent(ctx, sAliceNew.ID, "alice"); err != nil {
		t.Fatalf("AttachSessionAgent takeover failed: %v", err)
	}
	// Superseded sAlice1 gets ErrForbidden on owner-typed DM.
	if _, err := svc.GetDM(ctx, sAlice1.ID, ownerDM.ID); !errors.Is(err, ErrForbidden) {
		t.Fatalf("superseded holder GetDM err = %v, want ErrForbidden", err)
	}
	if _, err := svc.SendDMMessage(ctx, sAlice1.ID, model.DMSendRequest{DMID: ownerDM.ID, Body: "stale"}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("superseded holder SendDMMessage err = %v, want ErrForbidden", err)
	}
	if _, err := svc.ListDMMessages(ctx, sAlice1.ID, ownerDM.ID, 0, 50); !errors.Is(err, ErrForbidden) {
		t.Fatalf("superseded holder ListDMMessages err = %v, want ErrForbidden", err)
	}
	if list, err := svc.ListDMs(ctx, sAlice1.ID, model.DMListFilter{}); err != nil {
		t.Fatal(err)
	} else {
		for _, item := range list {
			if item.ID == ownerDM.ID {
				t.Fatalf("superseded holder ListDMs must not include owner-typed DM %s", ownerDM.ID)
			}
		}
	}
	// New active holder IS authorized on owner-typed DM, and NOT on sAlice1's session-typed DM.
	if got, err := svc.GetDM(ctx, sAliceNew.ID, ownerDM.ID); err != nil || got.ID != ownerDM.ID {
		t.Fatalf("replacement holder GetDM failed: %+v (%v)", got, err)
	}
	if _, err := svc.GetDM(ctx, sAliceNew.ID, sessDM.ID); !errors.Is(err, ErrForbidden) {
		t.Fatalf("replacement holder must NOT access old session-typed DM, got %v", err)
	}

	// 4. Ended session MUST get ErrAlreadyEnded on OpenDM and SendDMMessage,
	// while retaining read-only history access on its own session-typed DM.
	if err := svc.EndSession(ctx, sAlice1.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.OpenDM(ctx, sAlice1.ID, model.DMOpenRequest{
		PeerA: model.DMPeer{Kind: model.DMPeerKindSession, ID: sAlice1.ID},
		PeerB: model.DMPeer{Kind: model.DMPeerKindOwner, ID: "bob"},
	}); !errors.Is(err, ErrAlreadyEnded) {
		t.Fatalf("ended session OpenDM err = %v, want ErrAlreadyEnded", err)
	}
	if _, err := svc.SendDMMessage(ctx, sAlice1.ID, model.DMSendRequest{DMID: sessDM.ID, Body: "after end"}); !errors.Is(err, ErrAlreadyEnded) {
		t.Fatalf("ended session SendDMMessage err = %v, want ErrAlreadyEnded", err)
	}
	if hist, err := svc.ListDMMessages(ctx, sAlice1.ID, sessDM.ID, 0, 50); err != nil || len(hist.Messages) != 1 {
		t.Fatalf("ended session should retain read-only history on session-typed DM, got %+v (%v)", hist, err)
	}
}

func TestDMOwnerLiveDeliveryMailHoldDrainAndEviction(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 31, 13, 0, 0, 0, time.UTC)
	svc := ownerInboxCore(t)
	svc.now = func() time.Time { return now }
	svc.agentTakeoverTTL = time.Minute

	registerTestAgent(t, svc, "luna")
	registerTestAgent(t, svc, "nova")

	sLuna := registerResourceSession(t, svc, "sess_luna_live", "luna", "/repo")
	sNova1 := registerResourceSession(t, svc, "sess_nova_1", "nova", "/repo")

	// Live delivery via SSE endpoint (app_id="dm") + auto-open DM on first send to peer.
	novaStream, err := svc.AttachEndpoint(ctx, sNova1.ID)
	if err != nil {
		t.Fatal(err)
	}

	m1, err := svc.SendDMMessage(ctx, sLuna.ID, model.DMSendRequest{
		Peer: "agent:nova",
		Body: "hello nova live",
	})
	if err != nil {
		t.Fatalf("SendDMMessage auto-open failed: %v", err)
	}
	if m1.DeliveryState != model.DMDeliveryLive {
		t.Fatalf("expected live delivery, got %q", m1.DeliveryState)
	}
	select {
	case frame := <-novaStream.Frames:
		if frame.Kind != model.EndpointFrameNotification || frame.Notification == nil || frame.Notification.AppID != "dm" {
			t.Fatalf("unexpected DM frame: %#v", frame)
		}
		if frame.Notification.Summary.Body != "hello nova live" {
			t.Fatalf("unexpected DM body: %q", frame.Notification.Summary.Body)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for live DM frame")
	}

	// Offline delivery persists owner_mail_holds (app_id="dm", reason="dm:<id>").
	_ = svc.DetachEndpoint(ctx, novaStream)
	if err := svc.EndSession(ctx, sNova1.ID); err != nil {
		t.Fatal(err)
	}
	m2, err := svc.SendDMMessage(ctx, sLuna.ID, model.DMSendRequest{
		DMID: m1.DMID,
		Body: "offline hold 1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if m2.DeliveryState != model.DMDeliveryHeld {
		t.Fatalf("expected held delivery, got %q", m2.DeliveryState)
	}
	holds, err := svc.ListOwnerMailHolds(ctx, "nova", false)
	if err != nil || len(holds) != 1 || holds[0].AppID != "dm" || holds[0].Reason != "dm:"+m1.DMID {
		t.Fatalf("unexpected holds: %+v (%v)", holds, err)
	}

	// Replacement attaches endpoint FIRST, then claims owner via AttachSessionAgent -> drains immediately!
	sNova2, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_nova_2", Title: "Nova 2", Harness: "omp", Workspace: "/repo"})
	if err != nil {
		t.Fatal(err)
	}
	nova2Stream, err := svc.AttachEndpoint(ctx, sNova2.ID)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.DetachEndpoint(ctx, nova2Stream) })
	if _, err := svc.AttachSessionAgent(ctx, sNova2.ID, "nova"); err != nil {
		t.Fatalf("AttachSessionAgent failed: %v", err)
	}
	select {
	case frame := <-nova2Stream.Frames:
		if frame.Notification == nil || frame.Notification.AppID != "dm" || frame.Notification.Summary.Body != "offline hold 1" {
			t.Fatalf("unexpected drained DM frame: %#v", frame)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for drained DM frame on AttachSessionAgent")
	}

	// Zero bleed into Inbox/Task events or Apps() unread counts.
	var eventCount int
	if err := svc.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM events`).Scan(&eventCount); err != nil {
		t.Fatal(err)
	}
	if eventCount != 0 {
		t.Fatalf("DM must not bleed into events table, got %d rows", eventCount)
	}
	if badges, err := svc.Apps(ctx, sNova2.ID); err == nil {
		for _, b := range badges {
			if b.UnreadCount != 0 {
				t.Fatalf("DM must not inflate app unread badge: %+v", b)
			}
		}
	}

	// Stop evicts pending holds and suppresses further deliveries.
	_ = svc.DetachEndpoint(ctx, nova2Stream)
	if err := svc.EndSession(ctx, sNova2.ID); err != nil {
		t.Fatal(err)
	}
	m3, err := svc.SendDMMessage(ctx, sLuna.ID, model.DMSendRequest{DMID: m1.DMID, Body: "will be evicted by stop"})
	if err != nil || m3.DeliveryState != model.DMDeliveryHeld {
		t.Fatalf("expected held before stop, got %+v (%v)", m3, err)
	}
	if _, err := svc.SetDMStopped(ctx, sLuna.ID, m1.DMID, true, ""); err != nil {
		t.Fatal(err)
	}
	if rem, err := svc.ListOwnerMailHolds(ctx, "nova", false); err != nil || len(rem) != 0 {
		t.Fatalf("SetDMStopped(true) must evict holds, got %+v (%v)", rem, err)
	}
	mStopped, err := svc.SendDMMessage(ctx, sLuna.ID, model.DMSendRequest{DMID: m1.DMID, Body: "muted"})
	if err != nil || mStopped.DeliveryState != model.DMDeliveryStopped {
		t.Fatalf("expected stopped delivery state, got %+v (%v)", mStopped, err)
	}

	// Resume, hold another message, then CloseDM evicts it.
	if _, err := svc.SetDMStopped(ctx, sLuna.ID, m1.DMID, false, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.SendDMMessage(ctx, sLuna.ID, model.DMSendRequest{DMID: m1.DMID, Body: "will be evicted by close"}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.CloseDM(ctx, sLuna.ID, m1.DMID, "", "done"); err != nil {
		t.Fatal(err)
	}
	if rem, err := svc.ListOwnerMailHolds(ctx, "nova", false); err != nil || len(rem) != 0 {
		t.Fatalf("CloseDM must evict holds, got %+v (%v)", rem, err)
	}

	// DeleteDM removes DM and its messages.
	if err := svc.DeleteDM(ctx, sLuna.ID, m1.DMID); err != nil {
		t.Fatal(err)
	}
	var msgCount int
	if err := svc.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM dm_messages WHERE dm_id = ?`, m1.DMID).Scan(&msgCount); err != nil {
		t.Fatal(err)
	}
	if msgCount != 0 {
		t.Fatalf("DeleteDM must delete dm_messages, got %d remaining", msgCount)
	}
}

func TestDMSendIdempotencyAndConflict(t *testing.T) {
	ctx := context.Background()
	svc := ownerInboxCore(t)
	registerTestAgent(t, svc, "alice")
	registerTestAgent(t, svc, "bob")

	sAlice := registerResourceSession(t, svc, "sess_idem_alice", "alice", "/repo")
	sBob := registerResourceSession(t, svc, "sess_idem_bob", "bob", "/repo")

	dm, err := svc.OpenDM(ctx, sAlice.ID, model.DMOpenRequest{
		ID:    "idem-chat",
		PeerA: model.DMPeer{Kind: model.DMPeerKindOwner, ID: "alice"},
		PeerB: model.DMPeer{Kind: model.DMPeerKindOwner, ID: "bob"},
	})
	if err != nil {
		t.Fatal(err)
	}

	m1, err := svc.SendDMMessage(ctx, sAlice.ID, model.DMSendRequest{
		DMID:        dm.ID,
		Body:        "ping",
		Metadata:    map[string]any{"b": 2, "a": 1},
		OperationID: "op-dm-1",
	})
	if err != nil {
		t.Fatal(err)
	}

	// Identical canonical payload replays original message idempotently.
	replay, err := svc.SendDMMessage(ctx, sAlice.ID, model.DMSendRequest{
		DMID:        dm.ID,
		Body:        "ping",
		Metadata:    map[string]any{"a": 1, "b": 2},
		OperationID: "op-dm-1",
	})
	if err != nil || replay.ID != m1.ID || replay.Seq != m1.Seq {
		t.Fatalf("expected idempotent replay %+v, got %+v (%v)", m1, replay, err)
	}

	// Mismatched body -> ErrConflict.
	if _, err := svc.SendDMMessage(ctx, sAlice.ID, model.DMSendRequest{
		DMID:        dm.ID,
		Body:        "ping-tampered",
		Metadata:    map[string]any{"a": 1, "b": 2},
		OperationID: "op-dm-1",
	}); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict on modified body, got %v", err)
	}

	// Mismatched metadata -> ErrConflict.
	if _, err := svc.SendDMMessage(ctx, sAlice.ID, model.DMSendRequest{
		DMID:        dm.ID,
		Body:        "ping",
		Metadata:    map[string]any{"a": 1, "b": 99},
		OperationID: "op-dm-1",
	}); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict on modified metadata, got %v", err)
	}

	// Same operation_id from the other participant session is independent.
	mBob, err := svc.SendDMMessage(ctx, sBob.ID, model.DMSendRequest{
		DMID:        dm.ID,
		Body:        "pong",
		OperationID: "op-dm-1",
	})
	if err != nil || mBob.ID == m1.ID {
		t.Fatalf("expected independent message for bob's op id, got %+v (%v)", mBob, err)
	}

	// Replay after close still succeeds idempotently.
	if _, err := svc.CloseDM(ctx, sAlice.ID, dm.ID, "", "done"); err != nil {
		t.Fatal(err)
	}
	replayClosed, err := svc.SendDMMessage(ctx, sAlice.ID, model.DMSendRequest{
		DMID:        dm.ID,
		Body:        "ping",
		Metadata:    map[string]any{"a": 1, "b": 2},
		OperationID: "op-dm-1",
	})
	if err != nil || replayClosed.ID != m1.ID {
		t.Fatalf("expected idempotent replay after close, got %+v (%v)", replayClosed, err)
	}
}

func TestDMTraceAndDiagnosticsIntegration(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 31, 14, 0, 0, 0, time.UTC)
	svc := ownerInboxCore(t)
	svc.now = func() time.Time { return now }
	svc.agentTakeoverTTL = time.Minute

	registerTestAgent(t, svc, "alice")
	registerTestAgent(t, svc, "bob")
	registerTestAgent(t, svc, "eve")

	sAlice1 := registerResourceSession(t, svc, "sess_tr_alice_1", "alice", "/repo")
	sAlice2 := registerResourceSession(t, svc, "sess_tr_alice_2", "alice", "/repo")
	sBob := registerResourceSession(t, svc, "sess_tr_bob", "bob", "/repo")
	sEve := registerResourceSession(t, svc, "sess_tr_eve", "eve", "/repo")

	// Session-typed DM for testing sibling Trace rejection.
	sessDM, err := svc.OpenDM(ctx, sAlice1.ID, model.DMOpenRequest{
		ID:    "tr-sess-dm",
		PeerA: model.DMPeer{Kind: model.DMPeerKindSession, ID: sAlice1.ID},
		PeerB: model.DMPeer{Kind: model.DMPeerKindOwner, ID: "bob"},
	})
	if err != nil {
		t.Fatal(err)
	}
	msg, err := svc.SendDMMessage(ctx, sAlice1.ID, model.DMSendRequest{
		DMID:        sessDM.ID,
		Body:        "trace me",
		OperationID: "op-trace-dm-1",
	})
	if err != nil {
		t.Fatal(err)
	}

	// Trace by dm_id, pair_key, dm_message.id, and operation_id.
	for _, q := range []string{sessDM.ID, sessDM.PairKey, msg.ID, "op-trace-dm-1"} {
		rep, tErr := svc.Trace(ctx, sAlice1.ID, q)
		if tErr != nil {
			t.Fatalf("authorized Trace(%q) failed: %v", q, tErr)
		}
		foundStage := false
		for _, e := range rep.Timeline {
			if e.Stage == "dm_msg" && e.RefID == msg.ID {
				foundStage = true
				break
			}
		}
		if !foundStage {
			t.Fatalf("Trace(%q) missing dm_msg timeline entry: %+v", q, rep.Timeline)
		}
	}

	// Bob (other participant) is authorized.
	if _, err := svc.Trace(ctx, sBob.ID, msg.ID); err != nil {
		t.Fatalf("peer bob Trace failed: %v", err)
	}
	// Eve (3rd party) and sAlice2 (sibling on session-typed DM) get ErrForbidden.
	for _, q := range []string{sessDM.ID, sessDM.PairKey, msg.ID, "op-trace-dm-1"} {
		if _, err := svc.Trace(ctx, sEve.ID, q); !errors.Is(err, ErrForbidden) {
			t.Fatalf("3rd party Trace(%q) err = %v, want ErrForbidden", q, err)
		}
		if _, err := svc.Trace(ctx, sAlice2.ID, q); !errors.Is(err, ErrForbidden) {
			t.Fatalf("sibling Trace(%q) err = %v, want ErrForbidden", q, err)
		}
	}

	// DiagnosticsReport.ActiveDMs is scoped strictly to caller.
	diagAlice1, err := svc.DiagnosticsSummary(ctx, sAlice1.ID)
	if err != nil || diagAlice1.ActiveDMs != 1 {
		t.Fatalf("diagAlice1.ActiveDMs = %d (%v), want 1", diagAlice1.ActiveDMs, err)
	}
	diagAlice2, err := svc.DiagnosticsSummary(ctx, sAlice2.ID)
	if err != nil || diagAlice2.ActiveDMs != 0 {
		t.Fatalf("diagAlice2.ActiveDMs = %d (%v), want 0", diagAlice2.ActiveDMs, err)
	}
	diagEve, err := svc.DiagnosticsSummary(ctx, sEve.ID)
	if err != nil || diagEve.ActiveDMs != 0 {
		t.Fatalf("diagEve.ActiveDMs = %d (%v), want 0", diagEve.ActiveDMs, err)
	}
	diagMgmt, err := svc.DiagnosticsSummary(ctx, "")
	if err != nil || diagMgmt.ActiveDMs != 1 {
		t.Fatalf("diagMgmt.ActiveDMs = %d (%v), want 1", diagMgmt.ActiveDMs, err)
	}
}
