package core

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

// attachTestEndpoint attaches the test's endpoint stream for a session.
func attachTestEndpoint(t *testing.T, svc *Service, sessionID string) *EndpointStream {
	t.Helper()
	stream, err := svc.AttachEndpoint(context.Background(), sessionID)
	if err != nil {
		t.Fatalf("failed to attach the endpoint of %s: %v", sessionID, err)
	}
	return stream
}

// awaitEndpointNotification reads one notification frame off an attached stream
// and claims the wake receipt exactly as the SSE handler does: the test is the
// transport here, so the receipt exists only after the frame is handed over.
func awaitEndpointNotification(t *testing.T, svc *Service, stream *EndpointStream) *model.Notification {
	t.Helper()
	select {
	case frame := <-stream.Frames:
		if frame.Notification == nil {
			t.Fatalf("the endpoint delivered a %q frame, not a notification", frame.Kind)
		}
		if _, err := svc.ClaimEndpointWake(context.Background(), stream, frame.DeliveryEventIDs); err != nil {
			t.Fatalf("the transport boundary must claim the wake receipt: %v", err)
		}
		return frame.Notification
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for an endpoint notification")
		return nil
	}
}

// expectEndpointSilence asserts that nothing is delivered for the given window.
func expectEndpointSilence(t *testing.T, stream *EndpointStream, wait time.Duration) {
	t.Helper()
	select {
	case frame := <-stream.Frames:
		t.Fatalf("expected no endpoint notification, got %+v", frame)
	case <-time.After(wait):
	}
}

func endpointDone(stream *EndpointStream) bool {
	select {
	case <-stream.Done:
		return true
	default:
		return false
	}
}

// TestSessionEndpointLifecycle pins the observation contract: an attach is a
// committed endpoint_online fact, a detach is an endpoint_offline fact carrying
// when the stream was last seen, and the persisted row always agrees with the
// published fact.
func TestSessionEndpointLifecycle(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, Options{})
	facts := subscribeFacts(t, svc, "task")

	session, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_endpoint", Title: "Endpoint"})
	if err != nil {
		t.Fatalf("failed to register the session: %v", err)
	}
	registered := awaitSessionFact(t, facts)
	if registered.Event != model.SessionEventRegistered || registered.Fact.EndpointOnline {
		t.Fatalf("a registration must not claim a live endpoint: %+v", registered)
	}

	stream := attachTestEndpoint(t, svc, session.ID)
	online := awaitSessionFact(t, facts)
	if online.Event != model.SessionEventEndpointOnline || online.Fact.SessionID != session.ID || !online.Fact.EndpointOnline {
		t.Fatalf("expected an online endpoint fact, got %+v", online)
	}
	persisted, err := svc.SessionFact(ctx, session.ID)
	if err != nil || !persisted.EndpointOnline {
		t.Fatalf("the attach must be persisted as online, got %+v (err %v)", persisted, err)
	}
	if endpointDone(stream) {
		t.Fatal("a fresh endpoint must not be closed")
	}

	if err := svc.DetachEndpoint(ctx, stream); err != nil {
		t.Fatalf("failed to detach the endpoint: %v", err)
	}
	offline := awaitSessionFact(t, facts)
	if offline.Event != model.SessionEventEndpointOffline || offline.Fact.SessionID != session.ID {
		t.Fatalf("expected an offline endpoint fact, got %+v", offline)
	}
	if offline.Fact.EndpointOnline || offline.Fact.EndpointSeenAt == nil {
		t.Fatalf("an offline fact must say so and carry the last time the stream was seen: %+v", offline.Fact)
	}
	seenAt := *offline.Fact.EndpointSeenAt

	persisted, err = svc.SessionFact(ctx, session.ID)
	if err != nil || persisted.EndpointOnline || persisted.EndpointSeenAt == nil {
		t.Fatalf("the detach must be persisted as offline, got %+v (err %v)", persisted, err)
	}
	if !persisted.EndpointSeenAt.Equal(seenAt) {
		t.Fatalf("persisted seen time %v does not match the published fact %v", persisted.EndpointSeenAt, seenAt)
	}
	if !endpointDone(stream) {
		t.Fatal("a detached endpoint must be closed")
	}

	// A detach of the same generation again is a no-op: no second fact, and the
	// status stays offline.
	if err := svc.DetachEndpoint(ctx, stream); err != nil {
		t.Fatalf("a repeated detach must be safe: %v", err)
	}
	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_endpoint_next", Title: "Next"}); err != nil {
		t.Fatalf("failed to register the next session: %v", err)
	}
	next := awaitSessionFact(t, facts)
	if next.Event != model.SessionEventRegistered || next.Fact.SessionID != "sess_endpoint_next" {
		t.Fatalf("a repeated detach must not publish a fact, got %+v", next)
	}
}

// TestSessionEndpointReplacementClosesOldStream proves one endpoint per session:
// the new attach takes the stream, the replaced handler is closed, and a detach
// of the replaced generation never clears the live one.
func TestSessionEndpointReplacementClosesOldStream(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, Options{})
	facts := subscribeFacts(t, svc, "task")

	session, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_replace", Title: "Replace"})
	if err != nil {
		t.Fatalf("failed to register the session: %v", err)
	}
	awaitSessionFact(t, facts) // registered

	first := attachTestEndpoint(t, svc, session.ID)
	awaitSessionFact(t, facts) // endpoint_online
	second := attachTestEndpoint(t, svc, session.ID)

	select {
	case <-first.Done:
	case <-time.After(5 * time.Second):
		t.Fatal("the replaced endpoint was never closed")
	}
	if endpointDone(second) {
		t.Fatal("the replacement endpoint must stay open")
	}
	// The replacement is another attach, so it is an online fact of its own.
	replaced := awaitSessionFact(t, facts)
	if replaced.Event != model.SessionEventEndpointOnline || !replaced.Fact.EndpointOnline {
		t.Fatalf("expected the replacement to publish an online fact, got %+v", replaced)
	}

	svc.notifyWaiters(session.ID, &model.Notification{ID: "notif_first", EventID: "evt_first", AppID: "inbox"}, []string{"evt_first"})
	delivered := awaitEndpointNotification(t, svc, second)
	if delivered.EventID != "evt_first" {
		t.Fatalf("the live endpoint must receive the frame, got %+v", delivered)
	}
	expectEndpointSilence(t, first, 50*time.Millisecond)

	// A stale detach of the replaced generation is a no-op: the session stays
	// online and no offline fact is published for it.
	if err := svc.DetachEndpoint(ctx, first); err != nil {
		t.Fatalf("a stale detach must be safe: %v", err)
	}
	persisted, err := svc.SessionFact(ctx, session.ID)
	if err != nil || !persisted.EndpointOnline {
		t.Fatalf("a stale detach must not clear the live endpoint, got %+v (err %v)", persisted, err)
	}
	if endpointDone(second) {
		t.Fatal("a stale detach must not close the replacement")
	}

	if err := svc.DetachEndpoint(ctx, second); err != nil {
		t.Fatalf("failed to detach the replacement: %v", err)
	}
	offline := awaitSessionFact(t, facts)
	if offline.Event != model.SessionEventEndpointOffline || offline.Fact.EndpointOnline {
		t.Fatalf("expected the replacement's offline fact, got %+v", offline)
	}
}

// TestSessionEndpointDeliversInSessionNotificationWithoutWaiter proves the
// endpoint is a delivery path of its own: admission wakes it with no long-poll
// registered anywhere, and a reattach never replays what the earlier stream saw.
func TestSessionEndpointDeliversInSessionNotificationWithoutWaiter(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, Options{})

	session, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_notify", Title: "Notify"})
	if err != nil {
		t.Fatalf("failed to register the session: %v", err)
	}
	subscribeInSession(t, svc, session.ID, model.Subscription{App: "github", EnableNotify: true})

	stream := attachTestEndpoint(t, svc, session.ID)
	event := ingestDeliveryEvents(t, svc, 1)[0]
	delivered := awaitEndpointNotification(t, svc, stream)
	if delivered.EventID != event {
		t.Fatalf("expected the admitted event %s, got %+v", event, delivered)
	}

	if err := svc.DetachEndpoint(ctx, stream); err != nil {
		t.Fatalf("failed to detach: %v", err)
	}
	// A reconnect is a fresh stream: the already-delivered event is not replayed.
	again := attachTestEndpoint(t, svc, session.ID)
	expectEndpointSilence(t, again, 150*time.Millisecond)
	next := ingestDeliveryEvents(t, svc, 1)[0]
	delivered = awaitEndpointNotification(t, svc, again)
	if delivered.EventID != next {
		t.Fatalf("a reconnect must only carry new signals, got %+v", delivered)
	}
}

// TestDeliveryWindowWakesAttachedEndpoint covers the windowed in-session path:
// its one aggregated wake reaches an attached endpoint with no waiter present,
// which is what proves the delivery closure and the admission path share the one
// fanout.
func TestDeliveryWindowWakesAttachedEndpoint(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, Options{})

	session, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_window_endpoint", Title: "Window"})
	if err != nil {
		t.Fatalf("failed to register the session: %v", err)
	}
	subscribeInSession(t, svc, session.ID, model.Subscription{
		App: "github", EnableNotify: true, DeliveryPolicy: deliveryPolicy(1),
	})
	stream := attachTestEndpoint(t, svc, session.ID)

	ids := ingestDeliveryEvents(t, svc, 3)
	expectEndpointSilence(t, stream, 150*time.Millisecond)

	var delivered *model.Notification
	select {
	case frame := <-stream.Frames:
		delivered = frame.Notification
	case <-time.After(5 * time.Second):
		t.Fatal("the delivery window never woke the attached endpoint")
	}
	if delivered == nil {
		t.Fatal("expected the aggregated window wake on the endpoint")
	}
	for _, id := range ids {
		if !strings.Contains(delivered.Summary.Body, id) {
			t.Fatalf("the aggregated wake must name every original event %s, got %q", id, delivered.Summary.Body)
		}
	}
}

// TestSessionEndpointRefusesNonLiveSessions pins the attach preconditions: an
// unknown session, an ended session and a non-session subscriber are refused
// instead of opening a stream nothing can reach.
func TestSessionEndpointRefusesNonLiveSessions(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, Options{})

	if _, err := svc.AttachEndpoint(ctx, "sess_missing"); !errors.Is(err, ErrSessionNotFound) {
		t.Fatalf("an unknown session must be refused, got %v", err)
	}

	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_ended", Title: "Ended"}); err != nil {
		t.Fatalf("failed to register: %v", err)
	}
	if err := svc.EndSession(ctx, "sess_ended"); err != nil {
		t.Fatalf("failed to end the session: %v", err)
	}
	if _, err := svc.AttachEndpoint(ctx, "sess_ended"); !errors.Is(err, ErrAlreadyEnded) {
		t.Fatalf("an ended session must be refused, got %v", err)
	}

	if err := svc.PutAgent(ctx, model.Subscriber{ID: "agent_owner", Title: "Owner"}, model.AgentSettings{Harness: "omp", Workspace: "/tmp/owner"}); err != nil {
		t.Fatalf("failed to register the agent: %v", err)
	}
	if _, err := svc.AttachEndpoint(ctx, "agent_owner"); !errors.Is(err, ErrInvalid) {
		t.Fatalf("a non-session subscriber must be refused, got %v", err)
	}
}

// TestEndSessionClosesEndpointAndEndsTheFact pins the end transition: the
// attached handler is released, the ended fact says the endpoint is offline, and
// the handler's own detach afterwards publishes nothing more.
func TestEndSessionClosesEndpointAndEndsTheFact(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, Options{})
	facts := subscribeFacts(t, svc, "task")

	session, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_end_endpoint", Title: "End"})
	if err != nil {
		t.Fatalf("failed to register the session: %v", err)
	}
	awaitSessionFact(t, facts) // registered
	stream := attachTestEndpoint(t, svc, session.ID)
	awaitSessionFact(t, facts) // endpoint_online

	if err := svc.EndSession(ctx, session.ID); err != nil {
		t.Fatalf("failed to end the session: %v", err)
	}
	select {
	case <-stream.Done:
	case <-time.After(5 * time.Second):
		t.Fatal("ending the session must close its endpoint")
	}
	ended := awaitSessionFact(t, facts)
	if ended.Event != model.SessionEventEnded || ended.Fact.EndpointOnline {
		t.Fatalf("an ended fact must report the endpoint offline: %+v", ended)
	}
	persisted, err := svc.SessionFact(ctx, session.ID)
	if err != nil || persisted.EndpointOnline || persisted.Status != "ended" {
		t.Fatalf("the ended session must stay persisted as ended and offline, got %+v (err %v)", persisted, err)
	}

	// The released handler's detach is not a transition: an ended session never
	// gets an offline fact of its own.
	if err := svc.DetachEndpoint(ctx, stream); err != nil {
		t.Fatalf("detaching an ended session endpoint must be safe: %v", err)
	}
	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_end_next", Title: "Next"}); err != nil {
		t.Fatalf("failed to register the next session: %v", err)
	}
	next := awaitSessionFact(t, facts)
	if next.Event != model.SessionEventRegistered || next.Fact.SessionID != "sess_end_next" {
		t.Fatalf("an ended endpoint must publish no further fact, got %+v", next)
	}
}

// TestSessionEndpointOnlineIsResetAtStartup pins the restart rule: no process
// survives a Hub restart with a live stream, so the persisted observation is
// reset at the next start instead of being trusted.
func TestSessionEndpointOnlineIsResetAtStartup(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()

	first, err := New(ctx, Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("failed to create the first service: %v", err)
	}
	if _, err := first.RegisterSession(ctx, model.Subscriber{ID: "sess_restart", Title: "Restart"}); err != nil {
		t.Fatalf("failed to register the session: %v", err)
	}
	if _, err := first.AttachEndpoint(ctx, "sess_restart"); err != nil {
		t.Fatalf("failed to attach the endpoint: %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("failed to close the first service: %v", err)
	}

	// The row keeps the observation; only a start may reset it.
	raw, err := sql.Open("sqlite", fmt.Sprintf("%s?_pragma=busy_timeout(5000)", filepath.Join(dataDir, "amg.db")))
	if err != nil {
		t.Fatalf("failed to open the database directly: %v", err)
	}
	var stored int
	if err := raw.QueryRow(`SELECT endpoint_online FROM subscribers WHERE id = 'sess_restart'`).Scan(&stored); err != nil {
		_ = raw.Close()
		t.Fatalf("failed to read the stored observation: %v", err)
	}
	if err := raw.Close(); err != nil {
		t.Fatalf("failed to close the database: %v", err)
	}
	if stored != 1 {
		t.Fatalf("the attach must be persisted, got endpoint_online=%d", stored)
	}

	second, err := New(ctx, Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("failed to restart the service: %v", err)
	}
	t.Cleanup(func() { _ = second.Close() })
	fact, err := second.SessionFact(ctx, "sess_restart")
	if err != nil || fact.EndpointOnline {
		t.Fatalf("a restart must reset the endpoint observation, got %+v (err %v)", fact, err)
	}
}

// wakeDelivered reads the stored receipt of one event.
func wakeDelivered(t *testing.T, svc *Service, sessionID, eventID string) int {
	t.Helper()
	var delivered int
	err := svc.db.QueryRow(`
		SELECT wake_delivered FROM event_states WHERE subscriber_id = ? AND event_id = ?
	`, sessionID, eventID).Scan(&delivered)
	if errors.Is(err, sql.ErrNoRows) {
		return 0
	}
	if err != nil {
		t.Fatalf("failed to read the wake receipt: %v", err)
	}
	return delivered
}

// TestWakeReceiptBelongsToTheTransportBoundary pins the distinction the review
// demanded: queueing a frame is not delivery. A frame still in the mailbox
// receipts nothing, a frame handed to the live generation receipts every member
// of its wake, a replaced generation can never claim, and a failed write's claim
// is abandoned instead of leaving a delivered fact behind.
func TestWakeReceiptBelongsToTheTransportBoundary(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, Options{})
	session, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_receipt", Title: "Receipt"})
	if err != nil {
		t.Fatalf("failed to register the session: %v", err)
	}
	subscribeInSession(t, svc, session.ID, model.Subscription{App: "github", EnableNotify: true})

	stream := attachTestEndpoint(t, svc, session.ID)
	ids := ingestDeliveryEvents(t, svc, 1)
	eventID := ids[0]

	// Queued, not delivered: the frame waits in the mailbox and no receipt exists
	// yet, so a session cannot answer an event only its queue has seen.
	select {
	case frame := <-stream.Frames:
		if frame.Notification == nil || frame.Notification.EventID != eventID {
			t.Fatalf("expected the admitted notification frame, got %+v", frame)
		}
		if got := wakeDelivered(t, svc, session.ID, eventID); got != 0 {
			t.Fatalf("queueing a frame must not receipt it, got wake_delivered=%d", got)
		}

		// The transport hands the frame over: the receipt is written for the
		// whole wake before the harness can answer.
		receipt, claimErr := svc.ClaimEndpointWake(ctx, stream, frame.DeliveryEventIDs)
		if claimErr != nil {
			t.Fatalf("the live generation must be able to claim its frame: %v", claimErr)
		}
		if got := wakeDelivered(t, svc, session.ID, eventID); got != 1 {
			t.Fatalf("a claimed wake must be receipted before the consumer answers, got wake_delivered=%d", got)
		}

		// A failed write abandons exactly its own claim.
		svc.AbandonEndpointWake(receipt)
		if got := wakeDelivered(t, svc, session.ID, eventID); got != 0 {
			t.Fatalf("a failed write must leave no delivered fact, got wake_delivered=%d", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the admitted event never reached the attached endpoint")
	}

	// A replacement owns delivery now: the replaced generation's frame was handed
	// to nobody, so it can never claim a receipt.
	replacement := attachTestEndpoint(t, svc, session.ID)
	if _, err := svc.ClaimEndpointWake(ctx, stream, []string{eventID}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("a replaced generation must not claim delivery, got %v", err)
	}
	if got := wakeDelivered(t, svc, session.ID, eventID); got != 0 {
		t.Fatalf("a replaced generation must leave no receipt, got wake_delivered=%d", got)
	}

	// The live generation claims the same event: now it is delivered and a later
	// failure of another attempt cannot erase it.
	claimed, err := svc.ClaimEndpointWake(ctx, replacement, []string{eventID})
	if err != nil {
		t.Fatalf("the live generation must claim the event: %v", err)
	}
	if len(claimed.EventIDs) != 1 {
		t.Fatalf("the first claim must report the receipt it wrote, got %+v", claimed)
	}
	again, err := svc.ClaimEndpointWake(ctx, replacement, []string{eventID})
	if err != nil || len(again.EventIDs) != 0 {
		t.Fatalf("an already delivered event must not be claimed twice, got %+v (err %v)", again, err)
	}
	svc.AbandonEndpointWake(again)
	if got := wakeDelivered(t, svc, session.ID, eventID); got != 1 {
		t.Fatalf("abandoning a later attempt must not erase an earlier delivery, got wake_delivered=%d", got)
	}
}

// TestWakeReceiptCoversEveryWindowMember proves the aggregated wake receipts
// each member of the closed window, not only the representative the summary
// names, so every event of the wake can be answered.
func TestWakeReceiptCoversEveryWindowMember(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, Options{})
	session, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_window_receipt", Title: "Window"})
	if err != nil {
		t.Fatalf("failed to register the session: %v", err)
	}
	subscribeInSession(t, svc, session.ID, model.Subscription{
		App: "github", EnableNotify: true, DeliveryPolicy: deliveryPolicy(1),
	})
	stream := attachTestEndpoint(t, svc, session.ID)
	ids := ingestDeliveryEvents(t, svc, 3)

	var wake model.EndpointFrame
	select {
	case wake = <-stream.Frames:
	case <-time.After(5 * time.Second):
		t.Fatal("the delivery window never woke the attached endpoint")
	}
	if len(wake.DeliveryEventIDs) != len(ids) {
		t.Fatalf("the wake must carry every member, got %v for %v", wake.DeliveryEventIDs, ids)
	}
	if _, err := svc.ClaimEndpointWake(ctx, stream, wake.DeliveryEventIDs); err != nil {
		t.Fatalf("claim the window wake: %v", err)
	}
	for _, id := range ids {
		if got := wakeDelivered(t, svc, session.ID, id); got != 1 {
			t.Fatalf("every window member must be receipted, %s has wake_delivered=%d", id, got)
		}
	}
}
