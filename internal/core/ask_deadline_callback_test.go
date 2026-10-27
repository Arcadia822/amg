package core

import (
	"context"
	"testing"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

// recordingAsker is a channel that accepts the question and reports a platform send.
type recordingAsker struct{ calls int }

func (a *recordingAsker) Ask(context.Context, string, string, model.AskRequest) (model.AskReceipt, error) {
	a.calls++
	return model.AskReceipt{MessageID: "pm_callback", SentAt: time.Now().UTC()}, nil
}

// TestAskDeadlineCallbackExpiresWithoutRead proves the Core-owned deadline
// schedule really fires: the question moves to expired while no read ever
// reconciles it, which only happens when Core wrote both its deadline schedule
// and its deadline handler under an internal owner scope (FAC-31 refuses an App
// scope for an internal owner, and an unbound owner never delivers a fire).
func TestAskDeadlineCallbackExpiresWithoutRead(t *testing.T) {
	ctx := context.Background()
	asker := &recordingAsker{}
	svc := newTestService(t, Options{
		Catalog: &stubCatalog{apps: []model.App{{
			ID:      "chan",
			Name:    "Channel",
			Enabled: true,
			Ask:     &model.AppAsk{AnswerType: "chan.answer"},
		}}},
		Asker: asker,
	})
	sess, err := svc.RegisterSession(ctx, model.Subscriber{
		ID: "sess_callback", Title: "Callback", Harness: "omp", Workspace: "/tmp/callback",
	})
	if err != nil {
		t.Fatalf("register session: %v", err)
	}

	deadline := time.Now().UTC().Add(1500 * time.Millisecond)
	state, err := svc.Ask(ctx, sess.ID, model.AskQuestion{
		App: "chan", Target: "room", Question: "callback probe", Deadline: &deadline,
	})
	if err != nil {
		t.Fatalf("ask with a deadline: %v", err)
	}
	if state.Status != model.AskStatusSent {
		t.Fatalf("expected the question sent before its deadline, got %+v", state)
	}
	if asker.calls != 1 {
		t.Fatalf("expected exactly one channel send, got %d", asker.calls)
	}

	// The raw row is read directly: this path never reconciles the deadline, so
	// only the scheduler callback can move the question to expired.
	rawStatus := func() string {
		var status string
		if err := svc.db.QueryRowContext(ctx, `SELECT status FROM ask_requests WHERE id = ?`, state.ID).Scan(&status); err != nil {
			t.Fatalf("read the raw question status: %v", err)
		}
		return status
	}
	giveUp := time.Now().Add(20 * time.Second)
	for rawStatus() != model.AskStatusExpired && time.Now().Before(giveUp) {
		time.Sleep(50 * time.Millisecond)
	}
	if got := rawStatus(); got != model.AskStatusExpired {
		t.Fatalf("the deadline callback never expired the question; raw status is %q", got)
	}

	var resolved *time.Time
	if err := svc.db.QueryRowContext(ctx, `SELECT resolved_at FROM ask_requests WHERE id = ?`, state.ID).Scan(&resolved); err != nil {
		t.Fatalf("read resolved_at: %v", err)
	}
	if resolved == nil {
		t.Fatal("the expired question carries no resolved_at")
	}
	var subscriptions int
	if err := svc.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM subscriptions WHERE id = ?`, state.SubscriptionID).Scan(&subscriptions); err != nil {
		t.Fatalf("count the forced subscription: %v", err)
	}
	if subscriptions != 0 {
		t.Fatalf("the forced subscription survived the expiry: %d rows", subscriptions)
	}
	if asker.calls != 1 {
		t.Fatalf("the expiry re-sent the question: %d sends", asker.calls)
	}
}
