package core

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

// scriptedAsker runs one channel send exactly as the test needs it, so a race
// between the send outcome and a concurrent settlement is deterministic.
type scriptedAsker struct {
	sends int
	send  func(context.Context, model.AskRequest) (model.AskReceipt, error)
}

func (a *scriptedAsker) Ask(ctx context.Context, _, _ string, req model.AskRequest) (model.AskReceipt, error) {
	a.sends++
	return a.send(ctx, req)
}

type askRaceEnv struct {
	svc    *Service
	sess   model.Subscriber
	asker  *scriptedAsker
	ctx    context.Context
	answer string
}

func newAskRaceEnv(t *testing.T, send func(context.Context, model.AskRequest) (model.AskReceipt, error)) *askRaceEnv {
	t.Helper()
	ctx := context.Background()
	asker := &scriptedAsker{send: send}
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
		ID: "sess_ask_race", Title: "Ask Race", Harness: "omp", Workspace: "/tmp/ask-race",
	})
	if err != nil {
		t.Fatalf("register session: %v", err)
	}
	return &askRaceEnv{svc: svc, sess: sess, asker: asker, ctx: ctx, answer: "chan.answer"}
}

func (e *askRaceEnv) rawStatus(t *testing.T, askID string) string {
	t.Helper()
	var status string
	if err := e.svc.db.QueryRowContext(e.ctx, `SELECT status FROM ask_requests WHERE id = ?`, askID).Scan(&status); err != nil {
		t.Fatalf("read the raw question status: %v", err)
	}
	return status
}

func (e *askRaceEnv) latestStatus(t *testing.T) string {
	t.Helper()
	var status string
	err := e.svc.db.QueryRowContext(e.ctx, `
		SELECT status FROM ask_requests WHERE caller_session_id = ? ORDER BY created_at DESC LIMIT 1
	`, e.sess.ID).Scan(&status)
	if err != nil {
		return ""
	}
	return status
}

func (e *askRaceEnv) publishAnswer(t *testing.T, correlationID string) model.Event {
	t.Helper()
	event, err := e.svc.Ingest(e.ctx, model.Event{
		AppID:         "chan",
		Type:          e.answer,
		CorrelationID: correlationID,
		Summary:       model.Summary{Title: "Answer", Body: "yes"},
		Data:          json.RawMessage(`{"answer":"yes"}`),
	})
	if err != nil {
		t.Fatalf("publish the answer event: %v", err)
	}
	return event
}

// TestAskSendKeepsAnswerThatLandedFirst pins the send outcome against a channel
// that answers before it returns its receipt: the question is already answered
// and its forced subscription is gone, so the late receipt must not write the
// question back to "sent" or drop the answer event reference.
func TestAskSendKeepsAnswerThatLandedFirst(t *testing.T) {
	var env *askRaceEnv
	env = newAskRaceEnv(t, func(_ context.Context, req model.AskRequest) (model.AskReceipt, error) {
		env.publishAnswer(t, req.CorrelationID)
		return model.AskReceipt{MessageID: "pm_late", SentAt: time.Now().UTC()}, nil
	})

	state, err := env.svc.Ask(env.ctx, env.sess.ID, model.AskQuestion{
		App: "chan", Target: "room", Question: "answer first",
	})
	if err != nil {
		t.Fatalf("ask: %v", err)
	}
	if state.Status != model.AskStatusAnswered {
		t.Fatalf("a receipt after the answer rewrote the question: %+v", state)
	}
	if state.AnswerEventID == "" {
		t.Fatalf("the answered state lost its answer event: %+v", state)
	}
	if env.asker.sends != 1 {
		t.Fatalf("expected exactly one send, got %d", env.asker.sends)
	}
	if got := env.rawStatus(t, state.ID); got != model.AskStatusAnswered {
		t.Fatalf("raw status is %q, expected answered", got)
	}
}

// TestAskSendKeepsEndedSession pins the send outcome against the asking session
// ending while the channel is still deciding: the question is ended, and the
// late outcome must not revive it as an unknown question the session never sees.
func TestAskSendKeepsEndedSession(t *testing.T) {
	sendStarted := make(chan struct{})
	release := make(chan struct{})
	env := newAskRaceEnv(t, func(context.Context, model.AskRequest) (model.AskReceipt, error) {
		close(sendStarted)
		<-release
		return model.AskReceipt{MessageID: "pm_after_end", SentAt: time.Now().UTC()}, nil
	})

	type outcome struct {
		state model.AskState
		err   error
	}
	done := make(chan outcome, 1)
	go func() {
		state, err := env.svc.Ask(env.ctx, env.sess.ID, model.AskQuestion{
			App: "chan", Target: "room", Question: "end during send",
		})
		done <- outcome{state: state, err: err}
	}()
	<-sendStarted
	if err := env.svc.EndSession(env.ctx, env.sess.ID); err != nil {
		t.Fatalf("end the asking session: %v", err)
	}
	close(release)

	res := <-done
	if res.err != nil {
		t.Fatalf("ask: %v", res.err)
	}
	if res.state.Status != model.AskStatusEnded {
		t.Fatalf("the late send outcome rewrote an ended question: %+v", res.state)
	}
	if got := env.rawStatus(t, res.state.ID); got != model.AskStatusEnded {
		t.Fatalf("raw status is %q, expected ended", got)
	}
	if env.asker.sends != 1 {
		t.Fatalf("expected exactly one send, got %d", env.asker.sends)
	}
}

// TestAskSendKeepsExpiredQuestion pins the send outcome against the deadline
// callback firing while the channel is still deciding: expiry is terminal, so the
// late outcome must not turn an expired question into an unknown one.
func TestAskSendKeepsExpiredQuestion(t *testing.T) {
	sendStarted := make(chan struct{})
	release := make(chan struct{})
	env := newAskRaceEnv(t, func(context.Context, model.AskRequest) (model.AskReceipt, error) {
		close(sendStarted)
		<-release
		return model.AskReceipt{}, context.DeadlineExceeded
	})

	deadline := time.Now().UTC().Add(1500 * time.Millisecond)
	type outcome struct {
		state model.AskState
		err   error
	}
	done := make(chan outcome, 1)
	go func() {
		state, err := env.svc.Ask(env.ctx, env.sess.ID, model.AskQuestion{
			App: "chan", Target: "room", Question: "expire during send", Deadline: &deadline,
		})
		done <- outcome{state: state, err: err}
	}()
	<-sendStarted

	// The deadline callback settles the row while the channel is still deciding.
	giveUp := time.Now().Add(20 * time.Second)
	for env.latestStatus(t) != model.AskStatusExpired && time.Now().Before(giveUp) {
		time.Sleep(50 * time.Millisecond)
	}
	if got := env.latestStatus(t); got != model.AskStatusExpired {
		t.Fatalf("the deadline callback never expired the question; raw status %q", got)
	}
	close(release)

	res := <-done
	if res.err != nil {
		t.Fatalf("ask: %v", res.err)
	}
	if res.state.Status != model.AskStatusExpired {
		t.Fatalf("the late send outcome rewrote an expired question: %+v", res.state)
	}
	if got := env.rawStatus(t, res.state.ID); got != model.AskStatusExpired {
		t.Fatalf("raw status is %q, expected expired", got)
	}
	if env.asker.sends != 1 {
		t.Fatalf("expected exactly one send, got %d", env.asker.sends)
	}
}

// TestAskOperationReplayAfterExpiryReturnsOriginal pins that an expired question
// is still recoverable by its operation identity: the deadline being past must not
// turn the replay into a validation error.
func TestAskOperationReplayAfterExpiryReturnsOriginal(t *testing.T) {
	env := newAskRaceEnv(t, func(context.Context, model.AskRequest) (model.AskReceipt, error) {
		return model.AskReceipt{MessageID: "pm_replay", SentAt: time.Now().UTC()}, nil
	})
	deadline := time.Now().UTC().Add(1500 * time.Millisecond)
	callCtx := model.WithOperationID(env.ctx, "op-expired-replay")
	question := model.AskQuestion{App: "chan", Target: "room", Question: "replay after expiry", Deadline: &deadline}

	state, err := env.svc.Ask(callCtx, env.sess.ID, question)
	if err != nil {
		t.Fatalf("first ask: %v", err)
	}
	giveUp := time.Now().Add(20 * time.Second)
	for env.rawStatus(t, state.ID) != model.AskStatusExpired && time.Now().Before(giveUp) {
		time.Sleep(50 * time.Millisecond)
	}
	if got := env.rawStatus(t, state.ID); got != model.AskStatusExpired {
		t.Fatalf("the deadline callback never expired the question; raw status %q", got)
	}

	replay, err := env.svc.Ask(callCtx, env.sess.ID, question)
	if err != nil {
		t.Fatalf("replaying an expired operation must return its stored state, got %v", err)
	}
	if replay.ID != state.ID || replay.Status != model.AskStatusExpired {
		t.Fatalf("replay returned %+v, expected the original expired question %s", replay, state.ID)
	}
	if env.asker.sends != 1 {
		t.Fatalf("the replay re-sent the question: %d sends", env.asker.sends)
	}
}
