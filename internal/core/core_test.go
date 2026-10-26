package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/arcadia/amg/internal/model"
	nats "github.com/nats-io/nats.go"
)

// testRuntimeID is the runtime target the migrated tests name explicitly: a
// new-session snapshot always resolves a registered runtime, never an implicit one.
const testRuntimeID = "herdr"

// stubRuntimes implements model.RuntimeDirectory for these tests. It declares the
// runtimes a test registers, records every creation request, and answers with a
// configured receipt. It never starts anything: a receipt is a creation fact, and
// only a real svc.RegisterSession against the trigger id proves that a session
// started.
type stubRuntimes struct {
	mu       sync.Mutex
	specs    []model.RuntimeSpec
	createCb func(req model.RuntimeCreateRequest) (model.RuntimeCreateResult, error)
	requests []model.RuntimeCreateRequest
}

// stubRuntimeSpec declares one enabled runtime; declaring no harnesses accepts any
// harness the caller names.
func stubRuntimeSpec(id string, harnesses ...string) model.RuntimeSpec {
	return model.RuntimeSpec{ID: id, Name: id, Enabled: true, Harnesses: harnesses}
}

// newRuntimeStub declares testRuntimeID as an enabled runtime accepting any harness.
func newRuntimeStub() *stubRuntimes {
	return &stubRuntimes{specs: []model.RuntimeSpec{stubRuntimeSpec(testRuntimeID)}}
}

func (s *stubRuntimes) Runtime(id string) (model.RuntimeSpec, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, spec := range s.specs {
		if spec.ID == id {
			return spec, true
		}
	}
	return model.RuntimeSpec{}, false
}

func (s *stubRuntimes) Runtimes() []model.RuntimeSpec {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]model.RuntimeSpec(nil), s.specs...)
}

func (s *stubRuntimes) CreateRuntimeSession(_ context.Context, req model.RuntimeCreateRequest) (model.RuntimeCreateResult, error) {
	s.mu.Lock()
	s.requests = append(s.requests, req)
	cb := s.createCb
	s.mu.Unlock()
	if cb != nil {
		return cb(req)
	}
	return model.RuntimeCreateResult{
		Status:     model.RuntimeStatusCreated,
		SessionRef: "rt-sess-" + req.TriggerID,
		Entry:      json.RawMessage(`{"kind":"url","url":"http://127.0.0.1:1/session"}`),
	}, nil
}

// RuntimeRequestStatus answers the restart reconciliation for one original request
// id. The stub reports nothing known, so a reconciled dispatch stays explicitly
// unknown instead of being resolved by a guess.
func (s *stubRuntimes) RuntimeRequestStatus(_ context.Context, _, _ string) (model.RuntimeCreateResult, error) {
	return model.RuntimeCreateResult{Status: model.RuntimeStatusUnknown}, nil
}

// creationRequests returns a copy of the creation requests the stub has answered.
func (s *stubRuntimes) creationRequests() []model.RuntimeCreateRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]model.RuntimeCreateRequest(nil), s.requests...)
}

// registerOnTrigger answers a creation request the way a real runtime does: the
// session it creates registers itself back with the trigger id it was asked to
// start, and that registration - not the receipt - resolves the trigger.
func registerOnTrigger(t *testing.T, svc *Service, sessionID string) func(req model.RuntimeCreateRequest) (model.RuntimeCreateResult, error) {
	t.Helper()
	return func(req model.RuntimeCreateRequest) (model.RuntimeCreateResult, error) {
		if _, err := svc.RegisterSession(context.Background(), model.Subscriber{
			ID:        sessionID,
			Title:     "Runtime Session",
			TriggerID: req.TriggerID,
		}); err != nil {
			return model.RuntimeCreateResult{}, err
		}
		return model.RuntimeCreateResult{
			Status:     model.RuntimeStatusCreated,
			SessionRef: "rt-sess-" + sessionID,
			Entry:      json.RawMessage(`{"kind":"url","url":"http://127.0.0.1:1/session"}`),
		}, nil
	}
}

// subscribeInSession creates an in-session subscription on behalf of a session: the
// session owns it, and it ends with that session.
func subscribeInSession(t *testing.T, svc *Service, sessionID string, sub model.Subscription) model.Subscription {
	t.Helper()
	sub.Mode = model.SubscriptionModeInSession
	sub.CreatedBySessionID = sessionID
	sub.Enabled = true
	created, err := svc.CreateSubscription(context.Background(), sub)
	if err != nil {
		t.Fatalf("failed to create in-session subscription: %v", err)
	}
	return created
}

// subscribeNewSession creates a durable subscription owned by a stable Agent
// identity: it outlives its creator and launches one session per new matching event.
func subscribeNewSession(t *testing.T, svc *Service, ownerID string, sub model.Subscription) model.Subscription {
	t.Helper()
	sub.Mode = model.SubscriptionModeNewSession
	if ownerID != "" {
		sub.OwnerID = ownerID
	}
	if sub.NewSessionSetup == nil {
		sub.NewSessionSetup = &model.NewSessionSetup{}
	}
	if sub.NewSessionSetup.Runtime == "" {
		sub.NewSessionSetup.Runtime = testRuntimeID
	}
	if sub.NewSessionSetup.Instruction == "" {
		sub.NewSessionSetup.Instruction = "handle event"
	}
	sub.Enabled = true
	created, err := svc.CreateSubscription(context.Background(), sub)
	if err != nil {
		t.Fatalf("failed to create new-session subscription: %v", err)
	}
	return created
}

// TestSessionIsolation verifies that two sessions subscribing to the same event
// maintain completely independent read, badge, notification, and clear states.
func TestSessionIsolation(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-core-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	svc, err := New(ctx, Options{
		DataDir:   tmpDir,
		Retention: 30 * 24 * time.Hour,
	})
	if err != nil {
		t.Fatalf("failed to initialize core service: %v", err)
	}
	defer svc.Close()

	// 1. Register two independent sessions
	sess1, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_1", Title: "Session 1"})
	if err != nil {
		t.Fatalf("failed to register session 1: %v", err)
	}
	sess2, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_2", Title: "Session 2"})
	if err != nil {
		t.Fatalf("failed to register session 2: %v", err)
	}

	// 2. Both sessions subscribe to app "github" with notify=true
	subscribeInSession(t, svc, sess1.ID, model.Subscription{App: "github", EnableNotify: true})
	subscribeInSession(t, svc, sess2.ID, model.Subscription{App: "github", EnableNotify: true})

	// 3. Ingest an event
	evt, err := svc.Ingest(ctx, model.Event{AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "pull_request",
		Summary: model.Summary{Title: "PR #42", Body: "New feature"},
		Data:    json.RawMessage(`{"action":"opened","number":42}`)})
	if err != nil {
		t.Fatalf("failed to ingest event: %v", err)
	}

	// 4. Verify both sessions have unread badge count = 1
	badges1, _ := svc.Apps(ctx, sess1.ID)
	badges2, _ := svc.Apps(ctx, sess2.ID)
	if len(badges1) == 0 || badges1[0].UnreadCount != 1 {
		t.Fatalf("sess1 expected unread count 1, got %+v", badges1)
	}
	if len(badges2) == 0 || badges2[0].UnreadCount != 1 {
		t.Fatalf("sess2 expected unread count 1, got %+v", badges2)
	}

	// 5. Sess1 opens event with markSeen = true
	detail1, err := svc.Detail(ctx, sess1.ID, evt.ID, true)
	if err != nil {
		t.Fatalf("sess1 failed to get detail: %v", err)
	}
	if !detail1.State.Seen {
		t.Fatalf("expected sess1 state.Seen = true")
	}

	// 6. Verify sess1 unread count is now 0, while sess2 unread count remains 1
	badges1After, _ := svc.Apps(ctx, sess1.ID)
	badges2After, _ := svc.Apps(ctx, sess2.ID)
	if len(badges1After) > 0 && badges1After[0].UnreadCount != 0 {
		t.Fatalf("sess1 expected unread count 0, got %+v", badges1After)
	}
	if len(badges2After) == 0 || badges2After[0].UnreadCount != 1 {
		t.Fatalf("sess2 expected unread count 1, got %+v", badges2After)
	}

	// 7. Verify sess1 notifications cleared, sess2 notifications preserved
	notifs1, _ := svc.Notifications(ctx, sess1.ID)
	notifs2, _ := svc.Notifications(ctx, sess2.ID)
	if len(notifs1) != 0 {
		t.Fatalf("expected sess1 notifications empty, got %d", len(notifs1))
	}
	if len(notifs2) != 1 {
		t.Fatalf("expected sess2 notifications 1, got %d", len(notifs2))
	}
}

// TestNotificationReplace verifies that events with matching merge_key
// replace previous notifications without reducing red badge counts.
func TestNotificationReplace(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-core-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	svc, err := New(ctx, Options{DataDir: tmpDir})
	if err != nil {
		t.Fatalf("failed to create core service: %v", err)
	}
	defer svc.Close()

	sess, _ := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_notif", Title: "Session"})
	subscribeInSession(t, svc, sess.ID, model.Subscription{App: "github", EnableNotify: true})

	// Ingest event 1 with MergeKey
	_, _ = svc.Ingest(ctx, model.Event{AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "ci_run",
		MergeKey: "pr_101",
		Summary:  model.Summary{Title: "CI Failed", Body: "Run 1 failed"}})

	// Ingest event 2 with same MergeKey
	_, _ = svc.Ingest(ctx, model.Event{AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "ci_run",
		MergeKey: "pr_101",
		Summary:  model.Summary{Title: "CI Passed", Body: "Run 2 passed"}})

	// Notification should be replaced: only the latest notification is present
	notifs, _ := svc.Notifications(ctx, sess.ID)
	if len(notifs) != 1 {
		t.Fatalf("expected exactly 1 notification after replace, got %d", len(notifs))
	}
	if notifs[0].Summary.Title != "CI Passed" {
		t.Fatalf("expected notification title 'CI Passed', got %q", notifs[0].Summary.Title)
	}

	// Badge count must still reflect both unread events (2)
	badges, _ := svc.Apps(ctx, sess.ID)
	if len(badges) == 0 || badges[0].UnreadCount != 2 {
		t.Fatalf("expected 2 unread events in badge count, got %+v", badges)
	}
}

// TestDeduplicationAcrossRetention verifies that duplicate events by (app_id, dedup_key)
// return the existing event and do not reset retention timer or trigger extra actions.
func TestDeduplicationAcrossRetention(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-core-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	svc, err := New(ctx, Options{DataDir: tmpDir})
	if err != nil {
		t.Fatalf("failed to create core service: %v", err)
	}
	defer svc.Close()

	evt1, err := svc.Ingest(ctx, model.Event{AppID: "linear", Source: model.Source{Platform: "linear", Verified: true}, Type: "issue_created",
		DedupKey: "issue_lin_99",
		Summary:  model.Summary{Title: "Bug 99", Body: "Fix alignment"}})
	if err != nil {
		t.Fatalf("failed to ingest first event: %v", err)
	}

	time.Sleep(10 * time.Millisecond)

	// Ingest identical dedup key
	evt2, err := svc.Ingest(ctx, model.Event{AppID: "linear", Source: model.Source{Platform: "linear", Verified: true}, Type: "issue_created",
		DedupKey: "issue_lin_99",
		Summary:  model.Summary{Title: "Bug 99", Body: "Fix alignment (retry)"}})
	if err != nil {
		t.Fatalf("failed to ingest duplicate event: %v", err)
	}

	if evt2.ID != evt1.ID {
		t.Fatalf("expected duplicate event ID %q, got %q", evt1.ID, evt2.ID)
	}
	if !evt2.ReceivedAt.Equal(evt1.ReceivedAt) {
		t.Fatalf("expected received_at to be unchanged on duplicate")
	}
}

// TestPersistentTriggerLifecycle verifies that when a new-session subscription
// matches: 1. a trigger is created and resolved to started, 2. RegisterSession with
// trigger_id atomically associates the session and its event state, and 3. an
// identical event never fires a second trigger for the same subscription.
func TestPersistentTriggerLifecycle(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-core-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	runtimes := newRuntimeStub()

	svc, err := New(ctx, Options{
		DataDir:  tmpDir,
		Runtimes: runtimes,
	})
	if err != nil {
		t.Fatalf("failed to create core service: %v", err)
	}
	defer svc.Close()

	// 1. Setup Agent with settings
	agentID := "agent_coder"
	err = svc.PutAgent(ctx, model.Subscriber{ID: agentID, Title: "Coder Agent"}, model.AgentSettings{
		Harness:   "omp",
		Workspace: "/test/workspace",
		Args:      []string{"--model", "sonnet"},
	})
	if err != nil {
		t.Fatalf("failed to put agent: %v", err)
	}

	// 2. Subscribe with a filter matching action = "reopen".
	subscription := subscribeNewSession(t, svc, agentID, model.Subscription{
		App: "github",
		Filters: []model.Condition{
			{Path: "data.action", Op: "eq", Value: json.RawMessage(`"reopen"`)},
		},
		NewSessionSetup: &model.NewSessionSetup{Instruction: "Please investigate reopened PR"},
	})

	// The runtime creates a native session; that session registers itself with the
	// trigger id, which is the only thing that resolves the trigger to started.
	runtimes.createCb = registerOnTrigger(t, svc, "sess_omp_1")

	// 3. Ingest matching event
	evt, err := svc.Ingest(ctx, model.Event{AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "pull_request",
		Summary: model.Summary{Title: "PR #10 Reopened", Body: "Reopened by user"},
		Data:    json.RawMessage(`{"action":"reopen"}`)})
	if err != nil {
		t.Fatalf("failed to ingest matching event: %v", err)
	}

	// Wait briefly for goroutine launch completion
	time.Sleep(100 * time.Millisecond)

	// 4. Verify trigger record in DB
	trgs, err := svc.Triggers(ctx, agentID)
	if err != nil || len(trgs) != 1 {
		t.Fatalf("expected 1 trigger, got %d (err: %v)", len(trgs), err)
	}
	if trgs[0].Status != "started" {
		t.Fatalf("expected trigger status 'started', got %q (error: %s)", trgs[0].Status, trgs[0].Error)
	}
	if trgs[0].SessionID != "sess_omp_1" {
		t.Fatalf("expected trigger session_id 'sess_omp_1', got %q", trgs[0].SessionID)
	}
	if trgs[0].SubscriptionID != subscription.ID {
		t.Fatalf("expected trigger to identify subscription %q, got %q", subscription.ID, trgs[0].SubscriptionID)
	}
	// The launch configuration is the snapshot frozen at subscription creation, not a
	// live read of the owner's current Agent settings.
	if trgs[0].Settings.Harness != "omp" || trgs[0].Settings.Workspace != "/test/workspace" || len(trgs[0].Settings.Args) != 2 {
		t.Fatalf("expected the frozen launch snapshot, got %+v", trgs[0].Settings)
	}

	// 5. Verify that new session already has unread event state associated
	badges, err := svc.Apps(ctx, "sess_omp_1")
	if err != nil || len(badges) == 0 || badges[0].UnreadCount != 1 {
		t.Fatalf("expected spawned session to have unread count 1, got %+v", badges)
	}

	// 6. Ingest the same event again: idempotency is per event and subscription.
	requests := runtimes.creationRequests()
	if len(requests) != 1 {
		t.Fatalf("expected exactly one runtime creation request, got %d", len(requests))
	}
	if requests[0].Runtime != testRuntimeID || requests[0].TriggerID != trgs[0].ID {
		t.Fatalf("expected the frozen runtime target and trigger id on the creation request, got %+v", requests[0])
	}
	if requests[0].Harness != "omp" || requests[0].Workspace != "/test/workspace" || len(requests[0].Args) != 2 {
		t.Fatalf("expected the frozen launch snapshot on the creation request, got %+v", requests[0])
	}
	if specs := svc.Runtimes(); len(specs) != 1 || specs[0].ID != testRuntimeID || !specs[0].Enabled {
		t.Fatalf("expected the registered runtime target to be discoverable, got %+v", specs)
	}

	_, _ = svc.Ingest(ctx, evt)
	time.Sleep(50 * time.Millisecond)

	if after := len(runtimes.creationRequests()); after != len(requests) {
		t.Fatalf("expected no duplicate launch for the same event and subscription, was %d now %d", len(requests), after)
	}
}

// TestTriggerFailureVisibility verifies that when the runtime refuses a creation
// request:
// 1. The refusal is recorded on the trigger record.
// 2. Status is 'failed'.
// 3. Original event is preserved and the failure is visible.
func TestTriggerFailureVisibility(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-core-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	runtimes := newRuntimeStub()
	runtimes.createCb = func(req model.RuntimeCreateRequest) (model.RuntimeCreateResult, error) {
		return model.RuntimeCreateResult{}, errors.New("herdr runtime unreachable")
	}

	svc, err := New(ctx, Options{
		DataDir:  tmpDir,
		Runtimes: runtimes,
	})
	if err != nil {
		t.Fatalf("failed to create core service: %v", err)
	}
	defer svc.Close()

	agentID := "agent_fail_test"
	_ = svc.PutAgent(ctx, model.Subscriber{ID: agentID, Title: "Agent"}, model.AgentSettings{Harness: "omp", Workspace: "/tmp/fail-ws"})
	subscribeNewSession(t, svc, agentID, model.Subscription{App: "github"})

	evt, err := svc.Ingest(ctx, model.Event{AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "ci",
		Summary: model.Summary{Title: "Build Fail", Body: "Logs"}})
	if err != nil {
		t.Fatalf("failed to ingest: %v", err)
	}

	time.Sleep(100 * time.Millisecond)

	trgs, err := svc.Triggers(ctx, agentID)
	if err != nil || len(trgs) != 1 {
		t.Fatalf("expected 1 trigger record, got %d", len(trgs))
	}
	if trgs[0].Status != "failed" {
		t.Fatalf("expected trigger status 'failed', got %q", trgs[0].Status)
	}
	if trgs[0].Error != "herdr runtime unreachable" {
		t.Fatalf("expected the refusal recorded, got %q", trgs[0].Error)
	}

	// The refusal resolved the trigger without a session: a creation request that
	// nobody answered is never retried and never replaced by a local session.
	if n := len(runtimes.creationRequests()); n != 1 {
		t.Fatalf("expected exactly one creation attempt for the refused launch, got %d", n)
	}
	if trgs[0].SessionID != "" {
		t.Fatalf("expected no session bound to a refused launch, got %q", trgs[0].SessionID)
	}

	// Verify original event is preserved
	detail, err := svc.Detail(ctx, agentID, evt.ID, false)
	if err != nil || detail.Event.ID != evt.ID {
		t.Fatalf("expected original event preserved and accessible in detail")
	}
}

// TestDisconnectVsEndSession verifies that disconnect retains all subscriptions and states,
// while EndSession marks ended and removes temporary subscriptions.
func TestDisconnectVsEndSession(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-core-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	svc, err := New(ctx, Options{DataDir: tmpDir})
	if err != nil {
		t.Fatalf("failed to create service: %v", err)
	}
	defer svc.Close()

	sess, _ := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_disc", Title: "Disc Session"})
	subscribeInSession(t, svc, sess.ID, model.Subscription{App: "github", EnableNotify: true})

	// Reconnect preserves session and subscriptions
	sessReconnected, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_disc", Title: "Disc Session"})
	if err != nil {
		t.Fatalf("failed to reconnect session: %v", err)
	}
	subs, _ := svc.Subscriptions(ctx, sessReconnected.ID)
	if len(subs) != 1 {
		t.Fatalf("expected subscription preserved across reconnect, got %d", len(subs))
	}

	// Explicit EndSession
	err = svc.EndSession(ctx, sess.ID)
	if err != nil {
		t.Fatalf("failed to end session: %v", err)
	}

	// Calling EndSession again returns ErrAlreadyEnded
	errAgain := svc.EndSession(ctx, sess.ID)
	if !errors.Is(errAgain, ErrAlreadyEnded) {
		t.Fatalf("expected ErrAlreadyEnded, got %v", errAgain)
	}

	// Temporary subscriptions removed
	subsAfter, _ := svc.Subscriptions(ctx, sess.ID)
	if len(subsAfter) != 0 {
		t.Fatalf("expected subscriptions cleaned on end, got %d", len(subsAfter))
	}
}

// TestRestartRecovery verifies that after closing the core Service and reopening
// with the same DataDir, all subscribers, subscriptions, events, and states are restored.
func TestRestartRecovery(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-core-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	runtimes := newRuntimeStub()

	// 1. Initial service run
	svc1, err := New(ctx, Options{DataDir: tmpDir, Runtimes: runtimes})
	if err != nil {
		t.Fatalf("failed to start svc1: %v", err)
	}

	agentID := "agent_recover"
	_ = svc1.PutAgent(ctx, model.Subscriber{ID: agentID, Title: "Recover Agent"}, model.AgentSettings{Harness: "omp", Workspace: "/tmp/recover-ws"})
	sub := subscribeNewSession(t, svc1, agentID, model.Subscription{App: "github"})
	sess, _ := svc1.RegisterSession(ctx, model.Subscriber{ID: "sess_recover", Title: "Recover Session"})
	subscribeInSession(t, svc1, sess.ID, model.Subscription{App: "github", EnableNotify: true})

	evt, _ := svc1.Ingest(ctx, model.Event{AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "issue",
		Summary: model.Summary{Title: "Issue 1", Body: "Text"}})

	_ = svc1.Close()

	// 2. Reopen service on same DataDir
	svc2, err := New(ctx, Options{DataDir: tmpDir, Runtimes: runtimes})
	if err != nil {
		t.Fatalf("failed to start svc2: %v", err)
	}
	defer svc2.Close()

	// Verify subscribers recovered
	subs, err := svc2.Subscribers(ctx)
	if err != nil || len(subs) < 2 {
		t.Fatalf("expected at least 2 subscribers recovered, got %d", len(subs))
	}

	// Verify the durable subscription recovered with its revision history.
	recovered, err := svc2.Subscriptions(ctx, agentID)
	if err != nil || len(recovered) != 1 || recovered[0].ID != sub.ID {
		t.Fatalf("expected the subscription recovered, got %+v (err %v)", recovered, err)
	}
	if recovered[0].Mode != model.SubscriptionModeNewSession || recovered[0].NewSessionSetup == nil {
		t.Fatalf("expected the recovered new-session record, got %+v", recovered[0])
	}

	// Verify event and detail recovered
	detail, err := svc2.Detail(ctx, sess.ID, evt.ID, false)
	if err != nil || detail.Event.ID != evt.ID {
		t.Fatalf("expected event detail recovered")
	}

	// Verify badge count recovered
	badges, err := svc2.Apps(ctx, sess.ID)
	if err != nil || len(badges) == 0 || badges[0].UnreadCount != 1 {
		t.Fatalf("expected badge count recovered as 1, got %+v", badges)
	}
}

type mockCatalog struct {
	apps        []model.App
	validateErr error
	dispatchErr map[string]error
	mu          sync.Mutex
	dispatched  []model.BehaviorEvent
}

func (m *mockCatalog) Apps() []model.App { return m.apps }
func (m *mockCatalog) Validate(appID string, conditions []model.Condition) error {
	return m.validateErr
}
func (m *mockCatalog) Normalize(appID string, event model.Event) (model.Event, error) {
	return event, nil
}
func (m *mockCatalog) RecognizeInbound(ctx context.Context, headers map[string]string, body []byte) (*model.Event, model.InboundFailure) {
	return nil, model.InboundFailure{Reason: "no_plugin_claimed"}
}
func (m *mockCatalog) Dispatch(ctx context.Context, be model.BehaviorEvent) error {
	m.mu.Lock()
	m.dispatched = append(m.dispatched, be)
	m.mu.Unlock()
	for _, id := range be.BehaviorIDs {
		if m.dispatchErr != nil {
			if err, ok := m.dispatchErr[id]; ok {
				return err
			}
		}
	}
	return nil
}

func (m *mockCatalog) dispatchedCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.dispatched)
}

// TestCatalogValidation verifies the unified create path strictly enforces
// Catalog.Validate schema rules, never swallowing validation errors.
func TestCatalogValidation(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-core-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	runtimes := newRuntimeStub()
	cat := &mockCatalog{
		validateErr: errors.New("schema validation error: unknown field 'data.invalid'"),
	}

	svc, err := New(ctx, Options{
		DataDir:  tmpDir,
		Catalog:  cat,
		Runtimes: runtimes,
	})
	if err != nil {
		t.Fatalf("failed to create core service: %v", err)
	}
	defer svc.Close()

	agentID := "agent_1"
	if err := svc.PutAgent(ctx, model.Subscriber{ID: agentID, Title: "Agent"}, model.AgentSettings{Runtime: testRuntimeID, Harness: "omp", Workspace: "/tmp/validate-ws"}); err != nil {
		t.Fatalf("failed to put agent: %v", err)
	}
	invalid := []model.Condition{{Path: "data.invalid", Op: "eq", Value: json.RawMessage(`"test"`)}}

	// 1. A durable subscription with invalid filters is rejected by Catalog.Validate.
	if _, err = svc.CreateSubscription(ctx, model.Subscription{
		Mode:            model.SubscriptionModeNewSession,
		OwnerID:         agentID,
		App:             "github",
		Enabled:         true,
		Filters:         invalid,
		NewSessionSetup: &model.NewSessionSetup{Instruction: "handle"},
	}); err == nil || err.Error() != "schema validation error: unknown field 'data.invalid'" {
		t.Fatalf("expected validation error from a new-session subscription, got %v", err)
	}

	// 2. An in-session subscription with invalid filters is rejected the same way.
	sess, _ := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_v", Title: "Session"})
	if _, err = svc.CreateSubscription(ctx, model.Subscription{
		Mode:               model.SubscriptionModeInSession,
		CreatedBySessionID: sess.ID,
		App:                "github",
		Enabled:            true,
		Filters:            invalid,
	}); err == nil || err.Error() != "schema validation error: unknown field 'data.invalid'" {
		t.Fatalf("expected validation error from an in-session subscription, got %v", err)
	}

	// 3. Clear validateErr: both modes now succeed.
	cat.validateErr = nil
	valid := []model.Condition{{Path: "data.action", Op: "eq", Value: json.RawMessage(`"opened"`)}}
	if _, err = svc.CreateSubscription(ctx, model.Subscription{
		Mode:            model.SubscriptionModeNewSession,
		OwnerID:         agentID,
		App:             "github",
		Enabled:         true,
		Filters:         valid,
		NewSessionSetup: &model.NewSessionSetup{Instruction: "handle"},
	}); err != nil {
		t.Fatalf("expected a durable subscription to succeed after validation passes, got %v", err)
	}
	if _, err = svc.CreateSubscription(ctx, model.Subscription{
		Mode:               model.SubscriptionModeInSession,
		CreatedBySessionID: sess.ID,
		App:                "github",
		Enabled:            true,
		Filters:            valid,
	}); err != nil {
		t.Fatalf("expected an in-session subscription to succeed after validation passes, got %v", err)
	}
}

// TestConditionPathEnvelope verifies that condition paths match against the full
// Event envelope (such as 'type' or 'data.action') with no root fallback.
func TestConditionPathEnvelope(t *testing.T) {
	evt := model.Event{AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "pull_request",
		Data: json.RawMessage(`{"action":"opened","number":101}`)}

	// Matching top-level envelope field 'type'
	matched, err := MatchesConditions(evt, []model.Condition{
		{Path: "type", Op: "eq", Value: json.RawMessage(`"pull_request"`)},
	})
	if err != nil || !matched {
		t.Fatalf("expected condition on 'type' to match, matched=%v err=%v", matched, err)
	}

	// Matching nested field 'data.action'
	matched, err = MatchesConditions(evt, []model.Condition{
		{Path: "data.action", Op: "eq", Value: json.RawMessage(`"opened"`)},
	})
	if err != nil || !matched {
		t.Fatalf("expected condition on 'data.action' to match, matched=%v err=%v", matched, err)
	}

	// Path 'action' (without data. prefix) should NOT match because there is no root fallback
	matched, err = MatchesConditions(evt, []model.Condition{
		{Path: "action", Op: "eq", Value: json.RawMessage(`"opened"`)},
	})
	if err != nil || matched {
		t.Fatalf("expected condition on 'action' without data. prefix to fail, matched=%v", matched)
	}
}

// TestCheckpointGapRecovery verifies that a message which reached JetStream but
// was never indexed (simulated publish-before-index failure) is recovered on the
// next service start via the persistent stream_checkpoints cursor, without
// rescanning already-indexed history.
func TestCheckpointGapRecovery(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-core-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	svc1, err := New(ctx, Options{DataDir: tmpDir})
	if err != nil {
		t.Fatalf("failed to start svc1: %v", err)
	}

	// Publish one normal indexed event so the checkpoint advances past seq 1.
	if _, err := svc1.Ingest(ctx, model.Event{AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "issue",
		Summary: model.Summary{Title: "Indexed", Body: "ok"}}); err != nil {
		t.Fatalf("failed to ingest indexed event: %v", err)
	}

	// Simulate a publish that succeeded but whose indexing never happened.
	orphan := model.Event{ID: "evt_orphan_1", AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "issue",
		Summary:    model.Summary{Title: "Orphan", Body: "not indexed"},
		Data:       json.RawMessage(`{"action":"opened"}`),
		OccurredAt: time.Now().UTC(),
		ReceivedAt: time.Now().UTC()}
	rawBytes, err := json.Marshal(orphan)
	if err != nil {
		t.Fatalf("failed to marshal orphan: %v", err)
	}
	rawMsg := nats.NewMsg("amg.events.github.issue")
	rawMsg.Data = rawBytes
	if _, err := svc1.js.PublishMsg(rawMsg); err != nil {
		t.Fatalf("failed to publish orphan to jetstream: %v", err)
	}

	var orphanIndexed int
	if err := svc1.db.QueryRowContext(ctx, `SELECT count(*) FROM events WHERE id = ?`, "evt_orphan_1").Scan(&orphanIndexed); err != nil {
		t.Fatalf("failed to count orphan: %v", err)
	}
	if orphanIndexed != 0 {
		t.Fatalf("expected orphan to be unindexed before restart, got %d", orphanIndexed)
	}

	cpBefore, err := getCheckpoint(ctx, svc1.db)
	if err != nil {
		t.Fatalf("failed to read checkpoint: %v", err)
	}
	if cpBefore != 1 {
		t.Fatalf("expected checkpoint at 1 before orphan recovery, got %d", cpBefore)
	}

	if err := svc1.Close(); err != nil {
		t.Fatalf("failed to close svc1: %v", err)
	}

	svc2, err := New(ctx, Options{DataDir: tmpDir})
	if err != nil {
		t.Fatalf("failed to start svc2: %v", err)
	}
	defer svc2.Close()

	var recovered int
	if err := svc2.db.QueryRowContext(ctx, `SELECT count(*) FROM events WHERE id = ?`, "evt_orphan_1").Scan(&recovered); err != nil {
		t.Fatalf("failed to count recovered orphan: %v", err)
	}
	if recovered != 1 {
		t.Fatalf("expected orphan recovered exactly once, got %d", recovered)
	}

	cpAfter, err := getCheckpoint(ctx, svc2.db)
	if err != nil {
		t.Fatalf("failed to read checkpoint after recovery: %v", err)
	}
	if cpAfter != 2 {
		t.Fatalf("expected checkpoint advanced to 2 after recovery, got %d", cpAfter)
	}
}

// TestSubscriptionBoundaryNoBackfill verifies the event-time boundary: an event
// received before a subscription existed is never back-filled into it, while a
// client-supplied creation time can neither back-date nor pre-date that boundary,
// because the effective time is always the server clock.
func TestSubscriptionBoundaryNoBackfill(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-core-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	svc, err := New(ctx, Options{DataDir: tmpDir, Runtimes: newRuntimeStub()})
	if err != nil {
		t.Fatalf("failed to create core service: %v", err)
	}
	defer svc.Close()

	sess, _ := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_boundary", Title: "Boundary"})

	// The event arrives before any subscription exists: it is dispatched once, to
	// nobody, and is never re-delivered when a subscription appears later.
	if _, err := svc.Ingest(ctx, model.Event{AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "issue",
		Summary: model.Summary{Title: "Old Event", Body: "arrived before subscribe"}}); err != nil {
		t.Fatalf("failed to ingest: %v", err)
	}

	future := time.Now().UTC().Add(time.Hour)
	subscribeInSession(t, svc, sess.ID, model.Subscription{
		App:          "github",
		EnableNotify: true,
		CreatedAt:    future,
	})

	notifs, err := svc.Notifications(ctx, sess.ID)
	if err != nil {
		t.Fatalf("failed to list notifications: %v", err)
	}
	if len(notifs) != 0 {
		t.Fatalf("expected no notification for the pre-subscription event, got %d", len(notifs))
	}

	badges, err := svc.Apps(ctx, sess.ID)
	if err != nil {
		t.Fatalf("failed to list badges: %v", err)
	}
	for _, b := range badges {
		if b.App.ID == "github" && b.UnreadCount != 0 {
			t.Fatalf("expected github unread 0 for the pre-subscription event, got %d", b.UnreadCount)
		}
	}

	// The supplied creation time is recorded as a creation fact, never as the event
	// boundary: the server stamps the effective time, so the next event does match.
	if _, err := svc.Ingest(ctx, model.Event{AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "issue",
		Summary: model.Summary{Title: "New Event", Body: "arrived after subscribe"}}); err != nil {
		t.Fatalf("failed to ingest: %v", err)
	}
	notifs, err = svc.Notifications(ctx, sess.ID)
	if err != nil || len(notifs) != 1 {
		t.Fatalf("expected the post-subscription event to match despite a future creation time, got %d (err %v)", len(notifs), err)
	}

	// A subscription created after an already-indexed event never retro-triggers it.
	agentID := "agent_boundary"
	if err := svc.PutAgent(ctx, model.Subscriber{ID: agentID, Title: "Agent"}, model.AgentSettings{Harness: "omp", Workspace: "/tmp/boundary-ws"}); err != nil {
		t.Fatalf("failed to put agent: %v", err)
	}
	subscribeNewSession(t, svc, agentID, model.Subscription{App: "github"})

	trgs, err := svc.Triggers(ctx, agentID)
	if err != nil {
		t.Fatalf("failed to list triggers: %v", err)
	}
	if len(trgs) != 0 {
		t.Fatalf("expected no trigger for a rule created after the event, got %d", len(trgs))
	}
}

// TestSubscriptionEnabledTimeServerNow verifies the effective time of a
// subscription is server-stamped and that a client cannot back-date or pre-date it:
// a supplied creation time is a creation fact, never an enable boundary.
func TestSubscriptionEnabledTimeServerNow(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-core-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	svc, err := New(ctx, Options{DataDir: tmpDir, Runtimes: newRuntimeStub()})
	if err != nil {
		t.Fatalf("failed to create core service: %v", err)
	}
	defer svc.Close()

	agentID := "agent_time"
	if err := svc.PutAgent(ctx, model.Subscriber{ID: agentID, Title: "Agent"}, model.AgentSettings{Runtime: testRuntimeID, Harness: "omp", Workspace: "/tmp/time-ws"}); err != nil {
		t.Fatalf("failed to put agent: %v", err)
	}

	backdated := time.Now().UTC().Add(-48 * time.Hour)
	first := subscribeNewSession(t, svc, agentID, model.Subscription{
		App:             "github",
		CreatedAt:       backdated, // recorded as creation, never as the enable boundary
		NewSessionSetup: &model.NewSessionSetup{Instruction: "handle"},
	})
	if !first.CreatedAt.Equal(backdated) {
		t.Fatalf("expected the supplied creation time to be recorded, got %v", first.CreatedAt)
	}

	if _, err := svc.CreateSubscription(ctx, model.Subscription{
		ID:              "sub_future",
		Mode:            model.SubscriptionModeNewSession,
		OwnerID:         agentID,
		App:             "github",
		Enabled:         true,
		CreatedAt:       time.Now().UTC().Add(48 * time.Hour),
		NewSessionSetup: &model.NewSessionSetup{Instruction: "handle"},
	}); err != nil {
		t.Fatalf("failed to create the second subscription: %v", err)
	}

	now := time.Now().UTC()
	for _, id := range []string{first.ID, "sub_future"} {
		var enabledAt, effectiveAt time.Time
		if err := svc.db.QueryRowContext(ctx, `SELECT enabled_at FROM subscriptions WHERE id = ?`, id).Scan(&enabledAt); err != nil {
			t.Fatalf("failed to read enabled_at for %s: %v", id, err)
		}
		if err := svc.db.QueryRowContext(ctx, `SELECT effective_at FROM subscription_revisions WHERE subscription_id = ?`, id).Scan(&effectiveAt); err != nil {
			t.Fatalf("failed to read effective_at for %s: %v", id, err)
		}
		for name, at := range map[string]time.Time{"enabled_at": enabledAt, "effective_at": effectiveAt} {
			if diff := now.Sub(at); diff > time.Minute || diff < -time.Minute {
				t.Fatalf("%s for %s is not server-now (diff %v)", name, id, diff)
			}
		}
	}
}

// TestSubscriptionRevisionMatchesEventTime verifies an event is matched against the
// subscription revision that was effective when it arrived, not the latest filters.
func TestSubscriptionRevisionMatchesEventTime(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-core-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	runtimes := newRuntimeStub()
	svc1, err := New(ctx, Options{DataDir: tmpDir, Runtimes: runtimes})
	if err != nil {
		t.Fatalf("failed to start svc1: %v", err)
	}

	agentID := "agent_rev"
	if err := svc1.PutAgent(ctx, model.Subscriber{ID: agentID, Title: "Agent"}, model.AgentSettings{Harness: "omp", Workspace: "/tmp/rev-ws"}); err != nil {
		t.Fatalf("failed to put agent: %v", err)
	}
	// Revision 1 matches action=opened.
	sub := subscribeNewSession(t, svc1, agentID, model.Subscription{
		App:             "github",
		Filters:         []model.Condition{{Path: "data.action", Op: "eq", Value: json.RawMessage(`"opened"`)}},
		NewSessionSetup: &model.NewSessionSetup{Instruction: "handle"},
	})

	// Publish an orphan event (arrives while revision 1 is effective) that is not
	// indexed, so the next start recovers it.
	orphan := model.Event{ID: "evt_rev_1", AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "pull_request",
		Summary:    model.Summary{Title: "Opened PR", Body: "x"},
		Data:       json.RawMessage(`{"action":"opened"}`),
		OccurredAt: time.Now().UTC(),
		ReceivedAt: time.Now().UTC()}
	rawBytes, _ := json.Marshal(orphan)
	rawMsg := nats.NewMsg("amg.events.github.pull_request")
	rawMsg.Data = rawBytes
	if _, err := svc1.js.PublishMsg(rawMsg); err != nil {
		t.Fatalf("failed to publish orphan: %v", err)
	}

	// Revision 2 changes the filter to action=closed.
	if _, err := svc1.CreateSubscription(ctx, model.Subscription{
		ID:              sub.ID,
		Mode:            model.SubscriptionModeNewSession,
		OwnerID:         agentID,
		App:             "github",
		Enabled:         true,
		Filters:         []model.Condition{{Path: "data.action", Op: "eq", Value: json.RawMessage(`"closed"`)}},
		NewSessionSetup: &model.NewSessionSetup{Runtime: testRuntimeID, Instruction: "handle"},
	}); err != nil {
		t.Fatalf("failed to append a revision: %v", err)
	}

	if err := svc1.Close(); err != nil {
		t.Fatalf("failed to close svc1: %v", err)
	}

	svc2, err := New(ctx, Options{DataDir: tmpDir, Runtimes: runtimes})
	if err != nil {
		t.Fatalf("failed to start svc2: %v", err)
	}
	defer svc2.Close()

	// The event arrived while revision 1 (action=opened) was effective, so it must
	// have matched then even though the current revision is action=closed.
	trgs, err := svc2.Triggers(ctx, agentID)
	if err != nil {
		t.Fatalf("failed to list triggers: %v", err)
	}
	if len(trgs) != 1 {
		t.Fatalf("expected 1 trigger matched by the effective revision, got %d", len(trgs))
	}
	if trgs[0].Status != "pending" {
		t.Fatalf("expected recovery to record a non-executed 'pending' trigger, got %q", trgs[0].Status)
	}
}

// TestRecoveryDoesNotExecute verifies recovery completes local state without
// re-running historical side effects: no new Session and no behavior execution.
func TestRecoveryDoesNotExecute(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-core-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	runtimes := newRuntimeStub()
	cat := &mockCatalog{}

	svc1, err := New(ctx, Options{DataDir: tmpDir, Runtimes: runtimes, Catalog: cat})
	if err != nil {
		t.Fatalf("failed to start svc1: %v", err)
	}

	agentID := "agent_rec"
	if err := svc1.PutAgent(ctx, model.Subscriber{ID: agentID, Title: "Agent"}, model.AgentSettings{Harness: "omp", Workspace: "/tmp/rec-ws"}); err != nil {
		t.Fatalf("failed to put agent: %v", err)
	}
	subscribeNewSession(t, svc1, agentID, model.Subscription{App: "github"})
	sess, _ := svc1.RegisterSession(ctx, model.Subscriber{ID: "sess_rec", Title: "Session"})
	subscribeInSession(t, svc1, sess.ID, model.Subscription{
		App:          "github",
		EnableNotify: true,
		Behaviors:    []string{"forward"},
	})

	orphan := model.Event{ID: "evt_rec_1", AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "issue",
		Summary:    model.Summary{Title: "Orphan", Body: "x"},
		Data:       json.RawMessage(`{"action":"opened"}`),
		OccurredAt: time.Now().UTC(),
		ReceivedAt: time.Now().UTC()}
	rawBytes, _ := json.Marshal(orphan)
	rawMsg := nats.NewMsg("amg.events.github.issue")
	rawMsg.Data = rawBytes
	if _, err := svc1.js.PublishMsg(rawMsg); err != nil {
		t.Fatalf("failed to publish orphan: %v", err)
	}
	if err := svc1.Close(); err != nil {
		t.Fatalf("failed to close svc1: %v", err)
	}

	svc2, err := New(ctx, Options{DataDir: tmpDir, Runtimes: runtimes, Catalog: cat})
	if err != nil {
		t.Fatalf("failed to start svc2: %v", err)
	}
	defer svc2.Close()

	// Indexed locally, so it is readable.
	if _, err := svc2.Detail(ctx, sess.ID, "evt_rec_1", false); err != nil {
		t.Fatalf("expected recovered event readable: %v", err)
	}
	// But no historical side effects were re-run: recovery restores local state only,
	// so it never asks a runtime to create a session.
	if n := len(runtimes.creationRequests()); n != 0 {
		t.Fatalf("recovery must not create sessions through a runtime, got %d creation requests", n)
	}
	if n := cat.dispatchedCount(); n != 0 {
		t.Fatalf("recovery must not execute downstream behaviors, got %d dispatches", n)
	}
}

// TestBehaviorFailurePerBehaviorContinues verifies that each selected behavior is
// recorded independently and one failing behavior never stops the others.
func TestBehaviorFailurePerBehaviorContinues(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-core-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	cat := &mockCatalog{
		dispatchErr: map[string]error{"b_fail": errors.New("target refused connection")},
	}
	svc, err := New(ctx, Options{DataDir: tmpDir, Catalog: cat})
	if err != nil {
		t.Fatalf("failed to create core service: %v", err)
	}
	defer svc.Close()

	sess, _ := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_b", Title: "Session"})
	subscribeInSession(t, svc, sess.ID, model.Subscription{
		App:          "github",
		EnableNotify: true,
		Behaviors:    []string{"b_fail", "b_ok"},
	})

	if _, err := svc.Ingest(ctx, model.Event{AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "issue",
		Summary: model.Summary{Title: "T", Body: "B"}}); err != nil {
		t.Fatalf("failed to ingest: %v", err)
	}

	results, err := svc.BehaviorResults(ctx, sess.ID)
	if err != nil {
		t.Fatalf("failed to list behavior results: %v", err)
	}

	// Index by behavior id instead of pinning the total row count, so a row retained
	// for any other legitimate reason never invalidates this assertion.
	byID := map[string]BehaviorResult{}
	for _, r := range results {
		if r.SubscriberID != sess.ID {
			t.Fatalf("behavior result not attributed to subscriber: %+v", r)
		}
		byID[r.BehaviorID] = r
	}

	bFail, ok := byID["b_fail"]
	if !ok {
		t.Fatalf("missing result for selected behavior b_fail")
	}
	if bFail.Status != BehaviorFailed {
		t.Fatalf("expected b_fail status failed, got %q", bFail.Status)
	}
	if bFail.Error == "" {
		t.Fatalf("expected b_fail error recorded")
	}

	bOK, ok := byID["b_ok"]
	if !ok {
		t.Fatalf("missing result for selected behavior b_ok: a failing behavior must not stop the others")
	}
	if bOK.Status != BehaviorSucceeded {
		t.Fatalf("expected b_ok status succeeded, got %q", bOK.Status)
	}

	// Both selected behaviors were attempted despite one failing.
	if n := cat.dispatchedCount(); n != 2 {
		t.Fatalf("expected both behaviors attempted, got %d dispatches", n)
	}

	badges, err := svc.Apps(ctx, sess.ID)
	if err != nil {
		t.Fatalf("failed to list badges: %v", err)
	}
	unread := 0
	for _, b := range badges {
		if b.App.ID == "github" {
			unread = b.UnreadCount
		}
	}
	if unread != 1 {
		t.Fatalf("expected the event to stay unread (badge 1) while its behaviors ran, got %d", unread)
	}

}

// TestDuplicateRetryCompletesIndexing verifies that re-sending an event whose
// earlier attempt published to JetStream but failed before indexing still ends up
// indexed (via the Duplicate pubAck path), with no lost state.
func TestDuplicateRetryCompletesIndexing(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-core-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	svc, err := New(ctx, Options{DataDir: tmpDir})
	if err != nil {
		t.Fatalf("failed to create core service: %v", err)
	}
	defer svc.Close()

	sess, _ := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_dup", Title: "Session"})
	subscribeInSession(t, svc, sess.ID, model.Subscription{App: "github", EnableNotify: true})

	// Simulate the earlier attempt: published to JetStream with the same dedup key
	// but never indexed in SQLite.
	orphan := model.Event{ID: "evt_dup_1", AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "issue",
		DedupKey:   "dup-key-1",
		Summary:    model.Summary{Title: "Dup", Body: "x"},
		Data:       json.RawMessage(`{}`),
		OccurredAt: time.Now().UTC(),
		ReceivedAt: time.Now().UTC()}
	rawBytes, _ := json.Marshal(orphan)
	rawMsg := nats.NewMsg("amg.events.github.issue")
	rawMsg.Data = rawBytes
	rawMsg.Header.Set("Nats-Msg-Id", "github:dup-key-1")
	if _, err := svc.js.PublishMsg(rawMsg); err != nil {
		t.Fatalf("failed to publish orphan: %v", err)
	}

	var indexed int
	if err := svc.db.QueryRowContext(ctx, `SELECT count(*) FROM events WHERE id = ?`, "evt_dup_1").Scan(&indexed); err != nil {
		t.Fatalf("failed to count: %v", err)
	}
	if indexed != 0 {
		t.Fatalf("expected orphan unindexed before retry")
	}

	// Retry with the same dedup key: JetStream reports Duplicate.
	retried, err := svc.Ingest(ctx, model.Event{AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "issue",
		DedupKey: "dup-key-1",
		Summary:  model.Summary{Title: "Dup", Body: "x"},
		Data:     json.RawMessage(`{}`)})
	if err != nil {
		t.Fatalf("retry ingest failed: %v", err)
	}
	if retried.ID != "evt_dup_1" {
		t.Fatalf("expected original event returned, got %q", retried.ID)
	}

	// The duplicate path must have completed indexing and distribution.
	if err := svc.db.QueryRowContext(ctx, `SELECT count(*) FROM events WHERE id = ?`, "evt_dup_1").Scan(&indexed); err != nil {
		t.Fatalf("failed to count after retry: %v", err)
	}
	if indexed != 1 {
		t.Fatalf("expected retry to complete indexing, got %d rows", indexed)
	}

	notifs, err := svc.Notifications(ctx, sess.ID)
	if err != nil || len(notifs) != 1 {
		t.Fatalf("expected 1 notification after completed admission, got %d (err %v)", len(notifs), err)
	}
}

// TestSubscriptionUnchangedConfigKeepsEffectiveTime verifies that re-submitting an
// identical configuration (as a restart or a configuration re-sync may do) neither
// appends a revision nor resets the effective time, while a real change does.
func TestSubscriptionUnchangedConfigKeepsEffectiveTime(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-core-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	svc, err := New(ctx, Options{DataDir: tmpDir, Runtimes: newRuntimeStub()})
	if err != nil {
		t.Fatalf("failed to create core service: %v", err)
	}
	defer svc.Close()

	agentID := "agent_idem"
	if err := svc.PutAgent(ctx, model.Subscriber{ID: agentID, Title: "Agent"}, model.AgentSettings{Runtime: testRuntimeID, Harness: "omp", Workspace: "/tmp/idem-ws"}); err != nil {
		t.Fatalf("failed to put agent: %v", err)
	}
	filters := []model.Condition{{Path: "data.action", Op: "eq", Value: json.RawMessage(`"opened"`)}}
	sub := subscribeNewSession(t, svc, agentID, model.Subscription{
		App:             "github",
		Filters:         filters,
		NewSessionSetup: &model.NewSessionSetup{Instruction: "handle opened"},
	})

	var rev1 int
	if err := svc.db.QueryRowContext(ctx, `SELECT revision FROM subscriptions WHERE id = ?`, sub.ID).Scan(&rev1); err != nil {
		t.Fatalf("failed to read revision: %v", err)
	}
	var effectiveAt1 time.Time
	if err := svc.db.QueryRowContext(ctx, `SELECT effective_at FROM subscription_revisions WHERE subscription_id = ?`, sub.ID).Scan(&effectiveAt1); err != nil {
		t.Fatalf("failed to read effective_at: %v", err)
	}

	time.Sleep(20 * time.Millisecond)

	again, err := svc.CreateSubscription(ctx, model.Subscription{
		ID:              sub.ID,
		Mode:            model.SubscriptionModeNewSession,
		OwnerID:         agentID,
		App:             "github",
		Enabled:         true,
		Filters:         filters,
		NewSessionSetup: &model.NewSessionSetup{Instruction: "handle opened"},
	})
	if err != nil {
		t.Fatalf("failed to re-submit an identical configuration: %v", err)
	}
	if !again.CreatedAt.Equal(sub.CreatedAt) {
		t.Fatalf("unchanged configuration must preserve created_at: %v -> %v", sub.CreatedAt, again.CreatedAt)
	}

	var rev2, revCount int
	if err := svc.db.QueryRowContext(ctx, `SELECT revision FROM subscriptions WHERE id = ?`, sub.ID).Scan(&rev2); err != nil {
		t.Fatalf("failed to read revision: %v", err)
	}
	if err := svc.db.QueryRowContext(ctx, `SELECT count(*) FROM subscription_revisions WHERE subscription_id = ?`, sub.ID).Scan(&revCount); err != nil {
		t.Fatalf("failed to count revisions: %v", err)
	}
	if rev2 != rev1 || revCount != 1 {
		t.Fatalf("unchanged configuration must not append a revision: rev %d->%d count %d", rev1, rev2, revCount)
	}
	var effectiveAt2 time.Time
	if err := svc.db.QueryRowContext(ctx, `SELECT effective_at FROM subscription_revisions WHERE subscription_id = ?`, sub.ID).Scan(&effectiveAt2); err != nil {
		t.Fatalf("failed to re-read effective_at: %v", err)
	}
	if !effectiveAt2.Equal(effectiveAt1) {
		t.Fatalf("unchanged configuration must preserve the effective time: %v -> %v", effectiveAt1, effectiveAt2)
	}

	if _, err := svc.CreateSubscription(ctx, model.Subscription{
		ID:              sub.ID,
		Mode:            model.SubscriptionModeNewSession,
		OwnerID:         agentID,
		App:             "github",
		Enabled:         true,
		Filters:         []model.Condition{{Path: "data.action", Op: "eq", Value: json.RawMessage(`"closed"`)}},
		NewSessionSetup: &model.NewSessionSetup{Instruction: "handle opened"},
	}); err != nil {
		t.Fatalf("failed to change the configuration: %v", err)
	}
	if err := svc.db.QueryRowContext(ctx, `SELECT count(*) FROM subscription_revisions WHERE subscription_id = ?`, sub.ID).Scan(&revCount); err != nil {
		t.Fatalf("failed to count revisions: %v", err)
	}
	if revCount != 2 {
		t.Fatalf("expected exactly 2 revisions after a real change, got %d", revCount)
	}
}

// TestLegacySubscriptionStorageMigration verifies a database written before the
// unified protocol is rewritten in place: the legacy subscription tables become the
// one canonical store, ids, owners, enabled state, creation/effective times and
// revision numbers survive, the new-session launch setup is frozen from the owner's
// settings at migration time, triggers keep pointing at their subscription, and no
// historical event, trigger or launch is replayed. The rewrite is idempotent, so a
// restart changes nothing.
func TestLegacySubscriptionStorageMigration(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-core-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	createdAt := time.Now().UTC().Add(-2 * time.Hour).Truncate(time.Second)
	enabledAt := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	eventAt := createdAt.Add(30 * time.Minute)

	legacy, err := sql.Open("sqlite", filepath.Join(tmpDir, "amg.db"))
	if err != nil {
		t.Fatalf("failed to open legacy db: %v", err)
	}
	// The legacy shape: an in-session subscription owned by a session, a persistent
	// rule owned by an Agent subscriber, persistent_rules written before the revision
	// pointer existed (no rule_revisions table and no revision column), and triggers
	// written before the notify pointer existed.
	legacyDDL := `
		CREATE TABLE subscribers (
			id TEXT PRIMARY KEY,
			kind TEXT NOT NULL,
			title TEXT NOT NULL,
			harness TEXT NOT NULL,
			workspace TEXT NOT NULL,
			status TEXT NOT NULL,
			connected INTEGER NOT NULL DEFAULT 1,
			created_at TIMESTAMP NOT NULL,
			settings_json TEXT,
			trigger_id TEXT
		);
		CREATE TABLE subscriptions (
			id TEXT PRIMARY KEY,
			session_id TEXT NOT NULL,
			app_id TEXT NOT NULL,
			channel TEXT,
			conditions_json TEXT NOT NULL,
			notify INTEGER NOT NULL DEFAULT 0,
			behaviors_json TEXT,
			created_at TIMESTAMP NOT NULL
		);
		CREATE TABLE persistent_rules (
			id TEXT PRIMARY KEY,
			agent_id TEXT NOT NULL,
			app_id TEXT NOT NULL,
			conditions_json TEXT NOT NULL,
			instruction TEXT NOT NULL,
			enabled INTEGER NOT NULL DEFAULT 1,
			created_at TIMESTAMP NOT NULL,
			enabled_at TIMESTAMP NOT NULL
		);
		CREATE TABLE triggers (
			id TEXT PRIMARY KEY,
			event_id TEXT NOT NULL,
			rule_id TEXT NOT NULL,
			agent_id TEXT NOT NULL,
			settings_json TEXT NOT NULL,
			summary_json TEXT NOT NULL,
			instruction TEXT NOT NULL,
			status TEXT NOT NULL,
			session_id TEXT,
			error TEXT,
			created_at TIMESTAMP NOT NULL
		);
		CREATE TABLE events (
			seq INTEGER PRIMARY KEY AUTOINCREMENT,
			js_seq INTEGER NOT NULL,
			id TEXT UNIQUE NOT NULL,
			app_id TEXT NOT NULL,
			type TEXT NOT NULL,
			channel TEXT,
			dedup_key TEXT,
			merge_key TEXT,
			occurred_at TIMESTAMP NOT NULL,
			received_at TIMESTAMP NOT NULL,
			summary_json TEXT NOT NULL,
			source_json TEXT NOT NULL
		);
		CREATE TABLE event_states (
			subscriber_id TEXT NOT NULL,
			event_id TEXT NOT NULL,
			seen INTEGER NOT NULL DEFAULT 0,
			badge_cleared INTEGER NOT NULL DEFAULT 0,
			notification_cleared INTEGER NOT NULL DEFAULT 0,
			notification_replaced INTEGER NOT NULL DEFAULT 0,
			notify INTEGER NOT NULL DEFAULT 0,
			PRIMARY KEY (subscriber_id, event_id)
		);
		CREATE TABLE notifications (
			id TEXT PRIMARY KEY,
			subscriber_id TEXT NOT NULL,
			event_id TEXT NOT NULL,
			app_id TEXT NOT NULL,
			summary_json TEXT NOT NULL,
			received_at TIMESTAMP NOT NULL,
			merge_key TEXT
		);
		CREATE TABLE stream_checkpoints (
			stream_name TEXT PRIMARY KEY,
			last_processed_seq INTEGER NOT NULL,
			updated_at TIMESTAMP NOT NULL
		);
	`
	if _, err := legacy.Exec(legacyDDL); err != nil {
		t.Fatalf("failed to create legacy schema: %v", err)
	}
	if _, err := legacy.Exec(`
		INSERT INTO subscribers (id, kind, title, harness, workspace, status, connected, created_at, settings_json, trigger_id)
		VALUES
			('legacy-receiver', 'session', 'Legacy Session', 'verify', '/tmp/legacy-ws', 'active', 1, ?, NULL, NULL),
			('legacy-owner', 'agent', 'Legacy Agent', 'omp', '/tmp/legacy-ws', 'active', 1, ?, ?, NULL)
	`, createdAt, createdAt, `{"harness":"omp","workspace":"/tmp/legacy-ws","args":["--model","sonnet"]}`); err != nil {
		t.Fatalf("failed to seed legacy subscribers: %v", err)
	}
	if _, err := legacy.Exec(`
		INSERT INTO subscriptions (id, session_id, app_id, channel, conditions_json, notify, behaviors_json, created_at)
		VALUES ('sub_legacy_ephemeral', 'legacy-receiver', 'agent_message', 'verify.migration', '[]', 1, NULL, ?)
	`, createdAt); err != nil {
		t.Fatalf("failed to seed legacy subscription: %v", err)
	}
	if _, err := legacy.Exec(`
		INSERT INTO persistent_rules (id, agent_id, app_id, conditions_json, instruction, enabled, created_at, enabled_at)
		VALUES ('legacy-rule', 'legacy-owner', 'github', ?, 'handle legacy', 1, ?, ?)
	`, `[{"path":"data.action","op":"eq","value":"reopened"}]`, createdAt, enabledAt); err != nil {
		t.Fatalf("failed to seed legacy rule: %v", err)
	}
	if _, err := legacy.Exec(`
		INSERT INTO events (seq, js_seq, id, app_id, type, channel, dedup_key, merge_key, occurred_at, received_at, summary_json, source_json)
		VALUES (1, 1, 'evt_legacy_1', 'agent_message', 'message', 'verify.migration', 'legacy-dedup', '', ?, ?, ?, '{"platform":"agent","verified":true}')
	`, eventAt, eventAt, `{"title":"Legacy","body":"kept"}`); err != nil {
		t.Fatalf("failed to seed legacy event: %v", err)
	}
	if _, err := legacy.Exec(`
		INSERT INTO event_states (subscriber_id, event_id, seen, badge_cleared, notification_cleared, notification_replaced, notify)
		VALUES ('legacy-receiver', 'evt_legacy_1', 0, 0, 0, 0, 1)
	`); err != nil {
		t.Fatalf("failed to seed legacy event state: %v", err)
	}
	if _, err := legacy.Exec(`
		INSERT INTO notifications (id, subscriber_id, event_id, app_id, summary_json, received_at, merge_key)
		VALUES ('notif_legacy', 'legacy-receiver', 'evt_legacy_1', 'agent_message', '{"title":"Legacy","body":"kept"}', ?, '')
	`, eventAt); err != nil {
		t.Fatalf("failed to seed legacy notification: %v", err)
	}
	if _, err := legacy.Exec(`
		INSERT INTO triggers (id, event_id, rule_id, agent_id, settings_json, summary_json, instruction, status, session_id, error, created_at)
		VALUES ('trg_legacy', 'evt_legacy_1', 'legacy-rule', 'legacy-owner', '{"harness":"missing-harness","workspace":"/tmp/legacy-ws","args":[]}',
			'{"title":"Legacy","body":"kept"}', 'handle legacy', 'failed', NULL, 'unrecognized harness "missing-harness"', ?)
	`, eventAt); err != nil {
		t.Fatalf("failed to seed legacy trigger: %v", err)
	}
	if _, err := legacy.Exec(`
		INSERT INTO stream_checkpoints (stream_name, last_processed_seq, updated_at)
		VALUES ('AMG_EVENTS', 1, ?)
	`, eventAt); err != nil {
		t.Fatalf("failed to seed legacy checkpoint: %v", err)
	}
	if err := legacy.Close(); err != nil {
		t.Fatalf("failed to close legacy db: %v", err)
	}

	ctx := context.Background()
	svc, err := New(ctx, Options{DataDir: tmpDir})
	if err != nil {
		t.Fatalf("failed to start service on legacy data: %v", err)
	}

	// The legacy in-session subscription becomes an in-session record owned by its
	// session, with its channel, notify flag and creation time intact. Its channel
	// was a named agent_message broadcast, which has no producer after the FAC-23
	// cutover: the row and its snapshot are kept, and a disabled revision effective
	// now records that it can never match again.
	ephemeral, err := svc.Subscriptions(ctx, "legacy-receiver")
	if err != nil || len(ephemeral) != 1 {
		t.Fatalf("expected the legacy in-session subscription to survive, got %+v (err %v)", ephemeral, err)
	}
	if ephemeral[0].ID != "sub_legacy_ephemeral" || ephemeral[0].Mode != model.SubscriptionModeInSession {
		t.Fatalf("expected the migrated in-session record, got %+v", ephemeral[0])
	}
	if ephemeral[0].App != "agent_message" || ephemeral[0].Channel != "verify.migration" || !ephemeral[0].EnableNotify {
		t.Fatalf("expected app, channel and notify preserved, got %+v", ephemeral[0])
	}
	if ephemeral[0].Enabled {
		t.Fatalf("expected the retired-channel rule to be disabled, got %+v", ephemeral[0])
	}
	if !ephemeral[0].CreatedAt.Equal(createdAt) {
		t.Fatalf("expected created_at preserved: %v -> %v", createdAt, ephemeral[0].CreatedAt)
	}
	var retiredRevisions int
	if err := svc.db.QueryRowContext(ctx, `SELECT count(*) FROM subscription_revisions WHERE subscription_id = ?`, "sub_legacy_ephemeral").Scan(&retiredRevisions); err != nil {
		t.Fatalf("failed to count retired rule revisions: %v", err)
	}
	if retiredRevisions != 2 {
		t.Fatalf("expected the original snapshot plus one disabled revision, got %d", retiredRevisions)
	}

	// The legacy rule becomes a new-session record owned by the same Agent identity.
	rules, err := svc.Subscriptions(ctx, "legacy-owner")
	if err != nil || len(rules) != 1 {
		t.Fatalf("expected the legacy rule to survive as a subscription, got %+v (err %v)", rules, err)
	}
	migrated := rules[0]
	if migrated.ID != "legacy-rule" || migrated.Mode != model.SubscriptionModeNewSession {
		t.Fatalf("expected the same id as a new-session record, got %+v", migrated)
	}
	if !migrated.Enabled || migrated.App != "github" || migrated.NewSessionSetup == nil || migrated.NewSessionSetup.Instruction != "handle legacy" {
		t.Fatalf("expected enabled state, app and instruction preserved, got %+v", migrated)
	}
	if len(migrated.Filters) != 1 || migrated.Filters[0].Path != "data.action" {
		t.Fatalf("expected filters preserved, got %+v", migrated.Filters)
	}
	if !migrated.CreatedAt.Equal(createdAt) {
		t.Fatalf("expected created_at preserved: %v -> %v", createdAt, migrated.CreatedAt)
	}

	// Exactly one revision, effective at the rule's own enable boundary, carrying the
	// launch setup frozen from the owner's settings at migration time.
	var revCount int
	if err := svc.db.QueryRowContext(ctx, `SELECT count(*) FROM subscription_revisions WHERE subscription_id = ?`, "legacy-rule").Scan(&revCount); err != nil {
		t.Fatalf("failed to count migrated revisions: %v", err)
	}
	if revCount != 1 {
		t.Fatalf("expected exactly one migrated revision, got %d", revCount)
	}
	var effectiveAt time.Time
	var setupJSON string
	if err := svc.db.QueryRowContext(ctx, `SELECT effective_at, setup_json FROM subscription_revisions WHERE subscription_id = ?`, "legacy-rule").Scan(&effectiveAt, &setupJSON); err != nil {
		t.Fatalf("failed to read the migrated revision: %v", err)
	}
	if diff := effectiveAt.Sub(enabledAt); diff > 2*time.Second || diff < -2*time.Second {
		t.Fatalf("expected effective_at to preserve the historical enable time %v, got %v", enabledAt, effectiveAt)
	}
	var setup model.NewSessionSetup
	if err := json.Unmarshal([]byte(setupJSON), &setup); err != nil {
		t.Fatalf("failed to decode the frozen setup: %v", err)
	}
	if setup.Harness != "omp" || setup.Workspace != "/tmp/legacy-ws" || setup.Instruction != "handle legacy" {
		t.Fatalf("expected the owner settings frozen into the revision, got %+v", setup)
	}
	if len(setup.Args) != 2 || setup.Args[0] != "--model" {
		t.Fatalf("expected inherited args frozen into the revision, got %+v", setup.Args)
	}

	// The trigger keeps its historical row and now identifies a subscription.
	trgs, err := svc.Triggers(ctx, "legacy-owner")
	if err != nil || len(trgs) != 1 {
		t.Fatalf("expected the historical trigger to survive, got %d (err %v)", len(trgs), err)
	}
	if trgs[0].SubscriptionID != "legacy-rule" || trgs[0].Status != "failed" || trgs[0].Error == "" {
		t.Fatalf("expected the failed trigger preserved with its subscription id, got %+v", trgs[0])
	}

	// The migrated event, its unread state and its notification are untouched. The
	// event body lives in JetStream, which this fixture never carried, so the state is
	// asserted through the badge read and the stored state row.
	badges, err := svc.Apps(ctx, "legacy-receiver")
	if err != nil {
		t.Fatalf("failed to list migrated badges: %v", err)
	}
	unread := 0
	for _, b := range badges {
		if b.App.ID == "agent_message" {
			unread = b.UnreadCount
		}
	}
	if unread != 1 {
		t.Fatalf("expected the migrated event to stay unread, got %d", unread)
	}
	var seen, notifyFlag int
	if err := svc.db.QueryRowContext(ctx, `SELECT seen, notify FROM event_states WHERE subscriber_id = ? AND event_id = ?`, "legacy-receiver", "evt_legacy_1").Scan(&seen, &notifyFlag); err != nil {
		t.Fatalf("failed to read the migrated event state: %v", err)
	}
	if seen != 0 || notifyFlag != 1 {
		t.Fatalf("expected the unseen notified state preserved, got seen=%d notify=%d", seen, notifyFlag)
	}
	notifs, err := svc.Notifications(ctx, "legacy-receiver")
	if err != nil || len(notifs) != 1 || notifs[0].ID != "notif_legacy" {
		t.Fatalf("expected the migrated notification preserved, got %+v (err %v)", notifs, err)
	}

	// A genuinely new event still matches the migrated rule through the frozen
	// snapshot. That snapshot predates runtime targets, so it cannot become a
	// creation request: the trigger is recorded as an explicit failure naming the
	// missing target, never guessed onto a default runner.
	if _, err := svc.Ingest(ctx, model.Event{AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "pull_request",
		Summary: model.Summary{Title: "Reopened", Body: "after migration"},
		Data:    json.RawMessage(`{"action":"reopened"}`)}); err != nil {
		t.Fatalf("failed to ingest after migration: %v", err)
	}
	time.Sleep(100 * time.Millisecond)
	trgs, err = svc.Triggers(ctx, "legacy-owner")
	if err != nil || len(trgs) != 2 {
		t.Fatalf("expected the migrated rule to match one new event, got %d triggers (err %v)", len(trgs), err)
	}
	var matched model.Trigger
	for _, trg := range trgs {
		if trg.EventID != "evt_legacy_1" {
			matched = trg
		}
	}
	if matched.SubscriptionID != "legacy-rule" {
		t.Fatalf("expected the new trigger to identify the migrated subscription, got %+v", matched)
	}
	if matched.Settings.Harness != "omp" || matched.Settings.Workspace != "/tmp/legacy-ws" {
		t.Fatalf("expected the new trigger to use the frozen snapshot, got %+v", matched.Settings)
	}
	if matched.Status != "failed" || !strings.Contains(matched.Error, "runtime") {
		t.Fatalf("expected the runtime-less legacy snapshot to fail visibly, got %+v", matched)
	}

	// Reopening the rewritten database changes nothing: the rewrite is idempotent.
	if err := svc.Close(); err != nil {
		t.Fatalf("failed to close migrated service: %v", err)
	}
	svc, err = New(ctx, Options{DataDir: tmpDir})
	if err != nil {
		t.Fatalf("failed to reopen migrated service: %v", err)
	}
	defer svc.Close()

	if err := svc.db.QueryRowContext(ctx, `SELECT count(*) FROM subscription_revisions WHERE subscription_id = ?`, "legacy-rule").Scan(&revCount); err != nil {
		t.Fatalf("failed to count revisions after reopen: %v", err)
	}
	if revCount != 1 {
		t.Fatalf("expected the rewrite to be idempotent, got %d revisions", revCount)
	}
	if err := svc.db.QueryRowContext(ctx, `SELECT effective_at FROM subscription_revisions WHERE subscription_id = ?`, "legacy-rule").Scan(&effectiveAt); err != nil {
		t.Fatalf("failed to read effective_at after reopen: %v", err)
	}
	if diff := effectiveAt.Sub(enabledAt); diff > 2*time.Second || diff < -2*time.Second {
		t.Fatalf("reopening must not reset the effective time, got %v", effectiveAt)
	}
	trgs, err = svc.Triggers(ctx, "legacy-owner")
	if err != nil || len(trgs) != 2 {
		t.Fatalf("reopening must not replay events, got %d triggers (err %v)", len(trgs), err)
	}
}

// TestEndedSessionCannotBeRevived verifies that registering an already ended
// session ID is refused instead of silently flipping it back to active, that its
// history stays intact, that its temporary subscriptions are not revived, and
// that a subscriber never changes kind.
func TestEndedSessionCannotBeRevived(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-core-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	svc, err := New(ctx, Options{DataDir: tmpDir})
	if err != nil {
		t.Fatalf("failed to create core service: %v", err)
	}
	defer svc.Close()

	sess, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_ended", Title: "Ended"})
	if err != nil {
		t.Fatalf("failed to register session: %v", err)
	}
	subscribeInSession(t, svc, sess.ID, model.Subscription{App: "github", EnableNotify: true})
	if err := svc.EndSession(ctx, sess.ID); err != nil {
		t.Fatalf("failed to end session: %v", err)
	}

	// Reviving the ended session must be refused.
	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: sess.ID, Title: "Revived"}); !errors.Is(err, ErrAlreadyEnded) {
		t.Fatalf("expected ErrAlreadyEnded when re-registering an ended session, got %v", err)
	}

	// History is unchanged: still ended, and the temporary subscription stays gone.
	subs, err := svc.Subscribers(ctx)
	if err != nil {
		t.Fatalf("failed to list subscribers: %v", err)
	}
	var found bool
	for _, s := range subs {
		if s.ID == sess.ID {
			found = true
			if s.Status != "ended" {
				t.Fatalf("expected ended status preserved, got %q", s.Status)
			}
			if s.Title != "Ended" {
				t.Fatalf("expected recorded title preserved, got %q", s.Title)
			}
		}
	}
	if !found {
		t.Fatalf("expected ended session to stay recorded")
	}
	live, err := svc.Subscriptions(ctx, sess.ID)
	if err != nil {
		t.Fatalf("failed to list subscriptions: %v", err)
	}
	if len(live) != 0 {
		t.Fatalf("expected no revived temporary subscriptions, got %d", len(live))
	}

	// A subscriber never changes kind: an agent ID cannot be registered as a session.
	if err := svc.PutAgent(ctx, model.Subscriber{ID: "shared-id", Title: "Agent"}, model.AgentSettings{Harness: "omp"}); err != nil {
		t.Fatalf("failed to put agent: %v", err)
	}
	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: "shared-id", Title: "Session"}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected ErrInvalid when registering an agent ID as a session, got %v", err)
	}
	subs, err = svc.Subscribers(ctx)
	if err != nil {
		t.Fatalf("failed to list subscribers: %v", err)
	}
	for _, s := range subs {
		if s.ID == "shared-id" {
			if s.Kind != "agent" {
				t.Fatalf("expected agent kind to be preserved, got %q", s.Kind)
			}
			if s.Settings == nil || s.Settings.Harness != "omp" {
				t.Fatalf("expected agent settings preserved, got %+v", s.Settings)
			}
		}
	}
}

// TestSessionReconnectPreservesFacts verifies that re-registering a live session
// keeps the recorded harness, creation time, trigger link and temporary
// subscriptions instead of dropping them.
func TestSessionReconnectPreservesFacts(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-core-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	svc, err := New(ctx, Options{DataDir: tmpDir})
	if err != nil {
		t.Fatalf("failed to create core service: %v", err)
	}
	defer svc.Close()

	first, err := svc.RegisterSession(ctx, model.Subscriber{
		ID:        "sess_reconnect",
		Title:     "Original",
		Harness:   "omp",
		Workspace: "/tmp/ws",
	})
	if err != nil {
		t.Fatalf("failed to register session: %v", err)
	}
	subscribeInSession(t, svc, first.ID, model.Subscription{App: "github", EnableNotify: true})

	// Reconnect carrying no title/harness/workspace, as a fresh connection would,
	// plus a stray trigger id that must not be bound on a reconnect.
	second, err := svc.RegisterSession(ctx, model.Subscriber{ID: first.ID, TriggerID: "trg_stray"})
	if err != nil {
		t.Fatalf("failed to reconnect session: %v", err)
	}
	if second.Harness != "omp" {
		t.Fatalf("expected harness preserved on reconnect, got %q", second.Harness)
	}
	// The returned value must be the real persisted state, not the empty request.
	if second.Title != "Original" {
		t.Fatalf("expected returned title to reflect stored state, got %q", second.Title)
	}
	if second.Workspace != "/tmp/ws" {
		t.Fatalf("expected returned workspace to reflect stored state, got %q", second.Workspace)
	}
	if second.TriggerID != "" {
		t.Fatalf("expected a reconnect with no stored trigger to clear the incoming trigger id, got %q", second.TriggerID)
	}
	if !second.CreatedAt.Equal(first.CreatedAt) {
		t.Fatalf("expected created_at preserved on reconnect: %v -> %v", first.CreatedAt, second.CreatedAt)
	}
	if second.Status != "active" || !second.Connected {
		t.Fatalf("expected reconnected session active and connected, got status %q connected %v", second.Status, second.Connected)
	}

	subs, err := svc.Subscribers(ctx)
	if err != nil {
		t.Fatalf("failed to list subscribers: %v", err)
	}
	for _, s := range subs {
		if s.ID == first.ID {
			if s.Harness != "omp" {
				t.Fatalf("expected stored harness preserved, got %q", s.Harness)
			}
			if s.Workspace != "/tmp/ws" {
				t.Fatalf("expected stored workspace preserved, got %q", s.Workspace)
			}
			if s.Title != "Original" {
				t.Fatalf("expected stored title preserved, got %q", s.Title)
			}
			if !s.CreatedAt.Equal(first.CreatedAt) {
				t.Fatalf("expected stored created_at preserved, got %v", s.CreatedAt)
			}
			if s.Status != "active" {
				t.Fatalf("expected status active after reconnect, got %q", s.Status)
			}
		}
	}

	live, err := svc.Subscriptions(ctx, first.ID)
	if err != nil {
		t.Fatalf("failed to list subscriptions: %v", err)
	}
	if len(live) != 1 {
		t.Fatalf("expected the temporary subscription to survive reconnect, got %d", len(live))
	}
}

// TestInSessionSubscriptionLifecycle covers the ephemeral half of the unified
// protocol: the session owns what it creates, a foreign session can never cancel
// it, and ending a session invalidates its own subscriptions only.
func TestInSessionSubscriptionLifecycle(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-core-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	svc, err := New(ctx, Options{DataDir: tmpDir})
	if err != nil {
		t.Fatalf("failed to create core service: %v", err)
	}
	defer svc.Close()

	creator, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_ephemeral_a", Title: "Creator"})
	if err != nil {
		t.Fatalf("failed to register creator: %v", err)
	}
	other, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_ephemeral_b", Title: "Other"})
	if err != nil {
		t.Fatalf("failed to register other session: %v", err)
	}

	sub := subscribeInSession(t, svc, creator.ID, model.Subscription{App: "github", EnableNotify: true})
	if sub.OwnerID != creator.ID || sub.CreatedBySessionID != creator.ID {
		t.Fatalf("in-session subscription must be owned by its creator: %+v", sub)
	}
	if sub.Mode != model.SubscriptionModeInSession || sub.NewSessionSetup != nil {
		t.Fatalf("expected a plain in-session record, got %+v", sub)
	}

	managed, err := svc.SubscriptionsForSubscriber(ctx, creator.ID)
	if err != nil || len(managed) != 1 || managed[0].ID != sub.ID {
		t.Fatalf("expected the creator to manage its subscription, got %+v (err %v)", managed, err)
	}

	if err := svc.Unsubscribe(ctx, other.ID, sub.ID); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected a foreign session to be refused, got %v", err)
	}
	if err := svc.Unsubscribe(ctx, creator.ID, "sub_missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected an unknown subscription id to be refused, got %v", err)
	}

	if err := svc.EndSession(ctx, creator.ID); err != nil {
		t.Fatalf("failed to end creator session: %v", err)
	}
	if _, err := svc.CreateSubscription(ctx, model.Subscription{App: "github", CreatedBySessionID: creator.ID}); !errors.Is(err, ErrAlreadyEnded) {
		t.Fatalf("expected an ended session to be refused a new subscription, got %v", err)
	}
	if err := svc.Unsubscribe(ctx, creator.ID, sub.ID); !errors.Is(err, ErrAlreadyEnded) {
		t.Fatalf("expected an ended session to be refused a cancellation, got %v", err)
	}
	// Reading history stays possible for the ended session.
	managed, err = svc.SubscriptionsForSubscriber(ctx, creator.ID)
	if err != nil {
		t.Fatalf("an ended session must still read its own history: %v", err)
	}
	if len(managed) != 0 {
		t.Fatalf("ending a session invalidates its in-session subscriptions, got %+v", managed)
	}
}

// TestNewSessionSubscriptionSurvivesCreator covers the durable half: the owner is a
// stable Agent identity, a later session of the same context discovers and cancels
// it, a different identity cannot, and matching continues after the creator ended.
func TestNewSessionSubscriptionSurvivesCreator(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-core-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	runtimes := newRuntimeStub()
	svc, err := New(ctx, Options{DataDir: tmpDir, Runtimes: runtimes})
	if err != nil {
		t.Fatalf("failed to create core service: %v", err)
	}
	defer svc.Close()

	creator, err := svc.RegisterSession(ctx, model.Subscriber{
		ID:             "sess_durable_creator",
		Title:          "Creator",
		Harness:        "omp",
		Workspace:      "/tmp/durable-ws",
		LaunchSettings: &model.AgentSettings{Harness: "omp", Workspace: "/tmp/durable-ws", Args: []string{"--model", "sonnet"}},
		LaunchBound:    true,
	})
	if err != nil {
		t.Fatalf("failed to register creator: %v", err)
	}
	if creator.OwnerID == "" {
		t.Fatalf("expected a derived stable owner for a bound session")
	}
	if !creator.LaunchBound || creator.LaunchSettings == nil || creator.LaunchSettings.Args[0] != "--model" {
		t.Fatalf("expected the launch binding to be persisted, got %+v", creator)
	}

	sub := subscribeNewSession(t, svc, "", model.Subscription{
		App:                "github",
		CreatedBySessionID: creator.ID,
		NewSessionSetup:    &model.NewSessionSetup{Instruction: "watch reopened pull requests"},
	})
	if sub.OwnerID != creator.OwnerID {
		t.Fatalf("expected the session owner %q, got %q", creator.OwnerID, sub.OwnerID)
	}
	if sub.NewSessionSetup.Harness != "omp" || sub.NewSessionSetup.Workspace != "/tmp/durable-ws" {
		t.Fatalf("expected the launch snapshot from the session binding, got %+v", sub.NewSessionSetup)
	}
	if len(sub.NewSessionSetup.Args) != 2 {
		t.Fatalf("expected inherited launch args in the snapshot, got %+v", sub.NewSessionSetup.Args)
	}
	owner, err := svc.Subscriber(ctx, sub.OwnerID)
	if err != nil || owner.Kind != "agent" {
		t.Fatalf("expected a stable Agent owner row, got %+v (err %v)", owner, err)
	}

	if err := svc.EndSession(ctx, creator.ID); err != nil {
		t.Fatalf("failed to end creator session: %v", err)
	}
	owned, err := svc.Subscriptions(ctx, sub.OwnerID)
	if err != nil || len(owned) != 1 || owned[0].ID != sub.ID {
		t.Fatalf("a new-session subscription must outlive its creator, got %+v (err %v)", owned, err)
	}

	later, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_durable_later", Title: "Later", Harness: "omp", Workspace: "/tmp/durable-ws"})
	if err != nil {
		t.Fatalf("failed to register later session: %v", err)
	}
	if later.OwnerID != sub.OwnerID {
		t.Fatalf("expected the same stable owner for the same context: %q vs %q", later.OwnerID, sub.OwnerID)
	}
	managed, err := svc.SubscriptionsForSubscriber(ctx, later.ID)
	if err != nil || len(managed) != 1 || managed[0].ID != sub.ID {
		t.Fatalf("a later session of the same identity must discover the subscription, got %+v (err %v)", managed, err)
	}

	foreign, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_durable_foreign", Title: "Foreign", Harness: "omp", Workspace: "/tmp/other-ws"})
	if err != nil {
		t.Fatalf("failed to register foreign session: %v", err)
	}
	if err := svc.Unsubscribe(ctx, foreign.ID, sub.ID); !errors.Is(err, ErrInvalid) {
		t.Fatalf("a different identity must not cancel the subscription, got %v", err)
	}

	runtimes.createCb = registerOnTrigger(t, svc, "sess_durable_launched")
	// Matching and launching continue after the creator is gone.
	if _, err := svc.Ingest(ctx, model.Event{AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "pull_request",
		Summary: model.Summary{Title: "Reopened", Body: "x"},
		Data:    json.RawMessage(`{"action":"reopen"}`)}); err != nil {
		t.Fatalf("failed to ingest: %v", err)
	}
	time.Sleep(100 * time.Millisecond)
	trgs, err := svc.Triggers(ctx, sub.OwnerID)
	if err != nil || len(trgs) != 1 {
		t.Fatalf("expected one trigger after the creator ended, got %d (err %v)", len(trgs), err)
	}
	if trgs[0].SubscriptionID != sub.ID {
		t.Fatalf("expected the trigger to identify the subscription, got %q", trgs[0].SubscriptionID)
	}
	if trgs[0].Status != "started" {
		t.Fatalf("expected the trigger to resolve to started, got %q (%s)", trgs[0].Status, trgs[0].Error)
	}

	// The later session of the same identity cancels it, and no further event matches.
	if err := svc.Unsubscribe(ctx, later.ID, sub.ID); err != nil {
		t.Fatalf("expected the same identity to cancel the subscription: %v", err)
	}
	if owned, err := svc.Subscriptions(ctx, sub.OwnerID); err != nil || len(owned) != 1 || owned[0].Status != model.SubscriptionStatusCancelled {
		t.Fatalf("expected the cancelled subscription to stay readable as cancelled, got %+v (err %v)", owned, err)
	}
	if _, err := svc.Ingest(ctx, model.Event{AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "pull_request",
		Summary: model.Summary{Title: "Reopened again", Body: "x"},
		Data:    json.RawMessage(`{"action":"reopen"}`)}); err != nil {
		t.Fatalf("failed to ingest after cancel: %v", err)
	}
	time.Sleep(100 * time.Millisecond)
	if trgs, err := svc.Triggers(ctx, sub.OwnerID); err != nil || len(trgs) != 1 {
		t.Fatalf("a cancelled subscription must not launch again, got %d triggers (err %v)", len(trgs), err)
	}
}

// TestNewSessionSetupSnapshotFrozenPerRevision verifies the frozen launch snapshot:
// a later Agent settings change never rewrites an existing subscription's launch, and
// an explicit configuration change applies from its own revision onwards only.
func TestNewSessionSetupSnapshotFrozenPerRevision(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-core-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	svc, err := New(ctx, Options{DataDir: tmpDir, Runtimes: newRuntimeStub()})
	if err != nil {
		t.Fatalf("failed to create core service: %v", err)
	}
	defer svc.Close()

	agentID := "agent_frozen"
	if err := svc.PutAgent(ctx, model.Subscriber{ID: agentID, Title: "Agent"}, model.AgentSettings{
		Runtime:   testRuntimeID,
		Harness:   "omp",
		Workspace: "/tmp/frozen-ws",
		Args:      []string{"--model", "sonnet"},
	}); err != nil {
		t.Fatalf("failed to put agent: %v", err)
	}
	sub := subscribeNewSession(t, svc, agentID, model.Subscription{
		App:             "github",
		NewSessionSetup: &model.NewSessionSetup{Instruction: "first instruction"},
	})
	if sub.NewSessionSetup.Harness != "omp" || sub.NewSessionSetup.Workspace != "/tmp/frozen-ws" {
		t.Fatalf("expected the Agent settings to fill the snapshot, got %+v", sub.NewSessionSetup)
	}

	ingest := func(title string) model.Trigger {
		t.Helper()
		if _, err := svc.Ingest(ctx, model.Event{AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "issue",
			Summary: model.Summary{Title: title, Body: "x"}}); err != nil {
			t.Fatalf("failed to ingest %s: %v", title, err)
		}
		time.Sleep(50 * time.Millisecond)
		trgs, err := svc.Triggers(ctx, agentID)
		if err != nil || len(trgs) == 0 {
			t.Fatalf("expected a trigger for %s, got %d (err %v)", title, len(trgs), err)
		}
		return trgs[0]
	}

	first := ingest("first")
	if first.Settings.Harness != "omp" || first.Settings.Workspace != "/tmp/frozen-ws" || first.Instruction != "first instruction" {
		t.Fatalf("expected the creation snapshot on the trigger, got %+v / %q", first.Settings, first.Instruction)
	}

	// The Agent settings change. An existing subscription must keep launching with the
	// snapshot it froze, never with the now-current settings.
	if err := svc.PutAgent(ctx, model.Subscriber{ID: agentID, Title: "Agent"}, model.AgentSettings{Runtime: testRuntimeID, Harness: "codex", Workspace: "/tmp/rewritten-ws"}); err != nil {
		t.Fatalf("failed to update agent settings: %v", err)
	}
	second := ingest("second")
	if second.Settings.Harness != "omp" || second.Settings.Workspace != "/tmp/frozen-ws" {
		t.Fatalf("a settings change must not rewrite an existing snapshot, got %+v", second.Settings)
	}

	// An explicit configuration change is a new revision: it takes effect from its own
	// effective time, and it re-resolves the Agent defaults only for itself.
	if _, err := svc.CreateSubscription(ctx, model.Subscription{
		ID:              sub.ID,
		Mode:            model.SubscriptionModeNewSession,
		OwnerID:         agentID,
		App:             "github",
		Enabled:         true,
		NewSessionSetup: &model.NewSessionSetup{Instruction: "second instruction"},
	}); err != nil {
		t.Fatalf("failed to append a revision: %v", err)
	}
	third := ingest("third")
	if third.Instruction != "second instruction" {
		t.Fatalf("expected the new revision instruction, got %q", third.Instruction)
	}
	if third.Settings.Harness != "codex" {
		t.Fatalf("expected the new revision to resolve current Agent defaults, got %+v", third.Settings)
	}
}

// TestNewSessionEnableNotifyAnnouncesInLaunchedSession verifies that enable-notify
// builds the trigger event's notification state inside the session it launches,
// without injecting that same event into the Harness a second time.
func TestNewSessionEnableNotifyAnnouncesInLaunchedSession(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-core-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	runtimes := newRuntimeStub()
	svc, err := New(ctx, Options{DataDir: tmpDir, Runtimes: runtimes})
	if err != nil {
		t.Fatalf("failed to create core service: %v", err)
	}
	defer svc.Close()

	agentID := "agent_notify_launch"
	if err := svc.PutAgent(ctx, model.Subscriber{ID: agentID, Title: "Agent"}, model.AgentSettings{Harness: "omp", Workspace: "/tmp/notify-ws"}); err != nil {
		t.Fatalf("failed to put agent: %v", err)
	}
	subscribeNewSession(t, svc, agentID, model.Subscription{
		App:             "github",
		EnableNotify:    true,
		NewSessionSetup: &model.NewSessionSetup{Instruction: "investigate"},
	})

	runtimes.createCb = registerOnTrigger(t, svc, "sess_notified")

	evt, err := svc.Ingest(ctx, model.Event{AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "issue",
		Summary: model.Summary{Title: "Needs attention", Body: "x"}})
	if err != nil {
		t.Fatalf("failed to ingest: %v", err)
	}
	time.Sleep(150 * time.Millisecond)

	notifs, err := svc.Notifications(ctx, "sess_notified")
	if err != nil || len(notifs) != 1 || notifs[0].EventID != evt.ID {
		t.Fatalf("expected one notification for the trigger event in the launched session, got %+v (err %v)", notifs, err)
	}
	detail, err := svc.Detail(ctx, "sess_notified", evt.ID, false)
	if err != nil {
		t.Fatalf("failed to read launched session detail: %v", err)
	}
	if !detail.State.Notify || detail.State.Seen {
		t.Fatalf("expected an unseen notified state, got %+v", detail.State)
	}

	// The initial prompt already carries the event, so the event travels once, in
	// the creation request, and is never injected a second time.
	requests := runtimes.creationRequests()
	if len(requests) != 1 || requests[0].TriggerID == "" {
		t.Fatalf("expected exactly one creation request carrying the trigger event, got %+v", requests)
	}
	if requests[0].Event.ID != evt.ID || requests[0].Runtime != testRuntimeID {
		t.Fatalf("expected the trigger event and the explicit runtime on the creation request, got %+v", requests[0])
	}
}

// TestSubscriptionValidationRejectsImpossibleShapes verifies the mode, owner and
// field combinations are rejected with an obvious error instead of being stored.
func TestSubscriptionValidationRejectsImpossibleShapes(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-core-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	svc, err := New(ctx, Options{DataDir: tmpDir})
	if err != nil {
		t.Fatalf("failed to create core service: %v", err)
	}
	defer svc.Close()

	sess, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_validate", Title: "Session"})
	if err != nil {
		t.Fatalf("failed to register session: %v", err)
	}
	agentID := "agent_validate"
	if err := svc.PutAgent(ctx, model.Subscriber{ID: agentID, Title: "Agent"}, model.AgentSettings{Harness: "omp", Workspace: "/tmp/validate-ws"}); err != nil {
		t.Fatalf("failed to put agent: %v", err)
	}

	setup := &model.NewSessionSetup{Instruction: "do it"}
	cases := []struct {
		name string
		sub  model.Subscription
	}{
		{"unknown mode", model.Subscription{Mode: "sometimes", App: "github"}},
		{"missing app", model.Subscription{CreatedBySessionID: sess.ID}},
		{"in-session with setup", model.Subscription{CreatedBySessionID: sess.ID, App: "github", NewSessionSetup: setup}},
		{"new-session with channel", model.Subscription{Mode: model.SubscriptionModeNewSession, OwnerID: agentID, App: "github", Channel: "ci", NewSessionSetup: setup}},
		{"new-session with behaviors", model.Subscription{Mode: model.SubscriptionModeNewSession, OwnerID: agentID, App: "github", Behaviors: []string{"forward"}, NewSessionSetup: setup}},
		{"new-session without instruction", model.Subscription{Mode: model.SubscriptionModeNewSession, OwnerID: agentID, App: "github", NewSessionSetup: &model.NewSessionSetup{}}},
		{"new-session without setup", model.Subscription{Mode: model.SubscriptionModeNewSession, OwnerID: agentID, App: "github"}},
		{"unknown owner", model.Subscription{Mode: model.SubscriptionModeNewSession, OwnerID: "agent_missing", App: "github", NewSessionSetup: setup}},
		{"agent owner for in-session", model.Subscription{Mode: model.SubscriptionModeInSession, OwnerID: agentID, App: "github"}},
		{"session owner for new-session", model.Subscription{Mode: model.SubscriptionModeNewSession, OwnerID: sess.ID, App: "github", NewSessionSetup: setup}},
	}
	for _, tc := range cases {
		if _, err := svc.CreateSubscription(ctx, tc.sub); !errors.Is(err, ErrInvalid) {
			t.Fatalf("%s: expected ErrInvalid, got %v", tc.name, err)
		}
	}
	if subs, err := svc.Subscriptions(ctx, ""); err != nil || len(subs) != 0 {
		t.Fatalf("a rejected subscription must not be stored, got %+v (err %v)", subs, err)
	}
}

// TestRecoveryDoesNotWakeLiveWaiters verifies that completing a rejected admission
// restores local state without waking an in-memory waiter: that waiter drives a live
// Harness injection, so waking it would re-deliver an event the recovery only
// indexed. The notification stays visible through the query path.
func TestRecoveryDoesNotWakeLiveWaiters(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-core-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	svc, err := New(ctx, Options{DataDir: tmpDir})
	if err != nil {
		t.Fatalf("failed to create core service: %v", err)
	}
	defer svc.Close()

	sess, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_waiter", Title: "Waiter"})
	if err != nil {
		t.Fatalf("failed to register session: %v", err)
	}
	subscribeInSession(t, svc, sess.ID, model.Subscription{App: "github", EnableNotify: true})

	orphan := model.Event{ID: "evt_waiter_1", AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "issue",
		DedupKey:   "waiter-key-1",
		Summary:    model.Summary{Title: "Orphan", Body: "x"},
		Data:       json.RawMessage(`{}`),
		OccurredAt: time.Now().UTC(),
		ReceivedAt: time.Now().UTC()}
	rawBytes, _ := json.Marshal(orphan)
	rawMsg := nats.NewMsg("amg.events.github.issue")
	rawMsg.Data = rawBytes
	rawMsg.Header.Set("Nats-Msg-Id", "github:waiter-key-1")
	if _, err := svc.js.PublishMsg(rawMsg); err != nil {
		t.Fatalf("failed to publish orphan: %v", err)
	}

	waiter := make(chan *model.Notification, 1)
	if !svc.addWaiter(sess.ID, waiter) {
		t.Fatalf("failed to register waiter")
	}
	defer svc.removeWaiter(sess.ID, waiter)

	// The retry completes the earlier admission through the recovery path.
	retried, err := svc.Ingest(ctx, model.Event{AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "issue",
		DedupKey: "waiter-key-1",
		Summary:  model.Summary{Title: "Orphan", Body: "x"},
		Data:     json.RawMessage(`{}`)})
	if err != nil || retried.ID != orphan.ID {
		t.Fatalf("expected the retry to complete the original admission, got %q (err %v)", retried.ID, err)
	}

	select {
	case notif := <-waiter:
		t.Fatalf("recovery must not wake a live waiter, got %+v", notif)
	default:
	}

	notifs, err := svc.Notifications(ctx, sess.ID)
	if err != nil || len(notifs) != 1 {
		t.Fatalf("the recovered notification must stay queryable, got %+v (err %v)", notifs, err)
	}
}

// TestUnidentifiedSubscriptionsKeepDistinctAddressableIdentities covers two
// subscriptions created in one session without a client-supplied id: the server
// must give each its own addressable identity, each must match only its own
// filters and own its own behavior attribution, and cancelling one must keep the
// other addressable and delivering.
func TestUnidentifiedSubscriptionsKeepDistinctAddressableIdentities(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-core-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	svc, err := New(ctx, Options{DataDir: tmpDir, Catalog: &mockCatalog{}})
	if err != nil {
		t.Fatalf("failed to create core service: %v", err)
	}
	defer svc.Close()

	sess, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_anonymous_subs", Title: "Session"})
	if err != nil {
		t.Fatalf("failed to register session: %v", err)
	}

	// Neither request names an id: the server is the only source of identity.
	opened := subscribeInSession(t, svc, sess.ID, model.Subscription{
		App:          "github",
		EnableNotify: true,
		Behaviors:    []string{"forward_opened"},
		Filters:      []model.Condition{{Path: "data.action", Op: "eq", Value: json.RawMessage(`"opened"`)}},
	})
	closed := subscribeInSession(t, svc, sess.ID, model.Subscription{
		App:          "github",
		EnableNotify: true,
		Behaviors:    []string{"forward_closed"},
		Filters:      []model.Condition{{Path: "data.action", Op: "eq", Value: json.RawMessage(`"closed"`)}},
	})

	if opened.ID == "" || closed.ID == "" {
		t.Fatalf("every stored subscription needs a non-empty addressable id, got %q and %q", opened.ID, closed.ID)
	}
	if opened.ID == closed.ID {
		t.Fatalf("two subscriptions in one session must not share one identity, got %q for both", opened.ID)
	}

	stored, err := svc.SubscriptionsForSubscriber(ctx, sess.ID)
	if err != nil || len(stored) != 2 {
		t.Fatalf("expected both unidentified subscriptions stored separately, got %+v (err %v)", stored, err)
	}
	byID := make(map[string]model.Subscription, len(stored))
	for _, sub := range stored {
		byID[sub.ID] = sub
	}
	openedStored, ok := byID[opened.ID]
	if !ok {
		t.Fatalf("subscription %q is not addressable on its own, stored %+v", opened.ID, stored)
	}
	closedStored, ok := byID[closed.ID]
	if !ok {
		t.Fatalf("subscription %q is not addressable on its own, stored %+v", closed.ID, stored)
	}
	if len(openedStored.Filters) != 1 || string(openedStored.Filters[0].Value) != `"opened"` {
		t.Fatalf("the opened subscription must keep its own filters, got %+v", openedStored.Filters)
	}
	if len(closedStored.Filters) != 1 || string(closedStored.Filters[0].Value) != `"closed"` {
		t.Fatalf("the closed subscription must keep its own filters, got %+v", closedStored.Filters)
	}

	ingest := func(action string) {
		t.Helper()
		if _, err := svc.Ingest(ctx, model.Event{AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "pull_request",
			Summary: model.Summary{Title: action, Body: "x"},
			Data:    json.RawMessage(`{"action":"` + action + `"}`)}); err != nil {
			t.Fatalf("failed to ingest %s: %v", action, err)
		}
	}
	notifCount := func() int {
		t.Helper()
		notifs, err := svc.Notifications(ctx, sess.ID)
		if err != nil {
			t.Fatalf("failed to read notifications: %v", err)
		}
		return len(notifs)
	}

	// Each subscription matches on its own filters, and only the subscription that
	// matched dispatches its behavior under its own identity.
	ingest("opened")
	if n := notifCount(); n != 1 {
		t.Fatalf("expected only the opened subscription to match, got %d notifications", n)
	}
	ingest("closed")
	if n := notifCount(); n != 2 {
		t.Fatalf("expected the closed subscription to match as well, got %d notifications", n)
	}

	results, err := svc.BehaviorResults(ctx, sess.ID)
	if err != nil {
		t.Fatalf("failed to read behavior results: %v", err)
	}
	attributed := make(map[string]string, len(results))
	for _, res := range results {
		attributed[res.SubscriptionID] = res.BehaviorID
	}
	if attributed[opened.ID] != "forward_opened" {
		t.Fatalf("expected the opened behavior attributed to %q, got %+v", opened.ID, results)
	}
	if attributed[closed.ID] != "forward_closed" {
		t.Fatalf("expected the closed behavior attributed to %q, got %+v", closed.ID, results)
	}

	// Cancelling one identity removes exactly that record.
	if err := svc.Unsubscribe(ctx, sess.ID, opened.ID); err != nil {
		t.Fatalf("failed to cancel the opened subscription by its own id: %v", err)
	}
	remaining, err := svc.SubscriptionsForSubscriber(ctx, sess.ID)
	if err != nil || len(remaining) != 2 {
		t.Fatalf("cancelling one subscription must keep both records readable, got %+v (err %v)", remaining, err)
	}
	statuses := map[string]string{}
	for _, record := range remaining {
		statuses[record.ID] = record.Status
	}
	if statuses[opened.ID] != model.SubscriptionStatusCancelled || statuses[closed.ID] != model.SubscriptionStatusActive {
		t.Fatalf("cancelling %q must leave it cancelled and %q active, got %+v", opened.ID, closed.ID, statuses)
	}

	// The cancelled subscription stops matching its own filter, and the surviving
	// one keeps delivering on its own filter.
	ingest("opened")
	if n := notifCount(); n != 2 {
		t.Fatalf("a cancelled subscription must stop matching, got %d notifications", n)
	}
	ingest("closed")
	if n := notifCount(); n != 3 {
		t.Fatalf("the surviving subscription must keep delivering, got %d notifications", n)
	}
}

// TestUnboundRegistrationMayRequestNewSessionLaunchContext verifies that a session
// registered with launch_settings but no launch binding may name a different valid
// harness and workspace for the sessions its new-session subscription launches,
// while its registered context keeps supplying the inherited launch arguments.
func TestUnboundRegistrationMayRequestNewSessionLaunchContext(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-core-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	svc, err := New(ctx, Options{DataDir: tmpDir, Runtimes: newRuntimeStub()})
	if err != nil {
		t.Fatalf("failed to create core service: %v", err)
	}
	defer svc.Close()

	cli, err := svc.RegisterSession(ctx, model.Subscriber{
		ID:             "sess_cli_unbound",
		Title:          "CLI",
		Harness:        "codex",
		Workspace:      "/tmp/cli-ws-a",
		LaunchSettings: &model.AgentSettings{Harness: "codex", Workspace: "/tmp/cli-ws-a", Args: []string{"--model", "sonnet"}},
	})
	if err != nil {
		t.Fatalf("failed to register the CLI session: %v", err)
	}
	if cli.LaunchBound {
		t.Fatalf("a plain CLI registration must stay unbound, got %+v", cli)
	}
	if cli.LaunchSettings == nil || cli.OwnerID == "" {
		t.Fatalf("expected the launch settings and the derived identity to persist, got %+v", cli)
	}

	sub, err := svc.CreateSubscription(ctx, model.Subscription{
		Mode:               model.SubscriptionModeNewSession,
		CreatedBySessionID: cli.ID,
		App:                "github",
		Enabled:            true,
		NewSessionSetup:    &model.NewSessionSetup{Runtime: testRuntimeID, Harness: "dsh", Workspace: "/tmp/cli-ws-b", Instruction: "handle the issue"},
	})
	if err != nil {
		t.Fatalf("an unbound registration must be able to name its own launch context, got %v", err)
	}
	if sub.OwnerID != cli.OwnerID {
		t.Fatalf("the requested launch context must not change the owning identity: %q vs %q", sub.OwnerID, cli.OwnerID)
	}
	if sub.NewSessionSetup.Harness != "dsh" || sub.NewSessionSetup.Workspace != "/tmp/cli-ws-b" {
		t.Fatalf("expected the explicitly requested launch context, got %+v", sub.NewSessionSetup)
	}
	if len(sub.NewSessionSetup.Args) != 2 {
		t.Fatalf("expected the registration's launch args to be inherited, got %+v", sub.NewSessionSetup.Args)
	}

	// The requested context is what a matching event actually launches with.
	if _, err := svc.Ingest(ctx, model.Event{AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "issue",
		Summary: model.Summary{Title: "Issue", Body: "x"}}); err != nil {
		t.Fatalf("failed to ingest: %v", err)
	}
	time.Sleep(100 * time.Millisecond)
	trgs, err := svc.Triggers(ctx, sub.OwnerID)
	if err != nil || len(trgs) != 1 {
		t.Fatalf("expected one trigger, got %d (err %v)", len(trgs), err)
	}
	if trgs[0].SubscriptionID != sub.ID {
		t.Fatalf("expected the trigger to identify the subscription, got %q", trgs[0].SubscriptionID)
	}
	if trgs[0].Settings.Harness != "dsh" || trgs[0].Settings.Workspace != "/tmp/cli-ws-b" {
		t.Fatalf("expected the requested launch context on the trigger, got %+v", trgs[0].Settings)
	}
}

// TestBoundSessionRejectsConflictingNewSessionSetup verifies the other half of the
// same boundary: a launch-bound session owns the runtime, harness and workspace its
// tools inherit, so a setup that contradicts the binding is rejected before storage
// while a setup that restates it, or omits it and inherits it, still resolves from
// the binding.
func TestBoundSessionRejectsConflictingNewSessionSetup(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-core-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	svc, err := New(ctx, Options{DataDir: tmpDir, Runtimes: newRuntimeStub()})
	if err != nil {
		t.Fatalf("failed to create core service: %v", err)
	}
	defer svc.Close()

	plugin, err := svc.RegisterSession(ctx, model.Subscriber{
		ID:             "sess_plugin_bound",
		Title:          "Plugin",
		Harness:        "omp",
		Workspace:      "/tmp/bound-ws",
		LaunchSettings: &model.AgentSettings{Runtime: testRuntimeID, Harness: "omp", Workspace: "/tmp/bound-ws", Args: []string{"--model", "sonnet"}},
		LaunchBound:    true,
	})
	if err != nil {
		t.Fatalf("failed to register the bound plugin session: %v", err)
	}
	if !plugin.LaunchBound || plugin.LaunchSettings == nil {
		t.Fatalf("expected the launch binding to persist, got %+v", plugin)
	}

	base := model.Subscription{
		Mode:               model.SubscriptionModeNewSession,
		CreatedBySessionID: plugin.ID,
		App:                "github",
		Enabled:            true,
	}
	conflicts := []struct {
		name  string
		setup *model.NewSessionSetup
	}{
		{"runtime", &model.NewSessionSetup{Runtime: "other-runtime", Harness: "omp", Workspace: "/tmp/bound-ws", Instruction: "handle"}},
		{"harness", &model.NewSessionSetup{Harness: "dsh", Workspace: "/tmp/bound-ws", Instruction: "handle"}},
		{"workspace", &model.NewSessionSetup{Harness: "omp", Workspace: "/tmp/other-ws", Instruction: "handle"}},
	}
	for _, tc := range conflicts {
		req := base
		req.NewSessionSetup = tc.setup
		if _, err := svc.CreateSubscription(ctx, req); !errors.Is(err, ErrInvalid) {
			t.Fatalf("a bound session must reject a conflicting %s, got %v", tc.name, err)
		}
	}
	if stored, err := svc.SubscriptionsForSubscriber(ctx, plugin.ID); err != nil || len(stored) != 0 {
		t.Fatalf("a rejected setup must not be stored, got %+v (err %v)", stored, err)
	}

	compatible := base
	compatible.NewSessionSetup = &model.NewSessionSetup{Workspace: "/tmp/bound-ws", Instruction: "handle"}
	sub, err := svc.CreateSubscription(ctx, compatible)
	if err != nil {
		t.Fatalf("a bound session must still accept a non-conflicting setup, got %v", err)
	}
	if sub.NewSessionSetup.Harness != "omp" || sub.NewSessionSetup.Workspace != "/tmp/bound-ws" || sub.NewSessionSetup.Runtime != testRuntimeID {
		t.Fatalf("expected the setup to resolve from the binding, got %+v", sub.NewSessionSetup)
	}
	restated := base
	restated.NewSessionSetup = &model.NewSessionSetup{Runtime: testRuntimeID, Harness: "omp", Workspace: "/tmp/bound-ws", Instruction: "handle"}
	if _, err := svc.CreateSubscription(ctx, restated); err != nil {
		t.Fatalf("restating the bound runtime must be accepted, got %v", err)
	}
}

// TestRejectedSubscriptionLeavesCallerBindingUntouched verifies that a request the
// gateway refuses mutates nothing it depends on: the identity such a request names is
// adopted only for the request that is accepted, so a later valid request binds the
// launch context it actually names.
func TestRejectedSubscriptionLeavesCallerBindingUntouched(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-core-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	svc, err := New(ctx, Options{DataDir: tmpDir, Runtimes: newRuntimeStub()})
	if err != nil {
		t.Fatalf("failed to create core service: %v", err)
	}
	defer svc.Close()

	// A session that registered no launch context has no identity of its own: the
	// identity of a durable subscription it creates comes from the setup it names.
	caller, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_unbound_owner", Title: "Caller"})
	if err != nil {
		t.Fatalf("failed to register the caller: %v", err)
	}
	if caller.OwnerID != "" {
		t.Fatalf("expected no derived identity without a launch context, got %q", caller.OwnerID)
	}

	// The instruction is blank, so the request is refused after its setup has named a
	// workspace. That refusal must not bind the caller to that workspace's identity.
	_, err = svc.CreateSubscription(ctx, model.Subscription{
		Mode:               model.SubscriptionModeNewSession,
		CreatedBySessionID: caller.ID,
		App:                "github",
		Enabled:            true,
		NewSessionSetup:    &model.NewSessionSetup{Runtime: testRuntimeID, Harness: "omp", Workspace: "/tmp/refused-ws", Instruction: "   "},
	})
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("a blank instruction must be refused, got %v", err)
	}
	stored, err := svc.Subscriber(ctx, caller.ID)
	if err != nil {
		t.Fatalf("failed to re-read the caller: %v", err)
	}
	if stored.OwnerID != "" {
		t.Fatalf("a refused request must not bind the caller to an owner, got %q", stored.OwnerID)
	}
	if subs, err := svc.SubscriptionsForSubscriber(ctx, caller.ID); err != nil || len(subs) != 0 {
		t.Fatalf("a refused request must not store a subscription, got %+v (err %v)", subs, err)
	}

	// The next request names another workspace and must bind that identity.
	accepted, err := svc.CreateSubscription(ctx, model.Subscription{
		Mode:               model.SubscriptionModeNewSession,
		CreatedBySessionID: caller.ID,
		App:                "github",
		Enabled:            true,
		NewSessionSetup:    &model.NewSessionSetup{Runtime: testRuntimeID, Harness: "omp", Workspace: "/tmp/accepted-ws", Instruction: "handle the issue"},
	})
	if err != nil {
		t.Fatalf("a valid request must still be accepted, got %v", err)
	}
	want := stableOwnerID("omp", "/tmp/accepted-ws")
	if accepted.OwnerID != want {
		t.Fatalf("expected the accepted launch context to own the subscription, got %q want %q", accepted.OwnerID, want)
	}
	stored, err = svc.Subscriber(ctx, caller.ID)
	if err != nil {
		t.Fatalf("failed to re-read the caller: %v", err)
	}
	if stored.OwnerID != want {
		t.Fatalf("expected the caller to be bound to %q, got %q", want, stored.OwnerID)
	}
}

// TestUnboundSessionsWithoutWorkspaceShareNoOwnerIdentity verifies that a launch
// context missing its workspace yields no identity at all: a harness alone must never
// collapse two unbound callers onto one shared placeholder owner, through which either
// could discover and cancel the other's durable subscriptions. The workspace a request
// actually names is what separates the identities.
func TestUnboundSessionsWithoutWorkspaceShareNoOwnerIdentity(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-core-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	svc, err := New(ctx, Options{DataDir: tmpDir, Runtimes: newRuntimeStub()})
	if err != nil {
		t.Fatalf("failed to create core service: %v", err)
	}
	defer svc.Close()

	// Two callers that name one harness and no workspace own nothing yet.
	first, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_omp_first", Title: "OMP", Harness: "omp"})
	if err != nil {
		t.Fatalf("failed to register the first session: %v", err)
	}
	second, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_omp_second", Title: "OMP", Harness: "omp"})
	if err != nil {
		t.Fatalf("failed to register the second session: %v", err)
	}
	if first.OwnerID != "" || second.OwnerID != "" {
		t.Fatalf("a launch context without a workspace must derive no identity, got %q and %q", first.OwnerID, second.OwnerID)
	}
	if stableOwnerID("omp", "") != "" {
		t.Fatalf("an empty workspace must not be canonicalized into an identity")
	}
	if stableOwnerID("omp", "/tmp/ws-first") != stableOwnerID("omp", "/tmp/ws-first/") {
		t.Fatalf("two spellings of one accepted workspace must be one identity")
	}

	// A request that names no workspace cannot become an owner either: it is refused
	// rather than bound to a placeholder, and it stores nothing.
	if _, err := svc.CreateSubscription(ctx, model.Subscription{
		Mode:               model.SubscriptionModeNewSession,
		CreatedBySessionID: first.ID,
		App:                "github",
		Enabled:            true,
		NewSessionSetup:    &model.NewSessionSetup{Runtime: testRuntimeID, Harness: "omp", Instruction: "watch"},
	}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("a request without a workspace must be refused, got %v", err)
	}
	if subs, err := svc.SubscriptionsForSubscriber(ctx, first.ID); err != nil || len(subs) != 0 {
		t.Fatalf("a refused request must store nothing, got %+v (err %v)", subs, err)
	}
	if stored, err := svc.Subscriber(ctx, first.ID); err != nil || stored.OwnerID != "" {
		t.Fatalf("a refused request must not bind its caller, got %+v (err %v)", stored, err)
	}

	// The workspaces the two callers name separate them, and neither owner's records
	// are visible to the other.
	firstSub, err := svc.CreateSubscription(ctx, model.Subscription{
		Mode:               model.SubscriptionModeNewSession,
		CreatedBySessionID: first.ID,
		App:                "github",
		Enabled:            true,
		NewSessionSetup:    &model.NewSessionSetup{Runtime: testRuntimeID, Harness: "omp", Workspace: "/tmp/ws-first", Instruction: "watch"},
	})
	if err != nil {
		t.Fatalf("the first caller must be able to name a workspace: %v", err)
	}
	secondSub, err := svc.CreateSubscription(ctx, model.Subscription{
		Mode:               model.SubscriptionModeNewSession,
		CreatedBySessionID: second.ID,
		App:                "github",
		Enabled:            true,
		NewSessionSetup:    &model.NewSessionSetup{Runtime: testRuntimeID, Harness: "omp", Workspace: "/tmp/ws-second", Instruction: "watch"},
	})
	if err != nil {
		t.Fatalf("the second caller must be able to name a workspace: %v", err)
	}
	if firstSub.OwnerID == "" || secondSub.OwnerID == "" || firstSub.OwnerID == secondSub.OwnerID {
		t.Fatalf("different workspaces must be different owners, got %q and %q", firstSub.OwnerID, secondSub.OwnerID)
	}
	if bound, err := svc.Subscriber(ctx, first.ID); err != nil || bound.OwnerID != firstSub.OwnerID {
		t.Fatalf("the accepted request must bind its caller to %q, got %+v (err %v)", firstSub.OwnerID, bound, err)
	}
	for _, tc := range []struct {
		sessionID string
		sub       model.Subscription
	}{
		{first.ID, firstSub},
		{second.ID, secondSub},
	} {
		owned, err := svc.SubscriptionsForSubscriber(ctx, tc.sessionID)
		if err != nil || len(owned) != 1 || owned[0].ID != tc.sub.ID {
			t.Fatalf("session %s must discover exactly its own durable record, got %+v (err %v)", tc.sessionID, owned, err)
		}
		listed, err := svc.Subscriptions(ctx, tc.sub.OwnerID)
		if err != nil || len(listed) != 1 || listed[0].ID != tc.sub.ID {
			t.Fatalf("owner %q must hold exactly its own record, got %+v (err %v)", tc.sub.OwnerID, listed, err)
		}
	}

	// Cancelling one owner's durable leaves the other's untouched.
	if err := svc.CancelSubscription(ctx, firstSub.ID); err != nil {
		t.Fatalf("failed to cancel the first subscription: %v", err)
	}
	if owned, err := svc.SubscriptionsForSubscriber(ctx, second.ID); err != nil || len(owned) != 1 || owned[0].ID != secondSub.ID {
		t.Fatalf("cancelling one owner's durable must not touch another's, got %+v (err %v)", owned, err)
	}
}

// TestMigratedSessionReconnectRestoresOwner verifies that a session row written before
// owner_id existed - exactly the state the migration leaves behind - reconnects with a
// usable stable identity derived from the launch context the row already carries, so the
// instruction-only new-session request its plugin tools send still succeeds.
func TestMigratedSessionReconnectRestoresOwner(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-core-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	svc, err := New(ctx, Options{DataDir: tmpDir, Runtimes: newRuntimeStub()})
	if err != nil {
		t.Fatalf("failed to create core service: %v", err)
	}
	defer svc.Close()

	registered, err := svc.RegisterSession(ctx, model.Subscriber{
		ID:        "sess_migrated",
		Title:     "OMP Session",
		Harness:   "omp",
		Workspace: "/tmp/migrated-ws",
	})
	if err != nil {
		t.Fatalf("failed to register the session: %v", err)
	}
	// The migration adds owner_id without populating the rows that already existed.
	if _, err := svc.db.ExecContext(ctx, `UPDATE subscribers SET owner_id = NULL WHERE id = ?`, registered.ID); err != nil {
		t.Fatalf("failed to simulate the migrated row: %v", err)
	}

	reconnected, err := svc.RegisterSession(ctx, model.Subscriber{
		ID:             registered.ID,
		Title:          "OMP Session",
		Harness:        "omp",
		Workspace:      "/tmp/migrated-ws",
		LaunchSettings: &model.AgentSettings{Runtime: testRuntimeID, Harness: "omp", Workspace: "/tmp/migrated-ws"},
		LaunchBound:    true,
	})
	if err != nil {
		t.Fatalf("reconnect must restore a usable identity, got %v", err)
	}
	if reconnected.OwnerID == "" {
		t.Fatalf("a migrated session must derive a stable identity from its restored context, got %+v", reconnected)
	}

	// The instruction-only request a plugin sends names no setup fields of its own.
	sub, err := svc.CreateSubscription(ctx, model.Subscription{
		Mode:               model.SubscriptionModeNewSession,
		CreatedBySessionID: reconnected.ID,
		App:                "github",
		Enabled:            true,
		NewSessionSetup:    &model.NewSessionSetup{Instruction: "handle the issue"},
	})
	if err != nil {
		t.Fatalf("a migrated session must still create its instruction-only subscription, got %v", err)
	}
	if sub.OwnerID != reconnected.OwnerID {
		t.Fatalf("the record must belong to the restored identity %q, got %q", reconnected.OwnerID, sub.OwnerID)
	}
	if sub.NewSessionSetup.Harness != "omp" || sub.NewSessionSetup.Workspace != "/tmp/migrated-ws" {
		t.Fatalf("expected the restored context as the launch setup, got %+v", sub.NewSessionSetup)
	}

	// The binding is persisted, so a later session of the same context is the same
	// identity and discovers the durable subscription.
	stored, err := svc.Subscriber(ctx, registered.ID)
	if err != nil {
		t.Fatalf("failed to re-read the session: %v", err)
	}
	if stored.OwnerID != reconnected.OwnerID {
		t.Fatalf("the restored identity must persist, got %q want %q", stored.OwnerID, reconnected.OwnerID)
	}
	later, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_migrated_later", Title: "OMP Session", Harness: "omp", Workspace: "/tmp/migrated-ws"})
	if err != nil {
		t.Fatalf("failed to register the later session: %v", err)
	}
	if later.OwnerID != reconnected.OwnerID {
		t.Fatalf("a later session of the same context must be the same identity, got %q want %q", later.OwnerID, reconnected.OwnerID)
	}
	if subs, err := svc.SubscriptionsForSubscriber(ctx, later.ID); err != nil || len(subs) != 1 || subs[0].ID != sub.ID {
		t.Fatalf("the later session must discover the durable subscription, got %+v (err %v)", subs, err)
	}
}

// TestManagedRegistrationInheritsFrozenLaunchArguments verifies that a session
// registered against the trigger that launched it inherits the launch arguments the
// trigger froze, not the Agent settings as they are now, so the subscriptions it creates
// keep launching the way its caller was launched.
func TestManagedRegistrationInheritsFrozenLaunchArguments(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-core-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	svc, err := New(ctx, Options{DataDir: tmpDir, Runtimes: newRuntimeStub()})
	if err != nil {
		t.Fatalf("failed to create core service: %v", err)
	}
	defer svc.Close()

	const owner = "agent_frozen_args"
	const workspace = "/tmp/frozen-ws"
	frozenArgs := []string{"--model", "frozen"}
	if err := svc.PutAgent(ctx, model.Subscriber{ID: owner, Title: "Agent"}, model.AgentSettings{Runtime: testRuntimeID, Harness: "omp", Workspace: workspace, Args: frozenArgs}); err != nil {
		t.Fatalf("failed to put agent: %v", err)
	}
	sub := subscribeNewSession(t, svc, owner, model.Subscription{
		App:             "github",
		NewSessionSetup: &model.NewSessionSetup{Harness: "omp", Workspace: workspace, Instruction: "handle"},
	})
	if !sameStrings(sub.NewSessionSetup.Args, frozenArgs) {
		t.Fatalf("expected the creation-time snapshot to carry the launch arguments, got %+v", sub.NewSessionSetup)
	}

	// The Agent's settings change after the subscription, and therefore after the
	// trigger, recorded its own snapshot.
	if err := svc.PutAgent(ctx, model.Subscriber{ID: owner, Title: "Agent"}, model.AgentSettings{Runtime: testRuntimeID, Harness: "omp", Workspace: workspace, Args: []string{"--model", "changed"}}); err != nil {
		t.Fatalf("failed to put agent: %v", err)
	}
	if _, err := svc.Ingest(ctx, model.Event{AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "issue",
		Summary: model.Summary{Title: "Issue", Body: "x"},
		Data:    json.RawMessage(`{}`)}); err != nil {
		t.Fatalf("failed to ingest: %v", err)
	}
	time.Sleep(150 * time.Millisecond)
	trgs, err := svc.Triggers(ctx, owner)
	if err != nil || len(trgs) != 1 || trgs[0].SubscriptionID != sub.ID {
		t.Fatalf("expected one trigger for the subscription, got %+v (err %v)", trgs, err)
	}

	// The launched session registers its plugin binding only: harness and workspace,
	// never the arguments.
	registrant, err := svc.RegisterSession(ctx, model.Subscriber{
		ID:             "sess_managed_args",
		Harness:        "omp",
		Workspace:      workspace,
		TriggerID:      trgs[0].ID,
		LaunchSettings: &model.AgentSettings{Harness: "omp", Workspace: workspace},
		LaunchBound:    true,
	})
	if err != nil {
		t.Fatalf("failed to register the managed session: %v", err)
	}
	if registrant.OwnerID != owner {
		t.Fatalf("a managed session belongs to the subscription owner %q, got %q", owner, registrant.OwnerID)
	}
	if registrant.LaunchSettings == nil || !sameStrings(registrant.LaunchSettings.Args, frozenArgs) {
		t.Fatalf("the managed session must inherit the frozen launch arguments %+v, got %+v", frozenArgs, registrant.LaunchSettings)
	}

	// A subscription created inside that session inherits the same frozen arguments.
	inner, err := svc.CreateSubscription(ctx, model.Subscription{
		Mode:               model.SubscriptionModeNewSession,
		CreatedBySessionID: registrant.ID,
		App:                "github",
		Enabled:            true,
		NewSessionSetup:    &model.NewSessionSetup{Instruction: "handle the follow-up"},
	})
	if err != nil {
		t.Fatalf("failed to create the follow-up subscription: %v", err)
	}
	if !sameStrings(inner.NewSessionSetup.Args, frozenArgs) {
		t.Fatalf("a subscription created in a managed session must keep the launch arguments that started it %+v, got %+v", frozenArgs, inner.NewSessionSetup.Args)
	}
}

// TestManagedRegistrationKeepsEmptyFrozenLaunchArguments verifies the other direction
// of the same inheritance rule: an empty launch argv is a fact about the launch a
// subscription froze, not a missing value, so a session started from it keeps the empty
// arguments and the subscription it creates does not acquire a live Agent default that
// never started the session.
func TestManagedRegistrationKeepsEmptyFrozenLaunchArguments(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-core-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	svc, err := New(ctx, Options{DataDir: tmpDir, Runtimes: newRuntimeStub()})
	if err != nil {
		t.Fatalf("failed to create core service: %v", err)
	}
	defer svc.Close()

	const owner = "agent_empty_args"
	const workspace = "/tmp/empty-args-ws"
	if err := svc.PutAgent(ctx, model.Subscriber{ID: owner, Title: "Agent"}, model.AgentSettings{Runtime: testRuntimeID, Harness: "omp", Workspace: workspace}); err != nil {
		t.Fatalf("failed to put agent: %v", err)
	}
	sub := subscribeNewSession(t, svc, owner, model.Subscription{
		App:             "github",
		NewSessionSetup: &model.NewSessionSetup{Harness: "omp", Workspace: workspace, Instruction: "handle"},
	})
	if len(sub.NewSessionSetup.Args) != 0 {
		t.Fatalf("expected the frozen snapshot to carry no launch arguments, got %+v", sub.NewSessionSetup)
	}

	// The Agent's settings gain a default after the subscription, and therefore after
	// the trigger, recorded its own snapshot.
	if err := svc.PutAgent(ctx, model.Subscriber{ID: owner, Title: "Agent"}, model.AgentSettings{Runtime: testRuntimeID, Harness: "omp", Workspace: workspace, Args: []string{"--model", "default"}}); err != nil {
		t.Fatalf("failed to put agent: %v", err)
	}
	if _, err := svc.Ingest(ctx, model.Event{AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "issue",
		Summary: model.Summary{Title: "Issue", Body: "x"},
		Data:    json.RawMessage(`{}`)}); err != nil {
		t.Fatalf("failed to ingest: %v", err)
	}
	time.Sleep(150 * time.Millisecond)
	trgs, err := svc.Triggers(ctx, owner)
	if err != nil || len(trgs) != 1 || trgs[0].SubscriptionID != sub.ID {
		t.Fatalf("expected one trigger for the subscription, got %+v (err %v)", trgs, err)
	}

	registrant, err := svc.RegisterSession(ctx, model.Subscriber{
		ID:             "sess_managed_empty_args",
		Harness:        "omp",
		Workspace:      workspace,
		TriggerID:      trgs[0].ID,
		LaunchSettings: &model.AgentSettings{Harness: "omp", Workspace: workspace},
		LaunchBound:    true,
	})
	if err != nil {
		t.Fatalf("failed to register the managed session: %v", err)
	}
	if registrant.LaunchSettings == nil || len(registrant.LaunchSettings.Args) != 0 {
		t.Fatalf("the managed session must keep the empty launch arguments it was started with, got %+v", registrant.LaunchSettings)
	}

	inner, err := svc.CreateSubscription(ctx, model.Subscription{
		Mode:               model.SubscriptionModeNewSession,
		CreatedBySessionID: registrant.ID,
		App:                "github",
		Enabled:            true,
		NewSessionSetup:    &model.NewSessionSetup{Instruction: "handle the follow-up"},
	})
	if err != nil {
		t.Fatalf("failed to create the follow-up subscription: %v", err)
	}
	if len(inner.NewSessionSetup.Args) != 0 {
		t.Fatalf("a subscription created in a managed session must keep its empty launch arguments, got %+v", inner.NewSessionSetup.Args)
	}
}

// TestBoundSessionEnforcesRegisteredContextWithoutLaunchSettings verifies that a
// launch-bound session owns its harness and workspace even when it registered no launch
// settings, or only a partial binding: an override is refused and stores nothing, while
// a setup that contradicts nothing resolves from the registered context.
func TestBoundSessionEnforcesRegisteredContextWithoutLaunchSettings(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-core-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	svc, err := New(ctx, Options{DataDir: tmpDir, Runtimes: newRuntimeStub()})
	if err != nil {
		t.Fatalf("failed to create core service: %v", err)
	}
	defer svc.Close()

	bare, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_bound_bare", Title: "Plugin", Harness: "omp", Workspace: "/tmp/bound-bare", LaunchBound: true})
	if err != nil {
		t.Fatalf("failed to register the bound session: %v", err)
	}
	partial, err := svc.RegisterSession(ctx, model.Subscriber{
		ID:             "sess_bound_partial",
		Title:          "Plugin",
		Harness:        "pi",
		Workspace:      "/tmp/bound-partial",
		LaunchSettings: &model.AgentSettings{Workspace: "/tmp/bound-partial"},
		LaunchBound:    true,
	})
	if err != nil {
		t.Fatalf("failed to register the partially bound session: %v", err)
	}

	overrides := []struct{ name, sessionID, harness, workspace string }{
		{"harness override without launch settings", bare.ID, "dsh", "/tmp/bound-bare"},
		{"workspace override without launch settings", bare.ID, "omp", "/tmp/bound-other"},
		{"harness override with partial launch settings", partial.ID, "dsh", "/tmp/bound-partial"},
		{"workspace override with partial launch settings", partial.ID, "pi", "/tmp/bound-other"},
	}
	for _, tc := range overrides {
		_, err := svc.CreateSubscription(ctx, model.Subscription{
			Mode:               model.SubscriptionModeNewSession,
			CreatedBySessionID: tc.sessionID,
			App:                "github",
			Enabled:            true,
			NewSessionSetup:    &model.NewSessionSetup{Harness: tc.harness, Workspace: tc.workspace, Instruction: "handle"},
		})
		if !errors.Is(err, ErrInvalid) {
			t.Fatalf("%s: expected ErrInvalid, got %v", tc.name, err)
		}
	}
	for _, id := range []string{bare.ID, partial.ID} {
		if subs, err := svc.SubscriptionsForSubscriber(ctx, id); err != nil || len(subs) != 0 {
			t.Fatalf("a refused override must not be stored, got %+v (err %v)", subs, err)
		}
	}

	accepted, err := svc.CreateSubscription(ctx, model.Subscription{
		Mode:               model.SubscriptionModeNewSession,
		CreatedBySessionID: bare.ID,
		App:                "github",
		Enabled:            true,
		NewSessionSetup:    &model.NewSessionSetup{Runtime: testRuntimeID, Instruction: "handle"},
	})
	if err != nil {
		t.Fatalf("a non-conflicting setup must still be accepted, got %v", err)
	}
	if accepted.NewSessionSetup.Harness != "omp" || accepted.NewSessionSetup.Workspace != "/tmp/bound-bare" {
		t.Fatalf("expected the setup to resolve from the registered context, got %+v", accepted.NewSessionSetup)
	}
}

// TestUnknownHarnessRejectedBeforeAnyWrite verifies the runtime capability boundary: a
// harness the named runtime does not declare could never become a launch, so it is a
// caller error refused before the subscription, its revision or any owner binding
// exists, while a runtime that declares no harnesses accepts the harness it is asked
// for.
func TestUnknownHarnessRejectedBeforeAnyWrite(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-core-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	runtimes := &stubRuntimes{specs: []model.RuntimeSpec{
		stubRuntimeSpec(testRuntimeID, "omp"),
		stubRuntimeSpec("inbox-runtime"),
	}}
	svc, err := New(ctx, Options{DataDir: tmpDir, Runtimes: runtimes})
	if err != nil {
		t.Fatalf("failed to create core service: %v", err)
	}
	defer svc.Close()

	// The caller has no identity of its own, so an accepted request would bind it to
	// the identity its setup derives.
	caller, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_unknown_harness", Title: "Caller"})
	if err != nil {
		t.Fatalf("failed to register the caller: %v", err)
	}
	_, err = svc.CreateSubscription(ctx, model.Subscription{
		Mode:               model.SubscriptionModeNewSession,
		CreatedBySessionID: caller.ID,
		App:                "github",
		Enabled:            true,
		NewSessionSetup:    &model.NewSessionSetup{Runtime: testRuntimeID, Harness: "dsh", Workspace: "/tmp/unknown-ws", Instruction: "handle"},
	})
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("a harness the named runtime does not declare must be refused, got %v", err)
	}
	if !strings.Contains(err.Error(), "dsh") {
		t.Fatalf("the refusal must name the harness the runtime cannot launch, got %v", err)
	}
	if subs, err := svc.SubscriptionsForSubscriber(ctx, caller.ID); err != nil || len(subs) != 0 {
		t.Fatalf("a refused harness must not store a subscription, got %+v (err %v)", subs, err)
	}
	stored, err := svc.Subscriber(ctx, caller.ID)
	if err != nil {
		t.Fatalf("failed to re-read the caller: %v", err)
	}
	if stored.OwnerID != "" {
		t.Fatalf("a refused harness must not bind an owner, got %q", stored.OwnerID)
	}

	// A runtime that declares no harnesses accepts the harness it is asked for, so
	// the snapshot is recorded as a real launch intent.
	accepted, err := svc.CreateSubscription(ctx, model.Subscription{
		Mode:               model.SubscriptionModeNewSession,
		CreatedBySessionID: caller.ID,
		App:                "github",
		Enabled:            true,
		NewSessionSetup:    &model.NewSessionSetup{Runtime: "inbox-runtime", Harness: "cursor", Workspace: "/tmp/unknown-ws", Instruction: "handle"},
	})
	if err != nil {
		t.Fatalf("a runtime that declares no harnesses must accept the requested harness, got %v", err)
	}
	if accepted.NewSessionSetup.Runtime != "inbox-runtime" || accepted.NewSessionSetup.Harness != "cursor" {
		t.Fatalf("expected the explicitly named runtime and harness recorded, got %+v", accepted.NewSessionSetup)
	}

	// A snapshot that names no runtime at all cannot become a session. This needs a
	// caller that can inherit nothing: the request above bound its caller to a
	// Runtime-bearing owner, so a second, fresh unbound caller - no launch context
	// and no owner of its own - is the only one that proves the missing target is
	// rejected on its own.
	fresh, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_unknown_harness_bare", Title: "Caller"})
	if err != nil {
		t.Fatalf("failed to register the second caller: %v", err)
	}
	if fresh.OwnerID != "" {
		t.Fatalf("a caller with no launch context must have no derived identity, got %q", fresh.OwnerID)
	}
	if _, err := svc.CreateSubscription(ctx, model.Subscription{
		Mode:               model.SubscriptionModeNewSession,
		CreatedBySessionID: fresh.ID,
		App:                "github",
		Enabled:            true,
		NewSessionSetup:    &model.NewSessionSetup{Harness: "omp", Workspace: "/tmp/unknown-ws", Instruction: "handle"},
	}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("a snapshot without a runtime target must be refused, got %v", err)
	}
	if subs, err := svc.SubscriptionsForSubscriber(ctx, fresh.ID); err != nil || len(subs) != 0 {
		t.Fatalf("a refused snapshot must not store a subscription, got %+v (err %v)", subs, err)
	}
	reloaded, err := svc.Subscriber(ctx, fresh.ID)
	if err != nil {
		t.Fatalf("failed to re-read the second caller: %v", err)
	}
	if reloaded.OwnerID != "" {
		t.Fatalf("a refused snapshot must not bind the caller to an owner, got %q", reloaded.OwnerID)
	}
}

// TestTriggerNotificationInitializedOncePerAssociation verifies the notification
// lifecycle of a launched session: the trigger that launched it announces its event
// exactly once, on the first association, and a later registration of the same session
// - a reconnect after amg_open cleared the state, and whatever merge key the event
// carries - neither re-adds the notification nor marks the event replaced.
func TestTriggerNotificationInitializedOncePerAssociation(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-core-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	runtimes := newRuntimeStub()
	svc, err := New(ctx, Options{DataDir: tmpDir, Runtimes: runtimes})
	if err != nil {
		t.Fatalf("failed to create core service: %v", err)
	}
	defer svc.Close()

	const owner = "agent_trigger_notify"
	const workspace = "/tmp/trigger-notify-ws"
	const launchedSession = "sess_trigger_notified"
	if err := svc.PutAgent(ctx, model.Subscriber{ID: owner, Title: "Agent"}, model.AgentSettings{Harness: "omp", Workspace: workspace}); err != nil {
		t.Fatalf("failed to put agent: %v", err)
	}
	sub := subscribeNewSession(t, svc, owner, model.Subscription{
		App:             "github",
		EnableNotify:    true,
		NewSessionSetup: &model.NewSessionSetup{Harness: "omp", Workspace: workspace, Instruction: "investigate"},
	})

	// The launch registers its session while the trigger is still launching, which is
	// the first association of that session with that trigger.
	runtimes.createCb = registerOnTrigger(t, svc, launchedSession)

	evt, err := svc.Ingest(ctx, model.Event{AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "issue",
		MergeKey: "github:issue:acme/amg:61",
		Summary:  model.Summary{Title: "Needs attention", Body: "x"},
		Data:     json.RawMessage(`{}`)})
	if err != nil {
		t.Fatalf("failed to ingest: %v", err)
	}
	time.Sleep(150 * time.Millisecond)

	notifs, err := svc.Notifications(ctx, launchedSession)
	if err != nil || len(notifs) != 1 || notifs[0].EventID != evt.ID {
		t.Fatalf("expected exactly one notification for the trigger event, got %+v (err %v)", notifs, err)
	}
	initial := notifs[0]

	trgs, err := svc.Triggers(ctx, owner)
	if err != nil || len(trgs) != 1 || trgs[0].SubscriptionID != sub.ID || trgs[0].SessionID != launchedSession {
		t.Fatalf("expected the trigger linked to the launched session, got %+v (err %v)", trgs, err)
	}
	triggerID := trgs[0].ID

	// A reconnect of the same session must keep exactly the notification it already
	// has: same row, never a replacement.
	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: launchedSession, Title: "Launched Session", TriggerID: triggerID}); err != nil {
		t.Fatalf("failed to re-register the launched session: %v", err)
	}
	notifs, err = svc.Notifications(ctx, launchedSession)
	if err != nil || len(notifs) != 1 || notifs[0].ID != initial.ID {
		t.Fatalf("a reconnect must keep the one notification it already has, got %+v (err %v)", notifs, err)
	}
	detail, err := svc.Detail(ctx, launchedSession, evt.ID, false)
	if err != nil {
		t.Fatalf("failed to read the launched session detail: %v", err)
	}
	if detail.State.NotificationReplaced {
		t.Fatalf("a reconnect must not mark the trigger event replaced, got %+v", detail.State)
	}

	// Opening the event clears the notification and the unread state for this session.
	if _, err := svc.Detail(ctx, launchedSession, evt.ID, true); err != nil {
		t.Fatalf("failed to open the event in the launched session: %v", err)
	}
	notifs, err = svc.Notifications(ctx, launchedSession)
	if err != nil || len(notifs) != 0 {
		t.Fatalf("opening the event must clear its notification, got %+v (err %v)", notifs, err)
	}

	// A reconnect after that clear must not re-add the notification, and - because the
	// event carries a merge key - must not mark the cleared event replaced either.
	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: launchedSession, Title: "Launched Session", TriggerID: triggerID}); err != nil {
		t.Fatalf("failed to re-register the launched session: %v", err)
	}
	notifs, err = svc.Notifications(ctx, launchedSession)
	if err != nil || len(notifs) != 0 {
		t.Fatalf("a reconnect must not re-add a cleared notification, got %+v (err %v)", notifs, err)
	}
	detail, err = svc.Detail(ctx, launchedSession, evt.ID, false)
	if err != nil {
		t.Fatalf("failed to read the launched session detail: %v", err)
	}
	if !detail.State.Seen || !detail.State.NotificationCleared {
		t.Fatalf("the cleared state of the launched session must survive the reconnect, got %+v", detail.State)
	}
	if detail.State.NotificationReplaced {
		t.Fatalf("a reconnect must not mark the cleared trigger event replaced, got %+v", detail.State)
	}
}

func TestMigrateSubscriptionMessagePaths(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-core-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	svc, err := New(ctx, Options{DataDir: tmpDir})
	if err != nil {
		t.Fatalf("failed to start svc: %v", err)
	}
	defer svc.Close()

	now := time.Now().UTC()
	// Seed an agent_message subscription with legacy data.content filter
	legacyFilters := `[{"path":"data.content","op":"eq","value":"urgent"}]`
	if _, err := svc.db.ExecContext(ctx, `
		INSERT INTO subscriptions (id, owner_id, app_id, channel, filters_json, notify, behaviors_json, instruction, enabled, created_at, enabled_at, revision, setup_json, mode)
		VALUES ('sub_legacy_msg', 'agent_test', 'agent_message', '', ?, 0, '[]', '', 1, ?, ?, 1, NULL, ?)
	`, legacyFilters, now, now, model.SubscriptionModeNewSession); err != nil {
		t.Fatalf("failed to seed subscription: %v", err)
	}
	if _, err := svc.db.ExecContext(ctx, `
		INSERT INTO subscription_revisions (subscription_id, revision, owner_id, app_id, channel, filters_json, notify, behaviors_json, instruction, enabled, setup_json, effective_at)
		VALUES ('sub_legacy_msg', 1, 'agent_test', 'agent_message', NULL, ?, 0, '[]', '', 1, NULL, ?)
	`, legacyFilters, now); err != nil {
		t.Fatalf("failed to seed revision: %v", err)
	}

	// Seed a github subscription with data.content filter (should NOT be migrated)
	githubFilters := `[{"path":"data.content","op":"eq","value":"something"}]`
	if _, err := svc.db.ExecContext(ctx, `
		INSERT INTO subscriptions (id, owner_id, app_id, channel, filters_json, notify, behaviors_json, instruction, enabled, created_at, enabled_at, revision, setup_json, mode)
		VALUES ('sub_github', 'agent_test', 'github', '', ?, 0, '[]', '', 1, ?, ?, 1, NULL, ?)
	`, githubFilters, now, now, model.SubscriptionModeNewSession); err != nil {
		t.Fatalf("failed to seed github subscription: %v", err)
	}
	if _, err := svc.db.ExecContext(ctx, `
		INSERT INTO subscription_revisions (subscription_id, revision, owner_id, app_id, channel, filters_json, notify, behaviors_json, instruction, enabled, setup_json, effective_at)
		VALUES ('sub_github', 1, 'agent_test', 'github', NULL, ?, 0, '[]', '', 1, NULL, ?)
	`, githubFilters, now); err != nil {
		t.Fatalf("failed to seed github revision: %v", err)
	}

	// Run migration
	if err := migrateSubscriptionMessagePaths(ctx, svc.db); err != nil {
		t.Fatalf("migrateSubscriptionMessagePaths failed: %v", err)
	}

	// Check agent_message subscription updated
	var updatedFilters string
	var updatedRev int
	if err := svc.db.QueryRowContext(ctx, `SELECT filters_json, revision FROM subscriptions WHERE id = 'sub_legacy_msg'`).Scan(&updatedFilters, &updatedRev); err != nil {
		t.Fatalf("failed to query updated subscription: %v", err)
	}
	if updatedRev != 2 {
		t.Fatalf("expected subscription revision 2, got %d", updatedRev)
	}
	if !strings.Contains(updatedFilters, "data.message.content") {
		t.Fatalf("expected filters to contain data.message.content, got %s", updatedFilters)
	}

	// Check historical revision 1 preserved and new revision 2 added
	var revCount int
	if err := svc.db.QueryRowContext(ctx, `SELECT count(*) FROM subscription_revisions WHERE subscription_id = 'sub_legacy_msg'`).Scan(&revCount); err != nil {
		t.Fatalf("failed to count revisions: %v", err)
	}
	if revCount != 2 {
		t.Fatalf("expected 2 revisions in subscription_revisions, got %d", revCount)
	}
	var rev1Filters, rev2Filters string
	if err := svc.db.QueryRowContext(ctx, `SELECT filters_json FROM subscription_revisions WHERE subscription_id = 'sub_legacy_msg' AND revision = 1`).Scan(&rev1Filters); err != nil {
		t.Fatalf("failed to query rev 1: %v", err)
	}
	if !strings.Contains(rev1Filters, "data.content") {
		t.Fatalf("expected rev 1 to preserve historical data.content, got %s", rev1Filters)
	}
	if err := svc.db.QueryRowContext(ctx, `SELECT filters_json FROM subscription_revisions WHERE subscription_id = 'sub_legacy_msg' AND revision = 2`).Scan(&rev2Filters); err != nil {
		t.Fatalf("failed to query rev 2: %v", err)
	}
	if !strings.Contains(rev2Filters, "data.message.content") {
		t.Fatalf("expected rev 2 to have data.message.content, got %s", rev2Filters)
	}

	// Check github subscription unchanged
	var ghFilters string
	var ghRev int
	if err := svc.db.QueryRowContext(ctx, `SELECT filters_json, revision FROM subscriptions WHERE id = 'sub_github'`).Scan(&ghFilters, &ghRev); err != nil {
		t.Fatalf("failed to query github subscription: %v", err)
	}
	if ghRev != 1 || !strings.Contains(ghFilters, "data.content") {
		t.Fatalf("github subscription should not have been modified: rev %d, filters %s", ghRev, ghFilters)
	}

	// Idempotency: running migration again does nothing
	if err := migrateSubscriptionMessagePaths(ctx, svc.db); err != nil {
		t.Fatalf("second migration run failed: %v", err)
	}
	var revCountAfter int
	if err := svc.db.QueryRowContext(ctx, `SELECT count(*) FROM subscription_revisions WHERE subscription_id = 'sub_legacy_msg'`).Scan(&revCountAfter); err != nil {
		t.Fatalf("failed to count revisions after second run: %v", err)
	}
	if revCountAfter != 2 {
		t.Fatalf("expected revision count to remain 2 after idempotency run, got %d", revCountAfter)
	}
}
