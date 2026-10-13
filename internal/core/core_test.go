package core

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/arcadia/amg/internal/model"
)

// mockLauncher implements model.Launcher for behavioral testing.
type mockLauncher struct {
	mu          sync.Mutex
	launches    []model.LaunchRequest
	launchErr   error
	launchCb    func(req model.LaunchRequest) (model.LaunchResult, error)
	notifs      []model.Notification
}

func (m *mockLauncher) Launch(ctx context.Context, req model.LaunchRequest) (model.LaunchResult, error) {
	m.mu.Lock()
	m.launches = append(m.launches, req)
	cb := m.launchCb
	err := m.launchErr
	m.mu.Unlock()

	if cb != nil {
		return cb(req)
	}
	if err != nil {
		return model.LaunchResult{}, err
	}
	return model.LaunchResult{
		SessionID: "sess_spawned_" + req.TriggerID,
		PID:       12345,
	}, nil
}

func (m *mockLauncher) Notify(ctx context.Context, sessionID string, notif model.Notification) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.notifs = append(m.notifs, notif)
	return nil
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
	_, err = svc.Subscribe(ctx, sess1.ID, model.Subscription{
		AppID:  "github",
		Notify: true,
	})
	if err != nil {
		t.Fatalf("failed to subscribe sess1: %v", err)
	}
	_, err = svc.Subscribe(ctx, sess2.ID, model.Subscription{
		AppID:  "github",
		Notify: true,
	})
	if err != nil {
		t.Fatalf("failed to subscribe sess2: %v", err)
	}

	// 3. Ingest an event
	evt, err := svc.Ingest(ctx, model.Event{
		AppID:   "github",
		Type:    "pull_request",
		Summary: model.Summary{Title: "PR #42", Body: "New feature"},
		Data:    json.RawMessage(`{"action":"opened","number":42}`),
	})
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
	_, _ = svc.Subscribe(ctx, sess.ID, model.Subscription{AppID: "github", Notify: true})

	// Ingest event 1 with MergeKey
	_, _ = svc.Ingest(ctx, model.Event{
		AppID:    "github",
		Type:     "ci_run",
		MergeKey: "pr_101",
		Summary:  model.Summary{Title: "CI Failed", Body: "Run 1 failed"},
	})

	// Ingest event 2 with same MergeKey
	_, _ = svc.Ingest(ctx, model.Event{
		AppID:    "github",
		Type:     "ci_run",
		MergeKey: "pr_101",
		Summary:  model.Summary{Title: "CI Passed", Body: "Run 2 passed"},
	})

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

	evt1, err := svc.Ingest(ctx, model.Event{
		AppID:    "linear",
		Type:     "issue_created",
		DedupKey: "issue_lin_99",
		Summary:  model.Summary{Title: "Bug 99", Body: "Fix alignment"},
	})
	if err != nil {
		t.Fatalf("failed to ingest first event: %v", err)
	}

	time.Sleep(10 * time.Millisecond)

	// Ingest identical dedup key
	evt2, err := svc.Ingest(ctx, model.Event{
		AppID:    "linear",
		Type:     "issue_created",
		DedupKey: "issue_lin_99",
		Summary:  model.Summary{Title: "Bug 99", Body: "Fix alignment (retry)"},
	})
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

// TestPersistentTriggerLifecycle verifies that when a persistent rule matches:
// 1. Trigger is created with launching state outside lock.
// 2. RegisterSession with trigger_id atomically associates the session and EventState.
// 3. Identical events do not fire duplicate triggers (trigger idempotency).
func TestPersistentTriggerLifecycle(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-core-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	launcher := &mockLauncher{}

	svc, err := New(ctx, Options{
		DataDir:  tmpDir,
		Launcher: launcher,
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

	// 2. Put Persistent Rule matching action = "reopen"
	rule, err := svc.PutRule(ctx, model.PersistentRule{
		AgentID: agentID,
		AppID:   "github",
		Conditions: []model.Condition{
			{Path: "data.action", Op: "eq", Value: json.RawMessage(`"reopen"`)},
		},
		Instruction: "Please investigate reopened PR",
		Enabled:     true,
	})
	if err != nil {
		t.Fatalf("failed to put rule: %v", err)
	}

	// Set launch callback that simulates OMP registration during launch
	launcher.launchCb = func(req model.LaunchRequest) (model.LaunchResult, error) {
		// New session registers itself with trigger ID
		_, regErr := svc.RegisterSession(context.Background(), model.Subscriber{
			ID:        "sess_omp_1",
			Title:     "OMP Session",
			TriggerID: req.TriggerID,
		})
		if regErr != nil {
			return model.LaunchResult{}, regErr
		}
		return model.LaunchResult{SessionID: "sess_omp_1", PID: 9999}, nil
	}

	// 3. Ingest matching event
	evt, err := svc.Ingest(ctx, model.Event{
		AppID:   "github",
		Type:    "pull_request",
		Summary: model.Summary{Title: "PR #10 Reopened", Body: "Reopened by user"},
		Data:    json.RawMessage(`{"action":"reopen"}`),
	})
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
		t.Fatalf("expected trigger status 'started', got %q", trgs[0].Status)
	}
	if trgs[0].SessionID != "sess_omp_1" {
		t.Fatalf("expected trigger session_id 'sess_omp_1', got %q", trgs[0].SessionID)
	}

	// 5. Verify that new session already has unread event state associated
	badges, err := svc.Apps(ctx, "sess_omp_1")
	if err != nil || len(badges) == 0 || badges[0].UnreadCount != 1 {
		t.Fatalf("expected spawned session to have unread count 1, got %+v", badges)
	}

	// 6. Ingest same event again or matching event: trigger idempotency per event_id + rule_id
	launcher.mu.Lock()
	initialLaunchCount := len(launcher.launches)
	launcher.mu.Unlock()

	_, _ = svc.Ingest(ctx, evt)
	time.Sleep(50 * time.Millisecond)

	launcher.mu.Lock()
	afterLaunchCount := len(launcher.launches)
	launcher.mu.Unlock()

	if afterLaunchCount != initialLaunchCount {
		t.Fatalf("expected no duplicate launch for same event and rule, was %d now %d", initialLaunchCount, afterLaunchCount)
	}
	_ = rule
}

// TestTriggerFailureVisibility verifies that when launch fails:
// 1. Error is recorded in trigger record.
// 2. Status is 'failed'.
// 3. Original event is preserved and failure is visible.
func TestTriggerFailureVisibility(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-core-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	launcher := &mockLauncher{
		launchErr: errors.New("omp binary not found in PATH"),
	}

	svc, err := New(ctx, Options{
		DataDir:  tmpDir,
		Launcher: launcher,
	})
	if err != nil {
		t.Fatalf("failed to create core service: %v", err)
	}
	defer svc.Close()

	agentID := "agent_fail_test"
	_ = svc.PutAgent(ctx, model.Subscriber{ID: agentID, Title: "Agent"}, model.AgentSettings{Harness: "omp"})
	_, _ = svc.PutRule(ctx, model.PersistentRule{
		AgentID: agentID,
		AppID:   "github",
		Enabled: true,
	})

	evt, err := svc.Ingest(ctx, model.Event{
		AppID:   "github",
		Type:    "ci",
		Summary: model.Summary{Title: "Build Fail", Body: "Logs"},
	})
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
	if trgs[0].Error != "omp binary not found in PATH" {
		t.Fatalf("expected error message recorded, got %q", trgs[0].Error)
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
	_, _ = svc.Subscribe(ctx, sess.ID, model.Subscription{AppID: "github", Notify: true})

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
// with the same DataDir, all subscribers, persistent rules, events, and states are restored.
func TestRestartRecovery(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-core-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()

	// 1. Initial service run
	svc1, err := New(ctx, Options{DataDir: tmpDir})
	if err != nil {
		t.Fatalf("failed to start svc1: %v", err)
	}

	agentID := "agent_recover"
	_ = svc1.PutAgent(ctx, model.Subscriber{ID: agentID, Title: "Recover Agent"}, model.AgentSettings{Harness: "omp"})
	rule, _ := svc1.PutRule(ctx, model.PersistentRule{AgentID: agentID, AppID: "github", Enabled: true})
	sess, _ := svc1.RegisterSession(ctx, model.Subscriber{ID: "sess_recover", Title: "Recover Session"})
	_, _ = svc1.Subscribe(ctx, sess.ID, model.Subscription{AppID: "github", Notify: true})

	evt, _ := svc1.Ingest(ctx, model.Event{
		AppID:   "github",
		Type:    "issue",
		Summary: model.Summary{Title: "Issue 1", Body: "Text"},
	})

	_ = svc1.Close()

	// 2. Reopen service on same DataDir
	svc2, err := New(ctx, Options{DataDir: tmpDir})
	if err != nil {
		t.Fatalf("failed to start svc2: %v", err)
	}
	defer svc2.Close()

	// Verify subscribers recovered
	subs, err := svc2.Subscribers(ctx)
	if err != nil || len(subs) < 2 {
		t.Fatalf("expected at least 2 subscribers recovered, got %d", len(subs))
	}

	// Verify persistent rules recovered
	rules, err := svc2.Rules(ctx, agentID)
	if err != nil || len(rules) != 1 || rules[0].ID != rule.ID {
		t.Fatalf("expected persistent rule recovered")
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
	dispatched  []model.BehaviorEvent
}

func (m *mockCatalog) Apps() []model.App { return m.apps }
func (m *mockCatalog) Validate(appID string, conditions []model.Condition) error {
	return m.validateErr
}
func (m *mockCatalog) Normalize(appID string, event model.Event) (model.Event, error) {
	return event, nil
}
func (m *mockCatalog) Recognize(ctx context.Context, headers map[string]string, body json.RawMessage) (model.Event, error) {
	return model.Event{}, nil
}
func (m *mockCatalog) Dispatch(ctx context.Context, be model.BehaviorEvent) error {
	m.dispatched = append(m.dispatched, be)
	return nil
}

// TestCatalogValidation verifies that PutRule and Subscribe strictly enforce
// platform Catalog.Validate schema rules, never swallowing validation errors.
func TestCatalogValidation(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "amg-core-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	cat := &mockCatalog{
		validateErr: errors.New("schema validation error: unknown field 'data.invalid'"),
	}

	svc, err := New(ctx, Options{
		DataDir: tmpDir,
		Catalog: cat,
	})
	if err != nil {
		t.Fatalf("failed to create core service: %v", err)
	}
	defer svc.Close()

	// 1. PutRule with invalid conditions should be rejected by Catalog.Validate
	_, err = svc.PutRule(ctx, model.PersistentRule{
		AgentID: "agent_1",
		AppID:   "github",
		Conditions: []model.Condition{
			{Path: "data.invalid", Op: "eq", Value: json.RawMessage(`"test"`)},
		},
		Enabled: true,
	})
	if err == nil || err.Error() != "schema validation error: unknown field 'data.invalid'" {
		t.Fatalf("expected validation error from PutRule, got %v", err)
	}

	// 2. Subscribe with invalid conditions should be rejected by Catalog.Validate
	sess, _ := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_v", Title: "Session"})
	_, err = svc.Subscribe(ctx, sess.ID, model.Subscription{
		AppID: "github",
		Conditions: []model.Condition{
			{Path: "data.invalid", Op: "eq", Value: json.RawMessage(`"test"`)},
		},
	})
	if err == nil || err.Error() != "schema validation error: unknown field 'data.invalid'" {
		t.Fatalf("expected validation error from Subscribe, got %v", err)
	}

	// 3. Clear validateErr: now PutRule and Subscribe succeed
	cat.validateErr = nil
	_, err = svc.PutRule(ctx, model.PersistentRule{
		AgentID: "agent_1",
		AppID:   "github",
		Conditions: []model.Condition{
			{Path: "data.action", Op: "eq", Value: json.RawMessage(`"opened"`)},
		},
		Enabled: true,
	})
	if err != nil {
		t.Fatalf("expected PutRule to succeed after validation passes, got %v", err)
	}

	_, err = svc.Subscribe(ctx, sess.ID, model.Subscription{
		AppID: "github",
		Conditions: []model.Condition{
			{Path: "data.action", Op: "eq", Value: json.RawMessage(`"opened"`)},
		},
	})
	if err != nil {
		t.Fatalf("expected Subscribe to succeed after validation passes, got %v", err)
	}
}

// TestConditionPathEnvelope verifies that condition paths match against the full
// Event envelope (such as 'type' or 'data.action') with no root fallback.
func TestConditionPathEnvelope(t *testing.T) {
	evt := model.Event{
		AppID: "github",
		Type:  "pull_request",
		Data:  json.RawMessage(`{"action":"opened","number":101}`),
	}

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
