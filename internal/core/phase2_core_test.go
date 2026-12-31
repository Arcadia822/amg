package core

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/arcadia/amg/pkg/model"
	nats "github.com/nats-io/nats.go"
)

func TestPutAgentValidatesReadableID(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, Options{DataDir: t.TempDir()})
	defer svc.Close()

	// Valid agent slugs (including dots like repo.luna).
	for _, id := range []string{"luna", "repo.luna", "team-alpha_1"} {
		if err := svc.PutAgent(ctx, model.Subscriber{ID: id, Title: "Agent"}, model.AgentSettings{Harness: "omp", Workspace: "/tmp/w"}); err != nil {
			t.Fatalf("PutAgent(%q) failed: %v", id, err)
		}
	}

	// Empty ID falls back to generated agent_<hex>.
	if err := svc.PutAgent(ctx, model.Subscriber{Title: "Generated"}, model.AgentSettings{Harness: "omp"}); err != nil {
		t.Fatalf("PutAgent(empty) failed: %v", err)
	}

	// Invalid IDs fail with ErrInvalid.
	for _, bad := range []string{"Repo.Luna", " bad", "bad ", "agent.luna", "inbox.main", "superseded:old", "session.s1", "channel:ops", "has space"} {
		if err := svc.PutAgent(ctx, model.Subscriber{ID: bad, Title: "Bad"}, model.AgentSettings{Harness: "omp"}); !errors.Is(err, ErrInvalid) {
			t.Errorf("PutAgent(%q) err = %v, want ErrInvalid", bad, err)
		}
	}
}

func TestCreateGroupReadableIDAndAmbiguousClosedKey(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, Options{DataDir: t.TempDir()})
	defer svc.Close()

	sess, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_grp_1", Title: "S1"})
	if err != nil {
		t.Fatal(err)
	}

	// Invalid readable IDs rejected.
	for _, bad := range []string{"Group.1", "BadCap", "inbox.grp", " lead"} {
		if _, err := svc.CreateGroup(ctx, model.GroupCreateRequest{
			ID:      bad,
			Kind:    model.GroupKindPersistent,
			Members: []model.GroupMember{{Handle: "a", SessionID: sess.ID}},
		}); !errors.Is(err, ErrInvalid) {
			t.Errorf("CreateGroup(id=%q) err = %v, want ErrInvalid", bad, err)
		}
	}

	// Valid readable ID accepted; duplicate ID rejected with ErrConflict.
	g1, err := svc.CreateGroup(ctx, model.GroupCreateRequest{
		ID:      "design-review",
		Key:     "review-key",
		Kind:    model.GroupKindTemporary,
		Members: []model.GroupMember{{Handle: "a", SessionID: sess.ID}},
	})
	if err != nil || g1.ID != "design-review" {
		t.Fatalf("CreateGroup readable id failed: %+v (%v)", g1, err)
	}
	if _, err := svc.CreateGroup(ctx, model.GroupCreateRequest{
		ID:      "design-review",
		Kind:    model.GroupKindPersistent,
		Members: []model.GroupMember{{Handle: "a", SessionID: sess.ID}},
	}); !errors.Is(err, ErrConflict) {
		t.Fatalf("duplicate CreateGroup id err = %v, want ErrConflict", err)
	}

	// Close g1: single closed group still resolves by key.
	if _, err := svc.CloseGroup(ctx, g1.ID, "tester", "done"); err != nil {
		t.Fatal(err)
	}
	resolved, err := svc.GetGroup(ctx, "review-key")
	if err != nil || resolved.ID != g1.ID {
		t.Fatalf("expected single closed group %s, got %+v (%v)", g1.ID, resolved, err)
	}

	// Create and close a second group sharing the same key -> ErrAmbiguous.
	g2, err := svc.CreateGroup(ctx, model.GroupCreateRequest{
		ID:      "design-review-2",
		Key:     "review-key",
		Kind:    model.GroupKindTemporary,
		Members: []model.GroupMember{{Handle: "a", SessionID: sess.ID}},
	})
	if err != nil {
		t.Fatal(err)
	}
	// While g2 is active, key resolves uniquely to g2.
	active, err := svc.GetGroup(ctx, "review-key")
	if err != nil || active.ID != g2.ID {
		t.Fatalf("expected active group %s, got %+v (%v)", g2.ID, active, err)
	}
	if _, err := svc.CloseGroup(ctx, g2.ID, "tester", "done"); err != nil {
		t.Fatal(err)
	}
	_, err = svc.GetGroup(ctx, "review-key")
	if !errors.Is(err, ErrAmbiguous) {
		t.Fatalf("expected ErrAmbiguous for multiple closed groups with same key, got %v", err)
	}
	var amb *AmbiguousError
	if !errors.As(err, &amb) || len(amb.Candidates) != 2 {
		t.Fatalf("expected AmbiguousError with 2 candidates, got %#v", err)
	}
}

func TestResolveResource(t *testing.T) {
	ctx := context.Background()
	cat := &stubCatalog{apps: []model.App{
		{
			ID:      "feishu",
			Name:    "Feishu",
			Enabled: true,
			Resources: []model.AppResource{
				{ID: "feishu_bot_a", Name: "Ops Bot", Channel: "feishu.ops"},
				{ID: "feishu_bot_b", Name: "Alert Bot", Channel: "feishu.alerts"},
				{ID: "feishu_bot_c", Name: "Alert Bot", Channel: "feishu.alerts2"},
			},
		},
	}}
	svc := newTestService(t, Options{DataDir: t.TempDir(), Catalog: cat})
	defer svc.Close()

	// Exact resource_id.
	res, err := svc.ResolveResource(ctx, "feishu", "feishu_bot_a")
	if err != nil || res.ID != "feishu_bot_a" {
		t.Fatalf("exact id failed: %+v (%v)", res, err)
	}
	// Case-insensitive unique Name.
	res, err = svc.ResolveResource(ctx, "feishu", "ops bot")
	if err != nil || res.ID != "feishu_bot_a" {
		t.Fatalf("name lookup failed: %+v (%v)", res, err)
	}
	// Case-insensitive unique Channel across all apps.
	res, err = svc.ResolveResource(ctx, "", "FEISHU.ALERTS2")
	if err != nil || res.ID != "feishu_bot_c" {
		t.Fatalf("channel lookup failed: %+v (%v)", res, err)
	}
	// Ambiguous Name -> ErrAmbiguous with sorted candidate IDs.
	_, err = svc.ResolveResource(ctx, "feishu", "alert bot")
	if !errors.Is(err, ErrAmbiguous) {
		t.Fatalf("expected ErrAmbiguous, got %v", err)
	}
	var amb *AmbiguousError
	if !errors.As(err, &amb) || strings.Join(amb.Candidates, ",") != "feishu_bot_b,feishu_bot_c" {
		t.Fatalf("unexpected ambiguous error: %#v", amb)
	}
	// Not found.
	if _, err := svc.ResolveResource(ctx, "feishu", "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
}

func TestCreateSubscriptionReadableIDCollisions(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, Options{DataDir: t.TempDir(), Catalog: &stubCatalog{apps: []model.App{{ID: "github", Enabled: true}}}})
	defer svc.Close()

	s1, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_sub_1", Title: "S1"})
	if err != nil {
		t.Fatal(err)
	}
	s2, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_sub_2", Title: "S2"})
	if err != nil {
		t.Fatal(err)
	}

	s1Ctx := model.WithAccessContext(ctx, model.AccessContext{SessionID: s1.ID})
	s2Ctx := model.WithAccessContext(ctx, model.AccessContext{SessionID: s2.ID})

	// Invalid slug rejected.
	if _, err := svc.CreateSubscription(s1Ctx, model.Subscription{ID: "Bad.ID", App: "github", Mode: model.SubscriptionModeInSession}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected ErrInvalid for bad subscription id, got %v", err)
	}

	// Valid readable ID accepted.
	created, err := svc.CreateSubscription(s1Ctx, model.Subscription{ID: "my-gh-watch", App: "github", Mode: model.SubscriptionModeInSession, Enabled: true})
	if err != nil || created.ID != "my-gh-watch" {
		t.Fatalf("expected readable sub id, got %+v (%v)", created, err)
	}

	// Different session colliding on readable ID -> ErrForbidden.
	if _, err := svc.CreateSubscription(s2Ctx, model.Subscription{ID: "my-gh-watch", App: "github", Mode: model.SubscriptionModeInSession, Enabled: true}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("expected ErrForbidden on cross-owner sub id collision, got %v", err)
	}

	// Cancel -> session caller colliding on terminal tombstone -> ErrConflict.
	if err := svc.CancelSubscription(ctx, created.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.CreateSubscription(s1Ctx, model.Subscription{ID: "my-gh-watch", App: "github", Mode: model.SubscriptionModeInSession, Enabled: true}); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict for session caller reusing terminal sub id, got %v", err)
	}
}

func TestIngestOpDedupConflict(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, Options{DataDir: t.TempDir(), Catalog: &stubCatalog{apps: []model.App{{ID: "inbox", Enabled: true}}}})
	defer svc.Close()

	// 1. SQLite dedup path: op_* key with identical canonical payload replays idempotently.
	opKey := operationDedupKey("sess_a", "op-1")
	first, err := svc.Ingest(ctx, model.Event{
		AppID:    "inbox",
		Type:     "inbox.message",
		Channel:  "inbox.main",
		DedupKey: opKey,
		Data:     json.RawMessage(`{"b":2,"a":1}`),
	})
	if err != nil {
		t.Fatalf("first ingest failed: %v", err)
	}
	replayCtx := model.WithAccessContext(ctx, model.AccessContext{OperationID: "op-1"})
	replay, err := svc.Ingest(replayCtx, model.Event{
		AppID:    "inbox",
		Type:     "inbox.message",
		Channel:  "inbox.main",
		DedupKey: opKey,
		Data:     json.RawMessage(`{ "a": 1, "b": 2 }`),
	})
	if err != nil || replay.ID != first.ID {
		t.Fatalf("expected idempotent replay %s, got %s (%v)", first.ID, replay.ID, err)
	}
	// Different payload -> ErrConflict.
	if _, err := svc.Ingest(replayCtx, model.Event{
		AppID:    "inbox",
		Type:     "inbox.message",
		Channel:  "inbox.main",
		DedupKey: opKey,
		Data:     json.RawMessage(`{"a":1,"b":3}`),
	}); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict on modified op_* payload, got %v", err)
	}
	// Different target channel -> ErrConflict.
	if _, err := svc.Ingest(replayCtx, model.Event{
		AppID:    "inbox",
		Type:     "inbox.message",
		Channel:  "inbox.other",
		DedupKey: opKey,
		Data:     json.RawMessage(`{"a":1,"b":2}`),
	}); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict on modified op_* channel, got %v", err)
	}

	// 2. Inbox-scoped "<inboxID>:op_<64hex>" key also enforces 409 conflict.
	scopedOpKey := "ops-box:" + operationDedupKey("sess_a", "op-2")
	scopedFirst, err := svc.Ingest(ctx, model.Event{
		AppID:    "inbox",
		Type:     "inbox.message",
		Channel:  "inbox.ops-box",
		DedupKey: scopedOpKey,
		Data:     json.RawMessage(`{"message":{"content":"hello"}}`),
	})
	if err != nil {
		t.Fatalf("scoped first ingest failed: %v", err)
	}
	scopedReplay, err := svc.Ingest(ctx, model.Event{
		AppID:    "inbox",
		Type:     "inbox.message",
		Channel:  "inbox.ops-box",
		DedupKey: scopedOpKey,
		Data:     json.RawMessage(`{ "message": { "content": "hello" } }`),
	})
	if err != nil || scopedReplay.ID != scopedFirst.ID {
		t.Fatalf("expected scoped op replay %s, got %s (%v)", scopedFirst.ID, scopedReplay.ID, err)
	}
	if _, err := svc.Ingest(ctx, model.Event{
		AppID:    "inbox",
		Type:     "inbox.message",
		Channel:  "inbox.ops-box",
		DedupKey: scopedOpKey,
		Data:     json.RawMessage(`{"message":{"content":"changed"}}`),
	}); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict on scoped op_* payload mismatch, got %v", err)
	}

	// 3. JetStream pubAck.Duplicate path (row present in JS, absent from SQLite).
	jsOpKey := operationDedupKey("sess_a", "op-js-dup")
	jsOrig := model.Event{
		ID:         "evt_js_dup_1",
		AppID:      "inbox",
		Type:       "inbox.message",
		Channel:    "inbox.js",
		DedupKey:   jsOpKey,
		Data:       json.RawMessage(`{"msg":"original"}`),
		OccurredAt: time.Now().UTC(),
		ReceivedAt: time.Now().UTC(),
	}
	raw, _ := json.Marshal(jsOrig)
	jsMsg := nats.NewMsg("amg.events.inbox.inbox.message")
	jsMsg.Data = raw
	jsMsg.Header.Set("Nats-Msg-Id", "inbox:"+jsOpKey)
	if _, err := svc.js.PublishMsg(jsMsg); err != nil {
		t.Fatalf("seed jetstream duplicate: %v", err)
	}
	if _, err := svc.Ingest(ctx, model.Event{
		AppID:    "inbox",
		Type:     "inbox.message",
		Channel:  "inbox.js",
		DedupKey: jsOpKey,
		Data:     json.RawMessage(`{"msg":"tampered"}`),
	}); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict on JetStream duplicate mismatch, got %v", err)
	}

	// 4. Ordinary non-op_* webhook dedup_key continues silent dedup.
	wh1, err := svc.Ingest(ctx, model.Event{
		AppID:    "inbox",
		Type:     "inbox.message",
		Channel:  "inbox.wh",
		DedupKey: "webhook-123",
		Data:     json.RawMessage(`{"v":1}`),
	})
	if err != nil {
		t.Fatalf("webhook first ingest failed: %v", err)
	}
	wh2, err := svc.Ingest(ctx, model.Event{
		AppID:    "inbox",
		Type:     "inbox.message",
		Channel:  "inbox.wh",
		DedupKey: "webhook-123",
		Data:     json.RawMessage(`{"v":2}`),
	})
	if err != nil || wh2.ID != wh1.ID {
		t.Fatalf("expected ordinary webhook silent dedup to return %s, got %s (%v)", wh1.ID, wh2.ID, err)
	}
}

func TestTraceCrossTableAndSessionScoping(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, Options{DataDir: t.TempDir(), Catalog: &stubCatalog{apps: []model.App{{ID: "github", Enabled: true}}}})
	defer svc.Close()

	s1, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_trace_1", OwnerID: "owner_t1", Title: "T1"})
	if err != nil {
		t.Fatal(err)
	}
	s2, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_trace_2", OwnerID: "owner_t2", Title: "T2"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.CreateSubscription(ctx, model.Subscription{
		ID:           "sub_trace_1",
		Mode:         model.SubscriptionModeInSession,
		OwnerID:      s1.ID,
		App:          "github",
		Enabled:      true,
		EnableNotify: true,
	}); err != nil {
		t.Fatal(err)
	}
	ev, err := svc.Ingest(ctx, model.Event{
		ID:            "evt_trace_1",
		AppID:         "github",
		Type:          "push",
		Channel:       "repo/a",
		CorrelationID: "corr_1",
		Data:          json.RawMessage(`{"ok":true}`),
	})
	if err != nil {
		t.Fatal(err)
	}

	// Management trace finds event + notification.
	rep, err := svc.Trace(ctx, "", ev.ID)
	if err != nil {
		t.Fatalf("management trace failed: %v", err)
	}
	if rep.Schema != TraceSchemaV1 || rep.MatchedKind != "event" || len(rep.Timeline) < 2 {
		t.Fatalf("unexpected trace report: %+v", rep)
	}

	// Authorized session s1 sees the trace.
	repS1, err := svc.Trace(ctx, s1.ID, ev.ID)
	if err != nil || len(repS1.Timeline) == 0 {
		t.Fatalf("session s1 trace failed: %+v (%v)", repS1, err)
	}

	// Unrelated session s2 fails closed with ErrForbidden.
	if _, err := svc.Trace(ctx, s2.ID, ev.ID); !errors.Is(err, ErrForbidden) {
		t.Fatalf("expected ErrForbidden for unrelated session s2, got %v", err)
	}

	// Missing ID -> ErrNotFound.
	if _, err := svc.Trace(ctx, "", "does_not_exist"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}

	// Optional LookupTask hook integrates cleanly.
	now := time.Now().UTC()
	taskRep, err := svc.TraceWithOptions(ctx, s1.ID, "release-check", TraceOptions{
		LookupTask: func(_ context.Context, taskID string) (*TaskTraceSnapshot, bool, error) {
			if taskID != "release-check" {
				return nil, false, nil
			}
			return &TaskTraceSnapshot{
				ID:              "release-check",
				Key:             "release-check",
				Status:          "accepted",
				CallerSessionID: s1.ID,
				CallerOwnerID:   "owner_t1",
				AssigneeKind:    "session",
				AssigneeID:      s2.ID,
				Title:           "Release check",
				CreatedAt:       now,
				UpdatedAt:       now,
			}, true, nil
		},
	})
	if err != nil || taskRep.MatchedKind != "task" || taskRep.Summary["task_status"] != "accepted" {
		t.Fatalf("unexpected task trace report: %+v (%v)", taskRep, err)
	}

	// Sibling session sharing owner_t1 must NOT be allowed to trace s1's private task (FAC-52).
	sibling, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_trace_sibling", OwnerID: "owner_t1", Title: "Sibling"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.TraceWithOptions(ctx, sibling.ID, "release-check", TraceOptions{
		LookupTask: func(_ context.Context, taskID string) (*TaskTraceSnapshot, bool, error) {
			if taskID != "release-check" {
				return nil, false, nil
			}
			return &TaskTraceSnapshot{
				ID:              "release-check",
				Key:             "release-check",
				Status:          "accepted",
				CallerSessionID: s1.ID,
				CallerOwnerID:   "owner_t1",
				AssigneeKind:    "agent",
				AssigneeID:      "owner_t1",
				Title:           "Release check",
				CreatedAt:       now,
				UpdatedAt:       now,
			}, true, nil
		},
	}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("expected ErrForbidden for sibling session sharing owner_id, got %v", err)
	}
}

func TestDiagnosticsSummary(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, Options{DataDir: t.TempDir(), Catalog: &stubCatalog{apps: []model.App{{ID: "github", Enabled: true}}}})
	defer svc.Close()

	s1, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_diag_1", OwnerID: "owner_d1", Title: "D1"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.CreateSubscription(ctx, model.Subscription{
		ID:           "sub_diag_1",
		Mode:         model.SubscriptionModeInSession,
		OwnerID:      s1.ID,
		App:          "github",
		Enabled:      true,
		EnableNotify: true,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Ingest(ctx, model.Event{ID: "evt_diag_1", AppID: "github", Type: "push", Data: json.RawMessage(`{}`)}); err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC()
	if _, err := svc.db.ExecContext(ctx, `
		INSERT INTO triggers (id, event_id, rule_id, agent_id, settings_json, summary_json, instruction, status, session_id, error, created_at)
		VALUES (?, ?, ?, ?, '{}', '{}', 'run', 'failed', ?, 'boom', ?)
	`, "trg_fail_1", "evt_diag_1", "rule_1", "owner_d1", s1.ID, now); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.db.ExecContext(ctx, `
		INSERT INTO owner_mail_holds (id, owner_id, source_session_id, event_id, app_id, frame_kind, frame_json, reason, status, held_at, expires_at)
		VALUES (?, ?, ?, ?, 'github', 'notification', '{}', 'offline', 'held', ?, ?)
	`, "hold_1", "owner_d1", s1.ID, "evt_diag_1", now, now.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}

	rep, err := svc.DiagnosticsSummaryWithOptions(ctx, s1.ID, DiagnosticsOptions{
		Tasks: func(context.Context) (TaskDiagnostics, error) {
			return TaskDiagnostics{Active: 2, Preparing: 1, PendingEffects: 1}, nil
		},
	})
	if err != nil {
		t.Fatalf("DiagnosticsSummary failed: %v", err)
	}
	if rep.Vault.State != "ready" {
		t.Errorf("vault state = %q, want ready", rep.Vault.State)
	}
	if !rep.Storage.SQLiteOK || !rep.Storage.JetStreamOK || rep.Storage.StreamMsgs < 1 {
		t.Errorf("unexpected storage diagnostics: %+v", rep.Storage)
	}
	if rep.MailHolds.HeldTotal < 1 || rep.MailHolds.ByOwner["owner_d1"] < 1 {
		t.Errorf("unexpected mail_holds: %+v", rep.MailHolds)
	}
	if rep.Triggers24h.Failed != 1 || len(rep.Triggers24h.IDs) != 1 || rep.Triggers24h.IDs[0] != "trg_fail_1" {
		t.Errorf("unexpected triggers_24h: %+v", rep.Triggers24h)
	}
	if rep.Tasks.Active != 2 || rep.Tasks.Preparing != 1 || rep.Tasks.PendingEffects != 1 {
		t.Errorf("unexpected tasks diagnostics: %+v", rep.Tasks)
	}
	if rep.Unread.Total != 1 {
		t.Errorf("unread total = %d, want 1", rep.Unread.Total)
	}
}
