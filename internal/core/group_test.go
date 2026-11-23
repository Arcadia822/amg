package core

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

func TestMaskMarkdownAndExtractGroupMentions(t *testing.T) {
	md := `请 @Alice 核对现状，顺便请@Worker-1看环境，或者 @all 一起确认 @Reviewer_2 @0xbot：

` + "```go\n// @Ghost in fenced code\nconst x = \"@Fake\"\n```" + `

> @Blockquote in blockquote

    @Indented after blank

Inline ` + "`@Inline`" + ` url https://example.com/@Url email foo@Mail.dev <!-- @Comment --> @UnknownOne`

	handles := map[string]bool{
		"alice":      true,
		"worker-1":   true,
		"reviewer_2": true,
		"0xbot":      true,
	}
	mentions, mentionAll, unknown := ExtractGroupMentions(md, handles)
	if !mentionAll {
		t.Fatal("expected @all to set mentionAll=true")
	}
	if len(unknown) != 1 || unknown[0] != "unknownone" {
		t.Fatalf("unexpected unknown mentions: %v", unknown)
	}
	want := []string{"alice", "worker-1", "reviewer_2", "0xbot"}
	if len(mentions) != len(want) {
		t.Fatalf("got mentions=%v, want %v", mentions, want)
	}
	for i := range want {
		if mentions[i] != want[i] {
			t.Fatalf("mentions[%d]=%q, want %q", i, mentions[i], want[i])
		}
	}
}

func TestPersistentGroupFreeHandlesDeliveryMailHoldWaiterHopsAndStop(t *testing.T) {
	ctx := context.Background()
	svc := ownerInboxCore(t)
	registerTestAgent(t, svc, "task-owner")
	registerTestAgent(t, svc, "worker-1")
	registerTestAgent(t, svc, "subagent")
	registerTestAgent(t, svc, "alice")

	// Reject temporary-only parameters on persistent groups.
	if _, err := svc.CreateGroup(ctx, model.GroupCreateRequest{
		Key:         "bad-persistent",
		Kind:        model.GroupKindPersistent,
		ClosePolicy: model.GroupClosePolicyManual,
		Members:     []model.GroupMember{{Handle: "alice", OwnerID: "alice"}},
	}); err == nil {
		t.Fatal("expected close_policy on persistent group to fail")
	}

	// Free handles with task-owner / worker-1 / subagent / alice must all be accepted.
	customMax := 2
	grp, err := svc.CreateGroup(ctx, model.GroupCreateRequest{
		Key:     "general-dev-chat",
		Kind:    model.GroupKindPersistent,
		Title:   "General Dev Discussion",
		MaxHops: &customMax,
		Metadata: map[string]any{
			"topic": "architecture",
		},
		Members: []model.GroupMember{
			{Handle: "task-owner", OwnerID: "task-owner"},
			{Handle: "worker-1", OwnerID: "worker-1"},
			{Handle: "subagent", OwnerID: "subagent"},
			{Handle: "alice", OwnerID: "alice"},
		},
	})
	if err != nil {
		t.Fatalf("CreateGroup failed: %v", err)
	}
	if grp.Kind != model.GroupKindPersistent || grp.Status != model.GroupStatusActive || grp.MaxHops != 2 {
		t.Fatalf("unexpected created group: %+v", grp)
	}

	// task-owner & worker-1 on SSE streams; subagent parked on Wait(); alice offline (held mail).
	ownerSess := registerResourceSession(t, svc, "sess-task-owner", "task-owner", "/repo")
	workerSess := registerResourceSession(t, svc, "sess-worker-1", "worker-1", "/repo")
	subSess := registerResourceSession(t, svc, "sess-subagent", "subagent", "/repo")

	ownerStream, err := svc.AttachEndpoint(ctx, ownerSess.ID)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.DetachEndpoint(ctx, ownerStream) })

	workerStream, err := svc.AttachEndpoint(ctx, workerSess.ID)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.DetachEndpoint(ctx, workerStream) })

	// 1. Unmentioned message stores quietly with 0 wakes.
	quiet, err := svc.PostGroupMessage(ctx, model.GroupPostRequest{
		GroupID:      grp.ID,
		SenderHandle: "task-owner",
		Body:         "Sharing background notes without mentions.",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(quiet.Message.Dispatched) != 0 || len(quiet.DeliveredLive) != 0 {
		t.Fatalf("expected 0 dispatches for unmentioned post, got %+v", quiet)
	}
	select {
	case extra := <-workerStream.Frames:
		t.Fatalf("unexpected wake for unmentioned post: %+v", extra)
	case <-time.After(30 * time.Millisecond):
	}

	// 2. @worker-1 (SSE live), @subagent (amg_wait waiter), @alice (offline Mail Hold).
	waitCtx := model.WithAccessContext(ctx, model.AccessContext{SessionID: subSess.ID})
	var (
		waitNotif *model.Notification
		waitErr   error
		waitWG    sync.WaitGroup
	)
	waitWG.Add(1)
	go func() {
		defer waitWG.Done()
		waitNotif, waitErr = svc.Wait(waitCtx, subSess.ID, 2*time.Second)
	}()
	waitForWaiter(t, svc, subSess.ID)

	res, err := svc.PostGroupMessage(ctx, model.GroupPostRequest{
		GroupID:      grp.ID,
		SenderHandle: "task-owner",
		Body:         "请 @worker-1 跑测试，@subagent 准备汇总，@alice 明天看结果。",
		Metadata:     map[string]any{"priority": "high"},
		Hop:          1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.Message.NextHop != 2 {
		t.Fatalf("next_hop = %d, want 2", res.Message.NextHop)
	}
	if len(res.DeliveredLive) != 2 || len(res.HeldOffline) != 1 || res.HeldOffline[0] != "alice" {
		t.Fatalf("unexpected delivery breakdown: %+v", res)
	}

	select {
	case frame := <-workerStream.Frames:
		if frame.Notification == nil || frame.Notification.AppID != "group" {
			t.Fatalf("unexpected worker SSE frame: %+v", frame)
		}
	case <-time.After(time.Second):
		t.Fatal("worker-1 did not receive live SSE doorbell")
	}

	waitWG.Wait()
	if waitErr != nil || waitNotif == nil || waitNotif.AppID != "group" {
		t.Fatalf("subagent Wait() = (%+v, %v), want group notification", waitNotif, waitErr)
	}

	holds, err := svc.ListOwnerMailHolds(ctx, "alice", false)
	if err != nil || len(holds) != 1 || holds[0].Reason != "group:"+grp.ID {
		t.Fatalf("expected 1 held doorbell for offline alice, got %+v (%v)", holds, err)
	}

	// 3. @all wakes every other member except sender.
	allRes, err := svc.PostGroupMessage(ctx, model.GroupPostRequest{
		GroupID:      grp.ID,
		SenderHandle: "task-owner",
		Body:         "@all 同步一下最新进展",
		Hop:          0,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(allRes.Message.Dispatched) != 3 {
		t.Fatalf("expected @all to dispatch to 3 other members, got %v", allRes.Message.Dispatched)
	}

	// 4. Hop cap stops at configured MaxHops=2.
	capped, err := svc.PostGroupMessage(ctx, model.GroupPostRequest{
		GroupID:      grp.ID,
		SenderHandle: "worker-1",
		To:           []string{"task-owner"},
		Body:         "handoff back",
		Hop:          2,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !capped.Message.Halted || capped.Message.HaltReason != "hop_limit_reached" || len(capped.Message.Dispatched) != 0 {
		t.Fatalf("expected hop_limit_reached, got %+v", capped.Message)
	}

	// 5. Stop halts dispatches and evicts held doorbells; BypassStop still dispatches.
	if _, err := svc.SetGroupStopped(ctx, grp.ID, true, "admin"); err != nil {
		t.Fatal(err)
	}
	afterStop, err := svc.PostGroupMessage(ctx, model.GroupPostRequest{
		GroupID:      grp.ID,
		SenderHandle: "task-owner",
		Body:         "@worker-1 ping after stop",
	})
	if err != nil {
		t.Fatal(err)
	}
	if !afterStop.Message.Halted || afterStop.Message.HaltReason != "stopped" {
		t.Fatalf("expected halted stopped, got %+v", afterStop.Message)
	}
	holdsAfterStop, err := svc.ListOwnerMailHolds(ctx, "alice", false)
	if err != nil || len(holdsAfterStop) != 0 {
		t.Fatalf("expected active holds evicted on stop, got %+v (%v)", holdsAfterStop, err)
	}

	// Clear stop and verify metadata + addressed/context split.
	if _, err := svc.SetGroupStopped(ctx, grp.ID, false, ""); err != nil {
		t.Fatal(err)
	}
	listed, err := svc.ListGroupMessages(ctx, grp.ID, "worker-1", 0, 50)
	if err != nil {
		t.Fatal(err)
	}
	if len(listed.Messages) != 5 || len(listed.Addressed) != 3 || len(listed.Context) != 2 {
		t.Fatalf("unexpected partition counts total=%d addressed=%d context=%d", len(listed.Messages), len(listed.Addressed), len(listed.Context))
	}
	if listed.Messages[1].Metadata["priority"] != "high" {
		t.Fatalf("metadata not preserved: %+v", listed.Messages[1].Metadata)
	}

	// Unlimited MaxHops=0 allows high hop values without halting.
	zeroMax := 0
	unlim, err := svc.CreateGroup(ctx, model.GroupCreateRequest{
		Key:     "unlimited-hops",
		Kind:    model.GroupKindPersistent,
		MaxHops: &zeroMax,
		Members: []model.GroupMember{
			{Handle: "a", OwnerID: "alice"},
			{Handle: "b", OwnerID: "worker-1"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	highHop, err := svc.PostGroupMessage(ctx, model.GroupPostRequest{
		GroupID:      unlim.ID,
		SenderHandle: "a",
		Body:         "@b high hop check",
		Hop:          25,
	})
	if err != nil {
		t.Fatal(err)
	}
	if highHop.Message.Halted || highHop.Message.NextHop != 26 {
		t.Fatalf("expected unlimited hops to advance to 26, got %+v", highHop.Message)
	}
}

func TestTemporaryGroupLifecycleAndPolicies(t *testing.T) {
	ctx := context.Background()
	svc := openResourceCore(t, t.TempDir(), resourceCatalog(true, "bot"), newRuntimeStub())
	now := time.Now().UTC()
	svc.now = func() time.Time { return now }

	registerTestAgent(t, svc, "shared-owner")
	registerTestAgent(t, svc, "peer-owner")

	// Two sessions sharing the SAME owner_id must be allowed concurrently as session-bound members!
	s1 := registerResourceSession(t, svc, "sess-temp-1", "shared-owner", "/repo/1")
	s2 := registerResourceSession(t, svc, "sess-temp-2", "shared-owner", "/repo/2")

	s1Stream, err := svc.AttachEndpoint(ctx, s1.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = svc.DetachEndpoint(ctx, s1Stream) }()

	// A. Default all_members_ended temporary group; leave s2 offline so no mail hold is written.
	tempEnded, err := svc.CreateGroup(ctx, model.GroupCreateRequest{
		Key:  "temp-all-ended",
		Kind: model.GroupKindTemporary,
		Members: []model.GroupMember{
			{Handle: "w1", SessionID: s1.ID},
			{Handle: "w2", SessionID: s2.ID},
		},
	})
	if err != nil {
		t.Fatalf("CreateGroup temporary failed: %v", err)
	}
	if tempEnded.ClosePolicy != model.GroupClosePolicyAllMembersEnded {
		t.Fatalf("default close_policy = %q, want %q", tempEnded.ClosePolicy, model.GroupClosePolicyAllMembersEnded)
	}

	// Mentioning live s1 and offline s2: s1 gets live frame, s2 goes to undelivered with ZERO owner_mail_holds.
	postRes, err := svc.PostGroupMessage(ctx, model.GroupPostRequest{
		GroupID:      tempEnded.ID,
		SenderHandle: "w1",
		To:           []string{"w2"},
		Body:         "temporary check @w2",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(postRes.Undelivered) != 1 || postRes.Undelivered[0] != "w2" {
		t.Fatalf("expected w2 in undelivered, got %+v", postRes)
	}
	holds, err := svc.ListOwnerMailHolds(ctx, "shared-owner", true)
	if err != nil || len(holds) != 0 {
		t.Fatalf("temporary group must never write owner_mail_holds, got %+v (%v)", holds, err)
	}

	// End s1 -> group remains active while s2 is active.
	if err := svc.EndSession(ctx, s1.ID); err != nil {
		t.Fatal(err)
	}
	mid, err := svc.GetGroup(ctx, tempEnded.ID)
	if err != nil || mid.Status != model.GroupStatusActive {
		t.Fatalf("expected group still active after 1/2 ended, got %+v (%v)", mid, err)
	}

	// End s2 -> group auto-closes with reason all_members_ended; history remains readable; posting fails.
	if err := svc.EndSession(ctx, s2.ID); err != nil {
		t.Fatal(err)
	}
	closedEnded, err := svc.GetGroup(ctx, tempEnded.ID)
	if err != nil || closedEnded.Status != model.GroupStatusClosed || closedEnded.CloseReason != "all_members_ended" {
		t.Fatalf("expected closed/all_members_ended, got %+v (%v)", closedEnded, err)
	}
	if _, err := svc.PostGroupMessage(ctx, model.GroupPostRequest{
		GroupID:      tempEnded.ID,
		SenderHandle: "w2",
		Body:         "too late",
	}); err == nil {
		t.Fatal("expected posting to closed group to fail")
	}
	hist, err := svc.ListGroupMessages(ctx, tempEnded.ID, "w2", 0, 50)
	if err != nil || len(hist.Messages) != 1 || len(hist.Addressed) != 1 {
		t.Fatalf("expected closed group history readable, got %+v (%v)", hist, err)
	}

	// B. Strict any_member_offline temporary group: detach one endpoint closes group without ending sessions.
	s3 := registerResourceSession(t, svc, "sess-temp-3", "shared-owner", "/repo/3")
	s4 := registerResourceSession(t, svc, "sess-temp-4", "peer-owner", "/repo/4")

	// Reject creation before both have live endpoints.
	if _, err := svc.CreateGroup(ctx, model.GroupCreateRequest{
		Kind:        model.GroupKindTemporary,
		ClosePolicy: model.GroupClosePolicyAnyMemberOffline,
		Members: []model.GroupMember{
			{Handle: "p1", SessionID: s3.ID},
			{Handle: "p2", SessionID: s4.ID},
		},
	}); err == nil {
		t.Fatal("expected any_member_offline creation without live leases to fail")
	}

	s3Stream, err := svc.AttachEndpoint(ctx, s3.ID)
	if err != nil {
		t.Fatal(err)
	}
	s4Stream, err := svc.AttachEndpoint(ctx, s4.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = svc.DetachEndpoint(ctx, s3Stream) }()

	strictGrp, err := svc.CreateGroup(ctx, model.GroupCreateRequest{
		Key:         "temp-strict",
		Kind:        model.GroupKindTemporary,
		ClosePolicy: model.GroupClosePolicyAnyMemberOffline,
		Members: []model.GroupMember{
			{Handle: "p1", SessionID: s3.ID},
			{Handle: "p2", SessionID: s4.ID},
		},
	})
	if err != nil {
		t.Fatalf("CreateGroup any_member_offline failed: %v", err)
	}
	if _, err := svc.PostGroupMessage(ctx, model.GroupPostRequest{
		GroupID:      strictGrp.ID,
		SenderHandle: "p1",
		Body:         "hi @p2",
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-s4Stream.Frames:
	case <-time.After(time.Second):
		t.Fatal("expected live frame for p2")
	}

	// Detach s4Stream -> strictGrp closes immediately while s3 and s4 remain active sessions!
	if err := svc.DetachEndpoint(ctx, s4Stream); err != nil {
		t.Fatal(err)
	}
	strictAfter, err := svc.GetGroup(ctx, strictGrp.ID)
	if err != nil || strictAfter.Status != model.GroupStatusClosed || strictAfter.CloseReason != "member_offline" {
		t.Fatalf("expected closed/member_offline after detach, got %+v (%v)", strictAfter, err)
	}
	s4Fact, err := svc.SessionFact(ctx, s4.ID)
	if err != nil || s4Fact.Status != "active" {
		t.Fatalf("expected member session to stay active after group close, got %+v (%v)", s4Fact, err)
	}
	strictHist, err := svc.ListGroupMessages(ctx, strictGrp.ID, "", 0, 50)
	if err != nil || len(strictHist.Messages) != 1 {
		t.Fatalf("expected saved messages preserved after offline close, got %+v (%v)", strictHist, err)
	}

	// C. Lease expiry auto-closes any_member_offline even without DetachEndpoint.
	s4Reattach, err := svc.AttachEndpoint(ctx, s4.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = svc.DetachEndpoint(ctx, s4Reattach) }()

	leaseGrp, err := svc.CreateGroup(ctx, model.GroupCreateRequest{
		Kind:        model.GroupKindTemporary,
		ClosePolicy: model.GroupClosePolicyAnyMemberOffline,
		Members: []model.GroupMember{
			{Handle: "p1", SessionID: s3.ID},
			{Handle: "p2", SessionID: s4.ID},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Minute) // past endpointLeaseDuration (45s)
	expiredLeaseGrp, err := svc.GetGroup(ctx, leaseGrp.ID)
	if err != nil || expiredLeaseGrp.Status != model.GroupStatusClosed || expiredLeaseGrp.CloseReason != "member_offline" {
		t.Fatalf("expected lease expiry to close any_member_offline group, got %+v (%v)", expiredLeaseGrp, err)
	}

	// D. TTL expiry on temporary group closes with reason="expired" and frees key for reuse.
	ttlGrp, err := svc.CreateGroup(ctx, model.GroupCreateRequest{
		Key:         "reusable-key",
		Kind:        model.GroupKindTemporary,
		ClosePolicy: model.GroupClosePolicyManual,
		TTLSeconds:  30,
		Members:     []model.GroupMember{{Handle: "p1", SessionID: s3.ID}},
	})
	if err != nil {
		t.Fatal(err)
	}
	now = now.Add(31 * time.Second)
	ttlAfter, err := svc.GetGroup(ctx, ttlGrp.ID)
	if err != nil || ttlAfter.Status != model.GroupStatusClosed || ttlAfter.CloseReason != "expired" {
		t.Fatalf("expected expired status after TTL, got %+v (%v)", ttlAfter, err)
	}

	// Key is now free to reuse for a new active group, and CloseGroup is idempotent.
	reused, err := svc.CreateGroup(ctx, model.GroupCreateRequest{
		Key:         "reusable-key",
		Kind:        model.GroupKindTemporary,
		ClosePolicy: model.GroupClosePolicyManual,
		Members:     []model.GroupMember{{Handle: "p1", SessionID: s3.ID}},
	})
	if err != nil || reused.ID == ttlGrp.ID {
		t.Fatalf("expected new active group with reused key, got %+v (%v)", reused, err)
	}
	closed1, err := svc.CloseGroup(ctx, reused.ID, "tester", "done")
	if err != nil || closed1.Status != model.GroupStatusClosed || closed1.CloseReason != "done" {
		t.Fatalf("expected manual CloseGroup, got %+v (%v)", closed1, err)
	}
	closed2, err := svc.CloseGroup(ctx, reused.ID, "other", "again")
	if err != nil || closed2.Status != model.GroupStatusClosed || closed2.CloseReason != "done" {
		t.Fatalf("expected CloseGroup to be idempotent, got %+v (%v)", closed2, err)
	}
}
