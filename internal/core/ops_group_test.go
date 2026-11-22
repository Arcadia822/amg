package core

import (
	"context"
	"testing"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

func TestMaskMarkdownAndExtractOpsGroupMentions(t *testing.T) {
	md := `请 @Hornet 核对现状，顺便请@Operator看环境：

` + "```go\n// @Watcher in fenced code\nconst x = \"@Luna\"\n```" + `

> @Watcher in blockquote

Inline ` + "`@Luna`" + ` url https://example.com/@Watcher email foo@Hornet.dev <!-- @Operator -->`

	mentions, unknown := ExtractOpsGroupMentions(md)
	if len(unknown) != 0 {
		t.Fatalf("unexpected unknown mentions: %v", unknown)
	}
	if len(mentions) != 2 || mentions[0] != "hornet" || mentions[1] != "operator" {
		t.Fatalf("got mentions=%v, want [hornet operator]", mentions)
	}
}

func TestOpsGroupMembershipHopsStopAndOfflineHold(t *testing.T) {
	ctx := context.Background()
	svc := ownerInboxCore(t)
	registerTestAgent(t, svc, "luna")
	registerTestAgent(t, svc, "operator")
	registerTestAgent(t, svc, "watcher")

	// task-owner / worker roles must never enter persistent ops_group.
	if _, err := svc.UpsertOpsGroup(ctx, model.OpsGroupUpsertRequest{
		ProjectKey: "bad-proj",
		Members: []model.OpsGroupMember{
			{Role: "hornet", OwnerID: "hornet"},
			{Role: "task-owner", OwnerID: "owner-1"},
		},
	}); err == nil {
		t.Fatal("expected task-owner to be rejected from ops_group")
	}

	grp, err := svc.UpsertOpsGroup(ctx, model.OpsGroupUpsertRequest{
		ProjectKey: "factory-io-mono",
		Title:      "Factory Ops",
		Members: []model.OpsGroupMember{
			{Role: "luna", OwnerID: "luna"},
			{Role: "hornet", OwnerID: "hornet"},
			{Role: "operator", OwnerID: "operator"},
			{Role: "watcher", OwnerID: "watcher"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Register live endpoint for luna and hornet; leave operator offline.
	lunaSess := registerResourceSession(t, svc, "sess-luna", "luna", "/repo")
	hornetSess := registerResourceSession(t, svc, "sess-hornet", "hornet", "/repo")
	lunaStream, err := svc.AttachEndpoint(ctx, lunaSess.ID)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.DetachEndpoint(ctx, lunaStream) })
	hornetStream, err := svc.AttachEndpoint(ctx, hornetSess.ID)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.DetachEndpoint(ctx, hornetStream) })

	// No @Name mention -> context only, zero live wakeups!
	noMention, err := svc.PostOpsGroupMessage(ctx, model.OpsGroupPostRequest{
		GroupID:    grp.ID,
		SenderRole: "luna",
		Purpose:    model.OpsGroupPurposeStatus,
		Body:       "Background status recorded cleanly.",
		Hop:        0,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(noMention.Message.DispatchedRoles) != 0 || len(noMention.DeliveredLive) != 0 {
		t.Fatalf("expected 0 wakeups for unmentioned message, got %#v", noMention)
	}
	select {
	case extra := <-hornetStream.Frames:
		t.Fatalf("unmentioned message must not wake hornet: %#v", extra)
	case <-time.After(30 * time.Millisecond):
	}

	// @Hornet (live) and @Operator (offline) -> hornet receives live frame, operator gets mail hold!
	res, err := svc.PostOpsGroupMessage(ctx, model.OpsGroupPostRequest{
		GroupID:    grp.ID,
		SenderRole: "luna",
		Purpose:    model.OpsGroupPurposeHandoff,
		Body:       "@Hornet please check PR; @Operator audit host.",
		Hop:        1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.Message.NextHop != 2 {
		t.Fatalf("next_hop = %d, want 2", res.Message.NextHop)
	}
	select {
	case frame := <-hornetStream.Frames:
		if frame.Notification == nil || frame.Notification.AppID != "ops_group" {
			t.Fatalf("unexpected hornet frame: %#v", frame)
		}
	case <-time.After(time.Second):
		t.Fatal("hornet did not receive live ops_group doorbell")
	}
	holds, err := svc.ListOwnerMailHolds(ctx, "operator", false)
	if err != nil || len(holds) != 1 {
		t.Fatalf("expected 1 held ops_group doorbell for offline operator, got %d (%v)", len(holds), err)
	}

	// Hop limit >= MaxOpsGroupHops halts dispatch.
	capped, err := svc.PostOpsGroupMessage(ctx, model.OpsGroupPostRequest{
		GroupID:    grp.ID,
		SenderRole: "hornet",
		Purpose:    model.OpsGroupPurposeHandoff,
		Body:       "@Luna ping",
		Hop:        model.MaxOpsGroupHops,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !capped.Message.Halted || capped.Message.HaltReason != "hop_limit_reached" {
		t.Fatalf("expected hop_limit_reached, got %#v", capped.Message)
	}

	// Human Stop truncates subsequent chains and cancels held ops_group doorbells.
	if _, err := svc.SetOpsGroupStopped(ctx, grp.ID, true, "arcadia"); err != nil {
		t.Fatal(err)
	}
	afterStop, err := svc.PostOpsGroupMessage(ctx, model.OpsGroupPostRequest{
		GroupID:    grp.ID,
		SenderRole: "luna",
		Purpose:    model.OpsGroupPurposeQuestion,
		Body:       "@Hornet still active?",
		Hop:        0,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !afterStop.Message.Halted || afterStop.Message.HaltReason != "stopped_by_human" {
		t.Fatalf("expected stopped_by_human, got %#v", afterStop.Message)
	}

	// Partitioning into addressed vs context for watcher/hornet.
	listed, err := svc.ListOpsGroupMessages(ctx, grp.ID, "hornet", 0, 50)
	if err != nil {
		t.Fatal(err)
	}
	if len(listed.Messages) != 4 || len(listed.Addressed) != 2 || len(listed.Context) != 2 {
		t.Fatalf("unexpected partition counts: total=%d addressed=%d context=%d", len(listed.Messages), len(listed.Addressed), len(listed.Context))
	}
}
