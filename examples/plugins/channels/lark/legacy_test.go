package main

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"

	"github.com/arcadia/amg/examples/plugins/channels/internal/channel"
	"github.com/arcadia/amg/examples/plugins/channels/internal/fakelark"
	"github.com/arcadia/amg/pkg/model"
)

func TestLegacyIsolationPreservesHistoryAndRequiresEndedWorkers(t *testing.T) {
	ctx := context.Background()
	app := newFakeApp()
	platform := fakelark.New(t)
	b := newThreadBridge(t, platform, app)
	first, err := callThreadTool(t, b, newFakeToolCall(app, "legacy-worker"), threadArgs{Content: "retained private history"})
	if err != nil {
		t.Fatal(err)
	}
	rev, raw, err := app.Store().Read(ctx, channel.LaneDoc)
	if err != nil {
		t.Fatal(err)
	}
	var document struct {
		Version int                     `json:"version"`
		Lanes   map[string]channel.Lane `json:"lanes"`
	}
	if err := json.Unmarshal(raw, &document); err != nil {
		t.Fatal(err)
	}
	lane := document.Lanes[first.LaneID]
	lane.ResourceID = ""
	lane.Status, lane.Rendered = channel.LaneStatusClosed, channel.LaneStateEnded
	document.Lanes[lane.ID] = lane
	payload, _ := json.Marshal(document)
	if _, err := app.Store().Commit(ctx, channel.LaneDoc, rev, payload); err != nil {
		t.Fatal(err)
	}
	beforeRev, before, _ := app.Store().Read(ctx, channel.LaneDoc)
	if _, err := b.preserveLegacyThreads(ctx, b.resource.ID); err == nil {
		t.Fatal("missing terminal fact accepted")
	}
	if _, raw, _ := app.Store().Read(ctx, model.LegacyThreadIsolationDoc); len(raw) != 0 {
		t.Fatal("failed validation partially committed")
	}
	app.setFact(model.SessionFact{SessionID: lane.SessionID, Status: "active"})
	if _, err := b.preserveLegacyThreads(ctx, b.resource.ID); err == nil {
		t.Fatal("active worker accepted")
	}
	app.setFact(model.SessionFact{SessionID: lane.SessionID, Status: "ended"})
	if _, err := b.preserveLegacyThreads(ctx, "foreign-instance"); err == nil {
		t.Fatal("foreign resource accepted")
	}
	if _, err := b.preserveLegacyThreads(ctx, b.resource.ID); err != nil {
		t.Fatal(err)
	}
	afterRev, after, _ := app.Store().Read(ctx, channel.LaneDoc)
	if beforeRev != afterRev || !bytes.Equal(before, after) {
		t.Fatal("preservation modified original history or attribution")
	}
	isolationRev, isolationRaw, _ := app.Store().Read(ctx, model.LegacyThreadIsolationDoc)
	if _, err := b.preserveLegacyThreads(ctx, b.resource.ID); err != nil {
		t.Fatal(err)
	}
	repeatedRev, repeatedRaw, _ := app.Store().Read(ctx, model.LegacyThreadIsolationDoc)
	if isolationRev != repeatedRev || !bytes.Equal(isolationRaw, repeatedRaw) {
		t.Fatal("repeat preservation was not idempotent")
	}
	if err := b.validateResourceBinding(ctx, b.resource.ID); err != nil {
		t.Fatalf("preserved terminal lane still blocks binding: %v", err)
	}
	// Reconstruct the provider over the same persisted store; no process cache is authority.
	restarted := newThreadBridge(t, platform, app)
	if err := restarted.validateResourceBinding(ctx, restarted.resource.ID); err != nil {
		t.Fatalf("restart lost isolation: %v", err)
	}
	lane.Status = channel.LaneStatusOpen
	document.Lanes[lane.ID] = lane
	payload, _ = json.Marshal(document)
	if _, err := app.Store().Commit(ctx, channel.LaneDoc, afterRev, payload); err != nil {
		t.Fatal(err)
	}
	if err := restarted.validateResourceBinding(ctx, restarted.resource.ID); err == nil {
		t.Fatal("reopened unattributed lane no longer blocks binding")
	}
	if _, err := restarted.preserveLegacyThreads(ctx, restarted.resource.ID); err == nil {
		t.Fatal("reopened lane accepted for preservation")
	}
	_, retained, _ := app.Store().Read(ctx, model.LegacyThreadIsolationDoc)
	if !bytes.Equal(retained, isolationRaw) {
		t.Fatal("reopen changed retained deny record")
	}
}

func TestLegacyIsolationCommitsAllOrNothingAndLeavesForeignInstancesUntouched(t *testing.T) {
	ctx := context.Background()
	app := newFakeApp()
	b := newThreadBridge(t, fakelark.New(t), app)
	lanes := map[string]channel.Lane{}
	for _, id := range []string{"closed-a", "closed-b", "foreign"} {
		lane := channel.Lane{ID: id, SessionID: id, ChatID: "chat-" + id, ThreadID: id, Channel: channel.LaneChannel(id), Status: channel.LaneStatusClosed}
		if id == "foreign" {
			lane.ResourceID = "another-concrete-app"
		}
		lanes[id] = lane
		app.setFact(model.SessionFact{SessionID: id, Status: "ended"})
	}
	app.setFact(model.SessionFact{SessionID: "closed-b", Status: "active"})
	payload, _ := json.Marshal(map[string]any{"version": 1, "lanes": lanes})
	if _, err := app.Store().Commit(ctx, channel.LaneDoc, model.RevisionAbsent, payload); err != nil {
		t.Fatal(err)
	}
	if _, err := b.preserveLegacyThreads(ctx, b.resource.ID); err == nil {
		t.Fatal("mixed active and ended set was accepted")
	}
	if _, raw, _ := app.Store().Read(ctx, model.LegacyThreadIsolationDoc); len(raw) != 0 {
		t.Fatal("partial isolation committed")
	}
	app.setFact(model.SessionFact{SessionID: "closed-b", Status: "ended"})
	app.store.failCommitAfter = app.store.commits
	if _, err := b.preserveLegacyThreads(ctx, b.resource.ID); err == nil {
		t.Fatal("failed durable commit reported success")
	}
	if _, raw, _ := app.Store().Read(ctx, model.LegacyThreadIsolationDoc); len(raw) != 0 {
		t.Fatal("failed commit left partial isolation")
	}
	app.store.failCommitAfter = -1
	if _, err := b.preserveLegacyThreads(ctx, b.resource.ID); err != nil {
		t.Fatal(err)
	}
	_, isolation, err := readLegacyIsolation(ctx, app.Store())
	if err != nil || len(isolation.Threads) != 2 {
		t.Fatalf("wrong retained denial set: %+v %v", isolation, err)
	}
	if _, exists := isolation.Threads["foreign"]; exists {
		t.Fatal("concrete foreign history entered unattributed isolation")
	}
	_, original, _ := app.Store().Read(ctx, channel.LaneDoc)
	if !bytes.Equal(original, payload) {
		t.Fatal("source lane counts/history changed")
	}
}
