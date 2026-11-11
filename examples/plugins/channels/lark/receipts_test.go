package main

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/arcadia/amg/examples/plugins/channels/internal/channel"
	"github.com/arcadia/amg/examples/plugins/channels/internal/fakelark"
	"github.com/arcadia/amg/pkg/model"
)

func receiptEvent(t *testing.T, resourceID, messageID, senderType string) model.Event {
	t.Helper()
	raw, err := json.Marshal(larkData{MessageID: messageID, SenderType: senderType})
	if err != nil {
		t.Fatal(err)
	}
	return model.Event{AppID: "lark", ResourceID: resourceID, Type: channel.TypeThreadReply, Data: raw}
}

func assertReaction(t *testing.T, platform *fakelark.Server, messageID, emoji string) {
	t.Helper()
	got := platform.Reactions(messageID)
	if len(got) != 1 || got[0].EmojiType != emoji {
		t.Fatalf("message %s must have only %s, got %+v", messageID, emoji, got)
	}
}

func TestReadBeforeReceiveCannotRegressThePlatformMarker(t *testing.T) {
	ctx := context.Background()
	platform := fakelark.New(t)
	app := newFakeApp()
	b := newDeliveringBridge(t, platform, app)
	event := receiptEvent(t, b.resource.ID, "om_fast_read", channel.SenderTypeUser)
	if err := b.eventRead(ctx, event); err != nil {
		t.Fatal(err)
	}
	if err := b.noteReceipt(ctx, app, event, receiptUnread); err != nil {
		t.Fatal(err)
	}
	b.refreshReceipts(ctx, app)
	assertReaction(t, platform, "om_fast_read", readEmoji)
	if err := b.noteReceipt(ctx, app, event, receiptUnread); err != nil {
		t.Fatal(err)
	}
	b.refreshReceipts(ctx, app)
	assertReaction(t, platform, "om_fast_read", readEmoji)
}

func TestReceiptRenderingRecoversFromPlatformRefusal(t *testing.T) {
	ctx := context.Background()
	platform := fakelark.New(t)
	app := newFakeApp()
	b := newDeliveringBridge(t, platform, app)
	event := receiptEvent(t, b.resource.ID, "om_reaction_failure", channel.SenderTypeUser)
	if err := b.noteReceipt(ctx, app, event, receiptUnread); err != nil {
		t.Fatal(err)
	}
	platform.SetReactionError(true)
	b.refreshReceipts(ctx, app)
	_, book, err := b.loadReceipts(ctx, app)
	if err != nil {
		t.Fatal(err)
	}
	if book["om_reaction_failure"].Rendered != "" {
		t.Fatal("a refused Reaction must remain pending")
	}
	platform.SetReactionError(false)
	b.refreshReceipts(ctx, app)
	assertReaction(t, platform, "om_reaction_failure", unreadEmoji)
	if err := b.eventRead(ctx, event); err != nil {
		t.Fatal(err)
	}
	platform.SetReactionError(true)
	b.refreshReceipts(ctx, app)
	assertReaction(t, platform, "om_reaction_failure", unreadEmoji)
	platform.SetReactionError(false)
	b.refreshReceipts(ctx, app)
	assertReaction(t, platform, "om_reaction_failure", readEmoji)
}

func TestPlatformReadMarkerPreventsRegressionAfterCompaction(t *testing.T) {
	ctx := context.Background()
	platform := fakelark.New(t)
	app := newFakeApp()
	b := newDeliveringBridge(t, platform, app)
	event := receiptEvent(t, b.resource.ID, "om_compacted", channel.SenderTypeUser)
	if err := b.eventRead(ctx, event); err != nil {
		t.Fatal(err)
	}
	b.refreshReceipts(ctx, app)
	if err := b.editReceipts(ctx, app, func(book messageReceipts) error { delete(book, "om_compacted"); return nil }); err != nil {
		t.Fatal(err)
	}
	if err := b.noteReceipt(ctx, app, event, receiptUnread); err != nil {
		t.Fatal(err)
	}
	b.refreshReceipts(ctx, app)
	assertReaction(t, platform, "om_compacted", readEmoji)
	_, book, err := b.loadReceipts(ctx, app)
	if err != nil || book["om_compacted"].Stage != receiptRead {
		t.Fatalf("platform read state must be preserved, book=%+v err=%v", book, err)
	}
}

func TestBotMessageNeverAcquiresHumanReceipt(t *testing.T) {
	ctx := context.Background()
	platform := fakelark.New(t)
	app := newFakeApp()
	b := newDeliveringBridge(t, platform, app)
	event := receiptEvent(t, b.resource.ID, "om_bot_status", channel.SenderTypeBot)
	if err := b.noteReceipt(ctx, app, event, receiptUnread); err != nil {
		t.Fatal(err)
	}
	if err := b.eventRead(ctx, event); err != nil {
		t.Fatal(err)
	}
	b.refreshReceipts(ctx, app)
	if got := platform.Reactions("om_bot_status"); len(got) != 0 {
		t.Fatalf("bot status messages must not be marked: %+v", got)
	}
}
