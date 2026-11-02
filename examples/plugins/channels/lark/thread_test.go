package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/arcadia/amg/examples/plugins/channels/internal/channel"
	"github.com/arcadia/amg/examples/plugins/channels/internal/fakelark"
	"github.com/arcadia/amg/pkg/model"
)

// newThreadBridge is the delivering bridge with the one setting the thread tool
// needs: the human the thread lives with.
func newThreadBridge(t *testing.T, platform *fakelark.Server, app *fakeApp) *bridge {
	t.Helper()
	b := newDeliveringBridge(t, platform, app)
	b.cfg.ownerOpenID = "ou_owner"
	return b
}

// callThreadTool runs one lark_thread_open call through the declared tool, so the
// test drives exactly the handler the catalog exposes.
func callThreadTool(t *testing.T, b *bridge, scope model.ToolCallScope, args threadArgs) (threadReceipt, error) {
	t.Helper()
	raw, err := json.Marshal(args)
	if err != nil {
		t.Fatalf("marshal tool args: %v", err)
	}
	result, err := b.threadTool().Handler(context.Background(), scope, raw)
	if err != nil {
		return threadReceipt{}, err
	}
	receipt, ok := result.(threadReceipt)
	if !ok {
		t.Fatalf("the tool must report a receipt, got %T", result)
	}
	return receipt, nil
}

// TestThreadToolOpensLaneAndSubscribesSession proves the whole creation contract:
// one text message in the owner's direct conversation, one status card replied into
// that message's thread, the lane recorded with the platform's thread identity, and
// one in-session subscription on the lane's channel.
func TestThreadToolOpensLaneAndSubscribesSession(t *testing.T) {
	platform := fakelark.New(t)
	app := newFakeApp()
	app.setFact(model.SessionFact{SessionID: "sess_worker", Status: "active", EndpointOnline: true})
	b := newThreadBridge(t, platform, app)
	scope := newFakeToolCall(app, "sess_worker")

	receipt, err := callThreadTool(t, b, scope, threadArgs{Content: "deploy finished", Title: "Deploy lane"})
	if err != nil {
		t.Fatalf("open thread: %v", err)
	}
	if receipt.Reused {
		t.Fatal("a first call must create the thread, not reuse one")
	}
	if receipt.LaneID == "" || receipt.ThreadID == "" || receipt.Channel != channel.LaneChannel(receipt.ThreadID) {
		t.Fatalf("the receipt must name the lane and its channel, got %+v", receipt)
	}

	sends := platform.Sends()
	if len(sends) != 2 {
		t.Fatalf("opening a lane is one text message and one card, got %d sends: %+v", len(sends), sends)
	}
	if sends[0].Kind != "create" || sends[0].ReceiveType != receiveIDTypeOpen || sends[0].ReceiveID != "ou_owner" {
		t.Fatalf("the thread must start in the owner's direct conversation, got %+v", sends[0])
	}
	if sends[0].MsgType != msgTypeText {
		t.Fatalf("the first message must be readable text, got %q", sends[0].MsgType)
	}
	if sends[1].Kind != "reply" || sends[1].MessageID != receipt.RootMessageID || !sends[1].InThread {
		t.Fatalf("the status card must be a threaded reply to the first message, got %+v", sends[1])
	}
	if sends[1].MsgType != msgTypeInteractive {
		t.Fatalf("the status card must be an interactive card, got %q", sends[1].MsgType)
	}

	// The lane is what makes the thread reachable later: it keeps the platform
	// identities and the channel a subscriber filters on.
	lane, ok, err := channel.NewLaneBook(app.Store()).OpenFor(context.Background(), "sess_worker")
	if err != nil || !ok {
		t.Fatalf("read the recorded lane: %v %v", ok, err)
	}
	if lane.ID != receipt.LaneID || lane.ThreadID != receipt.ThreadID || lane.Channel != receipt.Channel {
		t.Fatalf("the receipt and the record must name the same thread, got %+v / %+v", lane, receipt)
	}
	if lane.ThreadMessageID != receipt.ThreadMessageID || lane.RootMessageID != receipt.RootMessageID {
		t.Fatalf("the lane must keep both platform messages, got %+v", lane)
	}
	if lane.Rendered != channel.LaneStateOnline {
		t.Fatalf("the card was rendered from the session fact, so the record must say online, got %q", lane.Rendered)
	}

	subs := scope.subscriptions()
	if len(subs) != 1 {
		t.Fatalf("a lane is reachable only through its own subscription, got %d", len(subs))
	}
	sub := subs[0]
	if sub.Channel != lane.Channel || sub.App != "lark" || sub.Mode != model.SubscriptionModeInSession {
		t.Fatalf("the subscription must watch the lane channel on this App in-session, got %+v", sub)
	}
	if sub.EnableNotify == nil || !*sub.EnableNotify {
		t.Fatal("the session must be notified when the human answers in its thread")
	}
}

// TestThreadToolAppendsToTheOpenLane proves the second call reuses the thread: the
// content is appended inside it, no second conversation is started, and the caller
// is told the lane was reused.
func TestThreadToolAppendsToTheOpenLane(t *testing.T) {
	platform := fakelark.New(t)
	app := newFakeApp()
	b := newThreadBridge(t, platform, app)
	scope := newFakeToolCall(app, "sess_worker")

	first, err := callThreadTool(t, b, scope, threadArgs{Content: "deploy finished"})
	if err != nil {
		t.Fatalf("open thread: %v", err)
	}
	second, err := callThreadTool(t, b, scope, threadArgs{Content: "tests are green"})
	if err != nil {
		t.Fatalf("append to thread: %v", err)
	}
	if !second.Reused || second.LaneID != first.LaneID || second.Channel != first.Channel {
		t.Fatalf("a second call must reuse the same lane, got %+v", second)
	}

	sends := platform.Sends()
	if len(sends) != 3 {
		t.Fatalf("reuse is one appended message, got %d sends: %+v", len(sends), sends)
	}
	appended := sends[2]
	if appended.Kind != "reply" || appended.MessageID != first.ThreadMessageID || !appended.InThread {
		t.Fatalf("the content must be appended inside the existing thread, got %+v", appended)
	}
	if appended.MsgType != msgTypeText {
		t.Fatalf("an appended update is plain text, got %q", appended.MsgType)
	}
	if appended.ReceiveID != "" {
		t.Fatalf("a thread reply must not create a new message, got %+v", appended)
	}

	open, err := channel.NewLaneBook(app.Store()).Open(context.Background())
	if err != nil {
		t.Fatalf("read open lanes: %v", err)
	}
	if len(open) != 1 {
		t.Fatalf("reuse must not create a second lane, got %d", len(open))
	}
	// The subscription is restated under the lane's own id, so the retry converges
	// on one receiver rather than adding a second one.
	if subs := scope.subscriptions(); len(subs) != 2 || subs[0].ID != subs[1].ID {
		t.Fatalf("both calls must ask for the same subscription id, got %+v", subs)
	}
}

// TestThreadToolNeedsAnOwner proves the tool fails where a human would otherwise
// get a thread nobody reads: an unconfigured owner is a clear refusal before any
// platform write, and the ask capability keeps working without it.
func TestThreadToolNeedsAnOwner(t *testing.T) {
	platform := fakelark.New(t)
	app := newFakeApp()
	b := newDeliveringBridge(t, platform, app) // no owner configured
	scope := newFakeToolCall(app, "sess_worker")

	_, err := callThreadTool(t, b, scope, threadArgs{Content: "deploy finished"})
	if err == nil || !strings.Contains(err.Error(), "owner_open_id") {
		t.Fatalf("the refusal must name the setting to configure, got %v", err)
	}
	if len(platform.Sends()) != 0 {
		t.Fatal("nothing may be written before the owner is known")
	}
	if len(scope.subscriptions()) != 0 {
		t.Fatal("no subscription may be created for a thread that cannot exist")
	}
}

// TestThreadToolRefusesEmptyContent keeps a thread from being opened with nothing
// for the human to read.
func TestThreadToolRefusesEmptyContent(t *testing.T) {
	platform := fakelark.New(t)
	app := newFakeApp()
	b := newThreadBridge(t, platform, app)
	scope := newFakeToolCall(app, "sess_worker")

	if _, err := callThreadTool(t, b, scope, threadArgs{Content: "   "}); err == nil {
		t.Fatal("an empty message must be refused")
	}
	if len(platform.Sends()) != 0 {
		t.Fatal("nothing may be sent for an empty message")
	}
}

// TestThreadToolRendersUnknownWhenTheFactIsUnreadable proves a card never claims a
// reachability it could not read: an unreadable fact renders "unknown", and the
// unknown state is what the record then holds, so the next watcher pass repaints.
func TestThreadToolRendersUnknownWhenTheFactIsUnreadable(t *testing.T) {
	platform := fakelark.New(t)
	app := newFakeApp()
	app.setFactsErr(errors.New("session facts unavailable"))
	b := newThreadBridge(t, platform, app)
	scope := newFakeToolCall(app, "sess_worker")

	receipt, err := callThreadTool(t, b, scope, threadArgs{Content: "deploy finished"})
	if err != nil {
		t.Fatalf("open thread: %v", err)
	}
	sends := platform.Sends()
	if len(sends) != 2 {
		t.Fatalf("expected the thread message and its card, got %+v", sends)
	}
	var card struct {
		Header struct {
			Template string `json:"template"`
		} `json:"header"`
		Elements []struct {
			Text struct {
				Content string `json:"content"`
			} `json:"text"`
		} `json:"elements"`
	}
	if err := json.Unmarshal([]byte(sends[1].Content), &card); err != nil {
		t.Fatalf("decode the status card: %v", err)
	}
	if card.Header.Template != laneStateTemplate[channel.LaneStateUnknown] {
		t.Fatalf("an unknown session must be rendered as unknown, got %q", card.Header.Template)
	}
	if len(card.Elements) == 0 || !strings.Contains(card.Elements[0].Text.Content, laneStateText[channel.LaneStateUnknown]) {
		t.Fatalf("the card body must say the state is unknown, got %+v", card.Elements)
	}

	lane, ok, err := channel.NewLaneBook(app.Store()).OpenFor(context.Background(), "sess_worker")
	if err != nil || !ok {
		t.Fatalf("read the recorded lane: %v %v", ok, err)
	}
	if lane.Rendered != channel.LaneStateUnknown {
		t.Fatalf("the record must say what the card shows, got %q", lane.Rendered)
	}
	if lane.ID != receipt.LaneID {
		t.Fatalf("the lane id must be the one reported, got %q / %q", lane.ID, receipt.LaneID)
	}
}

// TestThreadToolRefusesWhenTheRecordIsFull proves the front-door refusal: a
// document whose lanes are all open refuses the new thread before anything is
// written to the platform, because a thread without a record could never be
// reached again.
func TestThreadToolRefusesWhenTheRecordIsFull(t *testing.T) {
	platform := fakelark.New(t)
	app := newFakeApp()
	b := newThreadBridge(t, platform, app)
	scope := newFakeToolCall(app, "sess_worker")

	book := channel.NewLaneBook(app.Store())
	for i := range channel.LaneMax {
		lane := channel.Lane{
			ID:              fmt.Sprintf("lane_%03d", i),
			SessionID:       fmt.Sprintf("sess_%03d", i),
			RootMessageID:   fmt.Sprintf("om_root_%03d", i),
			ThreadMessageID: fmt.Sprintf("om_card_%03d", i),
			ThreadID:        fmt.Sprintf("omt_%03d", i),
			Channel:         channel.LaneChannel(fmt.Sprintf("omt_%03d", i)),
			Status:          channel.LaneStatusOpen,
			Rendered:        channel.LaneStateOffline,
		}
		if err := book.Create(context.Background(), lane); err != nil {
			t.Fatalf("seed lane %d: %v", i, err)
		}
	}

	_, err := callThreadTool(t, b, scope, threadArgs{Content: "deploy finished"})
	if err == nil || !strings.Contains(err.Error(), "lane_store_full") {
		t.Fatalf("a full record must be refused with its own reason, got %v", err)
	}
	if len(platform.Sends()) != 0 {
		t.Fatal("a refused lane must write nothing to the platform")
	}
}
