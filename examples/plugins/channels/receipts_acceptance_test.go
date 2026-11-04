package channels_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/arcadia/amg/examples/plugins/channels/internal/fakelark"
)

func TestAgentOpenChangesOnlyTheSourceMessagesReceipt(t *testing.T) {
	e := newEnv(t)
	listener := e.listener(t)
	const messageID = "om_receipt_journey"
	e.pushMessage(t, fakelark.Message{MessageID: messageID, ChatID: "oc_receipts", ChatType: "group", SenderID: "ou_alice", Text: "Please read this"})
	detail := e.waitEventForMessage(t, listener, messageID)
	waitFor(t, "the source message unread Reaction", func() bool {
		got := e.fake.Reactions(messageID)
		return len(got) == 1 && got[0].EmojiType == "OneSecond"
	})
	if detail.State.Seen {
		t.Fatal("ordinary detail discovery must not mark an event read")
	}
	if got := e.detail(t, listener, detail.Event.ID); got.State.Seen {
		t.Fatal("a human detail read must not mark the event seen")
	}
	if got := e.fake.Reactions(messageID); len(got) != 1 || got[0].EmojiType != "OneSecond" {
		t.Fatalf("detail query changed the Reaction: %+v", got)
	}

	// Receipt rendering may fail, but the authorized read remains committed.
	e.fake.SetReactionError(true)
	args, err := json.Marshal(map[string]any{"event_id": detail.Event.ID})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.tools.Call(context.Background(), listener, "amg_open", args); err != nil {
		t.Fatalf("open event: %v", err)
	}
	if !e.detail(t, listener, detail.Event.ID).State.Seen {
		t.Fatal("amg_open did not commit seen")
	}
	e.fake.SetReactionError(false)
	waitFor(t, "the source message read Reaction", func() bool {
		got := e.fake.Reactions(messageID)
		return len(got) == 1 && got[0].EmojiType == "CheckMark"
	})
	if _, err := e.tools.Call(context.Background(), listener, "amg_open", args); err != nil {
		t.Fatalf("repeat open: %v", err)
	}
	got := e.fake.Reactions(messageID)
	if len(got) != 1 || got[0].EmojiType != "CheckMark" {
		t.Fatalf("a repeated read duplicated or reverted the Reaction: %+v", got)
	}
}
