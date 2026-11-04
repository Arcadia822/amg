package channels_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/arcadia/amg/examples/plugins/channels/internal/fakelark"
	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/pkg/model"
)

// TestMentionOfThisBotLaunchesOneRegisteredSession drives the wake-up contract end to
// end: a group message that addresses this App's own bot becomes one message.mention,
// the new-session subscription spends exactly one launch, the Runtime's creation
// request is the real one Core issues, the Harness registration against that trigger
// is what makes the session authoritative, and that session reads the original payload
// back. The two silent cases are the other half of the same contract: a mention of a
// different bot and a plain message are stored for the listener - with a red dot - but
// never spend a launch, and a redelivered frame is stored once.
func TestMentionOfThisBotLaunchesOneRegisteredSession(t *testing.T) {
	e := newEnv(t)
	listener := e.listener(t)
	agentID := e.waker(t)

	if calls := e.fake.BotInfoCalls(); calls == 0 {
		t.Fatal("the plugin must learn which bot it runs as before attributing a group mention")
	}

	mention := fakelark.Message{
		MessageID: "om_1001", ChatID: "oc_group", ChatType: "group",
		SenderID: "ou_alice", SenderType: "user",
		Text: "@_user_1 please summarise the incident",
		Mentions: []fakelark.Mention{
			{Key: "@_user_1", OpenID: botOpenID, Name: "AMG", MentionedType: "bot"},
		},
	}
	e.pushMessage(t, mention)

	trigger := e.waitTrigger(t, agentID, func(tr model.Trigger) bool {
		return tr.Status == core.TriggerStatusStarted
	})

	requests := e.runtimes.creationRequests()
	if len(requests) != 1 {
		t.Fatalf("one mention must spend exactly one launch, got %d creation requests", len(requests))
	}
	req := requests[0]
	if req.Runtime != runtimeID || req.Harness != channelHarness || req.Workspace != channelWorkspace {
		t.Fatalf("the creation request must carry the frozen launch snapshot, got %+v", req)
	}
	if req.Instruction != "answer the feishu mention" {
		t.Fatalf("the frozen instruction must reach the Runtime, got %q", req.Instruction)
	}
	if req.GatewayURL != gatewayURL {
		t.Fatalf("the Runtime must be told where to register, got %q", req.GatewayURL)
	}
	if req.TriggerID != trigger.ID {
		t.Fatalf("the creation request must name the trigger it serves, got %q want %q", req.TriggerID, trigger.ID)
	}
	if req.Event.AppID != channelAppID || req.Event.Type != "message.mention" {
		t.Fatalf("the creation request must summarize the channel event, got %+v", req.Event)
	}
	if want := e.runtimes.sessionFor(req.RequestID); want == "" || trigger.SessionID != want {
		t.Fatalf("the trigger must carry the session the Harness registered against it, got %q want %q", trigger.SessionID, want)
	}
	if trigger.EventID != req.Event.ID {
		t.Fatalf("the trigger must point at the event it was created for, got %q want %q", trigger.EventID, req.Event.ID)
	}

	detail := e.detail(t, trigger.SessionID, trigger.EventID)
	if detail.Event.Type != "message.mention" {
		t.Fatalf("the launched session must read the mention event, got %q", detail.Event.Type)
	}
	if detail.Event.Source.Verified {
		t.Fatal("an App publication must never be admitted as a verified source")
	}
	data := decodeData(t, detail)
	if data.Text != "@AMG please summarise the incident" {
		t.Fatalf("the stored text must read the way the sender wrote it, got %q", data.Text)
	}
	if data.MessageID != "om_1001" || !data.MentionsBot || data.ChatID != "oc_group" || data.Sender != "ou_alice" {
		t.Fatalf("the event envelope must carry the platform facts, got %+v", data)
	}

	// A mention of another bot is not an address to this App, even though the
	// platform marks it with the same mentioned_type.
	e.pushMessage(t, fakelark.Message{
		MessageID: "om_1002", ChatID: "oc_group", ChatType: "group",
		SenderID: "ou_alice", Text: "@_user_1 take a look",
		Mentions: []fakelark.Mention{
			{Key: "@_user_1", OpenID: otherBotOpenID, Name: "Other", MentionedType: "bot"},
		},
	})
	otherBot := e.waitEventForMessage(t, listener, "om_1002")
	if otherBot.Event.Type != "message.received" {
		t.Fatalf("a mention of another bot must stay a plain message, got %q", otherBot.Event.Type)
	}
	if decodeData(t, otherBot).MentionsBot {
		t.Fatal("a mention of another bot must not report mentions_bot")
	}

	// A plain group message is the silent case: a red dot, no notification, no launch.
	unreadBefore := e.unread(t, listener)
	e.pushMessage(t, fakelark.Message{
		MessageID: "om_1003", ChatID: "oc_group", ChatType: "group",
		SenderID: "ou_bob", Text: "unrelated chatter",
	})
	plain := e.waitEventForMessage(t, listener, "om_1003")
	if plain.Event.Type != "message.received" || decodeData(t, plain).MentionsBot {
		t.Fatalf("a plain message must be message.received without mentions_bot, got %q %+v", plain.Event.Type, decodeData(t, plain))
	}
	if got := e.unread(t, listener); got != unreadBefore+1 {
		t.Fatalf("a silent message must raise exactly one red dot, got %d want %d", got, unreadBefore+1)
	}
	if list := e.notifications(t, listener); len(list) != 0 {
		t.Fatalf("a subscription with notify off must not notify, got %+v", list)
	}
	if got := len(e.runtimes.creationRequests()); got != 1 {
		t.Fatalf("only the mention may launch a session, got %d creation requests", got)
	}
	if got := len(e.triggers(t, agentID)); got != 1 {
		t.Fatalf("only the mention may create a trigger, got %d", got)
	}

	// The platform redelivers the first message: it is acknowledged, stored once and
	// never launches a second session.
	acks := len(e.fake.Acks())
	e.pushMessage(t, mention)
	e.awaitAck(t, acks)
	if got := e.countEvents(t, listener, func(row model.EventRow) bool {
		return row.Type == "message.mention"
	}); got != 1 {
		t.Fatalf("a redelivered message must be deduplicated, got %d mention events", got)
	}
	if got := len(e.runtimes.creationRequests()); got != 1 {
		t.Fatalf("a redelivered message must not launch again, got %d creation requests", got)
	}
	if got := len(e.triggers(t, agentID)); got != 1 {
		t.Fatalf("a redelivered message must not create a second trigger, got %d", got)
	}
}

// TestPluginStreamsStayProtocolOnlyAndSecretFree reads the streams the gateway
// actually saw: every line on standard output is a protocol frame, and no line on
// either stream carries the App secret. The tap sits between the gateway and the real
// plugin process, so this is the byte stream a compromised transport would expose.
func TestPluginStreamsStayProtocolOnlyAndSecretFree(t *testing.T) {
	e := newEnv(t)
	listener := e.listener(t)

	acks := len(e.fake.Acks())
	e.pushMessage(t, fakelark.Message{
		MessageID: "om_7001", ChatID: "oc_group", ChatType: "group",
		SenderID: "ou_alice", Text: "@_user_1 hello",
		Mentions: []fakelark.Mention{{Key: "@_user_1", OpenID: botOpenID, Name: "AMG", MentionedType: "bot"}},
	})
	e.awaitAck(t, acks)

	acks = len(e.fake.Acks())
	e.pushCard(t, "om_card_streams", "oc_group", "ou_bob", map[string]any{"action": "confirm"})
	e.awaitAck(t, acks)

	// Every payload the gateway stored, plus every platform request the channel made:
	// the secret must be absent from what an operator or the platform can see.
	var stored []string
	for _, row := range e.events(t, listener) {
		stored = append(stored, string(e.detail(t, listener, row.ID).Event.Data))
	}
	for _, send := range e.fake.Sends() {
		stored = append(stored, send.Content)
	}

	e.close()
	stdout := mustRead(t, e.stdoutLog)
	stderr := mustRead(t, e.stderrLog)

	frames := validateRPCStream(t, stdout)
	if frames < 3 {
		t.Fatalf("the plugin must speak its protocol on standard output throughout the run, saw %d frames", frames)
	}
	assertNoSecret(t, "the plugin's standard output", stdout)
	assertNoSecret(t, "the plugin's standard error", stderr)
	for i, payload := range stored {
		assertNoSecret(t, "stored channel payload #"+itoa(i), payload)
	}
}

// validateRPCStream parses every line the plugin wrote on standard output as a
// protocol frame and returns how many frames it saw. A log line, a panic trace or a
// credential would fail here, which is the point: the stream is the protocol.
func validateRPCStream(t *testing.T, stdout string) int {
	t.Helper()
	frames := 0
	for i, line := range strings.Split(strings.TrimRight(stdout, "\n"), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var frame struct {
			JSONRPC string          `json:"jsonrpc"`
			ID      json.RawMessage `json:"id"`
			Method  string          `json:"method"`
			Result  json.RawMessage `json:"result"`
			Error   json.RawMessage `json:"error"`
		}
		if err := json.Unmarshal([]byte(line), &frame); err != nil {
			t.Fatalf("line %d of the plugin's standard output is not a JSON frame: %v\n%s", i+1, err, line)
		}
		if frame.JSONRPC != "2.0" {
			t.Fatalf("line %d of the plugin's standard output is not a JSON-RPC 2.0 frame: %s", i+1, line)
		}
		switch {
		case frame.Method != "":
		case len(frame.Result) > 0 || len(frame.Error) > 0:
			if len(frame.ID) == 0 {
				t.Fatalf("line %d of the plugin's standard output is a response without an id: %s", i+1, line)
			}
		default:
			t.Fatalf("line %d of the plugin's standard output is neither a request nor a response: %s", i+1, line)
		}
		frames++
	}
	return frames
}

func assertNoSecret(t *testing.T, where, text string) {
	t.Helper()
	if strings.Contains(text, channelSecret) {
		t.Fatalf("%s carries the App secret", where)
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var digits []byte
	for n > 0 {
		digits = append([]byte{byte('0' + n%10)}, digits...)
		n /= 10
	}
	return string(digits)
}
