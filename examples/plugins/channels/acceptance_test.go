package channels_test

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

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

// TestAskCardAndThreadReplyBothReachCore drives the whole question path through the
// real plugin: Core mints the question, the channel sends exactly one interactive
// card whose correlation is the platform idempotency key, a button click validates
// against the recorded question and becomes question.answered, a thread reply that
// does not select a declared option stays an ordinary reply, and a matching one
// answers the question with the responder recorded.
func TestAskCardAndThreadReplyBothReachCore(t *testing.T) {
	e := newEnv(t)
	listener := e.listener(t)
	asker := e.session(t, "sess_asker_card")

	state := e.ask(t, asker, "chat:oc_group", "Ship the release?",
		model.AskOption{ID: "yes", Label: "Yes"}, model.AskOption{ID: "no", Label: "No"})
	if state.Status != model.AskStatusSent || state.MessageID == "" || state.CorrelationID == "" {
		t.Fatalf("a delivered question must be stored as sent with a platform id, got %+v", state)
	}

	sends := e.fake.Sends()
	if len(sends) != 1 {
		t.Fatalf("one question must reach the platform exactly once, got %d sends", len(sends))
	}
	send := sends[0]
	if send.Kind != "create" || send.ReceiveID != "oc_group" || send.ReceiveType != "chat_id" || send.MsgType != "interactive" {
		t.Fatalf("a chat question must be one interactive card sent to the conversation, got %+v", send)
	}
	if send.UUID != state.CorrelationID {
		t.Fatalf("the platform idempotency key must be the question correlation, got %q want %q", send.UUID, state.CorrelationID)
	}
	if send.InThread {
		t.Fatalf("a chat question is not a threaded reply, got %+v", send)
	}
	if !strings.Contains(send.Content, state.CorrelationID) || !strings.Contains(send.Content, `"opt":"yes"`) {
		t.Fatalf("the card button must carry the correlation and the option id, got %s", send.Content)
	}
	if state.MessageID != "om_sent_1" {
		t.Fatalf("the stored platform id must be the one the platform returned, got %q", state.MessageID)
	}

	e.pushCard(t, state.MessageID, "oc_group", "ou_bob", cardValue(state.CorrelationID, "yes"))
	answered := e.waitAskStatus(t, asker, state.CorrelationID, model.AskStatusAnswered)
	if answered.AnswerEventID == "" {
		t.Fatalf("an answered question must reference its answer event, got %+v", answered)
	}
	answerDetail := e.detail(t, asker, answered.AnswerEventID)
	if answerDetail.Event.Type != "question.answered" || answerDetail.Event.CorrelationID != state.CorrelationID {
		t.Fatalf("the answer event must be question.answered with the correlation, got %q / %q",
			answerDetail.Event.Type, answerDetail.Event.CorrelationID)
	}
	answerData := decodeData(t, answerDetail)
	if answerData.Answer == nil ||
		answerData.Answer.OptionID != "yes" || answerData.Answer.Text != "Yes" ||
		answerData.Answer.Via != "card" || answerData.Answer.Responder != "ou_bob" {
		t.Fatalf("the answer must record the option, the label, the path and the responder, got %+v", answerData.Answer)
	}
	if answerData.MessageID != state.MessageID {
		t.Fatalf("an answer must name the card it was clicked on, got %q want %q", answerData.MessageID, state.MessageID)
	}
	waitFor(t, "the asking session to be notified of its answer", func() bool {
		for _, notification := range e.notifications(t, asker) {
			if notification.EventID == answered.AnswerEventID {
				return true
			}
		}
		return false
	})

	// A question asked inside a thread is a reply to the named message.
	asker2 := e.session(t, "sess_asker_thread")
	threadState := e.ask(t, asker2, "thread:om_card_root", "Where do we deploy?",
		model.AskOption{ID: "done", Label: "Done"}, model.AskOption{ID: "later", Label: "Later"})
	sends = e.fake.Sends()
	reply := sends[len(sends)-1]
	if reply.Kind != "reply" || reply.MessageID != "om_card_root" || !reply.InThread {
		t.Fatalf("a thread question must reply inside the named thread, got %+v", reply)
	}
	if reply.UUID != threadState.CorrelationID {
		t.Fatalf("the thread reply must carry the correlation as its idempotency key, got %q", reply.UUID)
	}
	if threadState.MessageID != "om_reply_2" {
		t.Fatalf("the thread reply's platform id must be recorded, got %q", threadState.MessageID)
	}

	// A reply that does not select a declared option is an ordinary thread reply.
	acks := len(e.fake.Acks())
	e.pushMessage(t, fakelark.Message{
		MessageID: "om_t1", ChatID: "oc_group", ChatType: "group",
		RootID: threadState.MessageID, ParentID: threadState.MessageID,
		SenderID: "ou_carol", Text: "no idea",
	})
	e.awaitAck(t, acks)
	notAnswer := e.waitEventForMessage(t, listener, "om_t1")
	if notAnswer.Event.Type != "thread.reply" {
		t.Fatalf("a reply that selects no option must stay a thread reply, got %q", notAnswer.Event.Type)
	}
	if got := e.askState(t, asker2, threadState.CorrelationID); got.Status != model.AskStatusSent {
		t.Fatalf("an unselective reply must not answer the question, got %+v", got)
	}

	// The matching reply answers it, and the responder is recorded.
	acks = len(e.fake.Acks())
	e.pushMessage(t, fakelark.Message{
		MessageID: "om_t2", ChatID: "oc_group", ChatType: "group",
		RootID: threadState.MessageID, ParentID: threadState.MessageID,
		SenderID: "ou_carol", Text: "done",
	})
	e.awaitAck(t, acks)
	threadAnswered := e.waitAskStatus(t, asker2, threadState.CorrelationID, model.AskStatusAnswered)
	threadDetail := e.detail(t, asker2, threadAnswered.AnswerEventID)
	threadData := decodeData(t, threadDetail)
	if threadDetail.Event.Type != "question.answered" || threadData.Answer == nil {
		t.Fatalf("a matching thread reply must answer the question, got %q %+v", threadDetail.Event.Type, threadData.Answer)
	}
	if threadData.Answer.Via != "thread_reply" || threadData.Answer.OptionID != "done" ||
		threadData.Answer.Text != "Done" || threadData.Answer.Responder != "ou_carol" {
		t.Fatalf("the thread answer must record the option, the label, the path and the responder, got %+v", threadData.Answer)
	}
}

// TestMismatchedAnswersAreRefused proves every correlation check the channel owns: a
// click that names an unknown question, another conversation, another card, or an
// option the question never declared is stored as a plain card.action with no
// correlation, so Core can never resolve a question from it - and the question stays
// answerable until its own click arrives.
func TestMismatchedAnswersAreRefused(t *testing.T) {
	e := newEnv(t)
	listener := e.listener(t)
	asker := e.session(t, "sess_asker_refuse")

	state := e.ask(t, asker, "chat:oc_group", "Choose a window",
		model.AskOption{ID: "now", Label: "Now"}, model.AskOption{ID: "later", Label: "Later"})

	cases := []struct {
		name      string
		messageID string
		chatID    string
		value     map[string]any
	}{
		{"an unknown correlation", state.MessageID, "oc_group", cardValue("cor_unknown", "now")},
		{"another conversation", state.MessageID, "oc_other_chat", cardValue(state.CorrelationID, "now")},
		{"another card", "om_other_card", "oc_group", cardValue(state.CorrelationID, "now")},
		{"an option the question never declared", state.MessageID, "oc_group", cardValue(state.CorrelationID, "maybe")},
	}
	for _, tc := range cases {
		before := e.countEvents(t, listener, func(row model.EventRow) bool { return row.Type == "card.action" })
		e.pushCard(t, tc.messageID, tc.chatID, "ou_mallory", tc.value)
		waitFor(t, tc.name+" to be stored as a card action", func() bool {
			return e.countEvents(t, listener, func(row model.EventRow) bool { return row.Type == "card.action" }) > before
		})
		rows := e.events(t, listener)
		if len(rows) == 0 || rows[0].Type != "card.action" {
			t.Fatalf("%s: expected the click to be the newest stored event, got %+v", tc.name, rows)
		}
		detail := e.detail(t, listener, rows[0].ID)
		if detail.Event.Type != "card.action" {
			t.Fatalf("%s: a refused click must stay a card action, got %q", tc.name, detail.Event.Type)
		}
		if detail.Event.CorrelationID != "" {
			t.Fatalf("%s: a refused click must carry no correlation, got %q", tc.name, detail.Event.CorrelationID)
		}
		if got := e.askState(t, asker, state.CorrelationID); got.Status != model.AskStatusSent {
			t.Fatalf("%s: the question must stay open, got %+v", tc.name, got)
		}
	}

	if got := e.countEvents(t, asker, func(row model.EventRow) bool { return row.Type == "question.answered" }); got != 0 {
		t.Fatalf("no refused click may produce an answer, got %d answer events", got)
	}

	e.pushCard(t, state.MessageID, "oc_group", "ou_alice", cardValue(state.CorrelationID, "now"))
	answered := e.waitAskStatus(t, asker, state.CorrelationID, model.AskStatusAnswered)
	if data := decodeData(t, e.detail(t, asker, answered.AnswerEventID)); data.Answer == nil || data.Answer.OptionID != "now" {
		t.Fatalf("the question must remain answerable by its own click, got %+v", data.Answer)
	}
}

// TestUnknownSendOutcomeIsNeverResent proves the delivery rule from the outside: when
// the platform reads the request and then answers nothing, the question is recorded as
// unknown rather than refused - and neither the channel nor Core writes a second
// message request, because the first one may already have reached a human.
func TestUnknownSendOutcomeIsNeverResent(t *testing.T) {
	e := newEnv(t)
	asker := e.session(t, "sess_asker_unknown")
	e.fake.SetSendMode(fakelark.SendDropAfterRead)

	state, err := e.callAsk(t, asker, map[string]any{
		"app": channelAppID, "target": "chat:oc_group", "question": "Did the deploy finish?",
		"options": []model.AskOption{{ID: "yes", Label: "Yes"}, {ID: "no", Label: "No"}},
	})
	if err != nil {
		t.Fatalf("a send whose outcome is unknown must be recorded, not reported as a clean refusal: %v", err)
	}
	if state.Status != model.AskStatusUnknown {
		t.Fatalf("a written request with no answer must be unknown, got %+v", state)
	}

	// The retry window Core would use is bounded by the caller, not the channel, so
	// the assertion is that no second request appears at all.
	sendsForQuestion := func() int {
		count := 0
		for _, send := range e.fake.Sends() {
			if send.UUID == state.CorrelationID {
				count++
			}
		}
		return count
	}
	if got := sendsForQuestion(); got != 1 {
		t.Fatalf("exactly one message request must be written, got %d", got)
	}
	time.Sleep(600 * time.Millisecond)
	if got := sendsForQuestion(); got != 1 {
		t.Fatalf("an unknown outcome must never be resent, got %d requests", got)
	}
	if got := e.askState(t, asker, state.CorrelationID); got.Status != model.AskStatusUnknown {
		t.Fatalf("the unknown outcome must stay readable, got %+v", got)
	}
}

// TestPluginStreamsStayProtocolOnlyAndSecretFree reads the streams the gateway
// actually saw: every line on standard output is a protocol frame, and no line on
// either stream carries the App secret. The tap sits between the gateway and the real
// plugin process, so this is the byte stream a compromised transport would expose.
func TestPluginStreamsStayProtocolOnlyAndSecretFree(t *testing.T) {
	e := newEnv(t)
	listener := e.listener(t)
	asker := e.session(t, "sess_asker_streams")

	acks := len(e.fake.Acks())
	e.pushMessage(t, fakelark.Message{
		MessageID: "om_7001", ChatID: "oc_group", ChatType: "group",
		SenderID: "ou_alice", Text: "@_user_1 hello",
		Mentions: []fakelark.Mention{{Key: "@_user_1", OpenID: botOpenID, Name: "AMG", MentionedType: "bot"}},
	})
	e.awaitAck(t, acks)

	state := e.ask(t, asker, "chat:oc_group", "Proceed?",
		model.AskOption{ID: "yes", Label: "Yes"}, model.AskOption{ID: "no", Label: "No"})
	e.pushCard(t, state.MessageID, "oc_group", "ou_bob", cardValue(state.CorrelationID, "yes"))
	e.waitAskStatus(t, asker, state.CorrelationID, model.AskStatusAnswered)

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
