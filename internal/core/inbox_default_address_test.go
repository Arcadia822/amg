package core

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/arcadia/amg/internal/model"
	"github.com/arcadia/amg/internal/plugin"
)

// newInboxCore builds a gateway whose catalog, authorizer and composer are the
// real plugin registry, so these tests exercise the Inbox App's own address rules
// rather than a stub restating them.
func newInboxCore(t *testing.T) *Service {
	t.Helper()
	dir := t.TempDir()
	reg, err := plugin.New(context.Background(), plugin.Options{DataDir: dir})
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}
	t.Cleanup(func() { _ = reg.Close() })
	svc, err := New(context.Background(), Options{
		DataDir:         dir,
		Catalog:         reg,
		AppAuthorizer:   reg,
		MessageComposer: reg,
	})
	if err != nil {
		t.Fatalf("new core: %v", err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	return svc
}

// inboxCaller is the request scope of one registered session: an Inbox read or
// subscription only ever sees the addresses this caller is registered against.
func inboxCaller(sessionID string) context.Context {
	return model.WithAccessContext(context.Background(), model.AccessContext{SessionID: sessionID})
}

func inboxRuleChannels(t *testing.T, svc *Service, sessionID string) map[string]model.Subscription {
	t.Helper()
	subs, err := svc.SubscriptionsForSubscriber(context.Background(), sessionID)
	if err != nil {
		t.Fatalf("failed to list subscriptions: %v", err)
	}
	rules := map[string]model.Subscription{}
	for _, sub := range subs {
		if sub.App == "inbox" {
			rules[sub.Channel] = sub
		}
	}
	return rules
}

func eventIDs(page model.EventPage) map[string]bool {
	ids := make(map[string]bool, len(page.Events))
	for _, row := range page.Events {
		ids[row.ID] = true
	}
	return ids
}

// TestRegistrationCreatesDefaultInboxRules covers the implicit addresses a session
// receives on: its own session address and its owner's address, both as ordinary
// in-session rules the caller can see and cancel.
func TestRegistrationCreatesDefaultInboxRules(t *testing.T) {
	svc := newInboxCore(t)
	ctx := context.Background()

	sess, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_defaults", Title: "Defaults", Harness: "omp", Workspace: "/tmp/defaults"})
	if err != nil {
		t.Fatalf("failed to register session: %v", err)
	}
	if sess.OwnerID == "" {
		t.Fatal("a registered session must resolve an owner")
	}
	rules := inboxRuleChannels(t, svc, sess.ID)
	for _, address := range []string{model.SessionAddress(sess.ID), model.AgentAddress(sess.OwnerID)} {
		rule, ok := rules[address]
		if !ok {
			t.Fatalf("registration must create the rule for %s, got %+v", address, rules)
		}
		if rule.Mode != model.SubscriptionModeInSession {
			t.Fatalf("default address rule %s must be in-session, got %s", address, rule.Mode)
		}
	}
	if len(rules) != 2 {
		t.Fatalf("registration must create exactly the two default rules, got %+v", rules)
	}

	// A reconnect keeps the same two rules instead of adding another pair.
	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: sess.ID, Harness: "omp", Workspace: "/tmp/defaults"}); err != nil {
		t.Fatalf("failed to reconnect session: %v", err)
	}
	if again := inboxRuleChannels(t, svc, sess.ID); len(again) != 2 {
		t.Fatalf("a reconnect must not duplicate the default rules, got %+v", again)
	}

	// A rule the session cancelled must stay cancelled across reconnects.
	for address, rule := range rules {
		if err := svc.Unsubscribe(inboxCaller(sess.ID), sess.ID, rule.ID); err != nil {
			t.Fatalf("failed to cancel the rule for %s: %v", address, err)
		}
	}
	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: sess.ID, Harness: "omp", Workspace: "/tmp/defaults"}); err != nil {
		t.Fatalf("failed to reconnect session after cancellation: %v", err)
	}
	if left := inboxRuleChannels(t, svc, sess.ID); len(left) != 0 {
		t.Fatalf("a cancelled default rule must not be recreated by a reconnect, got %+v", left)
	}
}

// TestSessionEndRemovesDefaultInboxRules covers the lifecycle of those rules: they
// belong to the session and end with it.
func TestSessionEndRemovesDefaultInboxRules(t *testing.T) {
	svc := newInboxCore(t)
	ctx := context.Background()

	sess, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_ending", Title: "Ending", Harness: "omp", Workspace: "/tmp/ending"})
	if err != nil {
		t.Fatalf("failed to register session: %v", err)
	}
	if len(inboxRuleChannels(t, svc, sess.ID)) != 2 {
		t.Fatal("expected the two default rules before ending the session")
	}
	if err := svc.EndSession(ctx, sess.ID); err != nil {
		t.Fatalf("failed to end session: %v", err)
	}
	if left := inboxRuleChannels(t, svc, sess.ID); len(left) != 0 {
		t.Fatalf("ending the session must remove its default rules, got %+v", left)
	}
}

// TestSendToSessionDefaultAddressCarriesReplyAndReplies covers the two-session
// round trip: an addressed message arrives through the Inbox, its reply address is
// the sender's own default address, and answering that address reaches the sender.
func TestSendToSessionDefaultAddressCarriesReplyAndReplies(t *testing.T) {
	svc := newInboxCore(t)
	ctx := context.Background()

	sender, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_sender_a", Title: "Sender", Harness: "omp", Workspace: "/tmp/sender", OwnerID: "agent_sender"})
	if err != nil {
		t.Fatalf("failed to register sender: %v", err)
	}
	receiver, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_receiver_b", Title: "Receiver", Harness: "omp", Workspace: "/tmp/receiver", OwnerID: "agent_receiver"})
	if err != nil {
		t.Fatalf("failed to register receiver: %v", err)
	}

	sent, err := svc.Send(ctx, sender.ID, model.SendRequest{Target: model.SessionAddress(receiver.ID), Content: "ping", Data: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatalf("failed to send to the receiver default address: %v", err)
	}
	if sent.AppID != "inbox" {
		t.Fatalf("a default address must route to the Inbox App, got %q", sent.AppID)
	}
	if sent.Channel != model.SessionAddress(receiver.ID) {
		t.Fatalf("the event must carry the addressed channel, got %q", sent.Channel)
	}
	if sent.ReplyTo != model.SessionAddress(sender.ID) {
		t.Fatalf("the reply address must be the sender's own default address, got %q", sent.ReplyTo)
	}
	if sent.CorrelationID != "" {
		t.Fatalf("amg_send must not invent a correlation id, got %q", sent.CorrelationID)
	}

	received, err := svc.Events(inboxCaller(receiver.ID), receiver.ID, "inbox", "", 10)
	if err != nil {
		t.Fatalf("failed to read receiver events: %v", err)
	}
	if !eventIDs(received)[sent.ID] {
		t.Fatalf("the receiver must receive the addressed message, got %+v", received.Events)
	}
	senderInbox, err := svc.Events(inboxCaller(sender.ID), sender.ID, "inbox", "", 10)
	if err != nil {
		t.Fatalf("failed to read sender events: %v", err)
	}
	if eventIDs(senderInbox)[sent.ID] {
		t.Fatal("the sending session must not be delivered its own message")
	}

	reply, err := svc.Send(ctx, receiver.ID, model.SendRequest{Target: sent.ReplyTo, Content: "pong", Data: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatalf("failed to reply to the automatic reply address: %v", err)
	}
	if reply.Channel != model.SessionAddress(sender.ID) || reply.ReplyTo != model.SessionAddress(receiver.ID) {
		t.Fatalf("a reply must target the original sender and carry its own reply address, got channel %q reply_to %q", reply.Channel, reply.ReplyTo)
	}
	senderInbox, err = svc.Events(inboxCaller(sender.ID), sender.ID, "inbox", "", 10)
	if err != nil {
		t.Fatalf("failed to read sender events after reply: %v", err)
	}
	if !eventIDs(senderInbox)[reply.ID] {
		t.Fatalf("the original sender must receive the reply at its default address, got %+v", senderInbox.Events)
	}
}

// TestAgentAddressReachesEveryResidentSession covers the owner address: several
// live sessions of one owner each receive through their own rule and keep their own
// read state, and a session of another owner receives nothing.
func TestAgentAddressReachesEveryResidentSession(t *testing.T) {
	svc := newInboxCore(t)
	ctx := context.Background()

	first, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_team_one", Title: "Team one", Harness: "omp", Workspace: "/tmp/team", OwnerID: "agent_team"})
	if err != nil {
		t.Fatalf("failed to register first team session: %v", err)
	}
	second, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_team_two", Title: "Team two", Harness: "omp", Workspace: "/tmp/team", OwnerID: "agent_team"})
	if err != nil {
		t.Fatalf("failed to register second team session: %v", err)
	}
	outsider, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_outsider", Title: "Outsider", Harness: "omp", Workspace: "/tmp/outsider", OwnerID: "agent_outsider"})
	if err != nil {
		t.Fatalf("failed to register outsider: %v", err)
	}

	sent, err := svc.Send(ctx, outsider.ID, model.SendRequest{Target: model.AgentAddress("agent_team"), Content: "standup", Data: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatalf("failed to send to the owner address: %v", err)
	}
	for _, sessionID := range []string{first.ID, second.ID} {
		page, err := svc.Events(inboxCaller(sessionID), sessionID, "inbox", "", 10)
		if err != nil {
			t.Fatalf("failed to read %s events: %v", sessionID, err)
		}
		if !eventIDs(page)[sent.ID] {
			t.Fatalf("%s must receive the owner-addressed message, got %+v", sessionID, page.Events)
		}
	}
	other, err := svc.Events(inboxCaller(outsider.ID), outsider.ID, "inbox", "", 10)
	if err != nil {
		t.Fatalf("failed to read outsider events: %v", err)
	}
	if eventIDs(other)[sent.ID] {
		t.Fatal("a session of another owner must not receive the owner-addressed message")
	}

	// Seen is per session: one teammate opening the message leaves the other unread.
	if _, err := svc.Detail(inboxCaller(first.ID), first.ID, sent.ID, true); err != nil {
		t.Fatalf("failed to open the message in the first session: %v", err)
	}
	for _, tc := range []struct {
		sessionID string
		wantSeen  bool
	}{{first.ID, true}, {second.ID, false}} {
		page, err := svc.Events(inboxCaller(tc.sessionID), tc.sessionID, "inbox", "", 10)
		if err != nil {
			t.Fatalf("failed to read %s events: %v", tc.sessionID, err)
		}
		for _, row := range page.Events {
			if row.ID != sent.ID {
				continue
			}
			if row.State.Seen != tc.wantSeen {
				t.Fatalf("%s must track its own seen state, want %v got %+v", tc.sessionID, tc.wantSeen, row.State)
			}
		}
	}
}

// TestOwnerAddressWithoutResidentSessionKeepsRetainedHistory covers an owner that
// has no live session: the message is kept and readable through retained history
// when a session of that owner returns, and nothing is launched for it.
func TestOwnerAddressWithoutResidentSessionKeepsRetainedHistory(t *testing.T) {
	svc := newInboxCore(t)
	ctx := context.Background()

	sender, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_notifier", Title: "Notifier", Harness: "omp", Workspace: "/tmp/notifier", OwnerID: "agent_notifier"})
	if err != nil {
		t.Fatalf("failed to register sender: %v", err)
	}
	sent, err := svc.Send(ctx, sender.ID, model.SendRequest{Target: model.AgentAddress("agent_dormant"), Content: "while away", Data: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatalf("a message to a dormant owner must be accepted: %v", err)
	}

	before, err := svc.Subscribers(ctx)
	if err != nil {
		t.Fatalf("failed to list subscribers: %v", err)
	}
	for _, sub := range before {
		if sub.Kind == "session" && sub.OwnerID == "agent_dormant" {
			t.Fatal("a message to a dormant owner must not create a session")
		}
	}
	if triggers, err := svc.Triggers(ctx, sender.ID); err != nil || len(triggers) != 0 {
		t.Fatalf("a message to a dormant owner must not trigger anything, got %+v (err %v)", triggers, err)
	}

	dormant, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_dormant", Title: "Dormant", Harness: "omp", Workspace: "/tmp/dormant", OwnerID: "agent_dormant"})
	if err != nil {
		t.Fatalf("failed to register the dormant owner's session: %v", err)
	}
	received, err := svc.Events(inboxCaller(dormant.ID), dormant.ID, "inbox", "", 10)
	if err != nil {
		t.Fatalf("failed to read received events: %v", err)
	}
	if len(received.Events) != 0 {
		t.Fatalf("a message received before the session existed must not appear as delivered, got %+v", received.Events)
	}
	retained, err := svc.EventsRetained(inboxCaller(dormant.ID), dormant.ID, "inbox", "", 10)
	if err != nil {
		t.Fatalf("failed to read retained history: %v", err)
	}
	if !eventIDs(retained)[sent.ID] {
		t.Fatalf("retained history must still hold the message, got %+v", retained.Events)
	}
}

// TestReplacementReadsPredecessorHistory covers the same-owner replacement: the
// session that takes over can explicitly read what its predecessor's address holds,
// while a session of another owner cannot.
func TestReplacementReadsPredecessorHistory(t *testing.T) {
	svc := newInboxCore(t)
	ctx := context.Background()

	predecessor, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_predecessor", Title: "Predecessor", Harness: "omp", Workspace: "/tmp/replacement", OwnerID: "agent_replacement"})
	if err != nil {
		t.Fatalf("failed to register predecessor: %v", err)
	}
	sender, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_dispatch", Title: "Dispatch", Harness: "omp", Workspace: "/tmp/dispatch", OwnerID: "agent_dispatch"})
	if err != nil {
		t.Fatalf("failed to register sender: %v", err)
	}
	sent, err := svc.Send(ctx, sender.ID, model.SendRequest{Target: model.SessionAddress(predecessor.ID), Content: "unfinished", Data: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatalf("failed to send to the predecessor address: %v", err)
	}
	if err := svc.EndSession(ctx, predecessor.ID); err != nil {
		t.Fatalf("failed to end the predecessor session: %v", err)
	}

	replacement, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_replacement", Title: "Replacement", Harness: "omp", Workspace: "/tmp/replacement", OwnerID: "agent_replacement"})
	if err != nil {
		t.Fatalf("failed to register replacement: %v", err)
	}
	retained, err := svc.EventsRetained(inboxCaller(replacement.ID), replacement.ID, "inbox", "", 10)
	if err != nil {
		t.Fatalf("failed to read retained history as the replacement: %v", err)
	}
	if !eventIDs(retained)[sent.ID] {
		t.Fatalf("the same-owner replacement must read the predecessor's messages, got %+v", retained.Events)
	}

	outsider, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_unrelated", Title: "Unrelated", Harness: "omp", Workspace: "/tmp/unrelated", OwnerID: "agent_unrelated"})
	if err != nil {
		t.Fatalf("failed to register an unrelated session: %v", err)
	}
	otherRetained, err := svc.EventsRetained(inboxCaller(outsider.ID), outsider.ID, "inbox", "", 10)
	if err != nil {
		t.Fatalf("failed to read retained history as an unrelated session: %v", err)
	}
	if eventIDs(otherRetained)[sent.ID] {
		t.Fatal("a session of another owner must not read the predecessor's messages")
	}
	if _, err := svc.Detail(inboxCaller(outsider.ID), outsider.ID, sent.ID, false); err == nil {
		t.Fatal("a session of another owner must not open the predecessor's message")
	}
}

// TestDefaultAddressRejectsNewSessionSubscription covers the delivery rule: an
// implicit address only ever delivers in-session.
func TestDefaultAddressRejectsNewSessionSubscription(t *testing.T) {
	svc := newInboxCore(t)
	ctx := context.Background()

	sess, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_no_launch", Title: "No launch", Harness: "omp", Workspace: "/tmp/no-launch"})
	if err != nil {
		t.Fatalf("failed to register session: %v", err)
	}
	_, err = svc.CreateSubscription(inboxCaller(sess.ID), model.Subscription{
		Mode:    model.SubscriptionModeNewSession,
		App:     "inbox",
		Channel: model.SessionAddress(sess.ID),
		NewSessionSetup: &model.NewSessionSetup{
			Runtime:     "herdr",
			Instruction: "open a session",
		},
	})
	if err == nil {
		t.Fatal("an implicit Inbox address must refuse a new-session subscription")
	}
}

// TestDefaultAddressSendKeepsBusinessPayload covers the payload: ordinary KV data
// keeps its exact JSON, including integers wider than a float64 and keys such as
// mentions that carry no special meaning.
func TestDefaultAddressSendKeepsBusinessPayload(t *testing.T) {
	svc := newInboxCore(t)
	ctx := context.Background()

	sender, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_payload_send", Title: "Payload sender", Harness: "omp", Workspace: "/tmp/payload-send"})
	if err != nil {
		t.Fatalf("failed to register sender: %v", err)
	}
	receiver, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_payload_recv", Title: "Payload receiver", Harness: "omp", Workspace: "/tmp/payload-recv"})
	if err != nil {
		t.Fatalf("failed to register receiver: %v", err)
	}
	payload := json.RawMessage(`{"order_id":9007199254740993,"amount":12345678901234567890,"mentions":["sess_payload_recv"]}`)
	sent, err := svc.Send(ctx, sender.ID, model.SendRequest{Target: model.SessionAddress(receiver.ID), Content: "payload", Data: payload})
	if err != nil {
		t.Fatalf("failed to send the business payload: %v", err)
	}
	detail, err := svc.Detail(inboxCaller(receiver.ID), receiver.ID, sent.ID, false)
	if err != nil {
		t.Fatalf("failed to open the delivered message: %v", err)
	}
	for _, exact := range []string{`9007199254740993`, `12345678901234567890`, `"mentions":["sess_payload_recv"]`} {
		if !strings.Contains(string(detail.Event.Data), exact) {
			t.Fatalf("the delivered payload must keep %s verbatim, got %s", exact, detail.Event.Data)
		}
	}
	if detail.Event.ReplyTo != model.SessionAddress(sender.ID) {
		t.Fatalf("the detail must carry the automatic reply address, got %q", detail.Event.ReplyTo)
	}
}
