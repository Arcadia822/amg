package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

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

// inboxRuleChannels lists the Inbox rules currently in effect for a session. A
// cancelled rule stays readable as a terminal fact, but it no longer receives on
// its address, so it is not a rule in effect.
func inboxRuleChannels(t *testing.T, svc *Service, sessionID string) map[string]model.Subscription {
	t.Helper()
	subs, err := svc.SubscriptionsForSubscriber(context.Background(), sessionID)
	if err != nil {
		t.Fatalf("failed to list subscriptions: %v", err)
	}
	rules := map[string]model.Subscription{}
	for _, sub := range subs {
		if sub.App == "inbox" && sub.Status == model.SubscriptionStatusActive {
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

// TestSameOwnerHistoryBeyondSiblingLimit covers the owner relation as the read
// authority: a replacement reads its predecessor's address and history no matter
// how many newer sessions the same owner registered afterwards, while a session
// of another owner still gets nothing.
func TestSameOwnerHistoryBeyondSiblingLimit(t *testing.T) {
	svc := newInboxCore(t)
	ctx := context.Background()

	const ownerID = "agent_many_sessions"
	predecessor, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_many_old", Title: "Predecessor", Harness: "omp", Workspace: "/tmp/many", OwnerID: ownerID})
	if err != nil {
		t.Fatalf("failed to register the predecessor: %v", err)
	}
	sender, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_many_sender", Title: "Sender", Harness: "omp", Workspace: "/tmp/many-sender", OwnerID: "agent_many_sender"})
	if err != nil {
		t.Fatalf("failed to register the sender: %v", err)
	}
	sent, err := svc.Send(ctx, sender.ID, model.SendRequest{Target: model.SessionAddress(predecessor.ID), Content: "unfinished", Data: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatalf("failed to send to the predecessor address: %v", err)
	}
	if err := svc.EndSession(ctx, predecessor.ID); err != nil {
		t.Fatalf("failed to end the predecessor: %v", err)
	}
	// More sessions than any bounded sibling list would keep: the older address
	// must stay readable by fact, not by position in a list.
	for i := range 130 {
		if _, err := svc.RegisterSession(ctx, model.Subscriber{
			ID:        fmt.Sprintf("sess_many_%03d", i),
			Title:     "Sibling",
			Harness:   "omp",
			Workspace: "/tmp/many",
			OwnerID:   ownerID,
		}); err != nil {
			t.Fatalf("failed to register sibling %d: %v", i, err)
		}
	}

	replacement, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_many_replacement", Title: "Replacement", Harness: "omp", Workspace: "/tmp/many", OwnerID: ownerID})
	if err != nil {
		t.Fatalf("failed to register the replacement: %v", err)
	}
	retained, err := svc.EventsRetained(inboxCaller(replacement.ID), replacement.ID, "inbox", "", 100)
	if err != nil {
		t.Fatalf("failed to read retained history as the replacement: %v", err)
	}
	if !eventIDs(retained)[sent.ID] {
		t.Fatalf("retained history must not silently drop the predecessor's message, got %+v", retained.Events)
	}
	detail, err := svc.Detail(inboxCaller(replacement.ID), replacement.ID, sent.ID, false)
	if err != nil {
		t.Fatalf("a known predecessor event must be readable by fact: %v", err)
	}
	if detail.Event.ID != sent.ID {
		t.Fatalf("opened event %s, want %s", detail.Event.ID, sent.ID)
	}

	outsider, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_many_outsider", Title: "Outsider", Harness: "omp", Workspace: "/tmp/many-outsider", OwnerID: "agent_many_outsider"})
	if err != nil {
		t.Fatalf("failed to register the outsider: %v", err)
	}
	if _, err := svc.Detail(inboxCaller(outsider.ID), outsider.ID, sent.ID, false); !errors.Is(err, model.ErrUnauthorized) {
		t.Fatalf("a session of another owner must not open the predecessor event, got %v", err)
	}
	otherRetained, err := svc.EventsRetained(inboxCaller(outsider.ID), outsider.ID, "inbox", "", 100)
	if err != nil {
		t.Fatalf("failed to read the outsider's retained history: %v", err)
	}
	if eventIDs(otherRetained)[sent.ID] {
		t.Fatal("a session of another owner must not read the predecessor's messages")
	}
}

// TestDefaultRuleInitializationResumesAfterFailure covers a registration whose
// second default rule write failed after the session row was committed: the next
// registration must resume the missing rule instead of trusting a "first
// registration" flag. Once initialization is complete, a cancelled rule still
// stays cancelled across reconnects.
func TestDefaultRuleInitializationResumesAfterFailure(t *testing.T) {
	svc := newInboxCore(t)
	ctx := context.Background()

	sub := model.Subscriber{ID: "sess_init_retry", Title: "Init retry", Harness: "omp", Workspace: "/tmp/init-retry"}
	if _, err := svc.db.ExecContext(ctx, `
		CREATE TRIGGER fail_default_agent_rule BEFORE INSERT ON subscriptions
		WHEN NEW.channel LIKE 'agent.%'
		BEGIN
			SELECT RAISE(ABORT, 'injected default rule failure');
		END
	`); err != nil {
		t.Fatalf("failed to install the failure trigger: %v", err)
	}
	if _, err := svc.RegisterSession(ctx, sub); err == nil {
		t.Fatal("a failed default rule write must fail the registration")
	}
	partial := inboxRuleChannels(t, svc, sub.ID)
	if _, ok := partial[model.SessionAddress(sub.ID)]; !ok || len(partial) != 1 {
		t.Fatalf("only the session address rule must exist after the failed write, got %+v", partial)
	}
	if _, err := svc.db.ExecContext(ctx, `DROP TRIGGER fail_default_agent_rule`); err != nil {
		t.Fatalf("failed to drop the failure trigger: %v", err)
	}

	registered, err := svc.RegisterSession(ctx, sub)
	if err != nil {
		t.Fatalf("the retry must complete the registration: %v", err)
	}
	rules := inboxRuleChannels(t, svc, registered.ID)
	for _, address := range []string{model.SessionAddress(registered.ID), model.AgentAddress(registered.OwnerID)} {
		if _, ok := rules[address]; !ok {
			t.Fatalf("the retry must register the missing default rule %s, got %+v", address, rules)
		}
	}
	if len(rules) != 2 {
		t.Fatalf("a resumed registration must hold exactly the two default rules, got %+v", rules)
	}

	// A completed initialization never re-runs, so the cancellation survives.
	if err := svc.Unsubscribe(inboxCaller(registered.ID), registered.ID, rules[model.AgentAddress(registered.OwnerID)].ID); err != nil {
		t.Fatalf("failed to cancel the owner's default rule: %v", err)
	}
	if _, err := svc.RegisterSession(ctx, sub); err != nil {
		t.Fatalf("failed to reconnect the session: %v", err)
	}
	if left := inboxRuleChannels(t, svc, registered.ID); len(left) != 1 {
		t.Fatalf("a cancelled default rule must stay cancelled across reconnects, got %+v", left)
	} else if _, ok := left[model.SessionAddress(registered.ID)]; !ok {
		t.Fatalf("the remaining default rule must be the session address, got %+v", left)
	}
}

// TestSessionAddressTargetRequiresSessionKind covers the target behind a session
// default address: an Agent row behind the same prefix is refused, because no
// Session can ever own that address, while an ended Session's address still
// accepts delivery for a replacement of its owner.
func TestSessionAddressTargetRequiresSessionKind(t *testing.T) {
	svc := newInboxCore(t)
	ctx := context.Background()

	sender, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_target_sender", Title: "Sender", Harness: "omp", Workspace: "/tmp/target-sender"})
	if err != nil {
		t.Fatalf("failed to register the sender: %v", err)
	}
	if err := svc.PutAgent(ctx, model.Subscriber{ID: "agent_target_only", Title: "Agent only"}, model.AgentSettings{Harness: "omp", Workspace: "/tmp/target-agent"}); err != nil {
		t.Fatalf("failed to register the agent: %v", err)
	}
	_, err = svc.Send(ctx, sender.ID, model.SendRequest{Target: model.SessionAddress("agent_target_only"), Content: "must not be admitted", Data: json.RawMessage(`{}`)})
	if !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), "not a session") {
		t.Fatalf("an Agent row behind a session address must be refused as the wrong kind, got %v", err)
	}

	ended, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_target_ended", Title: "Ended", Harness: "omp", Workspace: "/tmp/target-ended"})
	if err != nil {
		t.Fatalf("failed to register the session to end: %v", err)
	}
	if err := svc.EndSession(ctx, ended.ID); err != nil {
		t.Fatalf("failed to end the session: %v", err)
	}
	if _, err := svc.Send(ctx, sender.ID, model.SendRequest{Target: model.SessionAddress(ended.ID), Content: "waits for a replacement", Data: json.RawMessage(`{}`)}); err != nil {
		t.Fatalf("an ended session's address must still accept delivery: %v", err)
	}
}

// TestSameOwnerNotificationReadCoversOwnerRelation covers a same-owner read of a
// predecessor's notifications: it returns the authorized entries without waiting
// on the connection the listing itself holds, and it never widens what the caller
// may read - another owner sees nothing, and a cancelled own address stays
// unread.
func TestSameOwnerNotificationReadCoversOwnerRelation(t *testing.T) {
	svc := newInboxCore(t)
	ctx := context.Background()

	const ownerID = "agent_notify_team"
	predecessor, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_notify_old", Title: "Predecessor", Harness: "omp", Workspace: "/tmp/notify-team", OwnerID: ownerID})
	if err != nil {
		t.Fatalf("failed to register the predecessor: %v", err)
	}
	sender, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_notify_sender", Title: "Sender", Harness: "omp", Workspace: "/tmp/notify-sender", OwnerID: "agent_notify_sender"})
	if err != nil {
		t.Fatalf("failed to register the sender: %v", err)
	}
	replacement, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_notify_replacement", Title: "Replacement", Harness: "omp", Workspace: "/tmp/notify-team", OwnerID: ownerID})
	if err != nil {
		t.Fatalf("failed to register the replacement: %v", err)
	}

	// The default rule is the delivery rule, so enabling notify on it is what
	// makes the delivered message a notification the listing has to authorize.
	rule := inboxRuleChannels(t, svc, predecessor.ID)[model.SessionAddress(predecessor.ID)]
	rule.EnableNotify = true
	if _, err := svc.CreateSubscription(inboxCaller(predecessor.ID), rule); err != nil {
		t.Fatalf("failed to enable notify on the default rule: %v", err)
	}
	sent, err := svc.Send(ctx, sender.ID, model.SendRequest{Target: model.SessionAddress(predecessor.ID), Content: "notify me", Data: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatalf("failed to send to the predecessor: %v", err)
	}

	own, err := svc.Notifications(inboxCaller(predecessor.ID), predecessor.ID)
	if err != nil || len(own) != 1 || own[0].EventID != sent.ID {
		t.Fatalf("own notifications = %+v (err %v), want one for %s", own, err, sent.ID)
	}

	// The same owner reads the predecessor's notification through the owner
	// relation; the read must not wait on a connection it already holds.
	readCtx, cancelRead := context.WithTimeout(inboxCaller(replacement.ID), 5*time.Second)
	defer cancelRead()
	shared, err := svc.Notifications(readCtx, predecessor.ID)
	if err != nil || len(shared) != 1 || shared[0].EventID != sent.ID {
		t.Fatalf("same-owner notification read = %+v (err %v, context %v), want the predecessor's notification %s", shared, err, readCtx.Err(), sent.ID)
	}

	outsider, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_notify_outsider", Title: "Outsider", Harness: "omp", Workspace: "/tmp/notify-outsider", OwnerID: "agent_notify_outsider"})
	if err != nil {
		t.Fatalf("failed to register the outsider: %v", err)
	}
	if foreign, err := svc.Notifications(inboxCaller(outsider.ID), predecessor.ID); err != nil || len(foreign) != 0 {
		t.Fatalf("another owner's notification read = %+v (err %v), want nothing", foreign, err)
	}

	// A listing must not block unrelated core work behind the connection it holds.
	done := make(chan error, 2)
	go func() {
		_, err := svc.Notifications(inboxCaller(replacement.ID), predecessor.ID)
		done <- err
	}()
	go func() {
		_, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_notify_concurrent", Title: "Concurrent", Harness: "omp", Workspace: "/tmp/notify-concurrent", OwnerID: "agent_notify_concurrent"})
		done <- err
	}()
	for range 2 {
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("a concurrent notification read and registration must both succeed: %v", err)
			}
		case <-time.After(15 * time.Second):
			t.Fatal("a notification read and an unrelated registration must not block each other")
		}
	}

	// Cancelling the address the message arrived on narrows reads back: the
	// session no longer reads it, retained history excludes it, and a clear over
	// the remaining scope leaves its delivered state untouched.
	if err := svc.Unsubscribe(inboxCaller(predecessor.ID), predecessor.ID, rule.ID); err != nil {
		t.Fatalf("failed to cancel the predecessor's own address rule: %v", err)
	}
	if _, err := svc.Detail(inboxCaller(predecessor.ID), predecessor.ID, sent.ID, false); !errors.Is(err, model.ErrUnauthorized) {
		t.Fatalf("a cancelled own address must stay unreadable, got %v", err)
	}
	if foreign, err := svc.Notifications(inboxCaller(predecessor.ID), predecessor.ID); err != nil || len(foreign) != 0 {
		t.Fatalf("a cancelled own address must not serve its notifications, got %+v (err %v)", foreign, err)
	}
	retained, err := svc.EventsRetained(inboxCaller(predecessor.ID), predecessor.ID, "inbox", "", 100)
	if err != nil {
		t.Fatalf("failed to read retained history after the cancellation: %v", err)
	}
	if eventIDs(retained)[sent.ID] {
		t.Fatal("retained history must not include a cancelled own address")
	}
	if err := svc.Clear(inboxCaller(predecessor.ID), predecessor.ID, model.ClearRequest{Target: "badges", AppID: "inbox"}); err != nil {
		t.Fatalf("clearing badges over the remaining scope failed: %v", err)
	}
	var seen int
	if err := svc.db.QueryRowContext(ctx, `
		SELECT seen FROM event_states WHERE subscriber_id = ? AND event_id = ?
	`, predecessor.ID, sent.ID).Scan(&seen); err != nil {
		t.Fatalf("failed to read the delivered state: %v", err)
	}
	if seen != 0 {
		t.Fatal("a clear must not mark an event from a cancelled own address seen")
	}
}
