package channel

import "testing"

// TestClassifyPriority pins the one-event-per-message type rule. The order is the
// contract: an answer outranks an address, an address outranks a thread, and a
// plain message is the fallback.
func TestClassifyPriority(t *testing.T) {
	cases := []struct {
		name string
		in   Message
		want string
	}{
		{"validated answer wins over a mention inside a thread", Message{Answered: true, MentionsBot: true, Threaded: true}, TypeQuestionAnswered},
		{"mention in a group", Message{MentionsBot: true, ChatType: ChatTypeGroup}, TypeMessageMention},
		{"direct message is an address even without a mention flag", Message{ChatType: ChatTypeP2P}, TypeMessageMention},
		{"reply in a group", Message{ChatType: ChatTypeGroup, Threaded: true}, TypeThreadReply},
		{"plain group message", Message{ChatType: ChatTypeGroup}, TypeMessageReceived},
		{"answer in a direct message", Message{Answered: true, ChatType: ChatTypeP2P}, TypeQuestionAnswered},
	}
	for _, tc := range cases {
		if got := Classify(tc.in); got != tc.want {
			t.Errorf("%s: Classify(%+v) = %q, want %q", tc.name, tc.in, got, tc.want)
		}
	}
}

// TestClassifyCardAction proves an unvalidated click is still an event but is never
// an answer: only a click that matched a recorded question may resolve one.
func TestClassifyCardAction(t *testing.T) {
	if got := ClassifyCardAction(true); got != TypeQuestionAnswered {
		t.Fatalf("a validated click must be %q, got %q", TypeQuestionAnswered, got)
	}
	if got := ClassifyCardAction(false); got != TypeCardAction {
		t.Fatalf("an unmatched click must be %q, got %q", TypeCardAction, got)
	}
}
