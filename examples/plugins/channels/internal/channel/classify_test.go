package channel

import "testing"

// TestClassifyPriority verifies that an address outranks a thread and a plain
// message is the fallback.
func TestClassifyPriority(t *testing.T) {
	cases := []struct {
		name string
		in   Message
		want string
	}{
		{"mention in a group", Message{MentionsBot: true, ChatType: ChatTypeGroup}, TypeMessageMention},
		{"direct message is an address even without a mention flag", Message{ChatType: ChatTypeP2P}, TypeMessageMention},
		{"reply in a group", Message{ChatType: ChatTypeGroup, Threaded: true}, TypeThreadReply},
		{"plain group message", Message{ChatType: ChatTypeGroup}, TypeMessageReceived},
	}
	for _, tc := range cases {
		if got := Classify(tc.in); got != tc.want {
			t.Errorf("%s: Classify(%+v) = %q, want %q", tc.name, tc.in, got, tc.want)
		}
	}
}
