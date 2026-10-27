package channel

import "testing"

// TestThreadRootNormalization pins the one thread identity every channel merges
// notifications on: the explicit thread, else the reply root, else the message
// itself.
func TestThreadRootNormalization(t *testing.T) {
	cases := []struct {
		name                    string
		threadID, rootID, msgID string
		wantRoot, wantMergeKey  string
		wantIsThreadReply       bool
	}{
		{"topic message", "omt_1", "om_root", "om_2", "omt_1", "thread:omt_1", true},
		{"reply without a topic", "", "om_root", "om_2", "om_root", "thread:om_root", true},
		{"fresh message", "", "", "om_3", "om_3", "thread:om_3", false},
		{"padded values are trimmed", " omt_9 ", "", "om_4", "omt_9", "thread:omt_9", true},
		{"nothing at all", "", "", "", "", "", false},
	}
	for _, tc := range cases {
		root := ThreadRoot(tc.threadID, tc.rootID, tc.msgID)
		if root != tc.wantRoot {
			t.Errorf("%s: ThreadRoot = %q, want %q", tc.name, root, tc.wantRoot)
		}
		if got := MergeKey(root); got != tc.wantMergeKey {
			t.Errorf("%s: MergeKey = %q, want %q", tc.name, got, tc.wantMergeKey)
		}
		if got := IsThreadReply(root, tc.msgID); got != tc.wantIsThreadReply {
			t.Errorf("%s: IsThreadReply = %v, want %v", tc.name, got, tc.wantIsThreadReply)
		}
	}
}

// TestMergeKeyIsNamespaced guards against a thread identity colliding with another
// App's merge scheme: the key Core replaces notifications on must be in this
// channel's namespace.
func TestMergeKeyIsNamespaced(t *testing.T) {
	if got, want := MergeKey("om_1"), "thread:om_1"; got != want {
		t.Fatalf("MergeKey = %q, want %q", got, want)
	}
}
