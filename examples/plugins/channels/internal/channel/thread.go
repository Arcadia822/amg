package channel

import "strings"

// MergeKeyPrefix namespaces a thread merge key. Core's notification replacement is
// keyed by (subscriber, app, merge_key), so the prefix keeps a thread identity from
// ever colliding with another App's own merge scheme while still being readable.
const MergeKeyPrefix = "thread:"

// ThreadRoot normalizes the thread a message belongs to. A platform reports the
// three parts unevenly - an explicit thread id only for topic messages, a root id
// only for replies - so the first one that exists wins and a message that is
// neither is its own thread root. Slack and Discord follow the same rule with
// their own fields, which is what makes "one notification per thread" mean the
// same thing on every channel.
func ThreadRoot(threadID, rootID, messageID string) string {
	for _, candidate := range []string{threadID, rootID, messageID} {
		if trimmed := strings.TrimSpace(candidate); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

// MergeKey is the envelope merge key for one thread root. An empty root yields an
// empty key so an event without a usable thread identity is never merged into an
// unrelated one.
func MergeKey(threadRoot string) string {
	root := strings.TrimSpace(threadRoot)
	if root == "" {
		return ""
	}
	return MergeKeyPrefix + root
}

// IsThreadReply reports whether a message continues an existing thread rather than
// starting one. A message that is its own root is a fresh message even when the
// platform called it a topic.
func IsThreadReply(threadRoot, messageID string) bool {
	root := strings.TrimSpace(threadRoot)
	return root != "" && root != strings.TrimSpace(messageID)
}
