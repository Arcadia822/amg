package channel

// Message is the platform-neutral fact set one inbound message provides. A
// channel fills it from its own event and Classify turns it into the one event
// type that message becomes: the contract says a single platform message wakes a
// subscriber at most once, so no channel may emit two events for one message and
// no channel may name a type of its own.
type Message struct {
	// MentionsBot reports that the message addresses this App's bot: a direct
	// message always does, and a shared one does when the bot is mentioned.
	MentionsBot bool
	// ChatType is one of ChatTypeP2P or ChatTypeGroup.
	ChatType string
	// Threaded reports that the message belongs to a thread or is itself a reply.
	Threaded bool
}

// Classify returns the one event type a message becomes. The order is the
// contract: an addressed message is a mention even inside a thread.
func Classify(m Message) string {
	switch {
	case m.MentionsBot || m.ChatType == ChatTypeP2P:
		return TypeMessageMention
	case m.Threaded:
		return TypeThreadReply
	default:
		return TypeMessageReceived
	}
}
