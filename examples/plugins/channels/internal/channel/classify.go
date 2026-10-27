package channel

// Message is the platform-neutral fact set one inbound message provides. A
// channel fills it from its own event and Classify turns it into the one event
// type that message becomes: the contract says a single platform message wakes a
// subscriber at most once, so no channel may emit two events for one message and
// no channel may name a type of its own.
type Message struct {
	// Answered reports that this message is the validated answer to a pending
	// question. Only the channel that owns the question can set it, because only
	// that channel holds the correlation and option set it must match.
	Answered bool
	// MentionsBot reports that the message addresses this App's bot: a direct
	// message always does, and a shared one does when the bot is mentioned.
	MentionsBot bool
	// ChatType is one of ChatTypeP2P or ChatTypeGroup.
	ChatType string
	// Threaded reports that the message belongs to a thread or is itself a reply.
	Threaded bool
}

// Classify returns the one event type a message becomes. The order is the
// contract: a validated answer is an answer even when it was typed as a thread
// reply and even when it mentions the bot, and an addressed message is a mention
// even inside a thread.
func Classify(m Message) string {
	switch {
	case m.Answered:
		return TypeQuestionAnswered
	case m.MentionsBot || m.ChatType == ChatTypeP2P:
		return TypeMessageMention
	case m.Threaded:
		return TypeThreadReply
	default:
		return TypeMessageReceived
	}
}

// A card action that matches no pending question is still an event: the button
// was pressed, and a subscriber watching card clicks must see it. It carries no
// correlation, so it can never resolve a question Core did not record.
func ClassifyCardAction(answered bool) string {
	if answered {
		return TypeQuestionAnswered
	}
	return TypeCardAction
}
