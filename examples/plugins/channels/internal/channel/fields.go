// Package channel holds the part of a chat-channel App that is a fact about the AMG
// contract rather than about one platform: the subscribable data fields, the
// one-event-per-message type rule, the thread key a notification merges on, the
// pending-question store, the delivery fact a platform send must prove, and the
// stderr logger a plugin process needs because its stdout is the JSON-RPC channel.
//
// It deliberately declares no platform interface. A channel App implements its own
// transport and reuses these rules, so Slack and Discord can share them without any
// of the three inheriting an abstraction invented for one.
package channel

// Event types every channel App emits. One platform message becomes exactly one
// event, chosen by the priority Classify applies; a channel therefore never names a
// type of its own, and a subscriber's filter means the same thing on every platform.
const (
	TypeMessageMention   = "message.mention"
	TypeMessageReceived  = "message.received"
	TypeThreadReply      = "thread.reply"
	TypeCardAction       = "card.action"
	TypeQuestionAnswered = "question.answered"
)

// The data fields the channel contract makes subscribable. They are declared as
// root properties of the App's schema so a filter reads them as data.<field>.
const (
	FieldChatID      = "chat_id"
	FieldChatType    = "chat_type"
	FieldThreadID    = "thread_id"
	FieldSender      = "sender"
	FieldSenderType  = "sender_type"
	FieldMentionsBot = "mentions_bot"
)

// chat_type values. Feishu and Slack both distinguish a direct conversation from a
// shared one, and the assistant rule ("a direct message is addressed to the bot")
// depends on the distinction.
const (
	ChatTypeP2P   = "p2p"
	ChatTypeGroup = "group"
)

// sender_type values: whether the message came from a person or from an app.
const (
	SenderTypeUser = "user"
	SenderTypeBot  = "bot"
)

// DataProperties is the data declaration every channel App shares: the five
// subscribable fields the contract names, plus sender_type. A platform adds its own
// transport fields beside these, never a second spelling of one of them.
func DataProperties() map[string]any {
	return map[string]any{
		FieldChatID: map[string]any{
			"type":        "string",
			"description": "平台会话 ID；回复和提问都用它定位会话",
		},
		FieldChatType: map[string]any{
			"type":        "string",
			"enum":        []string{ChatTypeP2P, ChatTypeGroup},
			"description": "单聊还是群聊",
		},
		FieldThreadID: map[string]any{
			"type":        "string",
			"description": "归一化后的线程根：平台线程 ID，否则回复根，否则消息自身",
		},
		FieldSender: map[string]any{
			"type":        "string",
			"description": "发送者平台 ID",
		},
		FieldSenderType: map[string]any{
			"type":        "string",
			"enum":        []string{SenderTypeUser, SenderTypeBot},
			"description": "发送者是人还是应用",
		},
		FieldMentionsBot: map[string]any{
			"type":        "boolean",
			"description": "这条消息是否 @ 了本 App 的机器人；单聊视为 true",
		},
	}
}
