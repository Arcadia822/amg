package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/arcadia/amg/examples/plugins/channels/internal/channel"
	"github.com/arcadia/amg/pkg/model"
	plugin "github.com/arcadia/amg/pkg/plugin"

	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

// threadToolName is the one tool this App adds to the catalog.
const threadToolName = "lark_thread_open"

// msgTypeText is the platform message type of a plain text message: the first
// message of a new lane, and every later message a session sends into it.
const msgTypeText = "text"

// threadReceipt is what one lark_thread_open call tells its caller. The channel is
// the value a subscriber filters on, so a session can watch exactly its own
// thread; reused says the thread already existed and the content was appended to
// it instead of a second thread being created.
type threadReceipt struct {
	LaneID          string `json:"lane_id"`
	ThreadID        string `json:"thread_id"`
	ChatID          string `json:"chat_id,omitempty"`
	Channel         string `json:"channel"`
	RootMessageID   string `json:"root_message_id"`
	MessageID       string `json:"message_id,omitempty"`
	ThreadMessageID string `json:"thread_message_id"`
	CardMessageID   string `json:"card_message_id,omitempty"`
	Reused          bool   `json:"reused"`
}

// threadArgs is the tool input. Content is the message the human reads first;
// title only names the status card.
type threadArgs struct {
	Content string `json:"content"`
	Title   string `json:"title"`
	Card    string `json:"card"`
}

// threadTool declares lark_thread_open. It is the only way a session gets a Feishu
// thread of its own: everything it writes through this tool lands in a
// conversation the human already accepted, and the reply address it returns is
// what the session subscribes to.
func (b *bridge) threadTool() plugin.Tool {
	return plugin.Tool{
		Name:       threadToolName,
		ResourceID: b.resource.ID,
		Description: "Open the Feishu thread of this session, or append to it when it already exists. " +
			"The thread lives in the owner's direct conversation with this bot and carries a status card " +
			"showing whether the session can currently receive replies. The result names the thread's channel, " +
			"which a subscription filters on to receive what the human answers in that thread.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"content": map[string]any{
					"type":        "string",
					"description": "消息正文：新建线程时作为第一条消息，复用线程时追加到该线程",
				},
				"title": map[string]any{
					"type":        "string",
					"description": "状态卡片的标题；留空时用线程标识",
				},
				"card": map[string]any{
					"type":        "string",
					"description": "可选的 Feishu Schema 2.0 交互卡片 JSON；发送到本会话自己的线程里，调用方拥有卡片内容",
				},
			},
			"required": []string{"content"},
		},
		Handler: b.openThread,
	}
}

// openThread creates the session's lane or reuses the open one.
//
// The order is the contract: the record is checked before the platform is written,
// because a second thread for the same session would split the human's replies
// across two channels; the card is rendered from the session fact read before the
// send, so the human sees the state the thread was opened in; and the lane is
// stored only after the platform returned the thread identity that makes it
// reachable.
func (b *bridge) openThread(ctx context.Context, scope model.ToolCallScope, input json.RawMessage) (any, error) {
	b.threadMu.Lock()
	defer b.threadMu.Unlock()
	var args threadArgs
	if err := json.Unmarshal(input, &args); err != nil {
		return nil, fmt.Errorf("%s: invalid arguments: %w", threadToolName, err)
	}
	content := strings.TrimSpace(args.Content)
	if content == "" {
		return nil, fmt.Errorf("%s: content is required: it is the message the human reads", threadToolName)
	}
	cardPayload, err := normalizeCard(args.Card)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", threadToolName, err)
	}
	session := strings.TrimSpace(scope.Caller().SessionID)
	if session == "" {
		return nil, fmt.Errorf("%s: the call has no session caller", threadToolName)
	}
	if isGrp, err := b.isCustomerGroupOwner(ctx, scope.Store(), scope.Caller().OwnerID); err == nil && isGrp {
		return nil, fmt.Errorf("%w: %s is unavailable to customer-group actors", model.ErrForbidden, threadToolName)
	}
	book := b.laneBook(scope.Store())
	lane, open, err := book.OpenFor(ctx, session)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", threadToolName, err)
	}
	// One logical card send has one key, whether this call creates or reuses the
	// lane: a retry after a lost receipt targets the same platform message.
	cardKey := laneCardRequestKey(b.resource.ID+":"+session, args.Title, content, cardPayload)
	if open {
		messageID, err := b.appendToLane(ctx, lane, withAMGPrefix(content))
		if err != nil {
			return nil, err
		}
		cardMessageID := ""
		if cardPayload != "" {
			token, tokenErr := b.tokens.get(ctx)
			if tokenErr != nil {
				return nil, fmt.Errorf("%s: credential unavailable, nothing was sent: %w", threadToolName, tokenErr)
			}
			cardMessageID, _, _, err = b.sendLaneCard(ctx, token, lane.ThreadMessageID, cardPayload, cardKey)
			if err != nil {
				return nil, fmt.Errorf("%s: text message %s was already sent, but the card failed: %w", threadToolName, messageID, err)
			}
		}
		// The subscription is re-stated on every call under the lane's own id: a
		// retry after a partial failure converges on the one record instead of
		// creating a second subscription for the same thread.
		if err := b.subscribeLane(ctx, scope, lane); err != nil {
			return nil, err
		}
		return laneReceipt(lane, true, messageID, cardMessageID), nil
	}

	// A thread whose record cannot be stored could never be reached again, so the
	// room is checked before anything exists on the platform.
	if err := book.CheckRoom(ctx); err != nil {
		if errors.Is(err, channel.ErrLaneFull) {
			return nil, fmt.Errorf("lane_store_full: %w", err)
		}
		return nil, fmt.Errorf("%s: %w", threadToolName, err)
	}

	owner := strings.TrimSpace(b.cfg.ownerOpenID)
	if owner == "" {
		return nil, fmt.Errorf("%s: no owner is configured; set lark/owner_open_id (%s) so the thread has somewhere to live",
			threadToolName, ownerOpenIDEnv)
	}
	if !userIDPattern.MatchString(owner) {
		return nil, fmt.Errorf("%s: lark/owner_open_id (%s) is not an open id (ou_ ...)", threadToolName, ownerOpenIDEnv)
	}

	fact := b.sessionFact(ctx, scope, session)
	realState := channel.LaneState(fact)
	initialState := channel.LaneStateConnecting
	if realState == channel.LaneStateUnknown || realState == channel.LaneStateEnded {
		initialState = realState
	}
	token, err := b.tokens.get(ctx)
	if err != nil {
		return nil, fmt.Errorf("%s: credential unavailable, nothing was sent: %w", threadToolName, err)
	}

	// The idempotency key is derived from what the call is about, so a retry after
	// an unknown outcome lands on the message the platform already created instead
	// of opening a second thread.
	digest := laneRequestDigest(b.resource.ID+":"+session, args.Title, content+"\x00"+cardPayload)

	content = withAMGPrefix(content)
	rootID, chatID, err := b.sendLaneRoot(ctx, token, owner, content, "lane-"+digest)
	if err != nil {
		return nil, err
	}
	laneID, err := newLaneID()
	if err != nil {
		return nil, fmt.Errorf("%s: %w", threadToolName, err)
	}
	card, err := laneCard(channel.Lane{
		ID:              laneID,
		SessionID:       session,
		ChatID:          chatID,
		RootMessageID:   rootID,
		ThreadMessageID: rootID,
		ThreadID:        "",
		Channel:         "",
		Status:          channel.LaneStatusOpen,
		Rendered:        initialState,
		CreatedAt:       time.Now().UTC(),
		UpdatedAt:       time.Now().UTC(),
	}, initialState, fact, args.Title)
	if err != nil {
		return nil, err
	}

	threadMessageID, threadID, repliedChatID, err := b.sendLaneCard(ctx, token, rootID, card, "lane-card-"+digest)
	if err != nil {
		return nil, fmt.Errorf("%s: text message %s was already sent, but the thread card failed: %w", threadToolName, rootID, err)
	}
	if threadID == "" {
		// Without the platform's thread identity the thread can never be
		// subscribed to, and a made-up channel would match nothing: report the
		// missing fact instead of storing an unreachable lane.
		return nil, fmt.Errorf("%s: the platform created the thread message %s but returned no thread id, so its replies cannot be routed yet", threadToolName, threadMessageID)
	}
	if chatID == "" {
		chatID = repliedChatID
	}

	lane = channel.Lane{
		ID:              laneID,
		SessionID:       session,
		ResourceID:      b.resource.ID,
		ChatID:          chatID,
		RootMessageID:   rootID,
		ThreadMessageID: threadMessageID,
		ThreadID:        threadID,
		Channel:         channel.LaneChannel(threadID),
		Status:          channel.LaneStatusOpen,
		Rendered:        initialState,
		UpdatedAt:       time.Now().UTC(),
	}
	if err := book.Create(ctx, lane); err != nil {
		if errors.Is(err, channel.ErrLaneFull) {
			return nil, fmt.Errorf("lane_store_full: %w", err)
		}
		return nil, fmt.Errorf("%s: the thread exists as %s but its lane was not recorded: %w", threadToolName, threadID, err)
	}
	if err := b.subscribeLane(ctx, scope, lane); err != nil {
		return nil, fmt.Errorf("%s: the thread %s exists but this session is not subscribed to it yet: %w", threadToolName, lane.Channel, err)
	}
	_ = b.catchUpThreadReplies(ctx, scope, lane, rootID, threadMessageID)
	if realState != initialState {
		if patchErr := b.patchLaneCard(ctx, token, lane, realState, fact, args.Title); patchErr != nil {
			b.logger.Warnf("initial lane card patch to %s: %v", realState, patchErr)
		} else {
			lane.Rendered = realState
			_, _ = book.MarkRendered(ctx, lane.ID, realState)
		}
	}
	cardMessageID := ""
	if cardPayload != "" {
		cardMessageID, _, _, err = b.sendLaneCard(ctx, token, lane.ThreadMessageID, cardPayload, cardKey)
		if err != nil {
			return nil, fmt.Errorf("%s: thread %s and text message %s were already sent, but the card failed: %w", threadToolName, lane.ThreadID, rootID, err)
		}
	}
	return laneReceipt(lane, false, rootID, cardMessageID), nil
}

// sessionState reads the session's reachability right before the card is
// rendered. A failed read is unknown, never offline: an unreadable fact is not
// evidence that the session is gone, and a session that is merely unreachable
// would then be described as ended.
func (b *bridge) sessionFact(ctx context.Context, scope model.AppContext, session string) *model.SessionFact {
	facts, err := scope.SessionFacts(ctx, []string{session})
	if err != nil {
		b.logger.Warnf("read session fact for %s: %v", session, err)
		return nil
	}
	for i := range facts {
		if facts[i].SessionID == session {
			return &facts[i]
		}
	}
	return nil
}

func withAMGPrefix(text string) string {
	trimmed := strings.TrimSpace(text)
	if strings.HasPrefix(trimmed, "【AMG】") {
		return trimmed
	}
	return "【AMG】 " + trimmed
}

func (b *bridge) catchUpThreadReplies(ctx context.Context, scope model.ToolCallScope, lane channel.Lane, rootID, cardID string) error {
	token, err := b.tokens.get(ctx)
	if err != nil {
		return err
	}
	resp, err := b.api.Im.Message.List(ctx,
		larkim.NewListMessageReqBuilder().
			ContainerIdType("thread").
			ContainerId(lane.ThreadID).
			SortType("ByCreateTimeAsc").
			Build(),
		tenantTokenOption(token),
	)
	if err != nil {
		b.logger.Warnf("catch-up thread %s messages: %v", lane.ThreadID, err)
		return nil
	}
	if resp == nil || resp.Data == nil {
		return nil
	}
	for _, msg := range resp.Data.Items {
		if msg == nil || msg.MessageId == nil {
			continue
		}
		msgID := *msg.MessageId
		if msgID == rootID || msgID == cardID {
			continue
		}
		if msg.Sender != nil && msg.Sender.SenderType != nil && *msg.Sender.SenderType == channel.SenderTypeBot {
			continue
		}
		sender := ""
		if msg.Sender != nil && msg.Sender.Id != nil {
			sender = *msg.Sender.Id
		}
		text := extractMessageText(msg)
		data := larkData{
			ChatID:      lane.ChatID,
			ChatType:    channel.ChatTypeP2P,
			ThreadID:    lane.ThreadID,
			Sender:      sender,
			SenderType:  channel.SenderTypeUser,
			MentionsBot: true,
			MessageID:   msgID,
			RootID:      rootID,
			ParentID:    value(msg.ParentId),
			MessageType: value(msg.MsgType),
			Text:        text,
		}
		event := model.Event{
			AppID:      b.app.ID,
			ResourceID: lane.ResourceID,
			Type:       channel.TypeThreadReply,
			Channel:    lane.Channel,
			DedupKey:   b.messageDedup(msgID),
			MergeKey:   b.resource.ID + ":" + channel.MergeKey(lane.ThreadID),
			OccurredAt: time.Now().UTC(),
			Summary:    messageSummary(channel.TypeThreadReply, data),
			Data:       mustJSON(data),
			Source:     model.Source{Platform: "lark", Verified: true},
		}
		if _, pubErr := scope.Publish(ctx, event); pubErr != nil {
			b.logger.Warnf("catch-up event publish %s: %v", msgID, pubErr)
		}
	}
	return nil
}

// extractMessageText reads one message returned by the platform's thread list
// API during catch-up. Without the live event's mention-name mapping, unnamed
// post mentions retain their platform identifiers. Unsupported message types keep
// the raw content as usable context.
func extractMessageText(msg *larkim.Message) string {
	if msg == nil || msg.Body == nil || msg.Body.Content == nil {
		return ""
	}
	raw := *msg.Body.Content
	if rendered := readableMessageBody(value(msg.MsgType), raw); rendered != "" {
		return rendered
	}
	return raw
}

// appendToLane writes one message into an existing lane thread. The reply targets
// the thread's card so the platform keeps it inside the thread the human already
// reads.
func (b *bridge) appendToLane(ctx context.Context, lane channel.Lane, content string) (string, error) {
	token, err := b.tokens.get(ctx)
	if err != nil {
		return "", fmt.Errorf("%s: credential unavailable, nothing was sent: %w", threadToolName, err)
	}
	sendCtx, cancel := context.WithTimeout(ctx, sendBudget)
	defer cancel()
	resp, err := b.api.Im.Message.Reply(sendCtx,
		larkim.NewReplyMessageReqBuilder().
			MessageId(lane.ThreadMessageID).
			Body(larkim.NewReplyMessageReqBodyBuilder().
				MsgType(msgTypeText).
				Content(textMessageContent(content)).
				ReplyInThread(true).
				Uuid(laneMessageKey(lane, content)).
				Build()).
			Build(),
		tenantTokenOption(token),
	)
	if err != nil {
		return "", laneSendError("append to thread "+lane.Channel, failedSend(err))
	}
	if resp == nil || resp.ApiResp == nil {
		return "", laneSendError("append to thread "+lane.Channel, unreadableSend("reply"))
	}
	result := classifyAnswer(resp.StatusCode, resp.CodeError.Code, resp.CodeError.Msg,
		replyMessageIDOf(resp.Data), replyChatIDOf(resp.Data))
	if tokenRejectedCodes[result.facts.BusinessCode] {
		b.tokens.invalidate()
	}
	if err := laneSendError("append to thread "+lane.Channel, result); err != nil {
		return "", err
	}
	if result.messageID == "" {
		return "", missingReceipt("append to thread " + lane.Channel)
	}
	return result.messageID, nil
}

// sendLaneRoot creates the conversation the thread lives in: one plain text
// message in the owner's direct conversation with this bot.
func (b *bridge) sendLaneRoot(ctx context.Context, token, owner, content, key string) (messageID, chatID string, err error) {
	sendCtx, cancel := context.WithTimeout(ctx, sendBudget)
	defer cancel()
	resp, err := b.api.Im.Message.Create(sendCtx,
		larkim.NewCreateMessageReqBuilder().
			ReceiveIdType(receiveIDTypeOpen).
			Body(larkim.NewCreateMessageReqBodyBuilder().
				ReceiveId(owner).
				MsgType(msgTypeText).
				Content(textMessageContent(content)).
				Uuid(key).
				Build()).
			Build(),
		tenantTokenOption(token),
	)
	if err != nil {
		return "", "", laneSendError("create the thread message", failedSend(err))
	}
	if resp == nil || resp.ApiResp == nil {
		return "", "", laneSendError("create the thread message", unreadableSend("create"))
	}
	result := classifyAnswer(resp.StatusCode, resp.CodeError.Code, resp.CodeError.Msg,
		messageIDOf(resp.Data), createdChatIDOf(resp.Data))
	if tokenRejectedCodes[result.facts.BusinessCode] {
		b.tokens.invalidate()
	}
	if err := laneSendError("create the thread message", result); err != nil {
		return "", "", err
	}
	if result.messageID == "" {
		return "", "", missingReceipt("create the thread message")
	}
	return result.messageID, result.chatID, nil
}

// sendLaneCard replies the status card into the thread the root message opened
// and reports the platform identities of that thread.
func (b *bridge) sendLaneCard(ctx context.Context, token, rootID, card, key string) (messageID, threadID, chatID string, err error) {
	sendCtx, cancel := context.WithTimeout(ctx, sendBudget)
	defer cancel()
	resp, err := b.api.Im.Message.Reply(sendCtx,
		larkim.NewReplyMessageReqBuilder().
			MessageId(rootID).
			Body(larkim.NewReplyMessageReqBodyBuilder().
				MsgType(msgTypeInteractive).
				Content(card).
				ReplyInThread(true).
				Uuid(key).
				Build()).
			Build(),
		tenantTokenOption(token),
	)
	if err != nil {
		return "", "", "", laneSendError("reply the status card", failedSend(err))
	}
	if resp == nil || resp.ApiResp == nil {
		return "", "", "", laneSendError("reply the status card", unreadableSend("reply"))
	}
	result := classifyAnswer(resp.StatusCode, resp.CodeError.Code, resp.CodeError.Msg,
		replyMessageIDOf(resp.Data), replyChatIDOf(resp.Data))
	if tokenRejectedCodes[result.facts.BusinessCode] {
		b.tokens.invalidate()
	}
	if err := laneSendError("reply the status card", result); err != nil {
		return "", "", "", err
	}
	if result.messageID == "" {
		return "", "", "", missingReceipt("reply the status card")
	}
	return result.messageID, replyThreadIDOf(resp.Data), result.chatID, nil
}

// subscribeLane makes this session the receiver of its own thread. The
// subscription id is derived from the lane, so restating it updates the same
// record instead of adding a second one; only the caller Core bound may be
// subscribed, and the tool never names an owner or a session.
func (b *bridge) subscribeLane(ctx context.Context, scope model.ToolCallScope, lane channel.Lane) error {
	notify := true
	if _, err := scope.Subscribe(ctx, model.SubscriptionRequest{
		ID:            laneSubscriptionID(lane.ID),
		Mode:          model.SubscriptionModeInSession,
		App:           b.app.ID,
		ResourceID:    lane.ResourceID,
		SessionScoped: lane.ResourceID != "",
		Channel:       lane.Channel,
		EnableNotify:  &notify,
	}); err != nil {
		return fmt.Errorf("%s: subscribe this session to %s: %w", threadToolName, lane.Channel, err)
	}
	return nil
}

// maxCardBytes bounds one card payload before it is written to the platform.
// Feishu rejects oversized interactive content; refusing here keeps the failure
// a provable non-send instead of an opaque provider error.
const maxCardBytes = 30000

// normalizeCard validates that the optional card is one JSON object within the
// platform budget. The tool never interprets the card: schema, buttons and
// callback values belong to the caller.
func normalizeCard(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", nil
	}
	if len(trimmed) > maxCardBytes {
		return "", fmt.Errorf("card is %d bytes, over the %d byte budget", len(trimmed), maxCardBytes)
	}
	var obj map[string]any
	if err := json.Unmarshal([]byte(trimmed), &obj); err != nil || obj == nil {
		return "", fmt.Errorf("card must be a JSON object: %v", err)
	}
	return trimmed, nil
}

// laneCardRequestKey is the platform idempotency key of one logical card send.
// It depends only on what the caller asked for, not on whether this call created
// or reused the lane: a retry after a lost receipt therefore lands on the same
// platform message instead of sending a second card.
func laneCardRequestKey(resourceSession, title, content, card string) string {
	return "lane-cardmsg-" + laneRequestDigest(resourceSession, title, content+"\x00"+card)
}

func laneReceipt(lane channel.Lane, reused bool, messageID, cardMessageID string) threadReceipt {
	return threadReceipt{
		LaneID:          lane.ID,
		ThreadID:        lane.ThreadID,
		ChatID:          lane.ChatID,
		Channel:         lane.Channel,
		RootMessageID:   lane.RootMessageID,
		MessageID:       messageID,
		ThreadMessageID: lane.ThreadMessageID,
		CardMessageID:   cardMessageID,
		Reused:          reused,
	}
}

// laneSubscriptionID is the stable identity of one lane's subscription: the lane
// id is the step the subscription belongs to, so a repeated call rewrites the
// same record rather than adding another receiver for one thread.
func laneSubscriptionID(laneID string) string {
	return "sub_lane_" + laneID
}

// laneRequestDigest is derived from what a thread-creation call is about, so a
// retry inside the platform's dedup window returns the messages that already
// exist instead of opening a second thread the human would have to read twice.
func laneRequestDigest(session, title, content string) string {
	sum := sha256.Sum256([]byte(session + "\x00" + strings.TrimSpace(title) + "\x00" + content))
	// The platform bounds one idempotency key to 50 characters, and every caller
	// below prefixes this digest, so the digest itself stays short.
	return hex.EncodeToString(sum[:])[:32]
}

// laneMessageKey is the platform idempotency key of one message appended to an
// existing lane.
func laneMessageKey(lane channel.Lane, content string) string {
	sum := sha256.Sum256([]byte(lane.ID + "\x00" + content))
	return "lane-msg-" + hex.EncodeToString(sum[:])[:32]
}

// newLaneID mints the opaque identity of one lane. It is random rather than
// derived so a closed lane's id is never reused by a later thread.
func newLaneID() (string, error) {
	var raw [8]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("mint lane id: %w", err)
	}
	return "lane_" + hex.EncodeToString(raw[:]), nil
}

// textMessageContent serializes a plain text message body.
func textMessageContent(text string) string {
	raw, err := json.Marshal(map[string]string{"text": text})
	if err != nil {
		// A string map cannot fail to marshal; returning the escaped fallback keeps
		// the caller's contract instead of panicking inside a channel.
		return `{"text":""}`
	}
	return string(raw)
}

// laneSendError turns one platform send attempt into the tool's error. A definite
// refusal is reported as such; an unknown outcome says plainly that the message
// may exist, because a retry then reuses it through the idempotency key instead
// of promising there is nothing to clean up.
func laneSendError(action string, result sendResult) error {
	switch channel.Judge(result.facts) {
	case channel.OutcomeSent:
		return nil
	case channel.OutcomeRefused:
		return fmt.Errorf("%s was refused: %s", action, result.detail)
	default:
		return fmt.Errorf("%s has an unknown outcome, the message may already exist: %s", action, result.detail)
	}
}
