package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/arcadia/amg/examples/plugins/channels/internal/channel"
	"github.com/arcadia/amg/pkg/model"

	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

type receiptStage string

const (
	receiptUnread receiptStage  = "unread"
	receiptRead   receiptStage  = "read"
	receiptsDoc   model.DocName = "message.receipts"
	receiptLimit                = 512
	unreadEmoji                 = "OneSecond"
	readEmoji                   = "CheckMark"
)

type messageReceipt struct {
	Stage    receiptStage `json:"stage"`
	Rendered receiptStage `json:"rendered,omitempty"`
	At       time.Time    `json:"at"`
}

type messageReceipts map[string]messageReceipt

func (b *bridge) eventRead(ctx context.Context, event model.Event) error {
	app, err := b.scopeOf()
	if err != nil {
		return err
	}
	return b.noteReceipt(ctx, app, event, receiptRead)
}

func (b *bridge) noteReceipt(ctx context.Context, app model.AppContext, event model.Event, stage receiptStage) error {
	if event.ResourceID != b.resource.ID {
		return nil
	}
	if event.Type != channel.TypeMessageMention && event.Type != channel.TypeMessageReceived && event.Type != channel.TypeThreadReply {
		return nil
	}
	var data larkData
	if err := json.Unmarshal(event.Data, &data); err != nil {
		return err
	}
	if data.SenderType != channel.SenderTypeUser || data.MessageID == "" {
		return nil
	}
	if err := b.editReceipts(ctx, app, func(book messageReceipts) error {
		r, exists := book[data.MessageID]
		if !exists && len(book) >= receiptLimit {
			oldestID := ""
			var oldest time.Time
			for id, candidate := range book {
				if candidate.Stage == receiptRead && candidate.Rendered == receiptRead && (oldestID == "" || candidate.At.Before(oldest)) {
					oldestID, oldest = id, candidate.At
				}
			}
			if oldestID == "" {
				return fmt.Errorf("message receipt capacity %d reached", receiptLimit)
			}
			delete(book, oldestID)
		}
		if r.Stage != receiptRead {
			r.Stage = stage
		}
		if r.At.IsZero() {
			r.At = time.Now().UTC()
		}
		book[data.MessageID] = r
		return nil
	}); err != nil {
		return err
	}
	b.receiptMu.Lock()
	if b.receiptWake == nil {
		b.receiptWake = make(chan struct{}, 1)
	}
	select {
	case b.receiptWake <- struct{}{}:
	default:
	}
	b.receiptMu.Unlock()
	return nil
}

func (b *bridge) loadReceipts(ctx context.Context, app model.AppContext) (model.DocRevision, messageReceipts, error) {
	rev, raw, err := app.Store().Read(ctx, b.resourceDoc(receiptsDoc))
	if err != nil {
		return rev, nil, err
	}
	book := messageReceipts{}
	if len(raw) != 0 {
		if err := json.Unmarshal(raw, &book); err != nil {
			return rev, nil, err
		}
		if book == nil {
			return rev, nil, fmt.Errorf("message receipts document is null")
		}
	}
	return rev, book, nil
}

func (b *bridge) editReceipts(ctx context.Context, app model.AppContext, edit func(messageReceipts) error) error {
	b.receiptMu.Lock()
	defer b.receiptMu.Unlock()
	for range 4 {
		rev, book, err := b.loadReceipts(ctx, app)
		if err != nil {
			return err
		}
		if err := edit(book); err != nil {
			return err
		}
		raw, err := json.Marshal(book)
		if err != nil {
			return err
		}
		if _, err = app.Store().Commit(ctx, b.resourceDoc(receiptsDoc), rev, raw); err == nil {
			return nil
		} else if !errors.Is(err, model.ErrDocConflict) {
			return err
		}
	}
	return fmt.Errorf("message receipts changed during four commits")
}

func (b *bridge) watchReceipts(ctx context.Context, app model.AppContext) {
	b.receiptMu.Lock()
	if b.receiptWake == nil {
		b.receiptWake = make(chan struct{}, 1)
	}
	wake := b.receiptWake
	b.receiptMu.Unlock()
	ticker := time.NewTicker(laneWatchInterval)
	defer ticker.Stop()
	b.refreshReceipts(ctx, app)
	for {
		select {
		case <-ctx.Done():
			return
		case <-wake:
		case <-ticker.C:
		}
		b.refreshReceipts(ctx, app)
	}
}

func (b *bridge) refreshReceipts(ctx context.Context, app model.AppContext) {
	_, book, err := b.loadReceipts(ctx, app)
	if err != nil {
		b.logger.Warnf("read message receipts: %v", err)
		return
	}
	for id, receipt := range book {
		if ctx.Err() != nil {
			return
		}
		if receipt.Stage == receipt.Rendered {
			continue
		}
		rendered, err := b.syncReceipt(ctx, id, receipt.Stage)
		if err != nil {
			b.logger.Warnf("update message %s receipt: %v", id, err)
			continue
		}
		if err := b.editReceipts(ctx, app, func(current messageReceipts) error {
			r, ok := current[id]
			if !ok {
				return nil
			}
			if rendered == receiptRead {
				r.Stage = receiptRead
			}
			r.Rendered = rendered
			current[id] = r
			return nil
		}); err != nil {
			b.logger.Warnf("record message %s receipt rendering: %v", id, err)
		}
	}
}

func (b *bridge) syncReceipt(ctx context.Context, messageID string, stage receiptStage) (receiptStage, error) {
	ctx, cancel := context.WithTimeout(ctx, sendBudget)
	defer cancel()
	token, err := b.tokens.get(ctx)
	if err != nil {
		return "", err
	}
	owned := map[string]string{}
	pageToken := ""
	for {
		resp, err := b.api.Im.MessageReaction.List(ctx, larkim.NewListMessageReactionReqBuilder().MessageId(messageID).PageSize(50).PageToken(pageToken).Build(), tenantTokenOption(token))
		if err != nil {
			return "", err
		}
		if resp == nil || resp.ApiResp == nil || resp.Data == nil {
			return "", fmt.Errorf("no readable reaction list")
		}
		if err := b.reactionError(resp.StatusCode, resp.Code, resp.Msg); err != nil {
			return "", err
		}
		for _, r := range resp.Data.Items {
			if r != nil && r.Operator != nil && value(r.Operator.OperatorType) == "app" && value(r.Operator.OperatorId) == b.cfg.appID && r.ReactionType != nil {
				owned[value(r.ReactionType.EmojiType)] = value(r.ReactionId)
			}
		}
		if resp.Data.HasMore == nil || !*resp.Data.HasMore {
			break
		}
		next := value(resp.Data.PageToken)
		if next == "" || next == pageToken {
			return "", fmt.Errorf("reaction list did not advance its cursor")
		}
		pageToken = next
	}
	// A previously rendered read marker survives compaction and message redelivery.
	if owned[readEmoji] != "" {
		stage = receiptRead
	}
	emoji := unreadEmoji
	if stage == receiptRead {
		emoji = readEmoji
	}
	if owned[emoji] == "" {
		resp, err := b.api.Im.MessageReaction.Create(ctx, larkim.NewCreateMessageReactionReqBuilder().MessageId(messageID).Body(larkim.NewCreateMessageReactionReqBodyBuilder().ReactionType(larkim.NewEmojiBuilder().EmojiType(emoji).Build()).Build()).Build(), tenantTokenOption(token))
		if err != nil {
			return "", err
		}
		if resp == nil || resp.ApiResp == nil {
			return "", fmt.Errorf("no readable reaction creation response")
		}
		if err := b.reactionError(resp.StatusCode, resp.Code, resp.Msg); err != nil {
			return "", err
		}
		if resp.Data == nil || value(resp.Data.ReactionId) == "" {
			return "", fmt.Errorf("reaction creation returned no id")
		}
	}
	if stage == receiptRead && owned[unreadEmoji] != "" {
		resp, err := b.api.Im.MessageReaction.Delete(ctx, larkim.NewDeleteMessageReactionReqBuilder().MessageId(messageID).ReactionId(owned[unreadEmoji]).Build(), tenantTokenOption(token))
		if err != nil {
			return "", err
		}
		if resp == nil || resp.ApiResp == nil {
			return "", fmt.Errorf("no readable reaction deletion response")
		}
		if err := b.reactionError(resp.StatusCode, resp.Code, resp.Msg); err != nil {
			return "", err
		}
	}
	return stage, nil
}

func (b *bridge) reactionError(status, code int, message string) error {
	if tokenRejectedCodes[code] {
		b.tokens.invalidate()
	}
	if status < 200 || status >= 300 || code != 0 {
		return fmt.Errorf("reaction API status %d code %d: %s", status, code, message)
	}
	return nil
}
