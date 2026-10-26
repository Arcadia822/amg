package core

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/arcadia/amg/internal/model"
)

// TestOperationReceiptTracksAdmissionWithoutPayload verifies the read-only
// receipt a caller uses after losing a response: it reports the admitted event
// under the caller's operation identity and nothing the caller could not already
// learn, it keeps answering after the session ended, and a new send under that
// ended session keeps being rejected instead of being quietly accepted.
func TestOperationReceiptTracksAdmissionWithoutPayload(t *testing.T) {
	composer := &composerStub{event: model.Event{
		Type: "inbox.message", Channel: "inbox.res1",
		Summary: model.Summary{Title: "Composed", Body: "hello"},
		Data:    json.RawMessage(`{"inbox_id":"res1","content":"hello"}`),
	}}
	svc := newTestService(t, Options{
		Catalog:         &stubCatalog{apps: []model.App{{ID: "inbox", Name: "Inbox", Enabled: true, Protected: true, RetainedHistory: true}}},
		AppAuthorizer:   stubResourceAuthorizer{resourceID: "res1", channel: "inbox.res1", token: "tok-1"},
		MessageComposer: composer,
		Retention:       2 * time.Hour,
	})
	sess, err := svc.RegisterSession(context.Background(), model.Subscriber{ID: "sess_sender", Title: "Sender"})
	if err != nil {
		t.Fatalf("register session: %v", err)
	}
	ctx := model.WithAccessContext(context.Background(), model.AccessContext{SessionID: sess.ID, Token: "tok-1", OperationID: "op-42"})
	event, err := svc.Send(ctx, sess.ID, model.SendRequest{
		Format: "amg.message.v1", Target: "inbox.res1", Content: "hello", Data: json.RawMessage(`{"k":"v"}`),
	})
	if err != nil {
		t.Fatalf("send: %v", err)
	}

	receiptCtx := model.WithAccessContext(context.Background(), model.AccessContext{SessionID: sess.ID, Token: "tok-1"})
	receipt, err := svc.OperationReceipt(receiptCtx, sess.ID, "op-42")
	if err != nil {
		t.Fatalf("receipt: %v", err)
	}
	if !receipt.Found || receipt.EventID != event.ID || receipt.Matches != 1 {
		t.Fatalf("receipt = %+v, want the admitted event %q", receipt, event.ID)
	}
	if receipt.AppID != event.AppID || receipt.Type != event.Type || receipt.Channel != event.Channel {
		t.Fatalf("receipt identity = %+v, want the admitted event's admission facts", receipt)
	}
	if receipt.RetentionSeconds != int64((2 * time.Hour).Seconds()) {
		t.Fatalf("retention = %d, want the service retention", receipt.RetentionSeconds)
	}

	unknown, err := svc.OperationReceipt(receiptCtx, sess.ID, "op-never-sent")
	if err != nil {
		t.Fatalf("receipt for an unknown operation: %v", err)
	}
	if unknown.Found || unknown.Matches != 0 {
		t.Fatalf("unknown receipt = %+v, want not found", unknown)
	}
	if unknown.RetentionSeconds != receipt.RetentionSeconds {
		t.Fatalf("a not-found receipt must still report the retention window: %+v", unknown)
	}

	if _, err := svc.OperationReceipt(receiptCtx, "", "op-42"); !errors.Is(err, ErrInvalid) {
		t.Fatalf("receipt without a session = %v, want ErrInvalid", err)
	}
	if _, err := svc.OperationReceipt(receiptCtx, sess.ID, "  "); !errors.Is(err, ErrInvalid) {
		t.Fatalf("receipt without an operation = %v, want ErrInvalid", err)
	}

	if err := svc.EndSession(context.Background(), sess.ID); err != nil {
		t.Fatalf("end session: %v", err)
	}
	afterEnd, err := svc.OperationReceipt(receiptCtx, sess.ID, "op-42")
	if err != nil || !afterEnd.Found || afterEnd.EventID != event.ID {
		t.Fatalf("an ended caller must still read the fact it already committed: %+v, %v", afterEnd, err)
	}
	if _, err := svc.Send(ctx, sess.ID, model.SendRequest{Format: "amg.message.v1", Target: "inbox.res1", Content: "after end"}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("a new send on an ended session = %v, want ErrInvalid", err)
	}
}

// scopedCatalog keeps the transport dedup key but scopes it to one resource the
// way the Inbox app does, so the receipt must resolve the operation through that
// scoped key instead of only an exact match.
type scopedCatalog struct {
	*stubCatalog
}

func (c *scopedCatalog) Normalize(_ string, ev model.Event) (model.Event, error) {
	const prefix = "res1:"
	if ev.DedupKey != "" && !strings.HasPrefix(ev.DedupKey, prefix) {
		ev.DedupKey = prefix + ev.DedupKey
	}
	return ev, nil
}

func TestOperationReceiptResolvesAppScopedDedupKey(t *testing.T) {
	composer := &composerStub{event: model.Event{
		Type: "inbox.message", Channel: "inbox.res1",
		Summary: model.Summary{Title: "Composed", Body: "hello"},
		Data:    json.RawMessage(`{"inbox_id":"res1","content":"hello"}`),
	}}
	svc := newTestService(t, Options{
		Catalog:         &scopedCatalog{stubCatalog: &stubCatalog{apps: []model.App{{ID: "inbox", Name: "Inbox", Enabled: true}}}},
		MessageComposer: composer,
	})
	sess, err := svc.RegisterSession(context.Background(), model.Subscriber{ID: "sess_scoped_op", Title: "Scoped"})
	if err != nil {
		t.Fatalf("register session: %v", err)
	}
	ctx := model.WithAccessContext(context.Background(), model.AccessContext{SessionID: sess.ID, OperationID: "op-scoped"})
	event, err := svc.Send(ctx, sess.ID, model.SendRequest{Format: "amg.message.v1", Target: "inbox.res1", Content: "hello", Data: json.RawMessage(`{"k":"v"}`)})
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	if !strings.HasPrefix(event.DedupKey, "res1:op_") {
		t.Fatalf("fixture did not scope the transport key: %q", event.DedupKey)
	}
	receipt, err := svc.OperationReceipt(context.Background(), sess.ID, "op-scoped")
	if err != nil {
		t.Fatalf("receipt: %v", err)
	}
	if !receipt.Found || receipt.EventID != event.ID || receipt.Matches != 1 {
		t.Fatalf("scoped receipt = %+v, want the admitted event %q", receipt, event.ID)
	}
}

// channelTokenAuthorizer grants one channel per receiver token, the way the Inbox
// app grants one instance per token.
type channelTokenAuthorizer struct {
	channels map[string]string
}

func (a channelTokenAuthorizer) AuthorizeApp(ctx context.Context, req model.AppAccessRequest) (model.AppAccessScope, error) {
	if req.App != "inbox" {
		return model.AppAccessScope{App: req.App, Unrestricted: true}, nil
	}
	channel, ok := a.channels[strings.TrimSpace(model.AccessContextFrom(ctx).Token)]
	if !ok {
		return model.AppAccessScope{}, model.ErrUnauthorized
	}
	if req.Channel != "" && req.Channel != channel {
		return model.AppAccessScope{}, model.ErrForbidden
	}
	return model.AppAccessScope{App: "inbox", Channels: []string{channel}, Retained: true}, nil
}

// TestOperationReceiptAuthorizesEachMatch verifies the receipt authorizes every
// admitted event on its own: one operation identity that resolved to two Inboxes
// reveals each Inbox's admission only to that Inbox's token, and never the count
// of the other.
func TestOperationReceiptAuthorizesEachMatch(t *testing.T) {
	svc := newTestService(t, Options{
		Catalog:       &stubCatalog{apps: []model.App{{ID: "inbox", Name: "Inbox", Enabled: true, Protected: true, RetainedHistory: true}}},
		AppAuthorizer: channelTokenAuthorizer{channels: map[string]string{"tok-a": "inbox.a", "tok-b": "inbox.b"}},
	})
	operationKey := operationDedupKey("sess_sender", "op-shared")
	ingest := func(token, channel, dedupPrefix string) model.Event {
		ctx := model.WithAccessContext(context.Background(), model.AccessContext{SessionID: "sess_sender", Token: token})
		event, err := svc.Ingest(ctx, model.Event{
			AppID: "inbox", Type: "inbox.message", Channel: channel,
			DedupKey: dedupPrefix + operationKey,
			Summary:  model.Summary{Title: "Inbox", Body: channel},
			Data:     json.RawMessage(`{"content":"hello"}`),
		})
		if err != nil {
			t.Fatalf("ingest %s: %v", channel, err)
		}
		return event
	}
	eventA := ingest("tok-a", "inbox.a", "inbo_a:")
	eventB := ingest("tok-b", "inbox.b", "inbo_b:")

	receiptFor := func(token string) model.OperationReceipt {
		ctx := model.WithAccessContext(context.Background(), model.AccessContext{SessionID: "sess_sender", Token: token})
		receipt, err := svc.OperationReceipt(ctx, "sess_sender", "op-shared")
		if err != nil {
			t.Fatalf("receipt with %q: %v", token, err)
		}
		return receipt
	}
	withA := receiptFor("tok-a")
	if !withA.Found || withA.Matches != 1 || withA.EventID != eventA.ID || withA.Channel != "inbox.a" {
		t.Fatalf("receipt with Inbox A's token = %+v, want only its own event", withA)
	}
	withB := receiptFor("tok-b")
	if !withB.Found || withB.Matches != 1 || withB.EventID != eventB.ID || withB.Channel != "inbox.b" {
		t.Fatalf("receipt with Inbox B's token = %+v, want only its own event", withB)
	}
	for _, token := range []string{"", "tok-wrong"} {
		receipt := receiptFor(token)
		if receipt.Found || receipt.Matches != 0 || receipt.EventID != "" {
			t.Fatalf("receipt with token %q = %+v, want an indistinguishable not-found", token, receipt)
		}
	}
}
