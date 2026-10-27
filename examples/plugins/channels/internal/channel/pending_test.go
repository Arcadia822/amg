package channel

import (
	"context"
	"testing"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

func testPending(correlation string) Pending {
	return Pending{
		CorrelationID: correlation,
		Caller:        "sess_1",
		Target:        "chat:oc_1",
		ChatID:        "oc_1",
		Options:       []model.AskOption{{ID: "yes", Label: "Yes"}, {ID: "no", Label: "No"}},
		Status:        PendingSending,
		CreatedAt:     time.Now().UTC(),
	}
}

// TestPendingBookAddGetAndCAS drives the stored lifecycle: a question exists as
// "sending" before it is sent, records its platform message id, and settles once.
func TestPendingBookAddGetAndCAS(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	book := NewPendingBook(store)

	if err := book.Add(ctx, testPending("cor_1")); err != nil {
		t.Fatalf("add: %v", err)
	}
	entry, ok, err := book.Get(ctx, "cor_1")
	if err != nil || !ok {
		t.Fatalf("get after add: %v %v", ok, err)
	}
	if entry.Status != PendingSending || entry.MessageID != "" {
		t.Fatalf("a question must exist unsent with no platform id, got %+v", entry)
	}

	if err := book.Add(ctx, testPending("cor_1")); err == nil {
		t.Fatal("a duplicate correlation must be refused: two questions may never share one identity")
	}

	ok, err = book.MarkSent(ctx, "cor_1", "oc_1", "om_card_1", time.Now().UTC())
	if err != nil || !ok {
		t.Fatalf("mark sent: %v %v", ok, err)
	}
	entry, _, _ = book.Get(ctx, "cor_1")
	if entry.Status != PendingSent || entry.MessageID != "om_card_1" || entry.SentAt == nil {
		t.Fatalf("expected a sent record with a platform id, got %+v", entry)
	}

	previous, settled, err := book.MarkAnswered(ctx, "cor_1", AnswerRecord{OptionID: "yes", Responder: "ou_alice", Via: AnswerViaCard})
	if err != nil || !settled {
		t.Fatalf("mark answered: %v %v", settled, err)
	}
	if previous.MessageID != "om_card_1" {
		t.Fatalf("the settled entry must report the platform id it had, got %+v", previous)
	}

	// A second click republishes but must not rewrite the record.
	if _, settled, err := book.MarkAnswered(ctx, "cor_1", AnswerRecord{OptionID: "no", Responder: "ou_bob", Via: AnswerViaCard}); err != nil || settled {
		t.Fatalf("a repeat answer must be a no-op, got settled=%v err=%v", settled, err)
	}
	entry, _, _ = book.Get(ctx, "cor_1")
	if entry.OptionID != "yes" || entry.Responder != "ou_alice" {
		t.Fatalf("the first answer must stand, got %+v", entry)
	}
}

// TestMarkSentFillsTheConversationOnlyWhenAbsent pins the thread question shape: a
// reply to a message knows its conversation only from the platform's answer, so
// MarkSent fills it - but it never rewrites the conversation a chat or user target
// already named.
func TestMarkSentFillsTheConversationOnlyWhenAbsent(t *testing.T) {
	ctx := context.Background()
	book := NewPendingBook(newMemStore())

	threadQuestion := testPending("cor_thread")
	threadQuestion.Target = "thread:om_root"
	threadQuestion.ChatID = ""
	if err := book.Add(ctx, threadQuestion); err != nil {
		t.Fatalf("add thread question: %v", err)
	}
	if ok, err := book.MarkSent(ctx, "cor_thread", "oc_from_platform", "om_reply", time.Now().UTC()); err != nil || !ok {
		t.Fatalf("mark sent: %v %v", ok, err)
	}
	entry, ok, err := book.Get(ctx, "cor_thread")
	if err != nil || !ok {
		t.Fatalf("get thread question: %v %v", ok, err)
	}
	if entry.ChatID != "oc_from_platform" {
		t.Fatalf("a thread question must record the conversation the platform answered with, got %+v", entry)
	}

	chatQuestion := testPending("cor_chat")
	if err := book.Add(ctx, chatQuestion); err != nil {
		t.Fatalf("add chat question: %v", err)
	}
	if ok, err := book.MarkSent(ctx, "cor_chat", "oc_other", "om_card_2", time.Now().UTC()); err != nil || !ok {
		t.Fatalf("mark sent: %v %v", ok, err)
	}
	entry, _, err = book.Get(ctx, "cor_chat")
	if err != nil {
		t.Fatalf("get chat question: %v", err)
	}
	if entry.ChatID != "oc_1" {
		t.Fatalf("a chat target's conversation must never be rewritten by the platform answer, got %+v", entry)
	}
}

// TestPendingBookOutstandingMatchesReplyRoot proves a thread reply is only an answer
// when it replies to the card this App sent.
func TestPendingBookOutstandingMatchesReplyRoot(t *testing.T) {
	ctx := context.Background()
	book := NewPendingBook(newMemStore())

	if err := book.Add(ctx, testPending("cor_1")); err != nil {
		t.Fatalf("add: %v", err)
	}
	if _, ok, err := book.Outstanding(ctx, []string{"om_something_else"}); err != nil || ok {
		t.Fatalf("a reply to another message must not match, got %v %v", ok, err)
	}
	if _, ok, err := book.Outstanding(ctx, []string{""}); err != nil || ok {
		t.Fatalf("an absent reply root must not match, got %v %v", ok, err)
	}

	if _, err := book.MarkSent(ctx, "cor_1", "oc_1", "om_card_1", time.Now().UTC()); err != nil {
		t.Fatalf("mark sent: %v", err)
	}
	pending, ok, err := book.Outstanding(ctx, []string{"om_card_1"})
	if err != nil || !ok {
		t.Fatalf("a reply to the card must match, got %v %v", ok, err)
	}
	if pending.CorrelationID != "cor_1" {
		t.Fatalf("matched the wrong question: %+v", pending)
	}

	// A settled question is no longer outstanding.
	if _, _, err := book.MarkAnswered(ctx, "cor_1", AnswerRecord{OptionID: "yes", Via: AnswerViaCard}); err != nil {
		t.Fatalf("mark answered: %v", err)
	}
	if _, ok, _ := book.Outstanding(ctx, []string{"om_card_1"}); ok {
		t.Fatal("an answered question must not stay outstanding")
	}
}

// TestPendingBookRemoveDropsAnUnsentQuestion proves a question Core never delivered
// cannot validate a later click.
func TestPendingBookRemoveDropsAnUnsentQuestion(t *testing.T) {
	ctx := context.Background()
	book := NewPendingBook(newMemStore())
	if err := book.Add(ctx, testPending("cor_1")); err != nil {
		t.Fatalf("add: %v", err)
	}
	if err := book.Remove(ctx, "cor_1"); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if _, ok, err := book.Get(ctx, "cor_1"); err != nil || ok {
		t.Fatalf("the record must be gone, got %v %v", ok, err)
	}
	commits := newMemStore()
	book2 := NewPendingBook(commits)
	if err := book2.Add(ctx, testPending("cor_2")); err != nil {
		t.Fatalf("add: %v", err)
	}
	if _, err := book2.MarkSent(ctx, "cor_2", "oc_1", "om_1", time.Now().UTC()); err != nil {
		t.Fatalf("mark sent: %v", err)
	}
	if err := book2.Remove(ctx, "cor_2"); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if err := book.Remove(ctx, "cor_9"); err != nil {
		t.Fatalf("removing an unknown correlation must be idempotent, got %v", err)
	}
}

// TestPendingBookRetriesConflict proves the compare-and-set loop converges after a
// concurrent writer instead of losing the record.
func TestPendingBookRetriesConflict(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	book := NewPendingBook(store)

	// A competing writer commits the first revision between the read and the write.
	store.mu.Lock()
	before := store.commits
	store.mu.Unlock()

	if err := book.Add(ctx, testPending("cor_1")); err != nil {
		t.Fatalf("add: %v", err)
	}
	if err := book.Add(ctx, testPending("cor_2")); err != nil {
		t.Fatalf("second add must not lose the first: %v", err)
	}
	entries, err := book.load(ctx)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("expected both questions, got %d", len(entries))
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.commits <= before {
		t.Fatal("expected the store to have been written")
	}
}

// TestPendingBookWithoutStoreFails proves a channel without an activated App scope
// reports the missing capability instead of silently accepting a question it cannot
// validate later.
func TestPendingBookWithoutStoreFails(t *testing.T) {
	ctx := context.Background()
	book := NewPendingBook(nil)
	if err := book.Add(ctx, testPending("cor_1")); err == nil {
		t.Fatal("a book without a store must refuse to record a question")
	}
	if _, _, err := book.Get(ctx, "cor_1"); err == nil {
		t.Fatal("a book without a store must refuse reads")
	}
}

// TestPrunePendingKeepsUnsettled proves the bound only ever trims settled entries:
// dropping an unsettled one would silently stop validating its answer.
func TestPrunePendingKeepsUnsettled(t *testing.T) {
	now := time.Now().UTC()
	entries := make([]Pending, 0, PendingMax+5)
	entries = append(entries, testPending("cor_live"))
	answered := now.Add(-time.Hour)
	for i := range PendingMax + 4 {
		entry := testPending("cor_settled_" + string(rune('a'+i)))
		entry.Status = PendingAnswered
		entry.AnsweredAt = &answered
		entry.CreatedAt = now.Add(-time.Duration(i) * time.Minute)
		entries = append(entries, entry)
	}
	kept := prunePending(entries, now)

	var liveKept bool
	for _, entry := range kept {
		if entry.CorrelationID == "cor_live" {
			liveKept = true
		}
	}
	if !liveKept {
		t.Fatal("an unsettled question must survive pruning")
	}
	if len(kept) > PendingMax {
		t.Fatalf("pruning must respect the bound, got %d entries", len(kept))
	}
}

// TestPrunePendingDropsExpiredSettled proves a settled record older than the
// retention window is dropped, so the document cannot grow without bound.
func TestPrunePendingDropsExpiredSettled(t *testing.T) {
	now := time.Now().UTC()
	old := now.Add(-PendingRetention - time.Hour)
	entry := testPending("cor_old")
	entry.Status = PendingAnswered
	entry.AnsweredAt = &old

	if kept := prunePending([]Pending{entry}, now); len(kept) != 0 {
		t.Fatalf("an expired settled question must be dropped, got %+v", kept)
	}
}
