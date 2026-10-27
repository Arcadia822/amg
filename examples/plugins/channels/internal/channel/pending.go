package channel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

// PendingDoc is the one App-scoped document a channel keeps its outstanding
// questions in. It is written before the platform send and read by the answer
// path, so the record exists even if the process dies between "about to send" and
// "sent": the correlation is then still validatable, and the send is never
// repeated because Core already holds the question.
const PendingDoc model.DocName = "ask.pending"

// Pending question states. They describe the platform side of one question, not
// Core's question state: the channel never decides an answer or an expiry, it only
// records what it could prove about its own send.
const (
	PendingSending  = "sending"
	PendingSent     = "sent"
	PendingAnswered = "answered"
)

// PendingRetention is how long a settled question is kept so a late duplicate
// click or a repeated thread reply is still recognized instead of becoming an
// unrelated event.
const PendingRetention = 24 * time.Hour

// PendingMax bounds the document. Core allows one outstanding question per
// session, so the cap only ever trims settled entries.
const PendingMax = 64

// Pending is one question this channel sent, as the answer path needs it. It
// carries no credential and no platform token: the card's button value holds only
// the correlation and the option id, and this record is what those values are
// validated against.
type Pending struct {
	CorrelationID string            `json:"correlation_id"`
	Caller        string            `json:"caller,omitempty"`
	Target        string            `json:"target,omitempty"`
	ChatID        string            `json:"chat_id,omitempty"`
	Options       []model.AskOption `json:"options,omitempty"`
	Deadline      *time.Time        `json:"deadline,omitempty"`
	Status        string            `json:"status"`
	MessageID     string            `json:"message_id,omitempty"`
	CreatedAt     time.Time         `json:"created_at"`
	SentAt        *time.Time        `json:"sent_at,omitempty"`
	AnsweredAt    *time.Time        `json:"answered_at,omitempty"`
	OptionID      string            `json:"option_id,omitempty"`
	Responder     string            `json:"responder,omitempty"`
	Via           string            `json:"via,omitempty"`
}

// Settled reports whether this question can no longer move.
func (p Pending) Settled() bool { return p.Status == PendingAnswered }

// pendingDoc is the stored shape. A version field lets a later change refuse to
// read what it cannot interpret instead of silently dropping correlation ids.
type pendingDoc struct {
	Version int       `json:"version"`
	Entries []Pending `json:"entries"`
}

const pendingDocVersion = 1

// PendingBook is a channel's outstanding-question store over the App document
// store. Every mutation is a compare-and-set retry loop: the document is shared
// by every event handler in the process, and a lost update would lose a
// correlation id that a human's click still references.
type PendingBook struct {
	store model.DocumentStore
	doc   model.DocName
	now   func() time.Time
	// attempts bounds the CAS retry loop. It exists so a permanently contended
	// document fails visibly instead of spinning.
	attempts int
}

// NewPendingBook binds a store. A nil store yields a book whose every operation
// reports the missing capability, which is what a caller without an activated App
// scope has.
func NewPendingBook(store model.DocumentStore) *PendingBook {
	return &PendingBook{store: store, doc: PendingDoc, now: time.Now, attempts: 32}
}

// Add records a question as "sending" before the platform is asked. A duplicate
// correlation is refused: two questions may never share one identity, because the
// answer would be ambiguous.
func (b *PendingBook) Add(ctx context.Context, entry Pending) error {
	if strings.TrimSpace(entry.CorrelationID) == "" {
		return errors.New("pending question: correlation id is required")
	}
	if entry.Status == "" {
		entry.Status = PendingSending
	}
	if entry.CreatedAt.IsZero() {
		entry.CreatedAt = b.now().UTC()
	}
	return b.mutate(ctx, func(entries []Pending) ([]Pending, error) {
		for _, existing := range entries {
			if existing.CorrelationID == entry.CorrelationID {
				return entries, fmt.Errorf("pending question %q already recorded", entry.CorrelationID)
			}
		}
		return append(entries, entry), nil
	})
}

// MarkSent backfills the platform message id the card reported, and - when the
// question was sent into a thread rather than to a conversation - the conversation
// the platform answered with. It is called once after a successful send; a failure
// here is reported to the caller but never undoes the receipt, because the question
// already exists on the platform.
//
// The conversation is only filled when the record has none: a chat or user target
// already knows it, and the platform's answer never rewrites what was chosen.
func (b *PendingBook) MarkSent(ctx context.Context, correlationID, chatID, messageID string, at time.Time) (bool, error) {
	return b.update(ctx, correlationID, func(entry *Pending) error {
		entry.Status = PendingSent
		entry.MessageID = messageID
		if entry.ChatID == "" {
			entry.ChatID = strings.TrimSpace(chatID)
		}
		stamp := at.UTC()
		entry.SentAt = &stamp
		return nil
	})
}

// MarkAnswered settles one question with the answer it received. It returns the
// entry as it was before settling so the caller can attribute the answer, and
// reports false when the question is unknown or already settled - a second click
// is still published as an event by the App, but it does not rewrite the record.
func (b *PendingBook) MarkAnswered(ctx context.Context, correlationID string, answer AnswerRecord) (Pending, bool, error) {
	var (
		previous Pending
		found    bool
	)
	at := b.now().UTC()
	_, err := b.update(ctx, correlationID, func(entry *Pending) error {
		if entry.Status == PendingAnswered {
			return errUnchanged
		}
		previous = *entry
		found = true
		entry.Status = PendingAnswered
		entry.AnsweredAt = &at
		entry.OptionID = answer.OptionID
		entry.Responder = answer.Responder
		entry.Via = answer.Via
		return nil
	})
	if err != nil {
		return Pending{}, false, err
	}
	return previous, found, nil
}

// Get returns one question by correlation id.
func (b *PendingBook) Get(ctx context.Context, correlationID string) (Pending, bool, error) {
	entries, err := b.load(ctx)
	if err != nil {
		return Pending{}, false, err
	}
	for _, entry := range entries {
		if entry.CorrelationID == correlationID {
			return entry, true, nil
		}
	}
	return Pending{}, false, nil
}

// Outstanding returns the question whose platform message the given message is a
// thread reply to. A reply that matches no record is an ordinary message.
func (b *PendingBook) Outstanding(ctx context.Context, replyRoots []string) (Pending, bool, error) {
	entries, err := b.load(ctx)
	if err != nil {
		return Pending{}, false, err
	}
	wanted := make(map[string]bool, len(replyRoots))
	for _, root := range replyRoots {
		if trimmed := strings.TrimSpace(root); trimmed != "" {
			wanted[trimmed] = true
		}
	}
	if len(wanted) == 0 {
		return Pending{}, false, nil
	}
	for _, entry := range entries {
		if entry.Settled() || entry.MessageID == "" {
			continue
		}
		if wanted[entry.MessageID] {
			return entry, true, nil
		}
	}
	return Pending{}, false, nil
}

// Remove drops one record. It is used only for a question Core definitively never
// sent: keeping it would let a click validate a question nobody was asked.
func (b *PendingBook) Remove(ctx context.Context, correlationID string) error {
	return b.mutate(ctx, func(entries []Pending) ([]Pending, error) {
		kept := entries[:0]
		for _, entry := range entries {
			if entry.CorrelationID != correlationID {
				kept = append(kept, entry)
			}
		}
		return kept, nil
	})
}

// errUnchanged makes an update a no-op that still counted as a successful CAS, so
// the retry loop stops instead of reapplying an idempotent mutation.
var errUnchanged = errors.New("pending question unchanged")

func (b *PendingBook) update(ctx context.Context, correlationID string, apply func(*Pending) error) (bool, error) {
	if strings.TrimSpace(correlationID) == "" {
		return false, errors.New("pending question: correlation id is required")
	}
	applied := false
	err := b.mutate(ctx, func(entries []Pending) ([]Pending, error) {
		for i := range entries {
			if entries[i].CorrelationID != correlationID {
				continue
			}
			entry := entries[i]
			switch err := apply(&entry); {
			case errors.Is(err, errUnchanged):
				return entries, errUnchanged
			case err != nil:
				return entries, err
			}
			entries[i] = entry
			applied = true
			return entries, nil
		}
		return entries, fmt.Errorf("pending question %q is not recorded", correlationID)
	})
	if errors.Is(err, errUnchanged) {
		return applied, nil
	}
	return applied, err
}

// mutate runs one compare-and-set against the pending document. A conflict is
// retried, because every writer here is a short local mutation and the document is
// small; exhausting the retries is a real failure the caller must see.
func (b *PendingBook) mutate(ctx context.Context, apply func([]Pending) ([]Pending, error)) error {
	if b == nil || b.store == nil {
		return errors.New("pending question store is unavailable: no App scope is activated")
	}
	for range b.attempts {
		rev, payload, err := b.store.Read(ctx, b.doc)
		if err != nil {
			return fmt.Errorf("read pending questions: %w", err)
		}
		entries, err := decodePending(payload)
		if err != nil {
			return err
		}
		updated, applyErr := apply(entries)
		if errors.Is(applyErr, errUnchanged) {
			return nil
		}
		if applyErr != nil {
			return applyErr
		}
		raw, err := json.Marshal(pendingDoc{Version: pendingDocVersion, Entries: prunePending(updated, b.now().UTC())})
		if err != nil {
			return fmt.Errorf("encode pending questions: %w", err)
		}
		if _, err := b.store.Commit(ctx, b.doc, rev, raw); err != nil {
			if errors.Is(err, model.ErrDocConflict) {
				continue
			}
			return fmt.Errorf("commit pending questions: %w", err)
		}
		return nil
	}
	return fmt.Errorf("pending questions: gave up after %d concurrent updates", b.attempts)
}

func (b *PendingBook) load(ctx context.Context) ([]Pending, error) {
	if b == nil || b.store == nil {
		return nil, errors.New("pending question store is unavailable: no App scope is activated")
	}
	_, payload, err := b.store.Read(ctx, b.doc)
	if err != nil {
		return nil, fmt.Errorf("read pending questions: %w", err)
	}
	return decodePending(payload)
}

func decodePending(payload json.RawMessage) ([]Pending, error) {
	if len(strings.TrimSpace(string(payload))) == 0 {
		return nil, nil
	}
	var doc pendingDoc
	if err := json.Unmarshal(payload, &doc); err != nil {
		return nil, fmt.Errorf("decode pending questions: %w", err)
	}
	if doc.Version != pendingDocVersion {
		return nil, fmt.Errorf("pending questions: unsupported document version %d", doc.Version)
	}
	return doc.Entries, nil
}

// prunePending keeps every unsettled question and drops settled ones past their
// retention, then trims the oldest settled entries so the document stays bounded.
// An unsettled entry is never dropped: it is the only record that makes a click or
// a thread reply an answer instead of an unrelated event.
func prunePending(entries []Pending, now time.Time) []Pending {
	kept := make([]Pending, 0, len(entries))
	settled := make([]int, 0, len(entries))
	for _, entry := range entries {
		if !entry.Settled() {
			kept = append(kept, entry)
			continue
		}
		if entry.AnsweredAt != nil && now.Sub(*entry.AnsweredAt) > PendingRetention {
			continue
		}
		settled = append(settled, len(kept))
		kept = append(kept, entry)
	}
	overflow := len(kept) - PendingMax
	if overflow <= 0 {
		return kept
	}
	// Trim the oldest settled entries first, oldest first.
	sort.SliceStable(settled, func(i, j int) bool {
		return kept[settled[i]].CreatedAt.Before(kept[settled[j]].CreatedAt)
	})
	drop := make(map[int]bool, overflow)
	for _, index := range settled {
		if len(drop) == overflow {
			break
		}
		drop[index] = true
	}
	if len(drop) < overflow {
		// More unsettled questions than the cap allows is a state Core's one-
		// outstanding-question rule should prevent. Keeping them all is the safe
		// answer: a dropped record would silently stop validating an answer.
		return kept
	}
	trimmed := make([]Pending, 0, len(kept)-len(drop))
	for index, entry := range kept {
		if drop[index] {
			continue
		}
		trimmed = append(trimmed, entry)
	}
	return trimmed
}

// AnswerRecord is the answer attribution one channel stamps into the event it
// publishes for a validated answer.
type AnswerRecord struct {
	OptionID  string
	Responder string
	Via       string
}

// Answer event data. The answer is part of the channel's own event, so the reader
// of an answered question sees who answered and how, and a solver never has to
// join a second record.
type Answer struct {
	OptionID  string `json:"option_id,omitempty"`
	Text      string `json:"text,omitempty"`
	Responder string `json:"responder,omitempty"`
	Via       string `json:"via,omitempty"`
}

// Answer sources: which input produced a validated answer. They are part of the
// observable record, so "answered by clicking" and "answered by replying" are
// distinguishable after the fact.
const (
	AnswerViaCard        = "card"
	AnswerViaThreadReply = "thread_reply"
)

// MatchOption finds the option one free-text reply selects. A question with no
// options accepts any text; a question with options accepts only a reply that
// spells one option's id or label, compared case-insensitively after trimming, so
// a human can answer a thread by typing what the button would have said.
func MatchOption(options []model.AskOption, text string) (model.AskOption, bool) {
	value := strings.ToLower(strings.TrimSpace(text))
	if value == "" {
		return model.AskOption{}, false
	}
	if len(options) == 0 {
		return model.AskOption{}, true
	}
	for _, option := range options {
		if strings.ToLower(strings.TrimSpace(option.ID)) == value ||
			strings.ToLower(strings.TrimSpace(option.Label)) == value {
			return option, true
		}
	}
	return model.AskOption{}, false
}

// FindOption returns the declared option with the given id.
func FindOption(options []model.AskOption, id string) (model.AskOption, bool) {
	wanted := strings.TrimSpace(id)
	for _, option := range options {
		if strings.TrimSpace(option.ID) == wanted {
			return option, true
		}
	}
	return model.AskOption{}, false
}
