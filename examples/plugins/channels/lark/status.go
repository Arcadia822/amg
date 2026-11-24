package main

import (
	"context"
	"fmt"
	"time"

	"github.com/arcadia/amg/examples/plugins/channels/internal/channel"
	"github.com/arcadia/amg/pkg/model"

	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

// laneWatchInterval is how often open lanes are reconciled against the session
// facts. Five seconds is short enough that a human watching the card sees a
// disconnect while it still matters, and long enough that a document read and a
// card patch per open lane are negligible next to the long connection itself.
const laneWatchInterval = 5 * time.Second

// watchLanes reconciles the status cards of this App's lanes until the App is
// deactivated. It never publishes an event: a session's reachability is a fact the
// card shows, not something a subscriber should be woken for.
func (b *bridge) watchLanes(ctx context.Context, app model.AppContext) {
	ticker := time.NewTicker(laneWatchInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			b.refreshLanes(ctx, app)
		}
	}
}

// refreshLanes is one reconciliation pass: read the open lanes, read the facts of
// the sessions they belong to, and repaint only the cards whose state moved.
//
// The state is stored only after the patch succeeded, so a failed patch is
// retried on the next pass instead of being remembered as rendered. A lane whose
// session ended is closed in the same write that records the patch: from then on
// the thread routes nothing and the watcher stops reading it.
func (b *bridge) refreshLanes(ctx context.Context, app model.AppContext) {
	book := b.laneBook(app.Store())
	b.threadMu.RLock()
	lanes, err := book.Open(ctx)
	b.threadMu.RUnlock()
	if err != nil {
		b.logger.Warnf("read open lanes: %v", err)
		return
	}
	if len(lanes) == 0 {
		return
	}

	facts, err := app.SessionFacts(ctx, laneSessions(lanes))
	if err != nil {
		// The facts could not be read, so no lane's state is known. Every card is
		// rendered as unknown rather than keeping a stale "online".
		b.logger.Warnf("read session facts for %d lanes: %v", len(lanes), err)
		facts = nil
	}
	bySession := make(map[string]*model.SessionFact, len(facts))
	for i := range facts {
		bySession[facts[i].SessionID] = &facts[i]
	}

	var token string
	tokenLoaded := false
	for _, lane := range lanes {
		fact := bySession[lane.SessionID]
		state := channel.LaneState(fact)
		if state == lane.Rendered {
			continue
		}
		if !tokenLoaded {
			loaded, tokenErr := b.tokens.get(ctx)
			if tokenErr != nil {
				// Nothing can be patched without a credential; the next pass tries
				// again, and the stored state still says what the card shows.
				b.logger.Warnf("credential unavailable, %d lane cards left as they are: %v", len(lanes), tokenErr)
				return
			}
			token, tokenLoaded = loaded, true
		}
		title := ""
		if fact != nil {
			title = fact.Title
		}
		if err := b.patchLaneCard(ctx, token, lane, state, fact, title); err != nil {
			b.logger.Warnf("patch lane %s card: %v", lane.ID, err)
			continue
		}
		b.threadMu.Lock()
		_, err := book.MarkRendered(ctx, lane.ID, state)
		b.threadMu.Unlock()
		if err != nil {
			b.logger.Warnf("record lane %s as %s: %v", lane.ID, state, err)
		}
	}
}

// patchLaneCard replaces the content of the lane's status card. The message id is
// the card M1 this App replied when the lane was opened, so the human's thread
// keeps one card instead of accumulating states.
func (b *bridge) patchLaneCard(ctx context.Context, token string, lane channel.Lane, state string, fact *model.SessionFact, title string) error {
	card, err := laneCard(lane, state, fact, title)
	if err != nil {
		return err
	}
	return b.patchMessageCard(ctx, token, lane.ThreadMessageID, card)
}

// patchMessageCard calls the platform PATCH endpoint to replace an existing
// interactive card message in place.
func (b *bridge) patchMessageCard(ctx context.Context, token, messageID, card string) error {
	patchCtx, cancel := context.WithTimeout(ctx, sendBudget)
	defer cancel()
	resp, err := b.api.Im.Message.Patch(patchCtx,
		larkim.NewPatchMessageReqBuilder().
			MessageId(messageID).
			Body(larkim.NewPatchMessageReqBodyBuilder().Content(card).Build()).
			Build(),
		tenantTokenOption(token),
	)
	if err != nil {
		return err
	}
	if resp == nil || resp.ApiResp == nil {
		return fmt.Errorf("the platform patch request produced no readable answer")
	}
	if tokenRejectedCodes[resp.CodeError.Code] {
		b.tokens.invalidate()
	}
	switch {
	case resp.StatusCode >= 500:
		return fmt.Errorf("the platform answered status %d", resp.StatusCode)
	case resp.CodeError.Code != 0:
		return fmt.Errorf("the platform refused the patch (code %d: %s)", resp.CodeError.Code, resp.CodeError.Msg)
	case resp.StatusCode >= 400:
		return fmt.Errorf("the platform refused the patch with status %d", resp.StatusCode)
	}
	return nil
}

// laneSessions lists the distinct sessions of the given lanes, which is exactly
// what one fact read has to cover.
func laneSessions(lanes []channel.Lane) []string {
	seen := make(map[string]bool, len(lanes))
	ids := make([]string, 0, len(lanes))
	for _, lane := range lanes {
		if seen[lane.SessionID] {
			continue
		}
		seen[lane.SessionID] = true
		ids = append(ids, lane.SessionID)
	}
	return ids
}
