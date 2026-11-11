package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"

	"github.com/arcadia/amg/examples/plugins/channels/internal/channel"
	"github.com/arcadia/amg/pkg/model"
)

func laneHash(lane channel.Lane) string {
	raw, _ := json.Marshal(lane)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func readLegacyIsolation(ctx context.Context, store model.DocumentStore) (model.DocRevision, model.LegacyThreadIsolation, error) {
	rev, raw, err := store.Read(ctx, model.LegacyThreadIsolationDoc)
	isolation := model.LegacyThreadIsolation{Version: 1, Threads: map[string]model.LegacyThreadDenial{}}
	if err != nil || len(raw) == 0 {
		return rev, isolation, err
	}
	if err := json.Unmarshal(raw, &isolation); err != nil {
		return rev, isolation, err
	}
	if isolation.Version != 1 || isolation.Threads == nil {
		return rev, isolation, fmt.Errorf("invalid legacy isolation document")
	}
	return rev, isolation, nil
}

// preserveLegacyThreads validates the complete legacy set before committing one
// separate document. The source lane document and its revision never change.
func (b *bridge) preserveLegacyThreads(ctx context.Context, resourceID string) (any, error) {
	if resourceID != b.resource.ID {
		return nil, model.ErrForbidden
	}
	b.threadMu.Lock()
	defer b.threadMu.Unlock()
	app, err := b.scopeOf()
	if err != nil {
		return nil, err
	}
	_, raw, err := app.Store().Read(ctx, channel.LaneDoc)
	if err != nil {
		return nil, err
	}
	var document struct {
		Lanes map[string]channel.Lane `json:"lanes"`
	}
	if len(raw) != 0 {
		if err := json.Unmarshal(raw, &document); err != nil {
			return nil, err
		}
	}
	rev, isolation, err := readLegacyIsolation(ctx, app.Store())
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(document.Lanes))
	for _, lane := range document.Lanes {
		if lane.ResourceID == "" {
			ids = append(ids, lane.SessionID)
		}
	}
	facts, err := app.SessionFacts(ctx, ids)
	if err != nil {
		return nil, err
	}
	ended := make(map[string]bool, len(facts))
	for _, fact := range facts {
		ended[fact.SessionID] = fact.Status == "ended"
	}
	changed := false
	for id, lane := range document.Lanes {
		if lane.ResourceID != "" {
			continue
		}
		if lane.Status != channel.LaneStatusClosed || lane.SessionID == "" || !ended[lane.SessionID] || lane.ID != id || lane.ChatID == "" || lane.ThreadID == "" || lane.Channel != channel.LaneChannel(lane.ThreadID) {
			return nil, fmt.Errorf("legacy lane %s requires a closed record, an ended worker and verified thread identifiers", id)
		}
		denial := model.LegacyThreadDenial{
			LaneID: id, SessionID: lane.SessionID, Channel: lane.Channel,
			ChatID: lane.ChatID, ThreadID: lane.ThreadID, RootMessageID: lane.RootMessageID,
			ThreadMessageID: lane.ThreadMessageID, LaneHash: laneHash(lane),
		}
		if old, exists := isolation.Threads[id]; exists {
			if old != denial {
				return nil, fmt.Errorf("legacy lane %s differs from its retained isolation record", id)
			}
			continue
		}
		isolation.Threads[id] = denial
		changed = true
	}
	if !changed {
		return isolation, nil
	}
	payload, err := json.Marshal(isolation)
	if err != nil {
		return nil, err
	}
	if _, err := app.Store().Commit(ctx, model.LegacyThreadIsolationDoc, rev, payload); err != nil {
		return nil, err
	}
	return isolation, nil
}
