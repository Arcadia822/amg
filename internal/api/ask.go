package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/arcadia/amg/internal/model"
)

// askToolRequest is the amg_ask body. One call either asks one question - app,
// target and question, plus the optional options and absolute deadline - or reads
// one question's state by its Core id or correlation id. Mixing the two shapes is
// refused so a caller never believes a read also asked something.
type askToolRequest struct {
	App           string            `json:"app"`
	Target        string            `json:"target"`
	Question      string            `json:"question"`
	Options       []model.AskOption `json:"options"`
	Deadline      string            `json:"deadline"`
	AskID         string            `json:"ask_id"`
	CorrelationID string            `json:"correlation_id"`
}

// ask routes one amg_ask call to Core. The caller is always the registered
// session the transport presented; the tool body can name neither another caller
// nor another owner.
func (t *Tools) ask(ctx context.Context, sessionID string, args json.RawMessage) (any, error) {
	var p askToolRequest
	if err := json.Unmarshal(args, &p); err != nil {
		return nil, fmt.Errorf("invalid amg_ask arguments: %w", err)
	}

	ref := strings.TrimSpace(p.AskID)
	if ref == "" {
		ref = strings.TrimSpace(p.CorrelationID)
	}
	if ref != "" {
		if strings.TrimSpace(p.App) != "" || strings.TrimSpace(p.Target) != "" || strings.TrimSpace(p.Question) != "" ||
			len(p.Options) > 0 || strings.TrimSpace(p.Deadline) != "" {
			return nil, errors.New("amg_ask reads one question by ask_id or correlation_id and cannot also ask a new one")
		}
		return t.Core.AskState(ctx, sessionID, ref)
	}

	question := model.AskQuestion{
		App:      p.App,
		Target:   p.Target,
		Question: p.Question,
		Options:  p.Options,
	}
	if strings.TrimSpace(p.Deadline) != "" {
		at, err := parseAskDeadline(p.Deadline)
		if err != nil {
			return nil, err
		}
		question.Deadline = &at
	}
	return t.Core.Ask(ctx, sessionID, question)
}

// parseAskDeadline accepts the absolute forms every other deadline in AMG uses.
// A relative time is the caller's arithmetic, not the gateway's: two spellings of
// one instant must not become two different questions.
func parseAskDeadline(raw string) (time.Time, error) {
	value := strings.TrimSpace(raw)
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339} {
		if at, err := time.Parse(layout, value); err == nil {
			return at, nil
		}
	}
	return time.Time{}, fmt.Errorf("deadline %q must be an RFC3339 time, for example 2026-10-26T12:00:00Z", raw)
}
