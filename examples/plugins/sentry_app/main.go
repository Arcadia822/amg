// Command sentry_app is the installable Sentry issue alert plugin.
//
// It speaks the AMG stdio JSON-RPC plugin protocol and derives every app
// declaration (schema, templates, delivery) from plugin.json, which is embedded
// at build time: the manifest is the single source of truth for the app.
//
// It only translates Sentry issue webhooks into AMG events; it never polls the
// Sentry API, verifies signatures, or stores a Sentry credential. Signature
// verification is the inbound layer's job (FAC-35), and the gateway strips
// signature headers before a plugin ever sees them, so every event this plugin
// produces carries source.verified=false.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/arcadia/amg/pkg/model"
	"github.com/arcadia/amg/pkg/plugin"
)

var sentrySchema = json.RawMessage(`{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "title": "SentryEvent",
  "type": "object",
  "properties": {
    "type": {"type": "string", "enum": ["issue.created", "issue.resolved", "issue.annotated"]},
    "data": {
      "type": "object",
      "properties": {
        "action": {"type": "string", "enum": ["created", "resolved", "annotated"]},
        "issue": {
          "type": "object",
          "properties": {
            "id": {"type": "string"},
            "title": {"type": ["string", "null"]},
            "level": {"type": ["string", "null"], "enum": ["fatal", "error", "warning", "info", null]},
            "project": {"type": "object", "properties": {"slug": {"type": "string"}}}
          }
        },
        "note": {"type": ["string", "null"]}
      }
    }
  }
}`)

func main() {
	handlers := &plugin.Handlers{
		Apps: []plugin.App{{
			ID:     "sentry",
			Name:   "Sentry",
			Icon:   "sentry.png",
			Schema: sentrySchema,
			Delivery: model.AppDelivery{
				Modes:         []string{model.SubscriptionModeInSession},
				DefaultMode:   model.SubscriptionModeInSession,
				DefaultNotify: true,
			},
			Tools:      []plugin.Tool{annotateTool(), followTool()},
			Normalize:  normalizeSentryHandler,
			OnActivate: drainOutbox,
		}},
		Recognize: recognizeSentry,
	}
	if err := plugin.Serve(handlers); err != nil {
		fmt.Fprintf(os.Stderr, "sentry_app: %v\n", err)
		os.Exit(1)
	}
}

func truncateRunes(s string, maxRunes int) string {
	if utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	return string([]rune(s)[:maxRunes])
}

// recognizeSentry identifies a Sentry issue webhook and builds the initial
// event. A payload is never guessed into another App's identity.
func recognizeSentry(_ context.Context, headers map[string]string, body json.RawMessage) (bool, model.Event) {
	isSentry := false
	for k, v := range headers {
		if strings.EqualFold(k, "sentry-hook-resource") && v == "issue" {
			isSentry = true
			break
		}
	}
	if !isSentry {
		var bodyMap map[string]any
		if json.Unmarshal(body, &bodyMap) == nil {
			_, isSentry = bodyMap["issue"]
		}
	}
	if !isSentry {
		return false, model.Event{}
	}
	now := time.Now().UTC()
	return true, model.Event{
		AppID:      "sentry",
		Type:       "issue.created",
		OccurredAt: now,
		ReceivedAt: now,
		Data:       body,
		Source:     model.Source{Platform: "sentry", Verified: false, Headers: headers},
	}
}

type sentryIssue struct {
	ID      string `json:"id"`
	Title   string `json:"title"`
	Level   string `json:"level"`
	Project struct {
		Slug string `json:"slug"`
	} `json:"project"`
}

type sentryData struct {
	Action string      `json:"action"`
	Issue  sentryIssue `json:"issue"`
	Note   string      `json:"note"`
}

// normalizeSentryHandler derives the summary, merge key and dedup key from the
// issue body. Normalization receives no capability scope: it can only refine
// the event, never publish or subscribe.
func normalizeSentryHandler(_ context.Context, event model.Event) (model.Event, error) {
	var data sentryData
	if len(event.Data) > 0 {
		if err := json.Unmarshal(event.Data, &data); err != nil {
			return event, fmt.Errorf("invalid sentry data: %w", err)
		}
	}
	if data.Action == "" {
		data.Action = strings.TrimPrefix(event.Type, "issue.")
	}
	title := fmt.Sprintf("[Sentry] %s in %s", data.Issue.Level, data.Issue.Project.Slug)
	event.Summary = model.Summary{
		Title: truncateRunes(title, 40),
		Body:  truncateRunes(data.Issue.Title, 120),
	}
	event.MergeKey = fmt.Sprintf("sentry:issue:%s", data.Issue.ID)
	event.DedupKey = fmt.Sprintf("sentry:%s:%s", data.Issue.ID, data.Action)
	return event, nil
}

// annotateTool queues a note on one issue in the App's own outbox. The queued
// event is published by the background worker, so the tool needs no publish
// authority and the write survives a disconnect.
func annotateTool() plugin.Tool {
	return plugin.Tool{
		Name:        "sentry_annotate",
		Description: "Queue a note on one Sentry issue; the background worker publishes it as an issue.annotated event.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"issue_id": map[string]any{"type": "string", "description": "Sentry issue id"},
				"note":     map[string]any{"type": "string", "description": "Annotation text"},
			},
			"required": []string{"issue_id", "note"},
		},
		Handler: func(ctx context.Context, scope model.ToolCallScope, input json.RawMessage) (any, error) {
			var args struct {
				IssueID string `json:"issue_id"`
				Note    string `json:"note"`
			}
			if err := json.Unmarshal(input, &args); err != nil {
				return nil, fmt.Errorf("invalid arguments: %w", err)
			}
			if strings.TrimSpace(args.IssueID) == "" || strings.TrimSpace(args.Note) == "" {
				return nil, fmt.Errorf("issue_id and note are required")
			}
			event := model.Event{
				AppID:      "sentry",
				Type:       "issue.annotated",
				OccurredAt: time.Now().UTC(),
				Data: mustJSON(map[string]any{
					"action": "annotated",
					"issue":  map[string]any{"id": args.IssueID},
					"note":   args.Note,
				}),
			}
			rev, err := enqueue(ctx, scope.Store(), model.DocName("outbox.json"), event)
			if err != nil {
				return nil, err
			}
			return map[string]any{"revision": rev}, nil
		},
	}
}

// followTool creates the caller's in-session subscription for annotations. The
// subscription is owned by the real caller Core bound to the scope; the request
// cannot restate the owner.
func followTool() plugin.Tool {
	return plugin.Tool{
		Name:        "sentry_follow",
		Description: "Follow issue.annotated events of this Sentry App from the current session.",
		InputSchema: map[string]any{
			"type":       "object",
			"properties": map[string]any{},
		},
		Handler: func(ctx context.Context, scope model.ToolCallScope, _ json.RawMessage) (any, error) {
			sub, err := scope.Subscribe(ctx, model.SubscriptionRequest{
				App:     "sentry",
				Mode:    model.SubscriptionModeInSession,
				Filters: []model.Condition{{Path: "type", Op: "eq", Value: json.RawMessage(`"issue.annotated"`)}},
			})
			if err != nil {
				return nil, err
			}
			return map[string]any{"subscription": sub}, nil
		},
	}
}

// enqueue appends one event to the App's outbox under CAS. A concurrent
// appender retries once with the fresh revision; a second conflict is the
// caller's to retry.
func enqueue(ctx context.Context, store model.DocumentStore, doc model.DocName, event model.Event) (model.DocRevision, error) {
	for range 2 {
		rev, raw, err := store.Read(ctx, doc)
		if err != nil {
			return model.RevisionAbsent, err
		}
		var queued []model.Event
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &queued); err != nil {
				return model.RevisionAbsent, fmt.Errorf("decode outbox: %w", err)
			}
		}
		queued = append(queued, event)
		payload, err := json.Marshal(queued)
		if err != nil {
			return model.RevisionAbsent, fmt.Errorf("encode outbox: %w", err)
		}
		newRev, err := store.Commit(ctx, doc, rev, payload)
		if err == nil {
			return newRev, nil
		}
		if !isConflict(err) {
			return model.RevisionAbsent, err
		}
	}
	return model.RevisionAbsent, errors.New("outbox append lost two revision races")
}

func isConflict(err error) bool {
	var conflict *model.DocConflictError
	return errors.As(err, &conflict)
}

func mustJSON(v any) json.RawMessage {
	raw, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return raw
}

// drainOutbox publishes the events queued while the App had no publish
// authority. It is the background App scope's job: Store plus Publish, never
// Subscribe.
func drainOutbox(ctx context.Context, app model.AppContext) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			flushOutbox(ctx, app)
		}
	}
}

func flushOutbox(ctx context.Context, app model.AppContext) {
	store := app.Store()
	doc := model.DocName("outbox.json")
	rev, raw, err := store.Read(ctx, doc)
	if err != nil || rev == model.RevisionAbsent || len(raw) == 0 {
		return
	}
	var queued []model.Event
	if err := json.Unmarshal(raw, &queued); err != nil || len(queued) == 0 {
		return
	}
	for _, event := range queued {
		if _, err := app.Publish(ctx, event); err != nil {
			return
		}
	}
	if _, err := store.Commit(ctx, doc, rev, []byte("[]")); err != nil {
		// A concurrent tool append won the revision; the next tick re-reads.
		return
	}
}
