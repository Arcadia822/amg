package plugin

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/arcadia/amg/internal/model"
)

// linearSchema models the Linear webhook envelope.
// Note: state.name is a per-workspace custom label and is intentionally NOT
// enumerated; state.type is the platform-owned workflow category and is enumerated.
var linearSchema = json.RawMessage(`{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "title": "LinearEvent",
  "type": "object",
  "properties": {
    "type": {
      "type": "string",
      "enum": [
        "Issue.create",
        "Issue.update",
        "Issue.assigned",
        "Issue.remove",
        "Comment.create",
        "Comment.update",
        "Project.create",
        "Project.update"
      ],
      "description": "Normalized Linear event type"
    },
    "data": {
      "type": "object",
      "properties": {
        "action": {
          "type": "string",
          "enum": ["create", "update", "remove"],
          "description": "Linear action"
        },
        "type": {
          "type": "string",
          "enum": ["Issue", "Comment", "Project"],
          "description": "Linear resource type"
        },
        "data": {
          "type": "object",
          "properties": {
            "id": { "type": "string", "description": "Resource UUID" },
            "identifier": { "type": ["string", "null"], "description": "Readable issue identifier (e.g. TACO-42)" },
            "title": { "type": ["string", "null"], "description": "Issue title" },
            "priority": { "type": ["number", "null"], "description": "Issue priority number (0-4)" },
            "body": { "type": ["string", "null"], "description": "Issue or comment body" },
            "state": {
              "type": "object",
              "properties": {
                "name": {
                  "type": ["string", "null"],
                  "description": "Workspace-defined state label (free-form, not platform-enumerated)"
                },
                "type": {
                  "type": ["string", "null"],
                  "enum": ["backlog", "unstarted", "started", "completed", "canceled", "triage", null],
                  "description": "Platform workflow category"
                }
              }
            },
            "assignee": {
              "type": "object",
              "properties": {
                "name": { "type": ["string", "null"], "description": "Assignee name" }
              }
            },
            "team": {
              "type": "object",
              "properties": {
                "key": { "type": "string", "description": "Team key identifier" }
              }
            }
          }
        },
        "updatedFrom": {
          "type": "object",
          "properties": {
            "stateId":    { "type": ["string", "null"], "description": "Previous state ID" },
            "assigneeId": { "type": ["string", "null"], "description": "Previous assignee ID; present only when this update changed the assignee" },
            "assignee":   { "type": ["object", "null"], "description": "Previous assignee; present only when this update changed the assignee" }
          }
        }
      }
    }
  }
}`)

// BuildLinearApp constructs and compiles the official Linear app.
// Templates pin the exact event type and target an official platform field
// (resource type / workflow state category), never a workspace-specific label.
func BuildLinearApp() (*CompiledApp, error) {
	return CompileApp(model.App{
		ID:       "linear",
		Name:     "Linear",
		Icon:     "linear.png",
		PluginID: "linear",
		Enabled:  true,
		Delivery: model.AppDelivery{
			Modes:         []string{model.SubscriptionModeInSession, model.SubscriptionModeNewSession},
			DefaultMode:   model.SubscriptionModeInSession,
			DefaultNotify: false,
		},
		Credentials: []model.CredentialSpec{
			{
				Name: "webhook_secret",
				Env:  "LINEAR_WEBHOOK_SECRET",
				Help: "The signing secret shown on the Linear webhook; the gateway verifies Linear-Signature with it before an event is stored.",
			},
		},
		// Linear frames the signature as bare hex HMAC-SHA256, unlike GitHub's
		// "sha256=" prefix, so the scheme carries the framing instead of a guess.
		Signature: &model.AppSignature{
			Header:   "Linear-Signature",
			Scheme:   model.AppSignatureSHA256Hex,
			Secret:   "webhook_secret",
			Identity: []string{"Linear-Event"},
		},
		Schema: linearSchema,
		Templates: []model.RuleTemplate{
			{
				ID:    "issue_created",
				Title: "Issue created in team",
				Parameters: []model.Field{
					{Path: "data.data.team.key", Type: "string", Description: "Team key"},
				},
				Conditions: []model.Condition{
					{Path: "data.action", Op: "eq", Value: json.RawMessage(`"create"`)},
					{Path: "data.type", Op: "eq", Value: json.RawMessage(`"Issue"`)},
					{Path: "data.data.team.key", Op: "eq", Value: json.RawMessage(`"{{data.data.team.key}}"`)},
				},
			},
			{
				ID:    "issue_started",
				Title: "Issue entered an active workflow state",
				Parameters: []model.Field{
					{Path: "data.data.team.key", Type: "string", Description: "Team key"},
				},
				Conditions: []model.Condition{
					{Path: "data.type", Op: "eq", Value: json.RawMessage(`"Issue"`)},
					{Path: "data.data.state.type", Op: "eq", Value: json.RawMessage(`"started"`)},
					{Path: "data.data.team.key", Op: "eq", Value: json.RawMessage(`"{{data.data.team.key}}"`)},
				},
			},
			{
				ID:    "issue_completed",
				Title: "Issue completed in team",
				Parameters: []model.Field{
					{Path: "data.data.team.key", Type: "string", Description: "Team key"},
				},
				Conditions: []model.Condition{
					{Path: "data.type", Op: "eq", Value: json.RawMessage(`"Issue"`)},
					{Path: "data.data.state.type", Op: "eq", Value: json.RawMessage(`"completed"`)},
					{Path: "data.data.team.key", Op: "eq", Value: json.RawMessage(`"{{data.data.team.key}}"`)},
				},
			},
			{
				ID:    "comment_created",
				Title: "Comment created",
				Parameters: []model.Field{
					{Path: "data.data.team.key", Type: "string", Description: "Team key"},
				},
				Conditions: []model.Condition{
					{Path: "data.type", Op: "eq", Value: json.RawMessage(`"Comment"`)},
					{Path: "data.data.team.key", Op: "eq", Value: json.RawMessage(`"{{data.data.team.key}}"`)},
				},
			},
			{
				ID:    "issue_assigned",
				Title: "Issue assigned in team",
				Parameters: []model.Field{
					{Path: "data.data.team.key", Type: "string", Description: "Team key"},
				},
				Conditions: []model.Condition{
					{Path: "type", Op: "eq", Value: json.RawMessage(`"Issue.assigned"`)},
					{Path: "data.data.team.key", Op: "eq", Value: json.RawMessage(`"{{data.data.team.key}}"`)},
				},
			},
		},
		TitleTemplate: "[Linear] {{type}} {{data.data.identifier}}",
		BodyTemplate:  "{{data.data.title}}",
	})
}

// LinearApp returns the official Linear App declaration.
func LinearApp() model.App {
	compiled, err := BuildLinearApp()
	if err != nil {
		return model.App{ID: "linear", Name: "Linear", PluginID: "linear"}
	}
	return compiled.App
}

// RecognizeLinear inspects headers and body to identify Linear webhook events.
func RecognizeLinear(headers map[string]string, body json.RawMessage) (*model.Event, bool) {
	var linearEvent, linearDelivery string
	for k, v := range headers {
		switch strings.ToLower(k) {
		case "linear-event":
			linearEvent = v
		case "linear-delivery":
			linearDelivery = v
		}
	}

	var payload map[string]any
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, false
	}

	action, _ := payload["action"].(string)
	resType, _ := payload["type"].(string)

	if linearEvent == "" {
		if resType == "" || action == "" {
			return nil, false
		}
		if resType != "Issue" && resType != "Comment" && resType != "Project" {
			return nil, false
		}
	} else if resType == "" {
		resType = linearEvent
	}

	now := time.Now().UTC()
	ev := &model.Event{
		AppID:      "linear",
		Type:       fmt.Sprintf("%s.%s", resType, action),
		DedupKey:   linearDelivery,
		OccurredAt: now,
		ReceivedAt: now,
		Data:       body,
		Source: model.Source{
			Platform: "linear",
			Verified: false,
			Headers:  headers,
		},
	}

	normalized, err := NormalizeLinear(*ev)
	if err != nil {
		return ev, true
	}
	return &normalized, true
}

// NormalizeLinear fills in summary, dedup key, and merge key for Linear events.
func NormalizeLinear(ev model.Event) (model.Event, error) {
	ev.AppID = "linear"
	var payload map[string]any
	if len(ev.Data) > 0 {
		_ = json.Unmarshal(ev.Data, &payload)
	}

	action, _ := payload["action"].(string)
	resType, _ := payload["type"].(string)
	data, _ := payload["data"].(map[string]any)
	// Linear reports the fields one update changed in updatedFrom. An update that
	// changed the assignee is an assignment, and normalizing it as its own event type
	// is what lets a subscription require an actual assignment instead of any edit
	// that happens to leave an assignee in place.
	if resType == "Issue" && action == "update" && linearAssignmentChanged(payload) {
		ev.Type = "Issue.assigned"
	}

	id, _ := data["id"].(string)
	identifier, _ := data["identifier"].(string)
	titleText, _ := data["title"].(string)
	bodyText, _ := data["body"].(string)

	stateName := ""
	if stateObj, ok := data["state"].(map[string]any); ok {
		stateName, _ = stateObj["name"].(string)
	}

	var title, body, mergeKey string

	switch resType {
	case "Issue":
		dispID := identifier
		if dispID == "" {
			dispID = id
		}
		if stateName != "" {
			title = fmt.Sprintf("[Linear] %s (%s)", dispID, stateName)
		} else {
			title = fmt.Sprintf("[Linear] %s %s", dispID, strings.Title(action))
		}
		body = titleText
		mergeKey = fmt.Sprintf("linear:issue:%s", dispID)

	case "Comment":
		dispID := identifier
		if dispID == "" {
			dispID = id
		}
		title = fmt.Sprintf("[Linear] Comment on %s", dispID)
		body = bodyText
		mergeKey = fmt.Sprintf("linear:issue:%s", dispID)

	case "Project":
		name, _ := data["name"].(string)
		title = fmt.Sprintf("[Linear] Project %s %s", name, strings.Title(action))
		body = name
		mergeKey = fmt.Sprintf("linear:project:%s", id)

	default:
		title = fmt.Sprintf("[Linear] %s %s", resType, action)
		body = titleText
		mergeKey = fmt.Sprintf("linear:%s:%s", resType, id)
	}

	ev.Summary = model.Summary{
		Title: TruncateRunes(title, MaxTitleRunes),
		Body:  TruncateRunes(body, MaxBodyRunes),
	}
	if ev.MergeKey == "" {
		ev.MergeKey = mergeKey
	}
	if ev.DedupKey == "" {
		ev.DedupKey = fmt.Sprintf("linear:%s:%s:%s:%d", resType, id, action, time.Now().UnixNano())
	}
	return ev, nil
}

// linearAssignmentChanged reports whether one Linear update changed the assignee.
// The payload's updatedFrom lists the previous value of each field that changed, so
// an assignee key there is the platform's own statement that this update assigned
// someone - the same rule Linear's clients use to tell an assignment from an edit.
func linearAssignmentChanged(payload map[string]any) bool {
	updated, ok := payload["updatedFrom"].(map[string]any)
	if !ok {
		return false
	}
	for key := range updated {
		switch strings.ToLower(key) {
		case "assigneeid", "assignee_id", "assignee":
			return true
		}
	}
	return false
}
