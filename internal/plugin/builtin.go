package plugin

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/arcadia/amg/internal/model"
)

var agentMessageSchema = json.RawMessage(`{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "title": "AgentMessageEvent",
  "type": "object",
  "properties": {
    "type": {
      "type": "string",
      "enum": ["direct", "channel"],
      "description": "Message delivery type"
    },
    "channel": {
      "type": ["string", "null"],
      "description": "Channel name for broadcast"
    },
    "data": {
      "type": "object",
      "properties": {
        "channel": { "type": ["string", "null"], "description": "Broadcast channel name" },
        "from": { "type": "string", "description": "Sender session or agent ID" },
        "to": { "type": ["string", "null"], "description": "Target session or agent ID" },
        "content": { "type": "string", "description": "Message text content" },
        "mentions": { "type": "array", "description": "Mentioned IDs list" }
      }
    }
  }
}`)

var webhookSchema = json.RawMessage(`{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "title": "WebhookEvent",
  "type": "object",
  "properties": {
    "type": {
      "type": "string",
      "enum": ["webhook.received"],
      "description": "Generic webhook arrival"
    },
    "data": {
      "type": "object",
      "properties": {
        "path": { "type": ["string", "null"], "description": "Incoming request path" },
        "content_type": { "type": ["string", "null"], "description": "Request Content-Type header" },
        "raw": { "type": ["string", "null"], "description": "Raw unparsed payload" }
      }
    }
  }
}`)

// BuildAgentMessageApp constructs and compiles the agent_message app.
func BuildAgentMessageApp() (*CompiledApp, error) {
	return CompileApp(model.App{
		ID:            "agent_message",
		Name:          "Agent Message",
		Icon:          "omp.png",
		PluginID:      "builtin",
		Enabled:       true,
		Schema:        agentMessageSchema,
		TitleTemplate: "Agent Message",
		BodyTemplate:  "{{data.content}}",
	})
}

// BuildWebhookApp constructs and compiles the webhook app.
func BuildWebhookApp() (*CompiledApp, error) {
	return CompileApp(model.App{
		ID:            "webhook",
		Name:          "Webhook",
		Icon:          "webhook.png",
		PluginID:      "builtin",
		Enabled:       true,
		Schema:        webhookSchema,
		TitleTemplate: "Webhook",
		BodyTemplate:  "{{data.path}}",
	})
}

// BuildBuiltinApps returns the standard core compiled apps: agent_message and webhook.
func BuildBuiltinApps() ([]*CompiledApp, error) {
	am, err := BuildAgentMessageApp()
	if err != nil {
		return nil, err
	}
	wh, err := BuildWebhookApp()
	if err != nil {
		return nil, err
	}
	return []*CompiledApp{am, wh}, nil
}

// NewBuiltinApps returns raw model.App declarations for the standard core apps.
func NewBuiltinApps() []model.App {
	apps, err := BuildBuiltinApps()
	if err != nil {
		return nil
	}
	res := make([]model.App, 0, len(apps))
	for _, a := range apps {
		res = append(res, a.App)
	}
	return res
}

// NormalizeBuiltinEvent normalizes agent_message and webhook events.
func NormalizeBuiltinEvent(appID string, ev model.Event) (model.Event, error) {
	ev.AppID = appID
	if ev.OccurredAt.IsZero() {
		ev.OccurredAt = time.Now().UTC()
	}
	if ev.ReceivedAt.IsZero() {
		ev.ReceivedAt = time.Now().UTC()
	}

	switch appID {
	case "agent_message":
		if ev.Type == "" {
			if ev.Channel != "" {
				ev.Type = "channel"
			} else {
				ev.Type = "direct"
			}
		}

		var data map[string]any
		if len(ev.Data) > 0 {
			_ = json.Unmarshal(ev.Data, &data)
		}
		content, _ := data["content"].(string)

		title := "Agent Message"
		if ev.Channel != "" {
			title = fmt.Sprintf("Agent Message (#%s)", ev.Channel)
		}
		ev.Summary = model.Summary{
			Title: TruncateRunes(title, MaxTitleRunes),
			Body:  TruncateRunes(content, MaxBodyRunes),
		}
		if ev.MergeKey == "" && ev.Channel != "" {
			ev.MergeKey = fmt.Sprintf("channel:%s", ev.Channel)
		}
		return ev, nil

	case "webhook":
		if ev.Type == "" {
			ev.Type = "webhook.received"
		}
		ev.Source.Platform = "webhook"
		ev.Source.Verified = false

		body := string(ev.Data)
		ev.Summary = model.Summary{
			Title: TruncateRunes("Webhook", MaxTitleRunes),
			Body:  TruncateRunes(body, MaxBodyRunes),
		}
		return ev, nil

	default:
		return ev, fmt.Errorf("unknown builtin app: %s", appID)
	}
}
