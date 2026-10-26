package plugin

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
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
        "format": { "type": "string", "enum": ["amg.message.v1"] },
        "from": { "type": "string", "description": "Sender session or agent ID" },
        "target": { "type": ["string", "null"], "description": "Target session or agent ID" },
        "message": {
          "type": "object",
          "properties": {
            "title": { "type": ["string", "null"], "description": "Message title" },
            "content": { "type": "string", "description": "Message text content" },
            "data": { "type": "object", "description": "Structured business payload" }
          },
          "required": ["content", "data"]
        }
      },
      "required": ["format", "from", "message"]
    }
  }
}`)

// MessageContent holds the inner message payload for amg.message.v1.
type MessageContent struct {
	Title   string          `json:"title,omitempty"`
	Content string          `json:"content"`
	Data    json.RawMessage `json:"data"`
}

// AgentMessageEnvelope is the envelope stored in event.data for agent_message events.
type AgentMessageEnvelope struct {
	Format  string         `json:"format"`
	From    string         `json:"from"`
	Target  string         `json:"target,omitempty"`
	Message MessageContent `json:"message"`
}

// InboxMessageEnvelope is the envelope stored in event.data for inbox events.
type InboxMessageEnvelope struct {
	Format  string         `json:"format"`
	InboxID string         `json:"inbox_id"`
	From    string         `json:"from,omitempty"`
	Message MessageContent `json:"message"`
}

// ParseMessageContent validates and normalizes message content and data.
// If data is empty or omitted, it is normalized to an empty JSON object ({}).
// If data is provided, it must be a valid JSON object (not null, not array, not scalar).
func ParseMessageContent(title, content string, data json.RawMessage) (MessageContent, error) {
	trimmed := strings.TrimSpace(string(data))
	if trimmed == "" {
		data = json.RawMessage("{}")
	} else {
		if trimmed == "null" || (!strings.HasPrefix(trimmed, "{") || !strings.HasSuffix(trimmed, "}")) {
			return MessageContent{}, fmt.Errorf("message data must be a JSON object")
		}
		var test map[string]json.RawMessage
		if err := json.Unmarshal(data, &test); err != nil || test == nil {
			return MessageContent{}, fmt.Errorf("message data must be a JSON object: %w", err)
		}
		data = json.RawMessage(trimmed)
	}
	return MessageContent{
		Title:   title,
		Content: content,
		Data:    data,
	}, nil
}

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
		ID:       "agent_message",
		Name:     "Agent Message",
		Icon:     "omp.png",
		PluginID: "builtin",
		Enabled:  true,
		Delivery: model.AppDelivery{
			Modes:         []string{model.SubscriptionModeInSession, model.SubscriptionModeNewSession},
			DefaultMode:   model.SubscriptionModeInSession,
			DefaultNotify: false,
		},
		Schema:        agentMessageSchema,
		TitleTemplate: "Agent Message",
		BodyTemplate:  "{{data.message.content}}",
	})
}

// BuildWebhookApp constructs and compiles the webhook app.
func BuildWebhookApp() (*CompiledApp, error) {
	return CompileApp(model.App{
		ID:       "webhook",
		Name:     "Webhook",
		Icon:     "webhook.png",
		PluginID: "builtin",
		Enabled:  true,
		Delivery: model.AppDelivery{
			Modes:         []string{model.SubscriptionModeInSession, model.SubscriptionModeNewSession},
			DefaultMode:   model.SubscriptionModeInSession,
			DefaultNotify: false,
		},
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
			if ev.Channel != "" && ev.Channel != "direct" {
				ev.Type = "channel"
			} else {
				ev.Type = "direct"
			}
		}

		if len(ev.Data) == 0 {
			return ev, fmt.Errorf("agent_message data is required")
		}

		var rawObj map[string]json.RawMessage
		if err := json.Unmarshal(ev.Data, &rawObj); err != nil || rawObj == nil {
			return ev, fmt.Errorf("agent_message data must be a JSON object: %w", err)
		}
		// External publication cannot provide system 'from' (case-insensitive check)
		if !ev.Source.Verified {
			for k := range rawObj {
				if strings.EqualFold(k, "from") {
					return ev, fmt.Errorf("system from cannot be provided in external agent_message publication: must be omitted")
				}
			}
		}

		// Reject case-variant alias keys that would bypass raw validation via Go's case-insensitive unmarshaling
		for k := range rawObj {
			switch {
			case strings.EqualFold(k, "format") && k != "format":
				return ev, fmt.Errorf("unknown field %q in agent_message data: must be lowercase \"format\"", k)
			case strings.EqualFold(k, "message") && k != "message":
				return ev, fmt.Errorf("unknown field %q in agent_message data: must be lowercase \"message\"", k)
			case strings.EqualFold(k, "target") && k != "target":
				return ev, fmt.Errorf("unknown field %q in agent_message data: must be lowercase \"target\"", k)
			case strings.EqualFold(k, "from") && k != "from":
				return ev, fmt.Errorf("unknown field %q in agent_message data: must be lowercase \"from\"", k)
			}
		}

		var rawFmt string
		rawFmtBytes, ok := rawObj["format"]
		if !ok || json.Unmarshal(rawFmtBytes, &rawFmt) != nil || rawFmt != "amg.message.v1" {
			return ev, fmt.Errorf("agent_message data must follow amg.message.v1 protocol: data.format=\"amg.message.v1\"")
		}

		var rawMsg map[string]json.RawMessage
		rawMsgBytes, ok := rawObj["message"]
		if !ok || len(rawMsgBytes) == 0 {
			return ev, fmt.Errorf("agent_message data must include message object")
		}
		if err := json.Unmarshal(rawMsgBytes, &rawMsg); err != nil || rawMsg == nil {
			return ev, fmt.Errorf("agent_message data.message must be a JSON object")
		}

		for k := range rawMsg {
			switch {
			case strings.EqualFold(k, "content") && k != "content":
				return ev, fmt.Errorf("unknown field %q in agent_message data.message: must be lowercase \"content\"", k)
			case strings.EqualFold(k, "title") && k != "title":
				return ev, fmt.Errorf("unknown field %q in agent_message data.message: must be lowercase \"title\"", k)
			case strings.EqualFold(k, "data") && k != "data":
				return ev, fmt.Errorf("unknown field %q in agent_message data.message: must be lowercase \"data\"", k)
			}
		}
		rawContent, ok := rawMsg["content"]
		if !ok {
			return ev, fmt.Errorf("agent_message data.message.content is required")
		}
		if bytes.Equal(bytes.TrimSpace(rawContent), []byte("null")) {
			return ev, fmt.Errorf("agent_message data.message.content must be a string")
		}
		var contentStr string
		if err := json.Unmarshal(rawContent, &contentStr); err != nil {
			return ev, fmt.Errorf("agent_message data.message.content must be a string: %w", err)
		}

		if rawTitle, ok := rawMsg["title"]; ok && !bytes.Equal(bytes.TrimSpace(rawTitle), []byte("null")) {
			var titleStr string
			if err := json.Unmarshal(rawTitle, &titleStr); err != nil {
				return ev, fmt.Errorf("agent_message data.message.title must be a string: %w", err)
			}
		}

		rawData, ok := rawMsg["data"]
		if !ok || strings.TrimSpace(string(rawData)) == "" {
			return ev, fmt.Errorf("agent_message data.message.data is required")
		}
		if _, err := ParseMessageContent("", "", rawData); err != nil {
			return ev, fmt.Errorf("agent_message data.message.data must be a JSON object: %w", err)
		}

		var env AgentMessageEnvelope
		if err := json.Unmarshal(ev.Data, &env); err != nil {
			return ev, fmt.Errorf("agent_message data must be a JSON object: %w", err)
		}
		if env.Message.Content == "" && contentStr != "" {
			env.Message.Content = contentStr
		}

		title := env.Message.Title
		if title == "" {
			title = "Agent Message"
			if ev.Channel != "" && ev.Channel != "direct" {
				title = fmt.Sprintf("Agent Message (#%s)", ev.Channel)
			}
		}
		ev.Summary = model.Summary{
			Title: TruncateRunes(title, MaxTitleRunes),
			Body:  TruncateRunes(env.Message.Content, MaxBodyRunes),
		}
		if ev.MergeKey == "" && ev.Channel != "" && ev.Channel != "direct" {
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
