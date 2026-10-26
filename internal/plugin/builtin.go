package plugin

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/arcadia/amg/internal/model"
)

// MessageContent holds the inner message payload for amg.message.v1.
type MessageContent struct {
	Title   string          `json:"title,omitempty"`
	Content string          `json:"content"`
	Data    json.RawMessage `json:"data"`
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

// BuildBuiltinApps returns the standard core compiled apps. The agent_message
// and webhook Apps were removed by the FAC-23 cutover: direct messaging lives
// in the Inbox App's default addresses, and POST /webhook is a server-owned
// inbound endpoint whose unclaimed requests are staged under the Unrecognized
// App instead of falling back into a messaging App.
func BuildBuiltinApps() ([]*CompiledApp, error) {
	unrecognized, err := BuildUnrecognizedApp()
	if err != nil {
		return nil, err
	}
	return []*CompiledApp{unrecognized}, nil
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
