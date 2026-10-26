package plugin

import (
	"encoding/json"

	"github.com/arcadia/amg/internal/model"
	"github.com/arcadia/amg/internal/timerapp"
)

// timerSchema is the admitted envelope of one due occurrence. data.data is the
// caller's opaque payload: any JSON value, delivered byte for byte.
var timerSchema = json.RawMessage(`{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "title": "TimerFiredEvent",
  "type": "object",
  "properties": {
    "type": {
      "type": "string",
      "enum": ["timer.fired"],
      "description": "A scheduled timer occurrence came due"
    },
    "data": {
      "type": "object",
      "properties": {
        "format": { "type": "string", "enum": ["amg.timer.v1"] },
        "timer_id": { "type": "string", "description": "Stable timer identifier" },
        "kind": { "type": "string", "enum": ["at", "interval", "cron"] },
        "scheduled_due": { "type": "string", "description": "The occurrence's scheduled time" },
        "fired_at": { "type": "string", "description": "When the timer committed the occurrence" },
        "late": { "type": "boolean", "description": "The occurrence came due while nothing was running" },
        "note": { "type": ["string", "null"], "description": "Caller note" },
        "data": {
          "type": ["object", "array", "string", "number", "boolean", "null"],
          "description": "Opaque caller payload, delivered unchanged"
        }
      },
      "required": ["format", "timer_id", "scheduled_due", "fired_at"]
    }
  },
  "required": ["type", "data"]
}`)

// BuildTimerApp compiles the Timer App's catalog entry. The Timer owns its
// schema and tools; the registry only compiles and dispatches them.
func BuildTimerApp() (*CompiledApp, error) {
	return CompileApp(model.App{
		ID:       timerapp.AppID,
		Name:     "Timer",
		PluginID: "builtin",
		Enabled:  true,
		Delivery: model.AppDelivery{
			Modes:         []string{model.SubscriptionModeInSession, model.SubscriptionModeNewSession},
			DefaultMode:   model.SubscriptionModeInSession,
			DefaultNotify: true,
		},
		Schema:        timerSchema,
		TitleTemplate: "Timer",
		BodyTemplate:  "{{data.scheduled_due}}",
	})
}

// NormalizeTimerEvent fills the deterministic summary of a fired event. No model
// is consulted and the payload bytes are left untouched.
func NormalizeTimerEvent(event model.Event) (model.Event, error) {
	return timerapp.NormalizeEvent(event)
}
