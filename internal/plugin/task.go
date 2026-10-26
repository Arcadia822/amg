package plugin

import (
	"encoding/json"

	"github.com/arcadia/amg/internal/model"
	"github.com/arcadia/amg/internal/taskapp"
)

// taskSchema is the Task App's compiled root schema. It governs the complete
// event envelope for every task.* type, so subscription filters, admission and
// publication all agree on one vocabulary.
//
// The catalog deliberately has no task.prepare type: preparation is Task's
// internal state, visible through the tool result and the task record, and it
// never wakes a user subscription.
var taskSchema = json.RawMessage(`{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "title": "TaskEvent",
  "type": "object",
  "properties": {
    "type": {
      "type": "string",
      "enum": [
        "task.assigned",
        "task.accepted",
        "task.progress",
        "task.completed",
        "task.failed",
        "task.cancelled",
        "task.expired",
        "task.orphaned"
      ],
      "description": "Task lifecycle event type"
    },
    "data": {
      "type": "object",
      "properties": {
        "format": { "type": "string", "enum": ["amg.task.assigned.v1", "amg.task.event.v1"] },
        "task_id": { "type": "string", "description": "Task identity, stable for the whole lifecycle" },
        "assignee": { "type": "string", "description": "Typed receiver address, session:<id> or agent:<id>" },
        "status": {
          "type": "string",
          "enum": ["assigned", "accepted", "completed", "failed", "cancelled", "expired", "orphaned"]
        },
        "caller": {
          "type": "object",
          "properties": {
            "session_id": { "type": "string" },
            "owner_id": { "type": "string" },
            "reply_to": { "type": "string" }
          },
          "required": ["session_id", "reply_to"]
        },
        "instruction": { "type": "string", "description": "What the receiver must do" },
        "title": { "type": "string" },
        "data": { "type": "object", "description": "Opaque business payload passed through unchanged" },
        "deadline_at": { "type": "string", "description": "Absolute RFC3339 deadline" },
        "accepted_by": { "type": "string", "description": "AMG Session ID that explicitly accepted" },
        "progress": {
          "type": "object",
          "properties": {
            "at": { "type": "string" },
            "note": { "type": "string" }
          }
        },
        "result": {
          "type": "object",
          "properties": {
            "summary": { "type": "string" },
            "refs": { "type": "array", "items": { "type": "string" } }
          }
        },
        "error": {
          "type": "object",
          "properties": {
            "code": { "type": "string" },
            "message": { "type": "string" }
          }
        }
      },
      "required": ["format", "task_id", "assignee"]
    }
  },
  "required": ["type", "data"]
}`)

// BuildTaskApp constructs and compiles the Task App declaration. Its retained
// history backs the amg_app retained read path, which is the one receipt
// surface: no second copy of the original events exists anywhere.
func BuildTaskApp() (*CompiledApp, error) {
	return CompileApp(model.App{
		ID:       taskapp.AppID,
		Name:     "Task",
		Icon:     "task.png",
		PluginID: "builtin",
		Enabled:  true,
		// Task events carry no receiver credential: the tool scope is the only
		// writer, and reading the retained history is an ordinary address read.
		Protected:       false,
		RetainedHistory: true,
		Delivery: model.AppDelivery{
			Modes:         []string{model.SubscriptionModeInSession, model.SubscriptionModeNewSession},
			DefaultMode:   model.SubscriptionModeInSession,
			DefaultNotify: false,
			// Only the dispatch may launch a fresh session; receipt, progress and
			// terminal facts stay in-session.
			ByEventType: map[string][]string{
				"task.assigned": {model.SubscriptionModeInSession, model.SubscriptionModeNewSession},
			},
		},
		Schema: taskSchema,
	})
}
