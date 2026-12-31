package taskapp

import (
	"context"
	"encoding/json"

	"github.com/arcadia/amg/pkg/model"
)

// Tool names. These three tools form the entire model surface: creating a
// task, updating one, and messaging the other participant of an accepted task.
// Reads go through the retained task events.
const (
	ToolCreate  = "amg_task_create"
	ToolUpdate  = "amg_task_update"
	ToolMessage = "amg_task_message"
)

// ToolDefinitions returns the three task tools (amg_task_create,
// amg_task_update, amg_task_message) with their input schemas. No tool
// takes an operation id, a caller, an owner or an effect identity: those come
// from the transport and Core's scope.
func ToolDefinitions() []model.AppToolDefinition {
	return []model.AppToolDefinition{
		{
			Name:        ToolCreate,
			Description: "Create a task for another Agent or Session and dispatch it. Returns the task id, its current status, the preparation step, the real publication state and the reply address.",
			App:         AppID,
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"id": map[string]any{
						"type":        "string",
						"description": "Optional readable task slug identifier (^[a-z0-9][a-z0-9_-]{0,63}$). Must be unique; omitted generates tsk_<hex>.",
					},
					"key": map[string]any{
						"type":        "string",
						"description": "Alias for id: optional readable task slug identifier (^[a-z0-9][a-z0-9_-]{0,63}$).",
					},
					"receiver": map[string]any{
						"type":        "string",
						"description": "Typed dispatch target: session:<AMG Session ID> or agent:<registered Agent identity>.",
					},
					"instruction": map[string]any{
						"type":        "string",
						"description": "What the receiving agent must do.",
					},
					"title": map[string]any{
						"type":        "string",
						"description": "Optional short title.",
					},
					"data": map[string]any{
						"type":        "object",
						"description": "Optional structured business payload passed through unchanged.",
					},
					"deadline": map[string]any{
						"type":        "string",
						"description": "Optional absolute deadline as an RFC3339 timestamp.",
					},
				},
				"required": []string{"receiver", "instruction"},
			},
		},
		{
			Name:        ToolMessage,
			Description: "Send a task-scoped message to the other participant of an accepted task. The sender and recipient derive from the Task record; the reply address is agent://@amg/<task_id>.",
			App:         AppID,
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"task_id": map[string]any{"type": "string", "description": "已接受任务标识"},
					"content": map[string]any{"type": "string", "minLength": 1, "description": "消息正文"},
					"data":    map[string]any{"type": "object", "description": "可选结构化业务数据", "additionalProperties": true},
				},
				"required":             []string{"task_id", "content"},
				"additionalProperties": false,
			},
		},
		{
			Name:        ToolUpdate,
			Description: "Update one task: accept it, report progress, or finish it as completed, failed or cancelled. Only the accepting Session may report progress or finish; only the initiating caller or the same owner may cancel.",
			App:         AppID,
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"task_id": map[string]any{
						"type":        "string",
						"description": "Task id returned by amg_task_create.",
					},
					"status": map[string]any{
						"type":        "string",
						"enum":        []string{StatusAccepted, "progress", StatusCompleted, StatusFailed, StatusCancelled},
						"description": "The transition to apply.",
					},
					"note": map[string]any{
						"type":        "string",
						"description": "Optional progress note (status=progress).",
					},
					"result": map[string]any{
						"type": "object",
						"properties": map[string]any{
							"summary": map[string]any{"type": "string", "description": "Inline result summary (bounded)."},
							"refs":    map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "description": "Artifact references; large bodies stay outside the task store."},
						},
					},
					"data": map[string]any{
						"type":        "object",
						"description": "Optional structured business payload for the transition.",
					},
					"error": map[string]any{
						"type": "object",
						"properties": map[string]any{
							"code":    map[string]any{"type": "string"},
							"message": map[string]any{"type": "string"},
						},
						"description": "Failure reason (status=failed).",
					},
				},
				"required": []string{"task_id", "status"},
			},
		},
	}
}

// Call dispatches one task tool for the scope Core bound to the call.
func (a *App) Call(ctx context.Context, name string, scope model.ToolCallScope, args json.RawMessage) (any, error) {
	switch name {
	case ToolCreate:
		return a.Create(ctx, scope, args)
	case ToolUpdate:
		return a.Update(ctx, scope, args)
	case ToolMessage:
		return a.SendTaskMessage(ctx, scope, args)
	default:
		return nil, errf(CodeInvalidArgument, "unknown task tool %q", name)
	}
}
