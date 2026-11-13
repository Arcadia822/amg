# AMG Codex Plugin

Codex CLI native plugin (`.codex-plugin/plugin.json`) for the AMG Agent Message Gateway.

## Capabilities

- **Context / `system-reminder` injection**: `SessionStart` and `UserPromptSubmit` emit `hookSpecificOutput.additionalContext` with gateway status and throttled unread counts (10-minute throttle, 60-second background check, 120-second freshness).
- **Push wake via `codex queue`**: `SessionStart` launches a session-scoped background listener attached to `GET /api/v1/sessions/{id}/endpoint`, answers `heartbeat` challenges every 15s, and queues incoming `notification` and `task_message` frames into the Codex thread using `codex queue --thread <session_id> --message ...`. When the parent `codex` process exits, it ends session ownership via `POST /api/v1/sessions/{id}/end`.
- **MCP tools**: `.mcp.json` runs the stdio MCP bridge (`amg_codex.py mcp`), resolving the calling session from Codex's `_meta["x-codex-turn-metadata"]["session_id"]` and failing closed when absent.
- **Owner override**: optional `AMG_OWNER_ID`, `<workspace>/.amg/owner_id`, or `~/.amg/owner_id` lets a Codex session sign in under an existing stable Agent identity (e.g. when replacing an OMP session on an `explicit-owner` Feishu bot).

## Install

```sh
codex plugin marketplace add /Users/arcadia/Documents/amg
codex plugin add amg@amg
```

## Gateway URL and token

Resolved in order: `AMG_URL` env var -> `~/.amg/client.json` (`"url"`) -> `http://127.0.0.1:17890`.
Optional bearer token file: `AMG_TOKEN_FILE`.
