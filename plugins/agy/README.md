# AMG Antigravity Plugin

Native Antigravity (`agy`) plugin (`plugins/agy/plugin.json`) for the AMG Agent Message Gateway.

## Capabilities

- **Session registration & resume**: `SessionStart` (for new conversations) and `PreInvocation` (for resumed conversations via `agy --conversation <id>` and later turns) verify `GET /api/v1/hello` (`protocol: "1"`), register or resume the session (`harness: "agy"`), and attach a per-conversation SSE endpoint listener.
- **Context-first live events**: The background SSE listener answers 15s endpoint heartbeat challenges, deduplicates `notification`, `task_message`, and `control` frames into a per-conversation buffer, and injects `<amg-live-events>` via `PreInvocation` (`injectSteps`) and `Stop` (`decision: "continue"`).
- **Replyable notifications**: Hook context includes `app_id`, `event_id`, and the full summary body for short messages. The agent can reply to that event directly. Missing or truncated bodies include an `amg_open` reference.
- **Unread hints & active subscriptions**: `SessionStart` and normal turns (`PreInvocation` at `invocationNum == 0`) include `<amg-active-subscriptions>` and FAC-16 throttled unread counts (60s check interval, 120s freshness, 600s display throttle).
- **Idle delivery**: When the host exposes its Language Server endpoint, the watcher can wake an idle conversation through `agentapi`. For standalone `agy`, an opt-in `Stop` hook waits briefly for incoming notifications before a turn ends and continues immediately when one arrives. After that wait expires, events remain buffered for the next turn or `amg_wait`.
- **Gateway MCP tools**: `mcp_config.json` exposes the gateway's full dynamic catalog from `GET /api/v1/tool-schemas` under server `amg_gateway` (plus `amg_delegate` and `amg_reply` aliases), scoped per call strictly from `_meta["antigravity.google/conversation_id"]` (failing closed when absent). Six daily tools (`amg_apps`, `amg_app`, `amg_open`, `amg_send`, `amg_notifications`, `amg_clear`) are eager-loaded; all others remain lazy-loaded via `call_mcp_tool`.

## Install & Validate

From a checkout of AMG:

```sh
agy plugin validate --strict ./plugins/agy
agy plugin install ./plugins/agy
```

For workspace-only loading, copy or place the directory at `.agents/plugins/amg/` in the target workspace.


## Runtime Environment Variables

| Variable | Required | Meaning |
| :--- | :--- | :--- |
| `AMG_URL` | No | Gateway base URL. Overrides `AMG_CLIENT_CONFIG` (`~/.amg/client.json`) and default `http://127.0.0.1:17890`. |
| `AMG_CLIENT_CONFIG` | No | Client config JSON path (defaults to `~/.amg/client.json`). |
| `AMG_TOKEN_FILE` | No | Explicit Inbox receiver bearer credential file; takes precedence over any in-session adopted credential. |
| `AMG_OWNER_ID` / `AMG_AGENT_ID` | No | Optional stable owner ID override (falls back to `<workspace>/.amg/owner_id`, then `~/.amg/owner_id`). |
| `AMG_STATE_DIR` | No | Overrides plugin state root (defaults to `$PLUGIN_DATA/state` when installed, else `~/.amg/agy-plugin-state`). |
| `AMG_TRIGGER_ID` | No | Set by AMG Runtime launches; the plugin yields session registration to the Runtime. |
| `AMG_RUNTIME_ID` | No | Optional Runtime target recorded in `launch_settings.runtime` when present. |
| `AMG_DEBUG_LOG_FILE` | No | Optional JSONL file for receiver diagnostics (never writes credentials or event payloads). |
| `AMG_AGY_IDLE_WAKE` | No | Set to `0` to disable native idle wake. |
| `AMG_AGY_STOP_WAIT_SECONDS` | No | Standalone CLI wait before ending a normal turn, from `0` (default) to `25` seconds. |
| `AMG_AGY_WAKE_COMMAND` | No | Absolute path to a trusted host executable. Called without a shell with conversation ID, host PID, and a fixed wake message. Status `0` means submitted, `75` means definitely deferred, and other statuses or a timeout leave the submission uncertain and prevent a duplicate for that batch. The host checks whether its current composer can accept a user message. |

## Lifecycle

| Hook / Component | Behavior |
| :--- | :--- |
| `SessionStart` | Runs hello handshake, registers `harness="agy"`, starts SSE watcher, records `hint.json`, refreshes `<amg-active-subscriptions>`, and injects startup status + buffered events. |
| `PreInvocation` | At `invocationNum == 0`, handles resumed sessions (`agy --conversation`), keeps watcher alive, emits FAC-16 unread hints, `<amg-active-subscriptions>`, and `<amg-live-events>`. At `invocationNum > 0`, drains `<amg-live-events>` with zero network calls. |
| `Stop` | On `NO_TOOL_CALL` with `fullyIdle: true` and `executionNum < 3`, continues the loop with buffered `<amg-live-events>` if non-empty; otherwise allows stop cleanly without ending the durable AMG session. |
| `mcp_config.json` | Runs `amg_agy.py mcp`, caches `/api/v1/tool-schemas` via `ETag` + gzip, adopts first `amg_inbox_create` token privately (`0600`), and forwards raw tool payloads with `X-AMG-Session-ID` and `Idempotency-Key`. |

## Testing

```sh
python3 -B -m unittest discover -s plugins/agy/tests -v
/usr/bin/python3 -B -m unittest discover -s plugins/agy/tests -v
```
