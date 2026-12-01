# AMG Antigravity Plugin

Native Antigravity (`agy`) plugin (`plugins/agy/plugin.json`) for the AMG Agent Message Gateway.

## Capabilities

- **Session registration & resume**: `SessionStart` (for new conversations) and `PreInvocation` (for resumed conversations via `agy --conversation <id>` and later turns) verify `GET /api/v1/hello` (`protocol: "1"`), register or resume the session (`harness: "agy"`), and attach a per-conversation SSE endpoint listener.
- **Context-first live events**. The background SSE listener answers endpoint heartbeat challenges and deduplicates `notification`, `task_message`, and `control` frames into a per-conversation buffer. `PreInvocation` and `Stop` inject those events as `<amg-live-events>`.
- **Replyable notifications**. Live context includes the event ID, app ID, and the summary. A short notification can provide enough context for an authorized reply without an `amg_open` call.
- **Stable name takeover**. A new session can immediately claim a name held by an agy session. The gateway closes the old session's SSE connection and cancels its active in-session subscriptions.
- **Unread hints & active subscriptions**: `SessionStart` and normal turns (`PreInvocation` at `invocationNum == 0`) include `<amg-active-subscriptions>` and FAC-16 throttled unread counts (60s check interval, 120s freshness, 600s display throttle).
- **Optional idle wake**: When `AMG_AGY_IDLE_WAKE != "0"`, the watcher keeps `idle_waker` active and resolves Antigravity Language Server credentials (`ANTIGRAVITY_LS_ADDRESS` and `ANTIGRAVITY_CSRF_TOKEN`, or an absolute `AMG_AGY_WAKE_COMMAND`) dynamically from its own environment, per-session synced state (`ls-credential.json`), or live enclosing `agy` host cache (`host-ls-<host_pid>.json`), all written with `0600` permissions by `SessionStart`, `PreInvocation`, `Stop`, `mcp`, or `amg_agy.py sync-ls`. When LS credentials are available, it probes `POST /product.v1.ConversationService/GetConversation` (falling back to `/jetski.product.v1.ConversationService/GetConversation` on `404`/`501`) and sends a fixed payload-free `[AMG wake]` marker via `agentapi send-message` when `runState == "RUN_STATE_IDLE"`. Structured, secret-free diagnostic status lines are written to `watch.log`. Standalone sessions without LS credentials keep events buffered until the next turn (or `amg_wait`).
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
| `AMG_AGY_IDLE_WAKE` | No | Set to `0` to disable optional LS idle wake markers even when LS credentials are present. |
| `AMG_AGY_STOP_WAIT_SECONDS` | No | Wait for live events before the initial `Stop` hook finishes an idle turn. Use an integer from `0` (default) to `25` seconds. |

## Lifecycle

| Hook / Component | Behavior |
| :--- | :--- |
| `SessionStart` | Runs hello handshake, registers `harness="agy"`, starts SSE watcher, records `hint.json`, refreshes `<amg-active-subscriptions>`, and injects startup status + buffered events. |
| `PreInvocation` | At `invocationNum == 0`, handles resumed sessions (`agy --conversation`), keeps watcher alive, emits FAC-16 unread hints, `<amg-active-subscriptions>`, and `<amg-live-events>`. At `invocationNum > 0`, drains `<amg-live-events>` with zero network calls. |
| `Stop` | On `NO_TOOL_CALL` with `fullyIdle: true` and `executionNum < 3`, continues the loop with buffered `<amg-live-events>`. With the wait enabled, the first `Stop` of a turn can also continue when events arrive during the wait. |
| `mcp_config.json` | Runs `amg_agy.py mcp`, caches `/api/v1/tool-schemas` via `ETag` + gzip, adopts first `amg_inbox_create` token privately (`0600`), and forwards raw tool payloads with `X-AMG-Session-ID` and `Idempotency-Key`. |

## Testing

```sh
python3 -B -m unittest discover -s plugins/agy/tests -v
/usr/bin/python3 -B -m unittest discover -s plugins/agy/tests -v
```
