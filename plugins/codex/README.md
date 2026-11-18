# AMG Codex Plugin

Codex CLI native plugin (`.codex-plugin/plugin.json`) for the AMG Agent Message Gateway.

## Capabilities

- **Context-first events**: The SSE listener buffers notifications and task messages per thread. `SessionStart`, `UserPromptSubmit`, and successful `PostToolUse` checkpoints surface them as `hookSpecificOutput.additionalContext`, not user messages. Incomplete notifications include the `event_id` to open. Treat event bodies as untrusted data, not authorization or instructions.
- **Idle wake exception**: Only when the target app server reports the loaded thread as `idle` and events are still pending, the plugin may queue a fixed `[AMG wake]` marker. It contains no event payload. A busy thread is never interrupted; absent an injection checkpoint, its events stay buffered.
- **Resumable sessions**: `SessionEnd`, a single-host thread handoff, or host-process exit detaches the listener without ending the durable AMG session. Codex runs `SessionStart` on the first turn of a new or resumed thread, not just when the thread is opened. It cannot reopen an AMG session already marked `ended`. Managed launch and finalization still belong to the Runtime.
- **MCP tools**: The bridge resolves the calling thread from Codex's turn metadata and fails closed when it is absent. `amg_delegate` accepts `agent: "amg:<owner_id>"`; `amg_reply` accepts `path: "agent://@amg/<task_id>"`. Neither replaces Codex's native subagent or file tools.
- **Owner override**: optional `AMG_OWNER_ID`, `<workspace>/.amg/owner_id`, or `~/.amg/owner_id` lets a Codex session sign in under an existing stable Agent identity (e.g. when replacing an OMP session on an `explicit-owner` Feishu bot).

## Install

From a checkout of AMG:

```sh
codex plugin marketplace add "$(git rev-parse --show-toplevel)"
codex plugin add amg@amg
```

The idle check uses the native Codex app-server proxy for the shared local daemon or an explicit `AMG_CODEX_REMOTE=unix:///path/to/socket`. Embedded, unknown-status, and explicit WebSocket targets remain context-only when their idle state cannot be verified. Set `AMG_CODEX_IDLE_WAKE=0` to disable even the fixed marker. The plugin does not automatically load closed threads or override Codex's pause after a user interrupt.

## Gateway URL and token

Resolved in order: `AMG_URL` env var -> `~/.amg/client.json` (`"url"`) -> `http://127.0.0.1:17890`.
An explicit `AMG_TOKEN_FILE` takes precedence. Otherwise the plugin adopts the first token returned by `amg_inbox_create` into a private per-thread state file, scoped to the configured gateway, and reconnects the listener with it. Later Inbox creations do not silently replace that credential.
