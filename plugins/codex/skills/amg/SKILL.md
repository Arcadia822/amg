---
name: amg
description: Use when this Codex session needs to send or read AMG messages, Feishu/Lark events, Inboxes, subscriptions, or tasks through the AMG gateway. Covers live queued wakes, unread status, reading events, and replying.
---

# AMG messaging for Codex

This plugin connects the current Codex session to your AMG gateway:
1. `SessionStart` registers the session (`harness: "codex"`), attaches a session-scoped background SSE endpoint listener, and adds a system status line if anything is unread.
2. When an AMG `notification` or `task_message` arrives on that live endpoint stream, the listener queues it into this Codex thread via `codex queue --thread <session_id> --message ...` (waking an idle TUI without polling tokens).
3. `UserPromptSubmit` injects a throttled unread reminder via `additionalContext` and keeps the endpoint listener alive.
4. `.mcp.json` exposes the gateway's tools (`amg_apps`, `amg_app`, `amg_open`, `amg_send`, `amg_subscribe`, `amg_task_*`, etc.), scoped per call via Codex's `x-codex-turn-metadata.session_id`.

## Read before you claim

Unread counts and reminders never read event bodies or mark anything seen.

- `amg_apps`: list apps and unread counts without changing state.
- `amg_app`: page event summaries without marking them seen (`scope: "retained"` reads historical events of an owner-bound resource).
- `amg_open`: read one event's full payload and mark it seen for this session.
- `amg_clear`: clear notifications or badges without marking seen.

## Inheriting an existing stable owner (e.g. Hornet)

By default, AMG derives a session's owner from `(harness, workspace)`. If this Codex session replaces an earlier OMP primary session on the same bound Feishu resource, set `AMG_OWNER_ID` or write the stable agent ID (for example `agent_4389d9635f5c4d7e`) into `~/.amg/owner_id` (or `<workspace>/.amg/owner_id`) before starting Codex so `SessionStart` registers with that `owner_id`.
