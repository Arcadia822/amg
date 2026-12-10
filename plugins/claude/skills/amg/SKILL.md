---
name: amg
description: Use when this session needs to send or read AMG messages, Inboxes, subscriptions, or notifications through the AMG gateway. Covers finding unread items, reading them, sending a message, and subscribing to events.
---

# AMG messaging

This plugin registers the current session with an AMG gateway and exposes the gateway's own tools over MCP. The tool list is not defined here: it is whatever `GET /api/v1/tool-schemas` publishes, so `amg_apps`, `amg_app`, `amg_open`, `amg_send`, `amg_subscribe`, `amg_wait`, `amg_inbox_create`, `amg_inbox_list`, `amg_timer_set`, `amg_timer_list`, `amg_timer_cancel`, `amg_agent_claim` and the rest are available exactly as the gateway defines them.

## Read before you claim

Unread state is passive. The session start line and the throttled turn hints report counts only; they never read a message body and never mark anything seen. Reading the actual content is always an explicit tool call.

- `amg_apps` lists apps and unread counts without changing state.
- `amg_app` pages event summaries without marking them seen.
- `amg_open` reads one event's detail and marks that event seen for this session.
- `amg_clear` clears notifications or badges; it does not delete events and does not mark them seen.

## Send a message

`amg_send` takes `format`, `target`, `title`, `content` (required for Inbox and `render_mode: "text"`, optional when `card_spec` or `card` is provided), `data`, plus optional channel extensions (`mode`: `send`/`reply`/`update`, `message_id`, `reply_to_event_id`, `reply_in_thread`, `render_mode`, `card_spec`, `card`) for outbound-capable App resources such as `feishu_<resource_id>`. On Feishu (`feishu_*`), card mode (default) requires the single canonical `card_spec` (1-line header only without subtitle/tags: `title`, `template`, `status` (`active`/`done`/`blocked`/`error`), `revision`, `resolved`, `summary`, Epic-grouped `epics[]` with color/icon/optional `%` and no progress bar, `other_tasks` for stray tasks with no `%`/progress bar, `body`, `blockers` only when blocked — omit when none and never emit "阻塞 · 无", focused singular `handoff` at most 1 per card and never mixed with `epics`/`other_tasks` using concise Chinese `label`/`button_label` and callback-only `opt.id`, single-line collapsed-by-default `tasks[]` via `tasks_expanded`) or a valid Schema 2.0 `card` object — flat Markdown card fallback is disabled. Omit internal IDs (`tsk*`/`evt_*`/`tmr_*`/`sub_*`/`om_*`/`tern-*`) and machine/runtime names; use `render_mode: "text"` only for a brief one-line plain-text ack, and `mode: "update"` with `message_id` + `card_spec`/`card` to patch interactive cards in place. Non-Feishu targets (`inbox.<id>`) are unaffected. The sender identity comes from the registered session, never from an argument.

## Subscribe

`amg_subscribe` creates an `in-session` subscription by default; it ends with this session. Pass `mode: "new-session"` only when a matching event should launch a fresh session. `enable-notify` controls notifications only — unread badges are always recorded. `amg_wait` is the pull path for notifications.

## Session takeover & owner-scoped discovery

- `amg_agent_claim` claims or takes over a stable Agent `name`. By default (`migrate_subscriptions: true`), active `in-session` subscriptions from the replaced session (`lark`, `inbox.*`, `timer.sub.*`, etc.) are automatically migrated to the claiming session with duplicate elimination; pass `migrate_subscriptions: false` to cancel them instead.
- `amg_resource_bind` claims an unbound concrete App resource (`app_id`, `resource_id`, such as a newly configured Feishu bot `feishu_*`) for this session's `owner_id` (idempotent when already bound to the same owner; refuses with `403` if bound to another owner). For CLI management, use `amg resource bind/unbind/owner`.
- `amg_timer_list` (`status`: `"active"` default or `"all"`) lists timers owned by this session or its stable owner across session rotations.
- `amg_inbox_list` (`status`: `"active"` default or `"all"`) lists named Inboxes owned by this session or its stable owner without exposing receiver tokens.

## When the gateway is unreachable

Hooks stay quiet and the session keeps working. Report the gateway state plainly instead of inventing message content.
