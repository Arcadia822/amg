package setup

import "strings"

// amgSkill is the small, self-loading behavior contract AMG installs beside a
// harness entry. It is deliberately shorter than the full repository skill: the
// served tool catalog remains authoritative, and this file only teaches the
// normal read/wait/send loop. The harness discovers the file through its own
// skill mechanism, so setup never rewrites a global AGENTS.md or CLAUDE.md.
func amgSkill(name string) string {
	name = strings.TrimSpace(name)
	if name == "" {
		name = "amg-runtime"
	}
	return `---
name: ` + name + `
description: Use when this session has AMG tools or needs to read, send, subscribe to, or wait for AMG messages and inbox items.
---

# AMG runtime behavior

The gateway's own tool catalog is authoritative. Discover it with ` + "`amg_apps`" + `; do not assume a tool is absent because this skill does not name it.

## Read

- ` + "`amg_apps`" + ` lists apps and unread counts without changing state.
- ` + "`amg_app`" + ` pages event summaries for one app and never marks them seen.
- ` + "`amg_open`" + ` reads one event and marks that event seen for this session. Read only events you will act on.
- A badge, notification, or summary is not the message body. Read the body explicitly.

## Wait

- Do not poll ` + "`amg_apps`" + ` or ` + "`amg_app`" + ` in a loop.
- With the AMG extension installed, there is nothing to call: it does not register ` + "`amg_wait`" + `. A notification starts an idle turn, and a session that is still working receives it at its next step boundary (the OMP extension also ends a blocking ` + "`wait`" + `). Keep working or let the turn end.
- Without the extension (CLI or MCP only), one bounded ` + "`amg_wait`" + ` is the pull path. Missed notifications are not replayed.

## Send and subscribe

- ` + "`amg_send`" + ` takes ` + "`format`" + `, ` + "`target`" + `, ` + "`title`" + `, ` + "`content`" + ` (required for Inbox and ` + "`render_mode: \"text\"`" + `, optional when ` + "`card_spec`" + ` or ` + "`card`" + ` is supplied), and ` + "`data`" + `, plus optional channel extensions ` + "`mode`" + ` (` + "`send`" + ` / ` + "`reply`" + ` / ` + "`update`" + `), ` + "`message_id`" + `, ` + "`reply_to_event_id`" + `, ` + "`reply_in_thread`" + `, ` + "`render_mode`" + ` (` + "`card`" + ` / ` + "`text`" + `), ` + "`card_spec`" + `, and ` + "`card`" + `. Sender identity comes from the registered session, never an argument.
- ` + "`amg_subscribe`" + ` defaults to the App's declared mode. Pass ` + "`mode`" + ` and ` + "`enable-notify`" + ` explicitly when the lifecycle matters.
- ` + "`amg_agent_claim`" + ` claims or takes over a stable Agent ` + "`name`" + ` and automatically migrates active ` + "`in-session`" + ` subscriptions from the replaced session by default (` + "`migrate_subscriptions: false`" + ` cancels them instead). Use ` + "`amg_timer_list`" + ` and ` + "`amg_inbox_list`" + ` to inspect owner-scoped timers and named Inboxes (without leaking tokens) across session rotations.
- Opening or clearing an event is not proof that the business task completed. Report the actual result.

## Human channel

- A bot channel answers a real person. Read ` + "`amg_channels`" + ` before choosing a lane: ` + "`supported`" + ` is the provider declaration, each resource's ` + "`bound`" + ` is an explicit-owner binding, and ` + "`verified`" + ` exists only after one recorded inbound wake plus a same-conversation send receipt. A bound resource is not a verified channel.
- If ` + "`amg_channels`" + ` reports an unbound concrete resource (` + "`bound: false`" + `), the active session can claim it for its own ` + "`owner_id`" + ` using ` + "`amg_resource_bind`" + ` (after ` + "`amg_agent_claim`" + ` if a named Agent identity is desired); resources already bound to a different owner are refused without hijacking.
- For the ` + "`lark`" + ` App, prefer ` + "`amg_send`" + ` targeting the owner-bound ` + "`feishu_<resource_id>`" + ` resource: omit ` + "`mode`" + ` (or set ` + "`mode: \"send\"`" + `) for proactive messages to the bound owner's direct chat, pass ` + "`mode: \"reply\"`" + ` and ` + "`reply_to_event_id`" + ` (plus optional ` + "`reply_in_thread`" + `) to answer an inbound message in the same conversation and record ` + "`verified`" + `, or pass ` + "`mode: \"update\"`" + ` and ` + "`message_id`" + ` with ` + "`card_spec`" + ` (or Schema 2.0 ` + "`card`" + `) to update an interactive card in place via PATCH (for example locking resolved buttons). Card mode (default or ` + "`render_mode: \"card\"`" + `) **requires** the single canonical ` + "`card_spec`" + ` (1-line header only without subtitle/tags: ` + "`title`" + `, ` + "`template`" + `, ` + "`status`" + ` (` + "`active`" + `/` + "`done`" + `/` + "`blocked`" + `/` + "`error`" + `), ` + "`revision`" + `, ` + "`resolved`" + `, ` + "`summary`" + `, Epic-grouped ` + "`epics[]`" + ` with color/icon/optional ` + "`%`" + ` and no progress bar, ` + "`other_tasks`" + ` for stray tasks with no ` + "`%`" + ` or progress bar, ` + "`body`" + `, ` + "`blockers`" + ` only when blocked — omit when none and never emit "阻塞 · 无", focused singular ` + "`handoff`" + ` at most 1 per card and never mixed with ` + "`epics`" + `/` + "`other_tasks`" + ` using concise Chinese ` + "`label`" + `/` + "`button_label`" + ` and callback-only ` + "`opt.id`" + `, single-line collapsed-by-default ` + "`tasks[]`" + ` via ` + "`tasks_expanded`" + `) or a valid Schema 2.0 ` + "`card`" + ` object — flat Markdown card fallback is disabled. Omit internal IDs (` + "`tsk*`" + `/` + "`evt_*`" + `/` + "`tmr_*`" + `/` + "`sub_*`" + `/` + "`om_*`" + `/` + "`tern-*`" + `) and machine/runtime names; use ` + "`render_mode: \"text\"`" + ` only for a brief one-line plain-text ack in ` + "`send`" + `/` + "`reply`" + `. Non-Feishu targets (` + "`inbox.*`" + `) are unaffected. ` + "`lark_reply`" + ` remains available as a backward-compatible plain-text reply alias.
- A thread tool such as ` + "`lark_thread_open`" + ` opens this session's temporary work lane in the owner's direct chat. It is not the human-facing main channel: orchestration progress, ongoing reports and checkpoints default to channel mode via ` + "`amg_send`" + `, and a thread reply does not answer the message.
- A refused preflight sends nothing and leaves no platform side effect. Do not open a thread to route the same text around the refusal. An unknown result (transport error, 5xx, unreadable response) is not a definite non-send, so do not resend blindly.

## Failure

If the gateway is unreachable or the session is not registered, say so plainly. Never invent message content, a session ID, or a successful send.
`
}
