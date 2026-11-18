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

- ` + "`amg_send`" + ` takes ` + "`format`" + `, ` + "`target`" + `, ` + "`title`" + `, ` + "`content`" + `, and ` + "`data`" + `. Sender identity comes from the registered session, never an argument.
- ` + "`amg_subscribe`" + ` defaults to the App's declared mode. Pass ` + "`mode`" + ` and ` + "`enable-notify`" + ` explicitly when the lifecycle matters.
- Opening or clearing an event is not proof that the business task completed. Report the actual result.

## Human channel

- A bot channel answers a real person. Read ` + "`amg_channels`" + ` before choosing a lane: ` + "`supported`" + ` is the provider declaration, each resource's ` + "`bound`" + ` is an explicit-owner binding, and ` + "`verified`" + ` exists only after one recorded inbound wake plus a same-conversation send receipt. A bound resource is not a verified channel.
- Answer an inbound human message with that App's channel reply tool, never a thread tool: for the lark App it is ` + "`lark_reply`" + ` with ` + "`event_id`" + ` and ` + "`content`" + `. The answer lands in the same conversation the person wrote in.
- A thread tool such as ` + "`lark_thread_open`" + ` opens this session's temporary work lane in the owner's direct chat. It is not the human-facing main channel: orchestration progress, ongoing reports and checkpoints default to channel mode, and a thread reply does not answer the message.
- Cards and interactive buttons exist only in that thread lane. A channel reply is plain text; never claim a card or a button arrives in channel mode.
- A refused preflight sends nothing and leaves no platform side effect. Do not open a thread to route the same text around the refusal. An unknown result (transport error, 5xx, unreadable response) is not a definite non-send, so do not resend blindly.

## Failure

If the gateway is unreachable or the session is not registered, say so plainly. Never invent message content, a session ID, or a successful send.
`
}
