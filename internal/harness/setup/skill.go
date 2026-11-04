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

## Failure

If the gateway is unreachable or the session is not registered, say so plainly. Never invent message content, a session ID, or a successful send.
`
}
