---
name: amg
description: Use when a task involves AMG (the Agent Message Gateway), the amg_* tools, a named Inbox, unread messages or review items, event subscriptions, notifications, waiting for an external result, or messaging another agent or session. Covers the read-on-demand workflow, in-session versus new-session subscriptions, waiting without polling, and what delivery does and does not mean.
---

# AMG

AMG delivers external events (CI, reviews, platform webhooks, agent messages, Inboxes) into this session. Badges and notifications are passive: they carry a template summary and an event ID, never the full body, and never mark anything seen. Content is read only by an explicit tool call.

## Start with six tools

| Tool | Use it to | Changes state |
|---|---|---|
| `amg_apps` | list apps and unread counts | no |
| `amg_app` | page event summaries for one app (`scope: received` or `retained`) | no |
| `amg_open` | read one event's detail; marks it seen for this session | yes (seen) |
| `amg_subscribe` | create a subscription for this session or a new one | adds a subscription |
| `amg_wait` | block for the next notification, bounded | no |
| `amg_send` | send a message (`format`, `target`, `title`, `content`, `data`) | publishes an event |

Every other served tool is on demand: `amg_notifications`, `amg_clear`, `amg_subscriptions`, `amg_unsubscribe`, `amg_runtimes`, `amg_catalog`, `amg_validate`, `amg_channels`, and installed app tools such as `amg_inbox_create`. Discover them through the served catalog and call them explicitly. [Tool tiers and contracts](references/tool-tiers.md) has each one.

This skill changes behavior, not exposure: the gateway keeps serving the full catalog and every tool stays callable. The tiers on this page tell you which tools to reach for first; they are not a reduced surface.

The gateway publishes one list at `GET /api/v1/tool-schemas`; stdio `amg mcp` and the HTTP MCP endpoint serve exactly that list. Treat the served catalog as authoritative over this page.

## The normal loop

1. `amg_apps` to see which app has unread items. Run it at the start of a turn that may depend on external events.
2. `amg_app` with that `app_id` to read summaries. Never infer event content from a count.
3. `amg_open` only for events you will act on. It marks that event seen; page long bodies with `fields`, `offset`, `limit`.
4. Act, then reply with `amg_send`.

Opening an event, clearing a badge, or receiving a notification does not mean the business task is done. Report your own result explicitly.

## Waiting without burning turns

- `amg_wait` blocks up to `timeout_ms` (1 to 300000, default 30000) and returns the next notify-enabled notification that arrives while it waits, or `null` on timeout. It does not return a backlog: check `amg_notifications` for anything already delivered before you decide to wait.
- Do not loop `amg_apps` or `amg_app` to poll. Do not chain `amg_wait` calls to fake polling. When the AMG extension is running it already long-polls and starts a turn, so do not call `amg_wait` yourself; every waiter on a session receives the same notification, and two waiters duplicate it.
- An omitted `enable-notify` takes the App's declared `default_notify`; `amg_catalog` shows it inside `delivery` beside `default_mode`. Notifications only control turn wakes and notification cards. A silent subscription (`enable-notify: false`, or an App whose `default_notify` is false) behaves differently by mode:
  - In `in-session` mode, it only raises unread counts. It never wakes the session and never starts a model turn. Check badges when you next run.
  - In `new-session` mode, it still creates a trigger and asks the Runtime to launch a fresh session on matching events; it only suppresses notifications. If you want no new session to launch, do not create a `new-session` subscription.
- Missed notifications are not replayed after a disconnect. Check the App's `retained_history` capability in `amg_catalog`: query retained history with `amg_app(scope: "retained")` when the App retains history, or use default `scope: "received"` to read events already delivered to this session. If `scope: "retained"` returns 403, fall back to `received`.

## Subscribe

- `in-session` belongs to this session and dies with it. Use it for "tell me about this PR, issue or CI while I work", but only when the App declares `in-session` in its `delivery`. An omitted `mode` takes the App's declared `default_mode`, so pass `mode: "in-session"` explicitly when the watch must follow this session.
- `new-session` launches a fresh session from the subscription's creation-time snapshot when an event matches. Use it only when the App declares `new-session` and the work must continue outside this session; it needs `new-session-setup` with a non-empty `instruction`, and `amg_runtimes` shows valid targets.
- `enable-notify` controls notifications only; badges are always recorded. Omitted or `null` takes the App's declared `default_notify`, and an explicit `false` stays off. `channel` and `behaviors` are in-session only.
- Discover filters with `amg_catalog` (app schemas and strict `eq`/`in` fields) and check them with `amg_validate`. There is no second rule language.
- List and cancel with `amg_subscriptions` then `amg_unsubscribe`. Cancelling stops future deliveries; it does not end a running session.

## Send

`amg_send` takes exactly five arguments: `format` (`amg.message.v1`), `target`, `title`, `content`, `data`. Sender identity comes from the session registration. `target` is `session.<id>`, `agent.<owner>`, `inbox.<id>`, or a bare resource ID for a named Inbox; a bare session ID and `channel:<name>` are refused. Do not pass `from`, `app`, `channel`, `dedup_key` or `mentions`; the gateway rejects them.

## Talking to a human: channel mode first

When the other side is a real person in an IM App, the bot channel is the human-facing main lane; a work thread is the exception.

- Choose the lane from facts. `amg_channels` (read-only) reports each App's provider declaration `supported` and, per concrete resource, `bound` and `verified`. Pick a resource already bound to this session's owner. Reading this tool binds nothing, creates no subscription and selects no runtime.
- Answer a human's inbound message with `lark_reply` (`event_id` plus `content`). Core resolves the conversation from that event, so the answer lands in the same direct chat the person wrote in and opens no thread.
- `lark_thread_open` opens or appends this session's temporary thread in the owner's direct chat (thread mode). It is a work lane for the current session, not the human-facing main channel. Orchestration reports (multi-task progress, ongoing status, checkpoints) default to channel mode: answer where the human already is instead of starting a side thread.

Keep the three facts apart; they never merge:

| Fact | Means | Does not mean |
|---|---|---|
| `supported` | the App's manifest declares `bot_channel` with its inbound types, conversation field and direct-chat values | this build can reach a human today |
| `bound` | that one concrete resource is bound to a stable owner through the managed resource entry | the channel was ever exercised |
| `verified` | one recorded exchange: an inbound message really woke this session **and** a send receipt came back for the same conversation | an earlier binding or another owner's history, an outbound-only send, a thread reply, a notification, or a manual retained read |

A binding is not verification. Only an inbound wake plus a same-conversation send receipt is.

Boundary: channel replies are plain text only. Cards, status panels and interactive buttons still go through `lark_thread_open`'s thread card. Never claim that a card or a button arrives in channel mode.

Failure semantics:

- `lark_reply` runs Core's preflight before any platform call: bound resource, an event that really woke this session, and a direct conversation. A refused preflight sends nothing and leaves no platform side effect. Do not answer through `lark_thread_open` to get the same text out; that is a different lane and it does not answer the message.
- An unknown outcome (transport error, 5xx, unparseable response) is not proof that nothing was sent. Do not resend blindly: Core keeps the claim and turns it ambiguous after the attempt lease, and the human may already have the message.
- A receipt with `verified: false` and a `verification_problem` means the send may have happened but the exchange was not recorded. Report the message id and the problem, and do not describe the channel as verified.

## Anti-patterns

| Wrong | Right |
|---|---|
| Spinning on `amg_apps` or `amg_app` to wait | One bounded `amg_wait`, or rely on the extension's long poll |
| Expecting a silent subscription to wake you | Silent in-session means badges only; check when you run. Silent new-session still launches a fresh session |
| Relying on an omitted `mode` or `enable-notify` to pick your lifecycle | Read the App's `delivery` in `amg_catalog`; pass `mode` and `enable-notify` explicitly |
| Treating `amg_open`, a cleared badge, or a delivered notification as task completion | State the business result yourself |
| Assuming missed notifications arrive after reconnect | `amg_app(scope: "retained")` for Apps with `retained_history`, or `received` for others (fallback on 403) |
| Calling tools named by a future milestone (for example Task or completion tools) | Use only tools in the served catalog; report missing ones as unavailable |
| Passing deprecated `amg_send` fields | Only the five documented arguments |
| Answering a real person's direct message with `lark_thread_open` | `lark_reply` with that event's `event_id` answers in the conversation they wrote in |
| Reporting a resource as `verified` because it is `bound` | `verified` needs one recorded inbound wake plus a same-conversation send receipt; a binding alone proves nothing |

## CLI and MCP

```sh
amg tool amg_apps --session "$AMG_SESSION_ID" --json '{}'
amg tool amg_app --session "$AMG_SESSION_ID" --json '{"app_id":"github"}'
amg tool amg_open --session "$AMG_SESSION_ID" --json '{"event_id":"<id>","limit":20000}'
amg tool amg_subscribe --session "$AMG_SESSION_ID" --json '{"app":"github","mode":"in-session","filters":[{"path":"data.repository.full_name","op":"eq","value":"owner/repo"}],"enable-notify":true}'
amg tool amg_wait --session "$AMG_SESSION_ID" --json '{"timeout_ms":300000}'
amg tool amg_send --session "$AMG_SESSION_ID" --json '{"format":"amg.message.v1","target":"inbox.<id>","title":"result","content":"...","data":{}}'
```

## Harness differences

- OMP and pi with the AMG extension: registration, unread hints and notification injection are automatic.
  The extension long-polls `amg_wait` and starts an idle turn. A turn may also start with an
  `<amg-active-subscriptions>` block: up to four bounded lines, newest subscription first, for the
  in-session subscriptions of this session (`app[@channel] on field=value ... -> notify|badge`). Read it as
  the current picture of what this session watches, not as a complete record: a line may carry `(+N)` for
  predicates it did not print, the footer counts rows and behaviors it left out, and
  `full="amg_subscriptions"` points at the authoritative list. The shorthand is display-only; it is never
  a tool argument, an id, or a callable query. For complete ids, filters and delivery policy, call
  `amg_subscriptions`; discover Apps and their declared fields with `amg_catalog`, and read an event's
  content with `amg_open` after its summary.
- Plain stdio or HTTP MCP (Claude Code, Codex, others): pull only. Nothing is pushed. Query with
  `amg_apps`; call `amg_subscriptions` for the current rows. Use `amg_wait` when you choose to block.
- Do not claim a notification path, an injected subscription block, or an automatic model turn that the
  connected host does not provide.

## Deeper references

- [Tool tiers and contracts](references/tool-tiers.md): every served tool, its state effect, and the profile rules.
- [Workflows](references/workflows.md): read and reply, answer a human in the bot channel, orchestration reports, watch CI, program-only handoff, new-session dispatch, reconnect.
- `scripts/catalog_profile.py` prints the live tiered profile and reports drift from this skill.
