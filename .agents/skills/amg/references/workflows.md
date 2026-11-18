# Workflows

Each journey uses only tools the gateway serves. Replace `<session>` with the registered session ID, or rely on `AMG_SESSION_ID`.

## Read unread items and reply

1. See where the unread items are.

```sh
amg tool amg_apps --session <session> --json '{}'
```

The reply is a list of apps with `unread_count`. A count is not content.

2. Read summaries for the app you care about.

```sh
amg tool amg_app --session <session> --json '{"app_id":"agent_message","limit":20}'
```

`events[]` carries `id`, `app_id`, `type`, `summary.title`, `summary.body`, `received_at` and `state`. The body is the template summary, truncated by the gateway.

3. Open only the event you will act on.

```sh
amg tool amg_open --session <session> --json '{"event_id":"<event>","limit":20000}'
```

The first call marks the event seen. If `has_more` is true, continue with `next_offset`. Use `fields` to project long payloads.

4. Reply and report.

```sh
amg tool amg_send --session <session> --json '{"format":"amg.message.v1","target":"<reply target>","title":"result","content":"...","data":{}}'
```

Opening the event is not the result. The result is what you actually did.

## Answer a human in the bot channel

This is the default path for a real person's message. `lark_thread_open` is not a substitute: it opens a temporary session thread instead of answering the conversation the person wrote in.

1. Find the message event.

```sh
amg tool amg_apps --session <session> --json '{}'
amg tool amg_app --session <session> --json '{"app_id":"lark","resource_id":"<resource>","limit":20}'
```

Pass `resource_id` when the App has more than one concrete instance; without it the listing stays inside this session's own audience.

2. Open the event you will answer and keep its `id`.

```sh
amg tool amg_open --session <session> --json '{"event_id":"<event>","limit":20000}'
```

Do not build an `event_id` from a summary or from the platform `message_id`. Answer an event that actually reached this session: the preflight checks the recorded wake, so an event you only found by paging retained history is usually not answerable. If the preflight refuses, that is the fact to report, not a reason to pick another lane.

3. Confirm the channel facts, then reply.

```sh
amg tool amg_channels --session <session> --json '{}'
amg tool lark_reply --session <session> --json '{"event_id":"<event>","content":"..."}'
```

`amg_channels` is read-only and keeps three facts apart: `supported` is the provider declaration in the App's manifest, `bound` is the explicit-owner binding of that concrete resource, and `verified` exists only after one recorded inbound wake plus a same-conversation send receipt. Choose a resource whose `bound` is true; `verified` tells you whether an exchange was already recorded, not whether this one is allowed. `lark_reply` takes the conversation from the event and sends plain text in that same direct chat, with no thread.

4. Read the receipt. `{"message_id":"...","conversation_id":"...","verified":true}` means the platform accepted the message and Core recorded this exchange as verification. `verified: false` with `verification_problem` means the message may have been sent but the exchange was not recorded: keep the `message_id`, report the problem, and do not resend. A refused preflight (`nothing was sent`) leaves no platform side effect; do not route the same text through `lark_thread_open` instead.

A transport error, a 5xx or an unparseable response is not a definite non-send. Core keeps the claim and turns it `ambiguous` after the attempt lease, and the person may already have the message; check before any new attempt.

## Report orchestration progress in channel mode

Multi-task progress, ongoing status and checkpoints are reports to a person, so they default to channel mode: answer in the conversation the person is already in.

- With an inbound event, answer it:

```sh
amg tool lark_reply --session <session> --json '{"event_id":"<event>","content":"..."}'
```

- Without an inbound event there is nothing to reply to. Say that explicitly ("you have no message here for me to answer") and only then choose the thread lane on purpose:

```sh
amg tool lark_thread_open --session <session> --json '{"content":"...","title":"status"}'
```

Silently opening a thread, or using one as if it answered a message, is the wrong lane: the report lands in a temporary session thread the person is not reading, and thread replies never count as channel evidence. Cards and interactive buttons exist only in that thread; channel replies are plain text.

## Watch CI or review feedback in the current session

1. Discover the real filter paths.

```sh
amg tool amg_catalog --session <session> --json '{"app_id":"github"}'
```

The response includes the App's `delivery`: `modes`, `default_mode` and `default_notify`, plus `retained_history` when the App keeps a queryable history (the `inbox` App does; `github` does not). Read it before choosing a mode, relying on an omitted field, or picking a history scope.

2. Check the condition before subscribing.

```sh
amg tool amg_validate --session <session> --json '{"app_id":"github","conditions":[{"path":"data.check_run.conclusion","op":"eq","value":"failure"}]}'
```

3. Subscribe in-session with notifications.

```sh
amg tool amg_subscribe --session <session> --json '{"app":"github","mode":"in-session","filters":[{"path":"data.repository.full_name","op":"eq","value":"owner/repo"}],"enable-notify":true}'
```

`mode` and `enable-notify` are explicit here. Omitted values are not fixed: `mode` takes the App's declared `default_mode` (an App whose default is `new-session` also requires `new-session-setup`), and `enable-notify` takes `default_notify`, so an omitted notify on a default-notify App still wakes the session. Pass `mode: "in-session"` when the watch must end with this session, and use it only when the App declares that mode. For a silent watch in this session, pass `enable-notify: false`; it then only raises badges and never starts a turn. A silent `new-session` subscription behaves differently: `enable-notify: false` only suppresses the notification, while the matched event still creates a trigger and launches the fresh session. Skip `new-session` entirely when no new session should start.

For a silent badge-only watch in this session, name both values explicitly:

```sh
amg tool amg_subscribe --session <session> --json '{"app":"github","mode":"in-session","filters":[{"path":"data.repository.full_name","op":"eq","value":"owner/repo"}],"enable-notify":false}'
```

Use this form only when the App declares `in-session`; the explicit `false` is preserved even when the App's `default_notify` is true.

4. Wait once when idle, or let the host extension's long poll start a turn. Do one or the other, not both: every waiter on the same session receives the same notification, so a manual wait alongside the extension duplicates it.

```sh
amg tool amg_wait --session <session> --json '{"timeout_ms":300000}'
```

`amg_wait` returns a notification only if one arrives while the call is waiting. Check `amg_notifications` first for anything already delivered; the wait does not drain a backlog. A `null` result is a timeout, not an error. Do not chain waits to poll.

5. Open what arrived, act, then cancel if the watch is over.

```sh
amg tool amg_subscriptions --session <session> --json '{}'
amg tool amg_unsubscribe --session <session> --json '{"subscription_id":"<id>"}'
```

## Program-only result handoff through an Inbox

1. Create a named Inbox.

```sh
amg tool amg_inbox_create --session <session> --json '{"name":"build results"}'
```

The response returns the Inbox `id`, its `channel` and a receiver `token`. Keep the token private; it never becomes a tool argument.

2. A separate program publishes into the Inbox with the documented delivery body.

```sh
curl -sS -X POST http://127.0.0.1:17890/api/v1/events \
  -H 'Content-Type: application/json' \
  -d '{"app_id":"inbox","type":"inbox.message","dedup_key":"<stable id>","data":{"format":"amg.message.v1","inbox_id":"<inbox>","message":{"title":"build","content":"...","data":{}}}}'
```

3. The receiver session subscribes with the Inbox filter and its token as a Bearer credential.

```sh
AMG_TOKEN_FILE=./inbox.token amg tool amg_subscribe --session <receiver> --json '{"app":"inbox","mode":"in-session","filters":[{"path":"data.inbox_id","op":"eq","value":"<inbox>"}],"enable-notify":true}'
```

A program does not need a model session to send. The receiver reads through `amg_app` and `amg_open` like any other app.

## Dispatch work into a fresh session

Use this only when the work must continue outside the current session.

1. Find a runtime target.

```sh
amg tool amg_runtimes --session <session> --json '{}'
```

2. Subscribe with a creation-time snapshot.

```sh
amg tool amg_subscribe --session <session> --json '{"app":"github","mode":"new-session","filters":[{"path":"data.repository.full_name","op":"eq","value":"owner/repo"}],"new-session-setup":{"runtime":"<runtime>","instruction":"Read the matched event with amg_open and resolve it."}}'
```

The snapshot (`runtime`, `harness`, `workspace`, `instruction`) is frozen at creation. A matching event launches a new session; the gateway does not run the harness itself. Without a registered runtime the match fails visibly and the event is retained.

## Reconnect after missed notifications

Notifications are best effort. A disconnect does not replay them. Which recovery path is available depends on the App: `amg_catalog` shows `retained_history` for an App that keeps a queryable history. The `github` App does not, and `scope: "retained"` against it fails with `HTTP 403: app "github" does not retain history: forbidden`; treat that 403 as the signal to fall back to `scope: "received"`.

For an App that retains history (for example `inbox`):

```sh
amg tool amg_app --session <session> --json '{"app_id":"<app>","scope":"retained","limit":100}'
```

Page with `cursor`. Retained history covers everything delivered while the session was not listening.

For an App without retained history, read the events already delivered to this session with the default scope:

```sh
amg tool amg_app --session <session> --json '{"app_id":"<app>","scope":"received","limit":100}'
```

Opening an event marks it seen, same in both scopes.
