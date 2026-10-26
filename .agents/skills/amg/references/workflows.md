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

`events[]` carries `id`, `summary.title`, `summary.body` and `occurred_at`. The body is the template summary, truncated by the gateway.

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

## Watch CI or review feedback in the current session

1. Discover the real filter paths.

```sh
amg tool amg_catalog --session <session> --json '{"app_id":"github"}'
```

2. Check the condition before subscribing.

```sh
amg tool amg_validate --session <session> --json '{"app_id":"github","conditions":[{"path":"data.check_run.conclusion","op":"eq","value":"failure"}]}'
```

3. Subscribe in-session with notifications.

```sh
amg tool amg_subscribe --session <session> --json '{"app":"github","filters":[{"path":"data.repository.full_name","op":"eq","value":"owner/repo"}],"enable-notify":true}'
```

`mode` defaults to `in-session`; the subscription ends with this session. Without `enable-notify` the same subscription is silent and only raises badges.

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
AMG_TOKEN_FILE=./inbox.token amg tool amg_subscribe --session <receiver> --json '{"app":"inbox","filters":[{"path":"data.inbox_id","op":"eq","value":"<inbox>"}],"enable-notify":true}'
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

Notifications are best effort. A disconnect does not replay them.

```sh
amg tool amg_app --session <session> --json '{"app_id":"<app>","scope":"retained","limit":100}'
```

Page with `cursor`. Retained history is the authenticated path for everything delivered while the session was not listening. Opening an event from retained history marks it seen, same as `received`.
