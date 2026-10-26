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
