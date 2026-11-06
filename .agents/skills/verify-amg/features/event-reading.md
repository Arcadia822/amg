# Progressive event reading

People inspect summaries and details without changing an Agent's unread state. An Agent opens an event to read its payload and mark it seen.

## Sub-features

- `pad-view` displays the receiver, Inbox tile, unread badge and event summary. After FAC-52 the seed creates a named Inbox for the receiver, so a readable Inbox belongs to one bound profile plus its token; registration no longer creates default-address rules, and the removed Agent 消息 App is only visible as the read-only `historical` archive.
- `human-detail` displays full detail without marking the event seen.
- `agent-open` returns payload, sets seen and clears the event's badge/notification.
- `clear-badges-seen` clearing badges marks selected authorized events `seen=true` and clears unread count, while clearing notifications independently removes notification cards without marking seen or deleting events.
- `projection-paging` returns requested fields with Unicode character pagination.
- `cursor-pagination` `amg_app` with `scope=retained` pages through retained original events using `next_cursor` without auto-injecting missed notifications.
- `alternate-entry` opens details from both application rows and notification cards when notifications exist.
- `source-read-receipt` optionally reports a committed Agent read to the source App. Lark renders human source messages as `OneSecond` on receipt and `CheckMark` after `amg_open`; human detail queries, notification delivery and badge clearing do not invoke the source callback.

## How to get to it (user POV)

Choose 订阅, Verify receiver, then the Inbox tile (`[data-open-app="inbox"]`) and the message row. The removed Agent 消息 App has no live surface: its history is reachable only as the read-only `historical` archive. Notification-enabled events also open from the Pad notification centre, reached with `[data-pull]`. Agents call `amg_app` and `amg_open` through CLI, HTTP, MCP or a Harness extension.

## Driving it with browser and verify.py

Preconditions:

- Complete Launch, Doctor and seed in SKILL.md for run `skill-proof`.
- Read `fixture.json` for the event ID; use the instance URL for the browser.

- Capture the initial page and ARIA snapshot. Click `[data-view="sess"]`, `[data-sess="verify-receiver"]`, then `[data-open-app="inbox"]`. Wait for `[data-open-event]` and verify the exact seeded message and unread badge 1.
- Click `[data-open-event="<fixture event_id>"]` using the real ID. Capture detail.png and its ARIA snapshot. Require the content `verify-amg message 渐进披露`.
- Run `$H check --run skill-proof --expect-seen no`. It requires receiver unread 1, sender unread 0, and `seen=false` after the human viewed detail.
- Run `$H open --run skill-proof`. This uses the real CLI `amg_open`, then checks independent detail/badge/notification queries. Require `seen=true` and receiver unread 0.
- Reload the browser, return to Verify receiver and Inbox, and capture after.png. The event remains in history and its unread badge is gone. If the Inbox tile from step 3 is unavailable for the profile-bound reason above, record this step unexecuted instead of passing it through another entry point.
- For notification-card entry, first create a notification-enabled subscription for the seeded named Inbox as described in subscriptions.md, for example `$H subscribe --run skill-proof --session verify-receiver --app inbox --channel 'inbox.<inbox id>' --token-file .amg/logs/verify-amg/skill-proof/inbox.token --enable-notify yes`. Click `[data-pull]`, observe the current notification card's `[data-open-event]` handle, open it, and assert `seen=false` until Agent `amg_open`.
- For clear targets verification, name the event you are proving. `$H clear --run skill-proof --session verify-receiver --target badges --app unrecognized --id <event id>` records `detail_before_seen` and `detail_after_seen` read from the production detail route for **that** event and session (the helper falls back to the seeded fixture only when the scope is the receiver's own Inbox with no event filter); require `detail_before_seen=false`, `detail_after_seen=true` and badge count 0 while notifications stay intact. Separately invoke the same command with `--target notifications` and require the notification cards gone, `detail_after_seen` unchanged from its recorded before value and the event still readable. `amg_clear` is the only entry point here: reading the same event's detail afterwards is the independent effect check, and without a concrete event id the helper records no seen claim at all.
- For payload paging and retained cursor pagination, run only the groups these checks belong to: `go run ./scripts/smoke.go --gateway-bin ./bin/amg --repo . --evidence-dir .amg/logs/verify-amg/event-paging --scenario detail.readonly,clear.targets,inbox.protected_app`. Without `--scenario` the suite runs every group and adds Runtime/model prerequisites unrelated to this feature. Require `open.projection_and_character_paging`, `detail.readonly_versus_amg_open`, `clear.targets_separated` and `inbox.history_cursor_pages_with_key` to pass. `clear.targets_separated` needs an event with both a badge and a notification (a GitHub-shaped payload the suite stages itself); the silent Inbox seed message has no notification card and cannot satisfy it.

## Lark source receipts

Use an owned test message and an exclusive test bot when proving fresh long-connection delivery. Do not open a second consumer on a user's active bot: Feishu can distribute its events between consumers. Replaying an existing source message can verify platform permissions and Reaction conversion without opening a websocket; report that narrower scope explicitly.

1. Observe the human source message after successful AMG admission. Query `lark-cli im reactions list --as bot --message-id <message_id> --page-all`; require this App's `OneSecond`, identified by `operator_type=app` and its exact App ID.
2. Query the event's ordinary detail and receive its notification. Require `seen=false` and the same platform marker.
3. Call the real `amg_open` tool, then independently query Core detail and platform reactions. Require committed `seen=true`, this App's `CheckMark`, and removal of only its own `OneSecond`. Keep other operators' reactions.
4. Repeat the open and replay the incoming message: the marker remains read. Also exercise the fast-read ordering where the read callback precedes the receive record.
5. At the external platform boundary, refuse Reaction writes and verify `amg_open` still succeeds with committed `seen`; after restoring the platform, pending writes converge. A bot's own messages and card callbacks acquire no human receipt.

The channels module's `TestAgentOpenChangesOnlyTheSourceMessagesReceipt` drives the real gateway, stdio plugin and official SDK against the fake platform. The focused Lark receipt tests cover monotonicity and recovery; Core's `TestReadReceiptFailureDoesNotRollBackCommittedRead` proves callback error isolation. Keep separate evidence for these tests and real platform writes: message/event IDs, source App identity, before/after Reaction queries and actual verification scope. No platform or deployed-gateway claim follows from a fake-platform pass.

## Gotchas

The detail GET used by the UI is read-only. Do not substitute CLI `amg_open` for the human click when proving that invariant. Opening does not delete the historical event. Browser state refreshes through SSE and may rebuild DOM handles. Seeded direct messages are silent, so there is no notification card until a notify-enabled fixture is created. Browser proof covers the shared web interface, not native WKWebView or menu lifecycle.

The shared web page cannot currently read a profile-bound named Inbox: its protected read helpers (`readWithReceiver` in `web/app.js`) send the resource token but no `X-AMG-Session-ID`, while a bound Inbox requires the token **and** the exact `(owner_id, harness, canonical workspace)` tuple, so the read is refused as another profile's Inbox. Its desk tiles come from `/api/v1/subscribers/{id}/apps`, which omits an unauthorized App instead of failing loudly, so selecting Verify receiver shows no Inbox tile and no page error while the same read through the CLI (session header plus token) succeeds. Record `pad-view` and `human-detail` as failed on this product gap with that source evidence; do not paper over it with a CLI `amg_open` and do not weaken the row. The selectors themselves (`[data-view="sess"]`, `[data-sess]`, `[data-open-app]`, `[data-open-event]`, `[data-pull]`) are current and unchanged.


## Private audience (FAC-52)

`task.message` Events carry `audience_mode=explicit_sessions` with immutable `event_audience` rows for the two Task participants. Named Inbox Events carry `audience_mode=profile` with the bound profile digest. Retained listing, detail read, unread count, notifications and endpoint push all enforce the same audience; `amg_open` never creates EventState for an unauthorized reader.
