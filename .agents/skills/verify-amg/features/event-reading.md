# Progressive event reading

People inspect summaries and details without changing an Agent's unread state. An Agent opens an event to read its payload and mark it seen.

## Sub-features

- `pad-view` displays the receiver, App tiles, unread badge and event summary. After FAC-52 the seed creates a profile-bound named Inbox for `verify-receiver`, so reading it requires the token **and** the exact `(owner_id, harness, canonical workspace)` tuple; registration creates no default-address rule, and the removed Agent 消息 App is only visible as the read-only `historical` archive.
- `human-detail` displays full detail without marking the event seen (`GET /api/v1/subscribers/{id}/events/{event}` calls `Core.Detail(..., markSeen=false)`).
- `agent-open` returns `event_id`, `state`, `behavior_results`, `content`, `offset`, `total_chars`, `has_more`, and optional `next_offset` (`limit` is input-only), commits `seen=true`, and clears the event's badge and notification.
- `clear-badges-seen` clearing badges (`amg_clear --target badges`) marks selected authorized events `seen=true` and clears unread count without removing notifications or firing source read receipts, while clearing notifications (`--target notifications`) removes notification cards independently without marking seen or deleting events.
- `projection-paging` returns requested dot-separated JSON `fields` (preserving large integers via `UseNumber()`) with Unicode rune character pagination (`offset`, `limit` 1..20000).
- `cursor-pagination` `amg_app` with `scope=retained` pages ascending through retained original events using an opaque `next_cursor` without auto-injecting missed notifications; expired cursors outside the retained window fail with HTTP `410 Gone` (`ErrHistoryGap`), and optional `resource_id` filters concrete App resources.
- `alternate-entry` opens details from both App rows (`[data-open-app]`) and notification cards (`[data-pull]` -> `.ncard[data-open-event]`) when notifications exist.
- `source-read-receipt` optionally reports a committed Agent read to the source App. Lark renders human source messages (`message.mention`, `message.received`, `thread.reply` with `sender_type=user`) as `OneSecond` on receipt and `CheckMark` after `amg_open` (removing only its own `OneSecond`); human detail queries, notification delivery, badge clearing, bot messages, `card.action`, and `PassiveNoReaction` customer-group bindings do not invoke or acquire human receipts.

## How to get to it (user POV)

Choose 订阅 (`.rail [data-view="sess"]`), select a subscriber (`[data-sess]`), then open an App tile (`[data-open-app="<app>"]`) or the notification center (`[data-pull]`). The removed Agent 消息 App has no live surface and appears only as `historical`. Overview / Needs You is a separate read-only projection ([Overview](overview.md)), not part of event reading. Agents call `amg_app`, `amg_open`, `amg_notifications`, and `amg_clear` through CLI, HTTP, MCP, or a Harness extension.

## Driving it with browser and verify.py

Preconditions:

- Complete Launch, Doctor and seed in SKILL.md for run `skill-proof`.
- Read `fixture.json` for `event_id` and `inbox_id`; use `instance.json`'s `url` for the browser.
- To prove public-App `human-detail` and `alternate-entry` in the browser alongside the named Inbox product gap below, also create a notify-enabled `unrecognized` subscription plus one fired `timer` event before opening the browser (for example `$H subscribe --run skill-proof --session verify-receiver --app unrecognized --enable-notify yes`, `POST /webhook` JSON `{"probe":"ui-check"}`, and `$H cli --run skill-proof -- tool amg_timer_set --session verify-receiver --json '{"in":"2s","note":"ui probe"}'`).

Steps:

1. Open `url` in an owned browser tab and click `.rail [data-view="sess"]` (always qualify `.rail` when navigating from `Connect`), then `[data-sess="verify-receiver"]`.
2. Record whether `[data-open-app="inbox"]` is present: it is expected absent while the shared UI product gap below exists (`readWithReceiver` omits `X-AMG-Session-ID`). Also click `[data-pull]` (`readNotifications` likewise omits `X-AMG-Session-ID`) and record whether the Inbox notification card is absent while public Apps (`unrecognized`, `timer`) appear.
3. On those public Apps (`[data-open-app="timer"]` -> `[data-open-event]` and `[data-pull]` -> `unrecognized` `.ncard[data-open-event]`), verify full detail displays without marking the event `seen=true`, and save `timer-detail.png` plus ARIA snapshots.
4. Run `$H check --run skill-proof --expect-seen no` (asserts receiver Inbox unread 1, sender Inbox unread 0, and `seen=false`), then `$H open --run skill-proof` (calls real CLI `amg_open`), then `$H check --run skill-proof --expect-seen yes` (asserts `seen=true`, receiver Inbox unread 0, notification removed). Also verify browser-viewed `timer` and `unrecognized` events stayed `seen=false`.
5. For separated clear targets, use **two** distinct received events (for example two staged `unrecognized` deliveries `EVT1` and `EVT2` under the notify-enabled subscription above):
   - `$H clear --run skill-proof --session verify-receiver --target badges --app unrecognized --id "$EVT1"` -> read `clear-badges.json` and require `detail_before_seen=false`, `detail_after_seen=true`, badge count 0, and `EVT1` still present in `notifications_after`.
   - `$H clear --run skill-proof --session verify-receiver --target notifications --app unrecognized --id "$EVT2"` -> read `clear-notifications.json` and require `detail_before_seen=false`, `detail_after_seen=false`, `EVT2` gone from `notifications_after`, and `EVT2` still readable via `GET /api/v1/subscribers/verify-receiver/events/$EVT2`.
   (Note: `verify.py` falls back to `fixture.json`'s `event_id` only for unfiltered Inbox clears on `verify-receiver`.)
6. For payload projection, Unicode character paging, clear separation, and retained cursor pagination, run:
   ```sh
   go run ./scripts/smoke.go --gateway-bin ./bin/amg --repo . --evidence-dir .amg/logs/verify-amg/event-paging \
     --scenario session.register,subscription.setup,detail.readonly,clear.targets,inbox.protected_app
   ```
   `session.register` and `subscription.setup` are required prerequisites because `detail.readonly` and `clear.targets` depend on the seeded sessions and notify-enabled GitHub subscription. Require `open.projection_and_character_paging`, `detail.readonly_versus_amg_open`, `clear.targets_separated`, and `inbox.history_cursor_pages_with_key` to pass.

## Lark source receipts

Use an owned test message and an exclusive test bot when proving fresh long-connection delivery. Do not open a second consumer on a user's active bot: Feishu can distribute its events between consumers. Replaying an existing source message can verify platform permissions and Reaction conversion without opening a websocket; report that narrower scope explicitly.

1. Observe the human source message after successful AMG admission. Query `lark-cli im reactions list --as bot --message-id <message_id> --page-all`; require this App's `OneSecond`, identified by `operator_type=app` and its exact App ID (`PassiveNoReaction` customer groups do not emit `OneSecond`).
2. Query the event's ordinary detail and receive its notification. Require `seen=false` and the same platform marker.
3. Call the real `amg_open` tool, then independently query Core detail and platform reactions. Require committed `seen=true`, this App's `CheckMark`, and removal of only its own `OneSecond`. Keep other operators' reactions.
4. Repeat the open and replay the incoming message: the marker remains read. Also exercise the fast-read ordering where the read callback precedes the receive record.
5. At the external platform boundary, refuse Reaction writes and verify `amg_open` still succeeds with committed `seen`; after restoring the platform, pending writes converge. A bot's own messages and card callbacks acquire no human receipt.

The channels module's `TestAgentOpenChangesOnlyTheSourceMessagesReceipt` drives the real gateway, stdio plugin and official SDK against the fake platform. The focused Lark receipt tests cover monotonicity and recovery; Core's `TestReadReceiptFailureDoesNotRollBackCommittedRead` proves callback error isolation. Keep separate evidence for these tests and real platform writes: message/event IDs, source App identity, before/after Reaction queries and actual verification scope. No platform or deployed-gateway claim follows from a fake-platform pass.

## Gotchas

- **Known product gap (verified live 2026-11-23):** The shared web page cannot currently display or open a profile-bound named Inbox in either the desk tiles or notification center: `readWithReceiver` and `readNotifications` in `web/app.js` send the resource token without `X-AMG-Session-ID`, while a bound Inbox requires both the token and the exact `(owner_id, harness, canonical workspace)` tuple (`resolveReadGrants` omits unauthorized Apps silently). Record Inbox `pad-view`, Inbox `human-detail`, and Inbox `alternate-entry` as failed on this product gap with source evidence rather than papering over it with CLI `amg_open`.
- **Source tool-description mismatch (not asserted in `amg doctor`):** `internal/api/tools.go:81` still describes `amg_clear` as `"分别清除通知或红点，不删除事件，不标已看。"`, whereas `Service.Clear` with `target=badges` actually commits `seen=1`.
- The UI detail GET is read-only; opening never deletes events, and SSE refreshes may rebuild DOM nodes.

## Private audience (FAC-52)

Task messages (`task.assigned`, transitions, `task.message`) and session-scoped resource channels carry `audience_mode=explicit_sessions` with immutable `event_audience` rows. Bound named Inboxes carry `audience_mode=profile` with the bound profile digest. Owner-bound concrete App resources (such as Lark bot channels) carry `audience_mode=owner`. Retained listing (`amg_app` `scope=retained`, optional `resource_id`, `410 Gone` on expired cursor), detail read, unread counts, notifications, clears, and endpoint push all enforce the same audience; an unauthorized `amg_open` creates no `event_states` row.
