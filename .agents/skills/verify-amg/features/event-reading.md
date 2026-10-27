# Progressive event reading

People inspect summaries and details without changing an Agent's unread state. An Agent opens an event to read its payload and mark it seen.

## Sub-features

- `pad-view` displays the receiver, Inbox tile, unread badge and event summary. After the FAC-23 cutover the seeded direct message arrives at the receiver's Inbox default address (`session.<id>`); the removed Agent 消息 App is only visible as the read-only `historical` archive.
- `human-detail` displays full detail without marking the event seen.
- `agent-open` returns payload, sets seen and clears the event's badge/notification.
- `clear-badges-seen` clearing badges marks selected authorized events `seen=true` and clears unread count, while clearing notifications independently removes notification cards without marking seen or deleting events.
- `projection-paging` returns requested fields with Unicode character pagination.
- `cursor-pagination` `amg_app` with `scope=retained` pages through retained original events using `next_cursor` without auto-injecting missed notifications.
- `alternate-entry` opens details from both application rows and notification cards when notifications exist.
## How to get to it (user POV)

Choose 订阅, Verify receiver, Agent 消息, then the message row. Notification-enabled events also open from the Pad notification centre, reached with `[data-pull]`. Agents call `amg_app` and `amg_open` through CLI, HTTP, MCP or a Harness extension.

## Driving it with browser and verify.py

Preconditions:

- Complete Launch, Doctor and seed in SKILL.md for run `skill-proof`.
- Read `fixture.json` for the event ID; use the instance URL for the browser.

- Capture the initial page and ARIA snapshot. Click `[data-view="sess"]`, `[data-sess="verify-receiver"]`, then `[data-open-app="inbox"]`. Wait for `[data-open-event]` and verify the exact seeded message and unread badge 1.
- Click `[data-open-event="<fixture event_id>"]` using the real ID. Capture detail.png and its ARIA snapshot. Require the content `verify-amg message 渐进披露`.
- Run `$H check --run skill-proof --expect-seen no`. It requires receiver unread 1, sender unread 0, and `seen=false` after the human viewed detail.
- Run `$H open --run skill-proof`. This uses the real CLI `amg_open`, then checks independent detail/badge/notification queries. Require `seen=true` and receiver unread 0.
- Reload the browser, return to Verify receiver and Inbox, and capture after.png. The event remains in history and its unread badge is gone.
- For notification-card entry, first create a notification-enabled address subscription as described in subscriptions.md, for example `$H subscribe --run skill-proof --session verify-receiver --app inbox --channel 'session.verify-receiver' --enable-notify yes`. Click `[data-pull]`, observe the current notification card's `[data-open-event]` handle, open it, and assert `seen=false` until Agent `amg_open`.
- For clear targets verification, invoke `$H clear --run skill-proof --session verify-receiver --target badges` to verify that clearing badges marks authorized events `seen=true` and drops the badge count to 0 while leaving notifications intact. Separately invoke `$H clear --run skill-proof --session verify-receiver --target notifications` to verify notifications are removed without marking unread events seen.
- For payload paging and retained cursor pagination, run `go run ./scripts/smoke.go --gateway-bin ./bin/amg --repo . --evidence-dir .amg/logs/verify-amg/event-paging --runtime-plugin examples/plugins/tern_runtime --runtime-harness omp --runtime-id tern-local`. Require `open.projection_and_character_paging`, `detail.readonly_versus_amg_open`, `clear.targets_separated` and `inbox.history_cursor_pages_with_key` to pass.

## Gotchas

The detail GET used by the UI is read-only. Do not substitute CLI `amg_open` for the human click when proving that invariant. Opening does not delete the historical event. Browser state refreshes through SSE and may rebuild DOM handles. Seeded direct messages are silent, so there is no notification card until a notify-enabled fixture is created. Browser proof covers the shared web interface, not native WKWebView or menu lifecycle.
