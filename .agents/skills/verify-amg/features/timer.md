# Timer scheduling

A session (or its stable owner) schedules one timer and receives a `timer.fired` event when an occurrence comes due. Timer (`app_id: "timer"`, `plugin_id: "builtin"`, unprotected, no retained history) is backed by Core's durable SQLite scheduler (`app_schedules`) and CAS document `timers` (`amg.timer.store.v1`).

## Sub-features

- `set` (`amg_timer_set`) accepts exactly one of `at` (>= 1s future), `in` (>= 1s), `every` (>= 1s), or `cron` (`1..256` chars, `additionalProperties: false`), plus optional `note` (<= 4096 B), valid JSON `data` (<= 64 KiB), and `target` (`session` default -> `in-session`, or `agent` -> `new-session` resolved at **set** time).
- `set-result` commits `status: "preparing"` -> creates subscription `timer.sub.<timer id>` -> arms `app_schedules` and commits `status: "armed"`, returning `status`, `prepare_step`, `subscription_id`, `next_fire_at`, and `timer_id`.
- `cancel` (`amg_timer_cancel`) verifies same-session or same-`owner_id` access (`timer_not_found` otherwise), tombstones the schedule, commits `status: "cancelled"`, writes no op record, and returns `subscription_retained: true` whenever `Prepare.SubscriptionID != ""` (only timers still in `preparing` + `prepare_step == "created"` omit it; timers that failed later in `arm`, such as bad cron or schedule-cap errors, still return `subscription_retained: true`). Already-claimed occurrences still publish once.
- `dedup` applies to `set` only: replays with identical `(tool, session_id, operation_id)` and key-sorted JSON return the cached armed receipt even after firing or cancellation; differing bodies fail `timer_conflict`. Repeating `cancel` converges on `cancelled`.
- `delivery` declares `default_mode: in-session`, `default_notify: true` (the only builtin App notifying by default). `target: "session"` creates an in-session subscription; `target: "agent"` creates a `new-session` subscription owned by `OwnerID`.
- `payload` emits `timer.fired` (`data.format: "amg.timer.v1"`, `timer_id`, `kind`, `scheduled_due`, `fired_at`, `late`, optional `note`/`data` preserving JSON numbers via `UseNumber()`, `{}` kept while null/absent `data` omitted).
- `cron` accepts 5 fields, optional leading seconds, `@descriptors`, `CRON_TZ=`, and `>= 1s` gap.
- `restart` collapses overdue occurrences on gateway restart into one `late: true` fire (crash-after-claim republish for recurring timers requires `--operation-id`).
- `limits` enforces 128 timers, 512 ops, and `1 MiB` document size (`timer_store_full` on overflow or oversized `note` / `data`, after pruning terminal records > 30 days old), plus 100 active schedules for owner `"timer"` (`schedule limit reached: owner "timer" already has 100 schedules`).
- `context-visibility` includes `timer.sub.<id>` (while in `in-session` mode, until `amg_unsubscribe` or session end — including after one-shot fire or cancel) in `<amg-active-subscriptions>`: OMP/Pi cap at 4 lines / 640 codepoints with omission footer, whereas AGY/Codex plugins cap at 8 lines / 360 chars per line / 1500 total (`target: "agent"` rows are `new-session` and do not appear in `<amg-active-subscriptions>`).

## How to get to it (user POV)

Agents call `amg_timer_set` and `amg_timer_cancel` and inspect `timer.fired` via `amg_app` (default `received` scope), `GET /api/v1/subscribers/{id}/events/{event}`, `amg_open`, and `amg_notifications`. Because `timer` is an enabled unprotected catalog App, Pad always renders `[data-open-app="timer"]` for subscribers (unread `.badge`, event rows, and `.ncard` appear once a timer fires) and Sources lists `[data-source-page="timer"]` under `三方应用`. No timer-specific UI exists.

## Driving it with verify.py

Preconditions: owned run (`launch`, `doctor`, `seed`).

1. **One-shot fire & exact payload read-back.** Set a short one-shot with `--operation-id timer-op-1` and `data: {"probe":12345678901234567890}`, confirm `status="armed"`, wait for `timer.fired`, locate its event ID via `amg_app` (`app_id: "timer"`, default received scope — note `amg_app` omits `data`), then read `GET /api/v1/subscribers/verify-receiver/events/<id>` (preserving unread state) to verify `data.timer_id`, `kind="at"`, `late=false`, RFC3339Nano timestamps, and literal `12345678901234567890`. Verify `amg_app` with `"scope":"retained"` exits non-zero (`does not retain history`).
2. **App default notification & separate notification clear.** Call `./bin/amg tool amg_subscribe --url "$URL" --session verify-receiver --json '{"app":"timer"}'` (not `$H subscribe`) and confirm `enable-notify: true`. Verify `amg_notifications` contains the fired timer card, then run `$H clear --run <run> --session verify-receiver --target notifications --app timer` and confirm the card is gone while `seen` remains `false` until `amg_open`.
3. **Retry idempotency & conflict.** Replay `--operation-id timer-op-1` with reordered JSON keys -> identical receipt; change `in` under `--operation-id timer-op-1` -> exit 1 `timer_conflict`.
4. **Cancel freezes occurrences & foreign caller refusal.** Set `every: "2s"`, verify a distinct-owner session fails cancel (`timer_not_found`), cancel from `verify-receiver` (`status="cancelled"`, `subscription_retained=true`), repeat cancel cleanly, and assert invalid schedules (`in:"0s"`, two fields, unknown key) fail.
5. **Restart durability (`late=true`).** Set a 2s timer with `--operation-id`, stop the owned gateway while keeping scratch, sleep past due, restart `bin/amg serve --listen 127.0.0.1:0 --data-dir "$DATA" --web-dir web` cleanly, and verify the fired event arrives with `data.late == true`.
6. **Cleanup.** Stop replacement if used and run `$H cleanup --run <run>`.

## Gotchas

`timer` does not retain history (`scope:"retained"` fails). A replayed `set` operation ID after cancellation returns the original armed receipt without re-arming the schedule. `target: "agent"` resolves runtime/harness/workspace at `set` time, not fire time. Timer has no `scripts/smoke.go` group (`scripts/schedsmoke` exercises Core schedules; Go tests stay source evidence alongside live runs).
