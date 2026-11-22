# Subscriptions and notifications

An Agent creates one subscription per interest through `amg_subscribe`. An `in-session` subscription belongs to the calling session (ordinary rows are deleted when its session ends; App-created `session_scoped` rows remain as `cancelled`); a `new-session` subscription belongs to the caller's stable Agent identity, outlives the creating session, and starts a fresh session per matching event. `enable-notify` controls notifications/wakes only, never whether a `new-session` launches.

## Sub-features

- `in-session` belongs to the calling session, may carry `channel` and `behaviors`, refuses `new-session-setup` and `launch-budget`, and on explicit `EndSession` deletes ordinary (`session_scoped=0`) rows while retaining App-created `session_scoped=1` worker rows as `status=cancelled` with `terminated_at`.
- `new-session` belongs to the caller's stable Agent identity, snapshots the resolved `runtime`/`harness`/`workspace`/`instruction`/`args` plus `launch-budget` and `delivery-policy` at creation, outlives creator end, and never creates twice for one `(event_id, subscription_id)`.
- `enable-notify` follows the App's declaration when omitted or `null`, and an explicit `false` stays off: Inbox, Unrecognized, GitHub, Linear, and Task declare `false` (silent red dots/badges only), while Timer declares `true`.
- `filter` strictly validates and matches `eq`, `in`, `exists`, `gte`, `lte`, and `prefix` with typed values, all ANDed; allowed operators per field come from the live schema (`Exact` JSON number comparison).
- `once` (default false) terminates the subscription (`status=consumed`, `terminal_event_id`, `terminated_at`) when the first matching event is admitted, in both modes, including silent-badge matches; terminal rows cannot be revived by editing.
- `deadline` is an RFC3339 instant that must be in the future on creation; the row converges to `expired` with `expired_at == deadline` and rejects events with `received_at >= deadline`. Replaying an existing row's ID whose stored deadline already passed is allowed (configuration reload).
- `launch-budget` (`new-session` only) defaults to 10 launches per fixed 1h clock-aligned tumbling window; explicit `0`, `null`, unknown keys, or non-positive window are refused everywhere; budget charges inside dispatch, refunds only on provably unsent Runtime refusals, and survives cancellation/re-creation.
- `discover` lists what the caller can manage (`amg_subscriptions`): its own `in-session` rows plus all `new-session` rows of its stable Agent identity.
- `cancel` (`amg_unsubscribe`) refuses unknown, already-terminated, and ended-caller IDs without terminating already-started sessions; `in-session` rows can be cancelled only by the creating session, `new-session` rows by any session of the same `owner_id`.
- `isolation` separates read and clear state per receiver: `clear badges` marks selected authorized events `seen=true` and clears unread counts; `clear notifications` removes notification cards independently without marking seen or deleting events.
- `inbox-reception` requires a named Inbox's bearer token **and** its exact `(owner_id, harness, canonical workspace)` profile tuple; `legacy_unbound` binds on first valid complete-profile subscription, never on read alone.
- `runtime-target` validates `new-session-setup.runtime` and `harness` against the live registered Runtime directory, even for local execution.
- `concrete-app-owner` binds opted-in concrete `AppResource` instances explicitly to an existing `kind=agent` via `PUT/DELETE /api/v1/apps/{app}/resources/{id}/owner` (refusing conflicting owners or session-header requests) and requires `resource_id` on bound-App subscriptions.
- `owner-inbox-and-audience` automatically delivers unclaimed owner-bound concrete resource events (`inboxWake=true`, `notify=1`) to the owner's longest-registered live-leased active session (else newest unended session `<= received_at`) even without an explicit subscription rule, falling back to `owner_mail_holds` (`reason=no_active_owner_session`) when no active owner session exists. See [Mail Hold](mail-hold.md). Same-session reconnect never auto-replays its own holds (`replacementOnly=true`), whereas a replacement session of the same `owner_id` auto-drains FIFO holds on endpoint attach (unless manually drained via `POST /api/v1/sessions/{id}/mail-holds/drain` while SSE is attached).
- `worker-scope` gives App-created `session_scoped` resource/channel subscriptions precedence over owner rules so replies stay isolated to that worker until cancelled or ended.
- `delivery-window` merges matching events of one subscription revision per UTC-epoch tumbling window into one aggregate wake/trigger (`window-seconds` `0..86400`).
- `delivery-dnd` evaluates the half-open IANA wall-clock interval (`start`..`end`, `start == end` and `Local` refused) at the window due instant and blocks without backfilling.
- `delivery-visibility` exposes read-only `delivery` (`id`, `state`, `window_ends_at`, `event_count`, `blocked_reason`) on `/api/v1/subscriptions?owner_id=...` and triggers (`status=failed`).
- `host-delivery-and-context` removes `amg_wait` from OMP (`extensions/omp/index.ts`) and Pi (`extensions/pi/index.ts`) tool lists (retained on CLI/MCP/`agy`); OMP sends `{triggerTurn:true}` when idle (bypassing post-Esc suppression) and `{deliverAs:"aside",triggerTurn:true}` when busy, Pi sends `followUp`, and both OMP and Pi gate live notifications through `TurnEndHoldGate` (`extensions/shared/turn_hold.ts`). For turn context, OMP/Pi project up to 4 active/unexpired `in-session` rows via `extensions/shared/hints.ts` (80 cp/line, 640 cp/block, `match="all"`, exact JSON numbers, `state="unavailable"` on gateway error), while `plugins/agy` and `plugins/codex` emit their own 60s-cached JSON-line `<amg-active-subscriptions>` block (up to 8 entries / 360 chars each / 1500 total, no `match="all"` or `state="unavailable"`).

## How to get to it (user POV)

Agents call `amg_subscribe`, `amg_subscriptions`, `amg_unsubscribe`, `amg_notifications`, `amg_clear` (plus `amg_wait` on CLI/MCP/AGY). Operators maintain durable rows with `amg subscription put ID --json`, `amg subscription delete ID`, or `serve --config`, and bind resource owners on `/api/v1/apps/{app}/resources/{id}/owner`. People open `.rail [data-view="sess"]`, choose a subscriber, and open `[data-sheet-toggle="rules"]` (`aside.sheet .srules`) or `[data-pull]` read-only.

## Driving it with verify.py and browser

Preconditions:

- Complete `launch`, `doctor`, and `seed` for a unique run name (`skill-proof`).
- Inspect live `/api/v1/tool-schemas` before changing recipes: `amg_subscribe` accepts 12 parameters (`app`, `resource_id`, `mode`, `filters`, `enable-notify`, `once`, `deadline`, `new-session-setup`, `launch-budget`, `delivery-policy`, `channel`, `behaviors`). Pass `resource_id` explicitly via `$H cli -- tool amg_subscribe --json …` for bound concrete Apps. `channel` and `behaviors` are `in-session` only; `new-session-setup.args` is rejected.

Steps:

1. **In-session & App-declared default notify:**
   - `$H subscribe --run skill-proof --session verify-receiver --app inbox --channel 'inbox.<inbox id>' --token-file .amg/logs/verify-amg/skill-proof/inbox.token --enable-notify no` -> read `subscription.json` (`mode=in-session`, `enable-notify=false`).
   - Prove omitted-field `default_notify=true` on Timer via `./bin/amg tool amg_subscribe --url "$URL" --session verify-receiver --json '{"app":"timer"}'` (do not use `$H subscribe` here since the helper always passes an explicit boolean) and require `enable-notify: true`.
2. **Discover & cancel:** `$H subscriptions --run skill-proof --session verify-receiver --owner <agent_id>` and `$H unsubscribe --run skill-proof --session verify-receiver --id <sub_id>` -> require `status=cancelled` with `terminated_at`.
3. **Strict refusals (HTTP 400):** `POST /api/v1/subscriptions` with past `deadline`, `"once":null`, `launch-budget: {"limit":0}`, `dnd` with `start == end`, and `mode: "new-session"` on `inbox` or `unrecognized`.
4. **Typed filters (`eq`, `prefix`, `gte`), `once=true`, and `deadline` expiry:** Subscribe `github` with `once: true` and typed filters -> publish 2 matching events -> require `status="consumed"` with `terminal_event_id` set to the first event and second event skipped. Separately subscribe with a 2s future `deadline`, wait ~3s, and require `status="expired"` with `expired_at == deadline`.
5. **New-session & Delivery Policy:** Register an Agent owner (`amg agent set`), then exercise `amg_subscribe` with `mode="new-session"` and registered `runtime`/`harness`, `$H subscribe-new-session`, and `delivery-policy` (`window-seconds` + `dnd`) refusals/visibility.
6. **Mail Hold vs same-session reconnect:** See [Mail Hold](mail-hold.md) to verify offline hold capture, same-session SSE no-replay, replacement-session FIFO auto-drain, and explicit `/drain`.
7. **Browser & Extension context checks:** On `verify-receiver`, open `[data-sheet-toggle="rules"]` (`aside.sheet .srules .srule`) and verify `0` editable inputs, then open `[data-pull]` for public notification cards (see Inbox gap in [Event reading](event-reading.md)). Run `bun test extensions/shared/hints.ts` / `bun test extensions/shared/turn_hold.test.ts extensions/omp/lifecycle.test.ts` to verify `<amg-active-subscriptions>`, `TurnEndHoldGate`, and idle/busy wake behavior.
8. **Smoke groups:** Run `go run ./scripts/smoke.go` (for unified wiring/lifecycle checks) and `go run ./scripts/deliverysmoke --gateway-bin ./bin/amg --repo . --evidence-dir .amg/logs/delivery-smoke` (for windowed/DND/budget delivery checks; note `subscription.cancel_does_not_stop_started_session` has a known assertion mismatch expecting cancelled rows to vanish rather than carry `status=cancelled`).

## Gotchas

`enable-notify` does not decide whether a session launches; `mode` does. Creating an Agent or session never creates Inbox rules. Same-session SSE reconnect still never auto-injects missed notifications (`replacementOnly=true`), while replacement sessions of the same `owner_id` auto-drain non-expired Mail Hold frames in FIFO order. Both `$H clear` and `$H check` must use concrete scopes/run isolation once extra fixtures are added.
