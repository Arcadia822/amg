# Owner Mail Hold

Persistent-owner sessions buffer undelivered or interrupted wake frames in `owner_mail_holds` and replay them in strict FIFO order when a replacement session of the same `owner_id` attaches, while preserving no-replay for same-session reconnects unless drained explicitly.

## Sub-features

- `capture-paths` holds `notification` and `task_message` frames whenever a persistent owner (`owner_id != ""`) cannot receive them live:
  1. `endpoint_offline_or_ended` when `notifyWaiters` finds no active attached endpoint;
  2. `no_active_owner_session` (with empty `source_session_id`) when an unclaimed owner-bound concrete resource event arrives with no active owner session;
  3. `session_ended` for buffered frames flushed when `EndSessionOwnership` runs;
  4. `endpoint_detached` for buffered frames flushed on `DetachEndpoint`;
  5. `group:<group_id>` when a `@handle` / `@all` doorbell targets an offline `owner_id` member in a `persistent` group.
- `ttl-cap-dedup` enforces `DefaultMailHoldTTL = 15m` (deterministic TTL aging on write, list, and drain), `DefaultMailHoldMaxPerOwner = 100` (oldest rows evicted first by `held_at ASC, rowid ASC` to `status=evicted`), and active-hold deduplication per `(owner_id, event_id, frame_kind)` while `status='held'`.
- `replacement-replay` runs automatically on `AttachEndpointOwnership` with `replacementOnly=true`: non-expired held rows replay in strict `held_at ASC, rowid ASC` FIFO order onto a replacement session of the same `owner_id` (and any row with empty `source_session_id`), skipping rows whose `event_id`/`delivery_event_ids` are already `wake_delivered` for that owner, and inserting `event_states(notify=1, wake_delivered=0)` so the SSE delivery boundary sets `wake_delivered=1`. Rows whose `source_session_id == session_id` are skipped so same-session reconnect keeps its no-replay guarantee.
- `manual-drain` (`POST /api/v1/sessions/{id}/mail-holds/drain`) drains with `replacementOnly=false`, so a session can explicitly request its own held frames while its SSE stream is attached. If `{id}` has no attached live endpoint (`pushEndpoint` returns false), `/drain` leaves holds intact and returns `{"drained":0}`.
- `management-read` (`GET /api/v1/owners/{owner_id}/mail-holds[?all=1|true]`) returns `{"holds": [...]}` ordered cleanly; default lists `status='held'` only, while `all=1` or `all=true` includes `delivered`, `expired`, and `evicted` records.

## How to get to it (user POV)

There are no new Agent tools or Web UI forms for Mail Hold. Operators and verification harnesses inspect holds via `GET /api/v1/owners/{owner_id}/mail-holds[?all=1]` and manually replay on an attached session via `POST /api/v1/sessions/{id}/mail-holds/drain` over the trusted-network API.

## Driving it with verify.py

Preconditions: an owned run (`launch`, `doctor`).

1. **Seed owner and offline session.** Register persistent owner (`amg agent set owner-hold`) and session `hold-s1` with `owner_id: "owner-hold"`. Create a notify-enabled subscription (for example on `github`) on `hold-s1` and leave its endpoint detached.
2. **Capture held notifications.** Publish two matching events to `POST /api/v1/events`. Query `GET /api/v1/owners/owner-hold/mail-holds`: require 2 `status="held"` records in FIFO `[ev1, ev2]` order with `source_session_id="hold-s1"` and `reason="endpoint_offline_or_ended"`.
3. **Preserve same-session no-replay.** Attach `hold-s1` briefly to `GET /api/v1/sessions/hold-s1/endpoint` (`X-AMG-Session-ID: hold-s1`, `X-AMG-Endpoint-Claim`): require zero `event: notification` frames auto-replayed.
4. **Auto-drain onto replacement session.** Register replacement session `hold-s2` (`owner_id: "owner-hold"`) and attach `GET /api/v1/sessions/hold-s2/endpoint`. Require `[ev1, ev2]` to replay in strict FIFO order on `hold-s2`'s SSE stream. Re-query `GET /api/v1/owners/owner-hold/mail-holds` (`holds: []`) and `?all=1` (`status="delivered"`, `delivered_session_id="hold-s2"`).
5. **Explicit manual drain vs detached no-op & 400 refusals.** End `hold-s2`, hold one new event for an offline session `hold2-s1`, attach `hold2-s1`'s SSE stream (confirming no auto-replay), then call `POST /api/v1/sessions/hold2-s1/mail-holds/drain` while its SSE stream is still open: require `{"drained":1}` and arrival on the stream (calling `/drain` while detached returns `{"drained":0}`). Call `POST /api/v1/sessions/no-such-sess/mail-holds/drain` with `--expect-status 400` and require HTTP 400.
6. **Cleanup.** Close SSE connections and run `$H cleanup --run <run>`.

## Gotchas

Mail Hold never changes retained history rules or Inbox token/profile authorization: replayed frames only deliver wake signals on an authorized session, and reading event bodies still enforces audience and `amg_open` semantics. Calling `/drain` on a session whose SSE stream is already disconnected returns `{"drained":0}` without error and keeps the hold `"held"`. Unknown sessions, non-session subscriber IDs, and ended sessions fail `/drain` with HTTP 400.
