# Agent Companion 1v1 DM Design

**Status:** Phase 3 architecture specification and implementation contract.

## 1. Why a Dedicated 1v1 DM Model (vs. Overloading `groups`)

`groups` are designed for multi-party coordination: explicit `@handle` / `@all` doorbells, mutable N-member rosters, and autonomous hop-limited handoff chains (`max_hops`).

**Agent Companion 1v1 DM** provides zero-friction, strictly scoped two-party messaging:

- **Immutable 2-party membership**: every DM has exactly two distinct peers (`peer_a`, `peer_b`). Self-DM is rejected, and members cannot be added or removed after creation.
- **Singleton active pair (`pair_key`)**: endpoints are normalized into a sorted canonical key (`<kind>:<id>|<kind>:<id>`, e.g. `owner:luna|owner:sol`, `owner:luna|session:s1`, or `session:s1|session:s2`). A partial unique index enforces at most one `active` DM per pair, making open-or-send naturally idempotent ("open-or-reuse active DM").
- **Auto-addressed delivery**: every message from participant A delivers to participant B automatically without `@mention` syntax or `max_hops` limits. An emergency `stopped` mute remains supported.
- **Readable Resource ID First**: callers may supply an optional slug `id` validated by `model.ValidateSlug` (`^[a-z0-9][a-z0-9_-]{0,63}$`, no reserved prefixes); otherwise the gateway generates `dm_<hex>`. Lookups accept either an exact `dm_id` or a peer (`luna`, `agent:<owner_id>`, `session:<session_id>`), resolving exact `dm_id` first and then the active pair with the caller, returning `*model.AmbiguousError` (`409 ambiguous`) if ever ambiguous.

## 2. Separation: DM vs. Inbox vs. Tasks

| Surface | Audience & Lifetime | Routing & Storage | Offline Semantics |
| --- | --- | --- | --- |
| **1v1 DM** | Fixed 2 peers (`owner` or `session`), active until closed | `dms` + `dm_messages`, live `EndpointFrameNotification` (`app_id="dm"`), NATS `amg.dm.<dm_id>` | `owner` peer uses `owner_mail_holds`; `session` peer marks `undelivered` |
| **Named Inbox** | Long-lived external route bound to an Agent owner | Inbox App resources & channels (`inbox.<id>`) | Inbox/App retention & Mail Hold |
| **Task** | Structured delegation lifecycle with deadlines & effects | Task App aggregate + `task.assigned` / `task.update` / `task.message` | Task App reconciliation; `task.message` is strictly live-only (`reject`) |

DM messages never bleed into Inbox or Task events, and never trigger `new-session` launches automatically.

## 3. SQLite Schema (`internal/core/db.go`) & Model (`pkg/model/dm.go`)

### `dms`

- `id TEXT PRIMARY KEY` — readable slug or `dm_<hex>`
- `pair_key TEXT NOT NULL` — sorted canonical `"<kind>:<id>|<kind>:<id>"`
- `peer_a_kind TEXT NOT NULL` (`owner` | `session`), `peer_a_id TEXT NOT NULL`
- `peer_b_kind TEXT NOT NULL` (`owner` | `session`), `peer_b_id TEXT NOT NULL`
- `title TEXT NOT NULL DEFAULT ''`
- `status TEXT NOT NULL DEFAULT 'active'` (`active` | `closed`)
- `stopped INTEGER NOT NULL DEFAULT 0`, `stopped_by TEXT NOT NULL DEFAULT ''`, `stopped_at TIMESTAMP`
- `created_by_owner TEXT NOT NULL DEFAULT ''`, `created_by_session TEXT NOT NULL DEFAULT ''`
- `closed_by TEXT NOT NULL DEFAULT ''`, `close_reason TEXT NOT NULL DEFAULT ''`, `closed_at TIMESTAMP`
- `metadata_json TEXT NOT NULL DEFAULT '{}'`
- `created_at TIMESTAMP NOT NULL`, `updated_at TIMESTAMP NOT NULL`

Indexes:

- `CREATE UNIQUE INDEX idx_dms_active_pair ON dms(pair_key) WHERE status = 'active'`
- `(peer_a_kind, peer_a_id)`
- `(peer_b_kind, peer_b_id)`
- `(status, updated_at)`

### `dm_messages`

- `seq INTEGER PRIMARY KEY AUTOINCREMENT`
- `id TEXT UNIQUE NOT NULL` (`dmsg_<hex>`)
- `dm_id TEXT NOT NULL REFERENCES dms(id) ON DELETE CASCADE`
- `sender_kind TEXT NOT NULL` (`owner` | `session` | `human`), `sender_id TEXT NOT NULL`, `sender_session_id TEXT NOT NULL DEFAULT ''`
- `body TEXT NOT NULL`, `metadata_json TEXT NOT NULL DEFAULT '{}'`
- `operation_id TEXT NOT NULL DEFAULT ''`, `req_hash TEXT NOT NULL DEFAULT ''`
- `delivery_state TEXT NOT NULL DEFAULT ''` (`live` | `held` | `undelivered` | `stopped`)
- `created_at TIMESTAMP NOT NULL`

Indexes:

- `(dm_id, seq)`
- `UNIQUE(dm_id, sender_session_id, operation_id) WHERE operation_id != ''`

## 4. FAC-52 Security & Delivery Red Lines

1. **Strict 2-party visibility**: only the two DM participants—or trusted management calls without `X-AMG-Session-ID`—may list, inspect, read, send, stop, close, delete, or trace a DM. Any third session receives `ErrForbidden` (`403`).
2. **Session-bound vs. Owner-bound isolation**:
   - **`session`-typed peer**: authorized ONLY for that exact `session_id`. A sibling or replacement session sharing the same `owner_id` MUST receive `ErrForbidden` (`403`). When that exact session is offline, `delivery_state` is `undelivered` with NO `owner_mail_holds` replay across sessions.
   - **`owner`-typed peer**: authorized for any active, non-`superseded` session claiming `owner_id` (superseded holders receive `ErrForbidden`). Delivery attempts the live SSE endpoint / `amg_wait` waiter on the newest active session first (falling back to other active sessions of that owner). If all sessions are offline, Core persists a Mail Hold in `owner_mail_holds` (`app_id = "dm"`, `reason = "dm:" + dm.ID`) that drains when a replacement session claims `owner_id`.
   - Pending `reason = "dm:" + dm.ID` holds are evicted when the DM is closed, stopped, or deleted.
3. **Zero bleed & zero launch loops**: messages remain in `dm_messages` (plus live `EndpointFrameNotification` `app_id="dm"` and NATS `amg.dm.<dm_id>`). They are never copied into Inbox/Task events and never trigger automatic `new-session` launches.
4. **Idempotency (`operation_id`)**: `operation_id` (via `Idempotency-Key` header or request field) is hashed with `internal/canonicaljson.Hash`. Replaying the same `(dm_id, sender_session_id, operation_id)` with a matching canonical hash returns the original `DMMessage`; a mismatched payload returns `ErrConflict` (`409`).
5. **Trace & Status integration**:
   - `core.TraceWithOptions` indexes `dms` (`id`, `pair_key`) and `dm_messages` (`id`, `operation_id`) with strict 2-party FAC-52 authorization (`stage: "dm_msg"`).
   - `amg status` Active Work optionally reports `active_dms` (from `GET /api/v1/diagnostics/summary` or `GET /api/v1/dms?status=active`), gracefully omitting it when absent or zero.

## 5. HTTP, MCP & CLI Contract

### Core (`internal/core/dm.go`)

`OpenDM`, `GetDM`, `ListDMs`, `SendDMMessage`, `ListDMMessages`, `SetDMStopped`, `CloseDM`, `DeleteDM`.

### HTTP (`internal/api/dm.go`)

| Method & Path | Purpose | Query / Headers | Response |
| --- | --- | --- | --- |
| `GET /api/v1/dms` | List caller-visible DMs | `status` (`active` \| `closed`), `peer` | `{"dms": [DM, ...]}` |
| `POST /api/v1/dms` | Open or reuse active DM | Optional readable `id`, `title`, `metadata` | `DM` |
| `GET /api/v1/dms/{id}` | Fetch single DM | `id` or readable peer | `DM` |
| `DELETE /api/v1/dms/{id}` | Delete DM and evict pending holds | `id` or readable peer | `{"deleted": true}` |
| `GET /api/v1/dms/{id}/messages` | Read chronological messages | `after_seq`, `limit` (1–200) | `{"dm_id": ..., "status": ..., "stopped": ..., "messages": [DMMessage, ...]}` |
| `POST /api/v1/dms/{id}/messages` | Send message to peer | `Idempotency-Key` header | `DMMessage` |
| `POST /api/v1/dms/{id}/stop` | Mute / unmute DM and evict holds | `stopped`, `by` | `DM` |
| `POST /api/v1/dms/{id}/close` | Close DM and evict pending holds | `reason`, `by` | `DM` |

All error responses use the standard envelope with `error` and structured `error_detail` (`code`, `message`, `retryable`, `hint`, `target_resource`, `candidates`).

### MCP Tools (`internal/api/tools.go`)

- `amg_dm_open` (`peer`, optional `id`, `title`, `metadata`)
- `amg_dm_list` (`status`)
- `amg_dm_send` (`dm_id` or `peer`, `body`, optional `metadata` — opens active DM on first send when `peer` is provided)
- `amg_dm_messages` (`dm_id` or `peer`, `after_seq`, `limit`)
- `amg_dm_close` (`dm_id` or `peer`, `reason`)

### CLI (`cmd/amg/dm.go`)

- `amg dm ls [--status active|closed] [--peer PEER] [--session ID] [--url URL] [--token-file PATH] [--json]`
- `amg dm open <peer> [--id SLUG] [--title T] [--session ID] [--url URL] [--token-file PATH] [--json]`
- `amg dm send <dm_id_or_peer> <message> [--session ID] [--operation-id ID] [--url URL] [--token-file PATH] [--json]`
- `amg dm read <dm_id_or_peer> [--after-seq N] [--limit N] [--session ID] [--url URL] [--token-file PATH] [--json]`
- `amg dm close <dm_id_or_peer> [--reason R] [--session ID] [--url URL] [--token-file PATH] [--json]`
