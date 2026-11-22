# App document storage

Core owns one process-exclusive durable JSON document engine (`FileEngine`) rooted at `<data-dir>/appstate` and gives each consumer namespace-bound compare-and-set reads/commits (`DocumentStore`) without exposing SQL handles or filesystem paths.

## Sub-features

- `namespace` isolates per-App relative document names (`docs/<enc(app)>/<enc(doc)>.json` where `enc` is unpadded lowercase RFC 4648 base32hex of UTF-8 bytes) alongside `LOCK` (exclusive lifetime flock) and `CEILING`.
- `read` returns `{revision, payload}`; missing documents return `RevisionAbsent` (`0`, empty payload), while stored JSON `null` returns `rev >= 1` and `payload: null`.
- `commit` requires exact `expected` revision; mismatches return `code=-32007`, `data.kind="state_conflict"` with decimal `detail.expected`/`detail.actual`.
- `payload` stores trimmed single-JSON literals up to `MaxDocBytes` (`1 MiB`), preserving exact integers (verified with `9007199254740993` over both disk envelopes and `UseNumber()` tool/management decoders).
- `envelope` stores `{v:1, rev, sum, payload}` (`sum = sha256(rev || 0x00 || payload)`). Unknown version, checksum mismatch, symlink, or corrupt JSON fails closed per document (`code=-32008`, `data.kind="state_corrupt"`) without blocking sibling documents.
- `durability` runs exclusive temp write (`O_EXCL|O_NOFOLLOW`) -> file sync/close -> rename -> immediate `appDir` sync (`flushChain` through `CEILING` runs on `openDocs`, initial `ensureAppDir`, and retries when `chainDirty` is true). An uncertain rename or post-rename `appDir` sync stops later commits (`ErrDocUnknown`/`-32009`) until reopen; pre-rename `flushChain` failures leave `chainDirty=true` and retry cleanly.
- `single-writer` refuses a second process on the same data dir with `app state engine locked by another process`.
- `consumers` include `task` (`tasks`, `amg.task.store.v2`), `timer` (`timers`, `amg.timer.store.v1`), external SDK plugins via `ctx.state.read` / `ctx.state.commit` (`examples/plugins/channels/lark`), Core's admission reader `Service.rejectIsolatedLegacyThread` (`legacy-thread-isolation`), and sessionless read-only `Service.ManagementReadScope` used by `GET /api/v1/overview` (`Store().Read` allowed, `Store().Commit` refused `ErrForbidden`). Disabling/uninstalling preserves documents.
- `background-scope` exposes the same store to plugin `App.OnActivate` / `App.OnSchedule` (`pkg/plugin/handlers.go` `plugin.Handlers`). Proven by Go SDK tests (`internal/plugin/sdk_acceptance_test.go` & `sdk_schedule_test.go`: `activations.json` on install, `outbox.json` from activation, tool-written `durable.json` across disable->enable, and `fired_schedules.json` across disable->enable).

## How to get to it (user POV)

There is no generic UI or write HTTP route for App documents (`GET /api/v1/overview` calls `ManagementReadScope` read-only via Factory plugin tools). Operators inspect `<data-dir>/appstate` read-only; external callers exercise CAS via Task/Timer or the owned `appstate_probe` fixture (`scripts/fixtures/appstate_probe/`).

## Driving it with verify.py

Preconditions: owned run with `launch`, `doctor`, `seed`.

1. **Install `appstate_probe`** via `POST /api/v1/plugins` -> verify `/api/v1/tool-schemas` exposes `appstate_probe`.
2. **Absent, `>2^53` fidelity, and `null` doc:** Read absent `"probe"` (`rev=0, payload=null`), commit `9007199254740993` (`rev=1`), read back verifying exact literal `9007199254740993`, commit `"null_doc"` with `payload:null` (`rev=1`) and read back (`rev=1, payload=null`).
3. **CAS conflict, >70 KiB doc, >1 MiB refusal:** Replay `"expected":0` on `"probe"` -> `-32007`/`state_conflict`; commit `"expected":1` with ~70 KiB body (`rev=2`); commit >1 MiB body -> `-32011`/`invalid`.
4. **Disk envelope check:** Verify `<data_dir>/appstate/LOCK`, `CEILING`, and `docs/<enc("appstateprobe")>/<enc("probe")>.json` has `v=1, rev=2` and literal `9007199254740993`.
5. **Second-writer lock:** With the owned gateway running, start `./bin/amg serve --listen 127.0.0.1:0 --data-dir "$DATA"` (passing `--listen 127.0.0.1:0` so default port `:17890` does not fail before `FileEngine` opens) -> verify exit non-zero containing `app state engine locked by another process`.
6. **Consumer docs:** Subscribe `verify-receiver` to `task` first, create a task and set a timer -> verify `docs/<enc("task")>/<enc("tasks")>.json` and `docs/<enc("timer")>/<enc("timers")>.json` exist with `rev >= 1`.
7. **Tamper fails closed on replacement restart:** Stop the owned gateway PID/group (preserving scratch), mutate a byte inside `probe.json`'s `payload` without updating `sum`, start an owned replacement `bin/amg serve --listen 127.0.0.1:0 --data-dir "$DATA" --web-dir web`, verify replacement `/health` and `/api/v1/tool-schemas`, call `appstate_probe` on `"probe"` (must fail `-32008` `data.kind="state_corrupt"`, disk envelope preserved) and commit `"null_doc"` (must still succeed). Stop the replacement gateway and confirm `/health` is gone **before** running `$H cleanup --run <run>`.
8. **Go SDK background-scope suite:** Run `go test ./internal/plugin -run 'TestSDKProbe(StateReadCommitConflictAndBound|BackgroundPublishAndReleasedScope|RestartKeepsDocuments|AppToolResultKeepsWireNumberFidelity|ScheduleDeliveryAndGenerationFence)'`.

## Gotchas

Do not read `tasks`/`timers` files as a shortcut for the Task/Timer APIs. Passing `--listen 127.0.0.1:0` in the second-writer test ensures port contention never masks `ErrEngineLocked`.

## Core SQLite tables alongside `appstate`

Core SQLite (`db.go`) stores `subscribers`, `subscriptions`, `subscription_revisions`, `events`, `event_states`, `notifications`, `triggers`, `launch_budget_counters`, `delivery_batches`, `app_schedules`, `targeted_event_admissions`, `event_audience`, `task_participant_grants`, `legacy_inbox_read_grants`, `app_resources`, `session_endpoint_claims`, `bot_channel_reply_claims`, `bot_channel_replies`, `owner_mail_holds`, `ops_groups`, `ops_group_members`, `ops_group_messages`, and `core_migrations`, separate from App-owned `<data-dir>/appstate` documents and `<data-dir>/apps/inbox.json` (v2).
