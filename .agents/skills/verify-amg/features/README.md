# AMG verification map

Read the relevant feature files before driving. This is the maintained verification contract. New acceptance targets and the existing baseline commands are labeled separately; record the actual result of each.

## Baseline preconditions

- Run `make build`, then `.agents/skills/verify-amg/scripts/verify.py launch --run skill-proof` from the repository root.
- Use the URL and PID in `.amg/logs/verify-amg/skill-proof/instance.json`.
- Run the helper's `doctor` and `seed`. `doctor` checks `/health` and the live `/api/v1/tool-schemas` core catalog. `seed` registers `verify-sender` and `verify-receiver` (`launch_settings.harness="verification-cli"`), creates a profile-bound named Inbox (`<run>/inbox.token`), subscribes `verify-receiver` with notifications disabled, and delivers one unread Inbox message without starting any model session.
- Require Python 3 for the helper. Use available browser/CDP tooling (`ego-browser` or Playwright) for the shared web UI; use `.rail [data-view="..."]` when switching top-level views.
- Never drive `.amg/data` or reuse another run's URL, state or evidence directory.

## Driving conventions

Use `H=.agents/skills/verify-amg/scripts/verify.py` in a shell at the repository root. All commands below assume a unique run named `skill-proof`. Replace the run name consistently for another execution. The helper is executable (`python3` optional). Notice `verify.py` stays silent on stdout on success so credentials never spill; read redacted JSON artifacts from `.amg/logs/verify-amg/<run>/` or run `./bin/amg` / `curl` directly when capturing non-secret IDs in shell scripts.

Prefer current DOM observations and `data-*` handles. Inspect asynchronous resulting state rather than sleeping for a fixed interval. Use the helper's CLI/HTTP forwarding for logged app actions and its existing subscription actions for baseline diagnostics. Read SKILL.md's required coordinator and Runtime journey before treating any run as complete. Current new-session launches go through the registered Runtime directory; `examples/plugins/tern_runtime` (declaring `tern-local`, `tern-host-c1`, `tern-box-c1`) is the end-to-end provider and `examples/plugins/herdr_runtime` (declares `local`, `host-c1`, `box-c1`) remains an optional one, so Core owns no Harness process and no provider is privileged. Only dated historical evidence runs are legacy.

## Proof and skip reporting

- Capture actions, response/exit codes, resulting UI and independent stored-state queries.
- Save screenshots and ARIA snapshots for browser paths.
- Record each entry point separately. Do not claim UI, MCP, extension or Mac-shell verification from CLI success.
- Unavailable prerequisites are unverified with their actual error. The full smoke reports them as failures.
- Clean up each owned run after success or failure, and stop any background SSE clients, local fixture servers, or spawned plugin watchers. Evidence survives cleanup.

## Features

| Feature | Entry points | Map |
|---|---|---|
| Progressive event reading and source receipts | Pad app/event rows, notification cards, CLI/HTTP/MCP tools (`amg_apps`, `amg_app`, `amg_open`, `amg_clear`); Lark receive/read Reactions | [Event reading](event-reading.md) |
| Unified subscriptions, notifications and ownership | Session tools (`amg_subscribe`, `amg_subscriptions`, `amg_unsubscribe`, `amg_notifications`, `amg_clear`, `amg_wait`), durable CLI/config rows, read-only Pad rules/notifications, host `<amg-active-subscriptions>` & `TurnEndHoldGate`, owner-inbox auto-delivery | [Subscriptions](subscriptions.md) |
| Owner Mail Hold and replacement replay | `owner_mail_holds` 15m/100-cap buffer, auto-drain onto replacement sessions (`replacementOnly=true`), `GET /api/v1/owners/{owner_id}/mail-holds`, `POST /api/v1/sessions/{id}/mail-holds/drain` | [Mail Hold](mail-hold.md) |
| Named Inbox and coordinator continuation | `amg_inbox_create`, `amg_send` (`inbox.<id>` / resource ID), program sender, idle/busy OMP & AGY hints, manual `scope=retained` paging, `dedup_key`, same-profile takeover, 来源 → Inbox UI | [Messages](messages.md) |
| Discussion groups (persistent & temporary) | `amg_group_create`, `amg_group_list`, `amg_group_members`, `amg_group_post`, `amg_group_messages`, `amg_group_stop`, `amg_group_close`, `/api/v1/groups*`, Markdown-masked `@handle`/`@all` doorbells, `all_members_ended`/`any_member_offline`/TTL lifecycle, Mail Hold vs ephemeral `undelivered` | [Groups](groups.md) |
| Overview and Needs You projection | `GET /api/v1/overview`, AMG Pad `.rail [data-view="overview"]`, `ManagementReadScope`, Factory plugin degradation & `groups` projection | [Overview](overview.md) |
| Sources and plugins | 来源 page, `amg_catalog`/`amg_validate`/`amg_channels`, `/api/v1/tool-schemas` ETag/gzip, `/webhook` staging & `historical` archive, plugin lifecycle, behavior results, `amg lark setup` | [Sources](sources.md) |
| Runtime-created interactive sessions, harnesses and transports | Runtime directory & `amg host`, `amg connect`/`setup`/`unsetup`/`integrations`/`config mcp show`, OMP/Pi extensions (`TurnEndHoldGate`, silent debug log, schema cache), `claude`/`codex`/`agy` native plugins, Mac host | [Harness and transports](harness-transports.md) |
| App credentials and settings vault | 来源 app vault section, `amg vault`, `/api/v1/apps/{app}/vault*`, spawn injection & fail-closed key handling | [Credentials and settings](vault.md) |
| Task lifecycle and participant messages | `amg_task_create`, `amg_task_update`, `amg_task_message`, `task.*` private-audience events, SSE `task_message` & `task_cancelled` control, Task App page | [Task](task.md) |
| Timer scheduling and fired occurrences | `amg_timer_set`, `amg_timer_cancel`, `timer.fired` events, durable scheduler (`app_schedules`), restart `late=true` | [Timer](timer.md) |
| App document storage | `<data-dir>/appstate`, CAS `DocumentStore`, `ManagementReadScope`, Task/Timer/Lark/Core docs & SQLite core tables | [App storage](app-storage.md) |
| Gateway diagnosis and caller status | `amg doctor --json`, `amg status --json`, `/health`, `/api/v1/hello`; not the helper's `doctor` action | [Diagnosis and status](doctor-status.md) |

Each required journey needs production actions and independently observed effects. A requested journey is complete only when all relevant local and remote cases pass. A focused baseline proof certifies only its executed feature, not the Inbox journey or Runtime integration.
