# AMG verification map

Read the relevant feature files before driving. This is the maintained verification contract. New acceptance targets and the existing baseline commands are labeled separately; record the actual result of each.

## Baseline preconditions

- Run `make build`, then `scripts/verify.py launch --run skill-proof` from this skill directory's documented repository-root invocation.
- Use the URL and PID in `.amg/logs/verify-amg/skill-proof/instance.json`.
- Run the helper's `doctor` and `seed`. `doctor` requires `amg_app`, `amg_apps`, `amg_send`, `amg_subscribe`, `amg_subscriptions`, `amg_unsubscribe`, `amg_open`, `amg_clear`, `amg_notifications` and `amg_catalog` in `/api/v1/tool-schemas`. The disposable instance then contains Verify sender, Verify receiver and one unread direct message, and no subscription.
- Require Python 3 for the helper. Use available browser/CDP tooling for the shared web UI.
- Never drive `.amg/data` or reuse another run's URL, state or evidence directory.

## Driving conventions

Use `H=.agents/skills/verify-amg/scripts/verify.py` in a shell at the repository root. All commands below assume a unique run named `skill-proof`. Replace the run name consistently for another execution. The helper is executable and can also be invoked with `python3`.

Prefer current DOM observations and `data-*` handles. Inspect asynchronous resulting state rather than sleeping for a fixed interval. Use the helper's CLI/HTTP forwarding for logged app actions and its existing subscription actions for baseline diagnostics. Read SKILL.md's required coordinator and Runtime journey before treating any run as complete. Current new-session launches go through the registered Runtime directory; `examples/plugins/tern_runtime` (declaring `tern-local`, `tern-host-c1`, `tern-box-c1`) is the end-to-end provider and `examples/plugins/herdr_runtime` (declaring `local`, `host-c1`, `box-c1`) remains an optional one, so Core owns no Harness process and no provider is privileged. Only dated historical evidence runs are legacy.

## Proof and skip reporting

- Capture actions, response/exit codes, resulting UI and independent stored-state queries.
- Save screenshots and ARIA snapshots for browser paths.
- Record each entry point separately. Do not claim UI, MCP, extension or Mac-shell verification from CLI success.
- Unavailable prerequisites are unverified with their actual error. The full smoke reports them as failures.
- Clean up each owned run after success or failure. Evidence survives cleanup.

## Features

| Feature | Entry points | Map |
|---|---|---|
| Progressive event reading | Pad app/event rows, notification cards, CLI/HTTP/MCP tools | [Event reading](event-reading.md) |
| Unified subscriptions, notifications and ownership | Session tools, durable CLI/config rows, read-only Pad rules/notifications | [Subscriptions](subscriptions.md) |
| Direct messages to Inbox default addresses | Agent send tools (`session.<id>` / `agent.<owner>`), Inbox in Pad; bare session ids and `channel:<name>` are refused | [Messages](messages.md) |
| Sources, unclaimed inbound staging, schema, plugin lifecycle and downstream behavior results | 来源 page, CLI/API plugin management, catalog/validate tools, `/webhook` staging under Unrecognized, read-only `historical` archive, event details and subscriber behavior-results API | [Sources](sources.md) |
| Named Inbox and coordinator continuation | Program sender, named discovery, idle/busy OMP, manual cursor history pagination, missed notifications not auto-injected, duplicates via dedup_key, and receiver takeover | [Messages](messages.md), [Subscriptions](subscriptions.md) |
| Runtime-created interactive sessions, external harness onboarding and integration | Runtime registration, heartbeat, frozen runtime target, creation result, amg connect harness verification, and actual Runtime interaction | [Harness and transports](harness-transports.md) |
| Client offline outbox and operation receipt | `amg tool amg_send --offline`, `amg outbox status/flush`, `GET /api/v1/operations/receipt` | [Offline outbox](offline-outbox.md) |
| App credentials and settings vault | 来源 app page vault section, `amg vault` CLI, `/api/v1/apps/{app}/vault` routes | [Credentials and settings](vault.md) |
| Task lifecycle dispatch and updates | `amg_task_create` / `amg_task_update`, retained `task.*` events, Task App page | [Task](task.md) |
| Timer scheduling and fired occurrences | `amg_timer_set` / `amg_timer_cancel`, `timer.fired` events, durable scheduler | [Timer](timer.md) |
| Channel questions and answers | `amg_ask`, a channel App declaring `answer_type`, answer events | [Ask](ask.md) |
| App document storage | `<data-dir>/appstate`, ctx `Store()` read/commit, Task and Timer documents | [App storage](app-storage.md) |
| Gateway diagnosis and caller status | `amg doctor --json`, `amg status --json`, `/health`; not the helper's `doctor` action | [Diagnosis and status](doctor-status.md) |

Each required journey needs production actions and independently observed effects. A requested journey is complete only when all relevant local and remote cases pass. A focused baseline proof certifies only its executed feature, not the Inbox journey or Runtime integration.
