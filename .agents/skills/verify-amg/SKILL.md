---
name: verify-amg
description: Verifies AMG's real Inbox delivery, idle and busy OMP continuation, reconnect manual catchup without spontaneous replay, session takeover, and Runtime-created interactive sessions across local OMP and remote development hosts (host-c1, box-c1). Also verifies web, CLI, HTTP and MCP behavior with isolated instances and preserved evidence. Use after AMG feature changes or requests to prove the full coordinator and worker journey.
---

# Verify AMG

Read [features/README.md](features/README.md) and every relevant feature file before driving. The primary human interface is `web/`, served by the Go gateway and also hosted by the native AppKit/WebKit Mac application. Agents use CLI, HTTP, MCP and OMP/pi extensions. A browser proof verifies the shared web interface, not native window or menu lifecycle.

## Required coordinator and Runtime journey

Read [messages](features/messages.md), [subscriptions](features/subscriptions.md) and [Harness and transports](features/harness-transports.md). Verify local OMP with both `host-c1` and `box-c1`. Record the actual gateway, coordinator, worker, Runtime, workspace and network address on each machine before choosing the topology. Do not infer that a host name is a Runtime or that the gateway host is the execution host.

Treat these as acceptance requirements, not claims of existing support. Discover live public tool schemas and registered Runtimes first. Record absent product capabilities as failed, inaccessible external prerequisites as blocked, and unexecuted cases as not exercised. Never invent commands, substitute a fake Runtime or weaken a gate to make the current implementation pass.

| Journey | Required observation |
|---|---|
| Program sender | A worker writes a real report in an owned workspace and exits. A separate shell, CLI, HTTP or Python process publishes its result reference to the named Inbox via standard event publish (`POST /api/v1/events` with `dedup_key`) without an active sender model session. |
| Idle continuation | Use a notification-enabled Inbox subscription and an attached endpoint. Delivery starts a turn in the idle original OMP session without an added human prompt. Its ID stays the same and its transcript proves it opened the event, read the report and acted on it. A silent control stays unread without calling the model. |
| Busy delivery | Deliver with notifications enabled while the coordinator is working. Observe accepted inputs, their processing order, and the same coordinator ID with no concurrent turn. For OMP, also exercise `aside` delivery while a bounded `wait` is blocking the turn. |
| Reconnect reception | Disconnect reception without ending the session, deliver messages and reconnect. Confirm that missed notifications are never auto-injected. Manually query retained original events via authenticated cursor history query (`amg_app` with `scope=retained`) with pagination, without spontaneous model turn steering. |
| Duplicate delivery | Resend the same message with its transport operation ID (`Idempotency-Key` HTTP header / `--operation-id` CLI / `_meta["amg/operation-id"]`). Compare returned stable event identifier and retained originals; verify single event stored and original body unchanged. |
| Session takeover | End the original receiver (temporary subscription invalidated). Start a different coordinator with the same Inbox token supplied externally and call ordinary `amg_subscribe`. Keep the address and access to messages still retained. A sender using the original address reaches the new receiver. Resubscription must not mark messages or business tasks complete, and does not revive the ended session. |
| Clear targets | Clear badges marks selected authorized events seen (`seen=true`) and clears unread count. Clear notifications independently clears notification cards without marking events seen or deleting events. |
| Runtime creation | Create a `new-session` subscription with a registered `new-session-setup.runtime` declared by an installed Runtime provider. Two optional providers ship in the repository: `examples/plugins/tern_runtime` (declares `tern-local`, `tern-host-c1`, `tern-box-c1`) and `examples/plugins/herdr_runtime` (declares `local`, `host-c1`, `box-c1`); neither is required by Core. Publish a matching event, locate the actual created session in that Runtime and read the session's own transcript from the Runtime's native record. Open it via its returned user entry (command/URL), interact with it and prove its result reads. Repeat with local and remote execution targets. AMG routes creation and must not run the Harness itself. |
| Runtime failure | Make the selected Runtime unavailable, reject creation, or provide a snapshot missing Runtime. Observe a retained event and visible failed creation, with no gateway-local runner fallback. A heartbeat or request receipt is not proof of a created session. |
| Inbox authorization | Creation returns the subscription token directly without extra creation approval. Every receiver proves token possession through standard request authentication (Bearer token / token-file), never tool arguments. Noncreators cannot retrieve it through ordinary AMG tools. Discovery is secret-free, and history, details and direct HTTP routes cannot bypass authorization. Human credential reveal happens on the trusted-network management surface without a global management key. |
Keep the task, attempt and result reference as opaque message content. Factory or Runtime owns business outcomes. Delivery, `amg_open`, notification clearing and Inbox takeover do not mean a task was processed.

For every row retain input commands, sender exit, message and Inbox IDs, binding before and after, coordinator and Runtime session IDs, actual tool calls, result content, state queries and Runtime interaction evidence. Run the affected row after each fix, then the complete relevant journey. Stop only when all required local and dual-host cases pass, or an actual external prerequisite or human design checkpoint blocks further work. Read-only UI examples and the legacy direct-exec smoke alone cannot complete this journey.

Use the focused workflow below for isolated baseline diagnostics. It does not certify the coordinator or Runtime journey.

## Launch

Run from the repository root. Require Go from `go.mod`, `make`, and Python 3. The focused workflow needs no platform credentials, OMP authentication, Node packages or seed config.

```sh
make build
.agents/skills/verify-amg/scripts/verify.py launch --run skill-proof
.agents/skills/verify-amg/scripts/verify.py doctor --run skill-proof
.agents/skills/verify-amg/scripts/verify.py seed --run skill-proof
```

Choose a new run name instead of reusing `skill-proof`. The helper starts `bin/amg serve --listen 127.0.0.1:0 --data-dir <owned-temp>/data --web-dir <repo>/web`. The gateway no longer owns a Harness process, so `serve` accepts no `--extension` flag: session creation is routed to a registered Runtime provider, and the provider (not the gateway) deploys the OMP extension to its target. Paths and the exact process command are recorded in `.amg/logs/verify-amg/skill-proof/instance.json`. Read `url` there. Readiness requires the `AMG listening http://127.0.0.1:PORT` log line and `GET /health` returning `{"ok":true}`.

The helper registers `Verify sender` and `Verify receiver` through the production CLI with `launch_settings`, then creates one named Inbox **from the receiver's own session**, so Core resolves that receiver's exact `(owner_id, harness, canonical workspace)` profile, and writes the returned token only to `<run>/inbox.token` (mode 0600). It then subscribes the receiver explicitly (`app=inbox`, `channel` `inbox.<id>`, the private token file as request authentication) and only then publishes one `amg_send` message (`format` "amg.message.v1", `target` `inbox.<id>`, `content`) from `verify-sender`. The seed reads the detail back with the receiver's session identity **and** that token, requires the event channel to be the same `inbox.<id>`, and counts the receiver's `inbox` unread badge. It asserts receiver unread count 1, sender unread count 0, exact message content, and `seen=false`; the sender needs no token and therefore never sees the Inbox. Registration creates no default address rule, and the seed creates no model session.

Use an owned browser tab at the recorded URL. Each run has a distinct process group, data directory and OS-assigned port. Never attach to the user's default `.amg/data` instance. Evidence directories must be unique for concurrent runs.

For full integration, run the blackbox smoke harness targeting one genuine registered provider. The end-to-end acceptance path uses the Tern provider:

```sh
go run ./scripts/smoke.go --gateway-bin ./bin/amg --repo . --evidence-dir .amg/logs/verify-amg/full-smoke --runtime-plugin examples/plugins/tern_runtime --runtime-harness omp --runtime-id tern-local
```

`--runtime-plugin` names the provider's own directory and `--runtime-id` names the exact target that provider declares (`tern-local`, `tern-host-c1`, `tern-box-c1`); without `--runtime-id` the run selects that plugin's local target. `examples/plugins/herdr_runtime` declares `local`, `host-c1` and `box-c1` and remains an optional provider: select it the same way, and no provider is privileged by name. The run installs the provider through the real plugin route, discovers the live runtime directory over both transports and drives creation through the selected Runtime; the gateway never starts a Harness process itself. The provider is a plugin started by the gateway, so its scope travels through the gateway environment: the run reads the provider manifest and injects only the variables the provider reads that neither the manifest nor the ambient environment already sets. A manifest `env` value or an exported variable is therefore authoritative and is never overridden, and the run reports which source supplied the session scope (`runtime_session_source`: `provider-manifest`, `ambient-environment` or `smoke-generated`).

Native proof comes from the Runtime's own records, never from terminal text. The run derives read-only commands from the entry the Runtime returned and the Runtime's own session reference (`tern://<runtime id>/session/<native name>/block/<native pane>`): for Tern, `<tern> inspect --json` (no block argument) is filtered to the `panes[]` entry whose `pane` is this trigger's own block id, and the `omp_session_file` it reports - the real OMP transcript - is read over the same transport. A remote target's record and transcript are read on the host that owns them, over that target's ssh alias with non-interactive options; the host and its native CLI come from the environment baseline and are overridable through the provider's own variables (`AMG_TERN_SSH_HOST_C1` / `AMG_TERN_BIN_HOST_C1` / `AMG_TERN_BIN_LOCAL`). The initial-input check then requires the event id, the summary and the configured instruction exactly once in that transcript. `trigger.runtime_entry_local_display` additionally requires the entry to be this machine's own Tern switching to the very session the Runtime reference names, and that program to exist and be executable here; the interactive control command is never executed to claim a window opened.

Known product gap in that display entry: the Tern provider returns `['<tern>','ctl','session','switch',<name>]`, and a Tern 0.9.5 install with no `serve` socket rejects it with `/tmp/tern.sock Connection refused (is tern serve running?)`, while the same native CLI does support `send` and `inspect` and the same pane accepted a real interaction. Record `trigger.runtime_entry_local_display` as failed for that compatibility gap with the provider entry and the CLI error; do not treat a started session, a heartbeat or a written transcript as the display proof, and do not edit the provider or the assertion to make it pass.

Sessions the Runtime creates are left running and recorded in `retained-runtime-sessions.json` with their entry so they can be opened and interacted with. `--end-runtime-sessions` ends them instead: the gateway session through the API and the Runtime's own native session through `<tern> kill session <name> --json`, scoped to the session the Runtime reference names and cross-checked against the native record, so no other session is ever ended. The run never starts a native server. Remote targets need a reachable gateway address (`AMG_GATEWAY_URL_HOST_C1` / `AMG_GATEWAY_URL_BOX_C1` / `AMG_REMOTE_GATEWAY_URL`); a provider fails closed on a loopback URL. Require existing model authentication and the real execution prerequisites named by the harness. Do not change assertions to hide an unavailable prerequisite.

## Doctor

```sh
.agents/skills/verify-amg/scripts/verify.py doctor --run skill-proof
```

This is read-only against the app. It checks the recorded PID and process group, expected binary/data command, unchanged binary hash, `/health`, and `/api/v1/tool-schemas`, which must expose the unified tools `amg_app`, `amg_apps`, `amg_send`, `amg_subscribe`, `amg_subscriptions`, `amg_unsubscribe`, `amg_open`, `amg_clear`, `amg_notifications` and `amg_catalog`. It writes `doctor.json`. Run it first when behavior looks wrong. A changed binary requires cleanup and a new launch, not driving the old process.

## Drive

Use `control-ui` or available browser/CDP tooling. Start with a fresh DOM observation. Do not call page internals, assign `S`, or invoke rendering functions to simulate a user.

For the focused event-reading proof, open the manifest URL and perform these real clicks:

1. `[data-view="sess"]` opens 订阅.
2. `[data-sess="verify-receiver"]` selects Verify receiver.
3. `[data-open-app="inbox"]` opens Inbox. **Known product gap:** the shared page reads a protected App with a resource token but sends no session identity, while a profile-bound named Inbox requires both the token and the exact profile tuple. Its Inbox tile is therefore absent (or the protected read reports `belongs to another profile`), even though the same read with the session header plus token succeeds. Record this step as failed for that product reason with the source evidence in [event reading](features/event-reading.md); do not substitute `amg_open` for the human click.
4. Read `fixture.json` and click `[data-open-event="EVENT_ID"]` with its actual `event_id`.
5. Capture the detail view, then run `check --expect-seen no`. Human viewing must leave one unread event.
6. Run `open`. This invokes the real CLI `amg_open` and asserts `seen=true`, receiver unread count 0, sender unread count 0, and removal of that event's notification.
7. Reload the browser and verify the same event's updated state.

With OMP's Eval browser tooling, open an owned tab with `browser.open({name:"amg-proof",url:manifest.url})`. Use `tab.observe()`, `tab.click(selector)`, and `tab.waitForSelector(selector)` for the selectors above. Persist screenshot bytes with `tab.run(async ({page}, path) => { const image = await page.screenshot({fullPage:true}); await Bun.write(path, image); }, {args:[absoluteEvidencePath]})`, then read the saved image. Use the extension matching the returned format: the native Tern adapter can return WebP and does not reliably persist `page.screenshot({path})`. Save `tab.ariaSnapshot()` and the action sequence in the evidence directory. Close with `browser.close({name:"amg-proof"})`.

With existing Playwright or Puppeteer tooling, use the same CSS selectors and `page.screenshot({path,fullPage:true})`. Do not install a new application dependency solely for browser proof. If no browser is available, report UI verification as unverified and continue CLI/API checks without claiming UI coverage.

```sh
.agents/skills/verify-amg/scripts/verify.py check --run skill-proof --expect-seen no
.agents/skills/verify-amg/scripts/verify.py open --run skill-proof
.agents/skills/verify-amg/scripts/verify.py check --run skill-proof --expect-seen yes
```

For the unified subscription protocol, drive both modes with real entry points and read the stored records back:

```sh
H=.agents/skills/verify-amg/scripts/verify.py
$H subscribe --run skill-proof --session verify-receiver --app inbox --channel 'inbox.<inbox id>' --token-file .amg/logs/verify-amg/skill-proof/inbox.token --enable-notify no
$H subscriptions --run skill-proof --session verify-receiver --owner <owner_id from subscription.json>
$H subscribe-new-session --run skill-proof --id verify-durable --owner <agent id> --runtime tern-local --harness omp --app github --filters '[{"path":"type","op":"eq","value":"issues.opened"}]' --workspace <dir> --instruction '<text>' --disabled
$H unsubscribe --run skill-proof --session verify-receiver --id <returned id>
```

Require an in-session record whose `owner_id` equals the calling session and `mode=in-session`, with `enable-notify` equal to the App's declared default (Inbox `false`, Timer `true`) rather than always false; a durable row whose `mode=new-session` keeps its owner, `enabled=false` and the `new-session-setup` snapshot including `runtime` and the harness that Runtime declares; and cancellation that succeeds only for the creating session on an in-session row, while any session of the same stable identity may cancel a `new-session` row. `once`/`deadline` terminate future action only (`consumed`/`expired`), and `filters` accept `eq`, `in`, `exists`, `gte`, `lte` and `prefix`. A new-session row with a working `omp` setup needs a real launch to be verified, which the full smoke covers with `trigger.runtime_real_session_launch`, `subscription.tool_new_session_survives_creator_end`, `subscription.setup_snapshot_immutable`, `subscription.new_session_notify_false_silent` and `subscription.new_session_notify_true_notified`.

For the inbound staging path and the removed Apps' history (FAC-23):

```sh
$H http --run skill-proof --method POST --route /webhook --json '{"verification":"generic webhook"}'
$H cli --run skill-proof -- tool amg_app --session verify-receiver --json '{"app_id":"unrecognized","limit":10}'
```

Require the POST response `app_id=unrecognized`, `source.verified=false`, `data.reason=no_plugin_claimed` and the original payload preserved in `data.payload`; the second call lists the staged event for a session that explicitly subscribed to `unrecognized` (staging never launches a session and refuses `new-session`). Repeated identical bodies without a provider delivery identity are independent records; the same `X-GitHub-Delivery` (or the other documented delivery headers) dedupes. A pre-cutover database must show its agent_message/webhook events only through the read-only `historical` archive (`amg_app` with `app_id=historical`, `amg_open` by the original event id, `scope=retained` paging, and the `historical` unread badge), never through a live App. The full smoke names these as `unrecognized.staging_no_claim`, `unrecognized.staging_non_json`, `message.direct_cross_session`, `message.removed_targets_refused` and `catalog.declared_apps_and_schemas`.

Other feature recipes are [event reading](features/event-reading.md), [subscriptions and notifications](features/subscriptions.md), [owner Mail Hold](features/mail-hold.md), [messages](features/messages.md), [project Ops Groups](features/ops-group.md), [Overview / Needs You](features/overview.md), [sources and plugins](features/sources.md), [Harness and transports](features/harness-transports.md), [App credentials and settings](features/vault.md), [Task](features/task.md), [Timer](features/timer.md), [App document storage](features/app-storage.md) and [gateway diagnosis and status](features/doctor-status.md). The Harness map names native Mac paths and the separate interactive-entry boundary; the diagnosis map separates the product's `bin/amg doctor` from this helper's `doctor` action.

## Evidence

Keep proof in `.amg/logs/verify-amg/<run>/`. The helper writes `instance.json`, `gateway.log`, `doctor.json`, `fixture.json`, `actions.jsonl`, `before-open.json`, `after-open.json`, `subscription.json` or `durable-subscription.json`, `subscriptions.json`, `unsubscribe.json`, and `cleanup.json`. CLI transcript entries include command, stdout, stderr and exit code. HTTP entries include request body, session header, response and status.

Receiver tokens belong only in the helper's private token files. Recorded CLI stdout and HTTP response JSON replace `token` values with a SHA-256 prefix and length; management reveal follows the same rule. After exercising creation/reveal, check that the token's actual value is absent from actions.jsonl while the private token file still authenticates real subscription/history requests.

Add `before.png`, `detail.png`, `after.png`, matching ARIA snapshots, and `browser-actions.json`. Capture the action and resulting state. Screenshots without the operation or side-effect check do not prove behavior. Use real CLI/tool/Webhook entry points and production read-only queries. Never use direct DB updates, page setters or test-only routes as proof.

Verify side effects independently. For event reading, compare production read-only detail and badge/notification queries before and after CLI `amg_open`. For subscriptions, compare another session and delivery after cancellation/end. For Harness launch, require the authoritative new session and its actual `amg_open` receipt. For plugin forwarding, observe the receiving local HTTP endpoint as the existing smoke does. Only isolate an external system at an existing production boundary.

No focused command here is a dry run. CLI calls write real state in the disposable instance. The full smoke can contact the authenticated model provider through OMP. Native builds may write `bin/` and `dist/`. Do not infer side effects from a flag's name.

Record each mapped entry point as verified, failed, or not exercised. Passing a CLI path does not prove the MCP or native Mac path. Do not copy historical README pass counts into a current report.

## Cleanup

Close only the browser tabs this run opened, then run this after success and after every failed attempt:

```sh
.agents/skills/verify-amg/scripts/verify.py cleanup --run skill-proof
```

The helper validates ownership before signaling the recorded process group, waits for termination, and removes only its recorded `verify-amg-*` temporary directory. Never kill by process name. A recorded PID can be reused the moment the gateway exits, so after a signal the helper decides by the recorded address instead: a mismatched PID whose `/health` no longer answers is a stopped gateway (nothing is signalled, the scratch directory is still removed, and `cleanup.json` carries a `note`), while a mismatched PID whose address still answers is refused for a human. `cleanup` therefore succeeds for both a live and an already-exited gateway; read `gateway_stopped` and `scratch_removed` rather than assuming which path ran.

Read `.amg/logs/verify-amg/skill-proof/cleanup.json` and list the evidence directory after cleanup. Require `gateway_stopped=true`, `scratch_removed=true`, and retained screenshots/transcripts/state proof. Cleanup never removes evidence. A stale browser tab or missing evidence makes the run incomplete.

For Runtime drives, use the provider's result or journal to identify the run-owned native sessions. Confirm each has ended, then check its session-scoped deployment directory on the owning host and remove it if it remains. Preserve the captured transcript and receipts in the evidence directory. Leave shared Runtime directories in place.

## Helpers

The executable helper is [scripts/verify.py](scripts/verify.py). Invoke it with Python 3 if executable permissions were lost. All app requests and CLI commands are recorded. `launch`, `doctor`, `seed`, `check`, `open`, and `cleanup` are shown above. By design `verify.py` stays silent on stdout on success so secrets remain in private `0600` files and redacted evidence artifacts under `.amg/logs/verify-amg/<run>/` (do not pipe `$H ...` into `jq`; read the saved JSON artifact or call `bin/amg`/`curl` directly when capturing non-secret IDs). For additional production paths:

```sh
.agents/skills/verify-amg/scripts/verify.py cli --run skill-proof -- tool amg_catalog --session verify-receiver --json '{"app_id":"github"}'
.agents/skills/verify-amg/scripts/verify.py http --run skill-proof --route /api/v1/subscribers
.agents/skills/verify-amg/scripts/verify.py http --run skill-proof --method POST --route /webhook --json '{"verification":"generic webhook"}'
$H subscribe --run skill-proof --session verify-receiver --app inbox --channel 'inbox.<inbox id>' --token-file .amg/logs/verify-amg/skill-proof/inbox.token --enable-notify no
.agents/skills/verify-amg/scripts/verify.py subscribe-new-session --run skill-proof --id verify-durable --owner <agent id> --runtime tern-local --harness omp --app github --filters '[{"path":"type","op":"eq","value":"issues.opened"}]' --workspace <dir> --instruction '<text>' --disabled
.agents/skills/verify-amg/scripts/verify.py subscriptions --run skill-proof --session verify-receiver --owner <agent id>
.agents/skills/verify-amg/scripts/verify.py unsubscribe --run skill-proof --session verify-receiver --id <returned id>
.agents/skills/verify-amg/scripts/verify.py inbox-create --run skill-proof --session verify-receiver --name 'Team Inbox'
.agents/skills/verify-amg/scripts/verify.py inbox-credential --run skill-proof --inbox-id <inbox_id>
.agents/skills/verify-amg/scripts/verify.py program-send --run skill-proof --inbox-id <inbox_id> --message-id report-1 --content '{"status":"ok","report":"/path/to/report"}'
.agents/skills/verify-amg/scripts/verify.py retained-history --run skill-proof --session verify-receiver --app inbox --token-file .amg/logs/verify-amg/skill-proof/inbox.token
.agents/skills/verify-amg/scripts/verify.py runtimes --run skill-proof
.agents/skills/verify-amg/scripts/verify.py clear --run skill-proof --session verify-receiver --target badges
.agents/skills/verify-amg/scripts/verify.py journey-preflight --run skill-proof
.agents/skills/verify-amg/scripts/verify.py connect --run skill-proof --harness claude-code --session <uuid> --workspace <dir> --output <mcp-config-path>
.agents/skills/verify-amg/scripts/verify.py cli --run skill-proof -- vault put vaulta shared_secret --value-file <private file> --rev 0
.agents/skills/verify-amg/scripts/verify.py subscribe --run skill-proof --session verify-receiver --app inbox --filters '[{"path":"data.inbox_id","op":"eq","value":"<inbox id>"}]' --token-file .amg/logs/verify-amg/skill-proof/inbox.token
.agents/skills/verify-amg/scripts/verify.py http --run skill-proof --method POST --route /api/v1/tools/amg_send --session verify-sender --operation-id verify-http-op --json '{"format":"amg.message.v1","target":"inbox.<inbox id>","content":"verify http op"}'
.agents/skills/verify-amg/scripts/verify.py http --run skill-proof --method POST --route /api/v1/plugins --json '{"path":"<plugin dir>"}' --expect-status 400
```

Read `inbox-create.json` for the created Inbox's private `token_file`, `credential_saved` and redacted `save` receipt. Each `inbox-create` action uses `<inbox_id>.token` as its token filename; the seed keeps `<run>/inbox.token`.

Helper flags always come **before** `--`: everything after the separator is forwarded verbatim to `amg`, so `$H cli --run R --expect-exit 1 -- tool amg_catalog --session verify-receiver --json '{"app_id":"no-such-app"}'` is the correct order, while `--expect-exit` placed after `--` would be rejected by the CLI instead. `cli` forwards its arguments to the recorded binary and adds its owned gateway URL. `--expect-exit N` (CLI) and `--expect-status N` (HTTP) record an intended refusal with its real exit code or status and pass only when that exact value is observed; without them any non-zero exit or status >= 300 fails the run. CLI stdout that is not JSON - a bare `amg vault reveal` value, for example - is recorded as a SHA-256 fingerprint with its length instead of the text. HTTP records fingerprint `value` and `token` in vault requests and responses and `token` elsewhere. `subscribe` creates one in-session subscription through the real session tool and carries the receiver credential from `--token-file`; `subscribe-new-session` writes a durable `new-session` row through `amg subscription put` and includes `--runtime` in the frozen `new-session-setup` snapshot; `subscriptions` reads the caller-scoped tool list plus the owner-scoped management list; `unsubscribe` cancels through the real tool; `inbox-create` calls `amg_inbox_create` and stores the returned token only in a private file; `inbox-credential` reveals it through the single production route `/api/v1/apps/inbox/resources/{id}/credential` (no global management key, no alternate route); `program-send` publishes an independent program message; `retained-history` queries retained originals with a cursor; `runtimes` reads the registered target directory over both transports; `clear` clears badges or notifications and then records `detail_after_seen` from the production detail route; `connect` runs `amg connect` and requires its real report (discovered `tools` including `amg_apps`, `query_probe` starting with `ok`, a `missing` entry containing `(setup-prepared)`, a `next_steps` entry carrying `--mcp-config`, and the generated file present and non-empty); `journey-preflight` records local and remote Tern/OMP capability, resolving each binary from its provider variable, then `PATH`, then known installs. The unified wire fields are `app`, `mode`, `filters`, `enable-notify`, `once`, `deadline`, `new-session-setup`, `channel` and `behaviors`; `new-session-setup` and `enable-notify` contain dashes, so pass raw JSON through `cli -- tool amg_subscribe --json` when you need an exact body. Failures exit nonzero and retain evidence. Clean up before another attempt.

For maintenance scope, read [SPEC.md](SPEC.md). Source provenance is in [SOURCES.md](SOURCES.md). Update the feature map and executable helper together when commands, selectors or behavior change. Use `/maintain-verification-skill` for that work.
