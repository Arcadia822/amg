---
name: amg-ops
description: "Operate an AMG gateway safely from an agent: read-only health/hello/status/doctor probes, doctor-code troubleshooting, whole-group cold backup and manual restore with dry-run defaults, and local/hub network boundaries. Use when asked to install, upgrade, restart, back up, restore, or troubleshoot an AMG gateway."
---

# AMG Operations

This skill is the operating procedure for one AMG gateway. It is one-shot: every
command runs, reports, and exits. It adds no daemon, scheduler, monitor, replay
queue or second message store. The embedded JetStream stream is the only event
store; SQLite is its index and checkpoint.

`amg` has **no `amg backup` subcommand**. Backup and restore live in
[scripts/amg_ops.py](scripts/amg_ops.py) and operate on the real data directory,
configuration file and plugin state after the owned `amg serve` process stops.
Do not invent a gateway subcommand for them.

## 1. Authority boundary

Start every operation by naming which instance you are touching: a disposable
demo instance owned by the current task, or a user's real gateway.

| Action | Agent may do without asking | Requires the human |
|---|---|---|
| Read `/health`, `/api/v1/hello`, `amg status --json`, `amg doctor --json`, logs, data-dir size | Yes | — |
| Backup dry run; restore dry run; backup of a demo instance owned by the task | Yes | — |
| Backup/restore a user's real instance | Only after explicit approval for this instance | Stop/restart and file replacement |
| Restart, deploy, upgrade, replace the binary | Only inside a task that explicitly authorizes this demo/dev instance (the existing demo-owned authorization); otherwise ask | Yes |
| Open a tailnet or public listener, `0.0.0.0`, port forwarding | Never | Yes |
| Delete a user data directory | Never | Yes |
| Cross-protocol / major version downgrade | Never | Yes |
| Enable a privileged auto-updater | Never | Yes |

Read-only does not mean harmless: `amg doctor` may execute the harness detector
and probe a runtime, but it never writes gateway state. Backup `--apply` and
restore `--apply` are the only file mutations in this skill, and both refuse a
running server they cannot prove it owns.

## 2. Read-only probes

Use `bin/amg` built from this checkout, or the installed `amg`. All helper
commands print one JSON document and are safe to run repeatedly.

```sh
H=.agents/skills/amg-ops/scripts/amg_ops.py

python3 $H health --url http://127.0.0.1:17890
python3 $H hello  --url http://127.0.0.1:17890
python3 $H status --url http://127.0.0.1:17890 --session <session-id>
python3 $H doctor --url http://127.0.0.1:17890 --session <session-id> \
  --harness <harness-id> --config <serve-config> --data-dir <data-dir>
```

- `health` requires `GET /health` to return HTTP 200 and `{"ok":true}`.
- `hello` reads `GET /api/v1/hello`: `name`, `version`, `protocol`, `mode`,
  `trusted_network`. It reports `loopback` from the URL and warns when a hub runs
  on a loopback URL or a non-loopback listener has no authentication.
  `protocol` must be exactly `"1"` for this build: a missing or different value
  makes `hello` exit nonzero with a warning, because it is a version boundary,
  not a tuning knob.
- `status` delegates to `amg status --json` and reports this caller's identity and
  the runtime counts. It says `no_identity`/`not_registered` instead of guessing.
- `doctor` delegates to `amg doctor --json` and returns the stable
  `amg.doctor.v1` report. Exit 2 means the diagnosis found a `fail`; it is not an
  invocation error. Exit 3 means the binary does not implement `doctor`/`status`
  yet (FAC-24 dependency); the helper says so and never fabricates a report.

When multiple gateways exist, discover the URL from the process you own
(`AMG_URL`, the `AMG listening http://…` log line, or the unit/compose config).
Never probe a guessed port or host.

## 3. Install and wiring

- `amg connect <url> [--token-file PATH] [--json]` verifies the gateway and read-only tool discovery, then persists the client address in `~/.amg/client.json` (or `AMG_CLIENT_CONFIG`). The separate single-session export `amg connect --harness HARNESS --session <real-session-id> --workspace PATH --output <config-path>` writes a host MCP config. Neither is proof the host loaded it: prove an actual tool round trip.
- `amg setup <harness> [--dry-run] [--json]` / `amg unsetup <harness>` write and remove the host's own AMG entry for `claude-code`, `omp`, `pi` and `codex`, and return the manual command for every other harness; `amg config mcp show --host <harness>` prints the fragment without writing.
- Install and enable a plugin with `amg plugin install <path>` and `amg plugin enable <id>`; uninstall with `amg plugin uninstall <id>`. Verify through `GET /api/v1/plugins` and the runtime directory; a started process is not a registered capability.
- Installing or wiring must not run a model or register a business session as a success signal. The first owned demo belongs to FAC-30, not this skill.

## 4. Unknown Runtime, plugin, trigger, task or App state

Never turn an unknown into a success or a retry. Verify against the original
authority:

| Unknown | Authoritative read | Rule |
|---|---|---|
| Runtime id or online state | `GET /api/v1/runtimes`; the installed provider's own status | Use only the id the provider declares. An empty directory is `runtime.not_configured`, not a failure. Do not guess a host or start a runner in Core. |
| Plugin identity/state | `GET /api/v1/plugins`; `plugins.json`; the original install path's `plugin.json` | A path that no longer parses stays visibly unavailable. Do not silently reinstall or re-enable it. |
| Trigger outcome (`unknown`) | `GET /api/v1/subscribers/<id>/triggers`, take `runtime_request_id`, query that Runtime's own `request_status` | The gateway never retries an unknown launch. Report the original request id; do not resend the event to make the check green. |
| Task / Core App store outcome | Reopen the original event, trigger and App record before concluding | An `amg_open`, read receipt or cleared badge is not business completion. |
| Harness wiring | `doctor` `harness` check plus `amg integrations --json` (FAC-26) | Installed on PATH is not wired. `amg setup <harness>` writes the claude-code/omp/pi/codex entry; `amg connect --output` writes a standalone MCP config. |

`doctor` exit 2 is a real finding. Fix the cited check or hand the human the exact
code; do not rerun until the report looks green.

## 5. Disk: whole-group cold backup and manual restore

AMG's data directory contains every authority needed to resume:

| Path (under `--data-dir`) | What it is | Backup must include |
|---|---|---|
| `amg.db`, `amg.db-wal`, `amg.db-shm` | SQLite indexes, subscriptions, event state, checkpoints | Yes, all three |
| `jetstream/` | Authoritative event bodies and sequence state | Yes, whole tree |
| `plugins.json` | Installed plugin paths and enabled bits | Yes |
| `apps/` (including `apps/inbox.json`) | App-owned state and receiver tokens | Yes; `inbox.json` is 0600 |
| `appstate/` (FAC-56) | Core App documents (`docs/`) and the lifetime `LOCK` | Yes, whole tree; `LOCK` is 0600 |
| `vault/` (FAC-34) | App vault metadata (`vault/vault.json`) | Yes, whole tree |
| `vault.key` (FAC-34) | App data key | Yes; 0600, treat the archive as a secret |

Also back up the `--config` file. Never back up only `amg.db`: the event bodies
and their sequence live in JetStream, and a SQLite-only restore loses them.

The helper archives that tree recursively as `data/`, plus optional `config/`
and `manifest.json`. There is no file allowlist, so new state directories are
covered automatically. It refuses a symlinked data dir or config and any
symlink, hardlink or special file inside the tree: a link cannot be restored
into a different directory without changing what it points at.

The archive is created as `<name>.tar.gz.partial` with O_EXCL and mode 0600 from
the moment it exists, then fsynced, renamed, and its parent directory fsynced,
so an interrupted run never leaves a readable partial. A `.sha256` sidecar is
written by the same rules, and file contents are read only to hash the config.
It never prints `vault.key` or any token.

### 5.1 Backup

```sh
# Plan only (default): no file is written.
python3 $H backup --data-dir /var/lib/amg --config /etc/amg/amg.json \
  --archive /secure/amg-backup-$(date +%Y%m%dT%H%M%SZ).tar.gz

# Apply: stops the owned server first, then archives the stable tree.
python3 $H backup --data-dir /var/lib/amg --config /etc/amg/amg.json \
  --archive /secure/amg-backup-20261026T000000Z.tar.gz \
  --pid <owned-serve-pid> --apply
```

- `--pid` is required when a gateway still owns that `--data-dir`. The helper
  reads `ps`, resolves each `amg serve` process's data dir in every form Go
  accepts — `-data-dir PATH`, `--data-dir PATH`, `-data-dir=PATH`,
  `--data-dir=PATH` — plus the default `.amg/data`, against that process's own
  cwd, and refuses to signal a PID that is not `amg serve` for this exact tree.
  Without `--pid`, a running owner is a hard error.
- A `ps` scan is not the cold proof by itself. Before archiving, the helper takes
  an exclusive `flock` on `<data-dir>/appstate/LOCK` — the same file the Core App
  engine locks for its lifetime — and holds it for the whole archive. A running
  engine makes that fail, even when its command line uses the default or a
  relative data dir. A process whose cwd cannot be read is refused as
  unresolved, never counted as stopped.
- A binary that predates `appstate/LOCK` holds no lifetime lock, so for it the
  `ps` scan is the only guard and cannot exclude a process started mid-archive.
  Keep the instance stopped for the whole command.
- It sends `SIGTERM` and waits; it never force-kills. Stop the unit/container
  yourself first when the service manager owns the process.
- The archive is a secret: it contains `vault.key` and `apps/inbox.json`. Store it
  with 0600 permissions and never attach it to a chat, log or commit.
- A user-instance data dir must be owned by the current user; a service-owned dir
  needs `--allow-foreign` while running as that service user. Do not chown or
  escalate across users.

### 5.2 Restore

```sh
# Plan only (default): verifies the checksum and manifest, writes nothing.
python3 $H restore --archive /secure/amg-backup-....tar.gz --data-dir /var/lib/amg \
  --config-out /etc/amg/amg.json

# Apply: in-place swap under the instance lock; keeps the old entries as
# <data-dir>.pre-restore-<stamp>.
python3 $H restore --archive /secure/amg-backup-....tar.gz --data-dir /var/lib/amg \
  --config-out /etc/amg/amg.json --pid <owned-serve-pid> --apply
```

- Verification finishes before anything moves: checksum, top-level members
  (`data/`, `config/`, `manifest.json` only), no link members, the manifest file
  list against the actual members by path and size, `file_count`/`total_bytes`,
  and the single config member's basename, size and hash. An empty, incomplete
  or link-bearing archive is refused, as is one whose config is only named by
  the manifest and missing from the archive.
- Apply extracts into a sibling temp directory, re-checks the extracted tree
  against the manifest, and sets 0700/0600 modes — only the owner execute bit
  survives, so plugin commands inside the data dir stay runnable. It then swaps
  the data dir's *contents* in place while holding the instance lock:
  `<data-dir>` and `<data-dir>/appstate/LOCK` keep their inodes, so an instance
  started mid-restore is refused by Core's own flock instead of acquiring a
  second lock on a new inode.
- `--config-out` is staged (0600, fsynced) before the swap, and the current
  config is copied to `<config>.pre-restore-<stamp>.bak` beside it: the old
  config stays available until the swap — parent fsync included — has fully
  succeeded. Any later failure rolls the data and the config back together, so
  a failed restore never leaves live data paired with an archived config. A
  rollback that cannot finish names both preserved paths under `recovery.data`
  and `recovery.config` in the error receipt, and success is not reported unless
  every step passed.
- Restore **does not start the gateway** and **calls no gateway API**. It never
  republishes stored events. Starting the gateway afterwards is a separate,
  explicit step: startup recovery indexes unindexed JetStream messages but records
  their triggers without delivering them, so an old backup is not replayed.
- After starting, prove the restore: `health`, `hello`, `status`/`doctor` when
  available, and compare the subscriber/App state you expect. A restore is not
  complete until those reads pass.

For a permanent failure, keep the `.pre-restore-*` tree the receipt names — and
the `<config>.pre-restore-*.bak` file when `recovery.config` names it — until the
human confirms the instance is good, then remove them in a separate approved step.

## 6. Network: local and hub

| Mode | Listener | Boundary |
|---|---|---|
| `local` (default) | `127.0.0.1:17890` | Trusted loopback. No authentication by design. |
| `hub` | A tailnet or private-LAN address | Still no authentication: the private network is the boundary. `hello.trusted_network` warns on any non-loopback listener. |

- Remote agents point `--url`/`AMG_URL` at the hub address. The hub must be
  reachable on the private network; opening a tailnet or public listener is a
  human decision.
- Never bind `0.0.0.0`, `::`, or a public interface because a command failed to
  connect. Fix the private route instead.
- `local` and `hub` differ only in deployment intent; both report `protocol` and
  no global management key. Do not infer authentication from `hub`.
- Tern/SSH targets: read host aliases, gateway URLs and credentials from the
  environment or the provider manifest (`AMG_TERN_SSH_*`, `AMG_GATEWAY_URL_*`,
  `AMG_REMOTE_GATEWAY_URL`). Never guess an IP, hostname or port. The environment
  entry points are documented in `skills/arcadia-coding` (Env) and the verify-amg
  skill; use those names as found, not as invented defaults.

## 7. Upgrade and restart

A patch upgrade is: verify the new artifact, replace the binary atomically, keep
the data directory, start the same service, then prove `health`, `hello` and
`doctor`. The reported `protocol` must stay `"1"`. Cross-protocol or major
downgrades are human-only and require a matching binary; never force an old
gateway onto newer state or the reverse.

Restart/deploy is a mutation. Proceed without a new question only when the
current task explicitly authorizes operating this demo/dev instance; otherwise
ask the human for the restart/deploy and name the exact command. Never edit the
user's systemd unit, compose file or shell profile as part of a restart.

## 8. Troubleshooting by doctor code

`amg doctor --json` exits 2 when any check is `fail`. Read the report; do not
mask it. `not_configured` is an intentionally absent feature, `unknown` is a fact
nobody could establish, and neither is success.

| Check / code | Action |
|---|---|
| `gateway.unreachable`, `gateway.timeout` | Check the process, listener and `--url`; start `amg serve` or correct the URL; retry with a larger `--timeout`. |
| `gateway.identity_unexpected`, `gateway.invalid_response` | The URL is not an AMG gateway. Fix `--url`. |
| `gateway.hello_missing` | Old binary without the hello probe. Upgrade. |
| `gateway.permission` | Supply the credential the boundary expects (`--token-file`) or use the trusted network; do not disable a check. |
| `gateway.protocol_unsupported`, `gateway.protocol_missing` | Gateway/CLI protocol mismatch. Upgrade both; a downgrade is human-only. |
| `gateway.mode_unknown` | Start with `--mode local` or `--mode hub` (or `AMG_MODE`). |
| `config.not_specified` | Pass `--config` to validate the real file; this is not a failure. |
| `config.invalid`, `config.unreadable` | Fix the JSON or path. Doctor reads the file and never rewrites it. |
| `config.plugin_missing` | Install the named plugin at that path or correct the path; do not drop the plugin to clear the warning. |
| `harness.not_selected` | Pass `--harness` or a registered `--session`. |
| `harness.unknown_id` | Use an id from `amg integrations --json` (FAC-26). |
| `harness.not_installed` | Run the registry's install command, then rerun doctor. |
| `harness.not_wired` | Wire with `amg setup <harness>` for claude-code/omp/pi/codex, or `amg connect --output` for a standalone config; an installed binary alone is not wired. |
| `harness.wiring_unverified`, `harness.issues` | Make the gateway reachable and resolve the reported detection issue, then rerun. |
| `runtime.not_configured` | No runtime plugin is installed. Install a provider; this is not a failure. |
| `runtime.disabled` | `amg plugin enable <plugin-id>`. |
| `runtime.offline` | Start the runtime host or read the reported error for that runtime. |
| `runtime.endpoint_missing` | Upgrade the gateway binary. |
| `triggers.no_identity` | Pass `--session` or `AMG_SESSION_ID`. |
| `triggers.failed` | Read the trigger error and its subscription runtime; resend the event only if delivery is still required. |
| `triggers.unknown` | Query the original `runtime_request_id` through that runtime's `request_status`; the gateway never retries. |
| `storage.not_specified` | Pass `--data-dir` (only measured for a loopback gateway). |
| `storage.remote_gateway` | Run on the gateway host with its path; a local path is not remote storage. |
| `storage.absent` | Start with that `--data-dir` or correct the path. |
| `storage.large` | Review `--retention` and prune expired state before the disk fills. |
| `storage.unreadable`, `storage.not_a_directory` | Fix the path and its permissions. |

## 9. M8 server deployment

Linux packaging is owned by `docs/development/server-packaging.md`, not duplicated
here. It owns directory ownership, `systemctl`/compose steps, port mapping and the
service-user cold-backup procedure, alongside `packaging/systemd/amg.service`, the
repository's `Dockerfile`, `compose.yaml` and its `package-server.sh` script (in the
repository's `scripts/` directory).

The deployment contract this skill relies on:

- `systemd`: run as the dedicated `amg` user, `--data-dir /var/lib/amg`,
  `--config /etc/amg/amg.json`, `--web-dir /usr/local/share/amg/web`, listener
  `127.0.0.1:17890`.
- `docker compose`: bind the host port to `127.0.0.1` only and keep the data
  volume; stop the container before copying or restoring the volume.
- Do not add a caching layer, scheduled monitor or sidecar broker. AMG's embedded
  JetStream has no external consumer to serve, and a second store would break the
  single-authority event model.

## 10. Verification and evidence

Run the helper's own tests first; they use only throwaway temp directories:

```sh
python3 -m unittest discover -s .agents/skills/amg-ops/scripts -p 'amg_ops_test.py'
```

They cover a real cold backup/restore round trip (data, modes, config, stable
`appstate/LOCK` inode), refusal of a running instance in each Go `--data-dir`
form (explicit space form, `--data-dir=PATH`, and the default `.amg/data`),
refusal while Core's `LOCK` is held, symlinked sources, config preflight,
joint data+config rollback — including a parent-fsync failure after the config
install and the two-path `recovery` receipt when a rollback cannot finish — a
`ps` scan failure returning a JSON receipt instead of a stack trace, all four
Go flag forms, partial-archive mode, malicious archive members (links, absolute
and traversal names, unexpected top-level members), incomplete or empty
manifests, config name/hash mismatch, and the hello protocol boundary.

Then run the disposable smoke after changing the helper, the gateway lifecycle
or the backup format:

```sh
make build
python3 .agents/skills/amg-ops/scripts/amg_ops.py smoke \
  --evidence-dir .amg/logs/amg-ops/run-$(date +%Y%m%dT%H%M%SZ)
```

It starts two ephemeral loopback gateways on OS-assigned ports and separate temp
data directories, never the user's instance. It proves: `/health` and hello
before and after, a real Inbox token and retained event survive a stop → whole-
group backup → restore → start cycle, the subscriber set is preserved, a running
instance and a held instance lock are both refused — the gateways are launched
as `amg serve --data-dir=PATH`, so that refusal is proven against the real
binary in the equals form — an executable in the data dir survives as 0700, the
archive is 0600, `vault.key` and `apps/inbox.json` are manifested as secrets and
the restored key is 0600, and no token appears in the report. It also records
whether `doctor`/`status` exist in the binary. Exit 0 with `"ok": true` is the
pass condition; `doctor`/`status` unavailable is reported as a FAC-24
dependency, not counted as a pass.

Evidence lives in the chosen directory: `smoke.json`, `gateway-a.log`,
`gateway-b.log`, and `backup.tar.gz` plus its `.sha256`. The archive is a secret;
do not publish the evidence directory or the archive. Delete the temp data trees
(the helper removes them unless `--keep`); never point either command at a real
gateway for this check.

Report each exercised path as verified, failed or not exercised. Keep the exact
commands, exit codes and report ids. Do not copy old pass counts, and do not claim
`doctor`/`status`, `amg setup` or Linux packaging until the corresponding FAC
branch is merged and actually exercised.
