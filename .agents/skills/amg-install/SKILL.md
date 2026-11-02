---
name: amg-install
description: Install, connect, verify, repair, or remove AMG (Agent Message Gateway) on one machine from this repository. Use only when the request names AMG or its gateway URL, or hands over this AMG checkout, and asks to install, connect, check, diagnose, repair, or remove it — the CLI, the persisted gateway address, its MCP bridge, or one harness integration for it. Covers source build, local-mode gateway start, gateway persistence with amg connect <url>, per-harness amg setup, amg doctor diagnosis, the in-host tool proof, the completion report, and the local-versus-Hub deployment decision. Excludes installing a harness on its own, unrelated MCP or agent configuration, executing server deployments, opening listeners, subscriptions, App design, and messaging workflows.
license: MIT
---

# AMG install for an agent

Deliver a working single-machine AMG: the CLI, one persisted gateway address, and one harness carrying AMG's own entry through that harness's native mechanism. Stop at a connection the host itself has proved; messaging workflows belong to the behavior skill.

The CLI is the only authority for machine state: read its JSON reports, never hand-edit a host file or the client config, and never infer a harness's state from files you found yourself.

Three statements, never merged in a report:

| Statement | Produced by | Proves |
|---|---|---|
| `configuration ready` | `amg setup` report | AMG's owned entry exists on disk |
| `gateway verified` | `amg doctor --json --harness <id>` | the address answers AMG hello with `protocol` `"1"`, and doctor's `harness` check cites the host's detection facts and any session that host registered. Doctor reads neither the entry `amg setup` wrote nor the host's loaded tool list, so it reports `harness.not_wired` until the host itself registers. |
| `loaded and used` | a tool call from inside the reloaded host session | the host loaded AMG's current tool list and AMG answered |

Only the third is a working connection: the running host read its configuration at startup, before `amg setup` wrote. A `harness.not_wired` warn right after setup is expected, not a failure.

## Hard rules

| Rule | What it means |
|---|---|
| No accounts, keys, or join requests | AMG has no signup, account, or key issuance. A step that asks for one is not AMG. Stop. |
| Never print credentials | `--token-file` on `connect` and `setup` records the absolute path, never the secret. Never read a token file into the transcript, and never inline a token in args, commands, or the report. |
| Never install missing software for the user | No global installs, OS package managers, host restarts, or edits to other configuration. Report the missing premise plus the registry's own install and verify commands. |
| Write host entries only through `amg setup` | It records and backs up what it writes and refuses to overwrite foreign entries. A conflict is preserved, never forced, and no other host setting is reordered or reformatted by hand. |
| Never invent a session | `amg connect <url>` connects the client and registers nothing. Take a session id only from the host that published it (`CLAUDE_CODE_SESSION_ID` in Claude Code, the id Codex hands its hook) and pass it only where needed; `amg doctor` needs none. Throwaway ids belong to the self-check's throwaway gateway. |
| Recover once per failure | Fix one concrete cause and retry that step once. If it fails again, stop and report raw output. |
| Single machine only | Local loopback by default. A non-loopback URL is a Hub the user owns: confirm `name`, `mode`, `protocol` through hello, connect as an existing client, and never start, redeploy or re-listen it here. |

## Stop and ask the human

1. Several harnesses are detected, the user named none, and you cannot tell which host you run in.
2. The deployment decision returns `stop_version_boundary`, or `ask_user` whose subject is a server move the user has not approved. A gateway URL the user supplied, or the address `AMG_URL` or the client config already names, is authorization to connect as an existing client: verify it and continue without asking. Ask only when no gateway target is established, or the choice is whether to deploy a server.
3. `amg setup` reports `conflicts[]` or exits 3, `amg unsetup` would remove something AMG does not own, or a host entry differs from what AMG wrote.
4. `autonomy.setup` is `manual`, or the capability the step needs is `unverified` or `unsupported`.
5. The host needs a login, a hook-trust or tool-permission approval, or a restart only the user can perform.
6. A system prerequisite is missing: Go toolchain, free port, writable data directory.
7. Creating or referencing an Inbox token would put the token into the conversation.

## Deployment decision: local by default, ask before any server move

Run the read-only preflight before you start, connect, or reuse a gateway.

```sh
python3 .agents/skills/amg-install/scripts/deployment-preflight.py
```

The JSON reports host facts, the hello identity, and `gateway.url_source` using step 5's address precedence. It reads only the client config's `url` and `token_file` path, never the token. An invalid configured URL exits 2 without probing another address or echoing the rejected value. Nothing is written. When the user names the gateway, pass it as `--url <address>`: the report then shows `url_source=flag`, and `gateway.url` is the address every later step targets. Decisions:

| `decision` | Meaning | What you do |
|---|---|---|
| `local_default` | No strong signal, or the loopback address answers AMG hello in `mode=local`. | Continue from step 0. Reuse an answering gateway instead of starting a second one. |
| `existing_hub_client` | The address answers `name=amg` with `mode=hub` or is not loopback; `mode` and `protocol` come from that hello. | The user's Hub already runs: persist it with `amg connect <url>` in step 5, install the host entry in step 6, then verify in step 7. Start nothing, restart nothing, create nothing. |
| `ask_user` | A strong signal, listed in `reasons[]`. | State the reasons and ask whether to prepare a server deployment. This gates the server move only: a gateway the user named, or one `AMG_URL`/the client config already points at, is verified and connected as an existing client without waiting. |
| `stop_version_boundary` | hello answered `name=amg` with `protocol` other than `"1"`. | Report the raw hello fields and stop; a version boundary is a stop, not a tuning knob. |

Strong signals include multi-machine/team use, headless Linux with online peers, a configured remote target, or an always-on Hub. They gate a new server deployment, not connecting to a target already selected by the user or client config. A failed hello is a connection failure, never permission to deploy a replacement.

Before preparing a server deployment, read [references/server-deployment.md](references/server-deployment.md) for packaging, systemd/compose, cold backup, restore and boundaries. Use only the user's Env source or explicitly named directory for candidates; never guess hosts or scan credentials. Opening a listener, installing a daemon and creating cloud resources require their own authorization. Single-node only; embedded JetStream does not replicate.

## 0. Record preflight facts

Record from that same JSON rather than a second probe: `host` (`os`, `arch`, `headless_linux`), `tools.go`, `client_config`, and `gateway` (`url`, `url_source`, `loopback`, `status`, hello fields). A hello that did not answer is a recorded fact, not an error. A source build needs Go 1.27 or newer.

When `gateway.url_source` is `env` and `client_config.url` names a different address, `AMG_URL` is what the CLI would use without a flag and the client config holds what was persisted earlier: record both, say which address this run selected, and treat the other as stale rather than merging the two. A `persisted` gateway whose `status` is not `ok` and whose `warnings` carry `persisted_loopback_target_not_answering` is a stopped gateway at that address, not a reason to fall back to the default port.

Probe nothing here: a hardcoded `127.0.0.1:17890` would test a different gateway whenever the persisted address wins.

## 1. Get the CLI

No binary is released or committed at this milestone, so build from the checkout with Go 1.27 or newer.

```sh
REPO=/absolute/path/to/checkout  # one variable, quoted at every use: the path may contain spaces
cd "$REPO" || exit 1             # stop here; otherwise the build runs in the current directory
make build                       # or: go build -o bin/amg ./cmd/amg
AMG_BIN="$REPO/bin/amg"
"$AMG_BIN" help                  # must exit 0
```

`amg setup` uses explicit `--extension-source`, `AMG_EXTENSION_SOURCE`, shipped sources beside the binary, or its embedded assets. An invalid explicit source fails; never hand-copy extension files into a host. Serve the UI with `--web-dir "$REPO/web"`. If the binary moves, rerun setup so the recorded entry follows it.

## 2. Confirm the build carries the install contract

```sh
"$AMG_BIN" help
```

The install flow needs all three: URL-form `amg connect <url>`, `amg setup <harness>`, and `amg doctor --json --harness <id>`. If `connect` only shows `--harness --session --workspace --output`, the build predates the install contract: rebuild from a checkout that has it, report that, and stop. Do not rebuild this workflow out of the single-session export; that command still exists for one-off session files and is not a fallback.

## 3. Start the gateway in local mode

Start it at the address the preflight resolved, never at a fixed port: `$GW_URL` is that report's `gateway.url` (a persisted address may carry a path prefix), and `$GW_LISTEN` is its `host:port`.

```sh
GW_URL="<gateway.url from the preflight report>"
GW_LISTEN="<host:port of $GW_URL>"
mkdir -p "$HOME/.amg/data"
nohup "$AMG_BIN" serve --data-dir "$HOME/.amg/data" \
  --listen "$GW_LISTEN" --web-dir "$REPO/web" \
  >"$HOME/.amg/serve.log" 2>&1 &
```

Verify from outside the process.

```sh
curl -fsS "$GW_URL/api/v1/hello"
```

Require `name=amg`, `mode=local`, `protocol=1` and the loopback sentence in `trusted_network`. If hello already answers with `name=amg`, reuse that process and start nothing.

- `$GW_URL` is loopback, carries no path prefix, and is silent — including a persisted address such as `127.0.0.1:19000` whose gateway was stopped, which the preflight's `persisted_loopback_target_not_answering` warning names: start the gateway with `--listen "$GW_LISTEN"`. That restores the address `setup` and `doctor` resolve. Never substitute `127.0.0.1:17890` and never re-point the client config to a port this step picked: a second gateway on the default port splits the flow from the target it selected.
- `$GW_URL` is not loopback, or hello reports `mode=hub`: start, restart and re-listen nothing; this is the `existing_hub_client` branch.
- `$GW_URL` carries a path prefix, or `--listen "$GW_LISTEN"` fails because another process owns the port or lacks permission: nothing here can serve that exact address. Report that `$GW_URL` could not be restored and stop; do not move to a free port.
- A listen address in `serve.log` other than `$GW_LISTEN` is not the process this step started: report it and stop.

`nohup` survives the launching shell but not a reboot or session cleanup. Say which applies; for durability use the shipped `packaging/systemd/amg.service`, and let `.agents/skills/amg-ops/SKILL.md` own upgrade, backup and restore.

## 4. Detect the harness

```sh
"$AMG_BIN" integrations --json
```

Read per entry: `id`, `detected.installed`, `detected.binary_path`, `autonomy.setup`, `access_mode`, `install`, `verify`, `evidence.status`.

Choose in this order: the host you are running in when known, then the single installed harness, then ask. `autonomy.setup=manual` means no verified write path: report `install.instructions` and `verify.command`, write nothing. An uninstalled harness is a missing premise: report its registry install and verify commands, install nothing, restart nothing, and end this branch. `amg setup` never checks that the host binary exists, so this step is what establishes the host.

## 5. Persist the gateway address

```sh
"$AMG_BIN" connect "$GW_URL" --json
```

`$GW_URL` is the address this flow selected: the preflight's `gateway.url`, or the address the user named for an `existing_hub_client`. Persisting that one, not whatever `AMG_URL` happens to hold, is what keeps the client config, the host entry and `doctor` on one gateway.

`connect` verifies `GET /api/v1/hello` (`name=amg`, protocol `1`) and performs the gateway's read-only tool discovery before writing anything. It then persists `url` in AMG's client config (`~/.amg/client.json`, or the file named by `AMG_CLIENT_CONFIG`); never edit that file by hand.

- It registers no session and mints no identity. `--token-file <path>` stores the absolute path, never the token.
- A non-zero exit means nothing was persisted; report raw stdout and stderr and stop. A foreign service or a protocol mismatch is a stop, not a retry loop.
- Address precedence in the CLI is `--url` flag, then `AMG_URL`, then the persisted client address, then `http://127.0.0.1:17890`. The persisted address alone therefore does not pin the flow: a leftover `AMG_URL` outranks it. Pass the selected address explicitly as `--url "$GW_URL"` on every `setup` and `doctor` call in steps 6 and 7 — the explicit flag wins, and an environment value must never silently replace it. Do not edit `AMG_URL` to compensate.
- For `existing_hub_client` this is the whole gateway step: the URL and any token file come from the user, no listener is opened, nothing is restarted.

Carry the report's gateway identity (`name`, `version`, `protocol`, `mode`, `trusted_network`) into the final report; on a non-loopback gateway, `trusted_network` is the no-authentication warning.

## 6. Install AMG's entry into the host

```sh
"$AMG_BIN" setup <harness> --url "$GW_URL" --dry-run --json
"$AMG_BIN" setup <harness> --url "$GW_URL" --json
```

`setup` resolves `--url`, then `AMG_URL`, then the persisted address, so `--url "$GW_URL"` is what keeps the entry on the address this flow selected even when `AMG_URL` names another gateway. The report's `gateway_url` must equal `$GW_URL`; anything else means the host entry points at a different gateway — stop and report the mismatch instead of continuing.

`--dry-run` is offline: it reports the planned writes without touching a file or contacting the gateway.

Show the plan before committing: `changes[]` (`action`, `path`, `pointer`) and `backups[]`. Then run the real command and keep its JSON.

| Harness | AMG entry | What the report must show |
|---|---|---|
| `omp`, `pi` | extension package the host discovers at startup | `changes[]` naming the owned extension files; `status` `installed` or `unchanged` |
| `codex` | AMG's MCP server entry plus its hook/bridge files inside the Codex config root | `changes[]` naming the config member and every owned file |
| `claude-code` | `mcpServers.amg` in `<config-root>/.claude.json` | `changes[]` naming that member |
| `dsh`, `cursor`, `hermes`, `openclaw` | nothing: no verified write path | `status=manual`, exit 4, install and verify steps from the registry |

- Prompt guidance ships inside that host-native artifact and is ownership-recorded with it. Never write `AGENTS.md`, `APPEND_SYSTEM.md`, `CLAUDE.md` or any host prompt file yourself; if `changes[]` shows none, say so instead of improvising.
- Exit codes: `0` installed, unchanged, or nothing to do; `2` usage; `3` a conflict with a preserved foreign entry; `4` manual-only harness; `1` error. `status` is one of `installed`, `unchanged`, `dry-run`, `removed`, `noop`, `conflict`, `manual`.
- Use the CLI's default config root: `CODEX_HOME` or `$HOME/.codex` for Codex; `CLAUDE_CONFIG_DIR` or the home layout for Claude; the home layout for OMP/pi. `AMG_SETUP_STATE_DIR` or `$HOME/.amg/setup` holds ownership records and backups; unsetup needs that same state directory. Override roots only for isolated checks.
- A conflict, or an entry that differs from what the record says AMG wrote, is a stop: preserve it and let the user decide.

## 7. Verify

```sh
"$AMG_BIN" doctor --json --harness <harness> --url "$GW_URL"
```

`doctor` resolves the address the same way and needs the same explicit `--url`; its `gateway.url` must equal `$GW_URL`. A pass against another address proves that address, not this install.

No `--session` is required. Exit `1` is an invocation error; exit `2` means inspect failed checks. Resolve failures before claiming gateway verification. Before the host reloads, `harness.not_wired` alone means configuration is ready but not loaded: report that state and continue with the reload/proof below. Keep the JSON and preserve `warn`, `unknown` and `not_configured` as observed.

Doctor proves only its listed checks. It does not prove the running host loaded the entry or tools.

Then the host must reload, and the proof must come from that reloaded session:

| Harness | Reload (the human's step) | Proof, run inside the host session |
|---|---|---|
| `omp`, `pi` | restart the host; extensions load at startup | the tool list contains `amg_apps` and calling it returns the app list |
| `codex` | start a new session; accept the hook-trust prompt if the host shows one | the AMG server's `amg_apps` call returns the app list |
| `claude-code` | restart, then `/mcp` shows `amg`; approve the server and its tools | the same `amg_apps` call returns the app list |

- The `omp` and `pi` extension registers the gateway's tool list minus `amg_wait`, which those hosts inject themselves. A missing `amg_wait` is expected, not a failed load, and you never instruct a call to it from them.
- A shell call such as `amg tool amg_apps --session <host-published-id>` proves the gateway and that session, not a loaded host. Use only an id the host published; never mint one to pass a check.
- If this process is not the reloaded host session, the proof is unavailable: report `configuration ready, not loaded`, name the restart and approval as the next human step, and claim nothing.

## 8. Demonstrate the roundtrip

Only after a real in-host `amg_apps` call. The gated demo, its host modes and its pass condition live in [ROUNDTRIP-DEMO.md](ROUNDTRIP-DEMO.md); run it from the repository root with `--url "$GW_URL"`. It adds the end-to-end message: delivered, read and answered by the loaded host.

## 9. Hand off

The behavior skill is `.agents/skills/amg/SKILL.md`: load it and continue there with messaging work. If it is absent, say so and stop; do not reconstruct messaging steps from `GET /api/v1/tool-schemas` (`amg_apps` is the entry tool) or report them as verified. Subscriptions, Apps and Inbox belong to it.

## Report contract

Report these, in order, from facts you observed:

1. OS and architecture, Go version or reused binary version, `AMG_BIN` path.
2. Gateway address and its source (`flag`, `env`, `persisted`, `default`), the `--url` value passed to `setup` and `doctor`, mode, data directory, log path, process lifetime.
3. Harness id, `evidence.status`, `autonomy.setup`, and why you chose it.
4. Client config path, whether it was readable, the persisted address it holds, and a referenced token file path — never its value.
5. `amg setup` status, written paths and pointers, backups, conflicts, and what was deliberately not written.
6. `amg doctor` raw JSON and exit code, with `gateway.url` equal to the selected address.
7. `configuration ready`, `gateway verified`, and `loaded and used`, stated separately, each true or explicitly not observed.
8. Missing premises and the next human action: restart or reload, hook-trust or tool approval.
9. `Credentials: none printed.`
10. The deployment decision (`local_default`, `existing_hub_client`, `ask_user`, or `stop_version_boundary`) and the raw preflight JSON behind it.
11. Commands actually run with their exit codes. Do not report checks you did not run.

## Rerun, resume, remove

- Gateway: hello answers, reuse it.
- `amg connect <url>`: verification runs first, so a failure leaves the previous client config intact; the same address is idempotent, and a different one re-points only after it verifies. A re-point moves where later `setup` and `doctor` look, so say so and carry the new address into their `--url`.
- `amg setup`: rerun is idempotent and reports `unchanged`. Conflicts and drift are preserved and reported.
- `amg unsetup <harness>`: removes only entries AMG still owns byte for byte; drift becomes a preserved conflict. `--dry-run` first, and it touches one host only.
- Failed step: fix the cause, rerun that step only. One automatic retry, then report.

## Self-test

From the repository root.

```sh
bash .agents/skills/amg-install/scripts/agent-install-check.sh
```

The script builds a throwaway binary, starts a throwaway gateway on an OS-assigned port (`AMG_CHECK_PORT` pins it), and drives the contract against temporary roots only (`AMG_CLIENT_CONFIG`, `CLAUDE_CONFIG_DIR`, `--config-root`, `--state-dir`). It asserts: `connect <url>` persists with no session and is idempotent; a failed connect persists nothing; the preflight resolves the persisted address as `url_source=persisted`, reports the token file path and never its contents, rejects a credential-bearing address without echoing it, keeps a persisted address's `;params` path, and names a silent persisted loopback target as the address to restore instead of the default port; `setup` without `--url` bakes the persisted address into the `claude-code`, `omp` and `codex` entries; the installed claude-code entry completes the stdio handshake; the installed omp package resolves every relative import; `doctor --harness` runs with no session; `unsetup` removes only owned entries. It never touches the real data directory, client config or host configuration. A build without URL-form `connect` fails the first check rather than testing another flow.

The preflight proves its own branches: `--expect local_default` with a loopback gateway running and again with every gateway stopped, `--expect existing_hub_client` with `AMG_URL` at a hub-mode gateway, and `--expect ask_user` with a remote gateway variable set. A structural validator (`quick_validate.py`) checks format only; it is not evidence about those branches, and no test greps this file for policy.
