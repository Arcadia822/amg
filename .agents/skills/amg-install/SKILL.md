---
name: amg-install
description: Install, connect, verify, or repair AMG (Agent Message Gateway) on one machine from this repository. Use when the user hands over the AMG repo URL or asks to install, set up, connect, check, or uninstall AMG, its local gateway, its MCP bridge, or a harness integration. Covers source build, local-mode gateway start, harness detection, per-harness setup, amg doctor verification, and the completion report. Excludes server/Hub deployment, subscriptions, App design, and business workflows.
license: MIT
---

# AMG install for an agent

Deliver a working single-machine AMG: one CLI, one loopback gateway, and one harness carrying AMG's own MCP or extension entry written through that harness's native mechanism. Stop at a verified connection. Messaging workflows belong to the behavior skill, not here.

Every command below exists in this repository's CLI. Step 2 tells you which optional commands your build actually has. Use the fallback when one is absent, and report the absence instead of presenting it as working.
Every AMG command is non-interactive: it never prompts, so never wait for one. Where a host needs approval or a reload, that is the human's step.


## Hard rules

| Rule | What it means |
|---|---|
| No accounts, keys, or join requests | AMG has no signup, account, or key issuance. A step that asks for one is not AMG. Stop. |
| Never print credentials | Pass a credential file path only. Never read a token file into the transcript, never inline a token in config args, commands, or the report. An Inbox token created later goes into a `0600` file you write yourself and is referenced by path with `--token-file`. |
| Never install missing software for the user | No global package installs, no OS package managers, no host restarts, no edits to the user's other configuration. Report the exact missing premise plus the harness registry's own install and verify commands. |
| Write only AMG-owned entries | `amg setup` records and backs up what it writes and refuses to overwrite foreign entries. A conflict is preserved, never forced. |
| Never invent identity | Take the host's authoritative session ID from the host. Throwaway session IDs are allowed only on the throwaway gateway used by `scripts/agent-install-check.sh`. |
| Recover once per failure | Fix one concrete cause and retry that step once. If it fails again, stop and report raw output. |
| Single machine only | Default is local mode on loopback. A remote URL is a Hub deployment the user owns; it is not part of this install. |

## Stop and ask the human

1. Several harnesses are detected, the user named none, and you cannot tell which host you run in.
2. The gateway URL is not loopback, or the target is a server or Hub deployment. The user must own it, confirm it, and supply the URL and any token file path.
3. `amg setup` reports `conflicts[]` or exits 3, `amg unsetup` would remove something AMG does not own, or a host entry differs from what AMG wrote.
4. `autonomy.setup` is `manual`, or the capability the step needs is `unverified` or `unsupported`.
5. The host needs a login, a tool-permission approval, or a restart only the user can perform.
6. A system prerequisite is missing: Go toolchain, free port, writable data directory.
7. Creating an Inbox token would require showing the token in the conversation.

## 0. Record preflight facts

```sh
uname -s
uname -m
go version
curl -fsS -o /dev/null http://127.0.0.1:17890/api/v1/hello
```

Record OS, architecture, Go version, and whether an AMG gateway already answers on the default port. A source build needs Go 1.27 or newer.

## 1. Get the CLI

No binary is released or committed at this milestone, so build from the checkout with Go 1.27 or newer.

```sh
REPO=/absolute/path/to/checkout  # one variable, quoted at every use: the path may contain spaces
cd "$REPO" || exit 1             # stop here; otherwise the build runs in the current directory
make build                       # or: go build -o bin/amg ./cmd/amg
AMG_BIN="$REPO/bin/amg"
"$AMG_BIN" help                  # must exit 0
```

Keep the checkout. `amg setup omp` and `amg setup pi` copy extension sources from the first `extensions` directory found: `--extension-source`, then `AMG_EXTENSION_SOURCE`, then beside the binary (`<dir of amg>/extensions`, `<dir of amg>/../extensions`), then `$PWD/extensions`. A binary at `$REPO/bin/amg` therefore resolves `$REPO/extensions`; when it lives elsewhere, pass `--extension-source "$REPO/extensions"`. Missing sources fail with exit 1 naming the prerequisite, never a partial install. The gateway serves the UI from `$REPO/web`, so pass `--web-dir "$REPO/web"` when serving from elsewhere. If the binary later moves, rerun setup so the recorded entry points at the new path.

## 2. Probe capabilities

```sh
"$AMG_BIN" help
```

| Command in help | Use it for | Absent, use this fallback |
|---|---|---|
| `integrations` | authoritative harness detection | binary presence probe |
| `setup`, `unsetup` | write and remove AMG's own harness entry | `amg connect` standalone config, `claude-code` only; every other harness stops in step 5 |
| `doctor` | one-shot diagnosis | hello probe plus `amg connect` plus `amg tool` |
| `status` | identity snapshot for the report | omit it and say so |
| `config mcp show` | print the MCP fragment without writing | omit it and say so |

The optional commands belong to the harness-registry, setup/unsetup and doctor capabilities; an older checkout may lack them. Report the missing capability instead of presenting it as working. A fallback yields a working connection only for a harness that can consume its output; today that is `claude-code` alone, so for every other harness a missing `setup` command keeps step 5's fallback branch blocked.

## 3. Start the gateway in local mode

```sh
mkdir -p "$HOME/.amg/data"
nohup "$AMG_BIN" serve --data-dir "$HOME/.amg/data" \
  --listen 127.0.0.1:17890 --web-dir "$REPO/web" \
  >"$HOME/.amg/serve.log" 2>&1 &
```

Verify from outside the process.

```sh
curl -fsS http://127.0.0.1:17890/api/v1/hello
```

Require `name=amg`, `mode=local`, `protocol=1`, and the loopback sentence in `trusted_network`. If hello already answers with `name=amg`, reuse that gateway and do not start a second one. If the log announces a non-loopback address, stop: that is a Hub decision, not this install.

`nohup` survives the shell you launch from. It is not a managed service, so a reboot or session cleanup can still end it. Tell the user which applies, and use the OS service manager when they want it permanent: the repository ships a systemd unit at `packaging/systemd/amg.service` (dedicated `amg` user, `/var/lib/amg`, `/usr/local/bin/amg`). Durable operation, upgrade, backup and restore belong to `.agents/skills/amg-ops/SKILL.md`.

## 4. Detect the harness

Preferred.

```sh
"$AMG_BIN" integrations --json
```

Read per entry: `id`, `detected.installed`, `detected.binary_path`, `autonomy.setup`, `access_mode`, `install`, `verify`, `evidence.status`.

Fallback when `integrations` is absent.

```sh
for b in claude omp pi codex dsh cursor hermes-agent openclaw; do command -v "$b"; done
```

Choose in this order: the host you are running in when known, then the single installed harness, then ask. `autonomy.setup=manual` means AMG has no verified write path for it: report `install.instructions` and `verify.command`, write nothing.

Missing harness: report it as a missing premise with the registry's own install command, the evidence status, and the exact verify command. Do not install it, do not restart anything, and end this branch.

## 5. Connect the harness

Preferred, and taught only when step 2 shows `setup` in `help`: preview first, then commit. Show the planned changes before touching the user's real host configuration. When `setup` is absent, skip this block without emulating it and go to the fallback below, which stops for every harness except `claude-code`.

```sh
"$AMG_BIN" setup <harness> --dry-run --json --url "http://127.0.0.1:17890"
"$AMG_BIN" setup <harness> --json --url "http://127.0.0.1:17890"
```

What setup writes, as implemented in this checkout:

| Harness | Entry | Shape |
|---|---|---|
| `claude-code` | `<config-root>/.claude.json`, pointer `mcpServers.amg` | stdio MCP running `amg mcp --url ... --harness claude-code --session-env CLAUDE_CODE_SESSION_ID` |
| `omp`, `pi` | `<config-root>/.omp/agent/extensions/amg/`, `<config-root>/.pi/agent/extensions/amg/` | extension package holding `package.json`, `index.ts`, `lib/<host>/index.ts` and `lib/shared/hints.ts`; no host JSON is edited |
| `codex` | none | prints the exact `codex mcp add amg ...` command for the user to run |
| `dsh`, `cursor`, `hermes`, `openclaw` | none | `manual` steps from the registry |

`<config-root>` defaults to `$HOME`, or `CLAUDE_CONFIG_DIR` for `claude-code`. `<state-dir>` defaults to `$HOME/.amg/setup`, or `AMG_SETUP_STATE_DIR`; it holds the ownership records and backups, so `amg unsetup` needs the same one the install used. Pass `--config-root` and `--state-dir` only in tests. `--token-file <path>` records the path, never the secret.

Exit codes: `0` installed, unchanged, or nothing to do; `2` usage; `3` conflict with a preserved foreign entry; `4` manual-only harness; `1` error. `status` is one of `installed`, `unchanged`, `dry-run`, `removed`, `noop`, `conflict`, `manual`. `changes[]` names every path and pointer written; `backups[]` lists the copies kept under the state dir.

Inspect without writing. `claude-code`, `omp` and `codex` have a fragment; a host without an MCP client prints `supported: false` with `reason` and `alternative` and exits 4.

```sh
"$AMG_BIN" config mcp show --host <harness> --json --url "http://127.0.0.1:17890"
```

Fallback when `setup` is absent, and only for `claude-code`. This touches no host configuration.

```sh
"$AMG_BIN" connect --harness claude-code --session <real-session-id> \
  --workspace <workspace-path> --url "http://127.0.0.1:17890" \
  --output <config-path> [--token-file <path>]
```

`connect` checks the gateway, verifies or registers the real session, probes `amg_apps`, then writes a `0600` config with `O_EXCL`. Identical config is kept; different config is refused. Carry its `binding`, `query_probe`, `missing`, and `next_steps` into the report.

`connect` emits one artifact: a Claude `mcpServers` file whose `next_steps` run `claude --mcp-config … --resume …`. Claude Code is the only harness here that consumes it directly: `omp` and `pi` take an extension package, and `codex` takes `codex mcp add`. For any other harness this fallback is a blocked branch, not a connection. Treat the missing `setup` capability as the blocking premise, write nothing, report it, and stop. Never reshape the file into another host's format by hand, and never report that harness as connected.

## 6. Verify

Preferred.

```sh
"$AMG_BIN" doctor --json --url "http://127.0.0.1:17890" \
  --session <session-id> --harness <harness> --data-dir "$HOME/.amg/data"
```

Require `summary.fail == 0`. Exit 2 means at least one check failed. Exit 1 means the command itself failed. Keep the raw JSON.

Fallbacks. The `connect` report must show `query_probe: ok ...`, and this must return the app list.

```sh
"$AMG_BIN" tool amg_apps --session <session-id> --json '{}' --url "http://127.0.0.1:17890"
```

must return the app list. To prove the stdio bridge itself, exchange `initialize`, `tools/list`, and `tools/call amg_apps` with `"$AMG_BIN" mcp --url ... --session ...`. `scripts/agent-install-check.sh` does exactly that.

Loaded is not configured. Setup or connect prepares the host's configuration. The host must reload (restart, or `/mcp`), the user approves the `amg` server and its tools, and a real in-host `amg_apps` call succeeds. Until that call happens, report `configuration ready, not loaded` and keep the item in `missing`.

## 7. Hand off

The AMG behavior skill lives in a separate milestone, so `.agents/skills/amg/SKILL.md` may be absent from this checkout. When it is present, load it and continue there with messaging work. When it is absent, say so and stop: do not reconstruct messaging or business steps from the tool surface, and do not report them as verified. The tool surface is self-describing through `GET /api/v1/tool-schemas`, with `amg_apps` as the entry tool; it is reference material, not a substitute skill. Subscriptions, Apps, and Inbox belong to the behavior skill. Keep `configuration ready` and `loaded and end-to-end verified` as separate statements through the handoff: a host that reloaded but has not completed a real in-host `amg_apps` call is still only `configuration ready`.

## Report contract

Report these, in order, from facts you observed.

1. OS and architecture, Go version or reused binary version, `AMG_BIN` path.
2. Gateway URL, mode, data directory, log path, and how long the process survives.
3. Harness id, `evidence.status`, `autonomy.setup`, and why you chose it.
4. Written paths and pointers, backups, and what was deliberately not written.
5. `amg doctor` raw JSON and exit code, or the `connect` and `tool` evidence when doctor is absent.
6. `configuration ready` and `loaded and end-to-end verified`, stated separately.
7. Missing premises, conflicts, and the next human action.
8. `Credentials: none printed.` plus the token file path when one is referenced, never the value.
9. Commands actually run with their exit codes. Do not report checks you did not run.

## Rerun, resume, remove

- Gateway: hello answers, reuse it.
- `amg setup`: rerun is idempotent and reports `unchanged`. Conflicts are preserved and reported.
- `amg connect`: identical config is kept, different config is refused and never overwritten.
- `amg unsetup <harness>`: removes only entries AMG still owns byte for byte. Drift becomes a conflict and is preserved. `--dry-run` first.
- Failed step: fix the cause, rerun that step only. One automatic retry, then report.

## Self-test

From the repository root.

```sh
bash .agents/skills/amg-install/scripts/agent-install-check.sh
```

The script builds a throwaway binary, starts a throwaway gateway on an OS-assigned free port (`AMG_CHECK_PORT=<port>` pins it instead), and exercises hello, `connect`, `tool`, the stdio MCP handshake, and, when the build has them, `doctor`, `integrations`, `setup`, and `unsetup` against temporary config roots and a temporary state directory. It talks only to the gateway it started: the URL is read from that process's own log while the process is alive, and a pinned port that is not free fails the check before any request is sent. It never touches the `$HOME` AMG data directory or the user's harness configuration.
