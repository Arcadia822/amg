# amg-install specification

## Intent

An agent handed this repository installs AMG on one machine without a human walkthrough: persist one gateway address, let the CLI write each harness's own entry through that harness's native mechanism, and prove that the reloaded host really calls AMG's tools. Configuration, gateway reachability and a loaded host are separate statements, and the skill never promotes one into another.

## Scope

In scope:

- Source build of the CLI, local-mode gateway on loopback, and reuse of an already answering gateway.
- Gateway persistence with `amg connect <url>`, then per-harness `amg setup` for `omp`, `pi`, `codex` and `claude-code`, plus the registry's manual branch for `dsh`, `cursor`, `hermes` and `openclaw`.
- `amg doctor` diagnosis, the host reload requirement, the in-session `amg_apps` proof, the roundtrip demo gate, and removal with `amg unsetup`.
- The deployment decision gate: `local_default`, `existing_hub_client`, `ask_user`, `stop_version_boundary`.

Out of scope:

- Executing a server deployment, opening a non-loopback listener, installing a daemon, OS packages, or anything on another machine.
- Subscriptions, App design, and messaging behavior, which belong to `.agents/skills/amg/SKILL.md`.
- Hand-editing a host's configuration or AMG's client config; the preflight reads only that file's fixed top-level `url` (normalized with the CLI's own rules) and the `token_file` path, never the token.
- Inventing a session id, an account, a key, or a join request.

## Users And Trigger Context

- Primary users: an agent running inside or beside an AMG-supported harness, asked to install, connect, repair, diagnose, or remove AMG.
- Common requests: "install AMG", "connect this gateway URL", "set up AMG for codex", "why does my host not see the AMG tools", "remove AMG from claude code".
- Should not trigger for: designing subscriptions or Apps, deploying a shared server, general MCP or agent-configuration questions, or running messaging workflows.

## Runtime Contract

- Required first actions: run the deployment preflight, record OS/architecture/Go, and confirm the build carries `amg connect <url>`, `amg setup` and `amg doctor`.
- Required outputs: the report contract in `SKILL.md`, with `configuration ready`, `gateway verified` and `loaded and used` reported separately and each one either true or explicitly not observed.
- Non-negotiable constraints: no accounts, no printed credentials, no software installation, host writes only through `amg setup`, no minted session id, one retry per failure, single machine only.
- Bundled files used at runtime: `SKILL.md`; `references/server-deployment.md` (server branch only); `ROUNDTRIP-DEMO.md` (step 8); `scripts/deployment-preflight.py` (decision gate); `scripts/agent-install-check.sh` (self-test).

## Source And Evidence Model

Authoritative sources:

- CLI surface, flags, exit codes and report schemas: `cmd/amg/{main,connect,setup,doctor,status,integrations}.go`.
- Ownership, backup, dry-run, conflict and extension-layout behavior: `internal/harness/setup/*`, `internal/harness/{registry,detector}.go`.
- Published contracts: `docs/development/{agent-connect,doctor,harness-capabilities,install-roundtrip-demo,server-packaging}.md`.
- Host behavior: `extensions/{omp,pi,shared}` for tool registration and injection, `extensions/codex` for hook-based session identity, `plugins/claude` for the native plugin path.
- Gates: `scripts/agent-install-check.sh` and `scripts/install-roundtrip-demo.sh`.

Useful improvement sources:

- positive examples: a clean install on a machine with no AMG entry, and a rerun that reports `unchanged`.
- negative examples: a build without the URL-form `connect`, a foreign `mcpServers.amg` entry, a host that reloaded but never calls `amg_apps`.
- feedback: Linear FAC-368/FAC-369, conflict and drift reports from real installs, roundtrip failures.

Data that must not be stored: tokens or any credential value, real home-directory paths in skill text, customer or third-party identifiers.

## Reference Architecture

- `SKILL.md` holds the whole workflow: hard rules, stop conditions, deployment decision, steps 0-9, report contract, rerun/removal, self-test.
- `references/` holds one routed leaf: `server-deployment.md`, opened only when the user chooses a server.
- `scripts/` holds the read-only preflight and the install self-check. There are no assets and no evidence directory.
- `SPEC.md` and `SOURCES.md` are maintenance-only and never loaded at runtime.

## Validation

- Lightweight: `quick_validate.py` structural check, plus `bash -n` and `py_compile` for the two scripts.
- Deeper: `scripts/agent-install-check.sh` against a built binary that carries the FAC-368 CLI contract, including the preflight's persisted-address resolution and its credential rejection.
- Holdouts: install into a host that already has an AMG entry (must report `unchanged`); a host with a foreign `mcpServers.amg` (must exit 3 and preserve it); a machine with no harness installed (doctor's harness check may fail; the skill must not claim a connection).
- Acceptance gates: `doctor` reports `summary.fail == 0`; the reloaded host completes a real `amg_apps` call; the roundtrip demo ends `replied` with matching nonces and `cleanup.complete=true`.

## Known Limitations

- `doctor` cannot prove a loaded host; only the host's own tool call can.
- No automated `--host codex` roundtrip receipt exists; a Codex session uses `--host manual`.
- `amg setup` writes configuration without proving the host binary exists, so detection must precede it.
- The `omp`/`pi` extension does not register `amg_wait`; its absence is expected, not a failed load.
- The scripts are bash and python; Windows is not covered.

## Maintenance Notes

- Update `SKILL.md` when CLI flags, report fields, exit codes, or the install sequence change; keep commands identical to the shipped CLI.
- Update `SOURCES.md` when provenance, a decision, or a known gap changes.
- Update the scripts with the same CLI change, and keep assertions on fields the CLI documents as stable.
- Never reintroduce a second install skill or a fallback that reconstructs the flow from the single-session `connect` export.
