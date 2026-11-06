# Herdr Runtime Provider for AMG

An AMG stdio JSON-RPC Runtime provider that registers real Herdr execution targets so a
`new-session` subscription creates an interactive Harness session through a registered
Runtime instead of a gateway-side runner. AMG itself never executes a Harness.

## Registered Runtime Targets

Three canonical runtime ids are declared, with no aliases:

| Runtime id | Platform | Herdr executable (default) | Connection |
| :--- | :--- | :--- | :--- |
| `local` | macOS | `herdr` on `PATH`, else `~/.local/bin/herdr` | direct process execution |
| `host-c1` | Linux | `/usr/local/bin/herdr` | `ssh host-c1` (existing SSH config) |
| `box-c1` | macOS | `/opt/homebrew/bin/herdr` | `ssh box-c1` (existing SSH config) |

Supported Harness: `omp`. Every new-session snapshot must name a registered Runtime id
explicitly, including `local`.

## Behaviour

### Session scoping
Every native command runs as `herdr --session <name> …` for the configured session
(`AMG_HERDR_SESSION`, default `amg`). The user's own `default` session, its focus and its
panes are never touched. For smoke runs, select a unique name such as
`AMG_HERDR_SESSION=amg-<run-id>`.

### 0600 write-ahead journal
`runtime.create_session` maps one stable `request_id` to exactly one native agent.

- The derived agent name is `amg-` plus a 20-hex-character SHA-256 digest of the request
  id, so names are bounded (24 characters, inside `[a-z][a-z0-9_-]{0,31}`) and cannot
  collide through truncation.
- An attempt is journalled, with `0600` permissions, before any native mutation.
- The journal defaults to a private user config path scoped by session —
  `<user config dir>/amg/herdr_runtime/<session>.journal` — and never to the plugin
  source tree. `AMG_HERDR_JOURNAL` overrides it.
- A cross-runtime reuse of one `request_id`, or reuse of an already-claimed agent name,
  is rejected instead of relabelling historical facts.
- The recorded session name is stored per request, so a later configuration change never
  relabels an agent that was created earlier.
- An existing ledger that cannot be read, is empty, or is not a well-formed record array
  is an initialization error. Only a genuinely absent file starts a new ledger, because
  silently reusing a damaged one would re-dispatch native creation for request ids this
  provider already owns.
- Every write replaces the ledger atomically: the temporary file is flushed before the
  rename and the parent directory is flushed after it, so a write-ahead record is
  crash-durable before the native mutation it protects.
- A persistence failure before the replacement is installed restores the previous ledger
  and reports the failure, so a definite rejection can never resurface later as a
  recorded uncertain attempt.
- A persistence failure after the replacement is installed (the rename completed but the
  directory entry could not be flushed) keeps the replacement in memory, because disk
  already holds it; rolling back would let the next successful write resurrect a stale
  record and drop a recorded delivery diagnostic. The failure is still reported, as
  explicitly unresolved durability.

### Outcome classification
- Pre-flight failures with no side effect (unknown target, unsupported harness, missing
  request id, blank workspace, unreachable target, unreachable remote gateway,
  unavailable or incomplete extension bundle) are definite rejections.
- Failures after a native mutation was dispatched are settled by native evidence:
  a confirmed present agent is recorded as created, a confirmed absence
  (`agent_not_found`) as rejected, and an inconclusive lookup as **unknown**.
- The creation facts and their diagnostic are committed by one durable journal write.
  Nothing is reported as a settled creation until that write succeeds; if it cannot,
  the answer is **unknown** carrying both the native session reference and the failure.
- `runtime.request_status` answers from the journal plus native evidence. An interrupted
  attempt is only promoted to created once the agent is observed, and the session
  reference and attach entry are reconstructed from the recorded identity. There is no
  blind re-creation.
- Every status branch re-reports a recorded diagnostic next to whatever it just observed,
  so an inconclusive re-verification, a vanished agent, an unconfigured target or a
  runtime mismatch never discards a known instruction-delivery failure. No branch retries
  the prompt or the creation to re-derive one.

### Bounded read-only lookups
The provider serves its RPCs one at a time, so a target that stops answering must not be
able to occupy that loop.

- `runtime.status` probes with a 2.5s budget, and `runtime.request_status` bounds its native
  lookup with the same 2.5s. Both sit inside the host's own 3s probe budget, so a stalled
  target yields an answer instead of a stall while a healthy but slow target is not reported
  offline for being slow.
- Failure semantics are unchanged. A failed or timed-out probe reports `online=false` with
  a visible detail and never advances the last-success heartbeat, and a bounded lookup is
  inconclusive, so it stays **unknown** instead of becoming a rejection.
- `runtime.create_session` keeps its caller's deadline: its post-dispatch uncertainty is
  classified from native evidence, never from a deadline.
- Every native invocation runs in its own process group and is cancelled as a group, with a
  250ms bound on reading its stdout/stderr pipe. That is what makes a cancellation actually
  return: on a remote target SSH runs the CLI behind a ProxyCommand child that inherits the
  pipe, so signalling only the direct child would leave the caller waiting on a target that
  already stopped answering. Nothing outside that one ephemeral invocation is ever
  signalled — the native Herdr server, its panes and its harness agents are untouched.

### Reachable gateway resolution
Remote clients cannot reach a loopback gateway address.

- `local` uses `req.GatewayURL` unchanged.
- `host-c1` / `box-c1` use `AMG_GATEWAY_URL_HOST_C1` / `AMG_GATEWAY_URL_BOX_C1`, or
  `AMG_REMOTE_GATEWAY_URL`. If `req.GatewayURL` is loopback and no override is
  configured, the request fails closed with an explanatory error.

### Workspace requirement
`runtime.create_session` requires an explicit non-blank `workspace` from the frozen
new-session snapshot. A blank workspace is rejected before any native mutation — the
provider never guesses a fallback directory. Remote `~/…` workspaces are expanded
against the target's resolved absolute home before the native call, because a literal
`~` is not expanded when it travels as an executable argument.

### Extension deployment
The real OMP extension is loaded from `AMG_OMP_EXTENSION_PATH` when set, otherwise from
the shipped repository path resolved relative to the plugin directory
(`../../../extensions/omp/index.ts`). There is no embedded or partial fallback and no
search of unrelated working directories: an unreadable extension is an explicit
creation failure.

The entrypoint imports its shared modules by relative path, so the bundle is exactly four
files and all of them are required: `omp/index.ts`, `shared/hints.ts`,
`shared/endpoint.ts` and `shared/sse.ts`. Loading and deployment both refuse an incomplete
bundle before anything is written, so a missing dependency can never reach the target as a
`Cannot find module '../shared/endpoint.js'` failure inside the Harness. What the SDKs
provide — `@sinclair/typebox` and `@oh-my-pi/pi-coding-agent` — stays external and is never
copied.

On a remote target the bundle is written to an owned, session-scoped directory
(`<remote home>/.amg/extensions/herdr_runtime/<session>/omp/index.ts` with its dependencies
under `<session>/shared/`), and the entrypoint's resolved absolute path is what the agent
loads. No user extension file is ever overwritten.

The provider passes `-e <extension path>` explicitly, which loads it regardless of
extension discovery flags, and adds no mode gate: nothing in this provider disables the
extension's session registration or notification listener.

### Launch context
The workspace is created with `--no-focus` and receives the environment the extension
expects:

```
AMG_URL=<reachable gateway>   AMG_TRIGGER_ID=<trigger id>   AMG_RUNTIME_ID=<runtime id>
AMG_HARNESS=omp               AMG_WORKSPACE=<workspace>
```

No credential is ever placed in the workspace environment, the instruction text, the
journal or the log.

### Initial instruction
The operator message is composed exactly once from the event id, the event summary
(title and body) and the resolved instruction. The original event body is never
duplicated, and no token enters the text. The Runtime writes the message verbatim to
a private file unique to the native agent and passes `@<absolute-file-path>` as OMP's
last argument. OMP loads the UTF-8 text into its initial file context, submits one turn
after extension `session_start` and interactive UI initialization, and keeps the
terminal available for follow-up input. Inputs above OMP's 5 MiB text-file limit fail
before agent startup instead of being silently skipped.
The outer `--` ends `herdr agent start` options before the OMP arguments. No OMP `--`
precedes `@<absolute-file-path>`: that would select mention expansion, which can add
line numbers and truncate the instruction. File input also avoids Herdr's rejection
of agent arguments containing newlines.
Each launch loads a private `--config` overlay containing `autoResume: false` to create
a fresh persistent session while preserving the user's profile and the frozen request
arguments. A creation receipt is issued only after the native agent is observed; a native
start failure is reported through native evidence instead of as a delivery claim the
provider cannot observe. A diagnostic recorded by an earlier provider version, such as
`session created but the initial instruction was not delivered`, is preserved: a
later `runtime.request_status` for the same request re-reports the created session
together with it instead of erasing it. When native confirmation is itself inconclusive,
the result is **unknown** and carries that verification failure, so neither the recorded
diagnostic nor the unresolved outcome is lost.

### Creation receipt and entry
A successful creation returns the native session reference
`herdr://<target>/<session>/agent/<agent>` and a terminal entry:

- local: `["herdr", "--session", "<session>", "agent", "attach", "<agent>"]`
- remote: `["ssh", "-t", "--", "<host>", "<one shell-quoted remote command>"]`

SSH joins its trailing arguments into a single command line for the remote shell, so the
remote entry carries the whole native invocation as one shell-quoted string, for example
`'/opt/my tools/herdr' --session 'amg run' agent attach amg-0123456789abcdef`. A
configured Herdr path containing spaces therefore still runs the intended executable
instead of being split by the remote shell.

This is a creation receipt, not proof that the Harness started; only the OMP extension
registering against the trigger id establishes `started`.

### Process ownership
The provider owns no long-lived child process. Native sessions belong to Herdr and are
never signalled from here; on termination only this plugin process exits. No user session
and no Herdr server is ever stopped by the provider.

## Manifest

`examples/plugins/herdr_runtime/plugin.json` is run by `go run .` with the plugin
directory as the working directory.

```json
{
  "id": "herdr_runtime",
  "name": "Herdr Runtime Provider",
  "version": "1.0.0",
  "protocol_version": 1,
  "command": "go",
  "args": ["run", "."],
  "runtimes": [
    { "id": "local",   "name": "Local Herdr",   "harnesses": ["omp"], "description": "Local Herdr runtime target" },
    { "id": "host-c1", "name": "host-c1 Herdr", "harnesses": ["omp"], "description": "Remote Herdr runtime on host-c1" },
    { "id": "box-c1",  "name": "box-c1 Herdr",  "harnesses": ["omp"], "description": "Remote Herdr runtime on box-c1" }
  ]
}
```

Enable it in `amg.json`:

```json
{
  "plugins": [
    { "path": "examples/plugins/herdr_runtime/plugin.json", "enabled": true }
  ]
}
```

A `new-session-setup` must name the registered runtime explicitly and must carry an
explicit workspace; neither is defaulted:

```json
{
  "runtime": "local",
  "harness": "omp",
  "workspace": "/tmp/amg-workspaces/example"
}
```

## Environment Variables

| Variable | Default | Purpose |
| :--- | :--- | :--- |
| `AMG_HERDR_SESSION` | `amg` | Owned native session name |
| `AMG_HERDR_JOURNAL` | `<user config dir>/amg/herdr_runtime/<session>.journal` | 0600 journal path |
| `AMG_HERDR_BIN_LOCAL` | `herdr` on `PATH`, else `~/.local/bin/herdr` | Local Herdr executable |
| `AMG_HERDR_BIN_HOST_C1` | `/usr/local/bin/herdr` | `host-c1` Herdr executable |
| `AMG_HERDR_BIN_BOX_C1` | `/opt/homebrew/bin/herdr` | `box-c1` Herdr executable |
| `AMG_REMOTE_GATEWAY_URL` | unset | Reachable gateway URL for all remote targets |
| `AMG_GATEWAY_URL_HOST_C1` | unset | Reachable gateway URL for `host-c1` |
| `AMG_GATEWAY_URL_BOX_C1` | unset | Reachable gateway URL for `box-c1` |
| `AMG_OMP_EXTENSION_PATH` | unset (shipped repo path used) | Explicit path to the extension entrypoint; its sibling `../shared` must hold `hints.ts`, `endpoint.ts` and `sse.ts` |

## Native Observed Response Shapes

Verified against Herdr `0.9.3` (local), `0.9.1` (`host-c1`) and `0.9.0` (`box-c1`).
Stdout carries one line of JSON; warnings go to stderr.

`herdr --session <name> status server --json`
```json
{"status":"running","running":true,"version":"0.9.3","protocol":22,"socket":"<path>","session":null,"restart_needed":false,"server_binary_stale":false}
```

`herdr --session <name> workspace create --no-focus --cwd <dir> --label <label> [--env K=V]…`
```json
{"id":"cli:workspace:create","result":{"root_pane":{"pane_id":"w1:p1"},"tab":{…},"workspace":{…},"type":"workspace_created"}}
```

`herdr --session <name> agent get <name>` — a missing agent exits non-zero with
```json
{"error":{"code":"agent_not_found","message":"agent target <name> not found"},"id":"cli:agent:get"}
```

## Native Session Lifecycle for Smoke

Parent/verification owns server startup. Use a unique per-run session name.

Start (readiness is proven by the native status call, never by a background pid):

```bash
SESSION=amg-<run-id>
herdr --session "$SESSION" server &
herdr --session "$SESSION" status server --json   # expect "running":true
```

Same on a remote target:

```bash
ssh host-c1 '/usr/local/bin/herdr --session '"$SESSION"' server &'
ssh host-c1 '/usr/local/bin/herdr --session '"$SESSION"' status server --json'
ssh box-c1  '/opt/homebrew/bin/herdr --session '"$SESSION"' server &'
ssh box-c1  '/opt/homebrew/bin/herdr --session '"$SESSION"' status server --json'
```

Cleanup only the owned session:

```bash
herdr session stop "$SESSION"
herdr session delete "$SESSION"
```
