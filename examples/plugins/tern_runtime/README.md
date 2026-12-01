# Tern Runtime Provider for AMG

An optional AMG stdio JSON-RPC Runtime provider that registers real **Tern** execution
targets, so a `new-session` subscription creates an interactive Harness session through a
registered Runtime instead of a gateway-side runner. AMG never executes a Harness itself.

This plugin is independent of every other Runtime provider. It shares no Runtime id with
them, the gateway's Core model is unchanged, and removing this directory leaves the rest of
AMG exactly as it was. `examples/plugins/herdr_runtime/` is a separate, separately
installed provider.

## Native network integration status

The required integration is a Runtime adapter using Tern's native network service
with a Tern-side AMG integration. The implementation below still uses local CLI
execution and SSH for remote targets; it has **not** been migrated to that design.

The [public Plugin SDK](https://github.com/stencil-hq/tern-sdk/blob/main/plugins/tern.d.luau)
does expose remote host, session, pane and Agent operations to **window plugins**.
For example, `hosts:terminal` and `layout:split` can create remote processes through
Tern's native Remote Machine connection without SSH. The language SDKs implement
the Surface Protocol; they do not provide a daemon/remote control client.

The remaining prerequisite is a supported, parameterized daemon/plugin request
and result contract for creation, status queries and authoritative Harness session
identity. Ordinary plugin commands take no arguments and return no value;
structured `tern.carly.export` calls are confined to the desktop window VM.
No daemon-facing RPC contract covering those operations has been found in the
published SDK and documentation. Window automation, Carly tool-state reads,
file/KV mailboxes and an additional adapter service are not implemented as
substitutes for the required daemon integration.

## Registered Runtime Targets

Four runtime ids are declared, with no aliases. They are this plugin's own durable
identities: a Runtime id is a frozen snapshot key that survives plugin removal, so they are
deliberately *not* the ids any other provider uses.

| Runtime id | Native target | Backend executable (default) | Connection |
| :--- | :--- | :--- | :--- |
| `tern-local` | local machine | `tern` on `PATH`, else `~/.local/bin/tern`, else `/Applications/Tern.app/Contents/MacOS/tern` | direct process execution |
| `tmux-local` | local machine | `tmux` on `PATH`, else `/opt/homebrew/bin/tmux`, `/usr/local/bin/tmux` | direct process execution |
| `tern-host-c1` | `host-c1` | `/root/.local/bin/tern` | `ssh host-c1` (existing SSH config alias) |
| `tern-box-c1` | `box-c1` | `/opt/homebrew/bin/tern` | `ssh box-c1` (existing SSH config alias) |

Supported harnesses: `omp`, `codex`, and `agy` on `tern-local` and `tmux-local`; `omp` on
`tern-host-c1` and `tern-box-c1`. Every new-session snapshot must name a registered Runtime id
explicitly, including `tern-local` or `tmux-local`.

## Antigravity (`agy`) harness & Swarm Mode (`tern-local` / `tmux-local`)

`agy` runs interactively via `agy <args> -i "<prompt>"` inside a Tern pane or tmux session:

- The provider resolves the local `agy` binary from `AMG_TERN_AGY_BIN_LOCAL`, `~/.local/bin/agy`, or `PATH` (and `tmux` from `AMG_TERN_TMUX_BIN_LOCAL` / `AMG_TMUX_BIN_LOCAL` / `PATH`).
- Outer `ANTIGRAVITY_CONVERSATION_ID`, `ANTIGRAVITY_LS_ADDRESS`, `ANTIGRAVITY_CSRF_TOKEN`, and `ANTIGRAVITY_AGENTAPI_EXE` variables are explicitly unset before `exec agy`, preventing parent LS credentials from leaking into the spawned session.
- **Swarm Mode**: pass `--amg-swarm` in the receiver Agent's `settings.args` (or start `new-session-setup.instruction` with `/swarm`). The provider strips `--amg-swarm` from `agy` CLI flags and places `/swarm <instruction>` at byte 0 of `initial-input.md`, followed by the `[AMG] Event ID / Summary` metadata block so native Swarm Mode triggers cleanly.
- To separate normal and Swarm dispatch with Task App without changing Core, configure two Agent profiles (`agent:agy` and `agent:agy-swarm` with `settings.args: ["--amg-swarm"]`), each owning a `new-session` subscription on `app="task"`.

## Codex harness (`tern-local`)

A Codex session is a real interactive TUI in a Tern pane. Codex reads no
redirected stdin (`stdin is not a terminal`), so the provider does not launch it
with one:

- The launch script runs `codex -C <workspace> --dangerously-bypass-hook-trust`
  as its own child with three **command-scope** config overrides and nothing else:
  - `hooks={SessionStart=[…session_start.sh]}`, pointing at this run's own 0600
    script;
  - `mcp_servers.amg={command="python3",args=["…/amg_mcp_bridge.py"],…}`;
  - `check_for_update_on_startup=false`, so an update dialog can never take typed
    keystrokes.
  Nothing is written to `~/.codex`, to a project `.codex/`, or to hook trust
  state: `--dangerously-bypass-hook-trust` is the CLI's own per-invocation flag
  for automation that already vets its hook sources.
- Session end is reported from the process this provider owns, not from a Codex
  hook. Codex 0.163.0 accepts a `SessionEnd` handler but never dispatches it on
  a TUI quit (the quit detaches the thread and teardown reaches its hooks only
  on archive/delete, never on that path), which a controlled hook probe confirmed
  for the same launch material. The launch script therefore stays the parent of
  `codex`, and when that child exits it runs `session_end.sh` with the observed
  wait status. The report carries `reason=process-exited` and the exit status,
  names only the session the `SessionStart` hook registered, retries a transient
  failure within a small bound, writes a 0600 marker so the same run reports
  once, and treats the gateway's "already ended" as the same settled fact.
- Two exits leave the session `active` on purpose, never `ended`: a hard kill of
  the pane's whole process group produces no report at all, and a gateway that
  stays unreachable (connection refused, or a 5xx repeated) across every retry
  exhausts the report without a success marker. In both cases the launch still
  exits with the Codex process's own status, and a later query finds the session
  `active` instead of a fabricated end.
- `ended` is this managed AMG session's terminal state, not a statement about
  Codex's own history. The Codex thread stays on disk and `codex resume <id>`
  can reopen it outside AMG, exactly as OMP and pi keep their transcripts; an
  AMG session that ended is never revived, so resuming the harness thread does
  not bring the AMG session back, and a new managed run registers a fresh
  authoritative session id.
- The initial instruction is typed into the pane this provider just created:
  the provider waits for Codex's composer to be visible (or refuses to type into
  a blocking dialog), pastes, confirms the paste is in the composer, then presses
  Enter. A paste Codex collapses above its own threshold is confirmed by the
  composer's `[Pasted Content N chars]` placeholder for exactly this payload's
  length; a literal paste is confirmed by its visible text. The bound for that
  one argument is `maxCodexInputBytes` (128 KiB).
- `extensions/codex/session_start.sh` registers the **authoritative** Codex
  session id from the SessionStart payload with `/api/v1/sessions`, carrying the
  frozen trigger id and launch settings, and writes the same id to a 0600 file
  beside itself. `session_end.sh` is the end report the launch script runs after
  the Codex process exits; it reads that file, so it can only ever end a session
  the gateway accepted. The per-turn `Stop` hook is never used for a session
  end.
- `extensions/codex/amg_mcp_bridge.py` is a small stdio MCP server. It answers
  `initialize`/`tools/list` immediately from the gateway's own tool schemas
  (Codex snapshots its tool catalog at turn start, so a late bridge would be
  invisible to the first turn), and it binds every `tools/call` to the session id
  Codex itself puts in `_meta["x-codex-turn-metadata"]["session_id"]` (falling
  back to the hook's 0600 id file, bounded). It never invents or remembers an id.
  Because Codex exposes MCP tools lazily, an instruction that wants `amg_open`
  should ask the model to `tool_search` for it first.
- Point the plugin at different shipped scripts with `AMG_CODEX_MATERIAL_PATH`
  (a directory holding `session_start.sh`, `session_end.sh`,
  `amg_mcp_bridge.py`).
- The `amg` CLI is not needed on the target for the Codex harness.

## Prerequisites

Per target:

- A working `tern` CLI, and a Tern session daemon that answers `tern ls --json`. The status
  probe requires both: a binary that merely exists is not an online target.
- An `omp` build the target can run.
- For a remote target: the `ssh` alias must exist in `~/.ssh/config` (or resolve via DNS),
  key-based login must work non-interactively (`BatchMode=yes`), and that host must run its
  own Tern service.
- For a remote target: a gateway URL **that host can reach**. A remote host cannot reach
  this machine's loopback, so a loopback gateway URL fails closed unless the target's own
  reachable address is configured explicitly.
- The local Tern CLI must exist for this plugin to start at all: every interaction entry is a
  command a user runs on this machine, so a provider that cannot name one refuses to start
  instead of handing out entries nobody can run. Set `AMG_TERN_BIN_LOCAL` if it is not on
  `PATH`, not at `~/.local/bin/tern`, and not at the macOS application path.

On this machine (the one running the gateway): a Tern window must be running for the
interaction entry to open a session — see [Opening a session](#opening-a-session).

## Configuration

All configuration is this plugin's own environment. Nothing here is a Core setting.

| Variable | Meaning | Default |
| :--- | :--- | :--- |
| `AMG_TERN_BIN_LOCAL` | local Tern CLI | resolved as in the table above |
| `AMG_TERN_BIN_HOST_C1` | Tern CLI on `host-c1` | `/root/.local/bin/tern` |
| `AMG_TERN_BIN_BOX_C1` | Tern CLI on `box-c1` | `/opt/homebrew/bin/tern` |
| `AMG_TERN_OMP_BIN_LOCAL` | local Harness | Tern's bundled OMP when present, else `omp` on `PATH` |
| `AMG_TERN_OMP_BIN_HOST_C1` | Harness on `host-c1` | `/usr/local/bin/omp` |
| `AMG_TERN_OMP_BIN_BOX_C1` | Harness on `box-c1` | `/opt/homebrew/bin/omp` |
| `AMG_TERN_SSH_HOST_C1` | SSH alias for `tern-host-c1` | `host-c1` |
| `AMG_TERN_SSH_HOST_BOX_C1` | SSH alias for `tern-box-c1` | `box-c1` |
| `AMG_TERN_JOURNAL` | 0600 ownership ledger path | `<user config dir>/amg/tern_runtime/tern.journal` |
| `AMG_TERN_TARGET_ENV_{LOCAL,HOST_C1,BOX_C1}` | extra process environment for the launched Harness on that target, `KEY=VALUE` separated by newlines or `;`; it is exported inside this run's private launch script, never passed as an argument | empty |
| `AMG_REMOTE_GATEWAY_URL` | gateway URL for every remote target | empty |
| `AMG_GATEWAY_URL_HOST_C1`, `AMG_GATEWAY_URL_BOX_C1` | per-target gateway URL override | `AMG_REMOTE_GATEWAY_URL` |
| `AMG_OMP_EXTENSION_PATH` | explicit OMP extension entrypoint to deploy; its sibling `../shared` must hold `hints.ts`, `endpoint.ts` and `sse.ts` | the repository's `extensions/omp/index.ts` |

`AMG_TERN_TARGET_ENV_*` is how a target-local need that only exists as process environment
travels — for example an egress proxy on a host whose outbound network requires one. OMP
reads `HTTP_PROXY`, `HTTPS_PROXY`, `ALL_PROXY` and `NO_PROXY` from its own environment;
there is no configuration-file equivalent, so a proxy is passed here:

```sh
AMG_TERN_TARGET_ENV_BOX_C1='HTTP_PROXY=http://[::1]:60756
HTTPS_PROXY=http://[::1]:60756
NO_PROXY=localhost,127.0.0.1,::1'
```

These values, and the `AMG_*` contract values this provider composes (including
`OMP_SKIP_SETUP=1`, which suppresses the first-run setup wizard in the launched
Harness while preserving real authentication and model configuration; target `ExtraEnv`
can still override it), are written into this run's **private launch script** (`0600`,
deployed over stdin) and exported there, so they win over whatever a remote login
profile sets. They are never arguments of any native command: a command line is
readable from a process listing on the target (`ps`) and from the pane listing, so an
environment assignment or a credential placed there would be published. A value is also
never logged or echoed — a malformed entry is reported by variable name only. The `AMG_`
namespace is composed by this provider and is refused in these variables instead of
being silently accepted, and a value that is not a single line is refused before
anything is dispatched.

## Behaviour

### Session naming
One request maps to one native Tern session named `amg-<request_id>`. A request id that
cannot form a safe name (anything outside `A-Za-z0-9._-`, longer than 48 characters, or
starting with something other than a letter or digit) is refused before anything is
dispatched: a truncated name could silently collide with another request's session.

### Native ids are read, never predicted
Tern assigns session, tab and block ids itself. This provider asks for `--json` on creation
and reads them from Tern's reply, then re-reads them from the target's own listings. Nothing
is incremented, hashed or guessed, and a receipt is never issued from a locally written plan.

### 0600 write-ahead journal
- An attempt is journalled, with `0600` permissions, before any native mutation.
- The journal defaults to a private user config path — `<user config dir>/amg/tern_runtime/tern.journal`
  — and never to the plugin source tree.
- A cross-runtime reuse of one `request_id`, or reuse of a native session name already
  claimed by another request, is rejected instead of relabelling historical facts.
- The moment of no return is journalled too: a dispatch mark is committed immediately before
  the session create is dispatched, so the ledger always says whether a session create was
  actually dispatched for a request. Nothing is settled by native evidence before that mark,
  and a bare attempt is never dispatched a second time.
- A native session id or block id, once recorded, is never rewritten by a later observation.
- An existing ledger that cannot be read, is empty, or is not a well-formed record array is
  an initialization error. Only a genuinely absent file starts a new ledger.
- Every write replaces the ledger atomically (temporary file flushed, then renamed, then the
  directory flushed), so a write-ahead record is crash-durable before the mutation it
  protects.
- A persistence failure before the replacement is installed restores the previous ledger; a
  failure after it keeps the replacement, because disk already holds it. Either way the
  caller is told that durability is not confirmed.

### One creation at a time
`runtime.create_session` is serialized. Read-only RPCs (`runtime.status`,
`runtime.request_status`, metadata) run on a separate bounded lane, so a creation waiting on
a slow target never stops a status answer.

### Outcomes: receipt ≠ started
A `created` status is a **creation receipt**, not a started session. The gateway still moves
the trigger to `started` only when the booted OMP agent registers itself with
`POST /api/v1/sessions`, carrying the trigger id. This provider never claims that.

- **Rejection** means no session create was dispatched for this request: validation, an
  unknown target, an unsupported Harness, a blank or relative workspace, an unreachable
  target, an unreachable remote gateway, a session name that is already taken (see below),
  an unreadable or incomplete extension bundle, an initial input above the provider's own
  bound, a failure while deploying this run's own launch material, or a write-ahead record
  that could not be made durable. Nothing is claimed for it, and a session that already
  carries this request's name is somebody else's.
- **Created** is recorded only from observed native facts: the session is present under the
  chosen name, its native id and block id are the ones this request already knows (from its
  creation reply, or from its own record), and that block is a live pane in the target's pane
  tree running in the frozen workspace. The workspace is compared against the path that
  **target itself** resolves (locally by resolving symlinks, remotely by asking that host's
  own shell for its physical path), so a symlinked workspace such as macOS `/tmp` is judged as
  that host sees it rather than as a guess made here.
- **Unknown** means the session create *was* dispatched and the outcome cannot be settled: an
  unreachable target, a listing that does not contain the session, an identity that does not
  match, or a pane that is not live in the frozen workspace. A session that is not in the
  listing *right now* is not proof that none was created, so a dispatched create is never
  reported as a rejection.

### Claiming a session (ownership)
- Before anything is dispatched, the target's listing is read once: if a session already
  carries this request's name, the create is refused. Tern assigns names freely, so such a
  session is a user's own or a leftover this provider never recorded, and building on it would
  make every later answer ambiguous.
- A session is accepted as this request's only when it passes the same ownership check the
  creation itself passed. When the request already knows a native id, that id must match
  exactly: a session that merely shares the name is never substituted for this one.
- A recorded block is looked up among the session's own blocks rather than assumed to be the
  first one, so a tab or block that merely moved is still verified against the same block.
  When the recorded block is gone, the session is *not* re-bound to whatever is first now: the
  answer is unknown, with the recorded receipt still visible.
- When the create was dispatched before any id could be recorded, the session is claimed on
  real launch evidence instead of on a name: the block's own command line must name this run's
  private launch material (`…/tern_runtime/<session>/launch.sh`), in addition to the live-pane
  and workspace checks. That is what makes recovery possible without ever adopting a
  same-named stranger.
- A native session id or block id that has been recorded is never rewritten: later
  observations may add a diagnostic, never a different identity.

### Bounded and visible failures
- One `runtime.status` probe is bounded at 2.5s and answers `online=false` with the probe's
  own detail, so a stalled target cannot starve other Runtimes' heartbeats.
- The reachability pre-flight inside `runtime.create_session` is bounded the same way at 2.5s,
  and so is the read of the target's listing that checks whether this request's name is
  already taken. The creation itself is deliberately not bounded: a slow but real launch must
  never be misreported as a rejection.
- The native lookup that settles `runtime.request_status` is bounded at 2.5s and can only
  ever make the answer *inconclusive* (unknown), never a rejection and never a retry.
- `request_status` only queries. It never re-creates, never re-submits the instruction and
  never promotes a record that a creation is still writing.
- Every native invocation is owned as a process group, and cancellation kills the whole
  group, so an `ssh` child holding the output pipe cannot outlive the call.

## Native command lines

Creation, per target (exactly one argv; remote targets run the same command line through
`ssh -o BatchMode=yes -o ConnectTimeout=5 -- <alias> '<command>'`):

```
<tern> new session amg-<request_id> \
    --cwd <workspace> --keep-open --json -- \
    /bin/sh <home>/.amg/extensions/tern_runtime/amg-<request_id>/launch.sh
```

- The native command names the interpreter and this run's private launch script, and nothing
  else. No environment assignment and no credential is ever an argument, because a command
  line is readable from any process listing on the target (`ps`) and from the pane listing.
- The launch script is `0600`, deployed over stdin like every other material of this run, and
  run as `/bin/sh <script>`, so it needs no execute bit and no shell of the caller's is
  involved.
- The script exports exactly this run's environment — `AMG_URL`, `AMG_TRIGGER_ID`,
  `AMG_RUNTIME_ID`, `AMG_HARNESS`, `AMG_WORKSPACE`, `OMP_SKIP_SETUP=1`, and any
  `AMG_TERN_TARGET_ENV_*` entry, each value carried as one single-quoted shell word —
  and then `exec`s the Harness, so it replaces the shell and no login profile can
  substitute the environment this launch was composed with.
- The exec tail is, in order: `-e <index.ts>`, the arguments the frozen snapshot requires,
  `--config <amg-session.yaml>` — the overlay carrying the single key `autoResume: false`, so
  this run does not resume the Harness's persistent history — and last
  `@<initial-input.md>`, this run's instruction. The file argument is last and carries no
  separator of its own: the Harness reads its file arguments itself, and a `--` in that tail
  would push it through as literal message text.
- The Codex launch script differs in one respect: it runs `codex` as its own child rather than
  `exec`ing it, so that after that child exits it runs this run's `session_end.sh` with the
  observed wait status and then exits with that same status. The child's exit is the end
  authority for a Codex session, because Codex 0.163.0 never dispatches `SessionEnd` on a TUI
  quit (see [Codex harness](#codex-harness-tern-local)).
- Files live in this run's owned directory on the target,
  `<home>/.amg/extensions/tern_runtime/<session name>/`: the extension bundle —
  `omp/index.ts` (the deployed entrypoint), `shared/hints.ts`, `shared/endpoint.ts` and
  `shared/sse.ts`, every module the entrypoint imports, at the specifier it imports it by —
  plus `amg-session.yaml` (the overlay), `initial-input.md` (`0600`, the instruction) and
  `launch.sh` (`0600`, this run's environment and launch command).

The extension is deployed as one complete bundle: the entrypoint plus every shared module it
imports (`shared/hints.ts`, `shared/endpoint.ts`, `shared/sse.ts`), all four required. Both
loading and deployment refuse an incomplete bundle before anything is written, so a missing
dependency can never reach the target as a `Cannot find module '../shared/endpoint.js'`
failure inside the Harness. What the SDKs provide — `@sinclair/typebox` and
`@oh-my-pi/pi-coding-agent` — is never copied: those imports stay external and are
satisfied by the installed Harness.

Read-only verification (no target argument: `inspect` takes none, and its tree is filtered
by the native ids it reports):

```
<tern> --version && <tern> ls --json          # status probe
<tern> ls --json                              # session by name → native session id + every block
<tern> inspect --json                         # panes[] entry with "pane" == block id, plus cwd/program
<tern> capture <block id> --surfaces          # what the pane's application surface shows, for a smoke check
```

Cleanup of a session this provider created is an explicit operator action:

```
<tern> kill session amg-<request_id> --json
```

## Opening a session

The receipt's `entry` is a command for **this** machine, and it names the session rather than
a pane:

```json
{"kind": "command", "command": ["<local tern>", "ctl", "session", "switch", "amg-<request_id>"]}
```

`tern ctl session switch` follows a session to whichever host holds it, so one shape covers a
local session and a remote one, and it keeps working when the local window is currently
showing a different host. `tern focus <block>` is deliberately not used: it resolves against
the local daemon only, so it cannot open a remote session.

`session_ref` names the same session with its native block:

```
tern://<runtime id>/session/amg-<request_id>/block/<native block id>
```
The authority is this provider's own frozen runtime id — `tern-local`, `tern-host-c1` or
`tern-box-c1` — never a native alias, and the block id is the native one this request
verified (never a predicted or re-bound value).
(tested example: `tern://tern-host-c1/session/amg-rtreq_<id>/block/360777252867`)

### Known native limitations

These are real properties of the Tern CLI observed while building this provider, not
workarounds. They are documented because an operator will see them.

- `tern ctl` reaches a Tern *window*, and there is no window control endpoint unless one was
  explicitly started. Run from inside a Tern pane, `ctl` routes through that pane's daemon
  and works; run from a plain non-Tern terminal with no app control endpoint, it fails with
  `tern: /tmp/tern.sock: Connection refused (is `tern serve` running?)`. Start Tern with
  `--control <endpoint>` and pass `--control` to the entry if the entry must work from any
  terminal.
- Opening a remote session can take about 20s on the switch, and the CLI then reports
  `{"ok":false,"error":"timed out after 20s"}` even though the window did switch — the wait
  is for the remote link, not for the switch itself. The exit code and the error are
  preserved as they are, never rewritten into a success.
- A target whose Tern service is older than the local one shows `"update": "link"` in
  `tern ctl state`; sessions still list and open, but the switch may not settle as quickly.

## Operations

Enable it by pointing a plugin configuration at this directory's `plugin.json`
(`examples/amg.json` in a repository checkout). Because this plugin declares its own runtime
ids, it can be installed beside `herdr_runtime` without either provider taking over the
other's snapshots.

Rollback: remove the plugin entry from the plugin configuration (or remove this directory).
Sessions already created keep running in Tern — the gateway does not own them; stop them
yourself with `tern kill session <name>`. The journal is not deleted automatically; it is the
record of which request owns which native session, so keep it if the plugin may be
re-enabled, and delete it only when its sessions are gone.

Diagnostics: the plugin writes all failures into the JSON-RPC reply and into the journal
(`session_ref`, `entry`, `error`). Failures are never swallowed, and no request is answered
`created` without observed native evidence.
