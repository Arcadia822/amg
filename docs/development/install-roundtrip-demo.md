# Install roundtrip demo (FAC-30)

The install-completion demonstration: after the gateway, the harness entry and the
MCP bridge are configured, one independent program delivers a nonce into the
**Inbox of the real Harness session under test**, the session reads it through the
App surface (which marks it seen and clears the red dot), replies to the sender,
and the background program verifies the reply carries **this run's nonce**.

This is the M6 exit gate: it is the first moment the install shows a real message
passing both ways, not a configuration that merely looks ready.

## What each state proves

| State | Means | Does not mean |
|---|---|---|
| `configurationready` | gateway answers `/health`, the session under test is registered and active, the Inbox App is enabled, and the run owns its two Inbox instances plus one subscription | the host loaded the bridge, or any message passed |
| `awaitinghostread` | the nonce message was delivered; the run is polling the delivered event's own `seen` state and the receipt Inbox | that the host will act |
| `replied` | the session's reply exists in the receipt Inbox, its `data.nonce` equals the run's expected nonce exactly, its sender is the session under test, and the delivered message is marked seen | anything about other Apps or other sessions |
| `failed` | a precondition or the verification failed; a foreign nonce, a missing read, or an unreachable gateway | — |
| `timeout` | the deadline passed before a verified reply arrived | — |

`replied` is never derived from a non-empty list, an RPC echo, or a fixed sleep.
The run polls the gateway's own state (delivered event `seen`, receipt Inbox
messages) and stops at the deadline.

## Command contract

```sh
amg demo run --session <session-id> --state-dir <dir> --data-dir <gateway-data-dir> --json
amg demo run --session-file <file> --state-dir <dir> --data-dir <gateway-data-dir> --json
amg demo status --state-dir <dir> --json
amg demo cleanup --state-dir <dir> --data-dir <gateway-data-dir> --json
```

`--session` names a session that already exists. `--session-file` is for a host whose
authoritative session id only exists once the host starts (an extension registers its
own id): the run creates its own resources first, then binds the id the host wrote to
that file and verifies it is a registered, active session. It never invents an id and
never ends the session under test.

`amg demo run`:
- checks the gateway preconditions and records each as a named check (`gateway.health`,
  `inbox.app`, then `session.registered`, `session.active`, and `session.resolved` when
  the id came from a session file);
- creates two run-owned Inbox instances through `amg_inbox_create` under the session
  under test (or, with `--session-file`, under a session this run registers and owns),
  and writes each receiver token to a `0600` file (`<state-dir>/delivery.token`,
  `<state-dir>/receipt.token`) that a host bridge reads by path with `--token-file`.
  An Inbox the gateway already created is recorded in the run state **before** its
  token file is written, so a token-write failure is a failed run whose cleanup still
  closes that Inbox;
- creates one run-owned in-session subscription on the delivery Inbox with
  `enable-notify=true`, authorized by that Inbox's token and addressed by
  `data.inbox_id eq <id>`;
- publishes the nonce message through the generic `POST /api/v1/events` route, the
  same route an independent program uses;
- waits for the delivered event to be marked seen for the session **and** for a
  receipt whose `data.nonce` equals the expected nonce;
- cleans up in every terminal state (see below);
- writes the machine JSON report to stdout, and persists the same run state to
  `<state-dir>/run.json` (atomically) so `status` and the install Skill can observe
  progress without a guessed sleep.

Exit codes: `0` verified and cleaned, `1` failed, `2` usage, `3` timeout, `4`
verified but cleanup incomplete. `--json` is the machine-readable contract; the
report never contains a receiver token, only token file paths.

The expected nonce is generated once per run and persisted. A rerun of an
unfinished run in the same state directory resumes with the **same** expected nonce;
a rerun after a terminal state starts a new demonstration with a new nonce.

## Host steps (what the session under test does)

The message content carries the run id, the nonce and the reply address
(`data.reply_to`), so the host needs no side channel:

1. `amg_apps` — the inbox app shows an unread badge (the red dot).
2. `amg_notifications` — the delivered message raised a notification
   (`enable-notify=true`).
3. `amg_app {"app_id":"inbox"}` — locate the `inbox.message` event.
4. `amg_open {"event_id":"<delivery event>"}` — read it; this marks it seen and
   clears the red dot.
5. `amg_send {"format":"amg.message.v1","target":"<data.reply_to>","title":...,
   "content":"...<nonce>...","data":{"nonce":"<nonce>"}}`.

A reply without the structured nonce, from another sender, or with a different
nonce is not a receipt; the run fails (foreign nonce) or keeps waiting until the
deadline.

## Footprint and cleanup

The run creates and owns exactly:

- two Inbox instances (`AMG install demo delivery`, `AMG install demo receipt`);
- one in-session subscription on the delivery Inbox;
- its receiver token files and `run.json` in the run's state directory;
- with `--session-file`, the creator session it registered for its own Inboxes.

It never clears or deletes another subscription, event or badge of the session
under test, and it never ends that session (a session is only ever ended by its own
owner). Cleanup:

1. cancels the run-owned subscription (a second cleanup treats "already gone" as the
   outcome, so cleanup is idempotent);
2. closes both run-owned Inbox instances through the management surface
   (`POST /api/v1/apps/inbox/resources/<id>/close`), and counts an Inbox closed only
   when the response carries `status: closed`;
3. ends the creator session when the run registered one itself;
4. removes the receiver token files;
5. writes `<state-dir>/archive.json` recording the run identity, the closed
   resources, the nonce, the reply event and the cleanup result.

`cleanup.complete` is true only when **every recorded Inbox** is confirmed closed and
the subscription/session state matches. A run that created an Inbox and then failed
(for example a token file that cannot be written) still records that Inbox, so
`amg demo cleanup` closes it; a cleanup that cannot reach the management key reports
`complete=false` and leaves the truth in the archive instead of claiming success.

AMG has no history delete API, so the two demo events are **not** physically
deleted; they stay inside the gateway's finite retention window. Adding a
delete-user-data endpoint just to tidy a demo is explicitly out of scope. The
archive is the owned, human-readable record of what the demo left behind and why.

The management key is read from `--management-key-file` or
`<data-dir>/management.key`; it is never printed and never embedded in the report.

## Preconditions from the install flow

Run the demo only after the install steps that establish them:

1. `amg setup <harness>` (or `amg connect` for the standalone fallback) wrote the
   host entry, and the host **reloaded** it;
2. `amg doctor --json` reported `summary.fail == 0` when the build has `doctor`;
3. the real in-host tool call (`amg_apps`) succeeded at least once, so the session
   under test is registered and the bridge is loaded.

`configurationready` repeats 1–3 as observable conditions; only the completed
roundtrip proves the host actually loaded the bridge and passed a real message.
Keep the three statements separate in any report: *configuration ready*,
*host loaded*, *real message passed*.

## Real-host receipt

`scripts/install-roundtrip-demo.sh` is the script the install Skill calls.

```sh
# the install Skill's normal case: the requesting session performs the steps with
# its own loaded bridge. --no-wait prints the steps and returns; the background run
# keeps going, verifies the reply and cleans up.
bash scripts/install-roundtrip-demo.sh --host manual --no-wait

# acceptance receipt with a real host: `amg setup omp` into a temporary config root,
# the host loads that installed extension, and a real model turn performs the five
# steps with the machine's existing login.
bash scripts/install-roundtrip-demo.sh --host omp --timeout 240

# alternate: Claude Code with a temporary --mcp-config
bash scripts/install-roundtrip-demo.sh --host claude --timeout 240
```

The script builds `amg`, starts a throwaway gateway on an OS-assigned loopback
port with a temporary data directory (or uses `--url` for a running gateway), and
runs `amg demo run` in the background.

- `--host omp`: the run prepares its two Inboxes and waits for the host's session id
  (`--session-file`). The script then runs
  `amg setup omp --config-root <temporary> --state-dir <temporary> --url <gateway>
  --token-file <delivery token> --extension-source <repo>/extensions`, and starts
  `omp -p "<wait for the demo message, then read and reply>" --cwd <temporary
  workspace> --auto-approve` with `PI_CODING_AGENT_DIR=<temporary>/.omp/agent`, so
  extension discovery reads exactly the package `amg setup omp` wrote. There is no
  `--no-extensions` and no substitute `.mcp.json`: the AMG tools and the session
  registration come from the installed entry, and the run binds the id that entry
  registered (`[AMG] session <id> registered`). The script asserts (a) the setup
  report recorded the installed `extensions/amg/lib/omp/index.ts`, (b) that
  registration line exists, and (c) the transcript shows the `amg_open`/`amg_send`
  calls. Those two calls are not read from human-readable output: the script parses
  the host's own session JSONL with `scripts/roundtrip-host-calls.py`, requiring an
  `amg_open` for this run's delivered event id and an `amg_send` addressing the
  receipt Inbox with this run's nonce. A missing or argument-mismatched call exits
  non-zero (`--check-host-calls DIR --event ID --nonce N --reply CHANNEL` runs that
  gate alone). Removing the installed package makes the receipt fail instead of
  silently falling back to another tool source. Because a print-mode turn is busy while it
  polls and the host's live notification injection into a busy turn is a separate
  limitation, the script passes `--notify=false` and the host polls `amg_app`: the red
  dot is proven as the unread badge, and the notification path is not claimed for this
  batch receipt.
- `--host claude`: writes a temporary MCP config with `amg connect` and runs
  `claude -p ... --mcp-config <temporary file> --allowedTools mcp__amg__*
  --session-id <session>`. This proves the MCP bridge path, not the omp extension
  path.

No mode touches the user's harness configuration or global install: only temporary
config roots, workspaces and session storage are written. The real host must have
working model access; a host whose provider is unreachable fails the receipt (the
run times out and is reported as such, never as a pass). The script exits `0` only
when the final report is `replied` with `cleanup.complete=true`.

## Evidence to keep

- the final machine JSON (`amg demo run --json`);
- `<state-dir>/archive.json`;
- the real host transcript when the `omp` or `claude` mode ran;
- the before/after subscription listing for the session under test, showing the
  run-owned subscription was cancelled and no other subscription changed.

## Install Skill append

The install Skill (`.agents/skills/amg-install/SKILL.md`) ends with the demo as
its last, gated step. Append to its handoff section:

```md
## 8. Demonstrate the roundtrip (M6 gate)

With the bridge loaded (a real in-host `amg_apps` call succeeded), run:

    bash scripts/install-roundtrip-demo.sh --host manual --url "$URL" --session <session-id> --data-dir "$DATA_DIR" --state-dir "$DEMO_DIR"

Then do exactly the five host steps it prints, with the AMG tools of this session.
Report the final machine JSON: `replied` plus `cleanup.complete=true` is the only
pass. Keep `configuration ready`, `loaded`, and `real message passed` as three
separate statements. The contract is
`docs/development/install-roundtrip-demo.md`; the run owns its two Inboxes, its one
subscription, its token files and its state directory, and closes them at the end.
```

The same text lives in `.agents/skills/amg-install/ROUNDTRIP-DEMO.md`, so this append
merges beside the Skill source instead of rewriting it. The script blocks until the
run finishes (or the deadline passes); start it in the background, or pass
`--no-wait` after printing the steps, and observe `<state-dir>/run.json`.
