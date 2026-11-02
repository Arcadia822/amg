# Install Skill append: roundtrip demo (FAC-30)

This file is the demo half of the install Skill: it is `SKILL.md` step 8, between
verification and handoff. Contract and full details:
`docs/development/install-roundtrip-demo.md`.

## 8. Demonstrate the roundtrip (M6 gate)

Run this only in a host session that already listed AMG's tools and completed a real
`amg_apps` call, which means after the restart in `SKILL.md` step 7. A `doctor` pass,
a written config, or a shell `amg tool` call is not this gate: an unloaded host can
produce all three. Configuration ready, host loaded and a real message passed are
three separate statements; only this step proves the third.

```sh
# --no-wait prints the host steps and returns: this session cannot act while the
# script blocks waiting for the receipt. The background run keeps going and cleans
# itself up once the reply is verified (or its deadline passes).
bash scripts/install-roundtrip-demo.sh --host manual --no-wait \
  --url "$URL" --session <host-published-session-id> \
  --state-dir "$DEMO_DIR"
```

`$AMG_BIN` is the CLI from step 1, `$URL` is `$GW_URL` — the address the preflight
selected and step 5 persisted, passed the same way steps 6 and 7 pass it, never
whatever `AMG_URL` happens to hold — and `<host-published-session-id>` is the id
this host handed its own session. Never substitute a minted id: an id the gateway
does not know cannot receive the nonce.

The run owned the delivery Inbox and its token, so the loaded bridge must read that
token (`<DEMO_DIR>/delivery.token`, printed by the script) to read the message; in
the automated `--host omp` receipt `amg setup omp --token-file` records exactly that
path. After the run, its Inboxes are closed and the token file is removed with them;
the host's long-term token belongs to the Skill's own setup step (FAC-22 default
addresses), not to this demonstration.

The script delivers a nonce into this session's Inbox from an independent background
program and prints the exact five host steps. Perform them with this session's AMG
tools:

1. `amg_apps` — the inbox badge appears (red dot).
2. `amg_notifications` — the delivered message raised a notification.
3. `amg_app {"app_id":"inbox"}` — locate the message.
4. `amg_open {"event_id":"..."}` — read it; this marks it seen and clears the dot.
5. `amg_send ... target=<data.reply_to>, data.nonce=<data.nonce>` — answer the
   sender with the exact nonce from the message.

Then read the result:

```sh
"$AMG_BIN" demo status --state-dir "$DEMO_DIR" --json
```

Pass requires `state=replied` with `expected_nonce == verified_nonce` and
`cleanup.complete=true`. `timeout` and `failed` are failures; never restate them as
a pass.

The demo owns two Inbox instances, one in-session subscription, its receiver token
files, its state directory and (when the host's session id is not known up front) the
creator session it registered itself, and it closes/ends all of them at the end. It
never deletes events (AMG has no history delete API; the two demo events stay inside
the gateway retention window), never clears another subscription or badge, and never
ends the session under test. A creation that fails after the gateway already made the
Inbox still records that Inbox so cleanup closes it; `cleanup.complete` is only true
once every recorded Inbox is confirmed closed.

`--host omp` is the acceptance receipt: it runs `amg setup omp` into a temporary
config root, starts the host with that root's agent directory so the **installed
extension** (not a substitute `.mcp.json`, no `--no-extensions`) provides the AMG
tools and registers the host's own session id, then binds that id and runs the five
steps with the machine's existing model login. `--host claude` is the alternate
MCP-config path. Without `--url` the script starts a throwaway gateway on an
OS-assigned loopback port with a temporary data directory, so its own checks never
touch the real gateway's state.

There is no automated `--host codex` receipt yet: the script accepts `claude`, `omp`
and `manual`. In a Codex session use `--host manual`, perform the five steps there,
and report that the automated receipt was `omp` or `claude`. Do not describe a manual
run as an automated one, and do not add a codex mode to this file before the script
has one.
