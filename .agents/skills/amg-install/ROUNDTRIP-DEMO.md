# Install Skill append: roundtrip demo (FAC-30)

This file is the additive half of the install Skill's final step. `SKILL.md` lives
on the FAC-25 branch and is edited there; this file is safe to merge beside it and
is linked from the handoff section. Contract and full details:
`docs/development/install-roundtrip-demo.md`.

## 8. Demonstrate the roundtrip (M6 gate)

Run this only after the bridge is loaded — a real in-host `amg_apps` call already
succeeded. Configuration ready, host loaded and a real message passed are three
separate statements; only this step proves the third.

```sh
# --no-wait prints the host steps and returns: this session cannot act while the
# script blocks waiting for the receipt. The background run keeps going and cleans
# itself up once the reply is verified (or its deadline passes).
bash scripts/install-roundtrip-demo.sh --host manual --no-wait \
  --url "$URL" --session <real-session-id> \
  --data-dir "$DATA_DIR" --state-dir "$DEMO_DIR"
```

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
amg demo status --state-dir "$DEMO_DIR" --json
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
