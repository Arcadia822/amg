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
bash scripts/install-roundtrip-demo.sh --host manual \
  --url "$URL" --session <real-session-id> \
  --data-dir "$DATA_DIR" --state-dir "$DEMO_DIR"
```

The script delivers a nonce into this session's Inbox from an independent background
program. It prints the exact five host steps; perform them with this session's AMG
tools:

1. `amg_apps` — the inbox badge appears (red dot).
2. `amg_notifications` — the delivered message raised a notification.
3. `amg_app {"app_id":"inbox"}` — locate the message.
4. `amg_open {"event_id":"..."}` — read it; this marks it seen and clears the dot.
5. `amg_send ... target=<data.reply_to>, data.nonce=<data.nonce>` — answer the
   sender with the exact nonce from the message.

Report the final machine JSON. Pass requires `state=replied` with
`expected_nonce == verified_nonce` and `cleanup.complete=true`. `timeout` and
`failed` are failures; never restate them as a pass.

The demo owns two Inbox instances, one in-session subscription, its receiver token
files and its state directory, and closes all of them at the end. It never deletes
events (AMG has no history delete API; the two demo events stay inside the gateway
retention window), never clears another subscription or badge, and never ends the
session under test. `--host omp` or `--host claude` runs the same five steps as an
automated receipt with a temporary MCP configuration and the machine's existing
model login. Without `--url` the script starts a throwaway gateway on an OS-assigned
loopback port with a temporary data directory, so its own checks never touch the
real gateway's state.
