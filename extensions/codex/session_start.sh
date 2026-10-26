#!/bin/bash
# AMG SessionStart hook for the Codex harness.
#
# The provider deploys this file (0600) into this run's owned directory and names
# it in a command-scope Codex config override, so nothing is written to the
# user's or the project's Codex configuration. Codex hands it one JSON object on
# stdin; its session_id is the authoritative Harness identity for this run and is
# never predicted, hashed or pre-created by the provider.
#
# Values are baked in by the provider at deploy time. The required identity file
# is written beside this script, so no path outside this run's directory is ever
# produced or guessed.
set -u

export AMG_HOOK_URL=@AMG_URL@
export AMG_HOOK_TRIGGER_ID=@AMG_TRIGGER_ID@
export AMG_HOOK_RUNTIME_ID=@AMG_RUNTIME_ID@
export AMG_HOOK_WORKSPACE=@AMG_WORKSPACE@

payload=$(cat)
if [ -z "$payload" ]; then
  echo "amg codex session_start: no hook payload on stdin" >&2
  exit 1
fi

hook_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd) || exit 1

exec python3 - "$payload" "$hook_dir" <<'AMG_PY'
import json
import os
import sys
import urllib.request

payload = json.loads(sys.argv[1])
hook_dir = sys.argv[2]
session_id = payload.get("session_id") or ""
if not session_id:
    sys.stderr.write("amg codex session_start: payload carries no session_id\n")
    sys.exit(1)

body = {
    "id": session_id,
    "kind": "session",
    "title": "Codex Session %s" % session_id[:8],
    "harness": "codex",
    "workspace": os.environ["AMG_HOOK_WORKSPACE"],
    "status": "active",
    "connected": True,
    "launch_settings": {
        "runtime": os.environ["AMG_HOOK_RUNTIME_ID"],
        "harness": "codex",
        "workspace": os.environ["AMG_HOOK_WORKSPACE"],
    },
    "launch_bound": True,
}
trigger_id = os.environ["AMG_HOOK_TRIGGER_ID"]
if trigger_id:
    body["trigger_id"] = trigger_id

request = urllib.request.Request(
    os.environ["AMG_HOOK_URL"].rstrip("/") + "/api/v1/sessions",
    data=json.dumps(body).encode("utf-8"),
    headers={"Content-Type": "application/json"},
    method="POST",
)
try:
    with urllib.request.urlopen(request, timeout=10) as response:
        if response.status >= 300:
            sys.stderr.write("amg codex session_start: registration HTTP %d\n" % response.status)
            sys.exit(1)
except Exception as exc:  # noqa: BLE001 - a hook reports its own failure
    sys.stderr.write("amg codex session_start: registration failed: %s\n" % exc)
    sys.exit(1)

# The MCP bridge reads this file only when a tool call carries no turn metadata.
# It is written after the gateway accepted the registration, so an id in it is
# always an id the gateway already knows.
path = os.path.join(hook_dir, "codex-session.id")
try:
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as handle:
        handle.write(session_id + "\n")
except OSError as exc:
    sys.stderr.write("amg codex session_start: id file write failed: %s\n" % exc)
    sys.exit(1)
AMG_PY
