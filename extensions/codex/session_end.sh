#!/bin/bash
# AMG SessionEnd hook for the Codex harness.
#
# Codex runs this hook when the main thread really ends: the TUI closed, the
# conversation was archived, or it went idle with no connected client. It is the
# official end hook, not the per-turn Stop hook, so it is the only event that may
# report the session as ended. The payload carries the same authoritative session
# id the SessionStart hook registered.
set -u

export AMG_HOOK_URL=@AMG_URL@

payload=$(cat)
if [ -z "$payload" ]; then
  exit 0
fi

exec python3 - "$payload" <<'AMG_PY'
import json
import os
import sys
import urllib.request

payload = json.loads(sys.argv[1])
session_id = payload.get("session_id") or ""
if not session_id:
    sys.exit(0)

request = urllib.request.Request(
    os.environ["AMG_HOOK_URL"].rstrip("/") + "/api/v1/sessions/" + session_id + "/end",
    data=b"{}",
    headers={"Content-Type": "application/json"},
    method="POST",
)
try:
    with urllib.request.urlopen(request, timeout=10) as response:
        if response.status >= 300:
            sys.stderr.write("amg codex session_end: end report HTTP %d\n" % response.status)
except Exception as exc:  # noqa: BLE001 - a hook reports its own failure
    sys.stderr.write("amg codex session_end: end report failed: %s\n" % exc)
    sys.exit(0)
AMG_PY
