#!/bin/bash
# AMG end-of-session report for the Codex harness.
#
# The provider's launch script runs Codex as its own child and invokes this file
# with that child's wait status once the process has really exited, so the end
# fact comes from the process this provider owns -- the authority the AMG
# contract names -- and never from a dropped transport, a quiet turn, or a pane
# that merely stopped drawing.
#
# The session id is the one the SessionStart hook registered, read back from the
# 0600 file it wrote after the gateway accepted that registration. This script
# therefore can only ever end a session the gateway already knows, and it
# reports at most once per run: a marker beside the id file makes a repeated
# invocation a no-op, and the gateway's own "already ended" answer is treated as
# the same end fact.
set -u

export AMG_HOOK_URL=@AMG_URL@

status="${1:-unknown}"
hook_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd) || exit 0

exec python3 - "$hook_dir" "$status" <<'AMG_PY'
import json
import os
import sys
import time
import urllib.error
import urllib.request

hook_dir, exit_status = sys.argv[1], sys.argv[2]
marker = os.path.join(hook_dir, "session-end.reported")
try:
    if os.path.exists(marker):
        sys.exit(0)
    with open(os.path.join(hook_dir, "codex-session.id")) as handle:
        session_id = handle.read().strip()
except OSError:
    # No registration was ever accepted for this run, so there is nothing the
    # gateway could be told to end.
    sys.exit(0)
if not session_id:
    sys.exit(0)

body = json.dumps({"reason": "process-exited", "exit_status": exit_status}).encode("utf-8")
url = os.environ["AMG_HOOK_URL"].rstrip("/") + "/api/v1/sessions/" + session_id + "/end"

settled = False
for attempt in range(3):
    request = urllib.request.Request(
        url, data=body, headers={"Content-Type": "application/json"}, method="POST"
    )
    try:
        with urllib.request.urlopen(request, timeout=5) as response:
            settled = response.status < 300
    except urllib.error.HTTPError as exc:
        detail = ""
        try:
            detail = exc.read().decode("utf-8", "replace")
        except OSError:
            pass
        if exc.code == 400 and "already ended" in detail:
            # The session is already ended: the same fact, reported before.
            settled = True
        else:
            sys.stderr.write("amg codex session_end: end report HTTP %d %s\n" % (exc.code, detail))
    except Exception as exc:  # noqa: BLE001 - a report states its own failure
        sys.stderr.write("amg codex session_end: end report failed: %s\n" % exc)
    if settled:
        break
    time.sleep(0.5)

if settled:
    try:
        descriptor = os.open(marker, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        os.close(descriptor)
    except OSError:
        pass
AMG_PY
