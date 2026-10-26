#!/usr/bin/env python3
"""Real end-to-end smoke for the AMG Claude Code plugin.

Runs against a live, isolated gateway and drives the plugin's own hooks and MCP
launcher. Every assertion reads the gateway's authoritative state or the MCP
server's actual stdio behaviour; nothing is inferred from JSON that merely parses.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import urllib.error
import urllib.request

BASE = os.environ["AMG_URL"].rstrip("/")
PLUGIN = os.path.abspath("plugins/claude")
SCRIPT = os.path.join(PLUGIN, "scripts", "amg_plugin.py")
AMG_BIN = os.path.abspath("bin/amg")
RUN_TAG = os.urandom(8).hex()
SESSION = f"fac27smoke{RUN_TAG}start"

failures: list[str] = []
checks: list[str] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    checks.append(f"{'PASS' if ok else 'FAIL'} {name}{(' — ' + detail) if detail else ''}")
    if not ok:
        failures.append(name)


def http(method: str, path: str, body: dict | None = None, session: str | None = None, token: str | None = None) -> tuple[int, object]:
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(BASE + path, data=data, method=method)
    req.add_header("Content-Type", "application/json")
    if session:
        req.add_header("X-AMG-Session-ID", session)
    if token:
        req.add_header("Authorization", f"Bearer {token}")
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            raw = resp.read().decode()
            return resp.status, (json.loads(raw) if raw.strip() else None)
    except urllib.error.HTTPError as err:
        raw = err.read().decode()
        try:
            return err.code, json.loads(raw) if raw.strip() else None
        except ValueError:
            return err.code, raw


def hook(name: str, payload: dict, env: dict | None = None) -> tuple[int, str, str]:
    full_env = dict(os.environ)
    full_env["AMG_URL"] = BASE
    full_env["AMG_BIN"] = AMG_BIN
    if env:
        full_env.update(env)
    proc = subprocess.run(
        [sys.executable, SCRIPT, "hook", name],
        input=json.dumps(payload),
        capture_output=True,
        text=True,
        env=full_env,
        timeout=30,
    )
    return proc.returncode, proc.stdout, proc.stderr


def subscriber(session_id: str) -> dict | None:
    _, subs = http("GET", "/api/v1/subscribers")
    for item in subs or []:
        if item.get("id") == session_id:
            return item
    return None


# --- 1. SessionStart registers with the authoritative session id -------------
code, out, err = hook("session-start", {"session_id": SESSION, "cwd": os.getcwd(), "hook_event_name": "SessionStart", "source": "startup"})
check("session-start exit 0", code == 0, f"exit={code} err={err.strip()[:120]}")
check("session-start prints one unread status line", "AMG：" in out and "会话已登记" in out, out.strip().splitlines()[0][:100] if out.strip() else "no output")

sub = subscriber(SESSION)
check("gateway has the session registered", sub is not None and sub.get("kind") == "session")
check("registered harness is claude-code", (sub or {}).get("harness") == "claude-code", str((sub or {}).get("harness")))
check("registered workspace is the hook cwd", (sub or {}).get("workspace") == os.getcwd(), str((sub or {}).get("workspace")))
check("registered session is active", (sub or {}).get("status") == "active", str((sub or {}).get("status")))

# --- 2. Re-running SessionStart (resume) does not duplicate or overwrite -----
code2, out2, _ = hook("session-start", {"session_id": SESSION, "cwd": os.getcwd(), "hook_event_name": "SessionStart", "source": "resume"})
_, subs = http("GET", "/api/v1/subscribers")
same = [s for s in subs or [] if s.get("id") == SESSION]
check("resume registration stays one row", len(same) == 1, f"rows={len(same)}")
check("resume keeps the original workspace", same[0].get("workspace") == os.getcwd())
check("resume exit 0", code2 == 0)

# --- 3. Runtime-launched sessions are not registered by the plugin ----------
RUNTIME_SID = f"fac27smoke{RUN_TAG}runtime"
code3, out3, _ = hook(
    "session-start",
    {"session_id": RUNTIME_SID, "cwd": os.getcwd(), "hook_event_name": "SessionStart", "source": "startup"},
    env={"AMG_TRIGGER_ID": "trg_probe_1"},
)
check("runtime-launched session-start exit 0", code3 == 0)
check("runtime-launched session is left to the launch path", subscriber(RUNTIME_SID) is None, out3.strip()[:80])
check("runtime-launched session says so", "Runtime" in out3, out3.strip()[:80])

# --- 4. Unread status is real: an Inbox receiver token, a subscription, a message
# The Inbox App is protected: its events reach a session only through an
# `app=inbox` in-session subscription that names the inbox and carries the
# receiver token. The plugin reads that token from AMG_TOKEN_FILE, so the smoke
# configures the same private file a real user would.
code, created = http("POST", "/api/v1/tools/amg_inbox_create", {"name": "fac27 smoke"}, session=SESSION)
check("inbox created for the session", code == 200 and isinstance(created, dict) and created.get("inbox"), f"status={code}")
inbox_id = (created or {}).get("inbox", {}).get("id") if isinstance(created, dict) else None
token = (created or {}).get("token") if isinstance(created, dict) else None
check("inbox create returned a receiver token", bool(token))

token_file = None
if inbox_id and token:
    fd, token_file = tempfile.mkstemp(prefix="amg-token-", suffix=".txt")
    os.write(fd, token.encode())
    os.close(fd)
    os.chmod(token_file, 0o600)

    sub_code, subscribed = http(
        "POST",
        "/api/v1/tools/amg_subscribe",
        {"app": "inbox", "filters": [{"path": "data.inbox_id", "op": "eq", "value": inbox_id}]},
        session=SESSION,
        token=token,
    )
    check("in-session inbox subscription created", sub_code == 200, f"status={sub_code} {str(subscribed)[:100]}")

    send_code, sent = http(
        "POST",
        "/api/v1/tools/amg_send",
        {"format": "amg.message.v1", "target": f"inbox.{inbox_id}", "title": "fac27", "content": "roundtrip body", "data": {}},
        session=SESSION,
    )
    check("amg_send accepted five-argument message", send_code == 200, f"status={send_code} {str(sent)[:100]}")

    # The unread count the plugin prints must reflect the real badge state,
    # which the token-scoped amg_apps call exposes.
    code, out, _ = hook(
        "session-start",
        {"session_id": SESSION, "cwd": os.getcwd(), "hook_event_name": "SessionStart", "source": "resume"},
        env={"AMG_TOKEN_FILE": token_file},
    )
    check("session-start reports the real unread count", "1 条未读" in out, out.strip().splitlines()[0][:110] if out.strip() else "no output")

    # --- 5. Throttled turn hint: first prompt shows it, second is throttled --
    code, hint1, _ = hook(
        "user-prompt",
        {"session_id": SESSION, "hook_event_name": "UserPromptSubmit", "user_prompt": "hello"},
        env={"AMG_TOKEN_FILE": token_file},
    )
    check("first turn attaches an unread hint", "条未读" in hint1 and "amg_apps" in hint1, hint1.strip()[:110])
    code, hint2, _ = hook(
        "user-prompt",
        {"session_id": SESSION, "hook_event_name": "UserPromptSubmit", "user_prompt": "again"},
        env={"AMG_TOKEN_FILE": token_file},
    )
    check("second turn is throttled", hint2.strip() == "", repr(hint2[:80]))

    # --- 6. Reading through the gateway marks seen; the hint then stops ------
    _, apps = http("POST", "/api/v1/tools/amg_apps", {}, session=SESSION, token=token)
    app_ids = [a.get("app", {}).get("id") for a in apps or []]
    check("amg_apps lists the subscribed inbox app", "inbox" in app_ids, str(app_ids))
    _, events = http("POST", "/api/v1/tools/amg_app", {"app_id": "inbox", "limit": 10}, session=SESSION, token=token)
    rows = (events or {}).get("events") or (events if isinstance(events, list) else [])
    event_id = None
    if isinstance(rows, list) and rows:
        event_id = rows[0].get("id")
    check("amg_app returns the delivered event", bool(event_id), str(rows)[:120])
    if event_id:
        open_code, opened = http("POST", "/api/v1/tools/amg_open", {"event_id": event_id}, session=SESSION, token=token)
        check("amg_open reads the event body", open_code == 200 and "roundtrip body" in json.dumps(opened), f"status={open_code}")
        _, apps_after = http("POST", "/api/v1/tools/amg_apps", {}, session=SESSION, token=token)
        unread_after = sum(a.get("unread_count", 0) for a in apps_after or [])
        check("unread clears after the read", unread_after == 0, f"unread={unread_after}")
        code, out, _ = hook(
            "session-start",
            {"session_id": SESSION, "cwd": os.getcwd(), "hook_event_name": "SessionStart", "source": "resume"},
            env={"AMG_TOKEN_FILE": token_file},
        )
        check("session-start reports no unread after the read", "暂无未读" in out, out.strip().splitlines()[0][:110] if out.strip() else "no output")

if token_file:
    try:
        os.unlink(token_file)
    except OSError:
        pass

# --- 7. SessionEnd posts the real end fact ----------------------------------
code, out, err = hook("session-end", {"session_id": SESSION, "hook_event_name": "SessionEnd", "reason": "clear"})
check("session-end exit 0", code == 0, f"exit={code} err={err.strip()[:120]}")
sub = subscriber(SESSION)
check("gateway marks the session ended", (sub or {}).get("status") == "ended", str((sub or {}).get("status")))

# Repeating the end fact must not fail the hook.
code, _, _ = hook("session-end", {"session_id": SESSION, "hook_event_name": "SessionEnd", "reason": "other"})
check("repeated session-end stays exit 0", code == 0)

# --- 8. An ended session is refused, not silently revived -------------------
code, out, _ = hook("session-start", {"session_id": SESSION, "cwd": os.getcwd(), "hook_event_name": "SessionStart", "source": "startup"})
check("ended session is refused on re-registration", "已结束" in out, out.strip()[:100])
sub = subscriber(SESSION)
check("refused session stays ended", (sub or {}).get("status") == "ended", str((sub or {}).get("status")))

# --- 9. Runtime-launched sessions do not post their own end fact ------------
code, _, _ = hook("session-end", {"session_id": RUNTIME_SID, "hook_event_name": "SessionEnd", "reason": "other"}, env={"AMG_TRIGGER_ID": "trg_probe_1"})
check("runtime-launched session-end is a no-op", code == 0 and subscriber(RUNTIME_SID) is None)

# --- 10. Unreachable gateway never breaks a session -------------------------
DEAD = "http://127.0.0.1:1"
code, out, err = hook("session-start", {"session_id": "dead-gw", "cwd": os.getcwd(), "hook_event_name": "SessionStart"}, env={"AMG_URL": DEAD})
check("unreachable gateway keeps session-start exit 0", code == 0, f"exit={code}")
check("unreachable gateway is reported plainly", "不可达" in out, out.strip()[:100])
code, out, _ = hook("user-prompt", {"session_id": "dead-gw", "hook_event_name": "UserPromptSubmit"}, env={"AMG_URL": DEAD})
check("unreachable gateway keeps turn hints silent", code == 0 and out.strip() == "")
code, _, _ = hook("session-end", {"session_id": "dead-gw", "hook_event_name": "SessionEnd"}, env={"AMG_URL": DEAD})
check("unreachable gateway keeps session-end exit 0", code == 0)

# A broken credential file is a token-file problem, not an unreachable gateway.
missing_token = os.path.join(tempfile.gettempdir(), f"amg-missing-{RUN_TAG}.txt")
CRED_SID = f"fac27smoke{RUN_TAG}cred"
code, out, err = hook("session-start", {"session_id": CRED_SID, "cwd": os.getcwd(), "hook_event_name": "SessionStart", "source": "startup"}, env={"AMG_TOKEN_FILE": missing_token})
check("unreadable token file keeps session-start exit 0", code == 0, f"exit={code}")
check("session-start blames the token file, not the gateway", "凭据文件" in out and missing_token in out and "不可达" not in out, out.strip()[:120])
code, out, err = hook("session-end", {"session_id": CRED_SID, "hook_event_name": "SessionEnd", "reason": "other"}, env={"AMG_TOKEN_FILE": missing_token})
check("unreadable token file keeps session-end exit 0", code == 0, f"exit={code}")
check("session-end blames the token file, not the gateway", "凭据文件" in err and missing_token in err and "不可达" not in err, err.strip()[:120])

# --- 11. The MCP launcher serves the gateway's own tool list ----------------
LIVE_SID = f"fac27smoke{RUN_TAG}live"
hook("session-start", {"session_id": LIVE_SID, "cwd": os.getcwd(), "hook_event_name": "SessionStart", "source": "startup"})

env = dict(os.environ)
env.update({"AMG_URL": BASE, "AMG_BIN": AMG_BIN, "CLAUDE_CODE_SESSION_ID": LIVE_SID})
proc = subprocess.Popen(
    [sys.executable, SCRIPT, "mcp"],
    stdin=subprocess.PIPE,
    stdout=subprocess.PIPE,
    stderr=subprocess.PIPE,
    env=env,
    text=True,
)


def rpc(payload: dict) -> dict:
    assert proc.stdin and proc.stdout
    proc.stdin.write(json.dumps(payload) + "\n")
    proc.stdin.flush()
    line = proc.stdout.readline()
    return json.loads(line) if line.strip() else {}


init = rpc({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2024-11-05", "capabilities": {}, "clientInfo": {"name": "smoke", "version": "0"}}})
server_name = ((init.get("result") or {}).get("serverInfo") or {}).get("name", "")
check("MCP initialize answered", bool(init.get("result")), str(init)[:120])
proc.stdin.write(json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"}) + "\n")
proc.stdin.flush()

listed = rpc({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}})
tools = sorted(t.get("name") for t in (listed.get("result") or {}).get("tools", []))
_, schemas = http("GET", "/api/v1/tool-schemas")
served = sorted(d.get("name") for d in schemas or [])
check("MCP serves the gateway's tool list", bool(served) and tools == served, f"mcp={len(tools)} gw={len(served)}")
check("MCP exposes amg_send", "amg_send" in tools, str(tools[:6]))
check("MCP exposes amg_inbox_create", "amg_inbox_create" in tools)

called = rpc({"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "amg_apps", "arguments": {}}})
content = (called.get("result") or {}).get("content") or []
text = content[0].get("text", "") if content else ""
check("MCP tools/call reaches the gateway", not called.get("error") and text.strip() != "", str(called)[:140])

# A tool call through MCP must carry the authoritative session id, not a guess.
send_rpc = rpc({"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": {"name": "amg_inbox_create", "arguments": {"name": "mcp smoke"}}})
send_text = ((send_rpc.get("result") or {}).get("content") or [{}])[0].get("text", "")
created_via_mcp = json.loads(send_text) if send_text.strip().startswith("{") else {}
owner = (created_via_mcp.get("inbox") or {}).get("owner_id")
check("MCP-created inbox belongs to the live session", owner == LIVE_SID, f"owner={owner} {send_text[:80]}")

proc.stdin.close()
try:
    proc.wait(timeout=10)
    exited = True
except subprocess.TimeoutExpired:
    proc.kill()
    exited = False
check("MCP server exits when stdin closes", exited and proc.returncode == 0, f"exited={exited} rc={proc.returncode}")

# The SessionEnd reason the hook matcher used to drop must produce the end fact.
code, _, _ = hook("session-end", {"session_id": LIVE_SID, "hook_event_name": "SessionEnd", "reason": "resume"})
check("session-end with reason=resume posts the end fact", code == 0 and (subscriber(LIVE_SID) or {}).get("status") == "ended")

# --- 12. The MCP launcher refuses to invent a session identity --------------
env2 = dict(os.environ)
env2.pop("CLAUDE_CODE_SESSION_ID", None)
env2.update({"AMG_URL": BASE, "AMG_BIN": AMG_BIN})
proc2 = subprocess.run([sys.executable, SCRIPT, "mcp"], capture_output=True, text=True, env=env2, timeout=20)
check("MCP refuses a missing session identity", proc2.returncode != 0 and "CLAUDE_CODE_SESSION_ID" in proc2.stderr, proc2.stderr.strip()[:100])

# --- 13. AMG_BIN is resolved like an executable, not merely checked non-empty
env3 = dict(os.environ)
env3.update({"AMG_URL": BASE, "CLAUDE_CODE_SESSION_ID": LIVE_SID, "AMG_BIN": "/nonexistent/amg"})
proc3 = subprocess.run([sys.executable, SCRIPT, "mcp"], capture_output=True, text=True, env=env3, timeout=20)
check("MCP fails loudly on a missing AMG_BIN path", proc3.returncode != 0 and "AMG" in proc3.stderr, proc3.stderr.strip()[:100])

shim_dir = tempfile.mkdtemp(prefix="amg-path-")
shim = os.path.join(shim_dir, "amg")
with open(shim, "w", encoding="utf-8") as handle:
    handle.write("#!/bin/sh\necho amg-path-shim-executed\n")
os.chmod(shim, 0o755)
env4 = dict(os.environ)
env4.update({"AMG_URL": BASE, "CLAUDE_CODE_SESSION_ID": LIVE_SID, "AMG_BIN": "amg", "PATH": shim_dir + os.pathsep + os.environ.get("PATH", "")})
proc4 = subprocess.run([sys.executable, SCRIPT, "mcp"], capture_output=True, text=True, env=env4, timeout=20)
os.unlink(shim)
os.rmdir(shim_dir)
check("MCP resolves a bare AMG_BIN through PATH", proc4.returncode == 0 and "amg-path-shim-executed" in proc4.stdout, f"rc={proc4.returncode} out={proc4.stdout.strip()[:80]} err={proc4.stderr.strip()[:80]}")

print("\n".join(checks))
print(f"\n{len(checks) - len(failures)} pass / {len(failures)} fail")
if failures:
    print("FAILED: " + ", ".join(failures))
sys.exit(1 if failures else 0)
