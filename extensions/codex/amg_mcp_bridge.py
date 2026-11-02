#!/usr/bin/env python3
# AMG MCP bridge for the Codex harness.
#
# Codex snapshots the MCP tool catalog when a turn starts, so this bridge must
# be ready the moment Codex launches it. It therefore never invents or waits for
# a session id at startup: it answers `initialize` and `tools/list` immediately
# from the gateway's own tool schemas, exactly like an extension would.
#
# The calling session is taken from Codex's own turn metadata on every
# `tools/call` (`params._meta["x-codex-turn-metadata"]["session_id"]`), which is
# the same authoritative id the SessionStart hook registers with the gateway.
#
# `amg setup` installs this bridge once per user under the shared Codex home and
# substitutes an empty session-id-file token. Such a deployment owns no run, so
# a call without turn metadata refuses to guess instead of borrowing an id that
# belongs to another, possibly ended, session. A per-run deployment leaves the
# token unsubstituted and writes the SessionStart hook's id file beside this
# bridge; only then is that run-owned file read, with a bounded wait, as the one
# session this run established.
#
# stdout carries JSON-RPC frames only; every diagnostic goes to stderr.

import json
import os
import sys
import time
import urllib.error
import urllib.request

AMG_MCP_URL = "@AMG_URL@"
AMG_MCP_TOKEN_FILE = "@AMG_TOKEN_FILE@"
AMG_MCP_SESSION_PLACEHOLDER = "@AMG_SESSION_ID_FILE@"
AMG_MCP_WAIT_SECONDS = 15.0
AMG_MCP_TOOL_TIMEOUT = 120.0


class CredentialError(Exception):
    """The configured AMG credential could not be read."""


def _is_unsubstituted(value):
    """True while the installer left one of its @AMG_...@ tokens in place.

    `amg setup` substitutes every token it owns; the per-run runtime provider
    renders only the gateway URL. An unsubstituted token therefore means "this
    deployment does not configure that value", never a literal path or file
    name.
    """
    return value.startswith("@AMG_") and value.endswith("@")


def _session_id_file(configured):
    """Resolve the session-id file this deployment may read.

    Empty means the deployment owns no run (user-level install) and therefore
    has no fallback. An unsubstituted token names the id file the run's own
    SessionStart hook writes beside this bridge.
    """
    if not configured:
        return ""
    if _is_unsubstituted(configured):
        return os.path.join(os.path.dirname(os.path.abspath(__file__)), "codex-session.id")
    return configured


AMG_MCP_SESSION_ID_FILE = _session_id_file(AMG_MCP_SESSION_PLACEHOLDER)
if _is_unsubstituted(AMG_MCP_TOKEN_FILE):
    AMG_MCP_TOKEN_FILE = ""


def log(message):
    sys.stderr.write("amg codex mcp bridge: %s\n" % message)
    sys.stderr.flush()


def write_frame(message):
    sys.stdout.write(json.dumps(message, ensure_ascii=False) + "\n")
    sys.stdout.flush()


def auth_headers():
    if not AMG_MCP_TOKEN_FILE:
        return {}
    try:
        with open(AMG_MCP_TOKEN_FILE, "r", encoding="utf-8") as handle:
            token = handle.read().strip()
    except (OSError, UnicodeError) as exc:
        # Name the credential problem, never the credential: the file's bytes
        # are not read into the message.
        raise CredentialError(
            "the configured AMG credential file %s could not be read (%s); "
            "fix the token path or its permissions"
            % (AMG_MCP_TOKEN_FILE, getattr(exc, "strerror", None) or exc.__class__.__name__)
        ) from None
    return {"Authorization": "Bearer " + token} if token else {}


def http_json(method, path, body=None, headers=None, timeout=AMG_MCP_TOOL_TIMEOUT):
    data = None
    if body is not None:
        data = body if isinstance(body, bytes) else json.dumps(body).encode("utf-8")
    merged = {"Content-Type": "application/json"}
    merged.update(auth_headers())
    merged.update(headers or {})
    request = urllib.request.Request(
        AMG_MCP_URL.rstrip("/") + path, data=data, method=method, headers=merged
    )
    with urllib.request.urlopen(request, timeout=timeout) as response:
        payload = response.read()
    return payload


def tools_from_gateway():
    schemas = json.loads(http_json("GET", "/api/v1/tool-schemas", timeout=20.0))
    tools = []
    for definition in schemas or []:
        name = (definition or {}).get("name")
        schema = (definition or {}).get("inputSchema")
        if not name or not isinstance(schema, dict):
            continue
        tools.append(
            {
                "name": name,
                "description": definition.get("description", ""),
                "inputSchema": schema,
            }
        )
    return tools


def turn_metadata(params):
    """Codex's per-call identity metadata.

    Codex normally sends the object itself; a transport that serializes the
    value as a JSON string is decoded rather than treated as absent.
    """
    meta = (params or {}).get("_meta")
    if not isinstance(meta, dict):
        return {}
    turn = meta.get("x-codex-turn-metadata")
    if isinstance(turn, str):
        try:
            turn = json.loads(turn)
        except ValueError:
            return {}
    return turn if isinstance(turn, dict) else {}


def session_from_call(params):
    turn = turn_metadata(params)
    session = turn.get("session_id") or turn.get("thread_id") or ""
    if session:
        return session, None
    # A user-level bridge owns no run, so there is no authoritative id to fall
    # back to. Guessing one would attribute this call to another session.
    if not AMG_MCP_SESSION_ID_FILE:
        return "", (
            "AMG refused this call: it carried no x-codex-turn-metadata.session_id, "
            "and this user-level bridge owns no run-scoped session id. AMG never "
            "guesses a session; retry from a Codex turn that sends turn metadata."
        )
    deadline = time.time() + AMG_MCP_WAIT_SECONDS
    while time.time() < deadline:
        try:
            with open(AMG_MCP_SESSION_ID_FILE, "r", encoding="utf-8") as handle:
                value = handle.read().strip()
            if value:
                return value, None
        except FileNotFoundError:
            pass
        except OSError as exc:
            return "", "this run's session id file could not be read: %s" % exc
        time.sleep(0.1)
    return "", (
        "the call carried no session metadata and this run's SessionStart hook "
        "recorded no session id within %.0fs" % AMG_MCP_WAIT_SECONDS
    )


def handle_tools_call(msg_id, params):
    name = (params or {}).get("name") or ""
    arguments = (params or {}).get("arguments")
    if not name:
        write_frame({"jsonrpc": "2.0", "id": msg_id, "error": {"code": -32602, "message": "tools/call requires a name"}})
        return
    session, problem = session_from_call(params)
    if not session:
        write_frame(
            {
                "jsonrpc": "2.0",
                "id": msg_id,
                "result": {"content": [{"type": "text", "text": problem}], "isError": True},
            }
        )
        return
    if arguments is None:
        arguments = {}
    headers = {"Content-Type": "application/json", "X-AMG-Session-ID": session}
    meta = (params or {}).get("_meta")
    meta = meta if isinstance(meta, dict) else {}
    operation_id = meta.get("amg/operation-id")
    if isinstance(operation_id, str) and operation_id.strip():
        headers["Idempotency-Key"] = operation_id.strip()
    try:
        body = http_json("POST", "/api/v1/tools/" + name, arguments, headers)
    except urllib.error.HTTPError as exc:
        detail = ""
        try:
            detail = exc.read().decode("utf-8", "replace")
        except Exception:  # noqa: BLE001 - a failed body read must not hide the status
            detail = ""
        text = "AMG tool %s failed: HTTP %d %s" % (name, exc.code, detail.strip())
        write_frame(
            {"jsonrpc": "2.0", "id": msg_id, "result": {"content": [{"type": "text", "text": text}], "isError": True}}
        )
        return
    except CredentialError as exc:
        text = "AMG tool %s was not sent: %s" % (name, exc)
        write_frame(
            {"jsonrpc": "2.0", "id": msg_id, "result": {"content": [{"type": "text", "text": text}], "isError": True}}
        )
        return
    except Exception as exc:  # noqa: BLE001 - the bridge reports its own transport failure
        text = "AMG tool %s could not reach the gateway: %s" % (name, exc)
        write_frame(
            {"jsonrpc": "2.0", "id": msg_id, "result": {"content": [{"type": "text", "text": text}], "isError": True}}
        )
        return
    text = body.decode("utf-8", "replace")
    write_frame(
        {"jsonrpc": "2.0", "id": msg_id, "result": {"content": [{"type": "text", "text": text}], "isError": False}}
    )


def main():
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            msg = json.loads(line)
        except ValueError:
            log("dropping a frame that is not JSON")
            continue
        method = msg.get("method")
        msg_id = msg.get("id")
        if method == "initialize":
            params = msg.get("params") or {}
            write_frame(
                {
                    "jsonrpc": "2.0",
                    "id": msg_id,
                    "result": {
                        "protocolVersion": params.get("protocolVersion") or "2025-06-18",
                        "capabilities": {"tools": {"listChanged": False}},
                        "serverInfo": {"name": "amg", "version": "0.1.0"},
                    },
                }
            )
        elif method == "notifications/initialized" or method == "notifications/cancelled":
            continue
        elif method == "ping":
            write_frame({"jsonrpc": "2.0", "id": msg_id, "result": {}})
        elif method == "tools/list":
            try:
                tools = tools_from_gateway()
            except Exception as exc:  # noqa: BLE001 - a failed catalog is reported, not faked
                write_frame(
                    {
                        "jsonrpc": "2.0",
                        "id": msg_id,
                        "error": {"code": -32000, "message": "AMG tool catalog unavailable: %s" % exc},
                    }
                )
                continue
            write_frame({"jsonrpc": "2.0", "id": msg_id, "result": {"tools": tools}})
        elif method == "tools/call":
            handle_tools_call(msg_id, msg.get("params") or {})
        elif msg_id is not None:
            write_frame(
                {
                    "jsonrpc": "2.0",
                    "id": msg_id,
                    "error": {"code": -32601, "message": "unsupported method %s" % method},
                }
            )


if __name__ == "__main__":
    main()
