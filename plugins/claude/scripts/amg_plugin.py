#!/usr/bin/env python3
"""AMG Claude Code plugin runtime: hook handlers and the MCP launcher.

Session identity is never fabricated. A hook reads the authoritative
``session_id`` from the payload on stdin; the MCP launcher reads the same value
from ``CLAUDE_CODE_SESSION_ID``, which Claude Code exports to the processes it
spawns for the session. Every gateway touch is gated on FAC-18's hello
handshake: a gateway that does not expose ``/api/v1/hello`` or answers another
protocol is reported as not connected, and the MCP launcher refuses to start
against it. The gateway URL and the ``amg`` entry point come from
the runtime environment (``AMG_URL``, ``AMG_BIN``/``PATH``), never from a path
baked into this distribution.
"""

from __future__ import annotations

import json
import os
import shutil
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

DEFAULT_URL = "http://127.0.0.1:17890"
HARNESS = "claude-code"

# FAC-16 defaults, mirrored from extensions/shared/hints.ts: the background
# check interval, how long a snapshot stays trustworthy, and the display
# throttle are separate so a check never turns into a repeated hint.
CHECK_INTERVAL_SECONDS = 60
SNAPSHOT_FRESHNESS_SECONDS = 120
DISPLAY_THROTTLE_SECONDS = 600

HTTP_TIMEOUT_SECONDS = 3.0
MCP_WAIT_SECONDS = 5.0

# FAC-18's hello contract: GET /api/v1/hello answers {"protocol": "1"} for the
# gateway protocol this plugin speaks (internal/plugin/host.go
# SupportedProtocolVersion). The handshake runs before the plugin connects,
# serves tools, or reports a session.
SUPPORTED_PROTOCOL = "1"


class GatewayError(Exception):
    """A request the gateway answered with a non-2xx status."""

    def __init__(self, status: int, body: str):
        super().__init__(f"gateway HTTP {status}: {body.strip()}")
        self.status = status
        self.body = body


class CredentialError(OSError):
    """AMG_TOKEN_FILE is configured but cannot be read."""


class ProtocolError(Exception):
    """The gateway answered hello but does not speak this plugin's protocol."""

    def __init__(self, kind: str, detail: str = ""):
        super().__init__(detail or kind)
        self.kind = kind  # "missing" when hello is absent, "unknown" for any other protocol
        self.detail = detail


def gateway_url() -> str:
    return (os.environ.get("AMG_URL") or DEFAULT_URL).rstrip("/")


def bearer() -> str | None:
    """The receiver credential, read per request from AMG_TOKEN_FILE.

    An unreadable configured file fails the request closed instead of silently
    sending no credential, matching the extensions' credential contract.
    """
    path = os.environ.get("AMG_TOKEN_FILE")
    if not path:
        return None
    try:
        return Path(path).read_text(encoding="utf-8").strip()
    except (OSError, UnicodeDecodeError) as err:
        # A file that is not valid UTF-8 is a credential problem, not a gateway one.
        raise CredentialError(f"{path}: {err}") from err


def request(method: str, path: str, body: dict | None = None, session: str | None = None) -> object:
    url = gateway_url() + path
    data = None if body is None else json.dumps(body).encode("utf-8")
    req = urllib.request.Request(url, data=data, method=method)
    req.add_header("Content-Type", "application/json")
    if session:
        req.add_header("X-AMG-Session-ID", session)
    token = bearer()
    if token:
        req.add_header("Authorization", f"Bearer {token}")
    try:
        with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT_SECONDS) as resp:
            raw = resp.read().decode("utf-8")
    except urllib.error.HTTPError as err:
        raise GatewayError(err.code, err.read().decode("utf-8", "replace")) from err
    if not raw.strip():
        return None
    return json.loads(raw)


def hello() -> dict:
    """Probe the gateway's FAC-18 hello endpoint and require its protocol.

    ``missing`` means the gateway predates hello; ``unknown`` means it answered
    with a protocol this plugin does not speak. Both are ``ProtocolError``.
    Credential and transport failures keep their own types so hooks can still
    blame the token file and the unreachable gateway.
    """
    try:
        document = request("GET", "/api/v1/hello")
    except GatewayError as err:
        if err.status == 404:
            raise ProtocolError("missing") from err
        raise
    if not isinstance(document, dict):
        raise ProtocolError("unknown", "响应不是对象")
    protocol = document.get("protocol")
    if not isinstance(protocol, str) or not protocol.strip():
        raise ProtocolError("unknown", "未给出协议版本")
    if protocol.strip() != SUPPORTED_PROTOCOL:
        raise ProtocolError("unknown", protocol.strip())
    return document


def protocol_message(err: ProtocolError) -> str:
    """One line naming the concrete hello incompatibility."""
    if err.kind == "missing":
        return f"网关 {gateway_url()} 不提供 hello 探测（需要 FAC-18 及之后的网关）"
    return f"网关 {gateway_url()} hello 协议版本 {err.detail} 与插件支持的 {SUPPORTED_PROTOCOL} 不兼容"


def find_session(session_id: str) -> dict | None:
    subscribers = request("GET", "/api/v1/subscribers")
    if not isinstance(subscribers, list):
        return None
    for item in subscribers:
        if isinstance(item, dict) and item.get("id") == session_id:
            return item
    return None


def ensure_registered(session_id: str, workspace: str) -> str:
    """Return how this session stands with the gateway.

    ``runtime`` means the session was launched by an AMG Runtime (``AMG_TRIGGER_ID``
    is set) and that launch path owns its registration, so this plugin yields
    instead of registering a second time. Otherwise the session is registered
    with the same facts ``amg connect`` writes for this harness.
    """
    existing = find_session(session_id)
    if existing is not None:
        return "ended" if existing.get("status") == "ended" else "existing"
    if os.environ.get("AMG_TRIGGER_ID"):
        return "runtime"
    request(
        "POST",
        "/api/v1/sessions",
        {
            "id": session_id,
            "kind": "session",
            "title": f"{HARNESS} session {session_id}",
            "harness": HARNESS,
            "workspace": workspace,
            "launch_settings": {"harness": HARNESS, "workspace": workspace},
        },
    )
    return "registered"


def _is_feishu_app_badge(item: dict) -> bool:
    app = item.get("app") if isinstance(item.get("app"), dict) else {}
    app_id = str(app.get("id") or item.get("app_id") or "").strip().lower()
    if app_id == "lark":
        return True
    resources = app.get("resources") if isinstance(app.get("resources"), list) else []
    for res in resources:
        if isinstance(res, dict) and str(res.get("id") or "").strip().lower().startswith("feishu_"):
            return True
    return False


def unread_summary(session_id: str) -> tuple[int | None, bool]:
    result = request("POST", "/api/v1/tools/amg_apps", {}, session=session_id)
    if not isinstance(result, list):
        return None, False
    total = 0
    has_feishu = False
    for item in result:
        if not isinstance(item, dict):
            return None, False
        count = item.get("unread_count", 0)
        if not isinstance(count, int) or isinstance(count, bool) or count < 0:
            return None, False
        total += count
        if count > 0 and _is_feishu_app_badge(item):
            has_feishu = True
    return total, has_feishu


def unread_total(session_id: str) -> int | None:
    total, _ = unread_summary(session_id)
    return total


def state_path(session_id: str) -> Path:
    root = os.environ.get("CLAUDE_PLUGIN_DATA") or tempfile.gettempdir()
    directory = Path(root) / "state"
    directory.mkdir(parents=True, exist_ok=True)
    safe = "".join(c for c in session_id if c.isalnum() or c in "-_") or "session"
    return directory / f"{safe}.json"


def load_state(session_id: str) -> dict:
    try:
        value = json.loads(state_path(session_id).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return value if isinstance(value, dict) else {}


def save_state(session_id: str, state: dict) -> None:
    try:
        state_path(session_id).write_text(json.dumps(state), encoding="utf-8")
    except OSError:
        pass


def hook_payload() -> dict:
    try:
        value = json.load(sys.stdin)
    except ValueError:
        return {}
    return value if isinstance(value, dict) else {}


def session_start() -> int:
    payload = hook_payload()
    session_id = str(payload.get("session_id") or "").strip()
    workspace = str(payload.get("cwd") or "").strip() or os.getcwd()
    if not session_id:
        return 0
    try:
        hello()
    except ProtocolError as err:
        print(f"AMG：{protocol_message(err)}，本会话未接入。")
        return 0
    except GatewayError as err:
        print(f"AMG：网关 {gateway_url()} 拒绝 hello 探测（{err.status}）。{err.body.strip()}")
        return 0
    except CredentialError as err:
        print(f"AMG：凭据文件不可读（{err}），本次会话未登记。")
        return 0
    except (OSError, ValueError):
        print(f"AMG：网关 {gateway_url()} 不可达，本次会话未登记。")
        return 0

    try:
        standing = ensure_registered(session_id, workspace)
    except GatewayError as err:
        print(f"AMG：网关 {gateway_url()} 拒绝登记会话（{err.status}）。{err.body.strip()}")
        return 0
    except CredentialError as err:
        print(f"AMG：凭据文件不可读（{err}），本次会话未登记。")
        return 0
    except (OSError, ValueError):
        print(f"AMG：网关 {gateway_url()} 不可达，本次会话未登记。")
        return 0

    if standing == "ended":
        print(f"AMG：会话 {session_id} 已结束，不能复用。")
        return 0
    if standing == "runtime":
        print("AMG：本会话由 Runtime 启动，登记由启动方负责。")
        return 0

    try:
        total, has_feishu = unread_summary(session_id)
    except (GatewayError, OSError, ValueError):
        total, has_feishu = None, False

    if total is None:
        print(f"AMG：会话已登记（{HARNESS}），未读状态暂不可读。")
        return 0
    if total == 0:
        print(f"AMG：会话已登记（{HARNESS}），暂无未读。")
        return 0
    print(f"AMG：会话已登记（{HARNESS}），{total} 条未读，可用 amg_apps 查看。")
    print("AMG：默认只记录未读、不推送；需要及时通知时用 amg_subscribe 开启 enable-notify，再用 amg_wait 接收。")
    if has_feishu:
        print('AMG：回复飞书资源（feishu_*）时 amg_send 卡片模式必须传 card_spec（或 Schema 2.0 card）；仅单行纯文本确认才用 render_mode: "text"。')
    return 0


def user_prompt() -> int:
    payload = hook_payload()
    session_id = str(payload.get("session_id") or "").strip()
    if not session_id:
        return 0

    now = time.time()
    state = load_state(session_id)
    checked_at = state.get("checked_at")
    total = state.get("total")
    has_feishu = bool(state.get("has_feishu"))

    if not isinstance(checked_at, (int, float)) or now - checked_at >= CHECK_INTERVAL_SECONDS:
        try:
            hello()
            total, has_feishu = unread_summary(session_id)
        except (GatewayError, ProtocolError, OSError, ValueError):
            total, has_feishu = None, False
        checked_at = now
        state["checked_at"] = checked_at
        state["total"] = total
        state["has_feishu"] = has_feishu
        save_state(session_id, state)

    if not isinstance(checked_at, (int, float)) or now - checked_at > SNAPSHOT_FRESHNESS_SECONDS:
        return 0
    if not isinstance(total, int) or isinstance(total, bool) or total <= 0:
        return 0

    shown_at = state.get("shown_at")
    if isinstance(shown_at, (int, float)) and now - shown_at < DISPLAY_THROTTLE_SECONDS:
        return 0

    state["shown_at"] = now
    save_state(session_id, state)
    stamp = time.strftime("%H:%M", time.localtime(now))
    print(f"AMG 截至 {stamp} 有 {total} 条未读，可用 amg_apps 查看。可自行决定何时查看。")
    if has_feishu:
        print('AMG：回复飞书资源（feishu_*）时 amg_send 卡片模式必须传 card_spec（或 Schema 2.0 card）；仅单行纯文本确认才用 render_mode: "text"。')
    return 0


def session_end() -> int:
    payload = hook_payload()
    session_id = str(payload.get("session_id") or "").strip()
    if not session_id:
        return 0
    if os.environ.get("AMG_TRIGGER_ID"):
        # A Runtime-launched session's lifecycle is owned by the launch path.
        return 0
    try:
        hello()
    except ProtocolError as err:
        print(f"AMG：{protocol_message(err)}，本会话未接入，未回传结束。", file=sys.stderr)
    except GatewayError as err:
        print(f"AMG：网关 {gateway_url()} 拒绝 hello 探测（{err.status}），未回传会话结束。", file=sys.stderr)
    except CredentialError as err:
        print(f"AMG：凭据文件不可读（{err}），未能回传会话结束。", file=sys.stderr)
    except (OSError, ValueError):
        print(f"AMG：网关 {gateway_url()} 不可达，未能回传会话结束。", file=sys.stderr)
    else:
        try:
            request("POST", f"/api/v1/sessions/{session_id}/end", {})
        except GatewayError as err:
            # 400 already-ended and 404 unknown are both a finished end fact.
            if err.status not in (400, 404):
                print(f"AMG：回传会话结束失败（{err.status}）。", file=sys.stderr)
        except CredentialError as err:
            print(f"AMG：凭据文件不可读（{err}），未能回传会话结束。", file=sys.stderr)
        except (OSError, ValueError):
            print(f"AMG：网关 {gateway_url()} 不可达，未能回传会话结束。", file=sys.stderr)
    try:
        state_path(session_id).unlink()
    except OSError:
        pass
    return 0


def amg_binary() -> str | None:
    configured = os.environ.get("AMG_BIN") or "amg"
    return shutil.which(configured)


def wait_for_session(session_id: str) -> None:
    """Give the SessionStart hook's registration a bounded head start.

    The hook and the MCP server are both spawned at session start, and ``amg mcp``
    verifies the session before serving tools. This launcher only waits for that
    registration: it never registers, so the lifecycle keeps one registration path
    instead of a second one racing the hook.
    """
    deadline = time.monotonic() + MCP_WAIT_SECONDS
    while True:
        try:
            if find_session(session_id) is not None:
                return
        except (GatewayError, OSError, ValueError):
            return
        if time.monotonic() >= deadline:
            return
        time.sleep(0.15)


def mcp() -> int:
    session_id = (os.environ.get("CLAUDE_CODE_SESSION_ID") or "").strip()
    if not session_id:
        print("AMG：CLAUDE_CODE_SESSION_ID 缺失，无法确定会话身份。", file=sys.stderr)
        return 1
    binary = amg_binary()
    if not binary:
        print("AMG：找不到 amg 可执行文件，请安装 amg 或设置 AMG_BIN。", file=sys.stderr)
        return 1
    try:
        hello()
    except ProtocolError as err:
        print(f"AMG：{protocol_message(err)}，MCP 不启动。", file=sys.stderr)
        return 1
    except GatewayError as err:
        print(f"AMG：网关 {gateway_url()} 拒绝 hello 探测（{err.status}），MCP 不启动。", file=sys.stderr)
        return 1
    except CredentialError as err:
        print(f"AMG：凭据文件不可读（{err}），MCP 不启动。", file=sys.stderr)
        return 1
    except (OSError, ValueError):
        # Unreachable is the bridge's to report; the gateway may still be starting.
        pass
    wait_for_session(session_id)
    argv = [binary, "mcp", "--session", session_id, "--url", gateway_url()]
    token_file = os.environ.get("AMG_TOKEN_FILE")
    if token_file:
        argv += ["--token-file", token_file]
    try:
        os.execv(binary, argv)
    except OSError as err:
        print(f"AMG：无法执行 {binary}：{err}", file=sys.stderr)
    return 1


def main(argv: list[str]) -> int:
    if len(argv) >= 2 and argv[1] == "mcp":
        return mcp()
    if len(argv) == 3 and argv[1] == "hook":
        handlers = {
            "session-start": session_start,
            "user-prompt": user_prompt,
            "session-end": session_end,
        }
        handler = handlers.get(argv[2])
        if handler is None:
            print(f"unknown hook {argv[2]}", file=sys.stderr)
            return 2
        return handler()
    print("usage: amg_plugin.py mcp | hook <session-start|user-prompt|session-end>", file=sys.stderr)
    return 2


if __name__ == "__main__":
    try:
        sys.exit(main(sys.argv))
    except Exception as err:  # a hook must never break the session it observes
        print(f"AMG plugin error: {err}", file=sys.stderr)
        sys.exit(1 if len(sys.argv) >= 2 and sys.argv[1] == "mcp" else 0)
