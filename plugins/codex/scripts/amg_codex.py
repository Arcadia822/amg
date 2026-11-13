#!/usr/bin/env python3
"""AMG Codex plugin runtime: hooks, session SSE wake watcher, and stdio MCP bridge.

Subcommands:
  amg_codex.py hook session-start
  amg_codex.py hook user-prompt
  amg_codex.py hook stop
  amg_codex.py watch --session <id> --codex-pid <pid>
  amg_codex.py mcp
"""

from __future__ import annotations

import argparse
import fcntl
import http.client
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from pathlib import Path

DEFAULT_URL = "http://127.0.0.1:17890"
HARNESS = "codex"
SUPPORTED_PROTOCOL = "1"

CHECK_INTERVAL_SECONDS = 60
SNAPSHOT_FRESHNESS_SECONDS = 120
DISPLAY_THROTTLE_SECONDS = 600
HTTP_TIMEOUT_SECONDS = 4.0
MCP_TOOL_TIMEOUT = 120.0
WATCH_READ_TIMEOUT = 65.0
PID_POLL_SECONDS = 2.0


class GatewayError(Exception):
    def __init__(self, status: int, body: str):
        super().__init__(f"gateway HTTP {status}: {body.strip()}")
        self.status = status
        self.body = body


class CredentialError(OSError):
    pass


class ProtocolError(Exception):
    def __init__(self, kind: str, detail: str = ""):
        super().__init__(detail or kind)
        self.kind = kind
        self.detail = detail


def gateway_url() -> str:
    env_url = (os.environ.get("AMG_URL") or "").strip()
    if env_url:
        return env_url.rstrip("/")
    client_cfg = Path.home() / ".amg" / "client.json"
    try:
        data = json.loads(client_cfg.read_text(encoding="utf-8"))
        url = str(data.get("url") or "").strip()
        if url:
            return url.rstrip("/")
    except (OSError, ValueError, TypeError):
        pass
    return DEFAULT_URL


def bearer() -> str | None:
    path = (os.environ.get("AMG_TOKEN_FILE") or "").strip()
    if not path:
        return None
    try:
        return Path(path).read_text(encoding="utf-8").strip() or None
    except (OSError, UnicodeDecodeError) as err:
        raise CredentialError(f"{path}: {err}") from err


def auth_headers() -> dict[str, str]:
    token = bearer()
    return {"Authorization": f"Bearer {token}"} if token else {}


def configured_owner_id(workspace: str = "") -> str:
    env_owner = (os.environ.get("AMG_OWNER_ID") or "").strip()
    if env_owner:
        return env_owner
    candidates = []
    if workspace:
        candidates.append(Path(workspace) / ".amg" / "owner_id")
    candidates.append(Path.home() / ".amg" / "owner_id")
    for candidate in candidates:
        try:
            val = candidate.read_text(encoding="utf-8").strip()
            if val:
                return val
        except OSError:
            pass
    return ""


def state_root() -> Path:
    custom = (os.environ.get("AMG_STATE_DIR") or "").strip()
    if custom:
        return Path(custom)
    return Path.home() / ".amg" / "codex-plugin-state"


def session_dir(session_id: str) -> Path:
    safe = "".join(c if c.isalnum() or c in "-_" else "_" for c in session_id)
    d = state_root() / safe
    d.mkdir(parents=True, exist_ok=True)
    return d


def load_json(path: Path) -> dict:
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        return raw if isinstance(raw, dict) else {}
    except (OSError, ValueError):
        return {}


def save_json(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=".tmp-", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(data, handle, ensure_ascii=False)
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp):
            try:
                os.unlink(tmp)
            except OSError:
                pass


def request(
    method: str,
    path: str,
    body: dict | None = None,
    *,
    session: str | None = None,
    extra_headers: dict[str, str] | None = None,
    timeout: float = HTTP_TIMEOUT_SECONDS,
) -> object:
    url = gateway_url() + path
    headers = {"Accept": "application/json", **auth_headers()}
    if session:
        headers["X-AMG-Session-ID"] = session
    if extra_headers:
        headers.update(extra_headers)
    data = None
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return json.loads(raw) if raw.strip() else {}
    except urllib.error.HTTPError as err:
        raw = err.read().decode("utf-8", errors="replace")
        raise GatewayError(err.code, raw) from err


def hello() -> dict:
    try:
        data = request("GET", "/api/v1/hello")
    except GatewayError as err:
        if err.status == 404:
            raise ProtocolError("missing") from err
        raise
    if not isinstance(data, dict) or data.get("protocol") != SUPPORTED_PROTOCOL:
        proto = data.get("protocol") if isinstance(data, dict) else None
        raise ProtocolError("unknown", str(proto or ""))
    return data


def protocol_message(err: ProtocolError) -> str:
    if err.kind == "missing":
        return f"网关 {gateway_url()} 未响应 /api/v1/hello"
    return f"网关 {gateway_url()} 协议不受支持（{err.detail or 'unknown'}）"


def unread_total(session_id: str) -> int | None:
    apps = request("GET", "/api/v1/apps", session=session_id)
    if not isinstance(apps, list):
        return None
    total = 0
    for app in apps:
        if isinstance(app, dict):
            count = app.get("unread_count", 0)
            if isinstance(count, int) and not isinstance(count, bool):
                total += count
    return total


def register_session(session_id: str, workspace: str) -> str:
    if os.environ.get("AMG_TRIGGER_ID"):
        return "runtime"
    payload: dict = {
        "id": session_id,
        "kind": "session",
        "title": f"Codex Session {session_id[:8]}",
        "harness": HARNESS,
        "workspace": workspace,
        "status": "active",
        "connected": True,
        "launch_settings": {"harness": HARNESS, "workspace": workspace},
    }
    owner_id = configured_owner_id(workspace)
    if owner_id:
        payload["owner_id"] = owner_id
    try:
        request("POST", "/api/v1/sessions", payload)
        return "registered"
    except GatewayError as err:
        if err.status in (400, 409) and "ended" in err.body.lower():
            return "ended"
        raise


# ---------- process helpers ----------

def _pid_alive(pid: int) -> bool:
    if pid <= 1:
        return False
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def _find_codex_pid() -> int:
    """Walk up the process tree to find the enclosing `codex` process PID."""
    pid = os.getppid()
    seen = set()
    fallback = pid
    while pid > 1 and pid not in seen:
        seen.add(pid)
        try:
            out = subprocess.check_output(
                ["ps", "-o", "ppid=,comm=", "-p", str(pid)],
                text=True,
                stderr=subprocess.DEVNULL,
                timeout=2,
            ).strip()
        except (OSError, subprocess.SubprocessError):
            break
        if not out:
            break
        parts = out.split(None, 1)
        if len(parts) < 2:
            break
        ppid_str, comm = parts[0], parts[1].strip()
        base = os.path.basename(comm)
        if base == "codex" or base.startswith("codex-"):
            return pid
        try:
            pid = int(ppid_str)
        except ValueError:
            break
    return fallback


def _codex_bin() -> str:
    env_bin = (os.environ.get("AMG_CODEX_BIN") or "").strip()
    if env_bin:
        return env_bin
    found = shutil.which("codex")
    if found:
        return found
    for candidate in (Path.home() / ".local" / "bin" / "codex", Path("/opt/homebrew/bin/codex")):
        if candidate.exists():
            return str(candidate)
    return "codex"


def ensure_watcher(session_id: str, codex_pid: int) -> bool:
    """Ensure a single detached SSE watcher is running for this session."""
    sdir = session_dir(session_id)
    pid_file = sdir / "watch.pid"
    info = load_json(pid_file)
    old_pid = info.get("pid")
    if isinstance(old_pid, int) and _pid_alive(old_pid):
        return True

    script = os.path.abspath(__file__)
    log_path = sdir / "watch.log"
    env = os.environ.copy()
    env.setdefault("AMG_URL", gateway_url())
    env.setdefault("AMG_CODEX_BIN", _codex_bin())
    try:
        with open(log_path, "a", encoding="utf-8") as logf:
            proc = subprocess.Popen(
                [sys.executable, script, "watch", "--session", session_id, "--codex-pid", str(codex_pid)],
                stdin=subprocess.DEVNULL,
                stdout=logf,
                stderr=logf,
                start_new_session=True,
                env=env,
                close_fds=True,
            )
        save_json(pid_file, {"pid": proc.pid, "codex_pid": codex_pid, "started_at": time.time()})
        return True
    except OSError:
        return False


# ---------- notification formatting & queue delivery ----------

def format_notification(notif: dict) -> str:
    app_id = str(notif.get("app_id") or "app")
    summary = notif.get("summary") if isinstance(notif.get("summary"), dict) else {}
    title = str(summary.get("title") or "").strip()
    body = str(summary.get("body") or "").strip()
    truncated = summary.get("truncated") is True

    parts = [p for p in (title, body) if p]
    summary_text = " - ".join(parts)
    head = f"[AMG] {app_id} notification: {summary_text}" if summary_text else f"[AMG] {app_id} notification"
    if truncated or not body:
        return f"{head} (summary incomplete; open the event with amg_open for the full content)"
    return head


def format_task_message(msg: dict) -> str:
    task_id = str(msg.get("task_id") or "").strip()
    sender = str(msg.get("sender") or "").strip()
    content = str(msg.get("content") or "").strip()
    head = f"[AMG] task {task_id} message" if task_id else "[AMG] task message"
    if sender:
        head += f" from {sender}"
    return f"{head}: {content}" if content else head


def queue_to_codex(session_id: str, message: str, log_fn) -> bool:
    cmd = [_codex_bin(), "queue", "--thread", session_id, "--message", message]
    try:
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=20)
        if res.returncode == 0:
            return True
        log_fn(f"codex queue failed (exit {res.returncode}): {(res.stderr or res.stdout).strip()}")
        return False
    except (OSError, subprocess.SubprocessError) as err:
        log_fn(f"codex queue error: {err}")
        return False


# ---------- SSE watcher ----------

def watch_main(session_id: str, codex_pid: int) -> int:
    sdir = session_dir(session_id)
    lock_path = sdir / "watch.lock"
    lock_file = open(lock_path, "w", encoding="utf-8")
    try:
        fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        return 0

    def log(msg: str) -> None:
        stamp = time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime())
        sys.stderr.write(f"[{stamp}] [amg-codex-watch {session_id[:8]}] {msg}\n")
        sys.stderr.flush()

    save_json(sdir / "watch.pid", {"pid": os.getpid(), "codex_pid": codex_pid, "started_at": time.time()})

    endpoint_state = load_json(sdir / "endpoint.json")
    claim = str(endpoint_state.get("claim") or "")
    if not claim:
        claim = str(uuid.uuid4())
        endpoint_state["claim"] = claim
        save_json(sdir / "endpoint.json", endpoint_state)

    delivered_path = sdir / "delivered.json"
    delivered_data = load_json(delivered_path)
    delivered_ids = list(delivered_data.get("ids") or [])
    delivered_set = set(delivered_ids)

    def remember_delivered(item_id: str) -> None:
        if not item_id or item_id in delivered_set:
            return
        delivered_set.add(item_id)
        delivered_ids.append(item_id)
        if len(delivered_ids) > 500:
            drop = delivered_ids[:-500]
            for old in drop:
                delivered_set.discard(old)
            del delivered_ids[:-500]
        save_json(delivered_path, {"ids": delivered_ids})

    stop_event = threading.Event()
    conn_lock = threading.Lock()
    active_conn: dict[str, object] = {"conn": None, "sock": None}
    current_generation: dict[str, str] = {"gen": str(endpoint_state.get("generation") or "")}

    def close_active_conn() -> None:
        with conn_lock:
            c = active_conn["conn"]
            sock = active_conn["sock"] or getattr(c, "sock", None)
            active_conn["conn"] = None
            active_conn["sock"] = None
            if sock is not None:
                try:
                    sock.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                try:
                    sock.close()
                except OSError:
                    pass
            if c is not None:
                try:
                    c.close()
                except Exception:
                    pass

    def handle_signal(_signum, _frame) -> None:
        stop_event.set()
        close_active_conn()

    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)

    def parent_monitor() -> None:
        while not stop_event.is_set():
            if not _pid_alive(codex_pid):
                log(f"codex pid {codex_pid} exited; ending session")
                stop_event.set()
                close_active_conn()
                return
            stop_event.wait(PID_POLL_SECONDS)

    mon = threading.Thread(target=parent_monitor, daemon=True)
    mon.start()

    backoff = 1.0
    while not stop_event.is_set():
        parsed = urllib.parse.urlsplit(gateway_url())
        host = parsed.hostname or "127.0.0.1"
        port = parsed.port or (443 if parsed.scheme == "https" else 80)
        base_path = parsed.path.rstrip("/")
        path = f"{base_path}/api/v1/sessions/{urllib.parse.quote(session_id, safe='')}/endpoint"

        headers = {
            "Accept": "text/event-stream",
            "X-AMG-Session-ID": session_id,
            **auth_headers(),
        }
        if current_generation["gen"]:
            headers["X-AMG-Endpoint-Generation"] = current_generation["gen"]
        else:
            headers["X-AMG-Endpoint-Claim"] = claim

        try:
            if parsed.scheme == "https":
                conn: http.client.HTTPConnection = http.client.HTTPSConnection(host, port, timeout=WATCH_READ_TIMEOUT)
            else:
                conn = http.client.HTTPConnection(host, port, timeout=WATCH_READ_TIMEOUT)
            with conn_lock:
                if stop_event.is_set():
                    conn.close()
                    break
                active_conn["conn"] = conn

            conn.request("GET", path, headers=headers)
            with conn_lock:
                active_conn["sock"] = conn.sock
            resp = conn.getresponse()
            if resp.status == 400 and current_generation["gen"]:
                # Stored generation is stale after hub restart/supersede; reattach with claim.
                body_err = resp.read().decode("utf-8", errors="replace")
                log(f"endpoint rejected stored generation ({resp.status}: {body_err.strip()}); resetting to claim")
                current_generation["gen"] = ""
                endpoint_state["generation"] = ""
                save_json(sdir / "endpoint.json", endpoint_state)
                close_active_conn()
                continue
            if resp.status >= 300:
                body_err = resp.read().decode("utf-8", errors="replace")
                log(f"endpoint attach HTTP {resp.status}: {body_err.strip()}")
                close_active_conn()
                if resp.status in (404, 410) or "ended" in body_err.lower():
                    break
                stop_event.wait(backoff)
                backoff = min(backoff * 2, 15.0)
                continue

            gen_hdr = (resp.getheader("X-AMG-Endpoint-Generation") or "").strip()
            if gen_hdr and gen_hdr != current_generation["gen"]:
                current_generation["gen"] = gen_hdr
                endpoint_state["generation"] = gen_hdr
                save_json(sdir / "endpoint.json", endpoint_state)

            backoff = 1.0
            ev_name = ""
            data_lines: list[str] = []

            while not stop_event.is_set():
                raw_line = resp.readline()
                if not raw_line:
                    break
                line = raw_line.decode("utf-8", errors="replace").rstrip("\r\n")
                if line == "":
                    if ev_name or data_lines:
                        payload_str = "\n".join(data_lines)
                        reattach = _dispatch_frame(
                            session_id, ev_name or "message", payload_str,
                            delivered_set, remember_delivered, log,
                        )
                        ev_name = ""
                        data_lines = []
                        if reattach:
                            break
                    continue
                if line.startswith(":"):
                    continue
                if line.startswith("event:"):
                    ev_name = line[6:].strip()
                elif line.startswith("data:"):
                    val = line[5:]
                    if val.startswith(" "):
                        val = val[1:]
                    data_lines.append(val)
        except Exception as exc:
            if not stop_event.is_set():
                log(f"stream disconnected: {exc}")
        finally:
            close_active_conn()

        if not stop_event.is_set():
            stop_event.wait(backoff)
            backoff = min(backoff * 2, 15.0)

    # Codex exited or session ended: report end ownership if we have a generation or claim.
    if not os.environ.get("AMG_TRIGGER_ID"):
        end_headers: dict[str, str] = {}
        if current_generation["gen"]:
            end_headers["X-AMG-Endpoint-Generation"] = current_generation["gen"]
        else:
            end_headers["X-AMG-Endpoint-Claim"] = claim
        try:
            request("POST", f"/api/v1/sessions/{session_id}/end", {}, session=session_id, extra_headers=end_headers)
        except Exception:
            pass
    for p in (sdir / "watch.pid",):
        try:
            p.unlink()
        except OSError:
            pass
    return 0


def _dispatch_frame(session_id: str, event_name: str, data_str: str, delivered_set: set[str], remember_fn, log_fn) -> bool:
    if event_name == "ready":
        log_fn("endpoint attached")
        return False
    if not data_str.strip():
        return False
    try:
        parsed = json.loads(data_str)
    except ValueError:
        log_fn(f"dropped non-JSON {event_name} frame")
        return False
    if not isinstance(parsed, dict):
        return False

    if event_name == "heartbeat":
        gen = parsed.get("generation")
        chal = parsed.get("challenge_id")
        if isinstance(gen, str) and isinstance(chal, str):
            try:
                request(
                    "POST",
                    f"/api/v1/sessions/{urllib.parse.quote(session_id, safe='')}/endpoint/heartbeat",
                    {"generation": gen, "challenge_id": chal},
                    session=session_id,
                )
            except GatewayError as err:
                log_fn(f"heartbeat ack rejected ({err.status}), reattaching")
                return True
            except Exception as err:
                log_fn(f"heartbeat ack failed: {err}")
        return False

    if event_name == "notification":
        key = str(parsed.get("event_id") or parsed.get("id") or "")
        if key and key in delivered_set:
            return False
        text = format_notification(parsed)
        if queue_to_codex(session_id, text, log_fn):
            if key:
                remember_fn(key)
        return False

    if event_name == "task_message":
        key = "taskmsg:" + str(parsed.get("id") or parsed.get("message_id") or "")
        if key != "taskmsg:" and key in delivered_set:
            return False
        text = format_task_message(parsed)
        if queue_to_codex(session_id, text, log_fn):
            if key != "taskmsg:":
                remember_fn(key)
        return False

    return False


# ---------- Codex hooks ----------

def hook_payload() -> dict:
    try:
        raw = sys.stdin.read()
        if not raw.strip():
            return {}
        val = json.loads(raw)
        return val if isinstance(val, dict) else {}
    except (OSError, ValueError):
        return {}


def emit_context(event_name: str, lines: list[str]) -> None:
    text = "\n".join(line for line in lines if line).strip()
    if not text:
        return
    json.dump(
        {
            "continue": True,
            "suppressOutput": True,
            "hookSpecificOutput": {
                "hookEventName": event_name,
                "additionalContext": text,
            },
        },
        sys.stdout,
        ensure_ascii=False,
    )
    sys.stdout.write("\n")


def hook_session_start() -> int:
    payload = hook_payload()
    session_id = str(payload.get("session_id") or payload.get("sessionId") or "").strip()
    workspace = str(payload.get("cwd") or os.getcwd()).strip()
    if not session_id:
        return 0

    try:
        hello()
        standing = register_session(session_id, workspace)
    except ProtocolError as err:
        emit_context("SessionStart", [f"AMG：{protocol_message(err)}，本次会话未接入。"])
        return 0
    except GatewayError as err:
        emit_context("SessionStart", [f"AMG：网关 {gateway_url()} 拒绝接入（{err.status}），本次会话未登记。"])
        return 0
    except CredentialError as err:
        emit_context("SessionStart", [f"AMG：凭据文件不可读（{err}），本次会话未登记。"])
        return 0
    except (OSError, ValueError):
        emit_context("SessionStart", [f"AMG：网关 {gateway_url()} 不可达，本次会话未登记。"])
        return 0

    if standing == "ended":
        emit_context("SessionStart", [f"AMG：会话 {session_id} 已结束，不能复用。"])
        return 0

    codex_pid = _find_codex_pid()
    watcher_ok = ensure_watcher(session_id, codex_pid)

    try:
        total = unread_total(session_id)
    except (GatewayError, OSError, ValueError):
        total = None

    lines: list[str] = []
    if total is None:
        lines.append(f"AMG：会话已登记（{HARNESS}），未读状态暂不可读。")
    elif total == 0:
        lines.append(f"AMG：会话已登记（{HARNESS}），暂无未读。")
    else:
        lines.append(f"AMG：会话已登记（{HARNESS}），当前有 {total} 条未读，可用 amg_apps 查看。")
    if watcher_ok:
        lines.append("AMG：实时通知监听已挂载，收到飞书或 Inbox 事件会通过 codex queue 自动唤醒本会话。")
    else:
        lines.append("AMG：实时通知监听启动失败，可用 amg_notifications / amg_wait 手动拉取。")
    emit_context("SessionStart", lines)
    return 0


def hook_user_prompt() -> int:
    payload = hook_payload()
    session_id = str(payload.get("session_id") or payload.get("sessionId") or "").strip()
    if not session_id:
        return 0

    ensure_watcher(session_id, _find_codex_pid())

    sdir = session_dir(session_id)
    hfile = sdir / "hint.json"
    state = load_json(hfile)
    now = time.time()
    checked_at = state.get("checked_at")
    total = state.get("total")

    if not isinstance(checked_at, (int, float)) or now - checked_at >= CHECK_INTERVAL_SECONDS:
        try:
            hello()
            total = unread_total(session_id)
        except (GatewayError, ProtocolError, OSError, ValueError):
            total = None
        checked_at = now
        state["checked_at"] = checked_at
        state["total"] = total
        save_json(hfile, state)

    if not isinstance(checked_at, (int, float)) or now - checked_at > SNAPSHOT_FRESHNESS_SECONDS:
        return 0
    if not isinstance(total, int) or isinstance(total, bool) or total <= 0:
        return 0

    shown_at = state.get("shown_at")
    if isinstance(shown_at, (int, float)) and now - shown_at < DISPLAY_THROTTLE_SECONDS:
        return 0

    state["shown_at"] = now
    save_json(hfile, state)
    stamp = time.strftime("%H:%M", time.localtime(now))
    emit_context("UserPromptSubmit", [f"AMG 截至 {stamp} 有 {total} 条未读，可用 amg_apps 查看。"])
    return 0


def hook_stop() -> int:
    payload = hook_payload()
    session_id = str(payload.get("session_id") or payload.get("sessionId") or "").strip()
    if session_id:
        ensure_watcher(session_id, _find_codex_pid())
    return 0


# ---------- stdio MCP bridge ----------

def _session_from_mcp_call(params: dict) -> tuple[str, str | None]:
    meta = params.get("_meta")
    if isinstance(meta, dict):
        turn = meta.get("x-codex-turn-metadata")
        if isinstance(turn, dict):
            sid = turn.get("session_id") or turn.get("thread_id") or ""
            if isinstance(sid, str) and sid.strip():
                return sid.strip(), None
    return "", (
        "AMG refused this call: it carried no x-codex-turn-metadata.session_id. "
        "Retry from a Codex turn that sends turn metadata."
    )


def _mcp_write(msg: dict) -> None:
    sys.stdout.write(json.dumps(msg, ensure_ascii=False) + "\n")
    sys.stdout.flush()


def _mcp_err(req_id, code: int, message: str) -> None:
    _mcp_write({"jsonrpc": "2.0", "id": req_id, "error": {"code": code, "message": message}})


def mcp_main() -> int:
    try:
        hello()
    except ProtocolError as err:
        sys.stderr.write(f"amg codex mcp: {protocol_message(err)}\n")
        return 1
    except Exception as err:
        sys.stderr.write(f"amg codex mcp: gateway check failed: {err}\n")
        return 1

    for raw in sys.stdin:
        line = raw.strip()
        if not line:
            continue
        try:
            msg = json.loads(line)
        except ValueError as err:
            sys.stderr.write(f"amg codex mcp: ignored invalid json: {err}\n")
            continue
        if not isinstance(msg, dict):
            continue
        req_id = msg.get("id")
        method = msg.get("method")
        params = msg.get("params") if isinstance(msg.get("params"), dict) else {}

        if req_id is None:
            continue
        if method == "initialize":
            _mcp_write({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "protocolVersion": "2024-11-05",
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "amg-codex", "version": "0.3.1"},
                },
            })
        elif method == "tools/list":
            try:
                schemas = request("GET", "/api/v1/tool-schemas", timeout=15.0)
            except Exception as err:
                _mcp_err(req_id, -32603, f"failed to load AMG tool schemas: {err}")
                continue
            tools = []
            if isinstance(schemas, list):
                for item in schemas:
                    if isinstance(item, dict) and item.get("name"):
                        tools.append({
                            "name": item["name"],
                            "description": item.get("description") or "",
                            "inputSchema": item.get("inputSchema") or {"type": "object", "properties": {}},
                        })
            _mcp_write({"jsonrpc": "2.0", "id": req_id, "result": {"tools": tools}})
        elif method == "tools/call":
            tool_name = str(params.get("name") or "").strip()
            arguments = params.get("arguments") if isinstance(params.get("arguments"), dict) else {}
            if not tool_name:
                _mcp_err(req_id, -32602, "tools/call requires params.name")
                continue
            session_id, problem = _session_from_mcp_call(params)
            if not session_id:
                _mcp_write({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {"isError": True, "content": [{"type": "text", "text": problem}]},
                })
                continue
            try:
                res = request(
                    "POST",
                    f"/api/v1/tools/{urllib.parse.quote(tool_name, safe='')}",
                    {"arguments": arguments},
                    session=session_id,
                    timeout=MCP_TOOL_TIMEOUT,
                )
                text = res if isinstance(res, str) else json.dumps(res, ensure_ascii=False)
                _mcp_write({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {"content": [{"type": "text", "text": text}]},
                })
            except GatewayError as err:
                _mcp_write({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "isError": True,
                        "content": [{"type": "text", "text": f"AMG tool {tool_name} failed ({err.status}): {err.body.strip()}"}],
                    },
                })
            except Exception as err:
                _mcp_write({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {"isError": True, "content": [{"type": "text", "text": f"AMG tool {tool_name} failed: {err}"}]},
                })
        else:
            _mcp_err(req_id, -32601, f"method not found: {method}")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)
    hook_p = sub.add_parser("hook")
    hook_p.add_argument("event", choices=("session-start", "user-prompt", "stop"))
    watch_p = sub.add_parser("watch")
    watch_p.add_argument("--session", required=True)
    watch_p.add_argument("--codex-pid", type=int, required=True)
    sub.add_parser("mcp")
    args = parser.parse_args()

    if args.cmd == "hook":
        if args.event == "session-start":
            return hook_session_start()
        if args.event == "user-prompt":
            return hook_user_prompt()
        return hook_stop()
    if args.cmd == "watch":
        return watch_main(args.session, args.codex_pid)
    return mcp_main()


if __name__ == "__main__":
    sys.exit(main())
