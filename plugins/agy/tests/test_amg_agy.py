from __future__ import annotations

import gzip
import http.server
import json
import os
import runpy
import socketserver
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "amg_agy.py"


class MockState:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.hello_status = 200
        self.hello_body: object = {"name": "amg", "protocol": "1"}
        self.sessions: list[dict] = []
        self.ended_sessions: set[str] = set()
        self.ended_calls: list[dict] = []
        self.heartbeat_acks: list[dict] = []
        self.session_heartbeats: list[str] = []
        self.tool_calls: list[dict] = []
        self.endpoint_auth: list[dict] = []
        self.unread = 2
        self.notifications: list[dict] = []
        self.subscriptions: list[dict] = []
        self.inbox_token = "mock-token-a"
        self.schema_etag = '"etag-v1"'
        self.schema_gzip = False
        self.schema_status_override: int | None = None
        self.schema_requests: list[dict] = []
        self.wait_result: dict = {"event_id": "evt_wait_1", "app_id": "lark"}
        self.reject_stale_generation = False
        self.endpoint_reject_status: int | None = None
        self.sse_frames: list[tuple[str, dict | None]] = [
            ("ready", None),
            ("heartbeat", {"generation": "ep_gen_1", "challenge_id": "chal_1"}),
            (
                "notification",
                {
                    "event_id": "evt_complete",
                    "app_id": "lark",
                    "summary": {"title": "[飞书] 私聊", "body": "完整正文"},
                },
            ),
            (
                "notification",
                {
                    "event_id": "evt_complete",
                    "app_id": "lark",
                    "summary": {"title": "[飞书] 私聊", "body": "重复投递"},
                },
            ),
            (
                "notification",
                {
                    "event_id": "evt_trunc",
                    "app_id": "github",
                    "summary": {"title": "PR #1", "body": "截断正文", "truncated": True},
                },
            ),
            (
                "task_message",
                {
                    "format": "amg.task.message.v1",
                    "event_id": "evt_tm_1",
                    "task_id": "tsk_1",
                    "from": "agent_a",
                    "reply_to": "agent://@amg/tsk_1",
                    "content": "hi from worker",
                },
            ),
            (
                "control",
                {
                    "format": "amg.task.control.v1",
                    "task_id": "tsk_1",
                    "kind": "task_cancelled",
                },
            ),
        ]
        self.sse_sent = threading.Event()


def make_handler(state: MockState):
    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format, *args):
            pass

        def _read_json(self) -> dict:
            n = int(self.headers.get("Content-Length") or "0")
            raw = self.rfile.read(n).decode("utf-8") if n else ""
            return json.loads(raw) if raw.strip() else {}

        def _send_bytes(self, code: int, body: bytes, *, headers: dict[str, str] | None = None) -> None:
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            if headers:
                for k, v in headers.items():
                    self.send_header(k, v)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if body:
                self.wfile.write(body)

        def _send_json(self, code: int, body: object, *, headers: dict[str, str] | None = None) -> None:
            raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
            self._send_bytes(code, raw, headers=headers)

        def do_GET(self):
            if self.path == "/api/v1/hello":
                self._send_json(state.hello_status, state.hello_body)
                return
            if self.path == "/api/v1/tool-schemas":
                inm = self.headers.get("If-None-Match") or ""
                with state.lock:
                    state.schema_requests.append({
                        "if_none_match": inm,
                        "accept_encoding": self.headers.get("Accept-Encoding") or "",
                    })
                    override = state.schema_status_override
                    etag = state.schema_etag
                    use_gzip = state.schema_gzip
                if override is not None:
                    self._send_json(override, {"error": "schema override"})
                    return
                if inm and inm == etag:
                    self.send_response(304)
                    self.send_header("ETag", etag)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                tools = [
                    {
                        "name": name,
                        "description": f"desc {name}",
                        "inputSchema": {"type": "object", "properties": {}, "additionalProperties": True},
                    }
                    for name in (
                        "amg_apps",
                        "amg_app",
                        "amg_open",
                        "amg_clear",
                        "amg_wait",
                        "amg_subscribe",
                        "amg_subscriptions",
                        "amg_inbox_create",
                        "amg_task_create",
                        "amg_task_message",
                    )
                ]
                payload = json.dumps(tools).encode("utf-8")
                hdrs = {"ETag": etag}
                if use_gzip:
                    payload = gzip.compress(payload)
                    hdrs["Content-Encoding"] = "gzip"
                self._send_bytes(200, payload, headers=hdrs)
                return
            if self.path.startswith("/api/v1/subscribers/") and self.path.endswith("/notifications"):
                with state.lock:
                    rows = list(state.notifications)
                self._send_json(200, rows)
                return
            if self.path.endswith("/endpoint"):
                gen_sent = self.headers.get("X-AMG-Endpoint-Generation") or ""
                claim_sent = self.headers.get("X-AMG-Endpoint-Claim") or ""
                with state.lock:
                    state.endpoint_auth.append({
                        "path": self.path,
                        "auth": self.headers.get("Authorization"),
                        "claim": claim_sent,
                        "generation": gen_sent,
                        "session": self.headers.get("X-AMG-Session-ID"),
                    })
                    if state.reject_stale_generation and gen_sent:
                        state.reject_stale_generation = False
                        self._send_json(400, {"error": "stale endpoint generation"})
                        return
                    if state.endpoint_reject_status is not None:
                        self._send_json(state.endpoint_reject_status, {"error": "rejected"})
                        return
                    frames = list(state.sse_frames)

                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Cache-Control", "no-cache")
                self.send_header("X-AMG-Endpoint-Generation", "ep_gen_1")
                self.send_header("Connection", "close")
                self.end_headers()
                try:
                    for ev, data in frames:
                        chunk = f"event: {ev}\n"
                        chunk += f"data: {json.dumps(data, ensure_ascii=False) if data is not None else ''}\n\n"
                        self.wfile.write(chunk.encode("utf-8"))
                        self.wfile.flush()
                        time.sleep(0.03)
                except OSError:
                    return
                state.sse_sent.set()
                for _ in range(80):
                    try:
                        time.sleep(0.05)
                    except OSError:
                        break
                return
            self._send_json(404, {"error": "not found"})

        def do_POST(self):
            body = self._read_json()
            if self.path == "/api/v1/sessions":
                sid = str(body.get("id") or "")
                with state.lock:
                    if sid in state.ended_sessions:
                        self._send_json(400, {"error": f"session {sid} has ended"})
                        return
                    state.sessions.append(body)
                self._send_json(200, body)
                return
            if self.path.endswith("/endpoint/heartbeat"):
                with state.lock:
                    state.heartbeat_acks.append(body)
                self._send_json(200, {"ok": True})
                return
            if self.path.startswith("/api/v1/sessions/") and self.path.endswith("/heartbeat"):
                sid = self.headers.get("X-AMG-Session-ID") or ""
                with state.lock:
                    state.session_heartbeats.append(sid)
                self._send_json(200, {"ok": True, "session_id": sid})
                return
            if self.path.endswith("/end"):
                with state.lock:
                    state.ended_calls.append({"path": self.path, "body": body})
                self._send_json(200, {"ok": True})
                return
            if self.path.startswith("/api/v1/tools/"):
                tool_name = self.path.rsplit("/", 1)[-1]
                with state.lock:
                    state.tool_calls.append({
                        "tool": tool_name,
                        "session": self.headers.get("X-AMG-Session-ID"),
                        "body": body,
                        "authorization": self.headers.get("Authorization"),
                        "idempotency_key": self.headers.get("Idempotency-Key"),
                    })
                if tool_name == "amg_apps":
                    self._send_json(200, [{"id": "lark", "unread_count": state.unread}])
                elif tool_name == "amg_subscriptions":
                    self._send_json(200, state.subscriptions)
                elif tool_name == "amg_inbox_create":
                    self._send_json(200, {"inbox_id": "inbox_test", "token": state.inbox_token})
                elif tool_name == "amg_open":
                    # Include a > 2^53 integer literal to verify verbatim forwarding.
                    raw = b'{"event_id":"evt_1","big_id":9007199254740993,"state":{"seen":true}}'
                    self._send_bytes(200, raw)
                elif tool_name == "amg_wait":
                    self._send_json(200, state.wait_result)
                else:
                    self._send_json(200, {"ok": True})
                return
            self._send_json(404, {"error": "not found"})

    return Handler


class ThreadedHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True


class AmgAgyPluginTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.state = MockState()
        self.server = ThreadedHTTPServer(("127.0.0.1", 0), make_handler(self.state))
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

        self.env = {
            **os.environ,
            "HOME": str(self.root / "home"),
            "AMG_URL": f"http://127.0.0.1:{self.port}",
            "AMG_STATE_DIR": str(self.root / "state"),
            "AMG_CLIENT_CONFIG": str(self.root / "missing-client.json"),
            "AMG_TOKEN_FILE": "",
            "AMG_TRIGGER_ID": "",
            "AMG_RUNTIME_ID": "",
            "AMG_OWNER_ID": "agent_4389d9635f5c4d7e",
            "AMG_AGENT_ID": "",
            "AMG_DEBUG_LOG_FILE": "",
            "ANTIGRAVITY_LS_ADDRESS": "",
            "ANTIGRAVITY_CSRF_TOKEN": "",
            "ANTIGRAVITY_CONVERSATION_ID": "",
            "ANTIGRAVITY_AGENTAPI_EXE": "",
            "PLUGIN_DATA": "",
        }
        (self.root / "home").mkdir(parents=True, exist_ok=True)
        self._spawned_pids: list[int] = []

    def tearDown(self) -> None:
        for pid in self._spawned_pids:
            try:
                os.kill(pid, 15)
            except OSError:
                pass
        state_dir = self.root / "state"
        if state_dir.exists():
            for pid_file in state_dir.glob("*/watch.pid"):
                try:
                    pid = json.loads(pid_file.read_text()).get("pid")
                    if isinstance(pid, int):
                        os.kill(pid, 15)
                except (OSError, ValueError):
                    pass
        self.server.shutdown()
        self.server.server_close()
        self.tmp.cleanup()

    def _run_hook(self, event: str, payload: dict, extra_env: dict | None = None) -> dict:
        res = subprocess.run(
            [sys.executable, str(SCRIPT), "hook", event],
            input=json.dumps(payload),
            text=True,
            capture_output=True,
            env={**self.env, **(extra_env or {})},
            timeout=10,
        )
        self.assertEqual(res.returncode, 0, res.stderr)
        return json.loads(res.stdout)

    def _kill_watcher(self, session_id: str) -> None:
        pid_file = self.root / "state" / session_id / "watch.pid"
        if pid_file.exists():
            try:
                pid = json.loads(pid_file.read_text()).get("pid")
                if isinstance(pid, int):
                    os.kill(pid, 15)
            except (OSError, ValueError):
                pass

    def _spawn_test_watcher(self, session_id: str, host_pid: int) -> subprocess.Popen:
        import fcntl

        sdir = self.root / "state" / session_id
        sdir.mkdir(parents=True, exist_ok=True)
        with (sdir / "launch.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            proc = subprocess.Popen(
                [sys.executable, str(SCRIPT), "watch", "--session", session_id, "--host-pid", str(host_pid)],
                env=self.env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            (sdir / "watch.pid").write_text(json.dumps({"pid": proc.pid, "host_pid": host_pid}))
        return proc

    def _mcp_exchange(self, messages: list[dict], extra_env: dict | None = None) -> subprocess.CompletedProcess:
        return subprocess.run(
            [sys.executable, str(SCRIPT), "mcp"],
            input="\n".join(json.dumps(m) for m in messages) + "\n",
            text=True,
            capture_output=True,
            env={**self.env, **(extra_env or {})},
            timeout=10,
        )

    def test_session_start_pre_invocation_throttle_and_resume(self) -> None:
        active = {"app": "lark", "mode": "in-session", "enabled": True, "status": "active"}
        self.state.subscriptions = [
            {**active, "owner_id": "conv_start_1", "channel": "start-scope"},
            {**active, "owner_id": "conv_resume_1", "channel": "resume-scope", "deadline": "2099-01-01T00:00:00.123456789Z"},
            {**active, "owner_id": "conv_resume_1", "channel": "expired-scope", "deadline": "2020-01-01T00:00:00Z"},
            {**active, "owner_id": "other_conv", "channel": "other-scope"},
        ]

        # 1. SessionStart registers harness="agy", starts watcher, injects unread + subscriptions.
        start_out = self._run_hook(
            "session-start",
            {"conversationId": "conv_start_1", "cwd": "/tmp/ws"},
        )
        msg = start_out["injectSteps"][0]["systemMessage"]["systemMessage"]
        self.assertIn("当前有 2 条未读", msg)
        self.assertIn("start-scope", msg)
        self.assertNotIn("other-scope", msg)
        self.assertEqual(self.state.sessions[0]["harness"], "agy")
        self.assertEqual(self.state.sessions[0]["owner_id"], "agent_4389d9635f5c4d7e")
        self.assertNotIn("launch_bound", self.state.sessions[0])

        # Verify raw POST body (no {"arguments": ...} wrapper).
        self.assertTrue(all(call["body"] == {} for call in self.state.tool_calls))
        calls_before = len(self.state.tool_calls)

        # 2. Immediate PreInvocation(0) after SessionStart does NOT duplicate startup text.
        pre0 = self._run_hook(
            "pre-invocation",
            {"conversationId": "conv_start_1", "cwd": "/tmp/ws", "invocationNum": 0, "initialNumSteps": 1},
        )
        self.assertEqual(pre0, {})

        # 3. Mid-turn PreInvocation(1) makes ZERO network calls and drains buffered events.
        g = runpy.run_path(str(SCRIPT))["buffer_context"].__globals__
        with patch.dict(os.environ, self.env):
            g["buffer_context"]("conv_start_1", "k1", "notification", "mid-turn msg <tag>")
        pre1 = self._run_hook(
            "pre-invocation",
            {"conversationId": "conv_start_1", "cwd": "/tmp/ws", "invocationNum": 1, "initialNumSteps": 4},
        )
        self.assertEqual(len(self.state.tool_calls), calls_before)
        pre1_msg = pre1["injectSteps"][0]["systemMessage"]["systemMessage"]
        self.assertIn("<amg-live-events>", pre1_msg)
        self.assertIn(r"mid-turn msg \u003ctag>", pre1_msg)

        # 4. Subsequent turn PreInvocation(0) emits subscription snapshot (FAC-16 hint throttled within 600s).
        pre_turn2 = self._run_hook(
            "pre-invocation",
            {"conversationId": "conv_start_1", "cwd": "/tmp/ws", "invocationNum": 0, "initialNumSteps": 5},
        )
        turn2_msg = pre_turn2["injectSteps"][0]["systemMessage"]["systemMessage"]
        self.assertIn("start-scope", turn2_msg)
        self.assertNotIn("截至", turn2_msg)

        # 5. Later turn after hint throttle expires emits FAC-16 unread reminder once, then suppresses.
        hint_path = self.root / "state" / "conv_start_1" / "hint.json"
        hint_data = json.loads(hint_path.read_text())
        hint_data["shown_at"] = time.time() - 700
        hint_data["checked_at"] = time.time() - 10
        hint_path.write_text(json.dumps(hint_data))
        pre_turn3 = self._run_hook(
            "pre-invocation",
            {"conversationId": "conv_start_1", "cwd": "/tmp/ws", "invocationNum": 0, "initialNumSteps": 7},
        )
        self.assertIn("截至", pre_turn3["injectSteps"][0]["systemMessage"]["systemMessage"])
        pre_turn4 = self._run_hook(
            "pre-invocation",
            {"conversationId": "conv_start_1", "cwd": "/tmp/ws", "invocationNum": 0, "initialNumSteps": 9},
        )
        self.assertNotIn("截至", pre_turn4["injectSteps"][0]["systemMessage"]["systemMessage"])
        self._kill_watcher("conv_start_1")

        # 6. Resumed session (no SessionStart in this host) registers via PreInvocation(0) & parses RFC3339Nano.
        resumed = self._run_hook(
            "pre-invocation",
            {"conversationId": "conv_resume_1", "cwd": "/tmp/ws", "invocationNum": 0, "initialNumSteps": 10},
        )
        resumed_msg = resumed["injectSteps"][0]["systemMessage"]["systemMessage"]
        self.assertIn("会话已接续（agy）", resumed_msg)
        self.assertIn("resume-scope", resumed_msg)
        self.assertNotIn("expired-scope", resumed_msg)
        self._kill_watcher("conv_resume_1")

    def test_session_start_error_and_edge_modes(self) -> None:
        # 1. Missing hello (404)
        self.state.hello_status = 404
        out = self._run_hook("session-start", {"conversationId": "conv_err_1", "cwd": "/tmp/ws"})
        self.assertIn("未响应 /api/v1/hello", out["injectSteps"][0]["systemMessage"]["systemMessage"])

        # 2. Unsupported protocol ("2")
        self.state.hello_status = 200
        self.state.hello_body = {"name": "amg", "protocol": "2"}
        out = self._run_hook("session-start", {"conversationId": "conv_err_2", "cwd": "/tmp/ws"})
        self.assertIn("协议不受支持（2）", out["injectSteps"][0]["systemMessage"]["systemMessage"])

        # 3. Unreadable AMG_TOKEN_FILE
        self.state.hello_body = {"name": "amg", "protocol": "1"}
        out = self._run_hook(
            "session-start",
            {"conversationId": "conv_err_3", "cwd": "/tmp/ws"},
            {"AMG_TOKEN_FILE": str(self.root / "does-not-exist")},
        )
        self.assertIn("凭据文件不可读", out["injectSteps"][0]["systemMessage"]["systemMessage"])

        # 4. Ended session cannot be reused
        self.state.ended_sessions.add("conv_ended")
        out = self._run_hook("session-start", {"conversationId": "conv_ended", "cwd": "/tmp/ws"})
        self.assertIn("已结束，不能复用", out["injectSteps"][0]["systemMessage"]["systemMessage"])

        # 5. AMG_TRIGGER_ID registers with trigger_id, omits owner_id, and starts watcher
        out = self._run_hook(
            "session-start",
            {"conversationId": "conv_runtime_1", "cwd": "/tmp/ws"},
            {"AMG_TRIGGER_ID": "trg_123", "AMG_RUNTIME_ID": "tern-local", "AMG_WORKSPACE": "/tmp/ws-env"},
        )
        self.assertIn("由 Runtime 启动登记", out["injectSteps"][0]["systemMessage"]["systemMessage"])
        self.assertEqual(len(self.state.sessions), 1)
        rt_sess = self.state.sessions[0]
        self.assertEqual(rt_sess["id"], "conv_runtime_1")
        self.assertEqual(rt_sess["trigger_id"], "trg_123")
        self.assertTrue(rt_sess["launch_bound"])
        self.assertEqual(rt_sess["harness"], "agy")
        self.assertEqual(rt_sess["workspace"], "/tmp/ws-env")
        self.assertEqual(rt_sess["launch_settings"]["runtime"], "tern-local")
        self.assertNotIn("owner_id", rt_sess)
        self._kill_watcher("conv_runtime_1")

        # 5b. Resumed runtime session omits trigger_id and owner_id while keeping runtime standing
        out = self._run_hook(
            "pre-invocation",
            {"conversationId": "conv_runtime_resumed", "cwd": "/tmp/ws", "invocationNum": 0},
            {"AMG_TRIGGER_ID": "trg_123", "AMG_RUNTIME_ID": "tern-local"},
        )
        self.assertIn("由 Runtime 启动登记", out["injectSteps"][0]["systemMessage"]["systemMessage"])
        self.assertEqual(len(self.state.sessions), 2)
        resumed_sess = self.state.sessions[1]
        self.assertEqual(resumed_sess["id"], "conv_runtime_resumed")
        self.assertTrue(resumed_sess["launch_bound"])
        self.assertNotIn("trigger_id", resumed_sess)
        self.assertNotIn("owner_id", resumed_sess)
        self._kill_watcher("conv_runtime_resumed")

        # 6. Unreachable gateway exits 0 gracefully
        out = self._run_hook(
            "session-start",
            {"conversationId": "conv_down", "cwd": "/tmp/ws"},
            {"AMG_URL": "http://127.0.0.1:1"},
        )
        self.assertIn("不可达", out["injectSteps"][0]["systemMessage"]["systemMessage"])

    def test_stop_hook_continuation_and_guards(self) -> None:
        g = runpy.run_path(str(SCRIPT))["buffer_context"].__globals__
        with patch.dict(os.environ, self.env):
            # Empty buffer -> allows stop
            out = self._run_hook("stop", {"conversationId": "conv_stop", "terminationReason": "NO_TOOL_CALL", "fullyIdle": True, "executionNum": 0})
            self.assertEqual(out["decision"], "")

            g["buffer_context"]("conv_stop", "k1", "notification", "stop event")
            # USER_CANCELED -> allows stop, keeps buffer untouched
            out = self._run_hook("stop", {"conversationId": "conv_stop", "terminationReason": "USER_CANCELED", "fullyIdle": True, "executionNum": 0})
            self.assertEqual(out["decision"], "")
            # ERROR -> allows stop
            out = self._run_hook("stop", {"conversationId": "conv_stop", "terminationReason": "ERROR", "fullyIdle": True, "executionNum": 0})
            self.assertEqual(out["decision"], "")
            # fullyIdle=False -> allows stop
            out = self._run_hook("stop", {"conversationId": "conv_stop", "terminationReason": "NO_TOOL_CALL", "fullyIdle": False, "executionNum": 0})
            self.assertEqual(out["decision"], "")
            # executionNum >= 3 -> allows stop
            out = self._run_hook("stop", {"conversationId": "conv_stop", "terminationReason": "NO_TOOL_CALL", "fullyIdle": True, "executionNum": 3})
            self.assertEqual(out["decision"], "")
            # Valid NO_TOOL_CALL + fullyIdle + executionNum < 3 -> continues with buffered events
            out = self._run_hook("stop", {"conversationId": "conv_stop", "terminationReason": "NO_TOOL_CALL", "fullyIdle": True, "executionNum": 0})
            self.assertEqual(out["decision"], "continue")
            self.assertIn("stop event", out["reason"])
            self.assertEqual(self.state.ended_calls, [])

    def test_stop_continues_when_notification_arrives_during_opt_in_wait(self) -> None:
        g = runpy.run_path(str(SCRIPT))["buffer_context"].__globals__
        payload = {"conversationId": "conv_stop_wait", "terminationReason": "NO_TOOL_CALL", "fullyIdle": True, "executionNum": 0}
        with patch.dict(os.environ, self.env):
            timer = threading.Timer(0.45, g["buffer_context"], args=(
                "conv_stop_wait", "notification:evt_wait", "notification", "new message",
            ))
            timer.start()
            try:
                out = self._run_hook("stop", payload, {"AMG_AGY_STOP_WAIT_SECONDS": "2"})
            finally:
                timer.join()
        self.assertEqual(out["decision"], "continue")
        entries = [json.loads(line) for line in out["reason"].splitlines() if line.startswith("{")]
        self.assertEqual(entries, [{"type": "notification", "text": "new message", "event_id": "evt_wait"}])

    def test_sse_watcher_frames_dedup_generation_reset_and_clean_detach(self) -> None:
        self.state.reject_stale_generation = True
        ep_file = self.root / "state" / "conv_watch" / "endpoint.json"
        ep_file.parent.mkdir(parents=True, exist_ok=True)
        ep_file.write_text(json.dumps({"claim": "claim_1", "generation": "stale_gen"}))

        parent = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(10)"])
        try:
            watcher = self._spawn_test_watcher("conv_watch", parent.pid)
            self.assertTrue(self.state.sse_sent.wait(5.0), "SSE frames were not sent")
            time.sleep(0.15)

            self.assertEqual(self.state.heartbeat_acks, [{"generation": "ep_gen_1", "challenge_id": "chal_1"}])
            self.assertGreaterEqual(len(self.state.endpoint_auth), 2)
            self.assertEqual(self.state.endpoint_auth[0]["generation"], "stale_gen")
            self.assertEqual(self.state.endpoint_auth[1]["generation"], "")
            self.assertEqual(self.state.endpoint_auth[1]["claim"], "claim_1")

            pre = self._run_hook("pre-invocation", {"conversationId": "conv_watch", "invocationNum": 1})
            msg = pre["injectSteps"][0]["systemMessage"]["systemMessage"]
            entries = [json.loads(line) for line in msg.splitlines() if line.startswith("{")]
            self.assertEqual(len(entries), 4)
            self.assertIn("完整正文", entries[0]["text"])
            self.assertEqual(entries[0]["event_id"], "evt_complete")
            self.assertEqual(entries[0]["app_id"], "lark")
            self.assertNotIn("amg_open", entries[0]["text"])
            self.assertIn('amg_open({"event_id": "evt_trunc"})', entries[1]["text"])
            self.assertIn("task tsk_1 message from agent_a (reply_to=agent://@amg/tsk_1): hi from worker", entries[2]["text"])
            self.assertIn("control notice (task_cancelled)", entries[3]["text"])
            self.assertNotIn("重复投递", msg)

            # Parent exit cleanly detaches watcher without calling /end
            parent.terminate()
            parent.wait(timeout=3)
            watcher.communicate(timeout=8)
            self.assertEqual(watcher.returncode, 0)
            self.assertEqual(self.state.ended_calls, [])
            self.assertEqual(self.state.session_heartbeats, [])
        finally:
            if parent.poll() is None:
                parent.kill()
                parent.wait()

    def test_sse_stops_on_4xx_and_reconnects_on_adopted_credential(self) -> None:
        # 1. Non-400 4xx stops stream cleanly
        self.state.endpoint_reject_status = 403
        watcher_4xx = self._spawn_test_watcher("conv_403", os.getpid())
        try:
            self.assertEqual(watcher_4xx.wait(timeout=5), 0)
            self.assertEqual(len(self.state.endpoint_auth), 1)
        finally:
            if watcher_4xx.stdout:
                watcher_4xx.stdout.close()
            if watcher_4xx.stderr:
                watcher_4xx.stderr.close()

        # 2. Reconnects when amg_inbox_create adopts a token
        self.state.endpoint_reject_status = None
        self.state.endpoint_auth.clear()
        self.state.sse_frames = [("ready", None)]
        self.state.sse_sent.clear()
        watcher = self._spawn_test_watcher("conv_reauth", os.getpid())
        try:
            self.assertTrue(self.state.sse_sent.wait(4.0))
            self._mcp_exchange([{
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {
                    "name": "amg_inbox_create",
                    "arguments": {"name": "test"},
                    "_meta": {"antigravity.google/conversation_id": "conv_reauth"},
                },
            }])
            deadline = time.monotonic() + 6.0
            while time.monotonic() < deadline:
                if any(item["auth"] == "Bearer mock-token-a" for item in self.state.endpoint_auth):
                    break
                time.sleep(0.05)
            self.assertTrue(any(item["auth"] == "Bearer mock-token-a" for item in self.state.endpoint_auth))
        finally:
            watcher.terminate()
            watcher.communicate(timeout=5)

    def test_optional_idle_wake_semantics(self) -> None:
        g = runpy.run_path(str(SCRIPT))["wake_if_needed"].__globals__
        woken: list[tuple[str, str]] = []
        idle = False
        with patch.dict(os.environ, self.env), patch.dict(g, {
            "conversation_is_idle": lambda session: idle,
            "send_wake_marker": lambda session, log: woken.append((session, g["WAKE_MARKER"])) or True,
        }):
            g["buffer_context"]("conv_wake", "k1", "notification", "secret payload")
            g["wake_if_needed"]("conv_wake", lambda: True, self.fail)
            self.assertEqual(woken, [])
            idle = True
            g["wake_if_needed"]("conv_wake", lambda: False, self.fail)
            self.assertEqual(woken, [])
            for _ in range(2):
                g["wake_if_needed"]("conv_wake", lambda: True, self.fail)
            self.assertEqual(woken, [("conv_wake", g["WAKE_MARKER"])])
            self.assertNotIn("secret", woken[0][1])

        # Verify conversation_is_idle returns False without LS credentials and parses RUN_STATE_IDLE
        ls_state = {"runState": "RUN_STATE_RUNNING"}

        class LsHandler(http.server.BaseHTTPRequestHandler):
            def log_message(self, format, *args):
                pass

            def do_POST(self):
                if self.headers.get("x-antigravity-csrf-token") == "csrf_123":
                    raw = json.dumps({"state": ls_state}).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(raw)))
                    self.end_headers()
                    self.wfile.write(raw)
                else:
                    self.send_response(403)
                    self.end_headers()

        ls_srv = ThreadedHTTPServer(("127.0.0.1", 0), LsHandler)
        threading.Thread(target=ls_srv.serve_forever, daemon=True).start()
        try:
            with patch.dict(os.environ, self.env):
                self.assertFalse(g["conversation_is_idle"]("conv_1"))
            with patch.dict(os.environ, {
                **self.env,
                "ANTIGRAVITY_LS_ADDRESS": f"127.0.0.1:{ls_srv.server_address[1]}",
                "ANTIGRAVITY_CSRF_TOKEN": "csrf_123",
            }):
                self.assertFalse(g["conversation_is_idle"]("conv_1"))
                ls_state["runState"] = "RUN_STATE_IDLE"
                self.assertTrue(g["conversation_is_idle"]("conv_1"))
        finally:
            ls_srv.shutdown()
            ls_srv.server_close()

    def test_mcp_bridge_contract_caching_credentials_and_effects(self) -> None:
        self.state.schema_gzip = True
        msgs = [
            {"jsonrpc": "2.0", "id": 1, "method": "server/discover", "params": {}},
            {"jsonrpc": "2.0", "id": 2, "method": "initialize", "params": {"protocolVersion": "2025-11-25"}},
            {"jsonrpc": "2.0", "id": 3, "method": "ping", "params": {}},
            {"jsonrpc": "2.0", "id": 4, "method": "tools/list", "params": {}},
            {"jsonrpc": "2.0", "id": 5, "method": "tools/call", "params": {"name": "amg_apps", "arguments": {}}},
            {
                "jsonrpc": "2.0",
                "id": 6,
                "method": "tools/call",
                "params": {
                    "name": "amg_open",
                    "arguments": {"event_id": "evt_1"},
                    "_meta": {
                        "antigravity.google/conversation_id": "conv_mcp_1",
                        "amg/operation-id": "op_123",
                    },
                },
            },
            {
                "jsonrpc": "2.0",
                "id": 7,
                "method": "tools/call",
                "params": {
                    "name": "amg_delegate",
                    "arguments": {"agent": "amg:agent_1", "instruction": "do it", "title": "t"},
                    "_meta": {"antigravity.google/conversation_id": "conv_mcp_1"},
                },
            },
            {
                "jsonrpc": "2.0",
                "id": 8,
                "method": "tools/call",
                "params": {
                    "name": "amg_reply",
                    "arguments": {"path": "agent://@amg/tsk_1", "content": "done"},
                    "_meta": {"antigravity.google/conversation_id": "conv_mcp_1"},
                },
            },
            {
                "jsonrpc": "2.0",
                "id": 9,
                "method": "tools/call",
                "params": {
                    "name": "amg_reply",
                    "arguments": {"path": "/tmp/file", "content": "bad"},
                    "_meta": {"antigravity.google/conversation_id": "conv_mcp_1"},
                },
            },
        ]
        # Even if ANTIGRAVITY_CONVERSATION_ID is present in env, id=5 MUST fail closed.
        res = self._mcp_exchange(msgs, {"ANTIGRAVITY_CONVERSATION_ID": "env_should_be_ignored"})
        self.assertEqual(res.returncode, 0, res.stderr)
        replies = [json.loads(line) for line in res.stdout.splitlines() if line.strip()]
        self.assertEqual(replies[0]["error"]["code"], -32601)
        self.assertEqual(replies[1]["result"]["serverInfo"]["name"], "amg-agy")
        self.assertEqual(replies[1]["result"]["protocolVersion"], "2025-11-25")
        self.assertEqual(replies[2]["result"], {})
        tool_names = [t["name"] for t in replies[3]["result"]["tools"]]
        self.assertIn("amg_apps", tool_names)
        self.assertIn("amg_delegate", tool_names)
        self.assertIn("amg_reply", tool_names)
        # Missing _meta conversation_id -> fails closed
        self.assertTrue(replies[4]["result"]["isError"])
        # Raw arguments forwarded, Idempotency-Key set, >2^53 integer preserved verbatim
        self.assertFalse(replies[5]["result"]["isError"])
        self.assertIn("9007199254740993", replies[5]["result"]["content"][0]["text"])
        self.assertEqual(self.state.tool_calls[0]["body"], {"event_id": "evt_1"})
        self.assertEqual(self.state.tool_calls[0]["idempotency_key"], "op_123")
        # Delegate & reply mapped cleanly
        self.assertEqual(self.state.tool_calls[1]["tool"], "amg_task_create")
        self.assertEqual(self.state.tool_calls[1]["body"], {"receiver": "agent:agent_1", "instruction": "do it", "title": "t"})
        self.assertEqual(self.state.tool_calls[2]["tool"], "amg_task_message")
        self.assertEqual(self.state.tool_calls[2]["body"], {"task_id": "tsk_1", "content": "done"})
        # Invalid reply target rejected
        self.assertTrue(replies[8]["result"]["isError"])

        # ETag 304 revalidation and stale cache fallback when gateway returns 503
        res2 = self._mcp_exchange([{"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}}])
        self.assertEqual(res2.returncode, 0)
        self.assertEqual(self.state.schema_requests[-1]["if_none_match"], '"etag-v1"')
        self.assertIn("amg_apps", [t["name"] for t in json.loads(res2.stdout)["result"]["tools"]])

        self.state.schema_status_override = 503
        res3 = self._mcp_exchange([{"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}}])
        self.assertEqual(res3.returncode, 0)
        self.assertIn("amg_apps", [t["name"] for t in json.loads(res3.stdout)["result"]["tools"]])
        self.state.schema_status_override = None

        # First inbox token adoption, second create keeps first, AMG_TOKEN_FILE overrides, hint & wait dedup
        self.state.tool_calls.clear()
        (self.root / "state" / "conv_cred" / "hint.json").parent.mkdir(parents=True, exist_ok=True)
        (self.root / "state" / "conv_cred" / "hint.json").write_text('{"total":2}')
        (self.root / "state" / "conv_cred" / "subscriptions.json").write_text('{"records":[]}')
        g = runpy.run_path(str(SCRIPT))["buffer_context"].__globals__
        with patch.dict(os.environ, self.env):
            g["buffer_context"]("conv_cred", "notification:evt_wait_1", "notification", "wait body")

        call_seq = [
            {
                "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                "params": {"name": "amg_inbox_create", "arguments": {"name": "a"}, "_meta": {"antigravity.google/conversation_id": "conv_cred"}},
            },
        ]
        self._mcp_exchange(call_seq)
        token_path = self.root / "state" / "conv_cred" / "inbox-credential.json"
        self.assertEqual(token_path.stat().st_mode & 0o777, 0o600)
        self.assertFalse((self.root / "state" / "conv_cred" / "subscriptions.json").exists())

        self.state.inbox_token = "mock-token-b"
        self._mcp_exchange([
            {
                "jsonrpc": "2.0", "id": 2, "method": "tools/call",
                "params": {"name": "amg_inbox_create", "arguments": {"name": "b"}, "_meta": {"antigravity.google/conversation_id": "conv_cred"}},
            },
            {
                "jsonrpc": "2.0", "id": 3, "method": "tools/call",
                "params": {"name": "amg_clear", "arguments": {"target": "badges"}, "_meta": {"antigravity.google/conversation_id": "conv_cred"}},
            },
            {
                "jsonrpc": "2.0", "id": 4, "method": "tools/call",
                "params": {"name": "amg_wait", "arguments": {"timeout_ms": 100}, "_meta": {"antigravity.google/conversation_id": "conv_cred"}},
            },
            {
                "jsonrpc": "2.0", "id": 5, "method": "tools/call",
                "params": {"name": "amg_apps", "arguments": {}, "_meta": {"antigravity.google/conversation_id": "other_conv"}},
            },
        ])
        self.assertFalse((self.root / "state" / "conv_cred" / "hint.json").exists())
        with patch.dict(os.environ, self.env):
            self.assertEqual(g["take_live_context"].__globals__["is_delivered"]("conv_cred", "notification:evt_wait_1"), True)
            self.assertEqual(g["take_live_context"]("conv_cred"), "")

        explicit_file = self.root / "explicit-token"
        explicit_file.write_text("explicit-token\n", encoding="utf-8")
        self._mcp_exchange(
            [{
                "jsonrpc": "2.0", "id": 6, "method": "tools/call",
                "params": {"name": "amg_apps", "arguments": {}, "_meta": {"antigravity.google/conversation_id": "conv_cred"}},
            }],
            {"AMG_TOKEN_FILE": str(explicit_file)},
        )
        self.assertEqual(
            [c["authorization"] for c in self.state.tool_calls],
            [None, "Bearer mock-token-a", "Bearer mock-token-a", "Bearer mock-token-a", None, "Bearer explicit-token"],
        )

    def test_conversation_is_idle_rpc_paths_fallback_and_diagnostics(self) -> None:
        g = runpy.run_path(str(SCRIPT))["conversation_is_idle"].__globals__
        ls_behavior = {
            "primary_status": 200,
            "fallback_status": 200,
            "run_state": "RUN_STATE_RUNNING",
            "raw_body": None,
            "calls": [],
        }

        class LsHandler(http.server.BaseHTTPRequestHandler):
            def log_message(self, format, *args):
                pass

            def do_POST(self):
                if self.headers.get("x-antigravity-csrf-token") != "csrf_secret_token_999":
                    self.send_response(403)
                    self.end_headers()
                    return
                ls_behavior["calls"].append(self.path)
                status = (
                    ls_behavior["primary_status"]
                    if self.path == "/product.v1.ConversationService/GetConversation"
                    else ls_behavior["fallback_status"]
                )
                if status != 200:
                    self.send_response(status)
                    self.end_headers()
                    return
                if ls_behavior["raw_body"] is not None:
                    raw = ls_behavior["raw_body"]
                else:
                    raw = json.dumps({
                        "id": "conv_1",
                        "metadata": {},
                        "annotations": {},
                        "state": {"runState": ls_behavior["run_state"]},
                    }).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

        ls_srv = ThreadedHTTPServer(("127.0.0.1", 0), LsHandler)
        threading.Thread(target=ls_srv.serve_forever, daemon=True).start()
        try:
            ls_addr = f"127.0.0.1:{ls_srv.server_address[1]}"
            with patch.dict(os.environ, {
                **self.env,
                "ANTIGRAVITY_LS_ADDRESS": ls_addr,
                "ANTIGRAVITY_CSRF_TOKEN": "csrf_secret_token_999",
            }):
                # 1. Primary /product.v1 path returns RUN_STATE_RUNNING -> False + not_idle probe
                self.assertFalse(g["conversation_is_idle"]("conv_1"))
                self.assertEqual(ls_behavior["calls"][-1], "/product.v1.ConversationService/GetConversation")
                reason, meta = g["_pop_idle_probe"]("conv_1")
                self.assertEqual(reason, "not_idle")
                self.assertEqual(meta["run_state"], "RUN_STATE_RUNNING")

                # 2. Primary returns RUN_STATE_IDLE -> True
                ls_behavior["run_state"] = "RUN_STATE_IDLE"
                self.assertTrue(g["conversation_is_idle"]("conv_1"))
                reason, meta = g["_pop_idle_probe"]("conv_1")
                self.assertEqual(reason, "idle")

                # 3. Primary 404 falls back to legacy /jetski.product.v1 path -> True
                ls_behavior["calls"].clear()
                ls_behavior["primary_status"] = 404
                self.assertTrue(g["conversation_is_idle"]("conv_1"))
                self.assertEqual(ls_behavior["calls"], [
                    "/product.v1.ConversationService/GetConversation",
                    "/jetski.product.v1.ConversationService/GetConversation",
                ])

                # 4. Both 404 -> False + http_error diagnostic
                ls_behavior["fallback_status"] = 404
                self.assertFalse(g["conversation_is_idle"]("conv_1"))
                reason, meta = g["_pop_idle_probe"]("conv_1")
                self.assertEqual(reason, "http_error")
                self.assertEqual(meta["http_status"], 404)

                # 5. Invalid JSON -> False + invalid_json diagnostic
                ls_behavior["primary_status"] = 200
                ls_behavior["raw_body"] = b"{not-json"
                self.assertFalse(g["conversation_is_idle"]("conv_1"))
                reason, _ = g["_pop_idle_probe"]("conv_1")
                self.assertEqual(reason, "invalid_json")

                # 6. Missing state -> False + missing_state diagnostic
                ls_behavior["raw_body"] = b'{"id":"conv_1"}'
                self.assertFalse(g["conversation_is_idle"]("conv_1"))
                reason, _ = g["_pop_idle_probe"]("conv_1")
                self.assertEqual(reason, "missing_state")

            # 7. Network error -> False + network_error diagnostic
            with patch.dict(os.environ, {
                **self.env,
                "ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:1",
                "ANTIGRAVITY_CSRF_TOKEN": "csrf_secret_token_999",
            }):
                self.assertFalse(g["conversation_is_idle"]("conv_1"))
                reason, _ = g["_pop_idle_probe"]("conv_1")
                self.assertEqual(reason, "network_error")

            # 8. Diagnostic formatter strictly redacts sensitive fields
            diag_line = g["_format_diag"](
                "idle_test",
                ls_addr=ls_addr,
                csrf_token="csrf_secret_token_999",
                x_antigravity_csrf_token="csrf_secret_token_999",
                has_csrf=True,
            )
            self.assertNotIn("csrf_secret_token_999", diag_line)
            self.assertIn("csrf_token=<redacted>", diag_line)
            self.assertIn("has_csrf=True", diag_line)
        finally:
            ls_srv.shutdown()
            ls_srv.server_close()

    def test_ls_credential_sync_and_retry_and_overflow_batch_reset(self) -> None:
        g = runpy.run_path(str(SCRIPT))["wake_if_needed"].__globals__
        fake_agentapi = self.root / "fake-agentapi.py"
        agentapi_log = self.root / "agentapi-calls.jsonl"
        fake_agentapi.write_text(
            "#!/usr/bin/env python3\n"
            "import json, os, sys\n"
            f"with open({str(agentapi_log)!r}, 'a', encoding='utf-8') as f:\n"
            "    f.write(json.dumps({'argv': sys.argv[1:], 'ls': os.environ.get('ANTIGRAVITY_LS_ADDRESS', ''), 'csrf': os.environ.get('ANTIGRAVITY_CSRF_TOKEN', '')}) + '\\n')\n",
            encoding="utf-8",
        )
        os.chmod(fake_agentapi, 0o755)

        # 1. sync-ls CLI persists credentials (0600) without leaking CSRF token to stdout
        res = subprocess.run(
            [sys.executable, str(SCRIPT), "sync-ls"],
            capture_output=True,
            text=True,
            timeout=10,
            env={
                **self.env,
                "ANTIGRAVITY_CONVERSATION_ID": "conv_sync_1",
                "ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:59999",
                "ANTIGRAVITY_CSRF_TOKEN": "csrf_sync_secret_abc",
                "ANTIGRAVITY_AGENTAPI_EXE": str(fake_agentapi),
                "AMG_AGY_WAKE_COMMAND": "relative/not-allowed",
            },
        )
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertNotIn("csrf_sync_secret_abc", res.stdout)
        out_json = json.loads(res.stdout)
        self.assertTrue(out_json["synced"])
        self.assertTrue(out_json["has_ls"])
        self.assertFalse(out_json["has_wake_command"])

        cred_path = self.root / "state" / "conv_sync_1" / "ls-credential.json"
        self.assertEqual(cred_path.stat().st_mode & 0o777, 0o600)

        # 2. send_wake_marker injects synced LS credentials into subprocess env even when caller env lacks them
        with patch.dict(os.environ, self.env):
            logs: list[str] = []
            self.assertTrue(g["send_wake_marker"]("conv_sync_1", logs.append))
            self.assertEqual(logs, [])

        calls = [json.loads(line) for line in agentapi_log.read_text(encoding="utf-8").splitlines()]
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0]["argv"], ["agentapi", "send-message", "conv_sync_1", g["WAKE_MARKER"]])
        self.assertEqual(calls[0]["ls"], "127.0.0.1:59999")
        self.assertEqual(calls[0]["csrf"], "csrf_sync_secret_abc")

        # 3. Retryable wake failure clears wake_sent so subsequent tick retries and succeeds
        attempts = 0

        def flaky_send(_session: str, _log) -> bool:
            nonlocal attempts
            attempts += 1
            return attempts >= 2

        with patch.dict(os.environ, self.env), patch.dict(g, {
            "conversation_is_idle": lambda _session: True,
            "send_wake_marker": flaky_send,
        }):
            g["buffer_context"]("conv_retry", "k1", "notification", "hello")
            g["wake_if_needed"]("conv_retry", lambda: True, lambda _m: None)
            ctx1 = json.loads((self.root / "state" / "conv_retry" / "live-context.json").read_text())
            self.assertFalse(ctx1.get("wake_sent", False))
            g["wake_if_needed"]("conv_retry", lambda: True, lambda _m: None)
            ctx2 = json.loads((self.root / "state" / "conv_retry" / "live-context.json").read_text())
            self.assertTrue(ctx2.get("wake_sent"))
            self.assertEqual(attempts, 2)

        # 4. Overflow (>8) pending events in take_live_context rotate batch & clear wake_sent
        with patch.dict(os.environ, self.env):
            for idx in range(10):
                g["buffer_context"]("conv_overflow", f"k{idx}", "notification", f"msg {idx}")
            ctx_path = self.root / "state" / "conv_overflow" / "live-context.json"
            data = json.loads(ctx_path.read_text())
            old_batch = data["batch"]
            data["wake_sent"] = True
            ctx_path.write_text(json.dumps(data))
            drained = g["take_live_context"]("conv_overflow")
            self.assertIn("msg 0", drained)
            self.assertNotIn("msg 8", drained)
            rem = json.loads(ctx_path.read_text())
            self.assertEqual(len(rem["pending"]), 2)
            self.assertNotEqual(rem["batch"], old_batch)
            self.assertNotIn("wake_sent", rem)

    def test_watcher_starts_idle_waker_without_initial_ls_env_and_wakes_after_hook_sync(self) -> None:
        # Reproduce real agy CLI SessionStart: watch starts WITHOUT ANTIGRAVITY_LS_ADDRESS / ANTIGRAVITY_CSRF_TOKEN,
        # then PreInvocation syncs LS credentials, and watcher wakes the session once RunState transitions to IDLE.
        ls_state = {"runState": "RUN_STATE_RUNNING"}
        secret_csrf = "csrf_super_secret_do_not_log_42"
        agentapi_log = self.root / "wake-agentapi.jsonl"
        fake_agentapi = self.root / "fake-agy.py"
        fake_agentapi.write_text(
            "#!/usr/bin/env python3\n"
            "import json, os, sys\n"
            f"with open({str(agentapi_log)!r}, 'a', encoding='utf-8') as f:\n"
            "    f.write(json.dumps({'argv': sys.argv[1:], 'ls': os.environ.get('ANTIGRAVITY_LS_ADDRESS', ''), 'csrf': os.environ.get('ANTIGRAVITY_CSRF_TOKEN', '')}) + '\\n')\n",
            encoding="utf-8",
        )
        os.chmod(fake_agentapi, 0o755)

        class LsHandler(http.server.BaseHTTPRequestHandler):
            def log_message(self, format, *args):
                pass

            def do_POST(self):
                if self.path != "/product.v1.ConversationService/GetConversation":
                    self.send_response(404)
                    self.end_headers()
                    return
                if self.headers.get("x-antigravity-csrf-token") != secret_csrf:
                    self.send_response(403)
                    self.end_headers()
                    return
                raw = json.dumps({
                    "id": "conv_e2e_wake",
                    "state": dict(ls_state),
                }).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

        ls_srv = ThreadedHTTPServer(("127.0.0.1", 0), LsHandler)
        threading.Thread(target=ls_srv.serve_forever, daemon=True).start()
        ls_addr = f"127.0.0.1:{ls_srv.server_address[1]}"
        debug_log_file = self.root / "debug.jsonl"
        self.state.sse_frames = [
            ("ready", None),
            (
                "notification",
                {
                    "event_id": "evt_feishu_1",
                    "app_id": "lark",
                    "summary": {"title": "[飞书] 私聊", "body": "ping"},
                },
            ),
        ]

        sdir = self.root / "state" / "conv_e2e_wake"
        sdir.mkdir(parents=True, exist_ok=True)
        watch_log_path = sdir / "watch.log"
        import fcntl

        watcher: subprocess.Popen | None = None
        try:
            with (sdir / "launch.lock").open("a") as lock:
                fcntl.flock(lock, fcntl.LOCK_EX)
                with watch_log_path.open("a", encoding="utf-8") as logf:
                    watcher = subprocess.Popen(
                        [sys.executable, str(SCRIPT), "watch", "--session", "conv_e2e_wake", "--host-pid", str(os.getpid())],
                        env={
                            **self.env,
                            "AMG_AGY_IDLE_POLL_SECONDS": "0.1",
                            "AMG_DEBUG_LOG_FILE": str(debug_log_file),
                        },
                        stdout=subprocess.DEVNULL,
                        stderr=logf,
                    )
                (sdir / "watch.pid").write_text(json.dumps({"pid": watcher.pid, "host_pid": os.getpid()}))

            self.assertTrue(self.state.sse_sent.wait(5.0))
            # Wait for watcher to log missing-credentials deferral without LS env
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                txt = watch_log_path.read_text(encoding="utf-8") if watch_log_path.exists() else ""
                if "idle_wake_deferred_missing_credentials" in txt:
                    break
                time.sleep(0.05)
            txt = watch_log_path.read_text(encoding="utf-8")
            self.assertIn("idle_wake_enabled mode=awaiting_ls_credentials", txt)
            self.assertIn("idle_wake_deferred_missing_credentials", txt)

            # Now PreInvocation (mid-turn) runs WITH LS credentials & agentapi path (draining evt_feishu_1)
            pre_out = self._run_hook(
                "pre-invocation",
                {"conversationId": "conv_e2e_wake", "invocationNum": 1},
                extra_env={
                    "ANTIGRAVITY_LS_ADDRESS": ls_addr,
                    "ANTIGRAVITY_CSRF_TOKEN": secret_csrf,
                    "ANTIGRAVITY_AGENTAPI_EXE": str(fake_agentapi),
                },
            )
            self.assertIn("ping", json.dumps(pre_out))

            # Buffer a new event after PreInvocation while conversation is still RUN_STATE_RUNNING
            g = runpy.run_path(str(SCRIPT))["buffer_context"].__globals__
            with patch.dict(os.environ, self.env):
                g["buffer_context"]("conv_e2e_wake", "notification:evt_feishu_2", "notification", "follow-up ping")

            # While RUN_STATE_RUNNING, watcher logs credentials attached + not_idle, and does NOT wake yet
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                txt = watch_log_path.read_text(encoding="utf-8")
                if "idle_wake_deferred_not_idle" in txt:
                    break
                time.sleep(0.05)
            txt = watch_log_path.read_text(encoding="utf-8")
            self.assertIn("idle_wake_credentials_attached", txt)
            self.assertIn("idle_wake_deferred_not_idle", txt)
            self.assertIn("run_state=RUN_STATE_RUNNING", txt)
            self.assertFalse(agentapi_log.exists())

            # Transition conversation to RUN_STATE_IDLE -> watcher sends wake marker with synced LS env
            ls_state["runState"] = "RUN_STATE_IDLE"
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                if agentapi_log.exists():
                    break
                time.sleep(0.05)
            self.assertTrue(agentapi_log.exists(), f"wake not sent; watch.log:\n{watch_log_path.read_text()}")
            recorded = json.loads(agentapi_log.read_text(encoding="utf-8").splitlines()[0])
            self.assertEqual(recorded["argv"][:3], ["agentapi", "send-message", "conv_e2e_wake"])
            self.assertEqual(recorded["ls"], ls_addr)
            self.assertEqual(recorded["csrf"], secret_csrf)

            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline:
                txt = watch_log_path.read_text(encoding="utf-8")
                if "idle_wake_sent" in txt:
                    break
                time.sleep(0.05)
            txt = watch_log_path.read_text(encoding="utf-8")
            self.assertIn("idle_wake_sent", txt)
            self.assertNotIn(secret_csrf, txt)
            if debug_log_file.exists():
                self.assertNotIn(secret_csrf, debug_log_file.read_text(encoding="utf-8"))
        finally:
            if watcher is not None:
                watcher.terminate()
                watcher.communicate(timeout=5)
            ls_srv.shutdown()
            ls_srv.server_close()

    def test_wake_command_retries_bounded_with_sanitized_stderr(self) -> None:
        g = runpy.run_path(str(SCRIPT))["wake_if_needed"].__globals__
        attempt_file = self.root / "wake-attempts.txt"
        wake_cmd = self.root / "flaky-wake.py"
        wake_cmd.write_text(
            "#!/usr/bin/env python3\n"
            "import pathlib, sys\n"
            f"p = pathlib.Path({str(attempt_file)!r})\n"
            "n = int(p.read_text()) + 1 if p.exists() else 1\n"
            "p.write_text(str(n))\n"
            "sys.stderr.write(f'fail attempt {n} Bearer super_secret_tok csrf_token=leak_me\\n')\n"
            "sys.exit(2)\n",
            encoding="utf-8",
        )
        os.chmod(wake_cmd, 0o755)

        logs: list[str] = []
        diags: list[tuple[str, dict]] = []
        diag_fn = lambda kind, **meta: diags.append((kind, meta))

        with patch.dict(os.environ, {**self.env, "AMG_AGY_WAKE_COMMAND": str(wake_cmd)}):
            g["buffer_context"]("conv_wake_retry", "k1", "notification", "ping")
            # Attempts 1 and 2 fail rc=2 -> retryable, clears wake_sent
            g["wake_if_needed"]("conv_wake_retry", lambda: True, logs.append, diag_fn=diag_fn)
            g["wake_if_needed"]("conv_wake_retry", lambda: True, logs.append, diag_fn=diag_fn)
            ctx_mid = json.loads((self.root / "state" / "conv_wake_retry" / "live-context.json").read_text())
            self.assertNotIn("wake_sent", ctx_mid)
            self.assertEqual(ctx_mid["wake_cmd_retries"], 2)

            # Attempt 3 hits WAKE_CMD_MAX_RETRIES -> stops retrying
            g["wake_if_needed"]("conv_wake_retry", lambda: True, logs.append, diag_fn=diag_fn)
            ctx_end = json.loads((self.root / "state" / "conv_wake_retry" / "live-context.json").read_text())
            self.assertTrue(ctx_end.get("wake_sent"))
            self.assertEqual(ctx_end["wake_cmd_retries"], 3)

            # Attempt 4 is a no-op because wake_sent stays True
            g["wake_if_needed"]("conv_wake_retry", lambda: True, logs.append, diag_fn=diag_fn)

        self.assertEqual(attempt_file.read_text(), "3")
        self.assertEqual([d[0] for d in diags], ["idle_wake_command_retry", "idle_wake_command_retry", "idle_wake_command_failed"])
        joined_logs = "\n".join(logs)
        self.assertIn("fail attempt 1", joined_logs)
        self.assertIn("[redacted]", joined_logs)
        self.assertNotIn("super_secret_tok", joined_logs)
        self.assertNotIn("leak_me", joined_logs)

    def test_persistent_subscriptions_restore_on_resume_and_respect_unsubscribe(self) -> None:
        # 1. Subscribe via MCP -> persisted to desired-subscriptions.json
        self._mcp_exchange([
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {
                    "name": "amg_subscribe",
                    "arguments": {
                        "app": "lark",
                        "resource_id": "feishu_main",
                        "mode": "in-session",
                        "enable-notify": True,
                        "filters": [{"field": "type", "op": "in", "value": ["message.received"]}],
                    },
                    "_meta": {"antigravity.google/conversation_id": "conv_restore_1"},
                },
            },
        ])
        desired_path = self.root / "state" / "conv_restore_1" / "desired-subscriptions.json"
        self.assertTrue(desired_path.exists())
        desired_data = json.loads(desired_path.read_text(encoding="utf-8"))
        self.assertEqual(len(desired_data["subscriptions"]), 1)

        # 2. Simulate host restart where gateway reports empty live subscriptions -> resume auto-restores
        self.state.subscriptions = []
        self.state.tool_calls.clear()
        resumed = self._run_hook(
            "pre-invocation",
            {"conversationId": "conv_restore_1", "cwd": "/tmp/ws", "invocationNum": 0, "initialNumSteps": 5},
            extra_env={"ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:59999", "ANTIGRAVITY_CSRF_TOKEN": "csrf_test"},
        )
        resumed_msg = resumed["injectSteps"][0]["systemMessage"]["systemMessage"]
        self.assertIn("已自动恢复 1 条持久会话订阅", resumed_msg)
        self.assertIn("空闲自动唤醒已就绪（mode=agentapi）", resumed_msg)
        subscribe_calls = [c for c in self.state.tool_calls if c["tool"] == "amg_subscribe"]
        self.assertEqual(len(subscribe_calls), 1)
        self.assertEqual(subscribe_calls[0]["body"]["resource_id"], "feishu_main")
        self._kill_watcher("conv_restore_1")

        # 3. If subscription is already active on resume, do NOT duplicate amg_subscribe
        self.state.subscriptions = [{
            "id": "sub_live_1",
            "app": "lark",
            "resource_id": "feishu_main",
            "mode": "in-session",
            "owner_id": "conv_restore_1",
            "status": "active",
            "enabled": True,
            "filters": [{"field": "type", "op": "in", "value": ["message.received"]}],
        }]
        self.state.tool_calls.clear()
        self._run_hook("session-start", {"conversationId": "conv_restore_1", "cwd": "/tmp/ws"})
        self.assertEqual([c for c in self.state.tool_calls if c["tool"] == "amg_subscribe"], [])
        self._kill_watcher("conv_restore_1")

        # 4. Explicit amg_unsubscribe removes from desired-subscriptions.json so it is NOT restored
        self._mcp_exchange([
            {
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "amg_unsubscribe",
                    "arguments": {"subscription_id": "sub_live_1"},
                    "_meta": {"antigravity.google/conversation_id": "conv_restore_1"},
                },
            },
        ])
        # Simulate another host restart (stale host_pid + missing LS creds)
        (self.root / "state" / "conv_restore_1" / "host-init.json").unlink(missing_ok=True)
        (self.root / "state" / "conv_restore_1" / "ls-credential.json").unlink(missing_ok=True)
        for hp in (self.root / "state").glob("host-ls-*.json"):
            hp.unlink(missing_ok=True)
        self.state.subscriptions = []
        self.state.tool_calls.clear()
        resumed_after_unsub = self._run_hook(
            "pre-invocation",
            {"conversationId": "conv_restore_1", "cwd": "/tmp/ws", "invocationNum": 0, "initialNumSteps": 9},
        )
        msg2 = resumed_after_unsub["injectSteps"][0]["systemMessage"]["systemMessage"]
        self.assertNotIn("已自动恢复", msg2)
        self.assertIn("空闲自动唤醒待就绪", msg2)
        self.assertEqual([c for c in self.state.tool_calls if c["tool"] == "amg_subscribe"], [])
        self._kill_watcher("conv_restore_1")

    def test_cross_state_dir_ls_credential_sync_and_resolution(self) -> None:
        g = runpy.run_path(str(SCRIPT))["resolve_ls_credentials"].__globals__
        cross_home = self.root / "cross-home"
        cross_home.mkdir(parents=True, exist_ok=True)
        legacy_root = cross_home / ".amg" / "agy-plugin-state"
        pdata_root = cross_home / ".gemini" / "antigravity-cli" / "plugin_data" / "amg"
        pdata_state_root = pdata_root / "state"
        custom_pdata = self.root / "custom-pdata"

        fake_agentapi = self.root / "cross-agentapi.py"
        agentapi_log = self.root / "cross-agentapi.jsonl"
        fake_agentapi.write_text(
            "#!/usr/bin/env python3\n"
            "import json, os, sys\n"
            f"with open({str(agentapi_log)!r}, 'a', encoding='utf-8') as f:\n"
            "    f.write(json.dumps({'argv': sys.argv[1:], 'ls': os.environ.get('ANTIGRAVITY_LS_ADDRESS', ''), 'csrf': os.environ.get('ANTIGRAVITY_CSRF_TOKEN', '')}) + '\\n')\n",
            encoding="utf-8",
        )
        os.chmod(fake_agentapi, 0o755)

        # 1. Plain CLI sync-ls with PLUGIN_DATA & AMG_STATE_DIR unset writes 0600 files to BOTH
        #    ~/.amg/agy-plugin-state/<sid> and auto-detected ~/.gemini/antigravity-cli/plugin_data/amg/state/<sid>
        secret_1 = "csrf_cross_secret_never_leak_1"
        base_cross_env = {
            **self.env,
            "HOME": str(cross_home),
            "AMG_STATE_DIR": "",
            "PLUGIN_DATA": "",
        }
        res = subprocess.run(
            [sys.executable, str(SCRIPT), "sync-ls"],
            capture_output=True,
            text=True,
            timeout=10,
            env={
                **base_cross_env,
                "ANTIGRAVITY_CONVERSATION_ID": "conv_cross_1",
                "ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:51111",
                "ANTIGRAVITY_CSRF_TOKEN": secret_1,
                "ANTIGRAVITY_AGENTAPI_EXE": str(fake_agentapi),
            },
        )
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertNotIn(secret_1, res.stdout)
        self.assertNotIn(secret_1, res.stderr)
        out_json = json.loads(res.stdout)
        self.assertTrue(out_json["synced"])
        self.assertTrue(out_json["has_ls"])

        legacy_cred = legacy_root / "conv_cross_1" / "ls-credential.json"
        pdata_cred = pdata_state_root / "conv_cross_1" / "ls-credential.json"
        for cred_file in (legacy_cred, pdata_cred):
            self.assertTrue(cred_file.exists(), f"missing {cred_file}")
            self.assertEqual(cred_file.stat().st_mode & 0o777, 0o600)
            payload = json.loads(cred_file.read_text(encoding="utf-8"))
            self.assertEqual(payload["ls_address"], "127.0.0.1:51111")
            self.assertEqual(payload["csrf_token"], secret_1)
            self.assertEqual(payload["agentapi_exe"], str(fake_agentapi))

        # 2. resolve_ls_credentials resolves across PLUGIN_DATA vs ~/.amg/agy-plugin-state and prefers freshest
        with patch.dict(os.environ, {**base_cross_env, "PLUGIN_DATA": str(pdata_root)}):
            resolved = g["resolve_ls_credentials"]("conv_cross_1")
            self.assertEqual(resolved["ls_address"], "127.0.0.1:51111")
            self.assertEqual(resolved["csrf_token"], secret_1)
            self.assertEqual(resolved["agentapi_exe"], str(fake_agentapi))

        # Legacy-only credentials visible when PLUGIN_DATA points elsewhere
        legacy_only = legacy_root / "conv_legacy_only" / "ls-credential.json"
        legacy_only.parent.mkdir(parents=True, exist_ok=True)
        legacy_only.write_text(json.dumps({
            "ls_address": "127.0.0.1:51112",
            "csrf_token": "csrf_legacy_only",
            "source": "cli",
            "updated_at": 150.0,
        }), encoding="utf-8")
        with patch.dict(os.environ, {**base_cross_env, "PLUGIN_DATA": str(custom_pdata)}):
            resolved_legacy = g["resolve_ls_credentials"]("conv_legacy_only")
            self.assertEqual(resolved_legacy["ls_address"], "127.0.0.1:51112")
            self.assertEqual(resolved_legacy["csrf_token"], "csrf_legacy_only")

        # Auto-detected plugin_data credentials visible when PLUGIN_DATA is unset
        pdata_only = pdata_state_root / "conv_pdata_only" / "ls-credential.json"
        pdata_only.parent.mkdir(parents=True, exist_ok=True)
        pdata_only.write_text(json.dumps({
            "ls_address": "127.0.0.1:51113",
            "csrf_token": "csrf_pdata_only",
            "source": "session-start",
            "updated_at": 160.0,
        }), encoding="utf-8")
        with patch.dict(os.environ, base_cross_env):
            resolved_pdata = g["resolve_ls_credentials"]("conv_pdata_only")
            self.assertEqual(resolved_pdata["ls_address"], "127.0.0.1:51113")
            self.assertEqual(resolved_pdata["csrf_token"], "csrf_pdata_only")

        # Fresher credential in ~/.amg/agy-plugin-state wins over stale credential in $PLUGIN_DATA/state
        stale_file = custom_pdata / "state" / "conv_fresh" / "ls-credential.json"
        stale_file.parent.mkdir(parents=True, exist_ok=True)
        stale_file.write_text(json.dumps({
            "ls_address": "127.0.0.1:40001",
            "csrf_token": "csrf_stale",
            "updated_at": 100.0,
        }), encoding="utf-8")
        fresh_file = legacy_root / "conv_fresh" / "ls-credential.json"
        fresh_file.parent.mkdir(parents=True, exist_ok=True)
        fresh_file.write_text(json.dumps({
            "ls_address": "127.0.0.1:40002",
            "csrf_token": "csrf_fresh",
            "updated_at": 200.0,
        }), encoding="utf-8")
        with patch.dict(os.environ, {**base_cross_env, "PLUGIN_DATA": str(custom_pdata)}):
            resolved_fresh = g["resolve_ls_credentials"]("conv_fresh")
            self.assertEqual(resolved_fresh["ls_address"], "127.0.0.1:40002")
            self.assertEqual(resolved_fresh["csrf_token"], "csrf_fresh")

        # 3. Explicit AMG_STATE_DIR isolates both resolve_ls_credentials and sync_ls_credentials
        isolated_dir = self.root / "isolated-state"
        with patch.dict(os.environ, {**base_cross_env, "AMG_STATE_DIR": str(isolated_dir)}):
            self.assertEqual(g["resolve_ls_credentials"]("conv_cross_1")["ls_address"], "")
            with patch.dict(os.environ, {
                **base_cross_env,
                "AMG_STATE_DIR": str(isolated_dir),
                "ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:52222",
                "ANTIGRAVITY_CSRF_TOKEN": "csrf_isolated",
            }):
                g["sync_ls_credentials"]("conv_cross_1", source="cli")
            self.assertTrue((isolated_dir / "conv_cross_1" / "ls-credential.json").exists())
            self.assertEqual(json.loads(legacy_cred.read_text(encoding="utf-8"))["ls_address"], "127.0.0.1:51111")
            self.assertEqual(json.loads(pdata_cred.read_text(encoding="utf-8"))["ls_address"], "127.0.0.1:51111")

        # 4. End-to-end: watcher runs with PLUGIN_DATA, plain CLI sync-ls runs WITHOUT PLUGIN_DATA, watcher wakes!
        # Clear any host-level cache written by step 1 when running without an enclosing agy process (e.g. CI).
        for hp in list(legacy_root.glob("host-ls-*.json")) + list(pdata_state_root.glob("host-ls-*.json")):
            hp.unlink(missing_ok=True)
        secret_e2e = "csrf_cross_e2e_secret_99"

        class LsHandler(http.server.BaseHTTPRequestHandler):
            def log_message(self, format, *args):
                pass

            def do_POST(self):
                if self.path != "/product.v1.ConversationService/GetConversation":
                    self.send_response(404)
                    self.end_headers()
                    return
                if self.headers.get("x-antigravity-csrf-token") != secret_e2e:
                    self.send_response(403)
                    self.end_headers()
                    return
                raw = json.dumps({"id": "conv_cross_e2e", "state": {"runState": "RUN_STATE_IDLE"}}).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

        ls_srv = ThreadedHTTPServer(("127.0.0.1", 0), LsHandler)
        threading.Thread(target=ls_srv.serve_forever, daemon=True).start()
        ls_addr = f"127.0.0.1:{ls_srv.server_address[1]}"
        self.state.sse_frames = [
            ("ready", None),
            ("notification", {"event_id": "evt_cross_1", "app_id": "lark", "summary": {"title": "t", "body": "cross wake"}}),
        ]
        sdir = pdata_state_root / "conv_cross_e2e"
        sdir.mkdir(parents=True, exist_ok=True)
        watch_log_path = sdir / "watch.log"
        import fcntl

        watcher: subprocess.Popen | None = None
        try:
            with (sdir / "launch.lock").open("a") as lock:
                fcntl.flock(lock, fcntl.LOCK_EX)
                with watch_log_path.open("a", encoding="utf-8") as logf:
                    watcher = subprocess.Popen(
                        [sys.executable, str(SCRIPT), "watch", "--session", "conv_cross_e2e", "--host-pid", str(os.getpid())],
                        env={
                            **base_cross_env,
                            "PLUGIN_DATA": str(pdata_root),
                            "AMG_AGY_IDLE_POLL_SECONDS": "0.1",
                        },
                        stdout=subprocess.DEVNULL,
                        stderr=logf,
                    )
                (sdir / "watch.pid").write_text(json.dumps({"pid": watcher.pid, "host_pid": os.getpid()}))

            self.assertTrue(self.state.sse_sent.wait(5.0))
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                txt = watch_log_path.read_text(encoding="utf-8") if watch_log_path.exists() else ""
                if "idle_wake_deferred_missing_credentials" in txt:
                    break
                time.sleep(0.05)
            self.assertIn("idle_wake_deferred_missing_credentials", watch_log_path.read_text(encoding="utf-8"))

            sync_res = subprocess.run(
                [sys.executable, str(SCRIPT), "sync-ls"],
                capture_output=True,
                text=True,
                timeout=10,
                env={
                    **base_cross_env,
                    "ANTIGRAVITY_CONVERSATION_ID": "conv_cross_e2e",
                    "ANTIGRAVITY_LS_ADDRESS": ls_addr,
                    "ANTIGRAVITY_CSRF_TOKEN": secret_e2e,
                    "ANTIGRAVITY_AGENTAPI_EXE": str(fake_agentapi),
                },
            )
            self.assertEqual(sync_res.returncode, 0, sync_res.stderr)
            self.assertNotIn(secret_e2e, sync_res.stdout)
            self.assertNotIn(secret_e2e, sync_res.stderr)

            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                if agentapi_log.exists():
                    break
                time.sleep(0.05)
            self.assertTrue(agentapi_log.exists(), f"wake not sent; watch.log:\n{watch_log_path.read_text()}")
            recorded = json.loads(agentapi_log.read_text(encoding="utf-8").splitlines()[0])
            self.assertEqual(recorded["ls"], ls_addr)
            self.assertEqual(recorded["csrf"], secret_e2e)
            self.assertNotIn(secret_e2e, watch_log_path.read_text(encoding="utf-8"))
        finally:
            if watcher is not None:
                watcher.terminate()
                watcher.communicate(timeout=5)
            ls_srv.shutdown()
            ls_srv.server_close()

    def test_host_scoped_ls_credential_sharing_and_isolation(self) -> None:
        g = runpy.run_path(str(SCRIPT))["resolve_ls_credentials"].__globals__
        # 1. Sync LS credentials from Session A without PLUGIN_DATA/env leak into Session B's hook env
        secret = "csrf_host_share_secret"
        sync_res = subprocess.run(
            [sys.executable, str(SCRIPT), "sync-ls"],
            capture_output=True,
            text=True,
            timeout=10,
            env={
                **self.env,
                "ANTIGRAVITY_CONVERSATION_ID": "conv_host_a",
                "ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:52222",
                "ANTIGRAVITY_CSRF_TOKEN": secret,
                "ANTIGRAVITY_AGENTAPI_EXE": "/usr/bin/true",
            },
        )
        self.assertEqual(sync_res.returncode, 0, sync_res.stderr)
        sync_payload = json.loads(sync_res.stdout)
        host_pid = sync_payload["host_pid"]
        self.assertGreater(host_pid, 1)
        host_cred = self.root / "state" / f"host-ls-{host_pid}.json"
        self.assertTrue(host_cred.exists())
        self.assertEqual(host_cred.stat().st_mode & 0o777, 0o600)

        # 2. Brand-new Session B under the SAME live host_pid inherits LS creds automatically on SessionStart
        res = self._run_hook("session-start", {"conversationId": "conv_host_b", "cwd": "/tmp/ws"})
        msg = res["injectSteps"][0]["systemMessage"]["systemMessage"]
        self.assertIn("空闲自动唤醒已就绪（mode=agentapi）", msg)
        self._kill_watcher("conv_host_b")

        # 3. Different or dead host_pid must NOT inherit Session A's host cache
        with patch.dict(os.environ, self.env):
            isolated = g["resolve_ls_credentials"]("conv_host_other", host_pid=99999999)
            self.assertEqual(isolated["ls_address"], "")
            self.assertEqual(isolated["csrf_token"], "")

    def test_pre_invocation_prompts_sync_ls_when_subscribed_without_creds(self) -> None:
        self._run_hook("session-start", {"conversationId": "conv_pre_sync", "cwd": "/tmp/ws"})
        self._kill_watcher("conv_pre_sync")
        self.state.subscriptions = [{
            "id": "sub_pre_1",
            "app": "lark",
            "resource_id": "feishu_main",
            "mode": "in-session",
            "owner_id": "conv_pre_sync",
            "status": "active",
            "enabled": True,
            "filters": [{"field": "type", "op": "in", "value": ["message.received"]}],
        }]
        (self.root / "state" / "conv_pre_sync" / "subscriptions.json").unlink(missing_ok=True)
        res = self._run_hook(
            "pre-invocation",
            {"conversationId": "conv_pre_sync", "cwd": "/tmp/ws", "invocationNum": 0, "initialNumSteps": 5},
        )
        msg = res["injectSteps"][0]["systemMessage"]["systemMessage"]
        self.assertIn("amg-active-subscriptions", msg)
        self.assertIn("空闲自动唤醒待就绪", msg)
        self.assertIn("sync-ls", msg)
        self._kill_watcher("conv_pre_sync")

    def test_live_events_card_spec_reminder_strictly_feishu_gated(self) -> None:
        g = runpy.run_path(str(SCRIPT))["take_live_context"].__globals__
        with patch.dict(os.environ, self.env):
            # Non-Feishu inbox notification must NOT emit card_spec reminder.
            g["buffer_context"]("conv_gate_inbox", "notification:evt_inb_1", "notification", "[AMG] inbox notification: hi", event_id="evt_inb_1", app_id="inbox")
            inbox_ctx = g["take_live_context"]("conv_gate_inbox")
            self.assertIn("<amg-live-events>", inbox_ctx)
            self.assertNotIn("card_spec", inbox_ctx)

            # Feishu/Lark notification appends 1-line card_spec reminder.
            g["buffer_context"]("conv_gate_lark", "notification:evt_lark_1", "notification", "[AMG] lark notification: hi", event_id="evt_lark_1", app_id="lark", resource_id="feishu_main")
            lark_ctx = g["take_live_context"]("conv_gate_lark")
            self.assertIn("<amg-live-events>", lark_ctx)
            self.assertIn("card_spec", lark_ctx)
            self.assertIn('render_mode:"text"', lark_ctx)

            # Resource-prefix detection alone (feishu_*) also gates cleanly.
            g["buffer_context"]("conv_gate_res", "notification:evt_res_1", "notification", "ping", event_id="evt_res_1", resource_id="feishu_ops")
            res_ctx = g["take_live_context"]("conv_gate_res")
            self.assertIn("card_spec", res_ctx)

    def test_auto_close_gating_on_terminal_task_update(self) -> None:
        g = runpy.run_path(str(SCRIPT))["_post_tool_call_effects"].__globals__
        scheduled: list[str] = []

        def fake_schedule(session_id: str) -> bool:
            scheduled.append(session_id)
            return True

        with patch.dict(g, {"_schedule_auto_close": fake_schedule}):
            # 1. Manual session (no AMG_AUTO_CLOSE_ON_COMPLETE / AMG_TRIGGER_ID) never triggers.
            base_env = {k: v for k, v in self.env.items() if k not in ("AMG_AUTO_CLOSE_ON_COMPLETE", "AMG_TRIGGER_ID")}
            with patch.dict(os.environ, base_env, clear=True):
                g["_post_tool_call_effects"]("conv_manual", "amg_task_update", {"status": "completed"}, "{}")
                self.assertEqual(scheduled, [])

            # 2. AMG_AUTO_CLOSE_ON_COMPLETE=1 without AMG_TRIGGER_ID never triggers.
            with patch.dict(os.environ, {**base_env, "AMG_AUTO_CLOSE_ON_COMPLETE": "1"}, clear=True):
                g["_post_tool_call_effects"]("conv_no_trg", "amg_task_update", {"status": "completed"}, "{}")
                self.assertEqual(scheduled, [])

            # 3. Non-terminal statuses do NOT trigger even when both env vars are set.
            task_env = {**base_env, "AMG_AUTO_CLOSE_ON_COMPLETE": "1", "AMG_TRIGGER_ID": "trg_123"}
            with patch.dict(os.environ, task_env, clear=True):
                for st in ("in_progress", "pending", "blocked", "failed", ""):
                    g["_post_tool_call_effects"]("conv_task", "amg_task_update", {"status": st}, "{}")
                self.assertEqual(scheduled, [])

                # 4. Terminal completed and cancelled DO trigger.
                g["_post_tool_call_effects"]("conv_done", "amg_task_update", {"status": "completed"}, "{}")
                g["_post_tool_call_effects"]("conv_cancel", "amg_task_update", {"status": "cancelled"}, "{}")
                self.assertEqual(scheduled, ["conv_done", "conv_cancel"])

    def test_auto_close_cmd_uses_tern_close_and_falls_back_to_sigterm(self) -> None:
        # 1. When TERN_PANE is set, cmd_auto_close invokes `tern close <TERN_PANE>`.
        tern_log = self.root / "tern-close.log"
        fake_tern = self.root / "fake-tern"
        fake_tern.write_text(f"#!/bin/sh\necho \"$@\" >> {tern_log}\nexit 0\n", encoding="utf-8")
        fake_tern.chmod(0o755)
        res = subprocess.run(
            [sys.executable, str(SCRIPT), "auto-close", "--delay", "0", "--host-pid", "0", "--tern-pane", "FAC-Tasks/42"],
            env={**self.env, "AMG_TERN_BIN": str(fake_tern)},
            capture_output=True,
            text=True,
            timeout=10,
        )
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertEqual(tern_log.read_text(encoding="utf-8").strip(), "close FAC-Tasks/42")

        # 2. When TERN_PANE is empty, cmd_auto_close MUST refuse to kill non-agy processes (e.g. python3 / language_server).
        g = runpy.run_path(str(SCRIPT))["cmd_auto_close"].__globals__
        self.assertTrue(g["_is_agy_cli_comm"]("agy"))
        self.assertTrue(g["_is_agy_cli_comm"]("agy-cli"))
        self.assertFalse(g["_is_agy_cli_comm"]("language_server_macos_arm"))
        self.assertFalse(g["_is_agy_cli_comm"]("python3"))
        self.assertFalse(g["_is_agy_cli_comm"]("zsh"))

        sleeper = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
        try:
            res2 = subprocess.run(
                [sys.executable, str(SCRIPT), "auto-close", "--delay", "0", "--host-pid", str(sleeper.pid), "--tern-pane", ""],
                env=self.env,
                capture_output=True,
                text=True,
                timeout=10,
            )
            self.assertEqual(res2.returncode, 0, res2.stderr)
            self.assertIsNone(sleeper.poll(), "cmd_auto_close must NOT kill non-agy PID when TERN_PANE is missing")

            # 3. Verified agy CLI process IS terminated via SIGTERM when TERN_PANE is missing.
            killed: list[tuple[int, int]] = []
            with patch.dict(g, {
                "_pid_alive": lambda pid: pid == sleeper.pid,
                "_pid_comm_basename": lambda pid: "agy" if pid == sleeper.pid else "",
            }), patch.object(os, "kill", side_effect=lambda pid, sig: killed.append((pid, sig))):
                rc = g["cmd_auto_close"](0.0, sleeper.pid, "")
                self.assertEqual(rc, 0)
                self.assertEqual(killed, [(sleeper.pid, g["signal"].SIGTERM)])
        finally:
            if sleeper.poll() is None:
                sleeper.kill()
                sleeper.wait(timeout=5)

    def test_sse_ready_reconciles_missed_notifications_for_wake_and_injection(self) -> None:
        from datetime import datetime, timezone

        old_ts = datetime.fromtimestamp(time.time() - 3600, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        self.state.notifications = [
            {
                "id": "ntf_old",
                "event_id": "evt_old_pre_session",
                "app_id": "lark",
                "summary": {"title": "old", "body": "before session start"},
                "received_at": old_ts,
            }
        ]
        self._run_hook("session-start", {"conversationId": "conv_reconcile", "cwd": "/tmp/ws"})

        # Two Feishu notifications arrive while SSE is disconnected (newest first, as AMG returns).
        t1 = datetime.fromtimestamp(time.time() + 1, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        t2 = datetime.fromtimestamp(time.time() + 2, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        self.state.notifications = [
            {
                "id": "ntf_2",
                "event_id": "evt_cfc95cc9b8c62e2d35a1f245",
                "app_id": "lark",
                "summary": {"title": "[飞书] @你", "body": "second mention"},
                "received_at": t2,
            },
            {
                "id": "ntf_1",
                "event_id": "evt_1b09a802ebddd4ecb47e69a8",
                "app_id": "lark",
                "summary": {"title": "[飞书] @你", "body": "first mention"},
                "received_at": t1,
            },
            *self.state.notifications,
        ]

        g = runpy.run_path(str(SCRIPT))["_dispatch_frame"].__globals__
        logs: list[str] = []
        with patch.dict(os.environ, self.env):
            # Reconnect ready frame reconciles missed notifications, skipping pre-session old_ts.
            g["_dispatch_frame"]("conv_reconcile", "ready", "", logs.append)
            # Duplicate SSE delivery of evt_1b09a802 is ignored, while newer task_message is appended.
            g["_dispatch_frame"](
                "conv_reconcile",
                "notification",
                json.dumps({"event_id": "evt_1b09a802ebddd4ecb47e69a8", "app_id": "lark", "summary": {"title": "dup", "body": "dup"}}),
                logs.append,
            )
            g["_dispatch_frame"](
                "conv_reconcile",
                "task_message",
                json.dumps({"event_id": "evt_3940a2c6", "task_id": "tsk_1", "from": "hornet", "content": "task done"}),
                logs.append,
            )

            # Bug 1: idle wake sees pending events buffered by reconcile and wakes the idle session.
            woken: list[str] = []
            with patch.dict(g, {
                "conversation_is_idle": lambda sid, host_pid=0: True,
                "send_wake_marker": lambda sid, log_fn, host_pid=0: woken.append(sid) or True,
            }):
                g["wake_if_needed"]("conv_reconcile", lambda: True, logs.append)
            self.assertEqual(woken, ["conv_reconcile"])

            # Bug 2: <amg-live-events> contains both missed Feishu mentions (in chronological order) AND task_message.
            live = g["take_live_context"]("conv_reconcile")

        self.assertIn("<amg-live-events>", live)
        self.assertNotIn("evt_old_pre_session", live)
        idx1 = live.index("evt_1b09a802ebddd4ecb47e69a8")
        idx2 = live.index("evt_cfc95cc9b8c62e2d35a1f245")
        idx3 = live.index("evt_3940a2c6")
        self.assertLess(idx1, idx2)
        self.assertLess(idx2, idx3)
        self.assertEqual(live.count("evt_1b09a802ebddd4ecb47e69a8"), 1)

    def test_pre_invocation_turn_boundary_reconciles_missed_notifications(self) -> None:
        from datetime import datetime, timezone

        self._run_hook("session-start", {"conversationId": "conv_pre_reconcile", "cwd": "/tmp/ws"})
        t1 = datetime.fromtimestamp(time.time() + 1, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        self.state.notifications = [
            {
                "id": "ntf_pre_1",
                "event_id": "evt_missed_turn_1",
                "app_id": "lark",
                "summary": {"title": "[飞书] @你", "body": "arrived while disconnected"},
                "received_at": t1,
            }
        ]
        # Turn boundary (invocationNum=0, initialNumSteps=5) reconciles and injects missed notification.
        pre = self._run_hook(
            "pre-invocation",
            {"conversationId": "conv_pre_reconcile", "cwd": "/tmp/ws", "invocationNum": 0, "initialNumSteps": 5},
        )
        msg = pre["injectSteps"][0]["systemMessage"]["systemMessage"]
        self.assertIn("<amg-live-events>", msg)
        self.assertIn("evt_missed_turn_1", msg)


if __name__ == "__main__":
    unittest.main()
