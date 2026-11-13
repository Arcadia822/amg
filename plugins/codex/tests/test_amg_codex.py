import http.server
import json
import os
import socketserver
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "amg_codex.py"


class MockState:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.sessions: list[dict] = []
        self.heartbeat_acks: list[dict] = []
        self.ended: list[dict] = []
        self.tool_calls: list[dict] = []
        self.unread = 2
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
                {"id": "tm_1", "task_id": "tsk_1", "sender": "agent_a", "content": "hi"},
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

        def _send_json(self, code: int, body: object) -> None:
            raw = json.dumps(body).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self):
            if self.path == "/api/v1/hello":
                self._send_json(200, {"name": "amg", "protocol": "1"})
                return
            if self.path == "/api/v1/apps":
                self._send_json(200, [{"id": "lark", "unread_count": state.unread}])
                return
            if self.path == "/api/v1/tool-schemas":
                self._send_json(
                    200,
                    [{"name": "amg_apps", "description": "List apps", "inputSchema": {"type": "object"}}],
                )
                return
            if self.path.endswith("/endpoint"):
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Cache-Control", "no-cache")
                self.send_header("X-AMG-Endpoint-Generation", "ep_gen_1")
                self.send_header("Connection", "close")
                self.end_headers()
                with state.lock:
                    frames = list(state.sse_frames)
                try:
                    for ev, data in frames:
                        chunk = f"event: {ev}\n"
                        chunk += f"data: {json.dumps(data) if data is not None else ''}\n\n"
                        self.wfile.write(chunk.encode("utf-8"))
                        self.wfile.flush()
                        time.sleep(0.05)
                except OSError:
                    return
                state.sse_sent.set()
                # Keep stream open briefly until client closes or server stops.
                for _ in range(80):
                    try:
                        time.sleep(0.1)
                    except OSError:
                        break
                return
            self._send_json(404, {"error": "not found"})

        def do_POST(self):
            body = self._read_json()
            if self.path == "/api/v1/sessions":
                with state.lock:
                    state.sessions.append(body)
                self._send_json(200, body)
                return
            if self.path.endswith("/endpoint/heartbeat"):
                with state.lock:
                    state.heartbeat_acks.append(body)
                self._send_json(200, {"ok": True})
                return
            if self.path.endswith("/end"):
                with state.lock:
                    state.ended.append({
                        "path": self.path,
                        "session": self.headers.get("X-AMG-Session-ID"),
                        "generation": self.headers.get("X-AMG-Endpoint-Generation"),
                    })
                self._send_json(200, {"ok": True})
                return
            if self.path.startswith("/api/v1/tools/"):
                with state.lock:
                    state.tool_calls.append({
                        "tool": self.path.rsplit("/", 1)[-1],
                        "session": self.headers.get("X-AMG-Session-ID"),
                        "arguments": body.get("arguments"),
                    })
                self._send_json(200, {"apps": []})
                return
            self._send_json(404, {"error": "not found"})

    return Handler


class ThreadedHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True


class AmgCodexPluginTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.state = MockState()
        self.server = ThreadedHTTPServer(("127.0.0.1", 0), make_handler(self.state))
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

        self.queue_log = self.root / "queued.jsonl"
        self.fake_codex = self.root / "codex"
        self.fake_codex.write_text(
            f"""#!/usr/bin/env python3
import json, sys
args = sys.argv[1:]
with open({str(self.queue_log)!r}, "a", encoding="utf-8") as f:
    f.write(json.dumps(args, ensure_ascii=False) + "\\n")
""",
            encoding="utf-8",
        )
        self.fake_codex.chmod(0o755)
        self.env = {
            **os.environ,
            "HOME": str(self.root / "home"),
            "AMG_URL": f"http://127.0.0.1:{self.port}",
            "AMG_STATE_DIR": str(self.root / "state"),
            "AMG_CODEX_BIN": str(self.fake_codex),
            "AMG_OWNER_ID": "agent_4389d9635f5c4d7e",
        }
        (self.root / "home").mkdir(parents=True, exist_ok=True)

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.tmp.cleanup()

    def test_session_start_and_user_prompt_hooks(self) -> None:
        res = subprocess.run(
            [sys.executable, str(SCRIPT), "hook", "session-start"],
            input=json.dumps({"session_id": "sess_12345678", "cwd": "/tmp/ws"}),
            text=True,
            capture_output=True,
            env=self.env,
            timeout=10,
        )
        self.assertEqual(res.returncode, 0, res.stderr)
        out = json.loads(res.stdout)
        self.assertEqual(out["hookSpecificOutput"]["hookEventName"], "SessionStart")
        self.assertIn("2 条未读", out["hookSpecificOutput"]["additionalContext"])
        self.assertEqual(self.state.sessions[0]["harness"], "codex")
        self.assertEqual(self.state.sessions[0]["owner_id"], "agent_4389d9635f5c4d7e")

        # Kill the spawned watcher before tearDown so temp dir cleans up quietly.
        watch_pid_file = self.root / "state" / "sess_12345678" / "watch.pid"
        if watch_pid_file.exists():
            pid = json.loads(watch_pid_file.read_text()).get("pid")
            if pid:
                try:
                    os.kill(pid, 15)
                except OSError:
                    pass

        # UserPromptSubmit injects throttled reminder once, then suppresses inside 600s.
        up1 = subprocess.run(
            [sys.executable, str(SCRIPT), "hook", "user-prompt"],
            input=json.dumps({"session_id": "sess_prompt", "cwd": "/tmp/ws"}),
            text=True,
            capture_output=True,
            env=self.env,
            timeout=10,
        )
        self.assertEqual(up1.returncode, 0)
        up1_out = json.loads(up1.stdout)
        self.assertEqual(up1_out["hookSpecificOutput"]["hookEventName"], "UserPromptSubmit")
        self.assertIn("2 条未读", up1_out["hookSpecificOutput"]["additionalContext"])

        up2 = subprocess.run(
            [sys.executable, str(SCRIPT), "hook", "user-prompt"],
            input=json.dumps({"session_id": "sess_prompt", "cwd": "/tmp/ws"}),
            text=True,
            capture_output=True,
            env=self.env,
            timeout=10,
        )
        self.assertEqual(up2.stdout.strip(), "")

        wp2 = self.root / "state" / "sess_prompt" / "watch.pid"
        if wp2.exists():
            pid = json.loads(wp2.read_text()).get("pid")
            if pid:
                try:
                    os.kill(pid, 15)
                except OSError:
                    pass

    def test_sse_watcher_acks_heartbeat_queues_messages_and_ends_on_parent_exit(self) -> None:
        parent = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(10)"])
        try:
            watcher = subprocess.Popen(
                [sys.executable, str(SCRIPT), "watch", "--session", "sess_watch", "--codex-pid", str(parent.pid)],
                env=self.env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            self.assertTrue(self.state.sse_sent.wait(5.0), "SSE frames were not sent")
            deadline = time.time() + 5.0
            lines: list[list[str]] = []
            while time.time() < deadline:
                if self.queue_log.exists():
                    lines = [json.loads(l) for l in self.queue_log.read_text(encoding="utf-8").splitlines() if l.strip()]
                    if len(lines) >= 3 and self.state.heartbeat_acks:
                        break
                time.sleep(0.05)

            self.assertEqual(self.state.heartbeat_acks, [{"generation": "ep_gen_1", "challenge_id": "chal_1"}])
            self.assertEqual(len(lines), 3, f"expected 3 queued messages (deduped), got {lines}")

            msg_complete = lines[0][lines[0].index("--message") + 1]
            self.assertIn("完整正文", msg_complete)
            self.assertNotIn("amg_open", msg_complete)

            msg_trunc = lines[1][lines[1].index("--message") + 1]
            self.assertIn("截断正文", msg_trunc)
            self.assertIn("amg_open", msg_trunc)
            self.assertNotIn("event_id:", msg_trunc)

            msg_task = lines[2][lines[2].index("--message") + 1]
            self.assertIn("task tsk_1 message from agent_a: hi", msg_task)

            # Kill fake codex parent; watcher must end the session cleanly.
            parent.terminate()
            parent.wait(timeout=3)
            watcher.communicate(timeout=8)
            self.assertEqual(watcher.returncode, 0)
            self.assertEqual(len(self.state.ended), 1)
            self.assertEqual(self.state.ended[0]["generation"], "ep_gen_1")
        finally:
            if parent.poll() is None:
                parent.kill()
                parent.wait()

    def test_mcp_bridge_requires_turn_metadata(self) -> None:
        msgs = [
            {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}},
            {"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}},
            {"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "amg_apps", "arguments": {}}},
            {
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": {
                    "name": "amg_apps",
                    "arguments": {},
                    "_meta": {"x-codex-turn-metadata": {"session_id": "sess_mcp_1"}},
                },
            },
        ]
        res = subprocess.run(
            [sys.executable, str(SCRIPT), "mcp"],
            input="\n".join(json.dumps(m) for m in msgs) + "\n",
            text=True,
            capture_output=True,
            env=self.env,
            timeout=10,
        )
        self.assertEqual(res.returncode, 0, res.stderr)
        replies = [json.loads(line) for line in res.stdout.splitlines() if line.strip()]
        self.assertEqual(replies[0]["result"]["serverInfo"]["name"], "amg-codex")
        self.assertEqual(replies[1]["result"]["tools"][0]["name"], "amg_apps")
        self.assertTrue(replies[2]["result"]["isError"])
        self.assertFalse(replies[3]["result"].get("isError"))
        self.assertEqual(self.state.tool_calls[0]["session"], "sess_mcp_1")


if __name__ == "__main__":
    unittest.main()
