from __future__ import annotations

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

SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "amg_codex.py"


class MockState:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.sessions: list[dict] = []
        self.heartbeat_acks: list[dict] = []
        self.ended: list[dict] = []
        self.tool_calls: list[dict] = []
        self.endpoint_auth: list[tuple[str, str | None]] = []
        self.unread = 2
        self.subscriptions: list[dict] = []
        self.inbox_token = "mock-token-a"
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
                    [{"name": name, "inputSchema": {"type": "object"}}
                     for name in ("amg_apps", "amg_task_create", "amg_task_message")],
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
                    state.endpoint_auth.append((self.path, self.headers.get("Authorization")))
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
                        "authorization": self.headers.get("Authorization"),
                    })
                tool_name = self.path.rsplit("/", 1)[-1]
                if tool_name == "amg_subscriptions":
                    self._send_json(200, state.subscriptions)
                elif tool_name == "amg_inbox_create":
                    self._send_json(200, {"inbox_id": "inbox_test", "token": state.inbox_token})
                else:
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
print("Queued message mock-submission for thread " + args[args.index("--thread") + 1] + ".")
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
            "AMG_TOKEN_FILE": "",
            "AMG_CODEX_REMOTE": "",
            "AMG_TRIGGER_ID": "",
            "AMG_OWNER_ID": "agent_4389d9635f5c4d7e",
        }
        (self.root / "home").mkdir(parents=True, exist_ok=True)

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.tmp.cleanup()

    def test_session_start_and_user_prompt_hooks(self) -> None:
        active = {"app": "lark", "mode": "in-session", "enabled": True, "status": "active"}
        self.state.subscriptions = [
            {**active, "owner_id": "sess_12345678", "channel": "start-scope"},
            {**active, "owner_id": "sess_prompt", "channel": "prompt-scope"},
            {**active, "owner_id": "sess_prompt", "channel": "expired-scope", "deadline": "2020-01-01T00:00:00Z"},
            {**active, "owner_id": "other", "channel": "other-scope"},
        ]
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
        self.assertIn("start-scope", out["hookSpecificOutput"]["additionalContext"])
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
        context = json.loads(up2.stdout)["hookSpecificOutput"]["additionalContext"]
        self.assertIn("prompt-scope", context)
        for missing in ("2 条未读", "start-scope", "expired-scope", "other-scope"):
            self.assertNotIn(missing, context)

        wp2 = self.root / "state" / "sess_prompt" / "watch.pid"
        if wp2.exists():
            pid = json.loads(wp2.read_text()).get("pid")
            if pid:
                try:
                    os.kill(pid, 15)
                except OSError:
                    pass

    def test_sse_watcher_acks_heartbeat_queues_messages_and_detaches_on_parent_exit(self) -> None:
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
            self.assertFalse(self.queue_log.exists(), "business events must not enter the user queue")
            res = subprocess.run(
                [sys.executable, str(SCRIPT), "hook", "post-tool-use"], input=json.dumps({"session_id": "sess_watch"}),
                text=True, capture_output=True, env=self.env, timeout=5, check=True,
            )
            output = json.loads(res.stdout)["hookSpecificOutput"]
            self.assertEqual(output["hookEventName"], "PostToolUse")
            text = output["additionalContext"]
            entries = [json.loads(line) for line in text.splitlines() if line.startswith("{")]

            self.assertEqual(self.state.heartbeat_acks, [{"generation": "ep_gen_1", "challenge_id": "chal_1"}])
            self.assertEqual(len(entries), 3)
            self.assertIn("完整正文", entries[0]["text"])
            self.assertNotIn("amg_open", entries[0]["text"])
            self.assertIn("截断正文", entries[1]["text"])
            self.assertIn('amg_open({"event_id": "evt_trunc"})', entries[1]["text"])
            self.assertIn("task tsk_1 message from agent_a: hi", entries[2]["text"])
            self.assertNotIn("重复投递", text)

            # Killing the host closes the stream without ending the durable session.
            parent.terminate()
            parent.wait(timeout=3)
            watcher.communicate(timeout=8)
            self.assertEqual(watcher.returncode, 0)
            self.assertEqual(self.state.ended, [])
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

    def mcp_calls(self, calls: list[tuple[str, str, dict]], extra_env: dict | None = None) -> list[dict]:
        messages = [{
            "jsonrpc": "2.0", "id": i, "method": "tools/call",
            "params": {"name": name, "arguments": args, "_meta": {"x-codex-turn-metadata": {"session_id": thread}}},
        } for i, (thread, name, args) in enumerate(calls)]
        res = subprocess.run(
            [sys.executable, str(SCRIPT), "mcp"],
            input="\n".join(map(json.dumps, messages)) + "\n", text=True,
            capture_output=True, env={**self.env, **(extra_env or {})}, timeout=10,
        )
        self.assertEqual(res.returncode, 0, res.stderr)
        return [json.loads(line)["result"] for line in res.stdout.splitlines()]

    def test_task_aliases_use_gateway_and_reject_local_targets(self) -> None:
        calls = self.mcp_calls([
            ("task_thread", "amg_delegate", {"agent": "amg:agent_1", "instruction": "summarize", "title": "summary"}),
            ("task_thread", "amg_reply", {"path": "agent://@amg/tsk_1", "content": "done"}),
            ("task_thread", "amg_reply", {"path": "/tmp/file", "content": "not a reply"}),
        ])
        self.assertFalse(calls[0].get("isError"))
        self.assertFalse(calls[1].get("isError"))
        self.assertTrue(calls[2]["isError"])
        self.assertEqual([(x["tool"], x["arguments"]) for x in self.state.tool_calls], [
            ("amg_task_create", {"receiver": "agent:agent_1", "instruction": "summarize", "title": "summary"}),
            ("amg_task_message", {"task_id": "tsk_1", "content": "done"}),
        ])

    def test_first_inbox_token_is_private_and_scoped_to_its_thread(self) -> None:
        self.mcp_calls([("inbox_thread", "amg_inbox_create", {})])
        token_path = self.root / "state" / "inbox_thread" / "inbox-credential.json"
        self.assertEqual(token_path.stat().st_mode & 0o777, 0o600)
        self.state.inbox_token = "mock-token-b"
        self.mcp_calls([
            ("inbox_thread", "amg_inbox_create", {}),
            ("inbox_thread", "amg_apps", {}),
            ("other_thread", "amg_apps", {}),
        ])
        token_file = self.root / "configured-token"
        token_file.write_text("explicit-token\n")
        self.mcp_calls([("inbox_thread", "amg_apps", {})], {"AMG_TOKEN_FILE": str(token_file)})
        self.assertEqual([x["authorization"] for x in self.state.tool_calls], [
            None, "Bearer mock-token-a", "Bearer mock-token-a", None, "Bearer explicit-token",
        ])

    def test_only_session_start_can_switch_a_single_thread_host(self) -> None:
        globals_ = runpy.run_path(str(SCRIPT))["ensure_watcher"].__globals__
        with patch.dict(os.environ, self.env), patch.dict(globals_, {
            "spawn_watcher": lambda *args: True,
        }):
            ensure = globals_["ensure_watcher"]
            marker = globals_["active_thread_file"](1234)
            self.assertTrue(ensure("thread_a", 1234, False, activate=True))
            self.assertTrue(ensure("thread_b", 1234, False, activate=True))
            self.assertFalse(ensure("thread_a", 1234, False, activate=False))
            self.assertEqual(json.loads(marker.read_text())["session_id"], "thread_b")
            self.assertTrue(ensure("shared_a", 1234, True, activate=True))
            self.assertTrue(ensure("shared_b", 1234, True, activate=True))
            self.assertEqual(json.loads(marker.read_text())["session_id"], "thread_b")

    def test_sse_reconnects_with_first_adopted_credential(self) -> None:
        self.state.sse_frames = [("ready", None)]
        watcher = subprocess.Popen(
            [sys.executable, str(SCRIPT), "watch", "--session", "reauth_thread", "--codex-pid", str(os.getpid())],
            env=self.env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        try:
            self.assertTrue(self.state.sse_sent.wait(4))
            self.mcp_calls([("reauth_thread", "amg_inbox_create", {})])
            target = ("/api/v1/sessions/reauth_thread/endpoint", "Bearer mock-token-a")
            deadline = time.monotonic() + 6
            while target not in self.state.endpoint_auth and time.monotonic() < deadline:
                time.sleep(0.05)
            self.assertIn(target, self.state.endpoint_auth)
        finally:
            watcher.terminate()
            watcher.wait(timeout=5)

    def test_wake_only_after_idle_and_never_queues_event_text(self) -> None:
        g = runpy.run_path(str(SCRIPT))["wake_if_needed"].__globals__
        queued = []
        idle = False
        with patch.dict(os.environ, self.env), patch.dict(g, {
            "thread_is_idle": lambda session: idle,
            "queue_wake_marker": lambda session, log: queued.append((session, g["WAKE_MARKER"])) or True,
        }):
            g["buffer_context"]("thread_x", "event", "notification", "private </amg-live-events> text")
            g["wake_if_needed"]("thread_x", lambda: True, self.fail)
            self.assertEqual(queued, [])
            idle = True
            g["wake_if_needed"]("thread_x", lambda: False, self.fail)
            self.assertEqual(queued, [])
            for _ in range(2):
                g["wake_if_needed"]("thread_x", lambda: True, self.fail)
            self.assertEqual(queued, [("thread_x", g["WAKE_MARKER"])])
            self.assertNotIn("private", queued[0][1])
            self.assertEqual(g["take_live_context"]("thread_y"), "")
            self.assertIn(r"private \u003c/amg-live-events> text", g["take_live_context"]("thread_x"))
            self.assertEqual(g["take_live_context"]("thread_x"), "")

    def test_live_events_card_spec_reminder_strictly_feishu_gated(self) -> None:
        g = runpy.run_path(str(SCRIPT))["take_live_context"].__globals__
        with patch.dict(os.environ, self.env):
            g["buffer_context"]("thread_inbox", "notification:evt_1", "notification", "[AMG] inbox notification: hi", app_id="inbox")
            inbox_ctx = g["take_live_context"]("thread_inbox")
            self.assertIn("<amg-live-events>", inbox_ctx)
            self.assertNotIn("card_spec", inbox_ctx)

            g["buffer_context"]("thread_lark", "notification:evt_2", "notification", "[AMG] lark notification: hi", app_id="lark", resource_id="feishu_main")
            lark_ctx = g["take_live_context"]("thread_lark")
            self.assertIn("<amg-live-events>", lark_ctx)
            self.assertIn("card_spec", lark_ctx)


if __name__ == "__main__":
    unittest.main()
