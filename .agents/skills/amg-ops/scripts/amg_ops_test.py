#!/usr/bin/env python3
"""Behaviour tests for amg_ops.py.

Every test uses a throwaway data dir under the OS temp directory. Nothing here
touches a real gateway, a real data dir or a real config file.
"""
import contextlib
import fcntl
import io
import json
import os
import shutil
import signal
import subprocess
import sys
import tarfile
import tempfile
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest import mock

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import amg_ops  # noqa: E402


def run(argv):
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        code = amg_ops.main(argv)
    return code, json.loads(out.getvalue())


def make_data(root, marker=b"current"):
    (root / "apps").mkdir(parents=True)
    (root / "jetstream").mkdir()
    (root / "plugins" / "demo").mkdir(parents=True)
    (root / "amg.db").write_bytes(marker)
    (root / "apps" / "inbox.json").write_text('{"receiver":"token"}')
    (root / "jetstream" / "stream.json").write_bytes(b"seq=1")
    (root / "vault.key").write_text("vault-secret")
    provider = root / "plugins" / "demo" / "provider"
    provider.write_text("#!/bin/sh\nexit 0\n")
    provider.chmod(0o755)
    return root


def start_fake_serve(cwd, argv_tail):
    """A live `amg serve`-looking process: /bin/sh with a spoofed argv0.

    The macOS `ps` reports the executable path as argv[0], so the executable is
    a symlink named `amg`; `-c "sleep ...; true"` keeps the shell (and that
    command line) alive.
    """
    launcher = Path(cwd) / "amg"
    if launcher.exists() or launcher.is_symlink():
        launcher.unlink()
    launcher.symlink_to("/bin/sh")
    argv = [str(launcher), "-c", "sleep 60; true", "serve"] + argv_tail
    proc = subprocess.Popen(argv, cwd=str(cwd), start_new_session=True)
    for _ in range(50):
        time.sleep(0.05)
        if amg_ops.process_command(proc.pid):
            return proc
    stop_process(proc)
    raise AssertionError("fake serve process did not start")


def stop_process(proc):
    try:
        os.killpg(proc.pid, signal.SIGTERM)
    except ProcessLookupError:
        return
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        os.killpg(proc.pid, signal.SIGKILL)
        proc.wait()


def data_member(name, payload, mode=0o600):
    info = tarfile.TarInfo("data/" + name)
    info.size = len(payload)
    info.mode = mode
    return info, payload


def link_member(name, kind, target):
    info = tarfile.TarInfo("data/" + name)
    info.type = kind
    info.linkname = target
    info.mode = 0o600
    return info, None


def manifest_for(files, config=None):
    entries = [
        {"path": name, "size": len(payload), "mode": "0o600"}
        for name, payload in files.items()
    ]
    return {
        "schema": amg_ops.BACKUP_SCHEMA,
        "files": entries,
        "file_count": len(entries),
        "total_bytes": sum(len(payload) for payload in files.values()),
        "config": config,
    }


def write_tar(path, manifest, members):
    with tarfile.open(path, "w:gz") as tar:
        for info, payload in members:
            tar.addfile(info, io.BytesIO(payload) if payload is not None else None)
        blob = json.dumps(manifest).encode()
        info = tarfile.TarInfo("manifest.json")
        info.size = len(blob)
        info.mode = 0o600
        tar.addfile(info, io.BytesIO(blob))


class TempDirTest(unittest.TestCase):
    def setUp(self):
        self.root = Path(tempfile.mkdtemp(prefix="amg-ops-test-"))
        self.addCleanup(shutil.rmtree, self.root, ignore_errors=True)

    def backup(self, data, archive, config=None, apply=True):
        argv = ["backup", "--data-dir", str(data), "--archive", str(archive)]
        if config is not None:
            argv += ["--config", str(config)]
        if apply:
            argv.append("--apply")
        return run(argv)

    def restore(self, archive, data, config_out=None, apply=True):
        argv = ["restore", "--archive", str(archive), "--data-dir", str(data)]
        if config_out is not None:
            argv += ["--config-out", str(config_out)]
        if apply:
            argv.append("--apply")
        return run(argv)


class BackupRestoreTest(TempDirTest):
    def test_cold_backup_restore_keeps_data_permissions_and_config(self):
        data = make_data(self.root / "data")
        config = self.root / "amg.json"
        config.write_text('{"mode":"local"}')
        archive = self.root / "backup.tar.gz"

        code, plan = self.backup(data, archive, config)
        self.assertEqual(code, 0, plan)
        self.assertEqual(archive.stat().st_mode & 0o777, 0o600)
        self.assertEqual(Path(str(archive) + ".sha256").stat().st_mode & 0o777, 0o600)
        self.assertEqual((data / "appstate" / "LOCK").stat().st_mode & 0o777, 0o600)

        restored = self.root / "restored"
        code, plan = self.restore(archive, restored, self.root / "restored.json")
        self.assertEqual(code, 0, plan)
        self.assertIsNone(plan["rolled_back_from"])
        for name, payload in (
            ("amg.db", b"current"),
            ("apps/inbox.json", b'{"receiver":"token"}'),
            ("jetstream/stream.json", b"seq=1"),
        ):
            self.assertEqual((restored / name).read_bytes(), payload)
        self.assertEqual((restored / "amg.db").stat().st_mode & 0o777, 0o600)
        self.assertEqual((restored / "vault.key").stat().st_mode & 0o777, 0o600)
        self.assertEqual((restored / "vault.key").read_text(), "vault-secret")
        provider = restored / "plugins" / "demo" / "provider"
        self.assertEqual(provider.stat().st_mode & 0o777, 0o700)
        self.assertTrue(os.access(provider, os.X_OK))
        self.assertEqual((self.root / "restored.json").read_text(), '{"mode":"local"}')
        self.assertEqual((self.root / "restored.json").stat().st_mode & 0o777, 0o600)
        self.assertTrue((restored / "appstate" / "LOCK").is_file())

    def test_restore_keeps_one_stable_lock_inode_across_the_swap(self):
        data = make_data(self.root / "data")
        archive = self.root / "backup.tar.gz"
        self.assertEqual(self.backup(data, archive)[0], 0)
        lock = data / "appstate" / "LOCK"
        inode = lock.stat().st_ino
        code, plan = self.restore(archive, data)
        self.assertEqual(code, 0, plan)
        self.assertIsNotNone(plan["rolled_back_from"])
        self.assertEqual(lock.stat().st_ino, inode)

    def test_running_instance_with_explicit_data_dir_is_refused(self):
        data = make_data(self.root / "data")
        proc = start_fake_serve(self.root, ["--data-dir", str(data)])
        self.addCleanup(stop_process, proc)
        code, report = self.backup(data, self.root / "backup.tar.gz")
        self.assertEqual(code, 1, report)
        self.assertIn("owns this data dir", report["error"])
        self.assertIn(str(proc.pid), report["error"])

    def test_running_instance_with_default_data_dir_is_refused(self):
        work = self.root / "work"
        data = make_data(work / ".amg" / "data")
        proc = start_fake_serve(work, [])
        self.addCleanup(stop_process, proc)
        code, report = self.backup(data, self.root / "backup.tar.gz")
        self.assertEqual(code, 1, report)
        self.assertIn("owns this data dir", report["error"])

    def test_held_instance_lock_is_refused_without_any_ps_match(self):
        data = make_data(self.root / "data")
        (data / "appstate").mkdir(mode=0o700)
        fd = os.open(data / "appstate" / "LOCK", os.O_RDWR | os.O_CREAT, 0o600)
        self.addCleanup(os.close, fd)
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        code, report = self.backup(data, self.root / "backup.tar.gz")
        self.assertEqual(code, 1, report)
        self.assertIn("held by a running instance", report["error"])

    def test_symlinked_sources_are_refused(self):
        data = make_data(self.root / "data")
        (self.root / "data-link").symlink_to(data)
        code, report = self.backup(self.root / "data-link", self.root / "b.tar.gz")
        self.assertEqual(code, 1, report)
        self.assertIn("symlink", report["error"])
        config = self.root / "amg.json"
        config.write_text("{}")
        (self.root / "config-link").symlink_to(config)
        code, report = self.backup(data, self.root / "b.tar.gz", self.root / "config-link")
        self.assertEqual(code, 1, report)
        self.assertIn("symlink", report["error"])

    def test_restore_without_config_refuses_before_touching_the_target(self):
        data = make_data(self.root / "data")
        archive = self.root / "backup.tar.gz"
        self.assertEqual(self.backup(data, archive)[0], 0)
        target = make_data(self.root / "target", marker=b"live")
        code, report = self.restore(archive, target, self.root / "amg.json")
        self.assertEqual(code, 1, report)
        self.assertIn("no config file", report["error"])
        self.assertEqual((target / "amg.db").read_bytes(), b"live")

    def test_config_destination_problem_leaves_the_target_untouched(self):
        data = make_data(self.root / "data")
        config = self.root / "amg.json"
        config.write_text('{"mode":"local"}')
        archive = self.root / "backup.tar.gz"
        self.assertEqual(self.backup(data, archive, config)[0], 0)
        target = make_data(self.root / "target", marker=b"live")
        destination = self.root / "config-dir"
        destination.mkdir()
        code, report = self.restore(archive, target, destination)
        self.assertEqual(code, 1, report)
        self.assertIn("not a replaceable file", report["error"])
        self.assertEqual((target / "amg.db").read_bytes(), b"live")
        self.assertFalse(list(self.root.glob("target.pre-restore-*")))

    def test_config_failure_after_the_swap_rolls_the_data_back(self):
        data = make_data(self.root / "data")
        config = self.root / "amg.json"
        config.write_text('{"mode":"local"}')
        archive = self.root / "backup.tar.gz"
        self.assertEqual(self.backup(data, archive, config)[0], 0)
        target = make_data(self.root / "target", marker=b"live")
        manifest, _ = amg_ops.verify_archive(archive)
        destination = self.root / "restored.json"
        real_replace = os.replace

        def failing_replace(source, path, *args, **kwargs):
            if os.fspath(path) == os.fspath(destination):
                raise OSError("injected config install fault")
            return real_replace(source, path, *args, **kwargs)

        with mock.patch("os.replace", failing_replace):
            with self.assertRaises(OSError):
                amg_ops.apply_restore(archive, target, str(destination), manifest)
        self.assertEqual((target / "amg.db").read_bytes(), b"live")
        self.assertEqual((target / "apps" / "inbox.json").read_text(), '{"receiver":"token"}')
        self.assertFalse(destination.exists())
        self.assertFalse(list(self.root.glob("target.pre-restore-*")))

    def test_partial_archive_is_private_from_the_moment_it_exists(self):
        data = make_data(self.root / "data")
        files, total = amg_ops.inventory(data)
        manifest = amg_ops.build_manifest(data, None, files, total)
        archive = self.root / "backup.tar.gz"
        with mock.patch("os.replace", side_effect=OSError("injected")):
            with self.assertRaises(OSError):
                amg_ops.create_archive(archive, data, None, manifest)
        partial = Path(str(archive) + ".partial")
        self.assertTrue(partial.is_file())
        self.assertEqual(partial.stat().st_mode & 0o777, 0o600)
        self.assertFalse(archive.exists())

    def test_unrecoverable_failure_reports_the_preserved_tree(self):
        data = make_data(self.root / "data")
        config = self.root / "amg.json"
        config.write_text('{"mode":"local"}')
        archive = self.root / "backup.tar.gz"
        self.assertEqual(self.backup(data, archive, config)[0], 0)
        target = make_data(self.root / "target", marker=b"live")
        destination = self.root / "restored.json"
        real_replace = os.replace

        def failing_replace(source, path, *args, **kwargs):
            if os.fspath(path) == os.fspath(destination):
                raise OSError("injected config install fault")
            return real_replace(source, path, *args, **kwargs)

        with mock.patch("os.replace", failing_replace), mock.patch.object(
                amg_ops, "rollback_restore", side_effect=OSError("injected rollback fault")):
            code, report = self.restore(archive, target, destination)
        self.assertEqual(code, 1, report)
        recovery = Path(report["recovery"])
        self.assertTrue(recovery.is_dir())
        self.assertEqual((recovery / "amg.db").read_bytes(), b"live")


class MaliciousArchiveTest(TempDirTest):
    def verify(self, manifest, members):
        archive = self.root / "archive.tar.gz"
        write_tar(archive, manifest, members)
        with self.assertRaises(RuntimeError):
            amg_ops.verify_archive(archive, skip_checksum=True)

    def test_symlink_member_escaping_the_final_data_root_is_rejected(self):
        self.verify(
            manifest_for({"amg.db": b""}),
            [link_member("amg.db", tarfile.SYMTYPE, "../payload")])

    def test_hardlink_member_is_rejected(self):
        self.verify(
            manifest_for({"amg.db": b"x"}),
            [data_member("amg.db", b"x"),
             link_member("alias", tarfile.LNKTYPE, "data/amg.db")])

    def test_absolute_member_name_is_rejected(self):
        info = tarfile.TarInfo("/etc/passwd")
        info.size = 1
        self.verify(manifest_for({"amg.db": b"x"}), [(info, b"x")])

    def test_traversal_member_name_is_rejected(self):
        info = tarfile.TarInfo("data/../escape")
        info.size = 1
        self.verify(manifest_for({"amg.db": b"x"}), [(info, b"x")])

    def test_unexpected_top_level_member_is_rejected(self):
        info = tarfile.TarInfo("payload")
        info.size = 1
        self.verify(manifest_for({"amg.db": b"x"}),
                    [data_member("amg.db", b"x"), (info, b"x")])

    def test_incomplete_manifest_is_rejected(self):
        directory = tarfile.TarInfo("data")
        directory.type = tarfile.DIRTYPE
        self.verify(manifest_for({"amg.db": b"x"}), [(directory, None)])

    def test_empty_file_list_is_rejected(self):
        self.verify(manifest_for({}), [])

    def test_config_name_outside_the_archive_is_rejected(self):
        outside = self.root / "outside.json"
        outside.write_text("{}")
        config = {"name": "../outside.json", "size": 2, "sha256": "0" * 64}
        self.verify(
            manifest_for({"amg.db": b"x"}, config),
            [data_member("amg.db", b"x"),
             (self._member("config/outside.json", b"{}"), b"{}")])

    def test_config_hash_mismatch_is_rejected(self):
        config = {"name": "amg.json", "size": 2, "sha256": "0" * 64}
        self.verify(
            manifest_for({"amg.db": b"x"}, config),
            [data_member("amg.db", b"x"),
             (self._member("config/amg.json", b"{}"), b"{}")])

    def test_unlisted_config_member_is_rejected(self):
        self.verify(manifest_for({"amg.db": b"x"}),
                    [data_member("amg.db", b"x"),
                     (self._member("config/amg.json", b"{}"), b"{}")])

    def test_restore_refuses_a_linked_archive_before_touching_the_target(self):
        data = make_data(self.root / "target", marker=b"live")
        archive = self.root / "archive.tar.gz"
        write_tar(archive, manifest_for({"amg.db": b""}),
                  [link_member("amg.db", tarfile.SYMTYPE, "../payload")])
        code, report = run(["restore", "--archive", str(archive),
                            "--data-dir", str(data), "--apply", "--skip-checksum"])
        self.assertEqual(code, 1, report)
        self.assertIn("link", report["error"])
        self.assertEqual((data / "amg.db").read_bytes(), b"live")

    @staticmethod
    def _member(name, payload):
        info = tarfile.TarInfo(name)
        info.size = len(payload)
        info.mode = 0o600
        return info


class HelloProtocolTest(unittest.TestCase):
    def serve(self, payload):
        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):  # noqa: N802 - http.server API
                body = json.dumps(payload).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *_):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = __import__("threading").Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return f"http://127.0.0.1:{server.server_port}"

    def hello(self, payload):
        return run(["hello", "--url", self.serve(payload)])

    def test_supported_protocol_passes(self):
        code, report = self.hello({
            "name": "amg", "protocol": "1", "mode": "local",
            "trusted_network": "loopback", "version": "dev"})
        self.assertEqual(code, 0, report)
        self.assertEqual(report["warnings"], [])

    def test_other_protocol_fails_and_warns(self):
        code, report = self.hello({"name": "amg", "protocol": "999", "mode": "local"})
        self.assertEqual(code, 1, report)
        self.assertTrue(any("999" in warning for warning in report["warnings"]))

    def test_missing_protocol_fails(self):
        code, report = self.hello({"name": "amg", "mode": "local"})
        self.assertEqual(code, 1, report)
        self.assertTrue(any("no protocol" in warning for warning in report["warnings"]))


if __name__ == "__main__":
    unittest.main()
