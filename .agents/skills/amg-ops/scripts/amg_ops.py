#!/usr/bin/env python3
"""Read-only AMG probes plus whole-group cold backup and manual restore.

This helper is deliberately one-shot and stdlib-only. It never starts a daemon,
never adds a scheduled monitor, and never calls a gateway API to mutate state
except the temp-instance checks in `smoke`. Backup and restore are dry runs
unless `--apply` is passed.

The gateway has no `amg backup` subcommand and this helper does not pretend it
does: it operates on the real `--data-dir` tree, the real `--config` file and the
real plugin state file, after the owned `amg serve` process has stopped.

Credential rule: `apps/inbox.json` carries receiver tokens and must be archived
for a faithful restore, but its contents are never printed, logged or copied to
stdout. The archive itself is written 0600.
"""
import argparse
import hashlib
import io
import json
import os
import re
import shlex
import secrets
import shutil
import signal
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

EXIT_OK = 0
EXIT_FAIL = 1
EXIT_DEPENDENCY = 3
EXIT_USAGE = 64

BACKUP_SCHEMA = "amg.ops.backup.v1"
HEALTH_SCHEMA = "amg.ops.health.v1"
HELLO_SCHEMA = "amg.ops.hello.v1"
SMOKE_SCHEMA = "amg.ops.smoke.v1"
DOCTOR_SCHEMA = "amg.doctor.v1"
STATUS_SCHEMA = "amg.status.v1"

REPO = Path(__file__).resolve().parents[4]
DEFAULT_BINARY = REPO / "bin" / "amg"
DEFAULT_WEB = REPO / "web"
LISTEN_LINE = re.compile(r"AMG listening (http://127\.0\.0\.1:\d+)")


def now():
    return datetime.now(timezone.utc)


def stamp():
    return now().strftime("%Y%m%dT%H%M%SZ")


def iso(value):
    return value.strftime("%Y-%m-%dT%H:%M:%SZ")


def emit(value):
    print(json.dumps(value, ensure_ascii=False, indent=2))


def fail(message, code=EXIT_FAIL):
    print(json.dumps({"ok": False, "error": message}, ensure_ascii=False, indent=2))
    return code


def sha256_file(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def redact(secret):
    """Describe a credential without revealing it."""
    if not secret:
        return None
    digest = hashlib.sha256(secret.encode()).hexdigest()
    return {"sha256_prefix": digest[:12], "length": len(secret)}


def http_json(base, path, method="GET", body=None, headers=None, timeout=5.0):
    url = base.rstrip("/") + path
    payload = None
    request_headers = {"Accept": "application/json"}
    if body is not None:
        payload = json.dumps(body).encode()
        request_headers["Content-Type"] = "application/json"
    if headers:
        request_headers.update(headers)
    request = urllib.request.Request(url, data=payload, method=method, headers=request_headers)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            raw = response.read()
            status = response.status
    except urllib.error.HTTPError as error:
        raw = error.read()
        status = error.code
    except (urllib.error.URLError, OSError) as error:
        raise RuntimeError(f"{method} {url} failed: {error}") from error
    text = raw.decode("utf-8", "replace")
    try:
        value = json.loads(text)
    except ValueError:
        value = text
    return status, value


def is_loopback_url(raw):
    from urllib.parse import urlparse
    import ipaddress

    parsed = urlparse(raw)
    host = (parsed.hostname or "").strip().lower()
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def process_command(pid):
    result = subprocess.run(
        ["ps", "-p", str(pid), "-o", "command="], capture_output=True, text=True)
    if result.returncode != 0:
        return None
    text = result.stdout.strip()
    return text or None


def process_alive(pid):
    result = subprocess.run(
        ["ps", "-p", str(pid), "-o", "stat="], capture_output=True, text=True)
    if result.returncode != 0:
        return False
    state = result.stdout.strip()
    return bool(state) and not state.startswith("Z")


def split_command(text):
    try:
        return shlex.split(text)
    except ValueError:
        return text.split()


def is_serve_argv(argv):
    if len(argv) < 2 or "serve" not in argv[1:]:
        return False
    executable = os.path.basename(argv[0])
    return executable == "amg" or executable.startswith("amg")


def argv_data_dir(argv):
    for index, token in enumerate(argv):
        if token == "--data-dir" and index + 1 < len(argv):
            return os.path.realpath(argv[index + 1])
        if token.startswith("--data-dir="):
            return os.path.realpath(token.split("=", 1)[1])
    return None


def serve_pids_for(data_dir):
    """Find `amg serve` processes whose --data-dir resolves to this tree."""
    target = os.path.realpath(data_dir)
    result = subprocess.run(
        ["ps", "-axo", "pid=,command="], capture_output=True, text=True)
    pids = []
    for line in result.stdout.splitlines():
        line = line.strip()
        if not line:
            continue
        fields = line.split(maxsplit=1)
        if len(fields) != 2 or not fields[0].isdigit():
            continue
        pid = int(fields[0])
        argv = split_command(fields[1])
        if is_serve_argv(argv) and argv_data_dir(argv) == target:
            pids.append(pid)
    return sorted(pids)


def verify_owned(pid, data_dir):
    command = process_command(pid)
    if not command:
        raise RuntimeError(f"PID {pid} is not running")
    argv = split_command(command)
    if not is_serve_argv(argv):
        raise RuntimeError(f"PID {pid} is not an 'amg serve' process")
    if argv_data_dir(argv) != os.path.realpath(data_dir):
        raise RuntimeError(
            f"PID {pid} was not started with --data-dir {data_dir}; refusing to stop it")


def stop_owned(pid, data_dir, timeout):
    verify_owned(pid, data_dir)
    try:
        os.kill(pid, signal.SIGTERM)
    except PermissionError as error:
        raise RuntimeError(f"cannot signal PID {pid}: {error}") from error
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if not process_alive(pid):
            return
        time.sleep(0.1)
    raise RuntimeError(
        f"PID {pid} did not exit within {timeout}s; stop it manually instead of force-killing it")


def require_stopped(data_dir, pid, stop_timeout, apply_changes):
    """Stop the owned PID (apply only) or prove nothing else owns this data dir."""
    if pid is not None:
        if process_alive(pid):
            verify_owned(pid, data_dir)
            if apply_changes:
                stop_owned(pid, data_dir, stop_timeout)
        # A stale PID is not an authority to touch anything else; the scan below
        # still proves whether some other process owns this data dir.
    running = serve_pids_for(data_dir)
    if running:
        if pid is None:
            raise RuntimeError(
                "an 'amg serve' process still owns this data dir (pids: "
                + ", ".join(str(item) for item in running)
                + "); pass --pid <pid> to stop the process you own, or stop it first")
        raise RuntimeError("data dir is still in use by pids: " + ", ".join(str(item) for item in running))


def owner_facts(path):
    stat = Path(path).stat()
    current = os.geteuid() if hasattr(os, "geteuid") else None
    return {"uid": stat.st_uid, "current_uid": current, "matches": current is None or stat.st_uid == current}


def guard_owner(path, allow_foreign):
    """Keep a user-owned instance inside its own permission boundary."""
    facts = owner_facts(path)
    if facts["matches"] or allow_foreign:
        return facts
    raise RuntimeError(
        f"{path} is owned by uid {facts['uid']}, not the current user ({facts['current_uid']}); "
        "run as that user, or pass --allow-foreign only for a service-owned instance")


def inventory(root):
    items = []
    total = 0
    for directory, _, filenames in os.walk(root):
        for name in sorted(filenames):
            path = Path(directory) / name
            try:
                stat = path.stat()
            except OSError as error:
                raise RuntimeError(f"cannot stat {path}: {error}") from error
            relative = path.relative_to(root).as_posix()
            items.append({
                "path": relative,
                "size": stat.st_size,
                "mode": oct(stat.st_mode & 0o777),
            })
            total += stat.st_size
    items.sort(key=lambda entry: entry["path"])
    return items, total


def plugin_state(data_dir):
    path = Path(data_dir) / "plugins.json"
    state = {"file": "plugins.json", "present": path.is_file(), "installed_paths": []}
    if not path.is_file():
        return state
    try:
        value = json.loads(path.read_text())
    except (OSError, ValueError) as error:
        state["error"] = f"cannot read plugin state: {error}"
        return state
    paths = value.get("installed_paths") or []
    state["installed_paths"] = [
        {"path": item, "exists": os.path.exists(item)} for item in paths
    ]
    return state


SECRET_DATA_FILES = ("vault.key", "management.key", "apps/inbox.json")


def secret_files(data_dir):
    """Name secret-bearing files without reading or copying their contents."""
    return [name for name in SECRET_DATA_FILES if (Path(data_dir) / name).is_file()]


def build_manifest(data_dir, config, files, total):
    manifest = {
        "schema": BACKUP_SCHEMA,
        "created_at": iso(now()),
        "data_dir": os.path.realpath(data_dir),
        "total_bytes": total,
        "file_count": len(files),
        "files": files,
        "plugins": plugin_state(data_dir),
        "archive_is_secret": True,
        "secret_files": secret_files(data_dir),
    }
    if config:
        config_path = Path(config)
        manifest["config"] = {
            "name": config_path.name,
            "size": config_path.stat().st_size,
            "mode": oct(config_path.stat().st_mode & 0o777),
            "sha256": sha256_file(config_path),
        }
        manifest["config_file"] = "config/" + config_path.name
    else:
        manifest["config"] = None
    return manifest


def create_archive(archive, data_dir, config, manifest):
    archive = Path(archive)
    archive.parent.mkdir(parents=True, exist_ok=True)
    partial = archive.with_name(archive.name + ".partial")
    if partial.exists():
        partial.unlink()
    with tarfile.open(partial, "w:gz", format=tarfile.PAX_FORMAT) as tar:
        tar.add(data_dir, arcname="data", recursive=True)
        if config:
            tar.add(config, arcname="config/" + Path(config).name)
        payload = json.dumps(manifest, ensure_ascii=False, indent=2).encode()
        info = tarfile.TarInfo("manifest.json")
        info.size = len(payload)
        info.mode = 0o600
        info.mtime = int(time.time())
        tar.addfile(info, io.BytesIO(payload))
    with open(partial, "rb") as handle:
        os.fsync(handle.fileno())
    os.replace(partial, archive)
    os.chmod(archive, 0o600)
    digest = sha256_file(archive)
    sidecar = archive.with_name(archive.name + ".sha256")
    sidecar_partial = sidecar.with_name(sidecar.name + ".partial")
    sidecar_partial.write_text(f"{digest}  {archive.name}\n")
    os.chmod(sidecar_partial, 0o600)
    os.replace(sidecar_partial, sidecar)
    return digest


def verify_archive(archive, skip_checksum=False):
    archive = Path(archive)
    if not archive.is_file():
        raise RuntimeError(f"archive not found: {archive}")
    sidecar = archive.with_name(archive.name + ".sha256")
    if sidecar.is_file():
        expected = sidecar.read_text().split()[0]
        actual = sha256_file(archive)
        if expected != actual:
            raise RuntimeError("archive checksum does not match its .sha256 sidecar")
    elif not skip_checksum:
        raise RuntimeError(
            "archive has no .sha256 sidecar; pass --skip-checksum only after verifying it yourself")
    with tarfile.open(archive, "r:gz") as tar:
        names = tar.getnames()
        if not any(name == "data" or name.startswith("data/") for name in names):
            raise RuntimeError("archive does not contain a data/ tree")
        try:
            manifest_file = tar.extractfile("manifest.json")
            manifest = json.loads(manifest_file.read()) if manifest_file else None
        except KeyError:
            raise RuntimeError("archive has no manifest.json")
        except ValueError as error:
            raise RuntimeError(f"archive manifest is not valid JSON: {error}") from error
    if not manifest or manifest.get("schema") != BACKUP_SCHEMA:
        raise RuntimeError("archive manifest is not an amg.ops backup manifest")
    return manifest, names


def set_permissions(root):
    for directory, _, filenames in os.walk(root):
        os.chmod(directory, 0o700)
        for name in filenames:
            os.chmod(Path(directory) / name, 0o600)


def apply_restore(archive, data_dir, config_out, manifest):
    target = Path(data_dir)
    parent = target.parent
    parent.mkdir(parents=True, exist_ok=True)
    temp = Path(tempfile.mkdtemp(prefix=".amg-ops-restore-", dir=str(parent)))
    try:
        with tarfile.open(archive, "r:gz") as tar:
            tar.extractall(temp, filter="data")
        extracted = temp / "data"
        if not extracted.is_dir():
            raise RuntimeError("archive did not extract a data/ directory")
        set_permissions(extracted)
        rollback = None
        if target.exists():
            rollback = target.with_name(target.name + ".pre-restore-" + stamp())
            os.replace(target, rollback)
        try:
            os.replace(extracted, target)
        except OSError:
            if rollback is not None and not target.exists():
                os.replace(rollback, target)
            raise
        if config_out:
            if not manifest.get("config"):
                raise RuntimeError("archive has no config file to restore")
            source = temp / "config" / manifest["config"]["name"]
            if not source.is_file():
                raise RuntimeError("archive manifest names a config file that is missing")
            destination = Path(config_out)
            destination.parent.mkdir(parents=True, exist_ok=True)
            partial = destination.with_name(destination.name + ".partial")
            shutil.copyfile(source, partial)
            os.chmod(partial, 0o600)
            os.replace(partial, destination)
        return {"rolled_back_from": str(rollback) if rollback else None}
    finally:
        shutil.rmtree(temp, ignore_errors=True)


def cmd_health(args):
    try:
        status, body = http_json(args.url, "/health", timeout=args.timeout)
    except RuntimeError as error:
        return fail(str(error))
    ok = status == 200 and isinstance(body, dict) and body.get("ok") is True
    emit({"schema": HEALTH_SCHEMA, "url": args.url, "ok": ok, "status": status, "response": body})
    return EXIT_OK if ok else EXIT_FAIL


def cmd_hello(args):
    try:
        status, body = http_json(args.url, "/api/v1/hello", timeout=args.timeout)
    except RuntimeError as error:
        return fail(str(error))
    if status != 200 or not isinstance(body, dict):
        return fail(f"hello returned HTTP {status}")
    warnings = []
    if body.get("name") != "amg":
        warnings.append(f"hello identifies as {body.get('name')!r}, not an AMG gateway")
    if not body.get("protocol"):
        warnings.append("hello carries no protocol value")
    mode = body.get("mode")
    loopback = is_loopback_url(args.url)
    if mode == "hub" and loopback:
        warnings.append(
            "gateway reports hub mode on a loopback URL; remote hosts cannot reach this listener")
    if not loopback and str(body.get("trusted_network") or "").startswith("WARNING"):
        warnings.append(
            "gateway is listening on a non-loopback interface without authentication; keep it on a trusted private network")
    emit({
        "schema": HELLO_SCHEMA,
        "url": args.url,
        "loopback": loopback,
        "mode": mode,
        "protocol": body.get("protocol"),
        "version": body.get("version"),
        "trusted_network": body.get("trusted_network"),
        "response": body,
        "warnings": warnings,
    })
    return EXIT_OK if body.get("name") == "amg" and body.get("protocol") else EXIT_FAIL


def run_gateway_command(binary, argv, timeout):
    try:
        return subprocess.run(
            [binary] + argv, capture_output=True, text=True, timeout=timeout + 10)
    except FileNotFoundError:
        raise RuntimeError(f"gateway binary not found: {binary}")
    except subprocess.TimeoutExpired as error:
        raise RuntimeError(f"'{binary} {argv[0]}' did not finish: {error}") from error


def supports_command(binary, name):
    """Read the binary's own help; a command it does not advertise is a dependency."""
    try:
        result = subprocess.run(
            [str(binary), "help"], capture_output=True, text=True, timeout=15)
    except (FileNotFoundError, subprocess.TimeoutExpired):
        return False
    text = (result.stdout or "") + "\n" + (result.stderr or "")
    return re.search(rf"(^|[\s,]){re.escape(name)}([\s,]|$)", text, re.MULTILINE) is not None


def dependency_result(command, stderr):
    detail = stderr.strip().splitlines()[-1] if stderr.strip() else "command is not available"
    emit({
        "available": False,
        "dependency": "FAC-24 (amg doctor / amg status)",
        "command": command,
        "detail": detail,
    })
    return EXIT_DEPENDENCY


def cmd_doctor(args):
    if not supports_command(args.binary, "doctor"):
        return dependency_result(
            "amg doctor", "this gateway binary does not advertise 'doctor'; it lands with FAC-24")
    argv = ["doctor", "--json", "--url", args.url]
    if args.session:
        argv += ["--session", args.session]
    if args.harness:
        argv += ["--harness", args.harness]
    if args.config:
        argv += ["--config", args.config]
    if args.data_dir:
        argv += ["--data-dir", args.data_dir]
    if args.token_file:
        argv += ["--token-file", args.token_file]
    try:
        result = run_gateway_command(args.binary, argv, args.timeout)
    except RuntimeError as error:
        return fail(str(error))
    raw = result.stdout.strip()
    try:
        report = json.loads(raw)
    except ValueError:
        report = None
    if isinstance(report, dict) and report.get("schema") == DOCTOR_SCHEMA:
        sys.stdout.write(raw + "\n")
        return result.returncode
    if result.returncode != 0 and (
            "unknown command" in result.stderr or "flag provided but not defined" in result.stderr):
        return dependency_result("amg doctor", result.stderr)
    return fail(result.stderr.strip() or "doctor produced no amg.doctor.v1 report",
                result.returncode or EXIT_FAIL)


def cmd_status(args):
    if not supports_command(args.binary, "status"):
        return dependency_result(
            "amg status", "this gateway binary does not advertise 'status'; it lands with FAC-24")
    argv = ["status", "--json", "--url", args.url]
    if args.session:
        argv += ["--session", args.session]
    if args.token_file:
        argv += ["--token-file", args.token_file]
    try:
        result = run_gateway_command(args.binary, argv, args.timeout)
    except RuntimeError as error:
        return fail(str(error))
    raw = result.stdout.strip()
    try:
        report = json.loads(raw)
    except ValueError:
        report = None
    if isinstance(report, dict) and report.get("schema") == STATUS_SCHEMA:
        sys.stdout.write(raw + "\n")
        return result.returncode
    if result.returncode != 0 and (
            "unknown command" in result.stderr or "flag provided but not defined" in result.stderr):
        return dependency_result("amg status", result.stderr)
    return fail(result.stderr.strip() or "status produced no amg.status.v1 report",
                result.returncode or EXIT_FAIL)


def cmd_backup(args):
    data_dir = Path(args.data_dir)
    if not data_dir.is_dir():
        return fail(f"data dir is not a directory: {data_dir}")
    archive = Path(args.archive)
    config = Path(args.config) if args.config else None
    if config is not None and not config.is_file():
        return fail(f"config file not found: {config}")
    files, total = inventory(data_dir)
    manifest = build_manifest(data_dir, config, files, total)
    running = serve_pids_for(data_dir)
    owner = owner_facts(data_dir)
    plan = {
        "schema": BACKUP_SCHEMA,
        "dry_run": not args.apply,
        "data_dir": str(data_dir.resolve()),
        "config": str(config.resolve()) if config else None,
        "archive": str(archive.resolve()),
        "file_count": len(files),
        "total_bytes": total,
        "plugin_state_present": manifest["plugins"]["present"],
        "secret_files": manifest["secret_files"],
        "archive_is_secret": True,
        "owner": owner,
        "running_pids": running,
    }
    if not args.apply:
        emit(plan)
        return EXIT_OK
    try:
        guard_owner(data_dir, args.allow_foreign)
        require_stopped(data_dir, args.pid, args.stop_timeout, apply_changes=True)
        # Re-read the inventory after the server stopped: WAL/checkpoint files are
        # only stable once the process has exited.
        files, total = inventory(data_dir)
        manifest = build_manifest(data_dir, config, files, total)
        digest = create_archive(archive, data_dir, config, manifest)
        verify_archive(archive)
    except (RuntimeError, OSError) as error:
        return fail(str(error))
    plan.update({
        "dry_run": False,
        "file_count": len(files),
        "total_bytes": total,
        "sha256": digest,
        "archive_mode": oct(archive.stat().st_mode & 0o777),
        "sidecar": str(archive.resolve()) + ".sha256",
    })
    emit(plan)
    return EXIT_OK


def cmd_restore(args):
    archive = Path(args.archive)
    try:
        manifest, names = verify_archive(archive, args.skip_checksum)
    except RuntimeError as error:
        return fail(str(error))
    target = Path(args.data_dir)
    running = serve_pids_for(target) if target.exists() else []
    plan = {
        "schema": BACKUP_SCHEMA,
        "dry_run": not args.apply,
        "archive": str(archive.resolve()),
        "created_at": manifest.get("created_at"),
        "data_dir": str(target.resolve()),
        "exists": target.exists(),
        "members": len(names),
        "config_in_archive": bool(manifest.get("config")),
        "config_out": str(Path(args.config_out).resolve()) if args.config_out else None,
        "secret_files": manifest.get("secret_files", []),
        "archive_is_secret": manifest.get("archive_is_secret", True),
        "running_pids": running,
        "note": "restore does not start the gateway and never republishes stored events",
    }
    if not args.apply:
        emit(plan)
        return EXIT_OK
    try:
        if target.exists():
            guard_owner(target, args.allow_foreign)
        require_stopped(target, args.pid, args.stop_timeout, apply_changes=True)
        result = apply_restore(archive, target, args.config_out, manifest)
    except (RuntimeError, OSError) as error:
        return fail(str(error))
    plan.update({"dry_run": False, "rolled_back_from": result["rolled_back_from"]})
    emit(plan)
    return EXIT_OK


def start_gateway(binary, data_dir, web_dir, log_path):
    args = [str(binary), "serve", "--data-dir", str(data_dir),
            "--listen", "127.0.0.1:0", "--web-dir", str(web_dir)]
    log = open(log_path, "w")
    child = subprocess.Popen(args, cwd=str(REPO), stdout=log, stderr=log, start_new_session=True)
    try:
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if child.poll() is not None:
                raise RuntimeError(f"gateway exited {child.returncode}; inspect {log_path}")
            text = Path(log_path).read_text(errors="replace")
            match = LISTEN_LINE.search(text)
            if match:
                url = match.group(1)
                status, body = http_json(url, "/health", timeout=5)
                if status == 200 and isinstance(body, dict) and body.get("ok") is True:
                    return child, url, log
            time.sleep(0.1)
        raise RuntimeError(f"gateway did not announce a loopback URL within 30s; inspect {log_path}")
    except BaseException:
        terminate(child)
        log.close()
        raise


def terminate(child):
    if child.poll() is not None:
        return
    try:
        os.kill(child.pid, signal.SIGTERM)
    except ProcessLookupError:
        return
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        if child.poll() is not None:
            return
        time.sleep(0.1)
    raise RuntimeError(f"gateway PID {child.pid} did not stop within 15s")


def tool_call(base, session, name, body, token=None, timeout=10):
    headers = {"X-AMG-Session-ID": session}
    if token:
        headers["Authorization"] = "Bearer " + token
    return http_json(base, "/api/v1/tools/" + name, method="POST",
                     body=body, headers=headers, timeout=timeout)


def cmd_smoke(args):
    binary = Path(args.binary).resolve()
    if not binary.is_file():
        return fail(f"gateway binary not found: {binary}; run 'make build' first")
    evidence = Path(args.evidence_dir).resolve() if args.evidence_dir else (
        REPO / ".amg" / "logs" / "amg-ops" / stamp())
    evidence.mkdir(parents=True, exist_ok=True)
    scratch = Path(tempfile.mkdtemp(prefix="amg-ops-smoke-"))
    report = {
        "schema": SMOKE_SCHEMA,
        "started_at": iso(now()),
        "binary": str(binary),
        "scratch": str(scratch),
        "evidence": str(evidence),
        "checks": {},
        "doctor": {},
        "status": {},
    }
    token = None
    try:
        data_a = scratch / "data"
        child, url, log = start_gateway(binary, data_a, DEFAULT_WEB, evidence / "gateway-a.log")
        try:
            health_status, health = http_json(url, "/health")
            hello_status, hello = http_json(url, "/api/v1/hello")
            report["checks"]["health_before"] = health_status == 200 and health.get("ok") is True
            report["checks"]["hello_before"] = hello_status == 200 and hello.get("name") == "amg"
            report["hello_before"] = hello

            session = "ops-smoke-session"
            http_json(url, "/api/v1/sessions", method="POST", body={
                "id": session,
                "kind": "session",
                "title": "Ops smoke session",
                "harness": "ops-smoke",
                "workspace": str(scratch),
            })
            status, created = tool_call(url, session, "amg_inbox_create", {"name": "Ops smoke inbox"})
            if status != 200 or not isinstance(created, dict) or not created.get("token"):
                raise RuntimeError(f"inbox creation failed with HTTP {status}")
            token = created["token"]
            inbox = created["inbox"]
            (scratch / "inbox.token").write_text(token)
            os.chmod(scratch / "inbox.token", 0o600)
            report["inbox"] = {"id": inbox["id"], "channel": inbox["channel"]}
            report["token"] = redact(token)


            content = "ops-smoke-before-backup"
            status, published = http_json(url, "/api/v1/events", method="POST", body={
                "app_id": "inbox",
                "type": "inbox.message",
                "channel": inbox["channel"],
                "dedup_key": "ops-smoke-event-1",
                "occurred_at": iso(now()),
                "summary": {"title": "Ops smoke", "body": content},
                "data": {
                    "format": "amg.message.v1",
                    "inbox_id": inbox["id"],
                    "message": {"title": "Ops smoke", "content": content, "data": {"k": "v"}},
                },
            })
            if status != 200:
                raise RuntimeError(
                    f"event publish failed with HTTP {status}: {json.dumps(published, ensure_ascii=False)[:400]}")

            status, retained = tool_call(url, session, "amg_app",
                                         {"app_id": "inbox", "scope": "retained"}, token=token)
            report["checks"]["token_before"] = status == 200
            report["checks"]["retained_before"] = status == 200 and content in json.dumps(retained)
            status, subscribers = http_json(url, "/api/v1/subscribers")
            before_ids = sorted(entry["id"] for entry in subscribers if entry.get("kind") == "session")
            report["subscribers_before"] = before_ids
        finally:
            terminate(child)
            log.close()

        # FAC-34 contract: a data-dir vault key must be archived as a secret,
        # restored 0600, and never printed. This base does not create the key yet,
        # so the smoke writes a synthetic sentinel after the first gateway stopped
        # and before the archive, inside its own temp dir only.
        vault_sentinel = secrets.token_hex(32)
        (data_a / "vault.key").write_text(vault_sentinel)
        os.chmod(data_a / "vault.key", 0o600)
        report["vault_contract"] = {
            "synthetic": True,
            "reason": "FAC-34 vault.key secret-handling contract; this base does not create it",
            "sha256_prefix": redact(vault_sentinel)["sha256_prefix"],
        }

        archive = evidence / "backup.tar.gz"
        backup_plan = run_backup_apply(data_a, None, archive, None)
        report["backup"] = backup_plan

        restored = scratch / "restored"
        restore_plan = run_restore_apply(archive, restored)
        report["restore"] = restore_plan

        child, url, log = start_gateway(binary, restored, DEFAULT_WEB, evidence / "gateway-b.log")
        try:
            health_status, health = http_json(url, "/health")
            hello_status, hello = http_json(url, "/api/v1/hello")
            report["checks"]["health_after"] = health_status == 200 and health.get("ok") is True
            report["checks"]["hello_after"] = hello_status == 200 and hello.get("name") == "amg"
            report["hello_after"] = hello

            status, subscribers = http_json(url, "/api/v1/subscribers")
            after_ids = sorted(entry["id"] for entry in subscribers if entry.get("kind") == "session")
            report["subscribers_after"] = after_ids
            report["checks"]["subscribers_preserved"] = after_ids == report["subscribers_before"]

            status, retained = tool_call(url, session, "amg_app",
                                         {"app_id": "inbox", "scope": "retained"}, token=token)
            report["checks"]["token_after"] = status == 200
            report["checks"]["retained_after"] = status == 200 and content in json.dumps(retained)

            vault = restored / "vault.key"
            vault_ok = vault.is_file() and vault.read_text() == vault_sentinel
            vault_ok = vault_ok and (vault.stat().st_mode & 0o777) == 0o600
            report["checks"]["vault_key_secret_roundtrip"] = vault_ok
            report["checks"]["archive_is_secret"] = backup_plan.get("archive_mode") == "0o600"
            manifest_secrets = backup_plan.get("secret_files", [])
            report["checks"]["secret_files_manifested"] = (
                "vault.key" in manifest_secrets and "apps/inbox.json" in manifest_secrets)
            report["checks"]["token_not_in_report"] = token not in json.dumps(report)
        finally:
            terminate(child)
            log.close()

        for name, schema in (("doctor", DOCTOR_SCHEMA), ("status", STATUS_SCHEMA)):
            available = supports_command(binary, name)
            probe = {"available": available}
            if available:
                result = subprocess.run(
                    [str(binary), name, "--json", "--url", "http://127.0.0.1:1"],
                    capture_output=True, text=True)
                probe["schema_present"] = schema in result.stdout
                probe["stderr"] = result.stderr.strip().splitlines()[-1:] or []
            else:
                probe["reason"] = f"binary does not advertise '{name}' (FAC-24 dependency)"
            report[name] = probe

        required = [
            "health_before", "hello_before", "token_before", "retained_before",
            "health_after", "hello_after", "subscribers_preserved", "token_after", "retained_after",
            "vault_key_secret_roundtrip", "archive_is_secret", "secret_files_manifested",
            "token_not_in_report",
        ]
        report["ok"] = all(report["checks"].get(name) for name in required)
        report["ended_at"] = iso(now())
        (evidence / "smoke.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
        emit(report)
        return EXIT_OK if report["ok"] else EXIT_FAIL
    except Exception as error:  # noqa: BLE001 - one-shot diagnostic must report, not crash
        report["ok"] = False
        report["error"] = str(error)
        report["ended_at"] = iso(now())
        try:
            (evidence / "smoke.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
        except OSError:
            pass
        emit(report)
        return EXIT_FAIL
    finally:
        if not args.keep:
            shutil.rmtree(scratch, ignore_errors=True)


def run_backup_apply(data_dir, config, archive, pid):
    """Reuse the real backup path from smoke without parsing its stdout."""
    require_stopped(data_dir, pid, 15, apply_changes=True)
    files, total = inventory(data_dir)
    manifest = build_manifest(data_dir, config, files, total)
    digest = create_archive(archive, data_dir, config, manifest)
    verify_archive(archive)
    return {
        "archive": str(archive),
        "sha256": digest,
        "file_count": len(files),
        "total_bytes": total,
        "archive_mode": oct(archive.stat().st_mode & 0o777),
        "secret_files": manifest["secret_files"],
    }


def run_restore_apply(archive, data_dir):
    manifest, _ = verify_archive(archive)
    require_stopped(data_dir, None, 15, apply_changes=True)
    result = apply_restore(archive, data_dir, None, manifest)
    return {"data_dir": str(data_dir), "rolled_back_from": result["rolled_back_from"]}


def build_parser():
    parser = argparse.ArgumentParser(
        description="AMG read-only probes, whole-group cold backup and manual restore")
    sub = parser.add_subparsers(dest="command", required=True)

    health = sub.add_parser("health", help="GET /health on a running gateway")
    health.add_argument("--url", required=True)
    health.add_argument("--timeout", type=float, default=5.0)
    health.set_defaults(func=cmd_health)

    hello = sub.add_parser("hello", help="GET /api/v1/hello and describe the network boundary")
    hello.add_argument("--url", required=True)
    hello.add_argument("--timeout", type=float, default=5.0)
    hello.set_defaults(func=cmd_hello)

    status = sub.add_parser("status", help="delegate to 'amg status --json' (FAC-24)")
    status.add_argument("--url", default="http://127.0.0.1:17890")
    status.add_argument("--session")
    status.add_argument("--token-file")
    status.add_argument("--binary", default=str(DEFAULT_BINARY))
    status.add_argument("--timeout", type=float, default=5.0)
    status.set_defaults(func=cmd_status)

    doctor = sub.add_parser("doctor", help="delegate to 'amg doctor --json' (FAC-24)")
    doctor.add_argument("--url", default="http://127.0.0.1:17890")
    doctor.add_argument("--session")
    doctor.add_argument("--harness")
    doctor.add_argument("--config")
    doctor.add_argument("--data-dir")
    doctor.add_argument("--token-file")
    doctor.add_argument("--binary", default=str(DEFAULT_BINARY))
    doctor.add_argument("--timeout", type=float, default=5.0)
    doctor.set_defaults(func=cmd_doctor)

    backup = sub.add_parser(
        "backup", help="dry-run by default; archive data+config+plugin state after the owned server stops")
    backup.add_argument("--data-dir", required=True)
    backup.add_argument("--config")
    backup.add_argument("--archive", required=True)
    backup.add_argument("--pid", type=int)
    backup.add_argument("--stop-timeout", type=float, default=15.0)
    backup.add_argument("--allow-foreign", action="store_true",
                        help="permit a service-owned instance when running as its service user")
    backup.add_argument("--apply", action="store_true", help="perform the backup (default is a dry run)")
    backup.set_defaults(func=cmd_backup)

    restore = sub.add_parser(
        "restore", help="dry-run by default; replace a stopped data dir from a verified archive")
    restore.add_argument("--archive", required=True)
    restore.add_argument("--data-dir", required=True)
    restore.add_argument("--config-out")
    restore.add_argument("--pid", type=int)
    restore.add_argument("--stop-timeout", type=float, default=15.0)
    restore.add_argument("--skip-checksum", action="store_true")
    restore.add_argument("--allow-foreign", action="store_true",
                         help="permit a service-owned instance when running as its service user")
    restore.add_argument("--apply", action="store_true", help="perform the restore (default is a dry run)")
    restore.set_defaults(func=cmd_restore)

    smoke = sub.add_parser(
        "smoke", help="prove probes and backup/restore on disposable loopback instances only")
    smoke.add_argument("--binary", default=str(DEFAULT_BINARY))
    smoke.add_argument("--evidence-dir")
    smoke.add_argument("--keep", action="store_true", help="keep the scratch data dirs for inspection")
    smoke.set_defaults(func=cmd_smoke)
    return parser


def main(argv):
    parser = build_parser()
    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
