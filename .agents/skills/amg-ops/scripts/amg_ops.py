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

Exclusion rule: `amg serve` and this helper share one stable lifetime lock,
`<data-dir>/appstate/LOCK`, the same file and flock the Core App engine takes.
Backup takes it for the whole archive and restore holds it while it replaces the
data dir in place, so the lock inode at the canonical path never changes owner
behind a running instance's back. A `ps` scan is a diagnostic, not the proof; a
binary old enough to hold no lock is covered by the scan alone, which cannot
exclude a process started mid-operation.
"""
import argparse
import errno
import fcntl
import hashlib
import io
import json
import os
import re
import shlex
import secrets
import shutil
import signal
import stat
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath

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

# The Core App engine's lifetime lock: `<data-dir>/appstate/LOCK`, flocked
# LOCK_EX|LOCK_NB while the engine is open. Backup and restore take the same
# file so exclusion does not depend on `ps` alone.
APPSTATE_DIR = "appstate"
LOCK_NAME = "LOCK"
# `amg serve`'s own default, resolved against that process's cwd.
SERVE_DEFAULT_DATA_DIR = ".amg/data"
SUPPORTED_HELLO_PROTOCOL = "1"
TOP_LEVEL_MEMBERS = ("data", "config", "manifest.json")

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


def fail(message, code=EXIT_FAIL, **details):
    payload = {"ok": False, "error": message}
    payload.update(details)
    print(json.dumps(payload, ensure_ascii=False, indent=2))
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


def serve_flag_value(argv, name):
    """The value of `-name`/`--name` in argv, in every form Go's flag reads it:
    `-name VALUE`, `--name VALUE`, `-name=VALUE` and `--name=VALUE`.
    The last occurrence wins, as it does for a Go string flag.
    """
    value = None
    for index, token in enumerate(argv):
        for prefix in ("--" + name, "-" + name):
            if token == prefix and index + 1 < len(argv):
                value = argv[index + 1]
            elif token.startswith(prefix + "="):
                value = token.split("=", 1)[1]
    return value


def process_cwd(pid):
    """The process's own working directory, or None when it cannot be read."""
    try:
        return os.path.realpath(os.readlink(f"/proc/{pid}/cwd"))
    except OSError:
        pass
    try:
        result = subprocess.run(
            ["lsof", "-a", "-p", str(pid), "-d", "cwd", "-Fn"],
            capture_output=True, text=True)
    except OSError:
        return None
    for line in result.stdout.splitlines():
        if line.startswith("n") and len(line) > 1:
            return os.path.realpath(line[1:])
    return None


def argv_data_dir(argv, pid=None):
    """Resolve a serve process's data dir the way that process resolves it.

    `-data-dir`/`--data-dir` (Go accepts either) wins; a relative value and the
    default `.amg/data` are resolved against the process's own cwd, not ours.
    None means the value exists but could not be resolved to a real path.
    """
    raw = serve_flag_value(argv, "data-dir") or SERVE_DEFAULT_DATA_DIR
    if os.path.isabs(raw):
        return os.path.realpath(raw)
    cwd = process_cwd(pid) if pid is not None else None
    if cwd is None:
        return None
    return os.path.realpath(os.path.join(cwd, raw))


def scan_serve_processes(data_dir):
    """Split `amg serve` processes into owners and unresolvable ones.

    An unresolvable process is never read as 'not ours'; the caller must stop it
    or resolve its data dir before trusting a cold-backup claim.
    """
    target = os.path.realpath(data_dir)
    result = subprocess.run(
        ["ps", "-axo", "pid=,command="], capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(
            "cannot scan 'amg serve' processes: "
            + (result.stderr.strip() or f"ps exited {result.returncode}"))
    owned, unresolved = [], []
    for line in result.stdout.splitlines():
        line = line.strip()
        if not line:
            continue
        fields = line.split(maxsplit=1)
        if len(fields) != 2 or not fields[0].isdigit():
            continue
        pid = int(fields[0])
        argv = split_command(fields[1])
        if not is_serve_argv(argv):
            continue
        resolved = argv_data_dir(argv, pid)
        if resolved is None:
            unresolved.append(pid)
        elif resolved == target:
            owned.append(pid)
    return sorted(owned), sorted(unresolved)


def verify_owned(pid, data_dir):
    command = process_command(pid)
    if not command:
        raise RuntimeError(f"PID {pid} is not running")
    argv = split_command(command)
    if not is_serve_argv(argv):
        raise RuntimeError(f"PID {pid} is not an 'amg serve' process")
    resolved = argv_data_dir(argv, pid)
    if resolved is None:
        raise RuntimeError(
            f"cannot resolve PID {pid}'s data dir (its cwd is unreadable); refusing to stop it")
    if resolved != os.path.realpath(data_dir):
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
    """Stop the owned PID (apply only) and refuse any remaining `amg serve` owner.

    This is the `ps` diagnostic. The exclusion proof is `InstanceLock.acquire`,
    taken for the whole archive or swap; neither one alone is claimed as enough.
    """
    if pid is not None and process_alive(pid):
        verify_owned(pid, data_dir)
        if apply_changes:
            stop_owned(pid, data_dir, stop_timeout)
    owned, unresolved = scan_serve_processes(data_dir)
    if unresolved:
        raise RuntimeError(
            "cannot prove these 'amg serve' processes are not using this data dir: their "
            "cwd is unreadable, so a relative or default --data-dir cannot be resolved "
            "(pids: " + ", ".join(str(item) for item in unresolved) + "); stop them first")
    if owned:
        if pid is None:
            raise RuntimeError(
                "an 'amg serve' process still owns this data dir (pids: "
                + ", ".join(str(item) for item in owned)
                + "); pass --pid <pid> to stop the process you own, or stop it first")
        raise RuntimeError("data dir is still in use by pids: " + ", ".join(str(item) for item in owned))


class OpsError(RuntimeError):
    """A refusal whose JSON receipt carries extra recovery facts."""

    def __init__(self, message, **details):
        super().__init__(message)
        self.details = details


class InstanceLock:
    """The Core App engine's lifetime lock: `<data-dir>/appstate/LOCK`.

    Same file, flags and flock as `storage.OpenFileEngine`, so an engine that is
    running makes `acquire` fail and this helper holds the same inode across the
    archive or swap. That stable identity is what a `ps` scan cannot provide.
    """

    def __init__(self, data_dir):
        self.data_dir = Path(data_dir)
        self.state_dir = self.data_dir / APPSTATE_DIR
        self.path = self.state_dir / LOCK_NAME
        self.fd = None

    def acquire(self):
        for path in (self.data_dir, self.state_dir):
            if path.is_symlink():
                raise OpsError(f"{path} is a symlink; refusing to lock through it")
        try:
            self.state_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
            fd = os.open(self.path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
        except OSError as error:
            raise OpsError(f"cannot open the instance lock {self.path}: {error}") from error
        os.fchmod(fd, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as error:
            os.close(fd)
            if error.errno in (errno.EWOULDBLOCK, errno.EAGAIN):
                raise OpsError(
                    f"{self.path} is held by a running instance; stop that Core App "
                    "engine before touching this data dir") from error
            raise OpsError(f"cannot lock {self.path}: {error}") from error
        self.fd = fd
        return self

    def release(self):
        if self.fd is None:
            return
        try:
            fcntl.flock(self.fd, fcntl.LOCK_UN)
        finally:
            os.close(self.fd)
            self.fd = None


def probe_instance_lock(data_dir):
    """Read-only lock state for a dry run. Never creates the lock file."""
    path = Path(data_dir) / APPSTATE_DIR / LOCK_NAME
    state = {"path": str(path), "present": path.exists(), "held": None}
    if not state["present"]:
        return state
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    except OSError:
        return state
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as error:
        state["held"] = error.errno in (errno.EWOULDBLOCK, errno.EAGAIN)
    else:
        state["held"] = False
        fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)
    return state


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
    """List regular files under root, refusing anything a restore cannot rebuild.

    Symlinks, hardlinks and special files are outside the backup contract: the
    archive is restored into a different directory, so a link either dangles or
    points somewhere that no longer means the same thing.
    """
    items = []
    total = 0
    for directory, dirnames, filenames in os.walk(root):
        for name in dirnames + filenames:
            path = Path(directory) / name
            if path.is_symlink():
                raise RuntimeError(
                    f"{path} is a symlink; the data dir must contain real files and "
                    "directories so the archive can be restored faithfully")
        for name in sorted(filenames):
            path = Path(directory) / name
            try:
                facts = path.stat()
            except OSError as error:
                raise RuntimeError(f"cannot stat {path}: {error}") from error
            if not stat.S_ISREG(facts.st_mode):
                raise RuntimeError(f"{path} is not a regular file; refusing to archive it")
            if facts.st_nlink > 1:
                raise RuntimeError(
                    f"{path} has {facts.st_nlink} hard links; the archive stores independent "
                    "files, so a hard-linked data dir cannot be restored faithfully")
            relative = path.relative_to(root).as_posix()
            items.append({
                "path": relative,
                "size": facts.st_size,
                "mode": oct(facts.st_mode & 0o777),
            })
            total += facts.st_size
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


def fsync_dir(path):
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def archive_member(info):
    """Refuse link and special members while the archive is being written."""
    if info.issym() or info.islnk():
        raise RuntimeError(f"refusing to archive link member {info.name}")
    if not (info.isdir() or info.isreg()):
        raise RuntimeError(f"refusing to archive special member {info.name}")
    return info


def write_private_file(path, write):
    """Create `path` exclusive and 0600, fill it through `write`, then fsync."""
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    os.fchmod(fd, 0o600)
    try:
        with os.fdopen(fd, "wb") as handle:
            fd = -1
            write(handle)
            handle.flush()
            os.fsync(handle.fileno())
    finally:
        if fd >= 0:
            os.close(fd)


def create_archive(archive, data_dir, config, manifest):
    archive = Path(archive)
    archive.parent.mkdir(parents=True, exist_ok=True)
    partial = archive.with_name(archive.name + ".partial")
    if partial.is_symlink() or partial.exists():
        partial.unlink()

    def write(handle):
        with tarfile.open(fileobj=handle, mode="w:gz", format=tarfile.PAX_FORMAT) as tar:
            tar.add(data_dir, arcname="data", recursive=True, filter=archive_member)
            if config:
                tar.add(config, arcname="config/" + Path(config).name, filter=archive_member)
            payload = json.dumps(manifest, ensure_ascii=False, indent=2).encode()
            info = tarfile.TarInfo("manifest.json")
            info.size = len(payload)
            info.mode = 0o600
            info.mtime = int(time.time())
            tar.addfile(info, io.BytesIO(payload))

    write_private_file(partial, write)
    os.replace(partial, archive)
    fsync_dir(archive.parent)
    digest = sha256_file(archive)
    sidecar = archive.with_name(archive.name + ".sha256")
    sidecar_partial = sidecar.with_name(sidecar.name + ".partial")
    if sidecar_partial.is_symlink() or sidecar_partial.exists():
        sidecar_partial.unlink()
    write_private_file(sidecar_partial, lambda handle: handle.write(
        f"{digest}  {archive.name}\n".encode()))
    os.replace(sidecar_partial, sidecar)
    fsync_dir(sidecar.parent)
    return digest


def archive_config_member(manifest):
    """The one config member the manifest names, with a strict basename check."""
    entry = manifest.get("config")
    if not entry:
        return None, None
    name = entry.get("name")
    if (not isinstance(name, str) or not name or name in (".", "..")
            or name != os.path.basename(name) or "/" in name or "\\" in name):
        raise RuntimeError(
            f"archive manifest config name {name!r} is not a plain basename; refusing it")
    return name, entry


def verify_archive(archive, skip_checksum=False):
    """Prove the archive is restorable before anything is replaced.

    The checksum only proves the bytes did not change. This also proves the
    members, the manifest file list, the counts, the sizes and the config hash
    all describe one tree, and that nothing escapes the final data root.
    """
    archive = Path(archive)
    if archive.is_symlink() or not archive.is_file():
        raise RuntimeError(f"archive not found: {archive}")
    sidecar = archive.with_name(archive.name + ".sha256")
    if sidecar.is_file():
        expected = sidecar.read_text().split()[0]
        if expected != sha256_file(archive):
            raise RuntimeError("archive checksum does not match its .sha256 sidecar")
    elif not skip_checksum:
        raise RuntimeError(
            "archive has no .sha256 sidecar; pass --skip-checksum only after verifying it yourself")
    with tarfile.open(archive, "r:gz") as tar:
        members = tar.getmembers()
        names = [member.name for member in members]
        by_name = {member.name: member for member in members}
        for member in members:
            parts = PurePosixPath(member.name).parts
            if not parts or parts[0] not in TOP_LEVEL_MEMBERS:
                raise RuntimeError(
                    f"archive member {member.name!r} is outside the agreed top level "
                    "(data/, config/, manifest.json)")
            if ".." in parts:
                raise RuntimeError(f"archive member {member.name!r} escapes the restore root")
            if member.issym() or member.islnk():
                raise RuntimeError(
                    f"archive member {member.name!r} is a link; restore rebuilds regular files only")
            if not (member.isdir() or member.isreg()):
                raise RuntimeError(f"archive member {member.name!r} is neither a file nor a directory")
        if "manifest.json" not in by_name:
            raise RuntimeError("archive has no manifest.json")
        manifest_file = tar.extractfile(by_name["manifest.json"])
        if manifest_file is None:
            raise RuntimeError("archive manifest.json is not a regular file")
        try:
            manifest = json.loads(manifest_file.read())
        except ValueError as error:
            raise RuntimeError(f"archive manifest is not valid JSON: {error}") from error
        if not isinstance(manifest, dict) or manifest.get("schema") != BACKUP_SCHEMA:
            raise RuntimeError("archive manifest is not an amg.ops backup manifest")
        data_files = {
            name[len("data/"):]: member for name, member in by_name.items()
            if member.isreg() and name.startswith("data/")
        }
        files = manifest.get("files")
        if not isinstance(files, list) or not files:
            raise RuntimeError("archive manifest lists no files; refusing an empty backup")
        listed = {}
        for entry in files:
            if not isinstance(entry, dict):
                raise RuntimeError("archive manifest has a file entry that is not an object")
            relative = entry.get("path")
            size = entry.get("size")
            if (not isinstance(relative, str) or not relative or os.path.isabs(relative)
                    or ".." in PurePosixPath(relative).parts):
                raise RuntimeError(f"archive manifest lists an invalid path {relative!r}")
            if not isinstance(size, int) or size < 0:
                raise RuntimeError(f"archive manifest lists an invalid size for {relative!r}")
            if relative in listed and listed[relative] != size:
                raise RuntimeError(f"archive manifest lists {relative!r} twice with different sizes")
            listed[relative] = size
        if manifest.get("file_count") != len(files):
            raise RuntimeError("archive manifest file_count does not match its file list")
        if manifest.get("total_bytes") != sum(listed.values()):
            raise RuntimeError("archive manifest total_bytes does not match its file list")
        if set(listed) != set(data_files):
            missing = sorted(set(listed) - set(data_files))
            extra = sorted(set(data_files) - set(listed))
            raise RuntimeError(
                "archive members do not match the manifest file list"
                + (f"; missing: {missing}" if missing else "")
                + (f"; unlisted: {extra}" if extra else ""))
        for relative, size in listed.items():
            member = data_files[relative]
            if member.size != size:
                raise RuntimeError(
                    f"archive member data/{relative} is {member.size} bytes, the manifest says {size}")
        config_members = [
            name for name, member in by_name.items()
            if member.isreg() and name.startswith("config/")
        ]
        config_name, config_entry = archive_config_member(manifest)
        if config_entry:
            if config_members != ["config/" + config_name]:
                raise RuntimeError(
                    "archive config members do not match the manifest's single config file")
            config_file = tar.extractfile("config/" + config_name)
            content = config_file.read() if config_file else b""
            if len(content) != config_entry.get("size"):
                raise RuntimeError("archive config file size does not match the manifest")
            if hashlib.sha256(content).hexdigest() != config_entry.get("sha256"):
                raise RuntimeError("archive config file hash does not match the manifest")
        elif config_members:
            raise RuntimeError("archive carries config members but its manifest has no config")
    return manifest, names


def verify_extracted(root, manifest):
    """The extracted tree must be exactly the manifest's file list."""
    actual = {}
    for directory, dirnames, filenames in os.walk(root):
        for name in dirnames:
            path = Path(directory) / name
            if path.is_symlink():
                raise RuntimeError(f"{path} is a symlink after extraction")
        for name in filenames:
            path = Path(directory) / name
            facts = path.lstat()
            if not stat.S_ISREG(facts.st_mode):
                raise RuntimeError(f"{path} is not a regular file after extraction")
            actual[path.relative_to(root).as_posix()] = facts.st_size
    expected = {entry["path"]: entry["size"] for entry in manifest["files"]}
    if actual != expected:
        raise RuntimeError("extracted tree does not match the archive manifest")


def set_permissions(root):
    """Restore owner-only modes, keeping only the owner execute bit.

    A plugin command inside the data dir must stay executable (0700); everything
    else, including the secret files, is 0600.
    """
    root = Path(root)
    for directory, _, filenames in os.walk(root):
        os.chmod(directory, 0o700)
        for name in filenames:
            path = Path(directory) / name
            executable = bool(path.stat().st_mode & 0o111)
            relative = path.relative_to(root).as_posix()
            os.chmod(path, 0o700 if executable and relative not in SECRET_DATA_FILES else 0o600)


def rollback_restore(moved_in, moved_out):
    """Undo phase B, then phase A, in reverse; raise the first failure."""
    for installed, source in reversed(moved_in):
        if installed.exists() or installed.is_symlink():
            os.replace(installed, source)
    for held, original in reversed(moved_out):
        if held.exists() or held.is_symlink():
            os.replace(held, original)


def apply_restore(archive, data_dir, config_out, manifest):
    """Replace a stopped data dir in place while holding the instance lock.

    The target directory and `<target>/appstate/LOCK` stay where they are; only
    the entries around them are swapped. One lock inode therefore guards the
    canonical path across the whole operation, so an instance starting mid-restore
    is refused by Core's own flock instead of acquiring a second lock on a new
    inode. Every failure after the old entries move rolls the data and the
    config back together; a rollback that cannot finish names both preserved
    paths under `recovery` in the error receipt.
    """
    target = Path(data_dir)
    if target.is_symlink():
        raise OpsError(f"{target} is a symlink; restore needs a real directory")
    if target.exists() and not target.is_dir():
        raise OpsError(f"{target} is not a directory")
    target_existed = target.exists()
    state_existed = (target / APPSTATE_DIR).exists()
    parent = target.parent
    parent.mkdir(parents=True, exist_ok=True)
    lock = InstanceLock(target).acquire()
    temp = Path(tempfile.mkdtemp(prefix=".amg-ops-restore-", dir=str(parent)))
    rollback = parent / (target.name + ".pre-restore-" + stamp())
    config_partial = None
    config_backup = None
    destination = None
    config_installed = False
    moved_in = []
    moved_out = []
    try:
        with tarfile.open(archive, "r:gz") as tar:
            tar.extractall(temp, filter="data")
        extracted = temp / "data"
        if not extracted.is_dir():
            raise OpsError("archive did not extract a data/ directory")
        verify_extracted(extracted, manifest)
        set_permissions(extracted)

        # Everything the config step needs is proven before the live tree moves,
        # including a private copy of the current config: the old config must
        # survive until the whole swap, parent fsync included, has succeeded.
        if config_out:
            if not manifest.get("config"):
                raise OpsError("archive has no config file to restore")
            name, _ = archive_config_member(manifest)
            source = temp / "config" / name
            if not source.is_file():
                raise OpsError("archive manifest names a config file that is missing")
            destination = Path(config_out)
            if destination.is_symlink() or destination.is_dir():
                raise OpsError(f"{destination} is not a replaceable file")
            destination.parent.mkdir(parents=True, exist_ok=True)
            fd, config_partial = tempfile.mkstemp(
                prefix="." + destination.name + ".", suffix=".partial",
                dir=str(destination.parent))
            with os.fdopen(fd, "wb") as handle, open(source, "rb") as body:
                shutil.copyfileobj(body, handle)
                handle.flush()
                os.fsync(handle.fileno())
            if destination.is_file():
                fd, backup_path = tempfile.mkstemp(
                    prefix=destination.name + ".pre-restore-", suffix=".bak",
                    dir=str(destination.parent))
                config_backup = Path(backup_path)
                with os.fdopen(fd, "wb") as handle, open(destination, "rb") as body:
                    shutil.copyfileobj(body, handle)
                    handle.flush()
                    os.fsync(handle.fileno())

        # Phase A: move the old tree aside, keeping appstate/LOCK in place.
        rollback.mkdir(mode=0o700)
        state_dir = target / APPSTATE_DIR
        for entry in sorted(target.iterdir(), key=lambda item: item.name):
            if entry.name == APPSTATE_DIR:
                continue
            os.replace(entry, rollback / entry.name)
            moved_out.append((rollback / entry.name, entry))
        if state_dir.is_dir():
            rollback_state = rollback / APPSTATE_DIR
            rollback_state.mkdir(mode=0o700)
            for entry in sorted(state_dir.iterdir(), key=lambda item: item.name):
                if entry.name == LOCK_NAME:
                    continue
                os.replace(entry, rollback_state / entry.name)
                moved_out.append((rollback_state / entry.name, entry))

        # Phase B: move the archived tree in around the live lock file.
        for entry in sorted(extracted.iterdir(), key=lambda item: item.name):
            if entry.name == APPSTATE_DIR:
                continue
            os.replace(entry, target / entry.name)
            moved_in.append((target / entry.name, entry))
        archived_state = extracted / APPSTATE_DIR
        if archived_state.is_dir():
            state_dir.mkdir(mode=0o700, exist_ok=True)
            for entry in sorted(archived_state.iterdir(), key=lambda item: item.name):
                if entry.name == LOCK_NAME:
                    entry.unlink()
                    continue
                os.replace(entry, state_dir / entry.name)
                moved_in.append((state_dir / entry.name, entry))
        fsync_dir(target)
        fsync_dir(parent)

        if config_partial is not None:
            os.replace(config_partial, destination)
            config_installed = True
            config_partial = None
            fsync_dir(destination.parent)
    except BaseException as error:
        recovery = {"data": None, "config": None}
        rollback_errors = []
        if config_backup is not None:
            if config_installed:
                # The old config was preserved for exactly this: put it back
                # over whatever the failed swap installed.
                try:
                    os.replace(config_backup, destination)
                except OSError as config_error:
                    # Only a copy still on disk is a recovery path worth naming.
                    recovery["config"] = str(config_backup)
                    rollback_errors.append(f"config rollback failed: {config_error}")
                else:
                    try:
                        fsync_dir(destination.parent)
                    except OSError as sync_error:
                        rollback_errors.append(
                            f"config rollback fsync failed: {sync_error}")
            else:
                # The live config never moved; the copy is redundant now.
                try:
                    config_backup.unlink()
                except OSError:
                    pass
                config_backup = None
        elif config_installed:
            try:
                destination.unlink()
            except OSError as config_error:
                rollback_errors.append(f"config cleanup failed: {config_error}")
        try:
            rollback_restore(moved_in, moved_out)
        except OSError as rollback_error:
            recovery["data"] = str(rollback)
            rollback_errors.append(f"data rollback failed: {rollback_error}")
        if recovery["data"] is None and moved_out:
            shutil.rmtree(rollback, ignore_errors=True)
        if recovery["data"] is None:
            if not target_existed:
                shutil.rmtree(target, ignore_errors=True)
            elif not state_existed:
                shutil.rmtree(target / APPSTATE_DIR, ignore_errors=True)
        if rollback_errors:
            raise OpsError(
                f"{error}; " + "; ".join(rollback_errors), recovery=recovery) from error
        raise
    else:
        if config_backup is not None:
            # Old config stayed available through the whole swap; done now.
            try:
                config_backup.unlink()
            except OSError:
                pass
        if not moved_out:
            shutil.rmtree(rollback, ignore_errors=True)
        return {"rolled_back_from": str(rollback) if moved_out else None}
    finally:
        if config_partial is not None:
            try:
                os.unlink(config_partial)
            except OSError:
                pass
        shutil.rmtree(temp, ignore_errors=True)
        lock.release()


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
    protocol = body.get("protocol")
    if protocol != SUPPORTED_HELLO_PROTOCOL:
        if protocol:
            warnings.append(
                f"hello protocol {protocol!r} is not the supported protocol "
                f"{SUPPORTED_HELLO_PROTOCOL!r}; that gateway and this CLI need matching binaries")
        else:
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
        "protocol": protocol,
        "version": body.get("version"),
        "trusted_network": body.get("trusted_network"),
        "response": body,
        "warnings": warnings,
    })
    compatible = body.get("name") == "amg" and protocol == SUPPORTED_HELLO_PROTOCOL
    return EXIT_OK if compatible else EXIT_FAIL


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


def check_backup_sources(data_dir, config):
    """Refuse sources whose link identity the archive cannot carry."""
    if data_dir.is_symlink():
        raise RuntimeError(
            f"data dir {data_dir} is a symlink; pass the real tree so the archive holds its data")
    if not data_dir.is_dir():
        raise RuntimeError(f"data dir is not a directory: {data_dir}")
    if config is not None:
        if config.is_symlink():
            raise RuntimeError(f"config {config} is a symlink; pass the real file")
        if not config.is_file():
            raise RuntimeError(f"config file not found: {config}")


def perform_backup(data_dir, config, archive, pid, stop_timeout=15.0, allow_foreign=False):
    """The real backup path, reused by `cmd_backup` and `smoke`."""
    guard_owner(data_dir, allow_foreign)
    require_stopped(data_dir, pid, stop_timeout, apply_changes=True)
    lock = InstanceLock(data_dir).acquire()
    try:
        files, total = inventory(data_dir)
        manifest = build_manifest(data_dir, config, files, total)
        digest = create_archive(archive, data_dir, config, manifest)
        verify_archive(archive)
    finally:
        lock.release()
    return {
        "sha256": digest,
        "file_count": len(files),
        "total_bytes": total,
        "archive_mode": oct(Path(archive).stat().st_mode & 0o777),
        "secret_files": manifest["secret_files"],
    }


def cmd_backup(args):
    data_dir = Path(args.data_dir)
    archive = Path(args.archive)
    config = Path(args.config) if args.config else None
    try:
        check_backup_sources(data_dir, config)
        files, total = inventory(data_dir)
        manifest = build_manifest(data_dir, config, files, total)
        owned, unresolved = scan_serve_processes(data_dir)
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
            "owner": owner_facts(data_dir),
            "running_pids": owned,
            "unresolved_pids": unresolved,
            "instance_lock": probe_instance_lock(data_dir),
        }
        if not args.apply:
            emit(plan)
            return EXIT_OK
        result = perform_backup(
            data_dir, config, archive, args.pid, args.stop_timeout, args.allow_foreign)
    except OpsError as error:
        return fail(str(error), **error.details)
    except (RuntimeError, OSError) as error:
        return fail(str(error))
    plan.update({
        "dry_run": False,
        "sha256": result["sha256"],
        "file_count": result["file_count"],
        "total_bytes": result["total_bytes"],
        "archive_mode": result["archive_mode"],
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
    if args.config_out and not manifest.get("config"):
        return fail("archive has no config file to restore; drop --config-out or use an archive that includes it")
    target = Path(args.data_dir)
    try:
        owned, unresolved = scan_serve_processes(target) if target.exists() else ([], [])
    except (OSError, RuntimeError) as error:
        return fail(str(error))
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
        "running_pids": owned,
        "unresolved_pids": unresolved,
        "instance_lock": probe_instance_lock(target) if target.exists() else None,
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
    except OpsError as error:
        return fail(str(error), **error.details)
    except (RuntimeError, OSError) as error:
        return fail(str(error))
    plan.update({"dry_run": False, "rolled_back_from": result["rolled_back_from"]})
    emit(plan)
    return EXIT_OK


def start_gateway(binary, data_dir, web_dir, log_path):
    args = [str(binary), "serve", "--data-dir=" + str(data_dir),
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


def refused(action):
    """True when `action` refuses with a reported error instead of succeeding."""
    try:
        action()
    except (RuntimeError, OSError):
        return True
    return False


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
            report["checks"]["running_instance_refused"] = refused(
                lambda: perform_backup(data_a, None, scratch / "running-instance.tar.gz", None))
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

        # A plugin command inside the data dir must still be executable after a
        # restore; only the owner execute bit survives.
        provider = data_a / "plugins" / "demo" / "provider"
        provider.parent.mkdir(parents=True)
        provider.write_text("#!/bin/sh\nexit 0\n")
        os.chmod(provider, 0o755)

        # The instance lock, not `ps`, is the exclusion proof: with Core's own
        # LOCK file held and no serve process alive, the backup must still refuse.
        state_dir = data_a / APPSTATE_DIR
        state_dir.mkdir(mode=0o700, exist_ok=True)
        held = os.open(state_dir / LOCK_NAME, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
            report["checks"]["instance_lock_refused"] = refused(
                lambda: perform_backup(data_a, None, scratch / "lock-held.tar.gz", None))
        finally:
            os.close(held)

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
            restored_provider = restored / "plugins" / "demo" / "provider"
            report["checks"]["exec_bit_preserved"] = (
                restored_provider.is_file()
                and (restored_provider.stat().st_mode & 0o777) == 0o700
                and os.access(restored_provider, os.X_OK))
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
            "running_instance_refused", "instance_lock_refused",
            "health_after", "hello_after", "subscribers_preserved", "token_after", "retained_after",
            "vault_key_secret_roundtrip", "exec_bit_preserved", "archive_is_secret",
            "secret_files_manifested", "token_not_in_report",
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
    result = perform_backup(data_dir, config, archive, pid)
    result["archive"] = str(archive)
    return result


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
