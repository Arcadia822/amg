#!/usr/bin/env python3
"""Read-only deployment preflight for the amg-install skill (FAC-39).

Prints one JSON report on stdout and writes nothing anywhere: no config, no
service, no listener, no package, no temp file. Facts it cannot establish are
reported as unknown, never guessed. The only outbound request is one
GET /api/v1/hello against the URL the caller already configured (AMG_URL,
else the default loopback port).

Usage:
    deployment-preflight.py [--expect DECISION]

DECISION is one of local_default, existing_hub_client, ask_user,
stop_version_boundary. The report is printed either way; a mismatch exits 1.

Exit codes: 0 report produced (and expectation met when given),
1 expectation mismatch, 2 usage error.
"""

import argparse
import ipaddress
import json
import os
import shutil
import subprocess
import sys
import urllib.error
import urllib.parse
import urllib.request

DECISIONS = ("local_default", "existing_hub_client", "ask_user", "stop_version_boundary")
DEFAULT_URL = "http://127.0.0.1:17890"
REMOTE_VARS = ("AMG_REMOTE_GATEWAY_URL", "AMG_GATEWAY_URL_HOST_C1", "AMG_GATEWAY_URL_BOX_C1")
ENV_SOURCE_DIR = "~/.config/arcadia-dev-env"


def parse_args(argv):
    parser = argparse.ArgumentParser(
        description="Read-only deployment preflight for the amg-install skill.",
    )
    parser.add_argument(
        "--expect",
        choices=DECISIONS,
        help="assert the decision; a mismatch exits 1",
    )
    return parser.parse_args(argv)


def is_loopback(url):
    host = urllib.parse.urlparse(url).hostname
    if host is None:
        return False
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def host_facts():
    uname = os.uname()
    headless = uname.sysname == "Linux" and not any(
        os.environ.get(name) for name in ("DISPLAY", "WAYLAND_DISPLAY", "XDG_CURRENT_DESKTOP")
    )
    return {"os": uname.sysname, "arch": uname.machine, "headless_linux": headless}


def tailnet_peers():
    """Count other online tailnet peers. Names, addresses and users stay local."""
    if not shutil.which("tailscale"):
        return "cli_absent", None
    try:
        run = subprocess.run(
            ["tailscale", "status", "--json"],
            capture_output=True,
            text=True,
            timeout=5,
        )
    except (OSError, subprocess.SubprocessError):
        return "failed", None
    if run.returncode != 0 or not run.stdout.strip():
        return "failed", None
    try:
        data = json.loads(run.stdout)
    except ValueError:
        return "failed", None
    own = (data.get("Self") or {}).get("HostName")
    count = 0
    for peer in (data.get("Peer") or {}).values():
        if not peer.get("Online") or not peer.get("OS") or peer.get("HostName") == own:
            continue
        count += 1
    return "ok", count


def probe_gateway(url):
    gateway = {
        "url": url,
        "url_source": "env" if os.environ.get("AMG_URL") else "default",
        "loopback": is_loopback(url),
        "status": "down",
        "http_status": None,
        "name": None,
        "version": None,
        "protocol": None,
        "mode": None,
        "trusted_network": None,
    }
    request = urllib.request.Request(
        url.rstrip("/") + "/api/v1/hello", headers={"Accept": "application/json"}
    )
    try:
        with urllib.request.urlopen(request, timeout=3) as response:
            gateway["http_status"] = getattr(response, "status", response.getcode())
            body = response.read(8192)
    except urllib.error.HTTPError as err:
        gateway["http_status"] = err.code
        body = err.read(8192)
    except (urllib.error.URLError, OSError, ValueError):
        return gateway
    if gateway["http_status"] != 200:
        return gateway
    try:
        hello = json.loads(body)
    except ValueError:
        return gateway
    if not isinstance(hello, dict) or hello.get("name") != "amg":
        gateway["status"] = "foreign"
        return gateway
    gateway["status"] = "ok"
    for key in ("name", "version", "protocol", "mode", "trusted_network"):
        gateway[key] = hello.get(key)
    return gateway


def env_source():
    directory = os.path.expanduser(ENV_SOURCE_DIR)
    return {
        "dir": directory,
        "dir_exists": os.path.isdir(directory),
        "machines_md": os.path.isfile(os.path.join(directory, "machines.md")),
        "network_access_md": os.path.isfile(os.path.join(directory, "network-access.md")),
    }


def tool_facts():
    return {
        "go": bool(shutil.which("go")),
        "docker": bool(shutil.which("docker")),
        "systemctl": bool(shutil.which("systemctl")),
        "systemd_runtime": os.path.isdir("/run/systemd/system"),
        "tailscale_cli": bool(shutil.which("tailscale")),
        "amg_bin": shutil.which("amg"),
    }


def decide(gateway, signals):
    warnings = []
    reasons = []
    strong = []

    if signals["headless_linux_with_online_peers"]:
        strong.append(
            "headless Linux with %d other online tailnet peers"
            % signals["online_peers"]["count"]
        )
    if signals["remote_env_vars"]:
        strong.append(
            "remote runtime already configured (%s)"
            % ", ".join(signals["remote_env_vars"])
        )
    # A non-loopback AMG_URL is a strong signal only while its target stays
    # silent; when that target answers, existing_hub_client below covers it.
    if signals["amg_url_points_away_from_loopback"] and gateway["status"] != "ok":
        strong.append("AMG_URL already points away from loopback")

    if gateway["status"] == "ok":
        if gateway["protocol"] != "1":
            decision = "stop_version_boundary"
            reasons.append(
                'hello answered name=amg with protocol=%r, not "1"; '
                "confirm mode and protocol before any client setup"
                % (gateway["protocol"],)
            )
        elif gateway["mode"] == "hub" or not gateway["loopback"]:
            decision = "existing_hub_client"
            reasons.append(
                "configured URL answers AMG hello (mode=%r, protocol=%r); "
                "the hub already runs, so connect as an existing client"
                % (gateway["mode"], gateway["protocol"])
            )
        elif strong:
            decision = "ask_user"
            reasons.append(
                "loopback gateway answers AMG hello in mode=%r, but a strong "
                "signal exists" % (gateway["mode"],)
            )
            reasons.extend(strong)
        else:
            decision = "local_default"
            reasons.append(
                "loopback URL answers AMG hello in mode=%r; reuse this gateway"
                % (gateway["mode"],)
            )
        if not gateway["loopback"]:
            warnings.append(
                "non_loopback_listener_has_no_authentication; the trusted private "
                "network is the whole boundary and opening a listener is the "
                "human's step"
            )
        if gateway["mode"] == "hub" and gateway["loopback"]:
            warnings.append("hub_mode_on_loopback; other machines cannot reach it")
    elif strong:
        decision = "ask_user"
        reasons.extend(strong)
        warnings.append(
            "configured gateway URL did not answer hello (status=%r); "
            "read-only probe only, nothing was deployed" % gateway["status"]
        )
    else:
        decision = "local_default"
        reasons.append(
            "no strong signal and no answering gateway; default single-machine "
            "local install"
        )
    return decision, reasons, warnings


def main(argv):
    args = parse_args(argv)
    host = host_facts()
    peer_status, peers = tailnet_peers()
    tools = tool_facts()
    gateway = probe_gateway(os.environ.get("AMG_URL") or DEFAULT_URL)

    remote_vars = [name for name in REMOTE_VARS if os.environ.get(name)]
    url_away = gateway["url_source"] == "env" and not gateway["loopback"]
    signals = {
        "headless_linux": host["headless_linux"],
        "online_peers": {"status": peer_status, "count": peers},
        "tailscale_cli": tools["tailscale_cli"],
        "remote_env_vars": remote_vars,
        "amg_url_points_away_from_loopback": url_away,
        "remote_client_configured": bool(remote_vars) or url_away,
        "headless_linux_with_online_peers": host["headless_linux"] and bool(peers),
    }

    decision, reasons, warnings = decide(gateway, signals)
    report = {
        "schema": "amg.install.deployment-preflight.v1",
        "decision": decision,
        "reasons": reasons,
        "warnings": warnings,
        "signals": signals,
        "gateway": gateway,
        "host": host,
        "tools": tools,
        "env_source": env_source(),
        "read_only": True,
        "write_ops": [],
    }
    print(json.dumps(report, indent=2, ensure_ascii=False))
    if args.expect and args.expect != decision:
        print("expected %s, got %s" % (args.expect, decision), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main(sys.argv[1:]))
    except SystemExit:
        raise
    except Exception as err:  # a preflight must never fake a report
        print("preflight failed: %s" % err, file=sys.stderr)
        sys.exit(2)
