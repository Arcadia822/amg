#!/usr/bin/env python3
"""Read-only deployment preflight for the amg-install skill (FAC-39).

Prints one JSON report on stdout and writes nothing anywhere: no config, no
service, no listener, no package, no temp file. Facts it cannot establish are
reported as unknown, never guessed. The only outbound request is one
GET /api/v1/hello against the address the caller is about to use: --url, else
AMG_URL, else the persisted client address, else the default loopback port.

The address `amg connect <url>` persisted lives in AMG's client config
(`AMG_CLIENT_CONFIG`, else `~/.amg/client.json`) whose fixed top-level fields are
`url` and the optional `token_file`. This script reads only those two: it
normalizes `url` with the CLI's rules and reports the `token_file` path, never
that file's contents. A rejected address is reported by reason, without echoing
the input, because a malformed URL may carry a secret.

Usage:
    deployment-preflight.py [--url URL] [--expect DECISION]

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
CLIENT_CONFIG_DEFAULT = "~/.amg/client.json"
REMOTE_VARS = ("AMG_REMOTE_GATEWAY_URL", "AMG_GATEWAY_URL_HOST_C1", "AMG_GATEWAY_URL_BOX_C1")
ENV_SOURCE_DIR = "~/.config/arcadia-dev-env"


def parse_args(argv):
    parser = argparse.ArgumentParser(
        description="Read-only deployment preflight for the amg-install skill.",
    )
    parser.add_argument(
        "--url",
        help=(
            "gateway address to probe; outranks AMG_URL, the persisted client "
            "address and the default"
        ),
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


def normalize_url(raw):
    """Canonicalize a candidate address with the CLI's normalizeGatewayURL rules.

    Mirrors cmd/amg/gateway.go: a missing scheme means http, a trailing slash is
    dropped, and credentials, a query or a fragment are rejected because the only
    supported credential path is the private token file. A reason never quotes the
    input, so a rejected URL cannot leak into the report. Path parameters survive:
    Go's url.Parse keeps `;k=v` inside Path while urllib splits the last segment's
    parameters out, so they are rejoined instead of dropped — a gateway mounted at
    /amg;tenant=blue must not collapse to /amg.
    """
    trimmed = (raw or "").strip()
    if not trimmed:
        return None, "gateway URL is empty"
    if "://" not in trimmed:
        trimmed = "http://" + trimmed
    try:
        parsed = urllib.parse.urlparse(trimmed)
        hostname = parsed.hostname
    except ValueError:
        return None, "not a parseable http(s) URL (use http://host:port)"
    if parsed.scheme not in ("http", "https"):
        return None, "unsupported scheme (use http://host:port)"
    if not parsed.netloc or hostname is None:
        return None, "missing host (use http://host:port)"
    if parsed.username is not None or parsed.password is not None:
        return None, "credentials in a URL are not supported; use --token-file"
    if parsed.query or parsed.fragment:
        return None, "must not carry a query or fragment"
    path = parsed.path + (";" + parsed.params if parsed.params else "")
    return (
        urllib.parse.urlunparse(
            (parsed.scheme, parsed.netloc, path.rstrip("/"), "", "", "")
        ),
        None,
    )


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


def probe_gateway(url, source):
    gateway = {
        "url": url,
        "url_source": source,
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


def client_config():
    """The persisted client address and token-file path, when present.

    The fixed top-level fields are `url` and an optional `token_file`. Only those
    two are read: `url` is normalized, and a value the CLI would reject is
    reported by reason. The token file's contents are the CLI's business and are
    never opened here.
    """
    path = os.path.expanduser(os.environ.get("AMG_CLIENT_CONFIG") or CLIENT_CONFIG_DEFAULT)
    facts = {
        "path": path,
        "exists": os.path.isfile(path),
        "read": False,
        "url": None,
        "url_rejected": None,
        "token_file": None,
    }
    if not facts["exists"]:
        return facts
    try:
        with open(path, encoding="utf-8") as handle:
            data = json.load(handle)
    except (OSError, ValueError):
        facts["url_rejected"] = "client config is not readable JSON"
        return facts
    if not isinstance(data, dict):
        facts["url_rejected"] = "client config top level is not an object"
        return facts
    facts["read"] = True
    url = data.get("url")
    if isinstance(url, str) and url.strip():
        facts["url"], facts["url_rejected"] = normalize_url(url)
    token_file = data.get("token_file")
    if isinstance(token_file, str) and token_file.strip():
        facts["token_file"] = token_file.strip()
    return facts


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
    # A non-loopback configured address is a strong signal only while its target
    # stays silent; when that target answers, existing_hub_client below covers it.
    if signals["url_points_away_from_loopback"] and gateway["status"] != "ok":
        strong.append("the configured gateway address already points away from loopback")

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
    # A persisted address outlives the process that answered it. When that
    # address is loopback and silent, the fix is to restore the gateway at that
    # address: setup and doctor resolve the same precedence and would otherwise
    # be pointed at the default port by anything that starts a second gateway.
    if (
        gateway["status"] != "ok"
        and gateway["loopback"]
        and gateway["url_source"] == "persisted"
    ):
        warnings.append(
            "persisted_loopback_target_not_answering (status=%r): restore the "
            "gateway at %s, the address `amg connect` persisted, and keep setup "
            "and doctor on it; starting a gateway on %s instead would serve a "
            "different address than the one this flow selected"
            % (gateway["status"], gateway["url"], DEFAULT_URL)
        )
    return decision, reasons, warnings


def main(argv):
    args = parse_args(argv)
    host = host_facts()
    peer_status, peers = tailnet_peers()
    tools = tool_facts()
    client = client_config()
    if args.url is not None:
        url, source, reason = args.url, "flag", None
    elif os.environ.get("AMG_URL"):
        url, source, reason = os.environ["AMG_URL"], "env", None
    elif client["url"]:
        url, source, reason = client["url"], "persisted", None
    elif client["url_rejected"]:
        url, source, reason = None, "persisted", client["url_rejected"]
    else:
        url, source, reason = DEFAULT_URL, "default", None
    if reason is None:
        url, reason = normalize_url(url)
    if reason:
        print("preflight: configured_gateway_url_rejected (%s): %s" % (source, reason), file=sys.stderr)
        return 2
    gateway = probe_gateway(url, source)

    remote_vars = [name for name in REMOTE_VARS if os.environ.get(name)]
    configured_away = source in ("flag", "env", "persisted") and not gateway["loopback"]
    signals = {
        "headless_linux": host["headless_linux"],
        "online_peers": {"status": peer_status, "count": peers},
        "tailscale_cli": tools["tailscale_cli"],
        "remote_env_vars": remote_vars,
        "amg_url_points_away_from_loopback": source == "env" and configured_away,
        "persisted_url_points_away_from_loopback": source == "persisted" and configured_away,
        "url_points_away_from_loopback": configured_away,
        "remote_client_configured": bool(remote_vars) or configured_away,
        "headless_linux_with_online_peers": host["headless_linux"] and bool(peers),
        "client_config_present": client["exists"],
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
        "client_config": client,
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
