#!/usr/bin/env bash
# Read-only deployment preflight for the amg-install skill's deployment
# decision (FAC-39). It gathers host, tool, network, Env-source and gateway
# facts, then prints one JSON document on stdout.
#
# It writes nothing anywhere: no config, no service, no listener, no package,
# no temp file. Facts it cannot establish are reported as unknown, never
# guessed. The gateway probe is a single GET /api/v1/hello against the URL the
# caller already configured (AMG_URL, else the default loopback port).
#
# Usage:
#   deployment-preflight.sh [--expect DECISION]
#
# DECISION is one of: local_default, existing_hub_client, ask_user,
# stop_version_boundary. With --expect the report is still printed on stdout;
# a mismatch prints the expected/got pair on stderr and exits 1.
#
# Exit codes: 0 report produced (and expectation met when given),
# 1 expectation mismatch, 2 usage error or python3 missing.
set -u

EXPECT=""
while [ $# -gt 0 ]; do
  case "$1" in
    --expect)
      if [ $# -lt 2 ]; then
        echo "usage: deployment-preflight.sh [--expect DECISION]" >&2
        exit 2
      fi
      EXPECT=$2
      shift 2
      ;;
    -h | --help)
      sed -n '2,17p' "$0"
      exit 0
      ;;
    *)
      echo "unknown argument: $1" >&2
      exit 2
      ;;
  esac
done
case "$EXPECT" in
  "" | local_default | existing_hub_client | ask_user | stop_version_boundary) ;;
  *)
    echo "invalid --expect decision: $EXPECT" >&2
    exit 2
    ;;
esac

if ! command -v python3 > /dev/null 2>&1; then
  echo "python3 is required to assemble the preflight report" >&2
  exit 2
fi

have() { command -v "$1" > /dev/null 2>&1; }

# --- Host facts -------------------------------------------------------------
PF_OS=$(uname -s)
PF_ARCH=$(uname -m)
PF_HEADLESS=false
if [ "$PF_OS" = Linux ] &&
  [ -z "${DISPLAY:-}" ] && [ -z "${WAYLAND_DISPLAY:-}" ] && [ -z "${XDG_CURRENT_DESKTOP:-}" ]; then
  PF_HEADLESS=true
fi

# --- Tailnet peers (local, read-only) ---------------------------------------
# Only counts: no host name, address or user leaves this machine. The count
# excludes this host, offline peers, and peers without an OS (tailnet
# infrastructure such as funnel-ingress nodes).
PF_TS_CLI=false
PF_TS_STATUS=cli_absent
PF_ONLINE_PEERS=unknown
if have tailscale; then
  PF_TS_CLI=true
  if TS_JSON=$(tailscale status --json 2> /dev/null) && [ -n "$TS_JSON" ]; then
    PF_TS_STATUS=ok
    PF_ONLINE_PEERS=$(printf '%s' "$TS_JSON" | python3 -c '
import json, sys
try:
    d = json.load(sys.stdin)
except Exception:
    print("unknown")
    raise SystemExit
me = (d.get("Self") or {}).get("HostName")
n = 0
for p in (d.get("Peer") or {}).values():
    if not p.get("Online") or not p.get("OS"):
        continue
    if p.get("HostName") == me:
        continue
    n += 1
print(n)' 2> /dev/null) || PF_ONLINE_PEERS=unknown
    [ -n "$PF_ONLINE_PEERS" ] || { PF_ONLINE_PEERS=unknown; PF_TS_STATUS=failed; }
  else
    PF_TS_STATUS=failed
  fi
fi

# --- Env source (candidate server machines) ---------------------------------
# Default directory from the arcadia-coding Env module. When the user named a
# different source directory, the agent reads that one; this script only
# reports facts about the default path and never reads file contents.
PF_ENV_DIR="${HOME}/.config/arcadia-dev-env"
if [ -d "$PF_ENV_DIR" ]; then PF_ENV_DIR_EXISTS=true; else PF_ENV_DIR_EXISTS=false; fi
if [ -f "$PF_ENV_DIR/machines.md" ]; then PF_MACHINES_MD=true; else PF_MACHINES_MD=false; fi
if [ -f "$PF_ENV_DIR/network-access.md" ]; then PF_NETWORK_MD=true; else PF_NETWORK_MD=false; fi

# --- Configured remote runtime / gateway variables --------------------------
# Presence only: names are reported, values never are.
PF_REMOTE_VARS=""
for v in AMG_REMOTE_GATEWAY_URL AMG_GATEWAY_URL_HOST_C1 AMG_GATEWAY_URL_BOX_C1; do
  eval "val=\${$v:-}"
  if [ -n "$val" ]; then
    PF_REMOTE_VARS="${PF_REMOTE_VARS:+$PF_REMOTE_VARS,}$v"
  fi
done

# --- Tool presence ----------------------------------------------------------
PF_GO=false; have go && PF_GO=true
PF_DOCKER=false; have docker && PF_DOCKER=true
PF_SYSTEMCTL=false; have systemctl && PF_SYSTEMCTL=true
PF_SYSTEMD_RUNTIME=false; [ -d /run/systemd/system ] && PF_SYSTEMD_RUNTIME=true
PF_AMG_BIN=$(command -v amg 2> /dev/null || true)

# --- Gateway probe (one GET, on the caller's own URL) -----------------------
if [ -n "${AMG_URL:-}" ]; then
  PF_URL=$AMG_URL
  PF_URL_SOURCE=env
else
  PF_URL="http://127.0.0.1:17890"
  PF_URL_SOURCE=default
fi
RESP=$(curl -sS -m 3 -w $'\n%{http_code}' "${PF_URL%/}/api/v1/hello" 2> /dev/null) || true
if [ -n "$RESP" ]; then
  PF_CODE=${RESP##*$'\n'}
  PF_BODY=${RESP%$'\n'*}
else
  PF_CODE=""
  PF_BODY=""
fi

export PF_OS PF_ARCH PF_HEADLESS PF_TS_CLI PF_TS_STATUS PF_ONLINE_PEERS
export PF_ENV_DIR PF_ENV_DIR_EXISTS PF_MACHINES_MD PF_NETWORK_MD
export PF_REMOTE_VARS PF_GO PF_DOCKER PF_SYSTEMCTL PF_SYSTEMD_RUNTIME PF_AMG_BIN
export PF_URL PF_URL_SOURCE PF_CODE PF_BODY PF_EXPECT="$EXPECT"

exec python3 - <<'PY'
import ipaddress
import json
import os
import sys
import urllib.parse


def env(name, default=""):
    return os.environ.get(name, default)


def env_bool(name):
    return env(name) == "true"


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


url = env("PF_URL")
code = env("PF_CODE")
body = env("PF_BODY")[:8192]
url_source = env("PF_URL_SOURCE")
loopback_url = is_loopback(url)

gateway = {
    "url": url,
    "url_source": url_source,
    "loopback": loopback_url,
    "status": "down",
    "http_status": None,
    "name": None,
    "version": None,
    "protocol": None,
    "mode": None,
    "trusted_network": None,
}
if code.isdigit() and int(code) > 0:
    gateway["http_status"] = int(code)
if code == "200":
    try:
        hello = json.loads(body)
    except ValueError:
        hello = None
    if isinstance(hello, dict) and hello.get("name") == "amg":
        gateway["status"] = "ok"
        for key in ("version", "protocol", "mode", "trusted_network"):
            gateway[key] = hello.get(key)
    else:
        gateway["status"] = "foreign"

peers_raw = env("PF_ONLINE_PEERS", "unknown")
peers = int(peers_raw) if peers_raw.isdigit() else None
headless_linux = env("PF_OS") == "Linux" and env_bool("PF_HEADLESS")
remote_vars = [v for v in env("PF_REMOTE_VARS").split(",") if v]
amg_url_points_away = url_source == "env" and not loopback_url
remote_client_configured = bool(remote_vars) or amg_url_points_away
headless_with_peers = headless_linux and peers is not None and peers > 0

signals = {
    "headless_linux": headless_linux,
    "online_peers": {"status": env("PF_TS_STATUS", "unknown"), "count": peers},
    "tailscale_cli": env_bool("PF_TS_CLI"),
    "remote_env_vars": remote_vars,
    "amg_url_points_away_from_loopback": amg_url_points_away,
    "remote_client_configured": remote_client_configured,
    "headless_linux_with_online_peers": headless_with_peers,
}

warnings = []
reasons = []

strong = []
if headless_with_peers:
    strong.append("headless Linux with %d other online tailnet peers" % peers)
if remote_vars:
    strong.append(
        "remote runtime already configured (%s)" % ", ".join(remote_vars)
    )
# A non-loopback AMG_URL is a strong signal only while its target stays
# silent; when that target answers, existing_hub_client below covers it.
if amg_url_points_away and gateway["status"] != "ok":
    strong.append("AMG_URL already points away from loopback")

if gateway["status"] == "ok":
    if gateway["protocol"] != "1":
        decision = "stop_version_boundary"
        reasons.append(
            "hello answered name=amg with protocol=%r, not \"1\"; "
            "confirm mode and protocol before any client setup"
            % (gateway["protocol"],)
        )
    elif gateway["mode"] == "hub" or not loopback_url:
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
    if not loopback_url:
        warnings.append(
            "non_loopback_listener_has_no_authentication; the trusted private "
            "network is the whole boundary and opening a listener is the "
            "human's step"
        )
    if gateway["mode"] == "hub" and loopback_url:
        warnings.append("hub_mode_on_loopback; other machines cannot reach it")
elif strong:
    decision = "ask_user"
    reasons.extend(strong)
    warnings.append(
        "configured gateway URL did not answer hello (status=%r); "
        "read-only probe only, nothing was deployed"
        % gateway["status"]
    )
else:
    decision = "local_default"
    reasons.append(
        "no strong signal and no answering gateway; default "
        "single-machine local install"
    )

report = {
    "schema": "amg.install.deployment-preflight.v1",
    "decision": decision,
    "reasons": reasons,
    "warnings": warnings,
    "signals": signals,
    "gateway": gateway,
    "host": {
        "os": env("PF_OS"),
        "arch": env("PF_ARCH"),
        "headless_linux": headless_linux,
    },
    "tools": {
        "go": env_bool("PF_GO"),
        "docker": env_bool("PF_DOCKER"),
        "systemctl": env_bool("PF_SYSTEMCTL"),
        "systemd_runtime": env_bool("PF_SYSTEMD_RUNTIME"),
        "tailscale_cli": env_bool("PF_TS_CLI"),
        "amg_bin": env("PF_AMG_BIN") or None,
    },
    "env_source": {
        "dir": env("PF_ENV_DIR"),
        "dir_exists": env_bool("PF_ENV_DIR_EXISTS"),
        "machines_md": env_bool("PF_MACHINES_MD"),
        "network_access_md": env_bool("PF_NETWORK_MD"),
    },
    "read_only": True,
}
print(json.dumps(report, indent=2, ensure_ascii=False))

expect = env("PF_EXPECT")
if expect and expect != decision:
    print("expected %s, got %s" % (expect, decision), file=sys.stderr)
    raise SystemExit(1)
PY
