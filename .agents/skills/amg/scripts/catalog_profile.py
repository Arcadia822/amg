#!/usr/bin/env python3
"""Print the AMG tool profile served by a running gateway and report drift.

The profile is a start tier (the tools the normal loop uses) plus everything
else the gateway serves, treated as on demand. The gateway is the source of
truth: this script never filters the served catalog, it only groups it and
checks that the start tier and the amg_send contract still hold.
"""

import argparse
import json
import os
import sys
import urllib.request

# The start tier. Change it with --core; the on-demand tier is derived, so a
# plugin tool that appears or disappears is never a failure.
DEFAULT_CORE = ["amg_apps", "amg_app", "amg_open", "amg_send", "amg_subscribe", "amg_wait"]

# amg_send keeps exactly these argument properties and these required keys.
SEND_PROPERTIES = {"format", "target", "title", "content", "data"}
SEND_REQUIRED = {"format", "target", "content"}


def fetch_schemas(url, timeout):
    endpoint = url.rstrip("/") + "/api/v1/tool-schemas"
    request = urllib.request.Request(endpoint, headers={"Accept": "application/json"})
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return json.load(response)


def build_profile(definitions, core):
    served = [d.get("name", "") for d in definitions if isinstance(d, dict)]
    missing_core = [name for name in core if name not in served]
    on_demand = [name for name in served if name not in core]
    send = next((d for d in definitions if isinstance(d, dict) and d.get("name") == "amg_send"), None)
    schema = (send or {}).get("inputSchema", {}) or {}
    properties = set((schema.get("properties") or {}).keys())
    required = set(schema.get("required") or [])
    send_ok = properties == SEND_PROPERTIES and required == SEND_REQUIRED
    return {
        "url": None,
        "served": len(served),
        "core": list(core),
        "on_demand": on_demand,
        "missing_core": missing_core,
        "send_contract_ok": send_ok,
        "send_properties": sorted(properties),
        "send_required": sorted(required),
    }


def render(profile, selected):
    lines = []
    if selected in ("core", "all"):
        lines.append("core:")
        for name in profile["core"]:
            mark = "" if name not in profile["missing_core"] else "  MISSING"
            lines.append("  " + name + mark)
    if selected in ("on-demand", "all"):
        lines.append("on demand:")
        for name in profile["on_demand"]:
            lines.append("  " + name)
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default=os.environ.get("AMG_URL", "http://127.0.0.1:17890"),
                        help="gateway base URL (default AMG_URL or http://127.0.0.1:17890)")
    parser.add_argument("--profile", choices=["core", "on-demand", "all"], default="all",
                        help="which tier to print")
    parser.add_argument("--core", default=",".join(DEFAULT_CORE),
                        help="comma-separated start-tier tool names")
    parser.add_argument("--timeout", type=float, default=10.0, help="request timeout in seconds")
    parser.add_argument("--json", action="store_true", help="print the profile as JSON")
    parser.add_argument("--check", action="store_true",
                        help="exit non-zero when a core tool is missing or amg_send drifted")
    args = parser.parse_args()

    core = [name.strip() for name in args.core.split(",") if name.strip()]
    if not core:
        print("core tier is empty", file=sys.stderr)
        return 2

    try:
        definitions = fetch_schemas(args.url, args.timeout)
    except Exception as error:  # network, HTTP status, malformed JSON
        print(f"failed to read tool schemas from {args.url}: {error}", file=sys.stderr)
        return 2

    profile = build_profile(definitions, core)
    profile["url"] = args.url

    if args.json:
        print(json.dumps(profile, indent=2))
    else:
        print(render(profile, args.profile))
        print(f"\nserved {profile['served']} tools; core {len(core)}; on demand {len(profile['on_demand'])}")
        if profile["missing_core"]:
            print("missing core tools: " + ", ".join(profile["missing_core"]))
        if not profile["send_contract_ok"]:
            print("amg_send contract drifted: properties "
                  + ",".join(profile["send_properties"]) + " required "
                  + ",".join(profile["send_required"]))

    if args.check and (profile["missing_core"] or not profile["send_contract_ok"]):
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
