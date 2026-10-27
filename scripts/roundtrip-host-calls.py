#!/usr/bin/env python3
"""Verify the host actually executed the AMG roundtrip tool calls.

The real host writes its structured execution record to its session JSONL: an
assistant message carries tool-call items, and the AMG extension tools travel as
`{"type": "toolCall", "name": "write", "arguments": {"path": "xd://amg_open",
"content": "<tool args JSON>"}}` (a native tool call would carry the args object
directly). This checker parses that record instead of grepping human-readable
output, so a missing or argument-mismatched call is a hard failure.

Exit 0 only when both `amg_open` and `amg_send` were executed with the expected
event id, nonce and reply target. Exit 1 otherwise; nothing here is inferred from
log text.
"""
import argparse
import json
import os
import sys


def iter_records(path):
    with open(path, "r", encoding="utf-8", errors="replace") as handle:
        for line in handle:
            line = line.strip()
            if not line:
                continue
            try:
                yield json.loads(line)
            except json.JSONDecodeError:
                continue


def tool_calls(record):
    """Yield (tool, args) for every tool call in one record, in any supported shape."""
    message = record.get("message")
    if not isinstance(message, dict):
        return
    content = message.get("content")
    if not isinstance(content, list):
        return
    for item in content:
        if not isinstance(item, dict) or item.get("type") != "toolCall":
            continue
        arguments = item.get("arguments")
        if not isinstance(arguments, dict):
            continue
        path = arguments.get("path")
        name = item.get("toolName") or item.get("name")
        raw = arguments.get("content")
        tool = None
        args = None
        if isinstance(path, str) and path.startswith("xd://"):
            tool = path[len("xd://"):]
            if isinstance(raw, str):
                try:
                    args = json.loads(raw)
                except json.JSONDecodeError:
                    args = {}
            elif isinstance(raw, dict):
                args = raw
        elif name in ("amg_open", "amg_send"):
            tool = name
            args = arguments
        if tool in ("amg_open", "amg_send") and isinstance(args, dict):
            yield tool, args


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--session-dir", required=True, help="Directory holding the host's session JSONL files")
    parser.add_argument("--event", required=True, help="Delivered event id the host must open")
    parser.add_argument("--nonce", required=True, help="Run nonce the reply must carry")
    parser.add_argument("--reply-target", default="", help="Inbox channel the reply must address")
    parser.add_argument("--json", action="store_true", help="Print the machine JSON result")
    options = parser.parse_args()

    files = []
    if os.path.isdir(options.session_dir):
        for name in sorted(os.listdir(options.session_dir)):
            if name.endswith(".jsonl"):
                files.append(os.path.join(options.session_dir, name))
    if not files:
        result = {"ok": False, "reason": "no session jsonl files", "session_dir": options.session_dir}
        print(json.dumps(result))
        return 1

    opens, sends, other = [], [], []
    for path in files:
        for record in iter_records(path):
            for tool, args in tool_calls(record):
                (opens if tool == "amg_open" else sends).append(args)

    matched_open = None
    for args in opens:
        if args.get("event_id") == options.event:
            matched_open = args
            break
    matched_send = None
    for args in sends:
        if args.get("data", {}).get("nonce") != options.nonce:
            continue
        if options.reply_target and args.get("target") != options.reply_target:
            continue
        matched_send = args
        break

    missing = []
    if matched_open is None:
        missing.append("amg_open")
    if matched_send is None:
        missing.append("amg_send")
    result = {
        "ok": not missing,
        "session_files": len(files),
        "amg_open_calls": len(opens),
        "amg_send_calls": len(sends),
        "amg_open_matched": matched_open is not None,
        "amg_send_matched": matched_send is not None,
        "missing": missing,
    }
    print(json.dumps(result))
    return 0 if not missing else 1


if __name__ == "__main__":
    sys.exit(main())
