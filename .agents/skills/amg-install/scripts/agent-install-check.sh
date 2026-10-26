#!/usr/bin/env bash
# Exercises the commands SKILL.md prescribes against a throwaway gateway,
# temporary config roots, and a temporary state directory. It never touches the
# real AMG data directory or the user's harness configuration.
set -u

SKILL_DIR=$(cd "$(dirname "$0")/.." && pwd)
ROOT=$(git -C "$SKILL_DIR" rev-parse --show-toplevel 2> /dev/null || true)
if [ -z "${ROOT:-}" ]; then
  ROOT=$(cd "$SKILL_DIR/../../.." && pwd)
fi
TMP=$(mktemp -d "${TMPDIR:-/tmp}/amg-install-check.XXXXXX")
# Default: let the OS assign a free port instead of scanning for one and
# racing for the bind. An explicit AMG_CHECK_PORT is honored verbatim; the
# ownership gate below fails before any request is sent if it is not free.
if [ -n "${AMG_CHECK_PORT:-}" ]; then
  PORT=$AMG_CHECK_PORT
else
  PORT=0
fi
LISTEN="127.0.0.1:$PORT"
URL=""
BIN="$TMP/amg"
PID=""
PASS=0
FAIL=0
SKIP=0

pass() { printf 'PASS  %s\n' "$1"; PASS=$((PASS + 1)); }
fail() { printf 'FAIL  %s\n' "$1"; FAIL=$((FAIL + 1)); }
skip() { printf 'SKIP  %s\n' "$1"; SKIP=$((SKIP + 1)); }
have() { command -v "$1" > /dev/null 2>&1; }

# json EXPR FILE: evaluate EXPR with the parsed FILE bound to d, print its result.
json() {
  python3 -c "import json,sys;d=json.load(open(sys.argv[1]));$1" "$2"
}
is_ok() {
  json "$1" "$2" 2> /dev/null | grep -qx ok
}

cleanup() {
  if [ -n "$PID" ]; then kill "$PID" 2> /dev/null; wait "$PID" 2> /dev/null; fi
  rm -rf "$TMP"
}
trap cleanup EXIT

printf 'host: %s %s\n' "$(uname -s)" "$(uname -m)"
if have go; then
  printf 'go:   %s\n' "$(go version | awk '{print $3}')"
else
  fail "go toolchain present (a source build needs Go 1.27 or newer)"
fi
printf 'listen: %s\n' "$LISTEN"

if ! have python3; then
  printf 'python3 is required for the JSON assertions; run the commands from SKILL.md directly instead.\n' >&2
  exit 2
fi

if (cd "$ROOT" && go build -o "$BIN" ./cmd/amg); then
  pass "build amg from source"
else
  fail "build amg from source"
  exit 1
fi

if HELP=$("$BIN" help 2>&1); then
  pass "amg help exits 0"
else
  fail "amg help exits 0"
  exit 1
fi

"$BIN" serve --data-dir "$TMP/data" --listen "$LISTEN" --web-dir "$ROOT/web" \
  > "$TMP/serve.log" 2>&1 &
PID=$!

# The URL comes only from this process's own startup log, and only while the
# process is alive. Probing a pre-selected port would accept a foreign
# service's legitimate hello and then register a session on it.
URL=""
for _ in $(seq 1 40); do
  if ! kill -0 "$PID" 2> /dev/null; then break; fi
  URL=$(sed -n 's|^AMG listening \(http://[^ ]*\)$|\1|p' "$TMP/serve.log" 2> /dev/null | sed -n '1p')
  if [ -n "$URL" ]; then break; fi
  sleep 0.25
done

if [ -z "$URL" ] || ! kill -0 "$PID" 2> /dev/null; then
  fail "throwaway gateway reports its own live listen URL"
  if [ -n "${AMG_CHECK_PORT:-}" ]; then
    printf 'AMG_CHECK_PORT=%s: this check did not take ownership of that port (it may already be in use); no request was sent.\n' "$AMG_CHECK_PORT"
  fi
  sed -n '1,5p' "$TMP/serve.log"
  exit 1
fi

printf 'url: %s (owned by pid %s)\n\n' "$URL" "$PID"

if curl -fsS -o "$TMP/hello.json" "$URL/api/v1/hello" 2> /dev/null \
  && is_ok "print('ok' if d.get('name')=='amg' and d.get('mode')=='local' and d.get('protocol')=='1' else 'no')" "$TMP/hello.json"; then
  pass "hello reports name=amg mode=local protocol=1"
else
  fail "hello reports name=amg mode=local protocol=1"
  sed -n '1,5p' "$TMP/serve.log"
fi

# The session registration below must target this run's own gateway, still alive.
if ! kill -0 "$PID" 2> /dev/null; then
  fail "throwaway gateway alive before session registration"
  sed -n '1,5p' "$TMP/serve.log"
  exit 1
fi

SESSION="selfcheck-$(date +%s)-$$"
mkdir -p "$TMP/ws"
if "$BIN" connect --harness claude-code --session "$SESSION" --workspace "$TMP/ws" \
  --url "$URL" --output "$TMP/amg-mcp.json" > "$TMP/connect.json" 2> "$TMP/connect.err"; then
  pass "amg connect exits 0"
else
  fail "amg connect exits 0"
  sed -n '1,5p' "$TMP/connect.err"
fi

if is_ok "print('ok' if d.get('query_probe','').startswith('ok') and 'amg_apps' in d.get('tools',[]) else 'no')" "$TMP/connect.json"; then
  pass "connect report: query_probe ok and amg_apps in tools"
else
  fail "connect report: query_probe ok and amg_apps in tools"
fi

if is_ok "print('ok' if list(d.get('mcpServers',{}))==['amg'] else 'no')" "$TMP/amg-mcp.json"; then
  pass "generated MCP config declares the amg server"
else
  fail "generated MCP config declares the amg server"
fi

if "$BIN" tool amg_apps --session "$SESSION" --json '{}' --url "$URL" > "$TMP/tool.json" 2> "$TMP/tool.err"; then
  pass "amg tool amg_apps exits 0"
else
  fail "amg tool amg_apps exits 0"
  sed -n '1,5p' "$TMP/tool.err"
fi

if is_ok "print('ok' if isinstance(d,list) and all(isinstance(x,dict) and 'app' in x for x in d) else 'no')" "$TMP/tool.json"; then
  pass "amg_apps returns the app list"
else
  fail "amg_apps returns the app list"
fi

  if python3 - "$BIN" "$URL" "$SESSION" <<'PY'
import json, select, subprocess, sys

binary, url, session = sys.argv[1:4]
proc = subprocess.Popen(
    [binary, "mcp", "--url", url, "--session", session],
    stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    text=True, bufsize=1,
)

def send(message):
    proc.stdin.write(json.dumps(message) + "\n")
    proc.stdin.flush()

def recv():
    ready, _, _ = select.select([proc.stdout], [], [], 10)
    if not ready:
        return None
    line = proc.stdout.readline()
    return json.loads(line) if line.strip() else None

send({"jsonrpc": "2.0", "id": 1, "method": "initialize",
      "params": {"protocolVersion": "2025-06-18", "capabilities": {},
                 "clientInfo": {"name": "amg-install-check", "version": "0"}}})
init = recv()
send({"jsonrpc": "2.0", "method": "notifications/initialized"})
send({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}})
tools = [tool["name"] for tool in (recv() or {}).get("result", {}).get("tools", [])]
send({"jsonrpc": "2.0", "id": 3, "method": "tools/call",
      "params": {"name": "amg_apps", "arguments": {}}})
call = recv()
proc.stdin.close()
code = proc.wait(timeout=10)
server = (init or {}).get("result", {}).get("serverInfo", {}).get("name")
def app_list(payload):
    """The app list a tools/call returned, or None when it did not return one."""
    if not isinstance(payload, dict) or "error" in payload:
        return None  # top-level JSON-RPC error
    result = payload.get("result")
    if not isinstance(result, dict) or result.get("isError") is True:
        return None  # tool-level error: the bridge process can still exit 0
    for item in result.get("content") or []:
        if not isinstance(item, dict) or item.get("type") != "text":
            continue
        try:
            data = json.loads(item.get("text") or "")
        except (TypeError, ValueError):
            continue
        if isinstance(data, list) and all(
                isinstance(x, dict) and "app" in x for x in data):
            return data
    return None

apps = app_list(call)
print(f"mcp server={server} tools={len(tools)} "
      f"apps={'invalid' if apps is None else len(apps)} exit={code}")
ok = server == "amg" and "amg_apps" in tools and apps is not None and code == 0
sys.exit(0 if ok else 1)
PY
  then
    pass "stdio MCP initialize, tools/list, tools/call"
  else
    fail "stdio MCP initialize, tools/list, tools/call"
  fi

case "$HELP" in
  *"  doctor "*)
    "$BIN" doctor --json --url "$URL" --session "$SESSION" --data-dir "$TMP/data" \
      > "$TMP/doctor.json" 2> "$TMP/doctor.err"
    DOCTOR_EXIT=$?
    if [ "$DOCTOR_EXIT" -eq 0 ] || [ "$DOCTOR_EXIT" -eq 2 ]; then
      pass "amg doctor emits a diagnosis (exit $DOCTOR_EXIT)"
    else
      fail "amg doctor emits a diagnosis (exit $DOCTOR_EXIT)"
      sed -n '1,5p' "$TMP/doctor.err"
    fi
    if is_ok "print('ok' if d.get('schema')=='amg.doctor.v1' and d.get('gateway',{}).get('reachable') else 'no')" "$TMP/doctor.json"; then
      pass "doctor reports the gateway reachable"
    else
      fail "doctor reports the gateway reachable"
    fi
    if is_ok "print('ok' if d.get('summary',{}).get('fail')==0 else 'no')" "$TMP/doctor.json"; then
      pass "doctor summary.fail == 0"
    elif is_ok "print('ok' if [c for c in d['checks'] if c['status']=='fail'] and all(c['id']=='harness' for c in d['checks'] if c['status']=='fail') else 'no')" "$TMP/doctor.json"; then
      skip "doctor summary.fail == 0 (only the harness check fails: this machine has no harness installed)"
    else
      fail "doctor summary.fail == 0"
    fi
    ;;
  *) skip "amg doctor (not in this build; dependency on the doctor milestone)" ;;
esac

case "$HELP" in
  *"  integrations "*)
    if "$BIN" integrations --json --no-probe > "$TMP/integrations.json" 2> "$TMP/integrations.err" \
      && is_ok "print('ok' if d.get('schema')=='amg.integrations.v1' and d.get('integrations') else 'no')" "$TMP/integrations.json"; then
      pass "amg integrations --json --no-probe returns the registry"
    else
      fail "amg integrations --json --no-probe returns the registry"
      sed -n '1,5p' "$TMP/integrations.err"
    fi
    ;;
  *) skip "amg integrations (not in this build; dependency on the harness registry milestone)" ;;
esac

case "$HELP" in
  *"  setup "*)
    CFG="$TMP/cfg"
    STATE="$TMP/state"
    if "$BIN" setup claude-code --dry-run --json --config-root "$CFG" --state-dir "$STATE" \
      --url "$URL" > "$TMP/setup-dry.json" 2> "$TMP/setup-dry.err" \
      && is_ok "print('ok' if d.get('status')=='dry-run' and d.get('changes') else 'no')" "$TMP/setup-dry.json"; then
      pass "amg setup claude-code --dry-run reports planned changes"
    else
      fail "amg setup claude-code --dry-run reports planned changes"
      sed -n '1,5p' "$TMP/setup-dry.err"
    fi
    if "$BIN" setup claude-code --json --config-root "$CFG" --state-dir "$STATE" --url "$URL" \
      > "$TMP/setup.json" 2> "$TMP/setup.err" \
      && is_ok "print('ok' if d.get('status')=='installed' else 'no')" "$TMP/setup.json"; then
      pass "amg setup claude-code writes its owned entry"
    else
      fail "amg setup claude-code writes its owned entry"
      sed -n '1,5p' "$TMP/setup.err"
    fi
    if "$BIN" setup claude-code --json --config-root "$CFG" --state-dir "$STATE" --url "$URL" \
      > "$TMP/setup-again.json" 2>&1 \
      && is_ok "print('ok' if d.get('status')=='unchanged' else 'no')" "$TMP/setup-again.json"; then
      pass "second amg setup is idempotent (unchanged)"
    else
      fail "second amg setup is idempotent (unchanged)"
    fi
    if "$BIN" unsetup claude-code --json --config-root "$CFG" --state-dir "$STATE" \
      > "$TMP/unsetup.json" 2>&1 \
      && is_ok "print('ok' if d.get('status')=='removed' else 'no')" "$TMP/unsetup.json" \
      && [ ! -e "$CFG/.claude.json" ]; then
      pass "amg unsetup removes only the entry AMG owned"
    else
      fail "amg unsetup removes only the entry AMG owned"
    fi
    ;;
  *) skip "amg setup and amg unsetup (not in this build; dependency on the setup milestone)" ;;
esac

case "$HELP" in
  *"  config "*)
    if "$BIN" config mcp show --host claude-code --json --config-root "$TMP/cfg" --url "$URL" \
      > "$TMP/snippet.json" 2> "$TMP/snippet.err" \
      && is_ok "print('ok' if d.get('supported') and d.get('snippet') else 'no')" "$TMP/snippet.json"; then
      pass "amg config mcp show prints the fragment without writing"
    else
      fail "amg config mcp show prints the fragment without writing"
      sed -n '1,5p' "$TMP/snippet.err"
    fi
    ;;
  *) skip "amg config mcp show (not in this build; dependency on the setup milestone)" ;;
esac

printf '\n%d passed, %d failed, %d skipped\n' "$PASS" "$FAIL" "$SKIP"
[ "$FAIL" -eq 0 ]
