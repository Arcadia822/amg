#!/usr/bin/env bash
# Exercises the commands SKILL.md prescribes against a throwaway gateway,
# temporary client config, temporary host roots, and a temporary state
# directory. It never touches the real AMG data directory, the real client
# config, or the user's harness configuration.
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

# The caller's AMG environment would outrank the persisted client config and
# make every precedence assertion meaningless.
unset AMG_URL AMG_SESSION_ID AMG_HARNESS AMG_WORKSPACE AMG_TOKEN_FILE AMG_EXTENSION_SOURCE
export AMG_CLIENT_CONFIG="$TMP/client.json"
export AMG_SETUP_STATE_DIR="$TMP/state"
CLAUDE_ROOT="$TMP/hosts/claude"
OMP_ROOT="$TMP/hosts/omp"
CODEX_ROOT="$TMP/hosts/codex"
export CLAUDE_CONFIG_DIR="$CLAUDE_ROOT"
mkdir -p "$CLAUDE_ROOT" "$OMP_ROOT" "$CODEX_ROOT" "$TMP/ws"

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

printf 'url: %s (owned by pid %s)\n' "$URL" "$PID"
printf 'client config: %s\n\n' "$AMG_CLIENT_CONFIG"

if curl -fsS -o "$TMP/hello.json" "$URL/api/v1/hello" 2> /dev/null \
  && is_ok "print('ok' if d.get('name')=='amg' and d.get('mode')=='local' and d.get('protocol')=='1' else 'no')" "$TMP/hello.json"; then
  pass "hello reports name=amg mode=local protocol=1"
else
  fail "hello reports name=amg mode=local protocol=1"
  sed -n '1,5p' "$TMP/serve.log"
fi

# ---------------------------------------------------------------- connect <url>

if "$BIN" connect "$URL" --json > "$TMP/connect.json" 2> "$TMP/connect.err"; then
  pass "amg connect <url> exits 0"
else
  fail "amg connect <url> exits 0 (this build does not carry the install contract)"
  sed -n '1,8p' "$TMP/connect.err"
  printf '\n%d passed, %d failed, %d skipped\n' "$PASS" "$FAIL" "$SKIP"
  exit 1
fi

if [ -s "$AMG_CLIENT_CONFIG" ] && grep -Fq "$URL" "$AMG_CLIENT_CONFIG"; then
  pass "connect persisted the address in the client config"
else
  fail "connect persisted the address in the client config"
fi

hash_of() {
  python3 -c "import hashlib,sys;print(hashlib.sha256(open(sys.argv[1],'rb').read()).hexdigest())" "$1"
}
CONNECT_HASH=$(hash_of "$AMG_CLIENT_CONFIG" 2> /dev/null || true)
if "$BIN" connect "$URL" --json > "$TMP/connect-again.json" 2> "$TMP/connect-again.err" \
  && [ -n "$CONNECT_HASH" ] && [ "$(hash_of "$AMG_CLIENT_CONFIG" 2> /dev/null)" = "$CONNECT_HASH" ]; then
  pass "re-running connect with the same address is idempotent"
else
  fail "re-running connect with the same address is idempotent"
  sed -n '1,5p' "$TMP/connect-again.err"
fi

if is_ok "print('ok' if isinstance(d,dict) and (d.get('gateway') or {}).get('name')=='amg' else 'no')" "$TMP/connect.json"; then
  pass "connect report carries the gateway identity"
else
  fail "connect report carries the gateway identity"
  sed -n '1,12p' "$TMP/connect.json"
fi

# A connect that registered a session would make the "never invent identity"
# rule unverifiable here.
if curl -fsS "$URL/api/v1/subscribers" > "$TMP/subscribers.json" 2> /dev/null \
  && is_ok "print('ok' if d==[] else 'no')" "$TMP/subscribers.json"; then
  pass "connect registered no session"
else
  fail "connect registered no session"
  sed -n '1,5p' "$TMP/subscribers.json"
fi

# Verification happens before the write, so a failed connect leaves no file.
if AMG_CLIENT_CONFIG="$TMP/client-bad.json" "$BIN" connect http://127.0.0.1:1 --json \
  > "$TMP/connect-bad.json" 2> "$TMP/connect-bad.err"; then
  fail "failed connect exits non-zero"
else
  pass "failed connect exits non-zero"
fi
if [ ! -e "$TMP/client-bad.json" ]; then
  pass "failed connect persisted nothing"
else
  fail "failed connect persisted nothing"
fi

# ------------------------------------------------ preflight: the address

# AMG_URL and --url are unset above, so the preflight must find this throwaway
# gateway through the client config `connect` just wrote.
PREFLIGHT="$SKILL_DIR/scripts/deployment-preflight.py"
if python3 "$PREFLIGHT" > "$TMP/preflight.json" 2> "$TMP/preflight.err"; then
  pass "preflight exits 0"
else
  fail "preflight exits 0"
  sed -n '1,5p' "$TMP/preflight.err"
fi
if is_ok "g=d.get('gateway') or {};c=d.get('client_config') or {};print('ok' if g.get('url_source')=='persisted' and g.get('url')=='$URL' and c.get('read') is True and c.get('url')=='$URL' else 'no')" "$TMP/preflight.json"; then
  pass "preflight resolves the persisted address and names its source"
else
  fail "preflight resolves the persisted address and names its source"
  sed -n '1,40p' "$TMP/preflight.json"
fi

# The token file is the CLI's business: the preflight reports its path and
# never its contents.
PREFLIGHT_SECRET="preflight-check-token-$RANDOM-$RANDOM"
printf '%s\n' "$PREFLIGHT_SECRET" > "$TMP/preflight.token"
python3 -c "import json,sys;json.dump({'url':sys.argv[1],'token_file':sys.argv[2]},open(sys.argv[3],'w'))" \
  "$URL" "$TMP/preflight.token" "$TMP/client-token.json"
AMG_CLIENT_CONFIG="$TMP/client-token.json" python3 "$PREFLIGHT" \
  > "$TMP/preflight-token.json" 2> "$TMP/preflight-token.err" || true
if is_ok "c=d.get('client_config') or {};print('ok' if c.get('token_file')=='$TMP/preflight.token' and c.get('url')=='$URL' else 'no')" "$TMP/preflight-token.json" \
  && ! grep -Fq "$PREFLIGHT_SECRET" "$TMP/preflight-token.json" "$TMP/preflight-token.err"; then
  pass "preflight reports the token file path, never its contents"
else
  fail "preflight reports the token file path, never its contents"
  sed -n '1,20p' "$TMP/preflight-token.json"
fi

# A credential in the URL is rejected by reason, and the reason never quotes it.
python3 -c "import json,sys;json.dump({'url':'http://user:'+sys.argv[1]+'@127.0.0.1:1'},open(sys.argv[2],'w'))" \
  "$PREFLIGHT_SECRET" "$TMP/client-cred.json"
AMG_CLIENT_CONFIG="$TMP/client-cred.json" python3 "$PREFLIGHT" \
  > "$TMP/preflight-cred.json" 2> "$TMP/preflight-cred.err"
PERSISTED_RC=$?
if [ "$PERSISTED_RC" -eq 2 ] && grep -Fq configured_gateway_url_rejected "$TMP/preflight-cred.err" \
  && ! grep -Fq "$PREFLIGHT_SECRET" "$TMP/preflight-cred.json" "$TMP/preflight-cred.err"; then
  pass "preflight rejects a credential-bearing persisted URL without echoing it"
else
  fail "preflight rejects a credential-bearing persisted URL without echoing it"
  sed -n '1,20p' "$TMP/preflight-cred.json"
fi

# A persisted address keeps its path parameters. urllib splits the last
# segment's ";params" out of the path; dropping them would make the preflight
# probe a different instance than the address the CLI kept.
PARAMS_URL="$URL/amg;tenant=blue"
python3 -c "import json,sys;json.dump({'url':sys.argv[1]},open(sys.argv[2],'w'))" \
  "$PARAMS_URL" "$TMP/client-params.json"
AMG_CLIENT_CONFIG="$TMP/client-params.json" python3 "$PREFLIGHT" \
  > "$TMP/preflight-params.json" 2> "$TMP/preflight-params.err" || true
if is_ok "g=d.get('gateway') or {};print('ok' if g.get('url')=='$PARAMS_URL' else 'no')" "$TMP/preflight-params.json"; then
  pass "preflight keeps a persisted address's path parameters"
else
  fail "preflight keeps a persisted address's path parameters"
  sed -n '1,20p' "$TMP/preflight-params.json"
fi

# A persisted loopback address nobody answers is named as the address to
# restore; substituting the default port would split setup and doctor onto a
# gateway other than the one this flow selected.
DEAD_URL="http://127.0.0.1:1/amg;tenant=blue"
python3 -c "import json,sys;json.dump({'url':sys.argv[1]},open(sys.argv[2],'w'))" \
  "$DEAD_URL" "$TMP/client-dead.json"
AMG_CLIENT_CONFIG="$TMP/client-dead.json" python3 "$PREFLIGHT" \
  > "$TMP/preflight-dead.json" 2> "$TMP/preflight-dead.err" || true
if is_ok "g=d.get('gateway') or {};w=d.get('warnings') or [];print('ok' if d.get('decision')=='local_default' and g.get('url')=='$DEAD_URL' and any(x.startswith('persisted_loopback_target_not_answering') for x in w) else 'no')" "$TMP/preflight-dead.json"; then
  pass "preflight names a silent persisted loopback target as the address to restore"
else
  fail "preflight names a silent persisted loopback target as the address to restore"
  sed -n '1,40p' "$TMP/preflight-dead.json"
fi

python3 "$PREFLIGHT" --url "http://user:$PREFLIGHT_SECRET@127.0.0.1:1" \
  > "$TMP/preflight-flag.json" 2> "$TMP/preflight-flag.err"
FLAG_RC=$?
if [ "$FLAG_RC" -eq 2 ] && ! grep -Fq "$PREFLIGHT_SECRET" "$TMP/preflight-flag.json" "$TMP/preflight-flag.err"; then
  pass "preflight rejects a credential-bearing --url as a usage error"
else
  fail "preflight rejects a credential-bearing --url as a usage error (exit $FLAG_RC)"
  sed -n '1,5p' "$TMP/preflight-flag.err"
fi

# ------------------------------------------- setup: claude-code, omp, codex

# host_cycle HARNESS CONFIG_ROOT: dry-run, install, idempotent rerun. Returns
# non-zero only when the build cannot write that host at all.
host_cycle() {
  local h=$1 root=$2 report
  if ! "$BIN" setup "$h" --dry-run --json --config-root "$root" --state-dir "$TMP/state" \
    --extension-source "$ROOT/extensions" > "$TMP/setup-$h-dry.json" 2> "$TMP/setup-$h-dry.err"; then
    fail "amg setup $h --dry-run exits 0"
    sed -n '1,8p' "$TMP/setup-$h-dry.err"
    return 1
  fi
  if is_ok "print('ok' if d.get('status')=='dry-run' and d.get('changes') else 'no')" "$TMP/setup-$h-dry.json"; then
    pass "amg setup $h --dry-run reports planned changes"
  else
    fail "amg setup $h --dry-run reports planned changes"
    return 1
  fi
  if ! "$BIN" setup "$h" --json --config-root "$root" --state-dir "$TMP/state" \
    --extension-source "$ROOT/extensions" > "$TMP/setup-$h.json" 2> "$TMP/setup-$h.err"; then
    fail "amg setup $h writes its owned entry"
    sed -n '1,8p' "$TMP/setup-$h.err"
    sed -n '1,20p' "$TMP/setup-$h.json"
    return 1
  fi
  report=$(json "print(d.get('status'))" "$TMP/setup-$h.json" 2> /dev/null || true)
  if [ "$report" = "installed" ] || [ "$report" = "unchanged" ]; then
    pass "amg setup $h reports $report"
  else
    fail "amg setup $h reports installed (got ${report:-no-report}; a manual-only host does not satisfy this contract)"
    return 1
  fi
  if "$BIN" setup "$h" --json --config-root "$root" --state-dir "$TMP/state" \
    --extension-source "$ROOT/extensions" > "$TMP/setup-$h-again.json" 2> "$TMP/setup-$h-again.err" \
    && is_ok "print('ok' if d.get('status')=='unchanged' else 'no')" "$TMP/setup-$h-again.json"; then
    pass "second amg setup $h is idempotent (unchanged)"
  else
    fail "second amg setup $h is idempotent (unchanged)"
  fi
  return 0
}

CLAUDE_OK=0
OMP_OK=0
CODEX_OK=0

if host_cycle claude-code "$CLAUDE_ROOT"; then
  CLAUDE_OK=1
  CLAUDE_ENTRY="$CLAUDE_ROOT/.claude.json"
  if is_ok "e=d.get('mcpServers',{}).get('amg') or {}; print('ok' if e.get('type')=='stdio' and e.get('command') and any(a=='--url' for a in e.get('args',[])) and '$URL' in e.get('args',[]) else 'no')" "$CLAUDE_ENTRY"; then
    pass "installed claude-code entry runs amg mcp against the persisted address"
  else
    fail "installed claude-code entry runs amg mcp against the persisted address"
    sed -n '1,20p' "$CLAUDE_ENTRY"
  fi
  if is_ok "e=d.get('mcpServers',{}).get('amg') or {}; print('ok' if '--session-env' in e.get('args',[]) and 'CLAUDE_CODE_SESSION_ID' in e.get('args',[]) else 'no')" "$CLAUDE_ENTRY"; then
    pass "installed entry takes the session id from the host, not a literal"
  else
    fail "installed entry takes the session id from the host, not a literal"
  fi

  # The installed entry itself must complete the stdio handshake. The session
  # id is a throwaway stand-in for the id a real host exports from that same
  # variable; nothing here registers it on the user's behalf.
  SESSION="selfcheck-$(date +%s)-$$"
  if python3 - "$CLAUDE_ENTRY" "$SESSION" <<'PY'
import json, os, select, subprocess, sys

config_path, session = sys.argv[1:3]
entry = json.load(open(config_path))["mcpServers"]["amg"]
env = dict(os.environ)
env["CLAUDE_CODE_SESSION_ID"] = session
proc = subprocess.Popen(
    [entry["command"], *entry.get("args", [])],
    stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    text=True, bufsize=1, env=env,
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
    pass "installed entry completes initialize, tools/list, tools/call"
  else
    fail "installed entry completes initialize, tools/list, tools/call"
  fi
fi

if host_cycle omp "$OMP_ROOT"; then
  OMP_OK=1
  OMP_EXT="$OMP_ROOT/.omp/agent/extensions/amg"
  if [ -f "$OMP_EXT/package.json" ] && [ -f "$OMP_EXT/index.ts" ]; then
    pass "omp extension package installed where the host discovers it"
  else
    fail "omp extension package installed where the host discovers it"
  fi
  # The installed package must resolve its own relative imports; a partial copy
  # installs cleanly and fails only when the host loads it.
  if python3 - "$OMP_EXT" <<'PY'
import os, re, sys

root = sys.argv[1]
pattern = re.compile(r"""from\s+["'](\.{1,2}/[^"']+)["']""")
missing = []
for base, _, files in os.walk(root):
    for name in files:
        if not name.endswith(".ts"):
            continue
        path = os.path.join(base, name)
        for spec in pattern.findall(open(path, encoding="utf-8").read()):
            target = os.path.normpath(os.path.join(base, spec))
            candidates = [target]
            if target.endswith(".js"):
                candidates.append(target[:-3] + ".ts")
            candidates.append(target + ".ts")
            if not any(os.path.isfile(c) for c in candidates):
                missing.append(f"{os.path.relpath(path, root)} -> {spec}")
if missing:
    print("unresolved relative imports:")
    for line in missing:
        print("  " + line)
    sys.exit(1)
print("all relative imports resolve")
PY
  then
    pass "installed omp package resolves every relative import"
  else
    fail "installed omp package resolves every relative import"
  fi
fi

if host_cycle codex "$CODEX_ROOT"; then
  CODEX_OK=1
  if is_ok "print('ok' if any('config.toml' in (c.get('path') or '') for c in d.get('changes',[])) else 'no')" "$TMP/setup-codex.json"; then
    pass "codex setup records a config.toml member"
  else
    fail "codex setup records a config.toml member"
    sed -n '1,25p' "$TMP/setup-codex.json"
  fi
fi

# ------------------------------------------------------------- doctor, registry

"$BIN" doctor --json --harness claude-code --data-dir "$TMP/data" \
  > "$TMP/doctor.json" 2> "$TMP/doctor.err"
DOCTOR_EXIT=$?
if [ "$DOCTOR_EXIT" -eq 0 ] || [ "$DOCTOR_EXIT" -eq 2 ]; then
  pass "amg doctor runs with no session (exit $DOCTOR_EXIT)"
else
  fail "amg doctor runs with no session (exit $DOCTOR_EXIT)"
  sed -n '1,8p' "$TMP/doctor.err"
fi
if is_ok "print('ok' if d.get('schema')=='amg.doctor.v1' and (d.get('gateway') or {}).get('reachable') else 'no')" "$TMP/doctor.json"; then
  pass "doctor reports the persisted gateway reachable"
else
  fail "doctor reports the persisted gateway reachable"
fi
if is_ok "g=(d.get('gateway') or {}); print('ok' if (g.get('url') or '').rstrip('/')=='$URL'.rstrip('/') else 'no')" "$TMP/doctor.json"; then
  pass "doctor resolved the gateway from the persisted client config"
else
  fail "doctor resolved the gateway from the persisted client config"
  json "print((d.get('gateway') or {}).get('url'))" "$TMP/doctor.json" 2> /dev/null || true
fi
if is_ok "print('ok' if (d.get('summary') or {}).get('fail')==0 else 'no')" "$TMP/doctor.json"; then
  pass "doctor summary.fail == 0"
elif is_ok "f=[c['id'] for c in d['checks'] if c['status']=='fail']; print('ok' if f and all(i=='harness' for i in f) else 'no')" "$TMP/doctor.json"; then
  skip "doctor summary.fail == 0 (only the harness check fails: this machine has no harness installed)"
else
  fail "doctor summary.fail == 0"
  json "print([(c['id'], c['code']) for c in d['checks'] if c['status']=='fail'])" "$TMP/doctor.json" 2> /dev/null || true
fi

if "$BIN" integrations --json --no-probe > "$TMP/integrations.json" 2> "$TMP/integrations.err" \
  && is_ok "print('ok' if d.get('schema')=='amg.integrations.v1' and d.get('integrations') else 'no')" "$TMP/integrations.json"; then
  pass "amg integrations --json --no-probe returns the registry"
else
  fail "amg integrations --json --no-probe returns the registry"
  sed -n '1,5p' "$TMP/integrations.err"
fi

# ------------------------------------------------------------------- unsetup

for h in claude-code omp codex; do
  case "$h" in
    claude-code) HR=$CLAUDE_ROOT; OK=$CLAUDE_OK ;;
    omp) HR=$OMP_ROOT; OK=$OMP_OK ;;
    codex) HR=$CODEX_ROOT; OK=$CODEX_OK ;;
  esac
  if [ "$OK" -ne 1 ]; then
    skip "amg unsetup $h (setup did not install this host)"
    continue
  fi
  if "$BIN" unsetup "$h" --json --config-root "$HR" --state-dir "$TMP/state" \
    > "$TMP/unsetup-$h.json" 2> "$TMP/unsetup-$h.err" \
    && is_ok "print('ok' if d.get('status')=='removed' else 'no')" "$TMP/unsetup-$h.json"; then
    pass "amg unsetup $h removes only the entry AMG owned"
  else
    fail "amg unsetup $h removes only the entry AMG owned"
    sed -n '1,8p' "$TMP/unsetup-$h.err"
    cat "$TMP/unsetup-$h.json"
  fi
done

CLAUDE_ENTRY_REMOVED=1
if [ -e "$CLAUDE_ROOT/.claude.json" ] \
  && ! is_ok "print('ok' if 'amg' not in (d.get('mcpServers') or {}) else 'no')" "$CLAUDE_ROOT/.claude.json"; then
  CLAUDE_ENTRY_REMOVED=0
fi
if [ "$CLAUDE_ENTRY_REMOVED" -eq 1 ] \
  && [ ! -d "$OMP_ROOT/.omp/agent/extensions/amg" ] \
  && { [ ! -e "$CODEX_ROOT/config.toml" ] || ! grep -q 'mcp_servers.amg' "$CODEX_ROOT/config.toml"; }; then
  pass "unsetup left no AMG entry in any temporary host root"
else
  fail "unsetup left no AMG entry in any temporary host root"
fi

printf '\n%d passed, %d failed, %d skipped\n' "$PASS" "$FAIL" "$SKIP"
[ "$FAIL" -eq 0 ]
