#!/usr/bin/env bash
# Runs the install-completion roundtrip demonstration (FAC-30).
#
# One independent background program (amg demo run) delivers a nonce into the
# Inbox of the real Harness session under test. The session reads it through the
# App surface (amg_app + amg_open, which marks it seen), then answers the sender
# with amg_send. The background program verifies the reply carries this run's nonce
# and cleans up the two run-owned Inbox instances, the run-owned subscription and
# the receiver token files.
#
# Two host modes:
#   --host claude   launch a real Claude Code turn with a temporary --mcp-config
#                   (no user harness configuration is touched; the machine's
#                   existing model login is used) and let it perform the steps
#   --host manual   print the exact host steps for the requesting session to run
#                   with its own loaded AMG bridge (the install Skill's normal case)
#
# Without --url the script starts its own gateway on an OS-assigned loopback port
# with a temporary data directory, so a self-test never touches the real gateway's
# state or the user's ~/.amg directory.
set -u

HOST_MODE="manual"
URL=""
DATA_DIR=""
SESSION=""
WORKSPACE=""
STATE_DIR=""
TIMEOUT="180"
BIN=""
REPO=""
KEEP=0
NO_WAIT=0
HARNESS=""

usage() {
  cat <<'EOF'
usage: install-roundtrip-demo.sh [options]

  --host claude|omp|manual  who performs the session side (default: manual);
                         claude and omp launch a real model turn with a temporary
                         MCP configuration and the machine's existing login
  --url URL              use a running gateway; omit to start a throwaway one
  --data-dir DIR         gateway data directory (needed to close owned Inboxes;
                         defaults to the throwaway gateway's directory)
  --session ID           session under test (default: a fresh UUID)
  --harness ID           register a not-yet-registered session with this harness
  --workspace DIR        workspace for the registered session (default: --repo)
  --state-dir DIR        run state directory (default: a fresh temporary one)
  --timeout SECONDS      verified roundtrip deadline (default: 180)
  --bin PATH             amg binary (default: build into a temporary directory)
  --repo PATH            repository root (default: derived from this script)
  --no-wait              manual mode: print the host steps and return; observe
                         <state-dir>/run.json and the demo process yourself
  --keep                 keep the temporary directory and the throwaway gateway
EOF
}

while [ $# -gt 0 ]; do
  case "$1" in
    --host) HOST_MODE=$2; shift 2 ;;
    --url) URL=$2; shift 2 ;;
    --data-dir) DATA_DIR=$2; shift 2 ;;
    --session) SESSION=$2; shift 2 ;;
    --workspace) WORKSPACE=$2; shift 2 ;;
    --state-dir) STATE_DIR=$2; shift 2 ;;
    --timeout) TIMEOUT=$2; shift 2 ;;
    --harness) HARNESS=$2; shift 2 ;;
    --bin) BIN=$2; shift 2 ;;
    --repo) REPO=$2; shift 2 ;;
    --keep) KEEP=1; shift ;;
    --no-wait) NO_WAIT=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) printf 'unknown argument: %s\n' "$1" >&2; usage >&2; exit 2 ;;
  esac
done

case "$HOST_MODE" in
  claude|omp|manual) ;;
  *) printf -- '--host must be claude, omp or manual\n' >&2; exit 2 ;;
esac

if [ -z "$REPO" ]; then
  REPO=$(cd "$(dirname "$0")/.." && pwd)
fi
if [ ! -f "$REPO/go.mod" ]; then
  printf 'not an AMG checkout: %s\n' "$REPO" >&2
  exit 2
fi

TMP=$(mktemp -d "${TMPDIR:-/tmp}/amg-roundtrip.XXXXXX")
GW_PID=""
DEMO_PID=""
cleanup() {
  # A detached manual run keeps its own gateway alive: the demo process still has
  # to reach it when it cleans up. Everything else is owned by this script.
  if [ "$NO_WAIT" = "1" ]; then
    printf 'kept: %s (gateway pid %s, demo pid %s)\n' "$TMP" "$GW_PID" "$DEMO_PID"
    return
  fi
  if [ -n "$DEMO_PID" ]; then kill "$DEMO_PID" 2> /dev/null; wait "$DEMO_PID" 2> /dev/null; fi
  if [ -n "$GW_PID" ]; then kill "$GW_PID" 2> /dev/null; wait "$GW_PID" 2> /dev/null; fi
  if [ "$KEEP" = "0" ]; then rm -rf "$TMP"; else printf 'kept: %s\n' "$TMP"; fi
}
trap cleanup EXIT

json_get() { python3 -c "import json,sys;d=json.load(open(sys.argv[1]));print($1)" "$2"; }

if [ -z "$BIN" ]; then
  BIN="$TMP/amg"
  if ! (cd "$REPO" && go build -o "$BIN" ./cmd/amg); then
    printf 'failed to build amg\n' >&2
    exit 1
  fi
fi
if [ ! -x "$BIN" ]; then
  printf 'amg binary is not executable: %s\n' "$BIN" >&2
  exit 2
fi
if ! command -v python3 > /dev/null 2>&1; then
  printf 'python3 is required for the machine JSON assertions\n' >&2
  exit 2
fi

[ -n "$STATE_DIR" ] || STATE_DIR="$TMP/run"
mkdir -p "$STATE_DIR"

if [ -z "$SESSION" ]; then
  if command -v uuidgen > /dev/null 2>&1; then
    SESSION=$(uuidgen | tr '[:upper:]' '[:lower:]')
  else
    SESSION="demo-$(date +%s)-$$"
  fi
fi
[ -n "$WORKSPACE" ] || WORKSPACE="$REPO"

# A throwaway gateway owns its port, its data directory and its lifetime. Its URL
# comes only from its own startup log, never from a probe that could accept a
# foreign service.
if [ -z "$URL" ]; then
  DATA_DIR="$TMP/gateway"
  "$BIN" serve --data-dir "$DATA_DIR" --listen 127.0.0.1:0 --web-dir "$REPO/web" > "$TMP/serve.log" 2>&1 &
  GW_PID=$!
  for _ in $(seq 1 80); do
    if ! kill -0 "$GW_PID" 2> /dev/null; then break; fi
    URL=$(sed -n 's|^AMG listening \(http://[^ ]*\)$|\1|p' "$TMP/serve.log" 2> /dev/null | sed -n '1p')
    [ -n "$URL" ] && break
    sleep 0.25
  done
  if [ -z "$URL" ] || ! kill -0 "$GW_PID" 2> /dev/null; then
    printf 'throwaway gateway did not report a live listen URL\n' >&2
    sed -n '1,5p' "$TMP/serve.log" >&2
    exit 1
  fi
fi
if [ -z "$DATA_DIR" ]; then
  printf 'a gateway data directory is required to close the run-owned Inboxes; pass --data-dir\n' >&2
  exit 2
fi

printf 'gateway: %s\ndata:    %s\nsession: %s\nstate:   %s\n' "$URL" "$DATA_DIR" "$SESSION" "$STATE_DIR"

# In claude/omp mode this script registers the session itself, so the harness is
# named; in manual mode the session under test is already registered by its own
# host and must not be contradicted.
HARNESS_ARG=""
case "$HOST_MODE" in
  claude) HARNESS_ARG="--harness claude-code" ;;
  omp) HARNESS_ARG="--harness omp" ;;
esac
if [ -n "$HARNESS" ]; then
  HARNESS_ARG="--harness $HARNESS"
fi
"$BIN" demo run --url "$URL" --session "$SESSION" $HARNESS_ARG \
  --workspace "$WORKSPACE" --data-dir "$DATA_DIR" --state-dir "$STATE_DIR" \
  --timeout "${TIMEOUT}s" --json > "$TMP/final.json" 2> "$TMP/demo.err" &
DEMO_PID=$!

# Observe the run's own persisted state instead of sleeping a guessed interval.
AWAIT=""
for _ in $(seq 1 400); do
  if ! kill -0 "$DEMO_PID" 2> /dev/null; then break; fi
  if [ -f "$STATE_DIR/run.json" ]; then
    AWAIT=$(json_get "d.get('state','')" "$STATE_DIR/run.json" 2> /dev/null || true)
    [ "$AWAIT" = "awaitinghostread" ] && break
    case "$AWAIT" in
      replied|failed|timeout) break ;;
    esac
  fi
  sleep 0.1
done

if [ "$AWAIT" != "awaitinghostread" ]; then
  wait "$DEMO_PID" 2> /dev/null
  DEMO_PID=""
  printf 'the demonstration did not reach awaitinghostread; final report:\n'
  cat "$TMP/final.json" 2> /dev/null
  sed -n '1,5p' "$TMP/demo.err" >&2
  exit 1
fi

DELIVERY_TOKEN=$STATE_DIR/delivery.token
RECEIPT=$(json_get "d['receipt']['channel']" "$STATE_DIR/run.json")
NONCE=$(json_get "d['expected_nonce']" "$STATE_DIR/run.json")
EVENT=$(json_get "d['delivery_event_id']" "$STATE_DIR/run.json")

host_steps() {
  cat <<EOF
The AMG install demo delivered a nonce message to this session's Inbox.
Do exactly these steps with the AMG tools and do not invent ids:

1. amg_apps                      -> expect the inbox app to show an unread badge
2. amg_notifications             -> expect the notification for event $EVENT
3. amg_app {"app_id":"inbox"}    -> locate event $EVENT
4. amg_open {"event_id":"$EVENT"} -> read it; this marks it seen and clears the red dot
5. amg_send {"format":"amg.message.v1","target":"$RECEIPT",
             "title":"AMG install roundtrip reply",
             "content":"install demo reply nonce $NONCE",
             "data":{"nonce":"$NONCE"}}
   The reply must carry the nonce $NONCE exactly as its data.nonce.

The background program accepts only that reply and then closes the two demo
Inboxes; it never deletes events or touches your other subscriptions.
EOF
}
HOST_PROMPT="You are completing an AMG install verification. Use the amg MCP tools exactly as asked.
1. Call amg_apps and report the inbox unread badge.
2. Call amg_notifications and note the newest notification.
3. Call amg_app with {\"app_id\":\"inbox\"} and locate the install demo message (event $EVENT).
4. Call amg_open with {\"event_id\":\"$EVENT\"} to read it. This marks it seen and clears the red dot.
5. Read data.reply_to and data.nonce from that message, then call amg_send with:
   {\"format\":\"amg.message.v1\",\"target\":\"<data.reply_to>\",\"title\":\"AMG install roundtrip reply\",\"content\":\"install demo reply nonce <data.nonce>\",\"data\":{\"nonce\":\"<data.nonce>\"}}
Do not fabricate ids; use only what the tools return. Finish with a one-line summary."

case "$HOST_MODE" in
  manual)
    host_steps
    if [ "$NO_WAIT" = "1" ]; then
      printf '\nstate: %s\nrun:   %s\npid:   %s\n' "$STATE_DIR/run.json" "$TMP/final.json" "$DEMO_PID"
      DEMO_PID=""
      exit 0
    fi
    ;;
  claude)
    if ! command -v claude > /dev/null 2>&1; then
      printf 'claude is not installed, cannot run a real host turn\n' >&2
      exit 2
    fi
    MCP_CONFIG="$TMP/claude-mcp.json"
    rm -f "$MCP_CONFIG"
    if ! "$BIN" connect --harness claude-code --session "$SESSION" --workspace "$WORKSPACE" \
      --url "$URL" --token-file "$DELIVERY_TOKEN" --output "$MCP_CONFIG" > "$TMP/connect.json" 2> "$TMP/connect.err"; then
      printf 'amg connect failed:\n' >&2
      cat "$TMP/connect.err" >&2
      exit 1
    fi
    PROMPT="$HOST_PROMPT"
    if ! claude -p "$PROMPT" --mcp-config "$MCP_CONFIG" \
      --allowedTools "mcp__amg__amg_apps" "mcp__amg__amg_app" "mcp__amg__amg_open" "mcp__amg__amg_send" "mcp__amg__amg_notifications" \
      --session-id "$SESSION" --output-format json > "$TMP/claude.json" 2> "$TMP/claude.err"; then
      printf 'the real host turn failed:\n' >&2
      sed -n '1,10p' "$TMP/claude.err" >&2
    fi
    printf 'host transcript: %s\n' "$TMP/claude.json"
    ;;
  omp)
    if ! command -v omp > /dev/null 2>&1; then
      printf 'omp is not installed, cannot run a real host turn\n' >&2
      exit 2
    fi
    # A project-root .mcp.json is omp's own documented MCP location, so the host
    # reads the AMG bridge from a temporary workspace and the user's ~/.omp
    # configuration is untouched. The machine's existing model login is used: only
    # the session directory and the workspace are temporary.
    OMP_WS="$TMP/omp-workspace"
    mkdir -p "$OMP_WS" "$TMP/omp-sessions"
    cat > "$OMP_WS/.mcp.json" <<EOF
{
  "mcpServers": {
    "amg": {
      "command": "$BIN",
      "args": ["mcp", "--url", "$URL", "--session", "$SESSION", "--token-file", "$DELIVERY_TOKEN"]
    }
  }
}
EOF
    if ! omp -p "$HOST_PROMPT" --cwd "$OMP_WS" --auto-approve --no-extensions \
      --session-dir "$TMP/omp-sessions" > "$TMP/omp.txt" 2> "$TMP/omp.err"; then
      printf 'the real host turn failed:\n' >&2
      sed -n '1,10p' "$TMP/omp.err" >&2
    fi
    printf 'host transcript: %s\n' "$TMP/omp.txt"
    ;;
esac

wait "$DEMO_PID" 2> /dev/null
DEMO_STATUS=$?
DEMO_PID=""

printf '\nfinal report:\n'
cat "$TMP/final.json" 2> /dev/null
STATE=$(json_get "d.get('state','')" "$TMP/final.json" 2> /dev/null || true)
CLEAN=$(json_get "str(d.get('cleanup',{}).get('complete'))" "$TMP/final.json" 2> /dev/null || true)
if [ "$STATE" = "replied" ] && [ "$CLEAN" = "True" ]; then
  printf '\nROUNDTRIP VERIFIED: the session read the delivered nonce message and replied with the same nonce; the run-owned Inboxes are closed.\n'
  exit 0
fi
if [ "$STATE" = "replied" ]; then
  printf '\nroundtrip verified but cleanup is incomplete\n' >&2
  exit 4
fi
sed -n '1,5p' "$TMP/demo.err" >&2
printf '\nroundtrip NOT verified: state=%s (demo exit %s)\n' "$STATE" "$DEMO_STATUS" >&2
exit 1
