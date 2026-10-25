#!/bin/bash

# AMG session registration hook for Codex.
# Reads the SessionStart JSON payload from stdin and registers the session
# with the AMG gateway. Environment variables (AMG_URL, AMG_TRIGGER_ID, etc.)
# are inherited from the launch script.

payload=$(cat)
session_id=$(echo "$payload" | python3 -c "import sys, json; d = json.load(sys.stdin); print(d.get('session_id', ''))")

if [ -z "$session_id" ]; then
  exit 0
fi

if [ -z "$AMG_URL" ]; then
  exit 0
fi

curl -s -X POST "${AMG_URL}/api/v1/sessions" \
  -H "Content-Type: application/json" \
  -d "{
    \"id\": \"${session_id}\",
    \"trigger_id\": \"${AMG_TRIGGER_ID}\",
    \"runtime\": \"${AMG_RUNTIME_ID}\",
    \"harness\": \"${AMG_HARNESS}\",
    \"workspace\": \"${AMG_WORKSPACE}\"
  }" > /dev/null 2>&1

exit 0
