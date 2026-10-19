#!/usr/bin/env bash
# Generate PNG and ICNS brand assets from canonical SVGs in web/brand.
# Can be run via Bun, Node, or an automated pipeline.
# Requirements: bun or node, and macOS iconutil (or sips).
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
WEB_BRAND="$REPO_ROOT/web/brand"

echo "==> Generating brand icon assets from $WEB_BRAND"
python3 "$SCRIPT_DIR/generate-brand-variants.py"
python3 "$SCRIPT_DIR/generate-brand-motion.py"

# We use bun or node to run the generator script
if command -v bun >/dev/null 2>&1; then
    JS_RUNNER="bun"
elif command -v node >/dev/null 2>&1; then
    JS_RUNNER="node"
else
    echo "Neither bun nor node found; cannot run asset generator" >&2
    exit 1
fi

"$JS_RUNNER" "$SCRIPT_DIR/render-brand-assets.js"

echo "==> Brand icon assets generation complete"
