#!/usr/bin/env bash
# Package the AMG macOS host shell into a self-contained .app bundle.
# Requires only Apple Command Line Tools (clang, codesign) and a Go toolchain.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

OUTPUT_DIR=""
APP_NAME="AMG"
GATEWAY_BIN=""
WEB_DIR=""
SIGN_IDENTITY="-"

usage() {
    cat <<EOF
Usage: $(basename "$0") [OPTIONS]

Options:
  -o, --output-dir DIR      Directory that receives <APP_NAME>.app (default: <repo>/dist)
      --app-name NAME       Application bundle name (default: AMG)
      --gateway-bin PATH    amg binary to embed at Resources/bin/amg
                            (default: <repo>/bin/amg, built from ./cmd/amg if absent)
      --web-dir PATH        Web assets to embed at Resources/web (default: <repo>/web)
      --sign-identity ID    codesign identity (default: - for ad-hoc)
  -h, --help                Show this help
EOF
    exit 0
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        -o|--output-dir) OUTPUT_DIR="$2"; shift 2 ;;
        --app-name) APP_NAME="$2"; shift 2 ;;
        --gateway-bin) GATEWAY_BIN="$2"; shift 2 ;;
        --web-dir) WEB_DIR="$2"; shift 2 ;;
        --sign-identity) SIGN_IDENTITY="$2"; shift 2 ;;
        -h|--help) usage ;;
        *) echo "unknown option: $1" >&2; usage ;;
    esac
done

if [[ -z "$OUTPUT_DIR" ]]; then
    OUTPUT_DIR="$REPO_ROOT/dist"
fi

# Guard: only the predefined bundle path below OUTPUT_DIR is ever removed.
if [[ -z "$OUTPUT_DIR" || "$OUTPUT_DIR" == "/" || "$OUTPUT_DIR" == "." ]]; then
    echo "refusing to use output directory: '$OUTPUT_DIR'" >&2
    exit 1
fi
mkdir -p "$OUTPUT_DIR"
OUTPUT_DIR="$(cd "$OUTPUT_DIR" && pwd)"
APP_BUNDLE="$OUTPUT_DIR/$APP_NAME.app"

[[ -n "$WEB_DIR" ]] || WEB_DIR="$REPO_ROOT/web"

command -v codesign >/dev/null || { echo "codesign not found (install Command Line Tools)" >&2; exit 1; }
command -v clang >/dev/null || { echo "clang not found (install Command Line Tools)" >&2; exit 1; }

if [[ -z "$GATEWAY_BIN" ]]; then
    if [[ -x "$REPO_ROOT/bin/amg" ]]; then
        GATEWAY_BIN="$REPO_ROOT/bin/amg"
    elif [[ -d "$REPO_ROOT/cmd/amg" ]]; then
        echo "==> building gateway binary"
        mkdir -p "$REPO_ROOT/bin"
        (cd "$REPO_ROOT" && go build -o "$REPO_ROOT/bin/amg" ./cmd/amg)
        GATEWAY_BIN="$REPO_ROOT/bin/amg"
    fi
fi

[[ -n "$GATEWAY_BIN" && -x "$GATEWAY_BIN" ]] || { echo "gateway binary missing; pass --gateway-bin" >&2; exit 1; }
[[ -d "$WEB_DIR" ]] || { echo "web directory missing: $WEB_DIR" >&2; exit 1; }

CONTENTS="$APP_BUNDLE/Contents"
MACOS_DIR="$CONTENTS/MacOS"
RESOURCES="$CONTENTS/Resources"

echo "==> bundle: $APP_BUNDLE"
rm -rf "$APP_BUNDLE"
mkdir -p "$MACOS_DIR" "$RESOURCES/bin"

echo "==> building amg-mac"
(cd "$REPO_ROOT" && CGO_ENABLED=1 go build -trimpath -ldflags "-s -w" -o "$MACOS_DIR/amg-mac" ./cmd/amg-mac)
chmod +x "$MACOS_DIR/amg-mac"

echo "==> ensuring brand icon assets in web/brand"
if [[ -f "$REPO_ROOT/web/brand/AppIcon.icns" && -f "$REPO_ROOT/web/brand/amg-status-template.png" ]]; then
    echo "    brand assets already present"
elif [[ -x "$REPO_ROOT/scripts/generate-brand-assets.sh" ]]; then
    "$REPO_ROOT/scripts/generate-brand-assets.sh"
fi

echo "==> embedding gateway, web assets, and app icon"
cp "$GATEWAY_BIN" "$RESOURCES/bin/amg"
chmod +x "$RESOURCES/bin/amg"
cp -R "$WEB_DIR" "$RESOURCES/web"
if [[ -f "$WEB_DIR/brand/AppIcon.icns" ]]; then
    cp "$WEB_DIR/brand/AppIcon.icns" "$RESOURCES/AppIcon.icns"
fi
cat > "$CONTENTS/Info.plist" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>CFBundleDevelopmentRegion</key>
    <string>zh_CN</string>
    <key>CFBundleExecutable</key>
    <string>amg-mac</string>
    <key>CFBundleIdentifier</key>
    <string>com.arcadia.amg.mac</string>
    <key>CFBundleInfoDictionaryVersion</key>
    <string>6.0</string>
    <key>CFBundleName</key>
    <string>${APP_NAME}</string>
    <key>CFBundleDisplayName</key>
    <string>${APP_NAME}</string>
    <key>CFBundlePackageType</key>
    <string>APPL</string>
    <key>CFBundleShortVersionString</key>
    <string>0.1.0</string>
    <key>CFBundleVersion</key>
    <string>1</string>
    <key>LSMinimumSystemVersion</key>
    <string>13.0</string>
    <key>NSHighResolutionCapable</key>
    <true/>
    <key>NSPrincipalClass</key>
    <string>NSApplication</string>
    <key>CFBundleIconFile</key>
    <string>AppIcon</string>
    <key>CFBundleIconName</key>
    <string>AppIcon</string>
    <key>NSAppTransportSecurity</key>
    <dict>
        <key>NSAllowsLocalNetworking</key>
        <true/>
    </dict>
</dict>
</plist>
EOF
printf "APPL????" > "$CONTENTS/PkgInfo"

echo "==> signing with identity '$SIGN_IDENTITY'"
codesign --force --deep --sign "$SIGN_IDENTITY" "$APP_BUNDLE"
codesign --verify --deep --strict "$APP_BUNDLE"

echo "==> done: $APP_BUNDLE"
