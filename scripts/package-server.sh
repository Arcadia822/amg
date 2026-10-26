#!/usr/bin/env bash
# Package the AMG Linux server delivery bundles (linux/amd64 and linux/arm64).
# Produces self-contained tarballs containing the cross-compiled binary, web assets,
# systemd unit, Dockerfile, compose.yaml, default configuration, and operations documentation.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

# macOS stamps resource forks and extended attributes (e.g. com.apple.provenance) onto files.
# Left alone, cp emits ._* AppleDouble sidecars and tar writes pax xattr headers that Linux
# GNU tar reports as unknown extended header keywords. Keep the delivered archives clean.
export COPYFILE_DISABLE=1

# Drop xattr pax headers. --no-mac-metadata alone still records them on bsdtar, so try
# --no-xattrs first and fall back for older tar builds that do not know the flag.
TAR_METADATA_FLAG=""
for candidate in --no-xattrs --no-mac-metadata; do
    if tar -cf /dev/null "$candidate" --files-from /dev/null 2>/dev/null; then
        TAR_METADATA_FLAG="$candidate"
        break
    fi
done

OUTPUT_DIR=""
ARCH_ARG="amd64,arm64"
WEB_DIR=""
CONFIG_FILE=""
SYSTEMD_UNIT=""
VERSION_OVERRIDE=""

usage() {
    cat <<EOF
Usage: $(basename "$0") [OPTIONS]

Options:
  -o, --output-dir DIR      Output directory for packages (default: <repo>/dist/server)
      --arch ARCHES         Target architectures: amd64, arm64, or comma-separated (default: amd64,arm64)
      --web-dir PATH        Web assets directory (default: <repo>/web)
      --config-file PATH    Default config template (default: <repo>/config/amg.json)
      --systemd-unit PATH   Systemd service template (default: <repo>/packaging/systemd/amg.service)
      --version VERSION     Stamp an explicit version into the binary via internal/version ldflags (default: embedded git revision)
  -h, --help                Show this help
EOF
    exit 0
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        -o|--output-dir) OUTPUT_DIR="$2"; shift 2 ;;
        --arch) ARCH_ARG="$2"; shift 2 ;;
        --web-dir) WEB_DIR="$2"; shift 2 ;;
        --config-file) CONFIG_FILE="$2"; shift 2 ;;
        --systemd-unit) SYSTEMD_UNIT="$2"; shift 2 ;;
        --version) VERSION_OVERRIDE="$2"; shift 2 ;;
        -h|--help) usage ;;
        *) echo "unknown option: $1" >&2; usage ;;
    esac
done

if [[ -z "$OUTPUT_DIR" ]]; then
    OUTPUT_DIR="$REPO_ROOT/dist/server"
fi

if [[ -z "$OUTPUT_DIR" || "$OUTPUT_DIR" == "/" || "$OUTPUT_DIR" == "." ]]; then
    echo "refusing to use dangerous output directory: '$OUTPUT_DIR'" >&2
    exit 1
fi
mkdir -p "$OUTPUT_DIR"
OUTPUT_DIR="$(cd "$OUTPUT_DIR" && pwd)"

[[ -n "$WEB_DIR" ]] || WEB_DIR="$REPO_ROOT/web"
[[ -n "$CONFIG_FILE" ]] || CONFIG_FILE="$REPO_ROOT/config/amg.json"
[[ -n "$SYSTEMD_UNIT" ]] || SYSTEMD_UNIT="$REPO_ROOT/packaging/systemd/amg.service"

[[ -d "$WEB_DIR" ]] || { echo "web directory missing: $WEB_DIR" >&2; exit 1; }
[[ -f "$CONFIG_FILE" ]] || { echo "config file missing: $CONFIG_FILE" >&2; exit 1; }
[[ -f "$SYSTEMD_UNIT" ]] || { echo "systemd unit missing: $SYSTEMD_UNIT" >&2; exit 1; }

# Release builds must come from a clean commit: the Go toolchain stamps vcs.revision
# (and vcs.modified) into the binary so version.Get() can prove which head built it.
if git -C "$REPO_ROOT" rev-parse --is-inside-work-tree >/dev/null 2>&1 \
    && [[ -n "$(git -C "$REPO_ROOT" status --porcelain)" ]]; then
    echo "error: working tree is dirty; commit (or stash) first so the embedded vcs revision matches a real head" >&2
    git -C "$REPO_ROOT" status --short >&2
    exit 1
fi

# Default: strip symbols only, letting vcs build info carry the version. An explicit
# --version stamps internal/version via ldflags without faking build metadata.
LDFLAGS="-s -w"
if [[ -n "$VERSION_OVERRIDE" ]]; then
    LDFLAGS+=" -X github.com/arcadia/amg/internal/version.Version=$VERSION_OVERRIDE"
fi

IFS=',' read -ra ARCHES <<< "$ARCH_ARG"

echo "==> Packaging AMG Linux Server for: ${ARCHES[*]}"
mkdir -p "$OUTPUT_DIR"
SHA_FILE="$OUTPUT_DIR/SHA256SUMS"
rm -f "$SHA_FILE"

for ARCH in "${ARCHES[@]}"; do
    ARCH="$(echo "$ARCH" | tr -d ' ')"
    [[ -n "$ARCH" ]] || continue

    PKG_NAME="amg-server-linux-$ARCH"
    STAGING_DIR="$OUTPUT_DIR/$PKG_NAME"
    TARBALL="$OUTPUT_DIR/$PKG_NAME.tar.gz"

    echo "==> [$ARCH] Staging: $STAGING_DIR"
    rm -rf "$STAGING_DIR" "$TARBALL"
    mkdir -p "$STAGING_DIR/bin" "$STAGING_DIR/config" "$STAGING_DIR/systemd"

    echo "==> [$ARCH] Cross-compiling linux/$ARCH binary"
    (cd "$REPO_ROOT" && CGO_ENABLED=0 GOOS=linux GOARCH="$ARCH" go build -trimpath -ldflags "$LDFLAGS" -o "$STAGING_DIR/bin/amg" ./cmd/amg)
    chmod +x "$STAGING_DIR/bin/amg"

    # Guard: verify ELF header on compiled binary
    if ! head -c 4 "$STAGING_DIR/bin/amg" | grep -q $'\x7fELF'; then
        echo "error: compiled binary $STAGING_DIR/bin/amg is not an ELF binary" >&2
        exit 1
    fi

    echo "==> [$ARCH] Copying web assets and templates"
    cp -R "$WEB_DIR" "$STAGING_DIR/web"
    cp "$CONFIG_FILE" "$STAGING_DIR/config/amg.json"
    cp "$SYSTEMD_UNIT" "$STAGING_DIR/systemd/amg.service"
    cp "$REPO_ROOT/compose.yaml" "$STAGING_DIR/compose.yaml"
    # Package-scoped .dockerignore: the repo one excludes bin/, which would break COPY bin/amg below
    cat > "$STAGING_DIR/.dockerignore" <<'EOF'
dist/
EOF

    # Packaged Dockerfile uses pre-compiled binary
    cat > "$STAGING_DIR/Dockerfile" <<'EOF'
FROM alpine:3.21

RUN apk add --no-cache ca-certificates tzdata

RUN addgroup -S -g 1000 amg && adduser -S -u 1000 -G amg -h /var/lib/amg amg

RUN mkdir -p /var/lib/amg /etc/amg /opt/amg/web \
    && chown -R amg:amg /var/lib/amg

COPY bin/amg /usr/local/bin/amg
COPY web/ /opt/amg/web/
COPY config/amg.json /etc/amg/amg.json

USER amg
WORKDIR /var/lib/amg

EXPOSE 17890

VOLUME ["/var/lib/amg", "/etc/amg"]

HEALTHCHECK --interval=15s --timeout=5s --start-period=5s --retries=3 \
  CMD wget -q -O - http://127.0.0.1:17890/health || exit 1

ENTRYPOINT ["/usr/local/bin/amg"]
CMD ["serve", "--data-dir", "/var/lib/amg", "--config", "/etc/amg/amg.json", "--web-dir", "/opt/amg/web", "--listen", "0.0.0.0:17890"]
EOF

    # Packaged README documenting directories, loopback, HA boundaries, backup/restore
    cat > "$STAGING_DIR/README.md" <<EOF
# AMG Server ($ARCH)

Agent Message Gateway standalone Linux server delivery package for linux/$ARCH.

## 1. Directory Layout

The server requires three primary locations:

- **Data Directory** (\`--data-dir PATH\`, default in systemd/docker: \`/var/lib/amg\`, local: \`./data\`):
  Stores SQLite database (\`amg.db\`, \`amg.db-wal\`, \`amg.db-shm\`), embedded NATS JetStream event storage (\`jetstream/\`), plugin state (\`plugins.json\`), App state (\`apps/inbox.json\`), and any legacy \`management.key\` left by an earlier release (no longer read).
- **Configuration File** (\`--config FILE\`, default: \`/etc/amg/amg.json\`, local: \`./config/amg.json\`):
  Declarative JSON bootstrap for agents, subscriptions, and plugins.
- **Web Assets Directory** (\`--web-dir PATH\`, default: \`/usr/local/share/amg/web\` or \`./web\`):
  Static UI files served by the gateway.

## 2. Default Network Binding

AMG listens on loopback (\`127.0.0.1:17890\`) by default on the host.
It does not expose itself to public interfaces unless explicitly requested via \`--listen\`.
The packaged container image listens on \`0.0.0.0:17890\`; host exposure is controlled solely by the compose port mapping \`127.0.0.1:17890:17890\`.

### Authentication Boundary
AMG runs without authentication. \`GET /api/v1/hello\` reports \`name\`, \`version\`, \`protocol\`, \`mode\`, and the trusted-network stance; \`mode\` defaults to \`local\` and can be set via \`--mode local|hub\`.
Management and App operations rely on the trusted network boundary, so bind only on loopback or a private boundary (Tailscale, private LAN). A non-loopback \`--listen\` prints a startup warning.

## 3. High Availability (HA) Boundary

**High Availability (HA) is OUT OF SCOPE.**
AMG is designed as a single-node gateway. Event storage uses in-process embedded NATS JetStream with \`DontListen\` mode; it does not cluster across nodes. Multi-master replication or distributed failover is not supported.

## 4. Backup & Restore Procedures

### Precondition: Stop Service First
You MUST stop the AMG server before performing backup or restore operations.
Backing up a running service risks capturing inconsistent state between SQLite WAL checkpoint and JetStream sequence records.

### Complete Set Requirement
**NEVER backup only SQLite (\`amg.db\`).**
Event payloads reside exclusively in NATS JetStream (\`jetstream/\`). SQLite only contains metadata indexes and stream checkpoints. Restoring SQLite without JetStream corrupts event playback and loses payloads.

A valid backup MUST include the entire data directory:
- \`amg.db\`, \`amg.db-wal\`, \`amg.db-shm\`
- \`jetstream/\`
- legacy \`management.key\` if present from an earlier release (no longer read by the server)
- \`plugins.json\`
- \`apps/\` (including \`apps/inbox.json\`)

### Backup Command
\`\`\`bash
# 1. Stop service
systemctl stop amg  # or: docker compose stop amg

# 2. Archive data directory
tar -czf amg-backup-\$(date +%Y%m%d%H%M%S).tar.gz -C /var/lib/amg .

# 3. Start service
systemctl start amg  # or: docker compose start amg
\`\`\`

### Restore Command
\`\`\`bash
# 1. Stop service
systemctl stop amg  # or: docker compose down

# 2. Extract backup to data directory
tar -xzf amg-backup-*.tar.gz -C /var/lib/amg

# 3. Ensure permissions
chown -R amg:amg /var/lib/amg
chmod 700 /var/lib/amg
chmod 600 /var/lib/amg/apps/inbox.json /var/lib/amg/management.key 2>/dev/null || true

# 4. Start service
systemctl start amg
\`\`\`

## 5. Deployment Options

### Option A: Standalone Binary (Unprivileged)
\`\`\`bash
mkdir -p ./data
./bin/amg serve --data-dir ./data --config ./config/amg.json --web-dir ./web --listen 127.0.0.1:17890
\`\`\`

### Option B: Systemd Service (Manual Installation)
1. Copy binary: \`cp bin/amg /usr/local/bin/amg\`
2. Copy web assets: \`mkdir -p /usr/local/share/amg && cp -R web /usr/local/share/amg/web\`
3. Copy config: \`mkdir -p /etc/amg && cp config/amg.json /etc/amg/amg.json\`
4. Copy systemd unit: \`cp systemd/amg.service /etc/systemd/system/amg.service\`
5. Create user and directories:
   \`useradd -r -s /usr/sbin/nologin -d /var/lib/amg amg\`
   \`mkdir -p /var/lib/amg && chown -R amg:amg /var/lib/amg\`
6. Start service:
   \`systemctl daemon-reload && systemctl enable --now amg\`

### Option C: Docker / Compose
\`\`\`bash
docker compose up -d
\`\`\`
EOF

    # Strict exclusion check: ensure no private state or credentials leaked
    echo "==> [$ARCH] Verifying no private .amg, bin/ or tokens in staging"
    if find "$STAGING_DIR" -name ".amg" -o -name "*.token" -o -name "management.key" | grep -q .; then
        echo "error: forbidden private files detected in $STAGING_DIR" >&2
        exit 1
    fi

    if SIDECARS="$(find "$STAGING_DIR" -name '._*' -print -quit)" && [[ -n "$SIDECARS" ]]; then
        echo "error: macOS resource-fork sidecar in staging: $SIDECARS" >&2
        exit 1
    fi

    echo "==> [$ARCH] Creating tarball: $TARBALL"
    tar ${TAR_METADATA_FLAG:+"$TAR_METADATA_FLAG"} -czf "$TARBALL" -C "$OUTPUT_DIR" "$PKG_NAME"

    # Checksum calculation (portable across macOS shasum and Linux sha256sum)
    if command -v sha256sum >/dev/null 2>&1; then
        (cd "$OUTPUT_DIR" && sha256sum "$PKG_NAME.tar.gz" >> "$SHA_FILE")
    else
        (cd "$OUTPUT_DIR" && shasum -a 256 "$PKG_NAME.tar.gz" >> "$SHA_FILE")
    fi

    echo "==> [$ARCH] Built $TARBALL"
done

echo "==> Server packaging complete in: $OUTPUT_DIR"
cat "$SHA_FILE"
