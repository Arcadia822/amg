# Server deployment handoff (FAC-37 package)

Review copy of the host steps for a confirmed server deployment. The installing agent reviews these with the user; the user runs them. FAC-37 owns the canonical page ([server-packaging.md](https://github.com/Arcadia822/amg/blob/fac-37-server-packaging/docs/development/server-packaging.md); after merge it lives at `docs/development/server-packaging.md`), the unit `packaging/systemd/amg.service`, `compose.yaml`, `Dockerfile`, and the packaging script.

## Package layout

`make package-server` writes `dist/server/amg-server-linux-amd64.tar.gz` and `...arm64.tar.gz`. The tarball's only root entry is the package directory, so every file sits one level below the extraction point:

| Inside the tarball | Installed to |
|---|---|
| `amg-server-linux-amd64/bin/amg` | `/usr/local/bin/amg` |
| `amg-server-linux-amd64/web/` | `/usr/local/share/amg/web` |
| `amg-server-linux-amd64/config/amg.json` | `/etc/amg/amg.json` |
| `amg-server-linux-amd64/systemd/amg.service` | `/etc/systemd/system/amg.service` |
| `amg-server-linux-amd64/compose.yaml`, `Dockerfile` | build context for `docker compose` |

## Systemd

```sh
mkdir -p /opt/amg && tar -xzf amg-server-linux-amd64.tar.gz -C /opt/amg
PKG=/opt/amg/amg-server-linux-amd64
cp "$PKG/bin/amg" /usr/local/bin/amg
mkdir -p /usr/local/share/amg && cp -R "$PKG/web" /usr/local/share/amg/web
mkdir -p /etc/amg && cp "$PKG/config/amg.json" /etc/amg/amg.json
useradd -r -s /usr/sbin/nologin -d /var/lib/amg amg
mkdir -p /var/lib/amg && chown -R amg:amg /var/lib/amg && chmod 700 /var/lib/amg
cp "$PKG/systemd/amg.service" /etc/systemd/system/amg.service
systemctl daemon-reload && systemctl enable --now amg
curl -fsS http://127.0.0.1:17890/api/v1/hello   # require name=amg, mode, protocol=1
```

The unit binds `127.0.0.1:17890`. A non-loopback `--listen` is a separate, human-owned edit of that unit.

## Docker Compose

`compose.yaml` declares the named volume `amg-data` (explicit name, so no project prefix) at `/var/lib/amg`, mounts `./config` read-only at `/etc/amg`, and publishes only `127.0.0.1:17890`.

```sh
cd "$PKG" && docker compose up -d
curl -fsS http://127.0.0.1:17890/api/v1/hello
```

## Cold backup

Stop first. The data directory is one authority: `amg.db` with `-wal` and `-shm`, `jetstream/`, `plugins.json`, `apps/` including `apps/inbox.json`, `vault.key` (App vault master key), plus the `--config` file. `vault.key` and `apps/inbox.json` are 0600 secrets, so the archive and its config copy must be 0600 too; a source umask of 022 would otherwise publish them as 0644.

Systemd branch: data on the host under `/var/lib/amg`, config at `/etc/amg/amg.json`.

```sh
STAMP=$(date -u +%Y%m%dT%H%M%SZ)-$$; umask 077
OUT="$HOME/amg-backup-$STAMP.tar.gz"; CFG="$HOME/amg-config-$STAMP.json"
test ! -e "$OUT" && test ! -e "$CFG" || { echo "refusing to overwrite $OUT / $CFG" >&2; exit 1; }
systemctl stop amg
tar -czf "$OUT" -C /var/lib/amg .
cp /etc/amg/amg.json "$CFG"
chmod 600 "$OUT" "$CFG"
test -s "$OUT"
stat -c '%a %n' "$OUT" "$CFG"  # both 600 (GNU stat)
systemctl start amg
```

Docker branch: the data is the `amg-data` volume, not a host path, and the config is the `./config` bind mount. Stream the volume out through the product image's own `tar` so the container never writes to a host mount and the archive lands under the host user's umask. Run this block after `docker compose up -d` has built the image; it sets its own `PKG` and `STAMP`, so it works in a fresh shell.

```sh
# Adjust PKG to where you unpacked the delivery tarball.
PKG=/opt/amg/amg-server-linux-amd64
STAMP=$(date -u +%Y%m%dT%H%M%SZ)-$$; umask 077
OUT="$HOME/amg-backup-$STAMP.tar.gz"; CFG="$HOME/amg-config-$STAMP.json"
test ! -e "$OUT" && test ! -e "$CFG" || { echo "refusing to overwrite $OUT / $CFG" >&2; exit 1; }
cd "$PKG"
docker compose stop amg
docker run --rm --entrypoint tar -v amg-data:/data amg:latest -czf - -C /data . \
  | (umask 077; cat > "$OUT")
cp config/amg.json "$CFG"
chmod 600 "$OUT" "$CFG"
test -s "$OUT"
stat -c '%a %n' "$OUT" "$CFG"  # both 600 (GNU stat)
docker compose start amg
```

Each block sets its own `STAMP` (UTC second plus the shell's PID) and can be pasted into a fresh shell. The name is unique across runs inside the same second, and the `test ! -e` guard refuses an existing archive instead of silently overwriting it. Both blocks run on the target Linux host, where `stat -c` is GNU coreutils. On a macOS review machine the same check is `stat -f '%Lp %N' <file>`, and `systemctl`/`docker compose` only run for real on the server.

## Restore

Stop the service, extract the `amg-backup-*.tar.gz` you just wrote into `/var/lib/amg` (or stream it back into the `amg-data` volume with the same image), copy the matching `amg-config-*.json` back to `/etc/amg/amg.json` or `./config/amg.json`, then start and verify `/health` and `hello`. A SQLite-only restore loses every event body, and a sealed vault without `vault.key` cannot be repaired by re-keying.

## Boundaries

- Single node only: embedded JetStream does not replicate, so no HA, clustering, or shared data directory across hosts.
- Loopback stays the default. A tailnet or private-LAN listener has no authentication, so the private network is the whole boundary.
- These commands run on a real host. The installing agent reviews them; it never installs a daemon, opens a listener, or creates cloud resources.
