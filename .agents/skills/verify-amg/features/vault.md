# Credentials and settings (App vault)

People store, replace, reveal and revoke one App's credentials and settings from the source configuration page; plugin children only ever see them in their spawn environment.

## Sub-features

- `vault-metadata` lists declared names (`credentials[]`/`settings[]`) and any orphaned records whose declaration disappeared. Fields include `app`, `name`, `kind`, `env`, `required`, `help`, `default`, `present`, `rev`, `updated_at`, `tombstone_rev`, and `kind_conflict`; optional fields can be omitted at their zero values. The metadata route never decrypts or returns stored values.
- `vault-write` stores a value from the input JSON body / CLI `--value-file` / non-TTY stdin only; the value never appears in a URL, a response body, or a log.
- `vault-replace` compares against `rev` (`0` = absent); a stale revision returns `409 Conflict`, never a blind overwrite.
- `vault-reveal` is a separate management action (`GET /api/v1/apps/{app}/vault/{name}/reveal`) bound in `web/app.js` to the open App page so navigating away drops in-flight reveals.
- `vault-revoke` writes a monotonic tombstone (`tombstone_rev`), stops every plugin host holding refs for that App (`vaultStale=true`), and re-resolves spawn environments on the next RPC.
- `vault-fail-closed` covers a missing/wrong `vault.key` (`ErrVaultSealed`/`ErrVaultCorrupt` -> HTTP `503`), tampered ciphertext, or unconfirmed commit (`ErrVaultOutcomeUnknown`): `amg serve` logs `WARNING: App vault unavailable (...)` and every read/write refuses instead of serving partial plaintext.
- `vault-injection` strips inherited `AMG_VAULT_*` names and manifest-declared env names before appending manifest `env`, setting defaults, and decrypted values; a missing `required` value keeps the child stopped and reports `<app>/<name> (<ENV>)` while commit-on-install still persists declarations so operators can populate values afterward.

## How to get to it (user POV)

Choose `.rail [data-view="sources"]`, then `[data-source-page="<app>"]`. The vault section renders `凭据与设置（App vault · 只列元数据）`; rows expose `#vault-value-<name>`, `[data-vault-put]`, `[data-vault-reveal]`, `[data-vault-revoke]`, `[data-copy-vault]`, and `[data-vault-hide]`. CLI: `amg vault list|put|reveal|revoke APP [NAME] [--url URL]`. HTTP: `GET /api/v1/apps/{app}/vault`, `PUT …/{name}` `{value, rev}`, `DELETE …/{name}` `{rev}`, `GET …/{name}/reveal`.

## Owned dual-App fixture

`scripts/fixtures/vault_dual_app/` is an owned test plugin fixture, not a product feature:

| Artifact | Fact |
|---|---|
| `plugin.json` | plugin `vault_dual_app`, `command: python3`, `args: ["fixture.py"]`, `behaviors: ["vault_fixture_dispatch"]`, no runtimes |
| App `vaulta` | credential `shared_secret` -> `VAULT_FIXTURE_A_SECRET` (required); setting `endpoint` -> `VAULT_FIXTURE_A_ENDPOINT`, default `http://127.0.0.1:18080/vault-fixture` |
| App `vaultb` | credential `shared_secret` -> `VAULT_FIXTURE_B_SECRET` (required); setting `endpoint` -> `VAULT_FIXTURE_B_ENDPOINT`, same default |
| `fixture.py` | stdio JSON-RPC 2.0 child: stamps `data.fixture = {normalized_by, secret:{sha256_prefix,length}}` and dispatches behavior JSON `{app, secret:{sha256_prefix,length}, ...}` to the App's configured endpoint |
| `endpoint.py` | local HTTP JSONL recorder writing `{path, headers, body}` per dispatch and answering `200` |

## Driving it with verify.py and browser

Preconditions: an owned run with `launch`, `doctor`, and `seed` (or explicit `session register` for `verify-receiver`) plus Python 3. `endpoint.py` listens on `18080` by default (pass `--port N` and update both Apps' `endpoint` setting if busy).

1. **Endpoint first.** Start `python3 .agents/skills/verify-amg/scripts/fixtures/vault_dual_app/endpoint.py --out .amg/logs/verify-amg/<run>/vault-endpoint.jsonl --port 18080` and wait for `200` on `GET http://127.0.0.1:18080/vault-fixture`. Keep it running until Step 11.
2. **Install and expect refusal.** `$H http --run <run> --method POST --route /api/v1/plugins --json '{"path":"<repo>/.agents/skills/verify-amg/scripts/fixtures/vault_dual_app"}' --expect-status 400`. Check `actions.jsonl` names both `vaulta/shared_secret (VAULT_FIXTURE_A_SECRET)` and `vaultb/shared_secret (VAULT_FIXTURE_B_SECRET)`.
3. **Metadata & built-in 404.** `$H http --run <run> --route /api/v1/apps/vaulta/vault` (`shared_secret` has `kind=credential`, `env=VAULT_FIXTURE_A_SECRET`, `required=true`, `present=false`; optional zero fields may be omitted). Verify `PUT /api/v1/apps/github/vault/webhook_secret` returns `404`.
4. **Store independent A/B values.** Write distinct secrets to `0600` files in `<run>/va1.txt` and `<run>/vb1.txt` and run `$H cli --run <run> -- vault put vaulta shared_secret --value-file <abs path> --rev 0` (repeat for `vaultb`).
5. **Trigger real work.** Using the registered `verify-receiver` session, subscribe to `vaulta` and `vaultb` with `"behaviors":["vault_fixture_dispatch"]` and publish `fixture.observed` events to `/api/v1/events`.
6. **Verify nested endpoint fingerprints.** In `vault-endpoint.jsonl`, require `path=="/vault-fixture"` at top level and `body.app`, `body.secret.sha256_prefix`, `body.secret.length` matching each stored secret's SHA-256 prefix/length.
7. **Reveal & A/B UI race.** Run `$H cli --run <run> -- vault reveal vaulta shared_secret` (`verify.py` stays silent on stdout and stores the SHA-256 fingerprint under `stdout` in `actions.jsonl`, fingerprinting all `vault reveal` stdout even if valid JSON). In browser, click `[data-vault-reveal="shared_secret"]` on `vaulta` and immediately switch to `[data-source-page="vaultb"]`, asserting no `<code>` displays A's value and `#vault-value-shared_secret` renders cleanly.
8. **Replace & CAS conflict.** Update `vaulta` to a new file `--rev 1` -> verify dispatch carries new fingerprint; repeat `--rev 1` via CLI (`--expect-exit 1`) and HTTP `PUT` (`--expect-status 409`).
9. **Revoke.** `$H cli --run <run> -- vault revoke vaulta shared_secret --rev 2` -> verify `GET /api/v1/apps/vaulta/vault` reports `present=false, tombstone_rev=3`, publishing `vaulta` fails `400`, `vaultb` remains `present=true, rev=1`, and `$H doctor --run <run>` still passes.
10. **Fail-closed on tampered key, then uninstall while running.** Stop the owned gateway (`PID` in `instance.json`), overwrite `<data_dir>/vault.key` with 32 random bytes (`0600`), start replacement `bin/amg serve --data-dir <data_dir> --listen 127.0.0.1:0 --web-dir web`, verify `WARNING: App vault unavailable` in its log and HTTP `503` on `GET /api/v1/apps/vaultb/vault`. **Before stopping that replacement gateway**, run `DELETE /api/v1/plugins/vault_dual_app` against its URL (once the gateway stops, plugin removal cannot run, and uninstalling beforehand would turn `vaultb` into `400 unknown app` before hitting `503`). Then stop the replacement PID cleanly.
11. **Cleanup.** Stop `endpoint.py`, assert in a local Python script (without printing secret bytes) that none of `va1.txt`/`vb1.txt`/`va2.txt` contents appear in `actions.jsonl` or `<data_dir>/vault/vault.json`, remove those temporary value files, and run `$H cleanup --run <run>`.

## Gotchas

`amg vault` reads `AMG_URL`/`--url` (default `http://127.0.0.1:17890`) and does not consult `~/.amg/client.json`. No MCP tool exposes vault secrets. Built-in source pages carry no vault section because built-in Apps declare no credentials or settings.
