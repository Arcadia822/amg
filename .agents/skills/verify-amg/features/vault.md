# Credentials and settings (App vault)

People store, replace, reveal and revoke one App's credentials and settings from the source configuration page; plugin children only ever see them in their spawn environment.

## Sub-features

- `vault-metadata` lists every declared name with its kind, environment variable, `required` flag, help text, declared default, `present`, `rev`, `updated_at`, `tombstone_rev` and `kind_conflict`, plus any stored record whose declaration disappeared as an orphan. It never returns a value.
- `vault-write` stores a value from the input body/stdin only; the value never appears in a URL, a response body or a log.
- `vault-replace` writes against the revision the person saw; a stale revision is a conflict, not an overwrite.
- `vault-reveal` is a separate explicit action bound to the App page it was started from.
- `vault-revoke` leaves a tombstone revision, stops every plugin process that actually holds that App's values, and the next spawn re-resolves the environment.
- `vault-fail-closed` covers a missing/untrusted key, a tampered record and an unconfirmed commit: every read and write refuses instead of serving partial plaintext.
- `vault-injection` resolves declared values only at spawn time: inherited `AMG_VAULT_*` names and the manifest's own declared names are stripped first, then the manifest `env`, setting defaults and decrypted values are appended; a missing `required` value keeps the process stopped and reports `<app>/<name> (<ENV>)`.

## How to get to it (user POV)

Choose 来源 with `[data-view="sources"]`, then an application using `[data-source-page="<app>"]`. The vault section renders with `凭据与设置（App vault · 只列元数据）`; rows expose `#vault-value-<name>`, `[data-vault-put]`, `[data-vault-reveal]`, `[data-vault-revoke]`, `[data-copy-vault]` and `[data-vault-hide]`. CLI: `amg vault list|put|reveal|revoke APP [NAME]` (each action validates its own positionals; a value is accepted only from stdin or `--value-file`). HTTP: `GET /api/v1/apps/{app}/vault`, `PUT …/{name}` `{value, rev}`, `DELETE …/{name}` `{rev}`, `GET …/{name}/reveal`.

## Owned dual-App fixture

`scripts/fixtures/vault_dual_app/` is an owned plugin, not a product feature:

| Artifact | Fact |
|---|---|
| `plugin.json` | plugin `vault_dual_app`, `command: python3`, `args: ["fixture.py"]`, `behaviors: ["vault_fixture_dispatch"]`, no runtimes |
| App `vaulta` | credential `shared_secret` -> `VAULT_FIXTURE_A_SECRET` (required); setting `endpoint` -> `VAULT_FIXTURE_A_ENDPOINT`, default `http://127.0.0.1:18080/vault-fixture` |
| App `vaultb` | the **same** credential name `shared_secret` -> `VAULT_FIXTURE_B_SECRET` (required); setting `endpoint` -> `VAULT_FIXTURE_B_ENDPOINT`, same default |
| `fixture.py` | the real plugin child (stdio JSON-RPC 2.0). It answers `apps` with the manifest declarations, `normalize`s each event by stamping `data.fixture = {normalized_by, secret:{sha256_prefix,length}}` from that App's own environment variable, and `dispatch`es the behavior to that App's endpoint with the same fingerprint |
| `endpoint.py` | the owned HTTP endpoint. It records every dispatch body as JSONL and answers 200 |

The two Apps must use different environment variables even though the credential name is identical: `claimVaultEnv` reserves one environment name per manifest, so a second claim for the same name fails the install with `already used by app …`. That is a manifest rule, not a vault regression.

Only fingerprints leave the child and the endpoint, so the evidence never contains a stored value.

## Driving it with verify.py and browser

Preconditions: an owned run (`launch`, `doctor`) and Python 3. `endpoint.py` listens on 18080 by default; pass `--port N` and store both Apps' `endpoint` setting if that port is taken.

1. **Endpoint first.** `python3 .agents/skills/verify-amg/scripts/fixtures/vault_dual_app/endpoint.py --out .amg/logs/verify-amg/<run>/vault-endpoint.jsonl --port 18080`. Readiness is the `listening http://127.0.0.1:18080/vault-fixture` line followed by an HTTP health check. Keep it running through rotation and stop it during cleanup. `--once N` is only for a shorter run whose final request count is known; `--once 2` would stop before the rotation proof below.
2. **Install and expect the refusal.** `$H http --run <run> --method POST --route /api/v1/plugins --json '{"path":"<repo>/.agents/skills/verify-amg/scripts/fixtures/vault_dual_app"}' --expect-status 400`. The body must name both absent required values (`vaulta/shared_secret (VAULT_FIXTURE_A_SECRET)` and `vaultb/shared_secret (VAULT_FIXTURE_B_SECRET)`) and `/api/v1/plugins` must show the plugin installed with its error, declarations published and no running child.
3. **Metadata before values.** `$H http --run <run> --route /api/v1/apps/vaulta/vault` must list `shared_secret` with `kind=credential`, `env=VAULT_FIXTURE_A_SECRET`, `required=true`, `present=false`, plus the `endpoint` setting with its default. `vaultb` must show its own env. No response may contain a value.
4. **Store two different values.** Generate them in the shell, write each to a private file under the evidence directory, and never pass a value as an argument: `$H cli --run <run> -- vault put vaulta shared_secret --value-file <abs path> --rev 0` then the same for `vaultb`. Each answer is metadata with `present=true rev=1`; both Apps hold the same *name* at an independent revision.
5. **Trigger real work.** `$H cli --run <run> -- tool amg_subscribe --session verify-receiver --json '{"app":"vaulta","filters":[{"path":"type","op":"eq","value":"fixture.observed"}],"behaviors":["vault_fixture_dispatch"],"enable-notify":false}'`, then publish `{"app_id":"vaulta","type":"fixture.observed","data":{"text":"vault ab"}}` to `/api/v1/events`; repeat for `vaultb` with its own subscription.
6. **Independent effects.** Require two records in `vault-endpoint.jsonl`, each with `app`, `path=/vault-fixture` and `secret.sha256_prefix`/`length` equal to `sha256(<the value stored for that App>)[:12]` and its length; and the stored events' `data.fixture.normalized_by` equal to the emitting App. Both show the child process resolved the same-named credential per App.
7. **Reveal and the A/B race.** CLI reveal prints a bare value, so the helper records only `stdout_fingerprint` (`$H cli --run <run> -- vault reveal vaulta shared_secret`); compare that fingerprint with the value you stored. For the page, click `[data-vault-reveal="shared_secret"]` on App A and switch to App B (`[data-source-page="vaultb"]`) before the response lands; require B's body to contain no `<code>` holding A's value, no `[data-copy-vault]`, that `#vault-value-shared_secret` still exists, and that revealing B's own value shows B's. Assert on the DOM, not on `S.vault.revealed`: the page must not be driven through its internals.
8. **Replace and stale conflict.** `$H cli --run <run> -- vault put vaulta shared_secret --value-file <new file> --rev 1` must answer `rev=2`, and the next `vaulta` dispatch must carry the new fingerprint (the revoke/put path stopped the old child, so the restart re-resolved it). Repeating `--rev 1` must be refused: `$H cli --run <run> --expect-exit 1 -- vault put vaulta shared_secret --value-file <file> --rev 1` (helper flags go **before** `--`, everything after it is forwarded to `amg`), or the same PUT through `$H http --run <run> --method PUT --route /api/v1/apps/vaulta/vault/shared_secret --json '{"value":"…","rev":1}' --expect-status 409`.
9. **Revoke.** `$H cli --run <run> -- vault revoke vaulta shared_secret --rev 2` must answer tombstone `rev=3`; `$H http --run <run> --route /api/v1/apps/vaulta/vault` then reports `present=false` with `tombstone_rev=3`. The fixture's child holds both Apps' required values, so revoking A stops it and subsequent calls requiring that child refuse with missing `vaulta/shared_secret (VAULT_FIXTURE_A_SECRET)`. B's stored metadata remains `present=true rev=1`; this does not prove B can still dispatch. Registered sessions remain active, and `$H doctor --run <run>` must still pass.
10. **Fail-closed.** This needs a second `bin/amg serve` on the *same* data directory, which `launch` cannot do (it always creates a fresh scratch): stop the owned gateway, overwrite `<data-dir>/vault.key` with 32 random bytes at mode 0600, start `bin/amg serve --data-dir <data-dir> --listen 127.0.0.1:0 --web-dir web` yourself and record its PID. There must be at least one non-tombstone record first (step 4), because an empty vault with a wrong key is indistinguishable from a fresh one and would report `ready` for the wrong reason. Require the `WARNING: App vault unavailable` startup line, `503` from `/api/v1/apps/vaultb/vault`, and no surface naming a value. Stop that process with its recorded PID.
11. **Cleanup.** Preserve the endpoint records and metadata, then uninstall `vault_dual_app` through its production plugin route and stop the owned endpoint. Before deleting the private value files, read their contents in a local script and assert they are absent from `actions.jsonl`; print only the comparison result, never the values. Delete those files, then `$H cleanup --run <run>` and require `gateway_stopped=true`/`scratch_removed=true` with evidence still present.

## Gotchas

Revoking is a local record and process decision; it does not revoke the upstream platform credential and cannot recall requests a child already sent. The reveal response is the one place a value legitimately appears in HTTP; never claim "zero HTTP hits" for it. A revoked name still holds its revision as a tombstone, so re-creating continues above it and a stale client cannot touch the new value. Do not install test plugins into a user's live instance, and never leave the master key or a value in evidence: fingerprint the header instead. The helper's vault handling is what makes that true - `http` fingerprints `value` and `token` in both the request body and the response, and `cli` records non-JSON stdout (a revealed value) as a fingerprint only. A renamed or removed declaration leaves an orphan record in the metadata view; it is never hidden.

The built-in source pages carry no vault section: no built-in App declares credentials or settings, and GitHub/Linear no longer declare `webhook_secret` at all (writing that name returns 404). A live vault proof therefore always needs an installed plugin that declares one - `scripts/fixtures/vault_dual_app` here, or the real `examples/plugins/channels/lark`, whose install deliberately reports "installed, but its process did not start" until its required value is stored.
