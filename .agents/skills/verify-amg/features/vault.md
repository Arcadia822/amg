# Credentials and settings (App vault)

People store, replace, reveal and revoke one App's credentials and settings from the source configuration page; plugin children only ever see them in their spawn environment.

## Sub-features

- `vault-metadata` lists names, kinds, env, revision and whether a value is stored. It never returns a value.
- `vault-write` stores a value from the input body/stdin only; the value never appears in a URL, a response body or a log.
- `vault-replace` writes against the revision the person saw; a stale revision is a conflict, not an overwrite.
- `vault-reveal` is a separate explicit action bound to the App page it was started from.
- `vault-revoke` leaves a tombstone revision, stops every plugin process that actually holds that App's values, and the next spawn re-resolves the environment.
- `vault-fail-closed` covers a missing/untrusted key, a tampered record and an unconfirmed commit: every read and write refuses instead of serving partial plaintext.

## How to get to it (user POV)

Choose 来源 with `[data-view="sources"]`, then an application using `[data-source-page="<app>"`>. The vault section renders with `凭据与设置（App vault · 只列元数据）`; rows expose `#vault-value-<name>`, `[data-vault-put]`, `[data-vault-reveal]`, `[data-vault-revoke]`, `[data-copy-vault]` and `[data-vault-hide]`. CLI: `amg vault list|put|reveal|revoke APP [NAME]` (each action validates its own positionals). HTTP: `GET /api/v1/apps/{app}/vault`, `PUT …/{name}` `{value, rev}`, `DELETE …/{name}` `{rev}`, `GET …/{name}/reveal`.

## Driving it with verify.py and browser

Preconditions:

- An owned gateway (`amg serve --data-dir <temp> --listen 127.0.0.1:0 --web-dir web`) and a plugin whose manifest declares two Apps with a credential of the same name (for the A/B race) plus a behavior whose dispatch authenticates to an owned local HTTP endpoint with the injected value.

Checks:

- Initial render: load `/`, require `[data-view="sources"]`, at least three views and an empty page-error log. A missing `receiverCreds` initialization throws on the first `render()` and leaves the page blank.
- Reveal race: on App A click `[data-vault-reveal="<name>"]`, then switch to App B with `[data-source-page="<app-b>"]` before the response lands (delay the page's reveal fetch to make the interleaving deterministic). Require: B's body never contains A's value, `S.vault.revealed` is empty, no `[data-copy-vault]` appears, and revealing B's own value shows B's value.
- Replace: fill `#vault-value-<name>`, click `[data-vault-put]`, require the row's `已保存 · rev N` to advance. The dispatch after it must authenticate with the new value (the previous child is stopped).
- Revoke: `tab.setDialogs("accept")`, click `[data-vault-revoke]`, require `未保存`, the hidden value to disappear, and the next dispatch to be refused with `<app>/<name> (<ENV>)` while a registered session stays active.
- CLI: `amg vault list APP` must reach the route with one positional; missing/extra positionals fail before any request.
- Fail-closed: with a wrong-but-valid-length `vault.key`, startup warns and the metadata route refuses; no surface names a value.

## Gotchas

Revoking is a local record and process decision; it does not revoke the upstream platform credential and cannot recall requests a child already sent. The reveal response is the one place a value legitimately appears in HTTP; never claim "zero HTTP hits" for it. A revoked name still holds its revision as a tombstone, so re-creating continues above it and a stale client cannot touch the new value. Do not install test plugins into a user's live instance, and never leave the master key or a value in evidence — fingerprint the header instead.
