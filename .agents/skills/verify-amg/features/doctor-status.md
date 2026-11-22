# Gateway diagnosis and caller status

Two read-only CLI commands answer two different questions. `amg doctor --json` diagnoses a gateway and exits non-zero when it finds a failure; `amg status --json` states who the caller is and what the gateway declares around it, with no verdicts at all. Neither is `verify.py`'s `doctor` action.

## Sub-features

- `doctor-report` prints `schema: amg.doctor.v1` with `generated_at`, `summary` (`ok`/`warn`/`fail`/`not_configured`/`unknown`), `gateway` (`url`, `reachable`, `supported_protocol`, plus `name`, `version`, `protocol`, `mode`, `trusted_network`, `error` when present), and 10 `checks[]` (`{id, status, code, detail, suggestion, facts?}` where `facts` is `omitempty`) in fixed construction order (`client.binding`, `client.credential`, `gateway`, `protocol`, `mode`, `config`, `harness`, `runtime`, `triggers`, `storage`).
- `doctor-statuses` are `ok`, `warn`, `fail`, `not_configured`, `unknown`. Only `fail` causes exit `2`.
- `doctor-exit`: `0` (all ok/warn/not_configured/unknown), `2` (ran diagnosis and at least one `fail`, full report still printed), `1` (bad flags, missing `--json`, unreadable `--token-file`). All URL userinfo is redacted.
- `doctor-checks`: `client.binding` (`~/.amg/client.json` / `AMG_CLIENT_CONFIG`; corrupt binding yields `fail`/`client.binding_invalid` without aborting `doctor`), `client.credential` (`not_configured` when absent on loopback URLs, **`warn`/`client.credential_missing`** on non-loopback URLs, `ok`/`client.credential_ready` when readable `0600`), `gateway`, `protocol`, `mode` (`local` or `hub`; `facts.mode`, while `trusted_network` lives only on top-level `gateway.trusted_network`), `config`, `harness`, `runtime`, `triggers`, `storage` (loopback + `--data-dir` only).
- `doctor-inputs`: `--url` (`AMG_URL` -> persisted binding -> `http://127.0.0.1:17890`), `--session` (`AMG_SESSION_ID`), `--harness` (`AMG_HARNESS`), `--config`, `--data-dir`, `--token-file` (`AMG_TOKEN_FILE` -> binding token only when URL matches binding), `--timeout` (default `5s`).
- `status-report` prints `schema: amg.status.v1` (no `generated_at`, accepts `--url`, `--session`, `--token-file`, `--timeout`, requires `--json`, exits `1` on corrupt binding when `--url`/`AMG_URL` is omitted and exits `0` even if gateway is unreachable). It always probes `/api/v1/hello` and `/api/v1/runtimes` first; without a session ID it skips `/api/v1/subscribers` and returns `identity.state = "no_identity"` (still reporting live `gateway` and `runtime` counts!). Otherwise `identity.state` is `active`, `ended`, `not_registered`, `not_a_session`, or `unverified` (when subscriber read fails). `runtime.known=false` omits counts on failure; otherwise `registered` counts all specs and `online` counts `enabled && online`.
- `health` (`GET /health` -> `{"ok":true}`) and `GET /api/v1/hello` (`{name, version, protocol, mode, trusted_network}`). Read-only overview projection (`GET /api/v1/overview`) is covered in [Overview](overview.md).

## How to get to it (user POV)

Operators run `bin/amg doctor --json` and callers run `bin/amg status --json`. Unlike `verify.py doctor` (which checks the owned PID, binary SHA-256, `/health`, and `/api/v1/tool-schemas` into `doctor.json`), product `doctor` diagnoses client bindings, gateway reachability, protocol compatibility, Runtimes, triggers, and disk usage.

## Driving it with verify.py

Preconditions: owned run with `launch`, `doctor`, and `seed`. Isolate ambient AMG config/env so the host's live `~/.amg/client.json` or session env never skews assertions:

```sh
env -u AMG_URL -u AMG_SESSION_ID -u AMG_HARNESS -u AMG_TOKEN_FILE AMG_CLIENT_CONFIG=.amg/logs/verify-amg/<run>/absent-client.json bin/amg ...
```

1. **Product doctor (loopback without vs with `--token-file`).** Run `doctor --json --url "$URL" --session verify-receiver --data-dir "$DATA"` **without** `--token-file`: require `schema=amg.doctor.v1`, all 10 checks, `summary` matching counts, exit `0`, `mode.facts.mode=="local"`, `client.binding`/`client.credential`/`config`/`runtime` = `not_configured`, `gateway`/`protocol`/`mode`/`triggers`/`storage` = `ok`, `harness` = `warn`/`harness.unknown_id`. Then repeat with `--token-file <run>/inbox.token`: require `client.credential` = `ok`/`client.credential_ready`. Omitting `--session` gives `unknown`/`triggers.no_identity`.
2. **Failure exit `2` vs invocation exit `1`.** Run `doctor --json --url http://127.0.0.1:1 --timeout 500ms` -> require exit `2` + JSON report (`gateway` `fail`, `summary.fail >= 1`). Run without `--json` -> exit `1` ("only --json"). Run `--token-file /nonexistent` -> exit `1` before probing.
3. **Storage cases.** Omitting `--data-dir` yields `unknown`/`storage.not_specified`; passing owned `$DATA` yields `ok`.
4. **All `status` identity states.** Under isolated env: no `--session` -> `state=no_identity, source=none, runtime.known=true`; `--session verify-receiver` -> `state=active, source=flag`; unknown ID -> `not_registered`; Agent ID (`amg agent set` ID) -> `not_a_session`; ended session -> `ended`; down gateway `http://127.0.0.1:1 --timeout 500ms --session verify-receiver` -> exit `0`, `state=unverified, runtime.known=false`; without `--json` -> exit `1`.
5. **Cleanup.** `$H cleanup --run <run>`.

## Gotchas

`amg doctor` and `amg status` are strictly read-only. Passing `--token-file` to loopback `doctor` produces `client.credential_ready` (`ok`), whereas omitting it on loopback yields `not_configured` (and `warn`/`client.credential_missing` on non-loopback URLs). Passing `--session` is mandatory when asserting `status` = `unverified` on a down gateway (omitting `--session` yields `no_identity`). Note `cmd/amg/main.go` top-level help omits `--token-file`/`--timeout` on `status` even though `cmd/amg/status.go` implements them.
