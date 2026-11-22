# Sources, schemas and plugins

People inspect available event sources and manage plugins. Agents discover schema-governed fields, enums, templates, and bot channels before subscribing.

## Sub-features

- `source-list` shows built-in and third-party applications with current availability (`GET /api/v1/apps`, including disabled/uninstalled historical App entries). The compiled-in Apps are Inbox, Unrecognized, Task, and Timer (`plugin_id: builtin`) plus GitHub (`github`) and Linear (`linear`). Retired `agent_message` / `webhook` are absent from the live catalog, and their migrated events stay readable via the read-only `historical` archive (`Retained: true`). `GET /api/v1/plugins` always includes a synthetic `builtin` entry bundling `builtin`/`github`/`linear`. Notice the UI column grouping in Sources puts only `unrecognized`, `inbox`, and `historical` under `内置应用` and renders `task`/`timer` under `三方应用` (`GET /api/v1/apps` is authoritative).
- `catalog` (`amg_catalog`) and `/api/v1/tool-schemas` expose compiled JSON Schema 2020-12 fields, enums, templates, delivery rules, `capabilities`, and public `resources` (secret-free). `GET /api/v1/tool-schemas` serves a 16-byte SHA-256 `ETag` with `Cache-Control: no-cache`, returns `304 Not Modified` on matching `If-None-Match` (exact, comma-list, weak `W/"..."`, `*`), gzip-compresses bodies `>= 1024` bytes (`Vary: Accept-Encoding`), and invalidates on any plugin mutation (`publishMCP`).
- `validate` (`amg_validate`) validates typed `conditions` (`eq`, `in`, `exists`, `gte`, `lte`, `prefix`, mutually exclusive with `template_id`+`parameters`) against an enabled App's schema.
- `webhook` (`POST /webhook`, 8 MiB limit) strips credential/signature headers (`authorization`, `cookie`, `x-amg-*`, `*token*`, `*secret*`, `*signature*`, `*api-key*`, `*bearer*`), forces `source.verified=false` (no inbound signature verification), runs `RecognizeInbound`, and stages unclaimed (`no_plugin_claimed`) or invalid (`schema_invalid`) payloads into `unrecognized.received` (`amg.unrecognized.v1`) with lossless `payload_encoding` (`json`, `text`, or `base64`), deduplicating only on real delivery headers (`x-github-delivery`, `x-linear-delivery`, `x-delivery-id`, `x-hook-delivery`). `unrecognized` refuses `new-session` and defaults to `enable-notify: false` (`RetainedHistory: true`, readable via `scope=retained` without subscribing), though Core allows explicit `in-session` `enable-notify: true`.
- `plugin-lifecycle` installs, disables/enables, and uninstalls external plugins via `POST/PUT/DELETE /api/v1/plugins`, CLI (`amg plugin install|enable|disable|uninstall` — no `amg plugin list`), or Sources UI without deleting event history. Install commits declarations even when missing vault values prevent child spawn (allowing vault writes afterward).
- `bot-channels` Apps declaring capability `bot_channel` specify modes from `{core, thread, group, group_thread}`. `amg_channels` and `GET /api/v1/channels` separate provider `supported`/`modes` from per-`explicit-owner` resource `bound` and bidirectional `verified` receipts. Only `core` uses Core's claim/receipt pre-flight/commit contract.
- `behavior-results` dispatches selected `behaviors` (allowed in `in-session` mode only; refused in `new-session`) per event independently (`succeeded`/`failed`) without marking seen or deleting events. Results appear in `GET /api/v1/subscribers/{id}/behaviors` (`subscriberRead` returns 403 if a caller sends a mismatched `X-AMG-Session-ID`), event details, and `amg_open`, and are omitted from `<amg-active-subscriptions>` (counted under omitted policy).
- Task and Timer have dedicated docs ([Task](task.md), [Timer](timer.md)) and Go suites rather than `scripts/smoke.go` scenarios. Repository example plugins now include `sentry_app`, `slack_forwarder`, `tern_runtime`, `herdr_runtime`, `vercel_app`, and `channels/lark`.

## How to get to it (user POV)

Choose `.rail [data-view="sources"]`, pick an App or directory entry (`[data-source-page="github"]`, `[data-source-page="inbox"]`, `[data-source-page="plugins"]`, `[data-source-page="runtimes"]`, etc.). On `plugins`, `#plugin-path-inp` and `[data-install-plugin]` install plugins and `[data-toggle-plugin]` / `[data-delete-plugin]` manage them. Agents call `amg_catalog`, `amg_validate`, and `amg_channels`.

## Driving it with verify.py and browser

Preconditions:

- Launch, doctor, and seed an owned instance so `verify-receiver` is a known tool caller.
- For external plugins/Lark tests, require Go plus `examples/plugins/sentry_app`, `slack_forwarder`, `channels/lark`, etc.

Steps:

1. **Sources UI & Catalog/Validate:** Open `.rail [data-view="sources"]`, inspect `[data-source-page="github"]`, `[data-source-page="inbox"]`, and `[data-source-page="plugins"]` (`#plugin-path-inp`, `[data-install-plugin]`). Compare `GET /api/v1/apps` for `enabled`/`plugin_id`. Run `$H cli --run skill-proof -- tool amg_catalog --session verify-receiver --json '{"app_id":"github"}'` (`data.check_run.conclusion` declares `failure`), valid `$H cli ... amg_validate`, and invalid `--expect-exit 1 -- tool amg_validate ... "invalid-conclusion"`.
2. **`/api/v1/tool-schemas` ETag & gzip:** Fetch headers on `/api/v1/tool-schemas`: require strong `ETag` and `Cache-Control: no-cache`; assert `If-None-Match: $ETAG` and `If-None-Match: W/$ETAG` return HTTP `304` (0-byte body); assert `Accept-Encoding: gzip` returns `Content-Encoding: gzip`.
3. **`/webhook` header stripping, staging & `scope=retained`:** POST JSON to `/webhook` carrying `Authorization: Bearer secret` and `X-Hub-Signature-256: sha256=deadbeef`: require `app_id="unrecognized"`, `source.verified=false`, `data.reason="no_plugin_claimed"`, `data.payload_encoding="json"`, and both sensitive headers absent from `source.headers`. POST `text/plain` directly via `curl` and require `payload_encoding="text"`, then query via `amg_app` with `"scope":"retained"`.
4. **Plugin lifecycle & ETag invalidation:** Install `examples/plugins/sentry_app`: verify previous `$ETAG` now returns HTTP `200` with a **different** `ETag`. Disable, enable, and uninstall `sentry`: verify `GET /api/v1/plugins` lists `builtin` and drops `sentry`, while `GET /api/v1/apps` retains `sentry` with `enabled: false`. On an Eval browser tab, use `await tab.setDialogs('accept')` for uninstall dialogs and wait for the row to disappear before comparing API state.
5. **Downstream behaviors & `subscriberRead` scoping:** Configure `SLACK_WEBHOOK_URL` to a disposable HTTP sink returning `200` once and `503` once, install `slack_forwarder`, subscribe `verify-receiver` with `behaviors: ["slack_forward"]`, send 2 matching events, verify `GET /api/v1/subscribers/verify-receiver/behaviors` shows `succeeded` & `failed`, verify reading the failed event read-only leaves `seen=false`, and verify `GET /api/v1/subscribers/verify-receiver/behaviors` with `X-AMG-Session-ID: verify-sender` returns HTTP `403`.
6. **Targeted `scripts/smoke.go` scenarios:**
   ```sh
   go run ./scripts/smoke.go --gateway-bin ./bin/amg --repo . \
     --evidence-dir .amg/logs/verify-amg/sources-smoke \
     --scenario session.register,subscription.setup,webhook.ingest,catalog.schema,filter.strictness,plugin.external,historical.archive
   ```
   Require `webhook.*`, `catalog.*`, `schema.subscribe_input_contract`, `filter.*`, `plugin.*`, and `historical.archive` to pass. **Known smoke-side defect (verified live 2026-11-23):** `schema.catalog_refresh_on_install` (`scripts/smoke.go:7219` `subscribeAppBranch`) fails reporting empty `installed_values` because `amg_subscribe` schemas factor field constraints via `$defs`, while `installed_app`, `installed_paths`, `removed_app`, and `reinstalled_app` all reflect live install/uninstall updates.

## Lark setup and bot channels

- Use `amg lark setup` (`cmd/amg/lark.go`, RFC 8628 device flow against `/oauth/v1/app/registration`, `--no-wait` / `--device-code`) with an authorized test tenant and exclusive test app, verifying `configured` JSON, secret-free stdout, vault revisions, and enabled plugin; never run two long-connection consumers on one active user bot. Run `go test ./cmd/amg -run '^TestLarkSetup'` for the fake-platform CLI/OAuth protocol boundary.
- Compare `amg_channels` and `GET /api/v1/channels`: Lark declares `["core","thread","group","group_thread"]` (`supported: true`) and registers mode-gated tools (`lark_reply`, `lark_thread_open`, `lark_group_batch_fetch`, `lark_group_batch_decide`, `lark_group_reply`, `lark_group_escalate`). `bound` requires management binding to a stable owner; `verified` requires an actual inbound wake and matching reply receipt.
- For real channel proof, verify private-chat `lark_reply` (dedup idempotency, undelivered event refusal before platform calls), `lark_thread_open` (`thread` card routing), and customer-group flow per [the Lark plugin guide](../../../../examples/plugins/channels/lark/README.md).
- Run `(cd examples/plugins/channels && go test ./... -run 'TestAgentOpenChangesOnlyTheSourceMessagesReceipt|TestReadBeforeReceiveCannotRegressThePlatformMarker|TestReceiptRenderingRecoversFromPlatformRefusal|TestPlatformReadMarkerPreventsRegressionAfterCompaction|TestBotMessageNeverAcquiresHumanReceipt|TestFeishuResourceOwnerIntakeAndWorkerIsolation|TestCustomerGroupFeedbackAndAnnouncementEndToEnd|TestReplyTool')` for the fake-platform Go checks without claiming live tenant coverage.

## Gotchas

Generic Web-UI OAuth is not implemented; only `amg lark setup` implements Feishu/Lark RFC 8628 device authorization. `/webhook` performs no inbound signature verification (`source.verified=false` always) and strips credential/signature headers. Do not install example plugins into a user's live `.amg/data` gateway. Uninstall keeps historical source navigation entries and events intact (`disabled`), so prove uninstallation via `GET /api/v1/plugins`, not UI item disappearance.
