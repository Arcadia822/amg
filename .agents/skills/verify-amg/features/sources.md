# Sources, schemas and plugins

People inspect available event sources and manage plugins. Agents discover schema-governed fields, enums and templates before subscribing.

## Sub-features

- `source-list` shows built-in and platform applications with current availability. After the FAC-23 cutover the compiled-in built-in sources are Inbox, the Unrecognized staging App, Task and Timer (`internal/plugin/registry.go` compiles all four with `plugin_id: builtin`; Timer and Task were added by FAC-51 and FAC-33 and are live Apps, not history). The removed agent_message/webhook Apps are gone from the catalog, and their stored events are readable only through the read-only `historical` archive. The web page's own grouping is narrower than `plugin_id: builtin`: it lists only `unrecognized`, `inbox` and `historical` under built-ins and renders `task`/`timer` with the third-party rows, so judge the App catalog from `/api/v1/apps`, not from which UI column a row lands in.
- `catalog` exposes authoritative fields, enums and templates.
- `validate` accepts legal rules and rejects invalid field/type/enum combinations.
- `webhook` recognizes platform events under their own Apps and stages every unclaimed (or claimed-but-invalid) request under the Unrecognized App with its failure reason and original bytes; staging never wakes a session.
- `plugin-lifecycle` installs, disables, enables and uninstalls external plugins without deleting event history.
- `behavior-results` dispatches selected downstream behaviors independently for in-session subscriptions and exposes each success/failure in event details and the subscriber's behavior-results API. Failure keeps the event unread and retained. Behaviors are not rendered in `<amg-active-subscriptions>`: the projection counts them as omitted policy instead of printing executable names.
- Task and Timer are separate source surfaces with their own tools and docs: see [Task](task.md) and [Timer](timer.md). Neither has a `scripts/smoke.go` scenario group yet — they were verified through their Go tests (`internal/api/task_journey_test.go`, `internal/api/timer_test.go`, `internal/taskapp`, `internal/timerapp`) — so a live source pass for them runs the production tools on the owned instance as those files describe, not a suite.

## How to get to it (user POV)

Choose 来源 with `[data-view="sources"]`, then an application using `[data-source-page]`. Plugin install uses `#plugin-path-inp` and `[data-install-plugin]`; installed entries expose `[data-toggle-plugin]` and `[data-delete-plugin]`. Agents call `amg_catalog` and `amg_validate`. CLI plugin management and `/webhook` are other production entry points.

## Driving it with verify.py and browser

Preconditions:

- Seed an owned instance so verify-receiver is a known tool caller.
- For external plugins, require the repository's examples/plugins/sentry_app, examples/plugins/slack_forwarder, examples/plugins/tern_runtime and examples/plugins/herdr_runtime plus Go.

- Click `[data-view="sources"]`; observe `[data-source-page]` values and choose the current GitHub item. Capture the source detail and shown event types.
- Run `$H cli --run skill-proof -- tool amg_catalog --session verify-receiver --json '{"app_id":"github"}'`. Require data.check_run.conclusion to declare failure among its enum values and retain the complete catalog response.
- Run `$H cli --run skill-proof -- tool amg_validate --session verify-receiver --json '{"app_id":"github","conditions":[{"path":"data.check_run.conclusion","op":"eq","value":"failure"}]}'`. Require valid=true.
- Repeat with value `invalid-conclusion` and require the recorded schema rejection. The helper treats any non-zero exit as a failure unless the expectation is declared, so write `$H cli --run skill-proof --expect-exit 1 -- tool amg_validate …` (helper flags before `--`) and keep the forwarded response as evidence. Do not suppress the expected failure.
- Run `$H http --run skill-proof --method POST --route /webhook --json '{"verification":"generic webhook"}'`. Require app_id=unrecognized, source.verified=false and `data.reason=no_plugin_claimed` with the original payload preserved. This path stores real disposable events. A non-JSON body cannot go through the helper: its `http` action parses `--json` as JSON. `curl` the recorded URL directly, then require `payload_encoding=text` with the body preserved instead of an HTTP rejection, and query the staged event through `amg_app` to keep the evidence in the run.
- For platform headers, recognition, template expansion, plugin lifecycle and captured forwarding side effects, run the existing full smoke with unique evidence-dir. Require relevant `webhook.*`, `catalog.*`, `schema.*` (including `schema.subscribe_input_contract`), `filter.*` and `plugin.*` checks. `amg_catalog` and `amg_validate` still take `app_id`/`conditions`/`template_id`; only subscription creation moved to the unified parameters.
- For downstream behavior proof, install the real `slack_forwarder` with a disposable local HTTP receiver configured through `SLACK_WEBHOOK_URL`. Subscribe with `behaviors:["slack_forward"]`, send matching events and capture the actual POSTs. Return 200 once and 503 once; query `GET /api/v1/subscribers/<session>/behaviors` for `succeeded`/`failed` results and read the failed event through the read-only detail route to require `seen=false`. `behaviors` is in-session only; rejection in new-session mode is a product contract, not a missing plugin.
- When changing plugin UI, drive installation/toggle/delete through the controls above in addition to CLI smoke. On an owned Eval browser tab, `await tab.setDialogs('accept')` handles the uninstall confirmation. Wait for the installed entry to disappear before comparing GET /api/v1/plugins and retained event detail; accepting a dialog does not mean the asynchronous DELETE has finished.

## Gotchas

Platform OAuth is not implemented. The gateway performs no inbound signature verification, so every `/webhook` admission is recorded with `source.verified=false` and a signature header proves nothing. Do not install example plugins into a user's live instance. The forwarding smoke uses a local receiving endpoint at the real HTTP plugin boundary; it must show the actual forwarded request and visible failure state. CLI validation is not proof that the source UI renders the catalog correctly.

Uninstall retains source metadata and event history, so a source navigation item can remain after its installed-plugin row is removed. Verify removal against the plugin directory/API, not the absence of that source item. Event details show per-behavior outcomes; reading them as a person must retain the event's unread state.
