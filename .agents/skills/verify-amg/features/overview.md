# Overview and Needs You projection

AMG Pad exposes a strictly read-only cross-project overview (`GET /api/v1/overview` and `[data-view="overview"]`) aggregating external Factory plugin thread state (`Needs You`, background coordinators, recent journal) alongside AMG persistent [Ops Groups](ops-group.md).

## Sub-features

- `readonly-projection` (`GET /api/v1/overview[?repo=<abs-path>]`) always returns `read_only: true` and renders zero dispatch, approval, or Stop mutation controls on the overview page.
- `graceful-degradation` checks `AppToolCatalog` for `factory_overview` (and `factory_heartbeat_repos`): when no Factory plugin is installed, `GET /api/v1/overview` returns HTTP 200 with `available: false`, `reason: "factory_plugin_not_installed"`, a non-empty `install_hint`, `headline: "Factory 插件未安装（仅展示 AMG 持久运维群）"`, and populated `ops_groups` (note that in this early degraded return path `query_repo` is not populated).
- `management-read-scope` executes `factory_heartbeat_repos` and `factory_overview` through `Core.ManagementReadScope` (`OperationID: "management.readonly"`), which allows `Store().Read` without a session while rejecting any write (`Publish`, `Subscribe`, `Store().Commit`, `Schedule`, `CancelSchedule`, `Prepare/Record/AbandonBotChannelReply`, `Cleanup`) with `core.ErrForbidden`.
- `repo-filtering` accepts `?repo=<path>` when `factory_overview` is available, setting `query_repo` and bypassing `factory_heartbeat_repos`, isolates per-repo errors into `projects[].error`, and caps `recent_journal` at 20 items.

## How to get to it (user POV)

Open AMG Pad and choose 总览 (`.rail [data-view="overview"]`, displaying the `totals.needs_you` badge when greater than 0). Operators inspect `.ov-page`, `.ov-pill.readonly`, `.ov-section.ov-degraded` (with `[data-copy-hint]`), `.ov-section.ov-needs`, `.ov-section.ov-waiting`, `.ov-section.ov-projects`, `.ov-section.ov-journal`, and `.ov-section.ov-ops`, filter by path via `form[data-overview-repo-form]` (`#ov-repo-inp`), and refresh via `[data-refresh-overview]`.

## Driving it with verify.py and browser

Preconditions: an owned run (`launch`, `doctor`). Upsert at least one Ops Group (`proj-ops`) so `.ov-section.ov-ops` has live rows to project.

1. **HTTP degraded baseline.** Query `GET /api/v1/overview` on the gateway without Factory installed: require HTTP 200, `read_only=true`, `available=false`, `reason="factory_plugin_not_installed"`, non-empty `install_hint`, and `proj-ops` present in `ops_groups`.
2. **Browser UI inspection.** In an owned browser tab at `instance.json`'s `url`, click `.rail [data-view="overview"]`. Require `section.page.ov-page`, `.ov-pill.readonly`, `.ov-section.ov-degraded`, `[data-copy-hint]`, and `.ov-section.ov-ops` displaying `proj-ops`, with no write/dispatch/stop action buttons. Fill `#ov-repo-inp`, submit `form[data-overview-repo-form]`, and click `[data-refresh-overview]`. Check whether the rendered "清除" button matches `[data-clear-overview-repo]`: see the known HTML attribute bug below and record its real DOM attributes rather than forcing `S.overview.repo`.
3. **Go acceptance suite for Factory aggregation and write refusal.** Run `go test ./internal/api -run TestOverview` to prove multi-repo aggregation, per-repo error isolation, `?repo=` scoping, and `ManagementReadScope` refusing `Publish`/`Subscribe`/`Store().Commit` with `ErrForbidden`.
4. **Cleanup.** Close browser tab/space and run `$H cleanup --run <run>`.

## Gotchas

- **Known product gap (verified live 2026-11-23):** In `web/app.js:1997`, the clear-repo button renders malformed HTML `<button class="btn" type="button" data-clear-overview-repo">` (a stray trailing `"` with no opening quote). Browsers parse the attribute name as `data-clear-overview-repo"` instead of `data-clear-overview-repo`, so `[data-clear-overview-repo]` does not match and clicking "清除" cannot fire `dataset.clearOverviewRepo` at `web/app.js:2269`. Record this step as failed for that product bug without modifying `web/app.js` during maintenance.
- `GET /api/v1/overview` lives alongside `/health` and `/api/v1/hello` on the trusted management boundary and never reads `events`/`notifications`/`seen` (those belong to [Event reading](event-reading.md)) nor creates `apps`/`subscriptions`. Notice also that on `Connect` view (`[data-view="connect"]`), a secondary CTA uses `data-view="sess"`, so always qualify rail navigation clicks with `.rail [data-view="..."]`.
