# Sources

- Linear FAC-29, "行为 Skill amg 与默认工具精简": the behavior skill and the tool-journey decision.
- `docs/research/2026-10-25-app-roadmap.md` sections 3.2 and M6: install and behavior skills are still missing; tool count is decided by the full install, discover, read and subscribe journey, not forced to six.
- `internal/api/tools.go` (`ToolSpecs`, `Definitions`): the served tool list and every argument contract.
- FAC-19 (`443a0693c99d7ec34043eac064110524729dd348` on `origin/main`): App `delivery` declarations (`modes`, `default_mode`, `default_notify`) are the single authority; omitted `mode`/`enable-notify` take the App defaults and an explicit `false` is preserved.
- `internal/model/model.go` and `internal/core/service.go`: the `AppDelivery` declaration and the subscription resolution that applies its defaults before validation.
- `docs/interfaces.md`「订阅与交付契约」: the published contract for App delivery declarations, in-session ownership and notification semantics.
- `internal/api/tools_test.go`: the wire behavior of the served definitions.
- `cmd/amg/connect.go` and `cmd/amg/main.go`: `amg tool`, `amg mcp`, and how the gateway definition list reaches a host.
- `extensions/omp/index.ts`: the extension long-poll on `amg_wait`, idle and busy injection, and the rule that silent subscriptions stay silent.
- `extensions/shared/hints.ts`: unread hints are counts only, fetched on a timer, never message bodies; the active-subscription block is a bounded projection of `amg_subscriptions` (in-session rows of the current session), never a second rule language.
- `docs/Architecture.md`, `docs/Product.md`, `docs/data-model.md`: progressive disclosure, seen semantics, notification best effort and retained history.
- `.agents/skills/verify-amg/features/*`: shipped CLI, MCP and Inbox behavior used to keep commands real.
- A local isolated gateway (`amg serve` on a temporary data directory, built from the merged `origin/main` that includes FAC-19) re-confirmed the live tool list, the CLI business calls, MCP discovery and the delivery semantics: `amg_catalog` returns `delivery` (`modes`/`default_mode`/`default_notify`) and `retained_history` (the `inbox` App true, `github` absent); an App declaring both modes with `default_mode: new-session` and `default_notify: true` rejected an omitted `mode` for lack of setup, stored an explicit `mode: in-session`/`enable-notify: false` subscription as silent (badge only), and delivered a notification when `enable-notify` was omitted; a silent `new-session` subscription still created a trigger and submitted `runtime.create_session` to a stub Runtime that launched a fresh session, proving notify controls notifications alone; `amg_app(scope: "retained")` against `github` returned `HTTP 403: app "github" does not retain history: forbidden`, while `received` was the working path; and `amg_app` rows carried `id`/`app_id`/`type`/`summary`/`received_at`/`state`, never `occurred_at`.
