# amg specification

## Intent

Give an agent that meets AMG tasks the right tool choice without trial and error: read on demand, subscribe with the correct mode, wait without polling, message with the five-argument contract, and never treat delivery as completion.

## Scope

- Behavior only. The gateway keeps serving the full catalog; this skill does not reduce the advertised tool list and does not claim one.
- Start tier: `amg_apps`, `amg_app`, `amg_open`, `amg_send`, `amg_subscribe`, `amg_wait`.
- On demand, still served and explicitly callable: `amg_notifications`, `amg_clear`, `amg_subscriptions`, `amg_unsubscribe`, `amg_runtimes`, `amg_catalog`, `amg_validate`, and app tools such as `amg_inbox_create`.
- Covers the normal loop, `in-session` versus `new-session`, notify versus silent in both modes, the App's declared `delivery` defaults and explicit overrides, `amg_wait` versus host injection, missed-notification recovery scoped by the App's `retained_history` capability, and the `amg_send` contract.
- Does not document tools a future milestone may add (for example Task or completion tools). If a task names one, treat it as unavailable.

## Profile rule

Progressive disclosure is behavioral and discoverable. A server-side filter is rejected because plain stdio and HTTP MCP cannot call an unadvertised tool, which would make `amg_unsubscribe`, `amg_runtimes` and `amg_catalog` unreachable exactly when a journey needs them. `scripts/catalog_profile.py` groups the live catalog into a start tier and the rest, and reports drift; it never hides a tool.

## Evidence model

Use a live gateway. Confirm `GET /api/v1/tool-schemas` and MCP advertise the same list, the start tier and the on-demand tools are callable over CLI, `amg_send` keeps exactly five properties and three required keys, and an explicit `mode: "in-session"` with `enable-notify: false` raises badges without a notification or an automatic turn even when the App declares `new-session`/notify-on defaults. Confirm a silent `new-session` subscription (`enable-notify: false`) still creates a trigger and submits Runtime creation on a matching event, because notify controls notifications only. Also confirm an omitted `mode` or `enable-notify` takes the App's declared default instead of a fixed in-session/silent value, and that `amg_catalog` returns `delivery` (`modes`, `default_mode`, `default_notify`) and `retained_history` for capable Apps. Confirm `scope: "retained"` against an App without `retained_history` (for example `github`) is refused with 403 and `received` is the fallback. Record the gateway URL, session IDs and command output.

## Maintenance

Update `references/tool-tiers.md` and `scripts/catalog_profile.py` together when a served tool or the `amg_send` contract changes. Keep commands identical to the shipped CLI. Do not add a second rule language or a host-specific claim the extension does not make.
