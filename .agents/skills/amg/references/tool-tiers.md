# Tool tiers and contracts

The gateway serves one tool list at `GET /api/v1/tool-schemas`. Stdio `amg mcp`, the HTTP MCP endpoint, `amg connect` and every host extension derive from it. This page groups that list into a start tier and an on-demand tier so an agent keeps its working set small without losing access.

## The profile

- **Core** (start tier): `amg_apps`, `amg_app`, `amg_open`, `amg_send`, `amg_subscribe`, `amg_wait`. These cover discovery, reading, dispatch and messaging in the normal loop.
- **On-demand** (everything else the gateway serves): `amg_notifications`, `amg_clear`, `amg_subscriptions`, `amg_unsubscribe`, `amg_runtimes`, `amg_session_facts`, `amg_channels`, `amg_catalog`, `amg_validate`, plus installed app tools such as `amg_inbox_create`.
- The on-demand set is derived from the live catalog, not from a second hard-coded list. A plugin that adds a tool lands on demand automatically.
- The profile is configurable: `scripts/catalog_profile.py --core ...` accepts a different start set, and `--profile core|on-demand|all` selects what to print.

## Why the catalog is never filtered

A tool that is not advertised over MCP cannot be called over MCP. Plain stdio and HTTP MCP have no "hidden but invocable" mode, so a server-side filter would make these tools unreachable exactly when a journey needs them:

- `amg_runtimes` is required before a `new-session` subscription can name a valid runtime.
- `amg_unsubscribe` is required to cancel a subscription whose work is done.
- `amg_catalog` and `amg_validate` are required to discover and check strict `eq`/`in` filters.
- `amg_channels` is required to tell a provider declaration, an owner binding and a recorded exchange apart before choosing a reply lane.
- `amg_session_facts` is required before a resumed session trusts its own liveness, owner or endpoint.

Progressive disclosure is therefore behavioral and discoverable, not a destructive filter: the start tier keeps the common path short, the rest stay served and are reached through discovery (`amg_catalog`, the schema endpoint, `amg_apps`) and explicit calls. Hosts that support lazy tool loading (for example a host-side tool search) may load only the start tier, but they still read the full catalog.

## Core tools

| Tool | Arguments | State effect | Use when |
|---|---|---|---|
| `amg_apps` | none | none | Start a turn that may depend on external events. Returns per-app unread counts. |
| `amg_app` | `app_id` (required), `cursor`, `limit` 1-100, `scope` `received`/`retained` | none | Read summaries. `retained` reads history only for Apps declaring `retained_history` (for example `inbox`); for other Apps use the default `received` and fall back on 403. |
| `amg_open` | `event_id` (required), `fields`, `offset`, `limit` 1-20000 | marks that event seen | Read the body you will act on. `fields` projects dot paths; `offset`/`limit` page by Unicode characters. |
| `amg_subscribe` | `app` (required), `mode`, `filters`, `enable-notify`, `new-session-setup`, `channel`, `behaviors` | adds a subscription | Register interest. An omitted `mode`/`enable-notify` takes the App's declared `default_mode`/`default_notify` shown by `amg_catalog`; an App's declared `modes` narrow the accepted `mode`, and `new-session-setup` needs a non-empty `instruction`; `channel`/`behaviors` are in-session only. |
| `amg_wait` | `timeout_ms` 1-300000, default 30000 | none | Block once for the next notify-enabled notification that arrives while waiting. Returns `null` on timeout; it does not drain a backlog. |
| `amg_send` | `format`, `target`, `content` (required); `title`, `data` optional | publishes an event | Send a message. Exactly five arguments; sender identity is derived from the session. |

## On-demand tools

| Tool | Arguments | State effect | Use when |
|---|---|---|---|
| `amg_notifications` | none | none | Read notification summaries without touching badges or seen state. |
| `amg_clear` | `target` `notifications`/`badges` (required), `app_id`, `event_id` | badges: marks seen; notifications: independent | Clear notification cards or unread badges. Never deletes events. |
| `amg_subscriptions` | none | none | List subscriptions this session or its stable identity may manage. |
| `amg_unsubscribe` | `subscription_id` (required) | stops future deliveries | Cancel a subscription you own. Does not end a running session. |
| `amg_runtimes` | none | none | Discover declared runtime targets and their online state before a `new-session` setup. |
| `amg_session_facts` | none | none | Read the calling session's own facts: `id`, `kind`, `owner_id`, `status`, `endpoint_online`, `lease_expires_at`, `registered_at`. It takes no session id, so another session's owner or endpoint facts cannot be read. |
| `amg_channels` | none | none | Read `bot_channel` facts: `supported` is the provider declaration in the App manifest, `bound` is the explicit-owner binding of a concrete resource, `verified` is a recorded exchange. Reading binds no resource, creates no subscription and selects no runtime. |
| `amg_catalog` | `app_id` optional | none | Discover app event types, strict filter fields, `delivery` defaults (`modes`/`default_mode`/`default_notify`), the `retained_history` capability and parameterized templates. |
| `amg_validate` | `app_id` (required), `conditions` or `template_id`+`parameters` | none | Check `eq`/`in` conditions or expand a template before subscribing. |
| `amg_inbox_create` | `name` | creates an Inbox resource | Create a named Inbox and receive its receiver token. Provided by the built-in Inbox app; absent if that app is not installed. |

## `amg_send` contract

Five properties, no others:

- `format`: `amg.message.v1` (required)
- `target`: `session.<id>`, `agent.<owner>`, `inbox.<id>`, or a bare resource ID for a named Inbox; a bare session ID and `channel:<name>` are refused (required)
- `content`: message body (required)
- `title`: optional; an empty title falls back to the app name
- `data`: optional JSON object; normalized to `{}` when omitted

`from`, `app`, `channel`, `dedup_key` and `mentions` are rejected with an explicit error. Sender identity is the registered session, never an argument.

## Bot channel reply contract

Answering a human's inbound message is its own lane, not `amg_send`. The App names the reply tool; for the Lark App that is `lark_reply {event_id, content}`.

- `event_id` and `content` are the whole contract. Core resolves the conversation from that event and sends plain text in the same direct chat, so the answer opens no thread.
- Core preflights before any platform call: bound resource, an event that really woke this session, and a direct conversation. A refused preflight fails the call and sends nothing; no platform side effect exists, so do not route the same text through another lane.
- `verified` is written only by Core, after one real inbound wake plus a send receipt for the same conversation. The reply call does not set it, and `bound` alone proves nothing.
- A receipt with `verified: false` and a `verification_problem` means the send may have happened but the exchange was not recorded: keep the `message_id`, report the problem, and do not resend.
- `lark_thread_open` is a temporary lane, not an answer. It does not reply to the message that woke the session.

## Checking the profile

```sh
.agents/skills/amg/scripts/catalog_profile.py --url http://127.0.0.1:17890 --profile core
.agents/skills/amg/scripts/catalog_profile.py --url http://127.0.0.1:17890 --profile on-demand
.agents/skills/amg/scripts/catalog_profile.py --url http://127.0.0.1:17890 --check
```

`--check` exits non-zero when a core tool is missing from the served catalog or `amg_send` no longer has the five-property contract. It does not assert an exact tool count, so adding or removing a plugin tool is not a failure.
