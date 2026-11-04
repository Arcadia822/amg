# AMG Harness Extensions

In-process extensions that connect a live agent session to the AMG gateway. One directory per
harness; both implement the same contract.

| Directory | Harness | Runtime imports |
| :--- | :--- | :--- |
| `omp/` | `@oh-my-pi/pi-coding-agent` | OMP extension SDK |
| `pi/` | `@earendil-works/pi-coding-agent` | none (self-contained interfaces) |

## Environment variables

Canonical vocabulary; no compatibility alias exists.

| Variable | Required | Meaning |
| :--- | :--- | :--- |
| `AMG_URL` | yes | Gateway base URL. Absent → the extension registers nothing and stays inert. |
| `AMG_TOKEN_FILE` | no | File holding the receiver credential sent as `Authorization: Bearer` on every request. Re-read per request, so a rotated file needs no restart. Absent → the extension sends the credential it adopted in-process, or no credential at all. Set but empty → no bearer. Set but unreadable → the request fails closed rather than silently switching identity. |
| `AMG_TRIGGER_ID` | no | Trigger that launched this session; binds the registration back to it. |
| `AMG_EVENT_ID` | no | Event id carried into the initial input. |
| `AMG_AGENT_ID` | no | Agent-level subscriber this session was launched for; sent as the registration's stable `owner_id`. |
| `AMG_RUNTIME_ID` | no | Runtime target this session executes under; when set, recorded in `launch_settings` and inherited for `new-session` subscriptions. |
| `AMG_WORKSPACE` | no | Configured Runtime workspace identity, recorded unchanged in registration and inherited launch settings. The Runtime expands `~` and relative paths; absent → use the session's current working directory. |

## Credential

One bearer per request, on the standard `Authorization` header; a token is never a business tool
argument, query parameter or body field. Two sources, in this order:

1. `AMG_TOKEN_FILE`, when it is set. It always wins: the file is re-read per request, an empty file
   sends no bearer, and an unreadable file fails the request closed — the process never silently
   switches to another identity because its configured credential could not be read.
2. When `AMG_TOKEN_FILE` is unset, the token the gateway returned with this session's own
  `amg_inbox_create` result, adopted privately in memory for the rest of the process. Adoption also
  reattaches the notification endpoint, so it reconnects with the new bearer without ending the session.

A second creation result carrying a *different* token never silently replaces an adopted one: the
extension keeps the credential it adopted first, logs the difference, and leaves the choice to an
explicit `AMG_TOKEN_FILE`. A receiver token authorizes one Inbox, so a session that must receive
another Inbox configures that credential explicitly.

The gateway answers `401` (`inbox authorization required` / `management authorization required`)
when no credential arrives and `403` (`inbox authorization failed`) when the credential does not
authorize the named scope. `amg_wait` reads the caller's own notifications and needs no token;
`amg_subscribe` for `app=inbox` and every Inbox read (`amg_app`, `amg_open`) do.

## Registration and end

- On `session_start`: read the authoritative session id from the session manager, then
  `POST /api/v1/sessions` with `trigger_id`, `owner_id` (from `AMG_AGENT_ID` when the launching agent
  is known), `launch_settings` (`{harness, workspace}`, plus `runtime` inherited from `AMG_RUNTIME_ID`
  when the process runs under a registered Runtime) and
  `launch_bound: true`. The id is never fabricated locally and never guessed from files on disk; a
  launch with no registration callback fails explicitly. The response carries the resolved
  `owner_id`; when none is supplied the gateway derives a stable one from harness plus the configured
  workspace. This registration is also what links a Runtime-created session to its trigger, so the
  trigger reaches `started` only here — a Runtime's receipt or heartbeat is not a start.
- On `session_shutdown`: stop the notification endpoint and `POST /api/v1/sessions/{id}/end`. A dropped
  stream is a disconnect, never an end.

## Tools

Tool schemas are fetched from `GET /api/v1/tool-schemas` at load time and registered with
`Type.Unsafe`, so the gateway is the only source of truth and the extension keeps no local copy. An
unreachable, non-OK, malformed or empty response fails extension initialization rather than
registering a substitute spec set. The surface stays dynamic: a tool the gateway adds — the Inbox
creation tool, the Runtime directory (`amg_runtimes`), a `new-session-setup.runtime` field — is
registered here with no local change.

`amg_subscribe` creates a unified subscription: `mode` defaults to `in-session` (ends with the
calling session) while `new-session` launches fresh sessions from the snapshot taken at creation,
which includes the required `runtime` execution target. `amg_subscriptions` lists the ones the caller
may manage and `amg_unsubscribe` cancels one without terminating sessions already started. Because
this extension registers as bound, the harness/workspace of a new-session snapshot come from the
registration: the schema it registers for `amg_subscribe` drops those two fields so the model is
never offered them, and a value supplied anyway reaches the gateway unchanged, which rejects the
override. `runtime` deliberately stays visible for an ordinary caller — the caller must select the
execution target. A session whose process runs under `AMG_RUNTIME_ID` instead inherits that runtime
from its registration, so the field is dropped from the schema exactly like harness/workspace. The
binding is enforced server-side rather than by hiding fields.

Tool calls proxy to `POST /api/v1/tools/{name}` with header `X-AMG-Session-ID` and the bearer above.
The harness tool ABI is `execute(toolCallId, params, signal, onUpdate, ctx)`: `toolCallId` is forwarded
upstream as the `Idempotency-Key` HTTP header for stable retry deduplication within the invoking session,
while tool arguments remain strictly in `params` without polluting business data with transport keys.
Tool output text is delivered directly from the gateway's verbatim HTTP response (`res.text()`), ensuring
numbers larger than 2^53 are never truncated or rounded by JavaScript JSON numeric parsing.
## Notification path

`GET /api/v1/sessions/{id}/endpoint` is the session's notification path: one persistent SSE stream the
extension holds for as long as the process hosts that session, not a poll. It is always on, including for
a session hosted by a Runtime adapter: nothing injects AMG notifications over RPC, so there is no mode
that switches the stream off. The request carries `X-AMG-Session-ID` equal to the path id and the bearer
above.

Frames, exactly three kinds:

| Frame | Meaning |
| :--- | :--- |
| `event: ready` | the attach was accepted; written once, before any notification |
| `event: notification` | `data` is the JSON of one `model.Notification`, the same shape `amg_wait` returns |
| `: keepalive` | a comment every 15 s proving the stream is still writable; it carries no data |

The endpoint is the session's reachability fact, not an inference from traffic: **online** means this
process holds the stream, and Core records it as `endpoint_online` on the session fact. A disconnect marks
it offline together with the time it was last seen — it is never an end, and a Hub restart resets the
observation instead of trusting it. One endpoint exists per session: a new attach replaces the previous
stream and the old handler exits. Attaching never replays history, so a reconnect carries only the
signals that arrive after it; the durable notification rows stay readable through the tools. The
extension removes `amg_wait` from the session's registered surface: while the stream is attached it is
the only wake path, and a process that runs without the extension is the one that pulls with the tool.

Delivery semantics:

- Each notification frame is injected into the live session via
  `pi.sendMessage(..., { deliverAs, triggerTurn: true })`. The delivery class is the harness's own:
  - **OMP uses `aside`.** An idle session starts a turn; a session in the middle of a turn keeps every
    foreground tool running and receives the message at its next step boundary; a running interruptible
    `wait` is ended instead of staying blocked. `wait` races only owned jobs, IRC, services and its own
    30-minute cap, so a `followUp` queued behind it could sit unseen for the whole cap. Only `wait` and
    `vibe` declare `interruptible`, so no other tool is cut short. A keepalive never starts a turn.
  - **Pi (0.84.1) uses `followUp`.** That SDK exposes only `steer`, `followUp` and `nextTurn`: an idle
    session starts a turn and a busy one queues the message until the turn's next yield. Nothing there
    ends a running tool, and the queue is not replayed.
- It never calls `amg_open`/`amg_clear`, so it never marks an event seen and never clears a badge,
  and silent subscriptions stay silent.
- Every frame is identity-guarded (`sessionGeneration` plus the session id) before injection, so a frame
  from a departed generation is dropped instead of steering whichever session is live now, and a dropped
  frame is never replayed.
- Deduplication uses one shared `event_id` attempt ledger covering endpoint frames and any notification
  the same process already consumed through `amg_wait`, so a notification is never delivered twice.
- The SDK's `sendMessage` returns void, so there is no receipt and host acceptance is not observable
  from the extension. An event is recorded as attempted when the send is made; a synchronous send
  failure and the receipt-less unknown outcome are each logged truthfully as a one-line event-ID
  diagnostic (never token or message content), and neither is ever resent automatically: there is
  no reliable retry queue, cursor, ack or lease behind this path.

## Unread hints and context hook

A private, non-intrusive attention mechanism alerts the agent to pending unread items during normal
conversation turns without triggering unsolicited turns or modifying persistent session history.

- **Background query and freshness**: A background loop queries `amg_apps` every 60 seconds
  (`CHECK_INTERVAL_MS = 60_000`). Cached unread snapshots expire after 120 seconds
  (`SNAPSHOT_FRESHNESS_MS = 120_000`); missing or expired snapshots produce no hint.
- **Display throttle**: Hints are throttled to at most once every 10 minutes
  (`DISPLAY_THROTTLE_MS = 600_000`), formatted as:
  `AMG 截至 HH:MM 有 N 条未读，可用 amg_apps 查看。可自行决定何时查看。`
- **Normal turn temporary injection**: The `context` hook reads the cached unread snapshot without a
  network request for badges. If eligible, it appends a normal user message to the copy of `messages`
  sent to the model. The hint is temporary: it is never written to persistent session history and
  never triggers a turn. Subscription refresh in the same hook has the bounded budget described below.
- **Independent generation guards**: Cached snapshots are protected by both `sessionGeneration` and an
  independent `badgeGeneration`. An asynchronous badge response must match the active `sessionId`,
  `sessionGeneration`, and `badgeGeneration` to be accepted; stale responses are dropped.
- **Immediate invalidation on open or clear**: When `amg_open` or `amg_clear` (with `target: "badges"`) succeeds,
  the extension immediately clears the snapshot, increments `badgeGeneration`, and triggers an active out-of-band
  refresh (clearing notifications does not refresh badges). If the session switched while the tool was executing,
  the new session's snapshot is left untouched. Stale in-flight responses from earlier queries are discarded.
- **Network failures**: Any network or HTTP error during badge checking immediately clears the snapshot
  and increments `badgeGeneration`, ensuring disconnected states never display pre-disconnect counts.
  Only one in-flight badge query is permitted at a time; new queries supersede in-flight ones.
- **Session switch and shutdown**: Switching sessions advances both `sessionGeneration` and
  `badgeGeneration`, aborts in-flight checks, and clears both the snapshot and display throttle. Shutdown
  stops all loops and aborts pending queries immediately.
- **Local capabilities reporting**: On successful session registration, the extension inspects its verified
  bindings and logs a truthful local capabilities report (`query`, `hint`, `notification`). Failed registration
  does not start badge checking or the endpoint and does not report active capabilities.

## Active subscriptions and context hook

The same `context` hook carries one compact expression per in-session subscription this session owns,
so a turn starts knowing what the session already watches. The expression is a projection of the stored
record, not a new subscription language:

- **Scope**: only `mode: "in-session"` rows whose `owner_id` is the current session, with `enabled: true`,
  `status: "active"`, and no deadline that has already passed. `new-session` rows of the stable owner are
  not part of this session's block. The record does not carry App enabledness, so the block never claims
  an App is effective, and it adds no presence or App description.
- **Shape**: `<amg-active-subscriptions count="N" shown="M" full="amg_subscriptions">` followed by one line
  per subscription, `app[@channel] on <predicates> -> notify|badge[,once][,until=<deadline>]`. The predicates
  are exactly the stored filters, all ANDed: `eq` renders `path=value`, `gte` `path>=value`, `lte`
  `path<=value`, `prefix` `path^=value`, `exists` `path exists` / `path !exists`, `in` `path in (a,b)`.
  Paths stay verbatim, so `type` and `data.type` remain different fields. JSON string values are quoted
  when their bare form would not round-trip as the same type; numbers keep their JSON literal, and an
  unsafe integer is omitted instead of being rounded. An empty filter list renders `on *`; no predicate is
  ever synthesized (`status=changed` is not a concept this layer knows). A `channel` that cannot be
  rendered exactly omits the whole row instead of printing a broader App-only scope. A nonempty
  `behaviors` list is execution detail, not a printable predicate: it is counted in the footer and left
  to `amg_subscriptions`.
- **Bounds and omission**: every line is one physical line of at most 80 codepoints (`SUBSCRIPTION_LINE_MAX`),
  values are escaped before the bound is applied, and a predicate that cannot be rendered exactly is omitted
  and counted. Channel and value tokens are capped at 48 codepoints; a longer value drops its predicate and
  a longer channel drops the row, rather than being shortened into a different predicate. A line that hides
  predicates says `(+N)`; the block footer names each omitted category and always points at
  `amg_subscriptions` for ids, complete filters and delivery policy. The block is capped at four lines and
  640 codepoints (`SUBSCRIPTION_MAX_LINES`, `SUBSCRIPTION_BLOCK_MAX`); the newest rows are considered first,
  and a line dropped by that cap becomes a counted omission, not a silent deletion. The abbreviation is
  display-only and is never a tool argument.
- **Refresh**: before each eligible turn, `amg_subscriptions` is read with a 2 s budget, so external
  subscription changes — including one made by a tool call in the previous turn — are reflected on the next
  turn rather than after a polling interval. A failed read is marked unavailable.
- **Isolation and failure**: the cache records the session id and both generations; a response must match
  the active session, `sessionGeneration`, and its own `contextGeneration` or it is dropped. A session
  switch or shutdown clears the cache and aborts the in-flight read, so one session's rows never reach
  another session's turn. A failed or malformed listing renders `state="unavailable"` with the reason
  escaped once — it is never presented as an empty session. The success path keeps the failure state
  separate from an actual empty list.
- **Injection**: blocks are appended to the copy of `messages` for that provider request only, as one
  synthetic user message; nothing is persisted, no turn is triggered, and a block already present in the
  trailing synthetic message is not appended again on a retried request, even when the throttled unread
  hint is missing from that retry. The unread hint keeps its own 10-minute throttle; the subscription
  block is not throttled.

## Failure handling

- Only transport failures reconnect the endpoint (1 s backoff). A **4xx** is a real answer — a missing
  or non-authorizing credential, an unreadable `AMG_TOKEN_FILE`, an unknown or ended session, or a
  mismatched `X-AMG-Session-ID` — and stops the stream instead of retrying a business rejection. A
  **5xx** (a gateway or intermediary/proxy failure) is a transport failure like a dropped connection:
  the extension reattaches, with no resend of already-delivered steer and no replay of anything missed
  while it was cut off. Adopting an Inbox creation credential restarts the stream — reattaching with
  the new bearer — without ending the session.
- `session_before_switch`, `session_switch` and `session_shutdown` abort the stream through an
  `AbortController`: a switch aborts it before the host swaps the session file and then starts the new
  session's stream, and shutdown aborts it so the handler exits immediately.
