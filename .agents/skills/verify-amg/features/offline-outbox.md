# Client offline outbox and the operation receipt

A client that cannot reach the gateway queues an `amg_send` durably, and a later explicit `amg outbox flush` delivers it under the same transport operation identity. The queue is a client-owned unconfirmed-send queue, never a second event store: Core stays the only event authority, and every delivery replays Core's own `amg_send`.

## Sub-features

- `explicit-opt-in` queues only with `--offline` (or the `amg outbox` commands); an online send is unchanged and never silently parked.
- `local-queued-ack` returns `delivery: "local-queued"` and `state: "pending"`, never a Hub send success.
- `durable-identity` persists the transport operation id once. A caller-supplied `--operation-id` is stored; otherwise the client generates one exactly once for the new operation the user explicitly enqueued. An online send whose result is unknown is never retroactively given an identity.
- `state-machine` uses `pending` / `unknown` / `confirmed` / `failure`, records `enqueued_at`, `first_attempt_at` (committed after the receipt lookup and before the replay send, never before the lookup itself), `confirmed_event_id` and a visible `last_error`.
- `receipt-first` asks `GET /api/v1/operations/receipt` first: an admitted operation is confirmed without a resend, so a lost response or a client crash cannot create a second event.
- `receipt-authority` returns admission metadata only (never the payload) and reuses the publish-admission read decision, so knowing an operation id is not a cross-Inbox read right; an unauthorized caller cannot tell an admitted operation from an unadmitted one.
- `retention-gap` reports `gap` for an attempted entry older than the gateway retention window and does not resend; a never-attempted entry is still eligible for its first send however old it is.
- `terminal-failure` records a Core rejection (ended session, unknown target, missing scope) as a visible `failure`, does not auto-retry, and does not revive or register a caller.
- `secret-free-queue` never writes a bearer token into the queue or reports: the flush reads `--token-file` / `AMG_TOKEN_FILE` at delivery time.
- `single-writer` refuses a second process on the same queue directory (engine lock) and fails closed on a corrupt or foreign-format queue document.
- `document-limit` refuses an enqueue that would exceed the 1 MiB queue document or consume the 512-byte per-entry transition reserve, so a queue filled to the contract limit still commits its attempt and confirmation; `amg outbox prune` removes terminal entries.
- `session-scoped-identity` keys the local identity as (session, operation id) like Core, so two sessions reusing one operation id are two independent sends and never a silent duplicate.
- `per-match-authority` authorizes every receipt match on its own event: one Inbox token never sees another Inbox's admission, and an unauthorized caller cannot distinguish admitted from unadmitted.
- `payload-fidelity` stores the argument text with its outer whitespace trimmed and hashes exactly the bytes it later replays, so `<`, `&` and large integers survive enqueue, status and delivery unchanged.
- `offline-contract-parity` requires the queue to refuse at enqueue everything `amg_send` refuses, so an invalid payload exits non-zero with the queue unchanged. This row currently **fails as a product gap**: `ValidateSendArgs` rejects `app`, `channel`, `dedup_key`, `mentions` and `from`, while the gateway's `amg_send` also rejects `reply_to` and `correlation_id`. A payload carrying either is accepted into the queue and only becomes a terminal `failure` when flush replays it. Record the row as failed with that evidence; do not narrow the recipe, and do not treat the queue's own comment that both sides share one contract as proof.

## How to get to it (user POV)

Queue while the gateway is down or the network is unreachable: `amg tool amg_send --offline [--outbox-dir DIR] [--operation-id ID] --session ID --json '{"format":"amg.message.v1","target":"inbox.<id>","content":"..."}'`. Read the queue with `amg outbox status [--outbox-dir DIR]` and deliver it with `amg outbox flush [--outbox-dir DIR] [--url URL] [--token-file PATH] [--limit N]`. The directory resolves as `--outbox-dir` > `AMG_OUTBOX_DIR` > `~/.amg/outbox`, always separate from the Core data directory. There is no background daemon: every delivery run is an explicit command.

## Driving it with the CLI

Preconditions: a built `amg` binary, a disposable gateway (`amg serve --data-dir DIR --listen 127.0.0.1:PORT`) and a disposable outbox directory. Never reuse `.amg/data` or another run's queue.

1. **Offline enqueue with the gateway down.** Stop the gateway, then run the offline send. Require `enqueued: true`, `delivery: "local-queued"`, `state: "pending"` and a non-empty `entry.operation_id`.
2. **Durability across a client process.** Run `amg outbox status` in a fresh process. Require the same entry, still `pending`.
3. **Flush after the gateway returns.** Start the gateway and run `amg outbox flush --url URL`. Require `confirmed: 1` with an `event_id`, and the entry reporting `confirmed` plus that id afterwards. Query Core (`GET /api/v1/subscribers/<receiver>/apps/<app>/events`) with a new-session subscription in place and require exactly one matching event and exactly one matching trigger.
4. **Lost response.** Relay traffic through a proxy that forwards `POST /api/v1/tools/amg_send` but drops its response, flush through it, and require `unknown` with a transport error and the queue otherwise intact. Flush again against the gateway directly: require `confirmed` from the receipt and the event count still 1.
5. **Independent operations.** Enqueue the same content twice without `--operation-id`, flush, and require two distinct operation ids and two events.
6. **Rejected payload and corrupt queue.** A payload `amg_send` refuses at enqueue (`app`, `channel`, `dedup_key`, `mentions`, `from`) exits non-zero with the queue unchanged; `reply_to` and `correlation_id` are the known gap in `offline-contract-parity`, so they enqueue and only fail at flush. A flipped byte in the queue document makes `status` and `flush` fail closed with a checksum error.
7. **Second process.** Hold the queue directory's lock from another process and require `status`/`flush` to fail with `app state engine locked by another process`.
8. **Ended caller and credentials.** End the caller session and flush: require a visible `failure` naming the ended session and no event; require `amg outbox status` and every queue file to contain no token. Query the receipt with a wrong App read token: require `found: false`, and with the right token `found: true` for the same event.

9. **Capacity and prune.** Fill a queue to the reserved limit, flush, and require both entries confirmed with the document still within 1 MiB; require a slightly larger enqueue to be refused and `amg outbox prune` to drop the terminal entries.
10. **Cross-session identity, before any prune.** Enqueue the same operation id from two sessions: require two entries and two deliveries, not a duplicate. Require the same session reusing the id for different content to be an explicit conflict. This holds only while the terminal entry is still in the queue: `amg outbox prune` deletes terminal rows, and afterwards the same `(session, operation id)` with different content enqueues again and Core answers with the original event, so the client reports `confirmed` for content it never sent. Run this step before the prune step.
11. **Cross-Inbox authority.** With one operation identity admitted to two Inboxes, require each Inbox token to receive found with matches 1 and only its own event, and no/wrong token to receive found=false.
12. **Payload fidelity.** Enqueue a payload containing `<`, `&` and a >2^53 integer: require the stored and replayed bytes to equal the input exactly and the reported hash to cover them. Require `amg session amg_send --offline ...` to be refused without writing the queue.

Driver notes: helper flags always come **before** `--`; only the forwarded command follows it (`$H cli --run <run> --expect-exit 1 -- outbox status --outbox-dir <dir>`), because after the separator everything belongs to `amg` and an `--expect-exit` there is rejected by the CLI itself. `amg outbox status` and `amg outbox prune` define no `--url` flag, so driving them through `$H cli` never appends one; `flush` keeps `--url` and also takes `--token-file` from the helper. The helper's `cli`/`http` actions accept `--expect-exit N` / `--expect-status N` so an intended refusal is recorded with its real exit code and stderr instead of being swallowed, and the default remains "non-zero or non-2xx is a failure". Receipt queries are HTTP with a fixed identity: `$H http --run <run> --route /api/v1/operations/receipt --session <sender> --operation-id <op> --token-file <token>` sends the operation id only as `Idempotency-Key`, and a wrong or absent token file must return `found=false` with the same body shape as an unadmitted operation.

Clean up the owned run: stop the gateway and any proxy, delete the run's queue directory and temporary processes. Keep the captured report JSON as the receipt.
