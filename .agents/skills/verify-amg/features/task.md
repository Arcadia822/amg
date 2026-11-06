# Task lifecycle

One Agent or Session dispatches a task to another, and the receiver accepts, reports progress and finishes it. Task is a builtin App (`plugin_id: builtin`, `Protected:false`, `RetainedHistory:true`), so its events are ordinary address reads and its tools are the whole model surface: initiating a task and updating one. Reads go through the retained task events, never a third tool.

## Sub-features

- `create` is `amg_task_create` with `receiver` (`session:<AMG Session ID>` or `agent:<registered Agent identity>` — a colon, not the message address form), `instruction`, and optional `title`, `data`, `deadline`. Its result keys are `task_id`, `revision`, `status`, `prepare_step`, `publish` (`confirmed`/`pending`/`unknown`), `reply_to`, `delivery`, and `prepare_cause`/`deadline_at` when they apply. `reply_to` is the sender's **bare session id** (`verify-sender`), not its message address.
- `admission` requires the target to own exactly one enabled matching rule before anything is published: zero rules is `target_not_subscribed` and more than one is `ambiguous_receiver`. A session receiver needs an in-session `task` rule on `type eq task.assigned` plus `data.assignee eq session:<id>`; an agent receiver needs a `new-session` rule. The App itself also creates the caller's receipt rule (`task.rcpt.<id>`, notifications on) as preparation step one; that rule is an ordinary in-session row, so the caller's next turn shows it in `<amg-active-subscriptions>`.
- `update` is `amg_task_update` with `task_id` and `status` (`accepted`, `progress`, `completed`, `failed`, `cancelled`), plus optional `note`, `result{summary,refs}`, `data`, `error{code,message}`; it returns `task_id`, `revision`, `status`, `transitioned_at` and the result/error when given. Only the accepting Session may report progress or finish; only the initiating caller or the same stable owner may cancel. A `progress` call answers `status: accepted` (the emitted event is `task.progress` carrying `data.status: accepted`), so the transition is read from the event type, not from the response status.
- `acceptance` additionally requires a delivered fact for this session: an admitted dispatch effect plus an `event_states` row (or a launch naming the session). Accepting before `publish=confirmed` fails as `invalid_task_actor`.
- `events` are `task.assigned`, `task.accepted`, `task.progress`, `task.completed`, `task.failed`, `task.cancelled`, `task.expired`, `task.orphaned` on one compiled schema (`amg.task.assigned.v1` / `amg.task.event.v1`). There is deliberately no `task.prepare` event.
- `delivery` declares both modes with `default_mode: in-session` and `default_notify: false`, and `by_event_type` names both modes for `task.assigned`. **Product boundary:** an event type that is not listed in `by_event_type` falls back to the App's overall modes, so a `new-session` subscription on `task.completed` is currently *accepted*, not refused. Record the observed behavior; do not assert a refusal the implementation does not perform.
- `receipt` is the retained history: `amg_app` with `app_id: "task"` and `scope: "retained"` returns `EventRow`s (`id`, `app_id`, `type`, `summary`, `received_at`, `state`) and marks nothing seen. Rows carry **no** `task_id` and no payload, so match on `type` plus `summary.title` and take the event id from the create result's `delivery.event_id`. `amg_open` returns `event_id`, `state`, `behavior_results` and a paginated JSON `content` string (`offset`/`limit`/`total_chars`/`has_more`), and marks the event seen.
- `durability` commits each task's record, pending effects and operation records into one `tasks` document with compare-and-set, so a retried tool call is adopted from the stored operation record instead of duplicating a task or an effect. Instruction is capped at 64 KiB and `data` at 256 KiB.

## How to get to it (user POV)

Agents call `amg_task_create` and `amg_task_update` through CLI, HTTP, MCP or a Harness extension; the caller is always the registered session the transport presented and never an argument. People read the lifecycle in the generic App page (`[data-open-app="task"]`) or through the retained events; there is no task-specific web code. No UI creates a task.

## Driving it with verify.py

Preconditions: an owned run with `launch`, `doctor`, `seed`, and a real local model or executor only if a launched session is part of the pass.

1. **Give the receiver its rule first.** Admission needs exactly one enabled matching rule the target owns:
   `$H subscribe --run <run> --session verify-receiver --app task --enable-notify no --filters '[{"path":"type","op":"eq","value":"task.assigned"},{"path":"data.assignee","op":"eq","value":"session:verify-receiver"}]'`
   Without this the create call is refused with `target_not_subscribed`.
2. **Dispatch.** `$H cli --run <run> -- tool amg_task_create --session verify-sender --json '{"receiver":"session:verify-receiver","instruction":"write the report to /tmp/verify-report.md","title":"verify task","data":{"order_id":9007199254740993}}'`. Require `status=assigned`, `prepare_step=dispatched`, `publish=confirmed`, `reply_to="verify-sender"` and a `delivery.event_id`.
3. **Receiver sees it without marking it seen.** `$H retained-history --run <run> --session verify-receiver --app task --limit 10` must list a `task.assigned` row whose `summary.title` is the title you sent; the retained read leaves `state` unchanged. (`$H cli --run <run> -- tool amg_app --session verify-receiver --json '{"app_id":"task","scope":"retained","limit":10}'` is the equivalent forwarded call; the helper action records the same evidence.)
4. **Open it.** `$H cli --run <run> -- tool amg_open --session verify-receiver --json '{"event_id":"<delivery.event_id>","fields":["data.task_id","data.instruction","data.data.order_id"]}'`. Parse `content` as JSON: the opaque `data` — including the 64-bit integer — must be present unchanged, and the response's `state` must now report seen.
5. **Accept, report, finish.** Invoke each complete command in order; the progress response remains `accepted`:
   ```sh
   $H cli --run <run> -- tool amg_task_update --session verify-receiver --json '{"task_id":"<id>","status":"accepted"}'
   $H cli --run <run> -- tool amg_task_update --session verify-receiver --json '{"task_id":"<id>","status":"progress","note":"halfway"}'
   $H cli --run <run> -- tool amg_task_update --session verify-receiver --json '{"task_id":"<id>","status":"completed","result":{"summary":"ok","refs":["/tmp/verify-report.md"]}}'
   ```
   The retained history gains one event per transition.
6. **Refusals.** With the helper flag before the separator: `$H cli --run <run> --expect-exit 1 -- tool amg_task_update --session verify-sender --json '{"task_id":"<id2>","status":"accepted"}'` (only the accepting session may accept) and `$H cli --run <run> --expect-exit 1 -- tool amg_task_update --session verify-receiver --json '{"task_id":"<id2>","status":"cancelled"}'` (only the initiator or same owner may cancel).
7. **New-session dispatch, only when a Runtime is registered.** Subscribe with `filters: [{"path":"type","op":"eq","value":"task.assigned"}]`, `mode: new-session`, an explicit `new-session-setup.runtime`/`harness` the provider declares, create for `agent:<owner>`, and require exactly one created session. Without a registered provider this step is blocked, not passed.
8. **Cleanup.** `$H cleanup --run <run>`. Evidence: the create/update responses, the retained rows, the opened `content`, and both refusal texts. Task state is not a business outcome: reading a task event does not mean the task was processed.

## Gotchas

`receiver` uses `session:<id>` / `agent:<id>`; the message address form `session.<id>` is refused here. Admission is decided against the target's own current rules, so a cancelled receiver rule blocks new dispatches even though the App exists. `publish` is the fact to record — a dispatch whose event never published must not be read as delivered, and `publish=pending` also blocks acceptance until the delivery fact lands. `amg_open` marks the event seen; the retained read does not. Task and Timer have no `scripts/smoke.go` scenario group, so `go test ./internal/taskapp ./internal/api -run Task` is source evidence only and never replaces the live run.


## Task-scoped messages (FAC-52)

- `message` is `amg_task_message {task_id, content, data?}`; no sender, recipient or reply address is accepted. The Task App derives both participants from its record (initiating Session and the exact accepting Session) and `reply_to` is `agent://@amg/<task_id>`. OMP maps `write agent://@amg/<task_id>` to the same call; every other `agent://` path still uses native `write`.
- `message-admission` requires `status=accepted` plus an open `TaskParticipantGrant`. A progress or completion call does not need the endpoint; a message does, so the recipient must be attached and its endpoint lease fresh.
- `refusals` with no Event: wrong task, wrong participant, terminal or expired Task, `legacy_fanout` Task, detached/ended recipient, expired lease and a full frame buffer. Record the returned error text; do not infer delivery from a tool response alone.
- `delivery` is one full `amg.task.message.v1` frame (`event_id`, `task_id`, `from`, `reply_to`, `content`, `data`) injected into the recipient's live conversation and never replayed after a reconnect. The ordinary notification stays a summary.
- `terminal` closes the grant on completion, failure, cancellation, expiry or orphaning; messages after that fail, and already accepted messages stay readable by the two participants only.
- `cancellation` commits the terminal state and the pending parent effect first, closes the grant, then sends at most one ephemeral `task_cancelled` control frame. It is cooperative: never record it as a remote process kill.
- `dispatch` goes only to the receiver pinned at admission (`subscription_id`, revision, profile generation). Editing, disabling or rebinding that rule before admission fails visibly; a broad matching `new-session` Task subscription receives nothing. A v1 Task store migrates before dispatch and an admitted effect is never republished.
