# Subscriptions and notifications

An Agent creates one subscription per interest through `amg_subscribe`. An in-session subscription belongs to the calling session and ends with it; a new-session subscription belongs to the caller's stable Agent identity, outlives the creating session and starts a fresh session per new matching event. `enable-notify` controls notifications only, never whether a new session launches.

## Sub-features

- `in-session` belongs to the caller, defaults to silent red dots, and is invalidated by the explicit session end.
- `new-session` snapshots a resolved runtime/harness/workspace/instruction at creation, keeps running after the creator ends and never repeats one event.
- `enable-notify` defaults to false; true adds a notification for the trigger event in the new session without a second harness injection.
- `filter` strictly validates and matches eq/in conditions over `filters`.
- `discover` lists only what the caller can manage: its own in-session rows plus its stable identity's new-session rows.
- `cancel` refuses unknown ids, foreign owners and non-creator sessions, and stops future actions without terminating a running session.
- `isolation` keeps receivers' read and clear state independent: `clear badges` marks selected authorized events seen (`seen=true`) and clears unread count, while `clear notifications` independently clears notification cards without marking seen or deleting events.
- `inbox-reception` lets a new session subscribe to the stable Inbox through `amg_subscribe` with a valid externally supplied token, without changing the address, deleting history or reviving an ended session.
- `runtime-target` requires a registered Runtime in each new-session execution snapshot, including local execution.

## How to get to it (user POV)

Agents call `amg_subscribe`, `amg_subscriptions`, `amg_unsubscribe`, `amg_notifications`, `amg_wait` and `amg_clear`. Operators maintain durable rows with `amg subscription put ID --json` and `amg subscription delete ID`, or through `serve --config`. People open 订阅, select a subscriber, then choose `[data-sheet-toggle="rules"]` or `[data-pull]` to inspect the rules read-only and the notifications. The management UI never edits subscriptions.

## Driving it with verify.py and browser

Preconditions:

- Launch a fresh owned run, then run `doctor` and `seed`. `seed` registers verify-sender/verify-receiver with `launch_settings`, sends one direct message through `amg_send`, and creates no subscription and no model session.
- Read live `/api/v1/tool-schemas` before changing the recipe. The current parameters are `app`, `mode`, `filters`, `enable-notify`, `new-session-setup`, `channel` and `behaviors`; `app_id`/`conditions`/`notify` are gone, `channel` and `behaviors` are in-session only, `new-session-setup` is `{runtime, harness, workspace, instruction}` and its `args` is rejected.

- In-session: `$H subscribe --run skill-proof --session verify-receiver --app inbox --channel 'session.verify-receiver'`. It records `subscription.json` with the returned record; require `mode=in-session`, `enable-notify=false`, `owner_id`/`created_by_session_id` equal to verify-receiver, `app=inbox` and the channel equal to the receiver's own address.
- Deliver: publish from verify-sender with `$H cli --run skill-proof -- tool amg_send --session verify-sender --json '{"format":"amg.message.v1","target":"session.verify-receiver","content":"verify address notification"}'`. Then require `$H cli --run skill-proof -- tool amg_notifications --session verify-receiver --json '{}'` to be empty (silent) and the `amg_apps` Inbox unread count to be 1. The old `channel:<name>` target is refused; a channel-wide broadcast is not part of this contract.
- Notification: repeat with `--enable-notify yes` and require the new event id in `amg_notifications`.
- Discover and cancel: `$H subscriptions --run skill-proof --session verify-receiver --owner <owner_id>` returns the tool's manageable list plus the owner-scoped admin list; compare ids with the records you created. `$H unsubscribe --run skill-proof --session verify-receiver --id <returned id>` must succeed; then publish again and require no new delivery for that id.
- New-session through the tool: register an Agent owner first (`amg agent set`) and call from a session registered with that owner and launch settings. For example: `$H cli --run skill-proof -- tool amg_subscribe --session verify-receiver --json '{"app":"github","mode":"new-session","enable-notify":false,"filters":[{"path":"type","op":"eq","value":"issues.opened"}],"new-session-setup":{"runtime":"local","instruction":"Read the matching event through amg_open."}}'`. Runtime, harness and workspace resolve from the caller's recorded launch settings or explicit setup. A matching event must launch a real session via the registered Runtime. The Inbox and Unrecognized Apps are in-session only: a new-session subscription on them is refused.
- New-session through the management route: `$H subscribe-new-session --run skill-proof --id verify-durable --owner <agent id> --runtime local --harness omp --app github --filters '[{"path":"type","op":"eq","value":"issues.opened"}]' --workspace <dir> --instruction '<text>' --disabled`. It records `durable-subscription.json`; require the stored row to keep `mode=new-session`, the owner, `enabled=false` and the setup snapshot including `runtime`.
- Browser: with a notify-enabled subscription, select `[data-sess="verify-receiver"]`, inspect `[data-sheet-toggle="rules"]`, close the sheet, then click `[data-pull]` and capture the rule and notification card. The rules sheet is read-only: it must show the unified record fields and offer no editor.
- For the full two-mode suite including real OMP launches, creator-end survival, snapshot immutability and notification semantics, run the existing smoke (below) and require the named checks.

The commands above describe the current baseline shape. For the new journey require `new-session-setup.runtime` in the resolved immutable snapshot. Discover its actual accepted schema before invocation; a gateway that rejects runtime has not implemented the target contract. Never route the missing capability through the legacy local launcher as a substitute.

For Inbox resubscription, keep the stable Inbox and history while ending the original receiver. Configure the replacement client's token externally and call ordinary `amg_subscribe` once. Read back its normal in-session subscription and send to the unchanged Inbox address. Observe actual reception in the new session and no revival or migration of unrelated old subscriptions. Query read, notification and Factory processing evidence independently. If the old receiver remains active, use ordinary subscription semantics rather than inventing exclusive binding conflicts. Verify that a creator without valid request credentials also fails and that a noncreator cannot retrieve the token from any ordinary AMG tool.

## Gotchas

`enable-notify` does not decide whether a session launches; `mode` does. A new-session setup is a creation-time snapshot: changing the Agent's settings later must not rewrite it. `channel` and `behaviors` are rejected for `new-session`, and `args` inside `new-session-setup` is rejected by name. One wait return does not end a subscription and does not mark an event seen. Ending a session is different from a disconnected transport; ended IDs cannot be revived and an ended caller can read history but cannot create or cancel. Every registered session already holds the silent rules for its own and its owner's Inbox address, so direct messages deliver even without an explicit subscription; use the Unrecognized staging App (an unclaimed `POST /webhook`) when proving cancellation. Clearing badges marks selected authorized events seen (`seen=true`) and clears unread count; clearing notifications removes notification cards independently without marking read or deleting events. Accepted follow-ups for a busy coordinator remain queued in the host and execute serially in the same context without creating competing turns. Missed notifications during disconnect are never auto-injected upon reconnect. The helper's `check` expects exactly one seeded unread event; use fresh runs or read-only queries after adding fixtures. Set up a pending wait before publishing the event it should receive.

Inspect a newly launched session's unread badge and notification before waiting for its `amg_open` receipt. Reading the event clears both; checking for unread state afterward contradicts the protocol.

## Named smoke checks for this feature

`subscription.notify_versus_silent`, `subscription.defaults_in_session_silent`, `subscription.invalid_setup_rejected`, `subscription.plugin_binding_bounds_setup`, `subscription.discovery_by_owner`, `subscription.cancel_owner_checks`, `subscription.ended_caller_cannot_manage`, `subscription.unified_wire_shape`, `subscription.setup_snapshot_immutable`, `subscription.new_session_notify_false_silent`, `subscription.tool_new_session_survives_creator_end`, `subscription.new_session_notify_true_notified`, `subscription.cancel_does_not_stop_started_session`, `isolation.badges_independent`, `isolation.notifications_independent`, `clear.targets_separated`, `lifecycle.end_invalidates_subscriptions`, `schema.subscribe_input_contract`, `schema.subscribe_rejects_invalid_condition`, `cli.subscription_put_delete`, `config.subscriptions_loaded`.

`subscription.unregistered_runtime_rejected_at_creation` and `trigger.unavailable_runtime_explicit_failure` cover the two Runtime failure boundaries: creation refuses an unregistered Runtime, and a registered-but-unavailable target fails visibly while the triggering event stays readable.
