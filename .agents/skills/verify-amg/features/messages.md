# Agent messages

Agents send a direct message to a default Inbox address (`session.<id>` or `agent.<owner>`) or to a named Inbox. Recipients inspect messages in the Inbox application. The old Agent 消息 App and its channel broadcast target were removed by the FAC-23 cutover; old channel events remain readable only in the read-only `historical` archive.

## Sub-features

- `direct` delivers to the addressed default Inbox (`session.<id>` / `agent.<owner>`), records the authenticated sender and the receiver's address, and stamps `reply_to` with the sender's own default address.
- `removed-targets` refuses a bare session id and `channel:<name>`; the bare-id refusal names `session.<id>` as the replacement, and no channel alias exists.
- `dedup` uses transport operation identity (`Idempotency-Key` HTTP header, MCP `_meta["amg/operation-id"]`, CLI `--operation-id`) scoped to session ID to keep repeated publish delivery stable and idempotent without exposing dedup keys as tool parameters.
- `isolation` avoids creating unread state for nonrecipients.
- `named-inbox` is a builtin App with named instances, stable addresses and discovery independent of a receiving session.
- `program-sender` accepts an external program's delivery after its worker and model session have exited.
- `continuation` resumes an idle original coordinator and serializes messages while it is busy (accepted follow-ups stay queued in host queue, serial execution).
- `reception-recovery`: missed notifications are never auto-injected upon reconnect; retained original events are retrieved via manual authenticated cursor history query (`amg_app` with `scope=retained`) with pagination; reconnect and manual queries never auto-steer model turns.
- `takeover` lets a different coordinator subscribe to the same Inbox through ordinary `amg_subscribe` using its externally supplied token, preserving address and retained history without reviving ended sessions.
- `unread-hints` extensions (OMP, Pi) periodically poll unread counts (60s) without auto-triggering turns, and attach gentle unread badge reminders to user prompts via context hooks during normal turns with freshness decay (120s) and throttling (10m).

## How to get to it (user POV)

Use `amg_send` (`format` "amg.message.v1", `target`, optional `title`, `content`, optional `data`) in the CLI, MCP or Harness extension. `target` routes to a default Inbox address (`session.<id>`, `agent.<owner>`) or a named Inbox (`inbox.<id>` / bare resource ID). A bare session id and `channel:<name>` are refused. Use `amg_subscribe` with the unified `app`/`channel`/`enable-notify` parameters (the Inbox channel is its address). People select the recipient in 订阅 and open Inbox. The UI has no message composer.

## Driving it with verify.py and browser

Preconditions:

- Launch a fresh owned gateway and run seed. Channel subscriptions use the unified parameters (`app`, `channel`, `enable-notify`); `app_id`, `conditions` and `notify` are gone.
- Automatic continuation requires the AMG extension to be active in the actual receiving OMP process at session start (`-e extensions/omp/index.ts`) with `AMG_URL`; protected Inbox requests also need credentials configured through `AMG_TOKEN_FILE` or adopted from the creation result by the extension. Merely having the extension file on disk does not activate reception in an already running process.
- Label a temporary external `amg_wait`-to-Tern-input receiver as a probe. It does not certify extension-managed idle/busy reception or a registered Tern Runtime provider. Record which receiver actually delivered the input.

- `seed` drives `amg session register` twice and then real `amg_send` from verify-sender to verify-receiver. Read actions.jsonl to see the command and result.
- Run `$H check --run skill-proof --expect-seen no`. Require exact content, receiver unread 1 and sender unread 0. Read before-open.json for the recorded sender and target.
- Click `[data-sess="verify-receiver"]` then `[data-open-app="inbox"]`. Capture the summary row and open its detail using the ID in fixture.json.
- For a second recipient, follow subscriptions.md: register another session, send to its own `session.<id>` address, and query both recipients. Clear/open only one recipient and require the other's state unchanged.
- For repeated publish, use the same target and content with the same transport operation identity (`Idempotency-Key` or `--operation-id`) and require the returned ID equals fixture.event_id and the unread state does not increase.
- For alternate transports and cross-session assertions, run the existing full smoke and inspect `message.direct_cross_session`, `message.removed_targets_refused` and `dedup.repeat_delivery_stable`.

For the required Inbox journey, discover the live App creation tool and the generic discovery, send, history and subscription interfaces before sending. The existing direct/channel recipe is a baseline and does not prove these capabilities. Do not introduce separate Inbox subscriber kinds, binding tables or a dedicated takeover tool as acceptance prerequisites.

- Create an owned named Inbox through its App tool without adding an external creation-approval prerequisite. Require a token in the creation result, but keep its value only in disposable private credential storage. Preserve the stable ID, address and evidence that a token was issued without recording the secret. From another client that has not subscribed or received a message, discover the name, identifier and delivery information and require no token disclosure.
- Subscribe through `amg_subscribe`, supplying the token through the client's standard request-authentication channel. Require the public tool schema and actual model-visible arguments to contain no token parameter. A creator also needs valid request credentials; creator identity alone is not sufficient.
- From a noncreator session, attempt subscription with no token, an invalid token and another Inbox's token. Require denial without creating a receiving subscription or granting access to stored content. Discovery, owner identity, matching harness and matching workspace must not disclose or replace the token. Ordinary tools must not retrieve or reissue it. Human credential display belongs to the trusted-network management surface (`GET /api/v1/apps/{app}/resources/{id}/credential`, served without a global management key because the gateway runs unauthenticated on a trusted network boundary); the revealed token still never substitutes for the receiver's own authorization on reads.
- Check history, `amg_open`, notifications and direct HTTP subscription routes against the same Inbox authorization boundary. A transport header alone is not proof if another public entry point bypasses the check. Record authentication failures and public state without storing Authorization values.
- Use an owned worker workspace on each remote development host (`host-c1` and `box-c1`). Have the worker write a report containing a unique, known result and exit. From a separate external program, publish the task reference, attempt reference and real report reference via standard `POST /api/v1/events` (with `app_id: "inbox"`, `type: "inbox.message"`, `dedup_key: ...`, and `data: {"format": "amg.message.v1", "inbox_id": ..., "message": {"title": ..., "content": ..., "data": {...}}}`) without an active sender model session and without top-level `from`. Preserve the program command, exit and returned message ID.
- Before idle delivery, record the coordinator's authoritative ID and idle state. After delivery, inspect that same session's transcript for its event read, report read and action on the report's actual result. Record all inputs to prove no person added a continuation prompt.
- Deliver multiple identified messages while the coordinator is busy. Record that accepted follow-up inputs remain in the host queue and execute serially in the same context after the current turn ends. Assert no overlapping coordinator turns or unexpected new coordinator.
- Disconnect the receiving transport without ending the session, publish messages and reconnect. Confirm that missed notifications are never auto-injected. Manually query currently retained original events via authenticated cursor query (`amg_app` with `scope=retained`), advancing through pages using `next_cursor`. Assert that reconnect and manual history queries do not spontaneously trigger model turns.
- Resend the same sender message with its `dedup_key`. Require a stable returned ID and one retained original event, and record the consumer's duplicate recognition independently of any task completion record.
- End the original receiver, keep the Inbox, externally configure its token for a different coordinator and subscribe through `amg_subscribe`. Send again to the unchanged address, inspect the new receiver's actual continuation and retained history, and verify the old session was not revived. Reuse ordinary subscription semantics if both receivers remain active; do not impose an exclusive Inbox binding.
- Compare delivery, read state, notification clear and business processing evidence separately. AMG must preserve opaque Factory task fields rather than infer that a task finished.

## Gotchas

Target routes all messages: `target` is a default Inbox address (`session.<id>` / `agent.<owner>`) or `inbox.<id>` / bare resource ID. A bare session id and `channel:<name>` are refused with migration guidance. Model parameters `app`, `channel`, `dedup_key`, `mentions`, and `from` are strictly rejected. Identity is the registered session's self-description bound by AMG. Do not claim a real model sent the message when the CLI helper sent it. A successful HTTP send must also have receiver evidence; the returned event alone does not prove reception. Direct delivery is silent by default in the current implementation.
