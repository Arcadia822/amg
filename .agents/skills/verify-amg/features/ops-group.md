# Project Ops Group

Project-scoped durable ops groups provide typed peer messaging (`status`, `question`, `handoff`) with Markdown-masked `@Name` doorbell wakes strictly among the four persistent Factory roles (`luna`, `hornet`, `operator`, `watcher`), bounded by a 4-hop cap and human-authoritative Emergency Stop.

## Sub-features

- `membership` restricts every group (`ops_groups` / `ops_group_members`) to `{luna, hornet, operator, watcher}` mapped to non-empty `owner_id` values; other roles (such as `task-owner` or `worker`), duplicate roles, empty `project_key`, or empty `owner_id` return HTTP 400.
- `markdown-masking` (`MaskMarkdownUnaddressed`) strips fenced code blocks (` ``` ` / `~~~`), indented code blocks after a blank line, line-start `>` blockquotes, inline code spans, HTML comments, URLs, and emails before extracting `@Name` tokens on left word boundaries. An explicit `to_role` is prepended; self-mentions and non-member roles never dispatch; unrecognized `@tokens` are surfaced in `unknown_mentions` (`omitempty` when empty).
- `doorbell-delivery` resolves each target role's newest live-leased active session and sends an SSE notification frame (`app_id="ops_group"`, `event_id="<msgID>:<targetRole>"`, `delivered_live`), or persists a hold in `owner_mail_holds` with `reason="ops_group:<group_id>"` (`held_offline`) when that member is offline (see [Mail Hold](mail-hold.md)). Unmentioned `status` messages store cleanly with empty `dispatched_roles` and zero wakes.
- `hop-cap` stops autonomous handoff ping-pong at `MaxOpsGroupHops = 4`: a post with `hop >= 4` and targets persists `message.halted=true`, `message.halt_reason="hop_limit_reached"`, and `message.dispatched_roles=[]` without waking anyone.
- `emergency-stop` sets `stopped=true` and evicts all pending `owner_mail_holds` carrying `reason="ops_group:<group_id>"`. While stopped, non-human posts persist as `message.halted=true` and `message.halt_reason="stopped_by_human"`, while HTTP posts with `sender_role="human"` continue to dispatch.
- `asymmetric-auth` separates agent tools from trusted management HTTP:
  - `amg_ops_group_post` checks that the calling session's `owner_id` matches the member bound to `sender_role` and returns 403 on role spoofing, unbound owners, or `sender_role="human"`.
  - `amg_ops_group_stop` only allows agents to trip `stopped=true` (overwriting empty or `"human"` `by` with the caller's `owner_id`/session) and rejects `stopped=false` with 403; only trusted management `POST /api/v1/ops-groups/{id}/stop` can resume (`stopped=false`).
  - `amg_ops_group_messages` / `GET /api/v1/ops-groups/{id}/messages[?target=<role>&after_seq=<n>&limit=<1..200>]` lists sequential messages and, when `target_role`/`target` is set, splits them into `addressed` vs `context`. Note `amg_ops_group_post` responses nest `mentions`, `dispatched_roles`, `hop`, `next_hop`, `halted`, and `halt_reason` under `message`.

## How to get to it (user POV)

Operators manage groups and Emergency Stop via HTTP routes `GET/POST /api/v1/ops-groups`, `GET /api/v1/ops-groups/{id}`, `GET/POST /api/v1/ops-groups/{id}/messages`, and `POST /api/v1/ops-groups/{id}/stop`, and view active groups read-only on AMG Pad's Overview page (`.ov-section.ov-ops` in [Overview](overview.md)). Agents call `amg_ops_group_post`, `amg_ops_group_messages`, and `amg_ops_group_stop`. Formal implementation delegation remains on `amg_task_create`, never Ops Group posts.

## Driving it with verify.py

Preconditions: an owned run (`launch`, `doctor`).

1. **Reject forbidden role & create valid group.** `POST /api/v1/ops-groups` with role `task-owner` must return 400 (`$H http --expect-status 400`). Upsert `proj-ops` mapping `luna`, `hornet`, and `operator` to their `owner_id`s.
2. **Bind live vs offline sessions.** Register `sess-luna` (`owner_id: "luna"`) and `sess-hornet` (`owner_id: "hornet"`); leave `operator` offline. Attach an SSE stream to `GET /api/v1/sessions/sess-hornet/endpoint`.
3. **Spoofing refusals.** Call `amg_ops_group_post` as `sess-luna` with `sender_role: "hornet"` and with `sender_role: "human"` (`--expect-exit 1` -> 403).
4. **Markdown masking & live vs offline doorbell.** Call `amg_ops_group_post` as `sess-luna` (`purpose: "handoff"`, `hop: 1`) mentioning `@Hornet` and `@Operator` in prose plus `` `@Watcher` ``, line-start `\n> @Watcher`, fenced code `@Watcher`, HTML comment `@Watcher`, `https://example.com/@Watcher`, and `a@hornet.dev`. Require `message.mentions == ["hornet","operator"]`, `delivered_live == ["hornet"]`, `held_offline == ["operator"]`, `message.next_hop == 2`, arrival of an `app_id="ops_group"` frame on `sess-hornet`'s SSE stream, and one held row for `operator` on `GET /api/v1/owners/operator/mail-holds` (`reason: "ops_group:<id>"`).
5. **Hop cap.** Post with `hop: 4` and `to_role: "hornet"`: require `message.halted=true`, `message.halt_reason="hop_limit_reached"`, and `message.dispatched_roles=[]`.
6. **Agent Stop, 403 resume refusal & management resume.** Call `amg_ops_group_stop` as `sess-luna` with `stopped: true, by: "human"`: require `stopped=true`, `stopped_by="luna"`, and `operator`'s ops-group mail hold evicted. Call `amg_ops_group_stop` with `stopped: false` (`--expect-exit 1` -> 403). Post while stopped -> `halted=true, halt_reason="stopped_by_human"`. Resume via `POST /api/v1/ops-groups/proj-ops/stop` with `{"stopped":false,"by":"human-op"}`, then query `amg_ops_group_messages` with `target_role: "hornet"` and confirm `addressed` vs `context` partitioning.
7. **Cleanup.** Kill background SSE client and run `$H cleanup --run <run>`.

## Gotchas

Blockquotes (`> @Watcher`) only mask when `>` begins a line (`\n> ...`), not inline mid-sentence. `OpsGroupPostResult` nests per-message metadata under `.message` while `delivered_live`, `held_offline`, and `unknown_mentions` are top-level `omitempty` fields. Unknown `group_id` or missing roles return 400 on HTTP and CLI tool calls; role spoofing and agent `stopped=false` attempts return 403.
