# Channel questions and answers

An Agent asks one human a question through a channel App and later reads what happened to it. The channel App owns the platform send; AMG owns the question row, the forced answer subscription and the state machine. `amg_ask` is the only tool: one call either asks or reads, never both.

## Sub-features

- `ask` creates a question with `app`, `target` (the channel's own receiving address), `question` and optional `options` and `deadline`. Options are at most 20 with unique, non-empty ids and non-empty labels; a new deadline must be in the future (replaying an existing operation whose deadline has passed is allowed, because the row already exists). Only an App that declares `ask.answer_type` accepts questions.
- `read` returns one question's state by `ask_id` or `correlation_id`, scoped to the calling session. A reference plus creation fields is refused; two references are accepted (`ask_id` wins).
- `state` is `sending`, `sent`, `unknown`, `answered`, `expired` or `ended`, with `message_id`, `sent_at`, `subscription_id`, `answer_event_id`, `created_at` and `resolved_at`. `sending` is only observable concurrently - a restart rewrites a stale `sending` to `unknown`.
- `delivery-order` is the contract: the question row, the forced in-session notification subscription and the deadline schedule are durable before the channel is asked to send, so an answer can never arrive for a session with no way to receive it. The send is bounded (15s) and never retried.
- `no-resend` is absolute: replaying the same transport operation id, scoped to `(caller session, operation id)`, returns the stored state; the same id with a different request is `ErrAskConflict`. A timeout, a `Dispatched=true` failure or a receipt without `message_id` becomes `unknown` and keeps everything; only a definitive refusal (`Dispatched=false`) deletes the row, subscription and schedule and returns the channel error.
- `answer` must be the asking App's own event type carrying the question's `correlation_id`, while the question is unresolved. It sets `answered` with `answer_event_id`, deletes the forced subscription and cancels the schedule.
- `expiry` is either the deadline schedule firing or any read after `deadline_at`; it settles `expired` with `resolved_at`, cancels the schedule, and a later real answer cannot move it. `answer_event_id` stays empty in that case.
- `end` covers `EndSession` of the asking session *and* any termination of the forced subscription: unresolved questions settle `ended`, the deadline is cancelled, and a late answer is kept only as the channel's own event (`answer_event_id` stays empty). Reads still work for a registered, ended session; new questions from it are refused.
- `single-outstanding` allows one unresolved question per caller session; a second ask is refused with `ErrAskPending`. Each failure class therefore needs its own session when several questions stay pending.
- `state-caveat` the state keeps echoing `subscription_id` after resolution even though the subscription row is gone: prove the deletion with `amg_subscriptions`, never with that field.
- `answer-visibility` the forced notification subscription is an ordinary in-session row, so the next turn's `<amg-active-subscriptions>` projection shows it (App plus the `correlation_id` predicate) while the question is unresolved, and it disappears from that projection once the question is answered, expired or ended. This is model-visible state, not a second notification path.
- `answer-duplicate` an answer for a question that is already `answered` is ignored: the stored `answer_event_id` and `resolved_at` stay those of the first answer, no new notification is produced (the forced subscription is already deleted), and the later answer event remains only as the channel's own event.

## How to get to it (user POV)

Agents call `amg_ask` with `app`/`target`/`question` and read it back with `ask_id`. People answer in the channel itself; the shared web UI has no ask surface (`web/` never references `amg_ask`). A channel App declares the capability in its manifest (`examples/plugins/channels/lark` declares `answer_type: question.answered`), and `amg_catalog` for that App shows `ask.answer_type`.

## Driving it with the owned ask channel

Preconditions: an owned run with `launch`, `doctor`, `seed`, plus Go. `internal/plugin/testdata/askchannel` is a real channel process with a file-based fake platform: it records every question as `asked_<n>.json` (one global, 1-based sequence) and releases the answer when a `go_<n>` file appears. Targets: `answer` (receipt now, publish the answer on signal), `silent` (receipt now, never answers and starts no publisher), `refuse` (definitive refusal), `refuse-sent` (refusal that may have been dispatched, with a late-answer publisher), `die`, `no-id`, `answer-wrong` (answer carries a foreign correlation id), `hang`.

1. **Build and install it.**
   ```sh
   go build -o .amg/logs/verify-amg/<run>/askchannel ./internal/plugin/testdata/askchannel
   mkdir -p .amg/logs/verify-amg/<run>/ask-control .amg/logs/verify-amg/<run>/ask-plugin
   ```
   `ask-plugin/plugin.json` names the built binary and the control directory; install it with
   `$H http --run <run> --method POST --route /api/v1/plugins --json '{"path":"<abs>/.amg/logs/verify-amg/<run>/ask-plugin"}'`, then require `$H cli --run <run> -- tool amg_catalog --session verify-receiver --json '{"app_id":"askchannel"}'` to show `ask.answer_type=askchannel.answer`:
   ```json
   {"id":"askchannel","name":"Ask Channel","version":"1.0.0","protocol_version":1,
    "command":"<abs>/.amg/logs/verify-amg/<run>/askchannel",
    "env":{"ASKCHANNEL_DIR":"<abs>/.amg/logs/verify-amg/<run>/ask-control"},
    "apps":[{"id":"askchannel","name":"Ask Channel",
      "schema":{"$schema":"https://json-schema.org/draft/2020-12/schema","title":"AskChannelEvent","type":"object","properties":{"type":{"type":"string","enum":["askchannel.answer"]},"correlation_id":{"type":"string"},"data":{"type":"object","properties":{"answer":{"type":"string"},"sequence":{"type":"integer"},"foreign":{"type":"boolean"}}}}},
      "delivery":{"modes":["in-session"],"default_mode":"in-session"},
      "ask":{"answer_type":"askchannel.answer"}}]}
   ```
2. **Register extra sessions first.** Each unresolved question needs its own caller. Register `verify-ask-2` for expiry, `verify-ask-3` for a missing receipt id and `verify-ask-wrong` for a foreign answer:
   ```sh
   $H cli --run <run> -- session register --json '{"id":"verify-ask-2","title":"Ask expiry"}'
   $H cli --run <run> -- session register --json '{"id":"verify-ask-3","title":"Ask no receipt"}'
   $H cli --run <run> -- session register --json '{"id":"verify-ask-wrong","title":"Ask foreign answer"}'
   ```
   End each caller only after its final creation step; an ended session cannot ask again.
3. **Ask and answer.** `$H cli --run <run> -- tool amg_ask --session verify-receiver --operation-id ask-1 --json '{"app":"askchannel","target":"answer","question":"Ship it?","options":[{"id":"yes","label":"Yes"}],"deadline":"<now+10m RFC3339>"}'`. Require `status=sent`, a `message_id`, a `correlation_id`, a `subscription_id`, and exactly one `asked_1.json`.
4. **Replay and conflict.** The identical body with `--operation-id ask-1` must return the same `id`/`correlation_id`/`message_id` and still one `asked_*.json`. A different body under the same id must fail: `$H cli --run <run> --expect-exit 1 -- tool amg_ask --session verify-receiver --operation-id ask-1 --json '{"app":"askchannel","target":"silent","question":"Different body"}'`. A second outstanding question on the same session is refused the same way (`ErrAskPending`); helper flags go before `--`, the forwarded command after it.
5. **Release this question's answer.** Touch the `go_<n>` whose `<n>` matches *this* question's `asked_<n>.json`, not a fixed number, then read `{"ask_id":"<id>"}` until `status=answered`; open `answer_event_id` with `amg_open` and require `correlation_id` equal to the question's and `data.answer=yes`. Require the forced subscription to be gone from `amg_subscriptions`.
6. **Expiry rejects a real late answer** (`--session verify-ask-2`). Ask with `"target":"answer"` and a deadline a few seconds ahead; wait past it and require `expired` with `resolved_at`. Then release that question's `go_<n>`, observe its `answer_<n>.json` record and require the question to stay `expired`. The fixture really publishes the answer; `silent` plus a `go_` file proves nothing. `answer_event_id` must stay empty.
7. **A missing platform message id is `unknown`, not a refusal** (`--session verify-ask-3`). Ask with `"target":"no-id"`: require exit 0, `status=unknown`, empty `message_id`, one new `asked_<n>.json` and no resend. A separate `refuse` case returns an error and leaves no row; a `refuse-sent` case needs another caller because it remains unresolved.
8. **Foreign correlation and end** (`--session verify-ask-wrong`). Ask with `"target":"answer-wrong"`, release that question's `go_<n>` and observe the fixture's answer record. Require the question to remain `sent` while the foreign-correlated event is stored under the channel App. End `verify-ask-wrong` and query its question again: require `status=ended` and empty `answer_event_id`. Compare subscriber ids before and after to prove that no additional session appeared.
9. **Cleanup.** Uninstall the plugin, `$H cleanup --run <run>`; evidence: every tool response, the control-directory records, the answer event and the two subscriber listings.

The existing suite covers the same chain: `go run ./scripts/smoke.go --gateway-bin ./bin/amg --repo . --evidence-dir .amg/logs/verify-amg/ask --scenario channel.ask`. Require its `channel.*` checks and read `smoke-results.json`.

## Gotchas

A sent question is never re-sent, so `sent` or `unknown` without an answer is a normal state, not a reason to call again. The answer is the channel's own event, not an Inbox message; `correlation_id` is minted by Core and `amg_send` rejects it by name. A question resolved by expiry or by session end never gains an `answer_event_id`, even when a real answer arrives afterwards - only the channel event remains. Reading a question's state is not a business outcome: only the answer event proves the human answered.
