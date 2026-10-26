# Vercel deployment signals App

A production App for Vercel deployment signals. It recognizes official Vercel
webhooks, normalizes them deterministically, and merges the current state of one
project environment. It is read-only: no deploy, promote, rollback, token or
orchestrator, and it holds no Vercel credential.

Scope is Vercel only. Email, Stripe/X/calendar business signals and generic
polling sources are explicitly out of scope.

## Official shape this App is built from

The implementation follows the published webhook contract; the same URLs are
the source-shape evidence for this App.

| Fact | Evidence |
| --- | --- |
| Webhook envelope: `type`, `id` (delivery id), `createdAt`, `region`, `payload` | <https://vercel.com/docs/webhooks/webhooks-api#payload> |
| Deployment event types and payload fields (`payload.deployment.*`, `payload.project.id`, `payload.target`, `payload.deployment.meta`) | <https://vercel.com/docs/webhooks/webhooks-api#supported-event-types> |
| Signature: `x-vercel-signature` is the HMAC-SHA1 of the raw body with the webhook secret | <https://vercel.com/docs/webhooks/webhooks-api#securing-webhooks> |
| Failed deliveries are retried for up to 24 hours, which is why stale events can arrive late | <https://vercel.com/docs/webhooks/webhooks-api#delivery-attempts-and-retries> |

Correction to the planning text in FAC-48: the official failed-deployment event
type is `deployment.error`. `deployment.failed` does not exist and is not
recognized. Legacy dash-named events (`deployment-error`, `deployment-prepare`,
...) are not mapped: Vercel no longer lets new webhooks subscribe to them.

Supported event types:

- `deployment.created`
- `deployment.ready`
- `deployment.error` (the failed-deployment signal)
- `deployment.canceled`
- `deployment.promoted`

## Install and run

The App is an ordinary external plugin: a stdio JSON-RPC 2.0 process plus
`plugin.json`. Nothing besides the Go toolchain that this repository already
needs is required, and no Vercel CLI, token or `vercel` command is involved.

```sh
# From the repository root, against a running gateway:
go build -o bin/amg ./cmd/amg
./bin/amg plugin install examples/plugins/vercel_app

# Equivalent HTTP route:
curl -sS -X POST http://127.0.0.1:<port>/api/v1/plugins \
  -d '{"path":"examples/plugins/vercel_app"}'
```

The gateway starts the plugin with `go run .` in this directory and keeps one
process for the registry lifetime. `plugin.json` is the single source of the App
declaration: the plugin answers the `apps` RPC with the manifest's own bytes, so
the schema, templates and delivery declaration cannot drift from the catalog the
gateway compiled.

Then point a Vercel project webhook at the gateway's `POST /webhook` endpoint
(Vercel dashboard: Settings → Webhooks) and select the deployment events above.
No AMG credential is stored, and this App never calls the Vercel API.

## Recognition, dedup and merge

Recognition requires the documented envelope: an official deployment event type,
a webhook delivery id and `payload.deployment.id`. The `x-vercel-event` header,
when present, must agree with the body's `type`. Any other body falls through to
the generic webhook App, so a foreign payload is never claimed as a Vercel event.

- **Dedup** uses the official delivery id: `vercel:<id>`. A retried delivery
  returns the already admitted event instead of producing a second one. A
  numeric id keeps every digit; the gate never rounds it through a float.
- **Timestamps** come from `createdAt` (epoch milliseconds or ISO 8601). A
  missing or unreadable value is left unknown rather than invented: the plugin
  stamps nothing, and the gateway records its own reception time as
  `occurred_at` for an unknown inbound time.
- **Summary** is deterministic (no model call): `[Vercel] <status> <project>
  <environment>` with URL, short commit and deployment id in the body, capped at
  the platform's 40/120-rune limits. A superseded signal is suffixed `(stale)`.
- **Merge scope** is one project environment:
  `vercel:deployment:<project>:<environment>`. `production` and `staging` keep
  their target name; a null target is `preview`. A payload without any project
  identity claims no current state. `deployment.promoted` carries no target
  because its official meaning is that the deployment started serving
  production traffic, so it composes the `production` state.
- **Ordering** remembers the deployment that currently owns each environment.
  Only that deployment's later events, or a deployment whose official
  `createdAt` is not older than the slot's, update the state. A deployment the
  environment already replaced (or proved older) keeps its later signals in
  history under its own key (`...:<deployment id>`) with a `(stale)` summary, so
  a late failure can never turn a newer ready deployment into failed even when
  its own event time is newer. This contains Vercel's up-to-24-hour retries and
  out-of-order deliveries. A signal without a time cannot prove it is newer than
  a current state whose time is known, so it is kept as history too.
  `deployment.promoted` is an explicit traffic statement rather than a late
  observation: a promotion of an older deployment with a newer event time takes
  the production slot (a rollback), while a retried promotion keeps its old
  `createdAt` and therefore cannot roll the state back.
- **History**: every admitted event stays readable through the ordinary App
  event routes; merge replacement only affects the current-state notification.

Ordering state lives in this plugin process, keyed by project environment, and
remembers up to 64 replaced deployments per environment (enough for the 24-hour
retry window). It rebuilds from the first event after a restart and never
affects dedup or history.

## Signature: declared here, verified at the inbound boundary

Vercel signs the raw body with the webhook secret and sends the result in
`x-vercel-signature` (HMAC-SHA1, hex). Signature verification belongs to the
gateway's trusted inbound boundary (FAC-35), which has not started yet.

This App therefore never marks a source verified. The gateway strips credential
headers, including anything named like a signature, before plugin recognition, so
the plugin cannot see the signature and does not pretend to check it. Until
FAC-35 verifies an inbound request, `source.verified` stays `false`; when the
trusted boundary later states `verified=true`, normalization preserves that
statement instead of overwriting it. The plugin itself never sets it.

## Ordinary App surfaces

- **View**: `GET /api/v1/apps` (or `amg tool amg_catalog`) lists the App with its
  schema, event types, fields and both delivery modes.
- **Read**: `GET /api/v1/subscribers/{id}/apps/vercel/events` and
  `GET /api/v1/subscribers/{id}/events/{event}` read history and the full stored
  payload. The stored `data` keeps every number (including ids beyond float
  precision) and every unknown key of the webhook body. Insignificant JSON
  whitespace is **not** guaranteed to survive: the plugin protocol is
  newline-delimited, and the gateway marshals the payload again on the RPC,
  storage and HTTP paths, so a pretty-printed delivery arrives normalized. The
  plugin itself splices the value it received into its response frame (it never
  re-encodes it), and a single-line payload is forwarded byte for byte; true
  byte-identical end-to-end passthrough would need a length-prefixed frame in
  the shared plugin protocol (FAC-21 scope), not this App.
- **Subscribe**: `POST /api/v1/subscriptions` (or `amg subscription put`)
  supports both `in-session` and `new-session` delivery, with filters such as
  `type eq deployment.error` and `data.payload.target eq "production"` (or
  `eq null` for preview). Filter values are validated against the App schema.
  The manifest also ships `production_deployment_failed`,
  `production_deployment_ready`, `preview_deployment_failed` and
  `preview_deployment_ready` templates.

There are no behaviors, resources or runtimes: this App observes deployments and
never acts on them.

## Verification

- `go test ./examples/plugins/vercel_app/` covers official-shape recognition,
  wrong-shape rejection, dedup ids (including a numeric id beyond float
  precision), deterministic summaries, merge scopes, the replaced-deployment
  failure sequence, the promotion-to-production merge and retried-promotion
  ordering, the stale marker under a long project name, payload framing,
  unknown timestamps and the verified-flag boundary.
- `go test ./internal/api/ -run TestVercelDeploymentSignalsThroughGateway`
  installs this plugin into a real registry (spawning the actual stdio process),
  posts official-shape bodies through the gateway's `POST /webhook` route, and
  asserts the catalog, filter validation, summaries, dedup, current-state merge
  replacement (including a replaced deployment's newer-time failure and a
  promotion composing the production state), stored payload numbers and history.

No real Vercel account, project or webhook signature was used. Real-platform
acceptance (a real preview failure plus a production ready through Vercel's own
delivery) is blocked until a real project and its webhook secret exist; this App
does not need that secret to run because verification is the FAC-35 boundary's
job. Do not claim real-platform verification before it is performed.

## Future wiring

The shared plugin SDK (FAC-21) will host the same normalizer and manifest as a
first-class App. This stdio component is the temporary production form, not a
second loop: the schema, fields, event types and merge rules in `main.go` and
`plugin.json` are the contract that migration keeps.
