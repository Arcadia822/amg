# verify-amg sources and decisions

Class is workflow-process. Primary shape is script-backed-workflow. A small stdlib Python helper owns dynamic-port startup, process ownership, CLI/HTTP transcripts and cleanup. Plain instructions were rejected for PID/data ownership and evidence retention, not replaced for feature-specific integration assertions. Existing scripts/smoke.go remains the full integration harness.

| Source | Authority | Contribution |
|---|---|---|
| User create-verification-skill instructions and feature-map-example | Requested contract | Exact skill root, required sections, four feature headings, one executed proof |
| README.md, Makefile | Project docs and executable build commands | Go build, static web UI, native Mac host, smoke entry |
| cmd/amg/main.go, internal/api/server.go, internal/api/tools.go | Current implementation | Startup flags, readiness, routes, actual CLI/tool arguments |
| web/app.js | Current implementation | data-* selectors and read-only detail behavior |
| internal/core/service.go | Current implementation | Direct delivery, independent unread/seen state |
| scripts/smoke.go, docs/development/smoke.md | Existing real verification harness | Full integration, model prerequisites, isolated process groups and retained evidence |
| docs/development/mac-host.md | Native host implementation notes | WKWebView boundary, accessibility IDs and teardown |
| `.amg/standing-orders.md` | Project workflow | Preserve real user observations and require real verification |
| skill-writer and principle-prove-it-works | Authoring/verification guidance | Skill format, maintained maps, real-artifact proof |
| 2026-10-15 user journey and approved integration contract | Accepted target behavior | Stable named Inbox, program senders, original-session continuation, serial busy turns, missed notifications never auto-injected, manual authenticated cursor history pagination (scope=retained), duplicate identification via dedup_key, explicit takeover, clear badges marking seen with independent clear notifications; Runtime is mandatory locally and remotely and both providers are optional plugins; AMG is not a runner |
| docs/interfaces.md, docs/Architecture.md, docs/development/plugin-sdk.md, docs/Roadmap.md | Recorded requirements, not proof of implementation | Runtime launch snapshot, plugin registration, heartbeat versus creation result, display and interaction requirements, and unimplemented contract boundaries |
| `.amg/throughput.md` | Current delivery checkpoint | Skill-first sequence, local OMP and host-c1/box-c1 roles, independent evidence and design checkpoints |
| 2026-10-27 source wave (seven area reports) and the surfaces they mapped: `internal/taskapp`, `internal/timerapp`, `internal/core/ask.go` + `internal/api/ask.go` + `internal/plugin/testdata/askchannel`, `internal/storage` + `internal/core/appcontext.go`, `cmd/amg/doctor.go` + `cmd/amg/status.go`, `cmd/amg/outbox.go` + `internal/outbox`, `internal/core/vault.go` + `internal/api/vault.go` | Current implementation, verified by source review before being written | Feature boundaries, strict rejection lists, default notifications and operators, `once`/`deadline`/launch-budget semantics, Runtime harness validation, ask state machine, document CAS and envelope, outbox flush order, vault declarations; owned fixtures `scripts/fixtures/vault_dual_app` and `scripts/fixtures/appstate_probe` |

Coverage includes startup/readiness, owned-instance diagnosis, browser actions, production CLI/API state, failure evidence and cleanup, plus the required coordinator and Runtime journey in SKILL.md. Current new-session launches go through the registered Runtime directory; `examples/plugins/tern_runtime` (declaring `tern-local`, `tern-host-c1`, `tern-box-c1`) is the end-to-end provider and `examples/plugins/herdr_runtime` (declaring `local`, `host-c1`, `box-c1`) remains an optional one, and the gateway owns no Harness process, so only dated historical evidence runs are legacy. New acceptance rows are not claimed as implemented or exercised by the focused proof.

Should trigger for 'verify AMG idle coordinator continuation', 'prove Inbox takeover and catchup', 'verify local OMP with host-c1 and box-c1', 'prove Runtime-created sessions are interactive', and the existing event/subscription/UI checks. Should not trigger for protocol design without verification, marketing diagrams, or verifying another app.

Retrieval uses executable commands and current project requirements. The new verification contract was updated before feature implementation as requested. Missing APIs and Runtime capabilities are failures or blockers, not fictional commands or passing fixtures. Maintain exact executable recipes with the subsequent implementation and preserve every historical evidence run.
