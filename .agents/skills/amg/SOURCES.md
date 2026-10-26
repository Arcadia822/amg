# Sources

- Linear FAC-29, "行为 Skill amg 与默认工具精简": the behavior skill and the tool-journey decision.
- `docs/research/2026-10-25-app-roadmap.md` sections 3.2 and M6: install and behavior skills are still missing; tool count is decided by the full install, discover, read and subscribe journey, not forced to six.
- `internal/api/tools.go` (`ToolSpecs`, `Definitions`): the served tool list and every argument contract.
- `internal/api/tools_test.go`: the wire behavior of the served definitions.
- `cmd/amg/connect.go` and `cmd/amg/main.go`: `amg tool`, `amg mcp`, and how the gateway definition list reaches a host.
- `extensions/omp/index.ts`: the extension long-poll on `amg_wait`, idle and busy injection, and the rule that silent subscriptions stay silent.
- `extensions/shared/hints.ts`: unread hints are counts only, fetched on a timer, never message bodies.
- `docs/Architecture.md`, `docs/Product.md`, `docs/data-model.md`: progressive disclosure, seen semantics, notification best effort and retained history.
- `.agents/skills/verify-amg/features/*`: shipped CLI, MCP and Inbox behavior used to keep commands real.
- A local isolated gateway (`amg serve` on a temporary data directory) was used to confirm the live tool list, the CLI business calls, MCP discovery, and the silent-subscription / idle behavior.
