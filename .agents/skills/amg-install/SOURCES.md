# Sources

- Linear FAC-369, "amg-connect Agent 自主安装与验证技能": the single-agent install and verification skill, its flow (probe, connect, setup, doctor) and the closed-loop tool check.
- Linear FAC-368, "amg connect 与 harness setup 自动接入命令": `amg connect <url>` persists the gateway, `amg setup <harness>` writes the host-native entry for `omp`, `codex` and `claude-code`, and `amg doctor` diagnoses the result. This skill depends on that CLI and treats it as the authority.
- The prior `.agents/skills/amg-install/` revision (FAC-25 preflight, FAC-30 roundtrip gate): the deployment decision table, the self-check script, and the roundtrip append carried forward.
- `cmd/amg/main.go`, `connect.go`, `setup.go`, `doctor.go`, `status.go`, `integrations.go`: command surface, flags, exit codes, and the stable report schemas (`amg.doctor.v1`, `amg.integrations.v1`, `amg.setup.v1`).
- `cmd/amg/gateway.go` (`normalizeGatewayURL`, `gatewayURLDiagnostic`): the address rules the preflight mirrors, so a value the CLI would reject is reported by reason and never echoed.
- `internal/harness/setup/*`: ownership records, atomic writes, dry-run, backup, conflict refusal, exit codes 0/1/2/3/4, JSON-member versus whole-file writes, and the extension layout with its shared-module copy list.
- `internal/harness/{registry,detector}.go`: harness facts, `autonomy.setup`, capabilities, install and verify commands, and read-only detection.
- `cmd/amg/setup.go` (`buildMCPSnippet`, `MCPEntry`): the installed entry shape and `--session-env CLAUDE_CODE_SESSION_ID` for Claude Code.
- `extensions/omp/index.ts`, `extensions/pi/index.ts`: dynamic tool registration from `GET /api/v1/tool-schemas` with `amg_wait` filtered out, `context`-hook hints, and session identity from `ctx.sessionManager`.
- `extensions/shared/endpoint.ts` importing `./sse.js`, and `extensions/shared/hints.ts`: the installed package's relative import graph, which the self-check must resolve because a partial copy installs cleanly and fails only at host load.
- `extensions/codex/session_start.sh`, `extensions/codex/amg_mcp_bridge.py`: session identity from the hook payload and turn metadata, else a `0600` id file; no Codex build exports a `CODEX_SESSION_ID`.
- `plugins/claude/*`: the native plugin path and `SessionStart` stdout as host context.
- `docs/development/agent-connect.md`, `doctor.md`, `harness-capabilities.md`, `install-roundtrip-demo.md`, `server-packaging.md`: published contracts this skill restates rather than redefines.
- `scripts/install-roundtrip-demo.sh`: host modes `claude`, `omp`, `manual`; there is no `codex` mode.
- Decisions: keep one canonical install skill instead of adding an `amg-connect` duplicate; keep the CLI report as the only authority for host state; report a build without the URL-form `connect` instead of emulating the flow from the single-session export; let the preflight resolve `--url` > `AMG_URL` > the persisted top-level `url` > the loopback default, normalize the winner exactly like `cmd/amg/gateway.go`, and read nothing from the client config except `url` and the `token_file` path.
- Decisions (address threading): the selected address is an explicit `--url "$GW_URL"` on every `setup` and `doctor` call, because both resolve `--url` before `AMG_URL` and a leftover environment value would otherwise silently outrank the persisted target; step 3 starts the gateway at the preflight's `gateway.url` and restores a silent persisted loopback address instead of substituting the default port; `normalize_url` rejoins urllib's split `;params` segment so a mounted gateway such as `/amg;tenant=blue` is probed at the address the CLI keeps.
- Gaps: no automated Codex roundtrip receipt; `doctor` has no loaded-state proof by design; Windows is not covered.
