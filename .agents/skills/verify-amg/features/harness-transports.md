# Runtime sessions and integration entry points

A `new-session` subscription must create a real session in its registered Runtime with a user-accessible display/interaction entry, or via outbound `amg host` reverse-runtime connections. AMG routes creation and records results; the gateway owns no Harness process and no runner package.

## Sub-features

- `durable-launch` & `tool-launch` start an authoritative session from `amg subscription put` or `amg_subscribe(mode="new-session")`, outliving creator end.
- `snapshot` freezes `runtime`/`harness`/`workspace`/`instruction`/`args` plus `launch-budget` and `delivery-policy` at creation.
- `receipt` requires the launched session's own `amg_open`/report receipt and Runtime native transcript (`tern inspect --json` -> matching pane's `omp_session_file`).
- `entry-display` requires the provider's returned display entry to target the very session named by the Runtime reference with an executable local program. **Known product compatibility gap:** `examples/plugins/tern_runtime` returns `['<tern>','ctl','session','switch',<name>]`, which older Tern installs without a running `serve` socket reject (`/tmp/tern.sock Connection refused`) even while `send`/`inspect` work; record `trigger.runtime_entry_local_display` as failed when encountered without editing provider or assertion.
- `launch-failure` records unavailable/refused Runtime creation without falling back to a gateway-local runner.
- `runtime-registration` & `amg host` cover gateway-managed Runtime plugins (`examples/plugins/tern_runtime` declaring `tern-local` [`omp`, `codex`], `tern-host-c1`, `tern-box-c1`; optional `examples/plugins/herdr_runtime` declaring `local`, `host-c1`, `box-c1`) and outbound reverse-runtime hosts (`amg host` over `/api/v1/hosts/*`).
- `transport` exposes one catalog (`GET /api/v1/tool-schemas`, currently **24** clean-gateway tools: 18 built-in + 6 in-process App tools) across CLI (`amg tool`), HTTP (`POST /api/v1/tools/{name}`), stdio MCP (`amg mcp`), and Streamable HTTP MCP (`/mcp`, 15m idle timeout). `/api/v1/tool-schemas` supports strong `ETag`, `Cache-Control: no-cache`, `If-None-Match` (`304` + weak tags), `Vary: Accept-Encoding` gzip (`>=1024B`), and `publishMCP()` invalidation. Operation identity uses `Idempotency-Key`, `_meta["amg/operation-id"]`, or `--operation-id` (refused on `amg mcp`).
- `agent-connect` & `install-artifacts` cover `amg connect <url> [--token-file] [--json]` (validates `/api/v1/hello` + `/api/v1/tool-schemas`, atomically writes `~/.amg/client.json` / `AMG_CLIENT_CONFIG` at mode `0600` without registering a session; legacy `--harness/--session/--workspace/--output` exports standalone `0600` MCP config if the session does not conflict with an existing harness), `amg setup` / `amg unsetup` for `omp`, `pi`, `codex`, and `claude-code` (using `AMG_SETUP_STATE_DIR`, `--no-prompt` for `SKILL.md`, and mandatory `shared/turn_hold.ts`), plus `amg integrations --json` and `amg config mcp show --host <h>`.
- `omp-and-pi-extensions` dynamically register schemas (`amg_wait` stripped), cache schemas in `~/.amg/cache/tool-schemas-*.json` (`0600`, `allowStale: true`), stream SSE heartbeats (`15s`), gate `notification`/`task_message` through `TurnEndHoldGate` (`extensions/shared/turn_hold.ts`: Anthropic/Claude 350ms, Google/Gemini 300ms, OpenAI/Codex 250ms, default 200ms; `AMG_MODEL_PROVIDER`, `AMG_TURN_HOLD_MS` up to 5000ms, hard ceiling 2000ms), wake idle OMP with `{triggerTurn:true}` and busy OMP with `{deliverAs:"aside",triggerTurn:true}`, log silently in OMP by default (`AMG_DEBUG_LOG_FILE`), keep OMP `session_shutdown` resumable (detaches without `/end`, unlike Pi calling `/end`), and wrap native `task`/`write` in OMP. Note `shared/turn_hold.ts` is mandatory in both `amg setup` (`exthost.go`) and `tern_runtime`/`herdr_runtime` `ExtensionBundle` deploys.
- `native-plugins` cover three shipped plugins outside `amg setup`:
  - **Claude Code (`plugins/claude/`)**: `SessionStart`/`UserPromptSubmit`/`SessionEnd` hooks (`Stop` unwired), `amg mcp` bound by `CLAUDE_CODE_SESSION_ID`.
  - **Codex (`plugins/codex/`)**: `SessionStart`/`UserPromptSubmit`/`PostToolUse`/`SessionEnd` hooks, SSE watcher + optional `[AMG wake]` idle wake, stdio MCP bridge scoped strictly by `x-codex-turn-metadata`, `amg_delegate`/`amg_reply` aliases, resumable sessions (`plugins/codex/tests/`).
  - **Antigravity (`plugins/agy/`)**: `SessionStart`/`PreInvocation`/`Stop` hooks, background `watch` daemon + `<amg-live-events>` / `<amg-active-subscriptions>` / FAC-16 hints, optional LS idle wake (`ANTIGRAVITY_LS_ADDRESS` + `ANTIGRAVITY_CSRF_TOKEN`), 6-eager / lazy `amg_gateway` MCP server with ETag/gzip cache, `amg_delegate`/`amg_reply`, fail-closed session scoping exclusively via `_meta["antigravity.google/conversation_id"]`, and first-Inbox `0600` token adoption (`plugins/agy/tests/`).
- `native-lifecycle` covers `amg-mac` (`dist/AMG.app/Contents/MacOS/amg-mac`): AppKit + WKWebView shell spawning owned `amg serve --listen 127.0.0.1:0`, status menu (`打开 AMG`, `重新加载`, `退出 AMG`), origin-pinned `window.amgNative.managementRequest` bridge, persistent service on window close, and clean child reap on quit.

## How to get to it (user POV)

Configure Agent defaults via `[data-sheet-toggle="agent"]` (`#agent-runtime`, `#agent-harness`, `#agent-workspace`, `#agent-args`, `[data-save-agent]`). Integration guide uses `.rail [data-view="connect"]`. Client onboarding runs `amg connect <url>` -> `amg setup <harness>` -> `amg doctor --json --harness <harness>`, or installs `plugins/claude`, `plugins/codex`, or `plugins/agy` directly. Keep `AMG_CLIENT_CONFIG` and `AMG_SETUP_STATE_DIR` inside disposable run directories when testing.

## Driving it with existing smoke and browser

Preconditions:

- Real model launches require `omp`, model auth, Go, and repository example/channel plugins. `amg setup` embeds `extensions.Assets` (`shared/turn_hold.ts` included); Runtime providers deploy what their own manifests declare.
- Remote targets (`tern-host-c1`, `tern-box-c1`) require non-loopback `AMG_GATEWAY_URL_HOST_C1` / `AMG_GATEWAY_URL_BOX_C1` / `AMG_REMOTE_GATEWAY_URL` and SSH reachability.

Steps:

1. **Isolated onboarding, `setup`/`unsetup`, `integrations` & `config mcp show`:**
   ```sh
   R=<run>; D=.amg/logs/verify-amg/$R
   AMG_CLIENT_CONFIG=$D/client.json AMG_SETUP_STATE_DIR=$D/setup $H cli --run $R -- connect --json
   AMG_CLIENT_CONFIG=$D/client.json AMG_SETUP_STATE_DIR=$D/setup ./bin/amg setup omp --dry-run --json --config-root $D/omp-home
   AMG_CLIENT_CONFIG=$D/client.json AMG_SETUP_STATE_DIR=$D/setup ./bin/amg setup omp --json --config-root $D/omp-home
   test -f "$D/omp-home/.omp/agent/extensions/amg/lib/shared/turn_hold.ts"
   ./bin/amg integrations --json && ./bin/amg config mcp show --host claude-code --url "$URL"
   AMG_CLIENT_CONFIG=$D/client.json ./bin/amg doctor --json --url "$URL" --harness omp --session verify-receiver
   AMG_CLIENT_CONFIG=$D/client.json AMG_SETUP_STATE_DIR=$D/setup ./bin/amg unsetup omp --json --config-root $D/omp-home
   ```
   Require `client.json` mode `0600`, `schema=amg.connect.v1`, `mode=binding`, `status=connected`, `turn_hold.ts` deployed, and clean removal on `unsetup`. For legacy single-file MCP export (`$H connect --harness claude-code --session <fresh-id> ...`), use a session ID not already registered under another harness (otherwise registration conflict rejects it) and verify `0600` output.
2. **Stdio MCP catalog & operation ID parity:** Drive `bin/amg mcp --url "$URL" --session verify-receiver` with `initialize`, `tools/list` (verify **24** tools), and `tools/call` `amg_apps` carrying `_meta["amg/operation-id"]`.
3. **Runtime directory & multi-host preflight:** Install `examples/plugins/tern_runtime`, run `$H runtimes --run $R` (`GET /api/v1/runtimes` + `amg_runtimes`) and `$H journey-preflight --run $R` (verifies local, `host-c1`, and `box-c1` `tern --version`, `ls_exit=0`, and remote OMP binary presence), then uninstall `tern_runtime`.
4. **Extensions & Native plugin suites + live `agy` smoke:**
   ```sh
   bun test extensions/shared/turn_hold.test.ts extensions/shared/tool_specs.test.ts extensions/omp/lifecycle.test.ts
   go test ./internal/harness/setup -run TestExtensionSource
   go test ./examples/plugins/tern_runtime ./examples/plugins/herdr_runtime -run 'Test.*DeployedBundle|TestLoadExtensionContent'
   python3 -B -m unittest discover -s plugins/codex/tests -v
   python3 -B -m unittest discover -s plugins/agy/tests -v
   agy plugin validate --strict ./plugins/agy
   ```
   Against the owned gateway (`AMG_URL=$URL AMG_STATE_DIR=$D/agy-state`), run `amg_agy.py hook session-start` + stdio `amg_agy.py mcp` (require `tools/list` contains `amg_delegate`/`amg_reply` and `tools/call` without `_meta["antigravity.google/conversation_id"]` returns `isError: true`, then kill any spawned `watch.pid` afterwards). Run `AMG_URL=$URL python3 plugins/claude/scripts/smoke.py`: **known smoke defect (verified live 2026-11-23):** `plugins/claude/scripts/smoke.py:332` hits `60 pass / 1 fail` because `MCP-created inbox belongs to the live session` still asserts pre-FAC-52 `inbox.owner_id == LIVE_SID` instead of the profile-derived `agent_<hash>` owner.
5. **Full Runtime smoke (when real model credentials & local/remote Tern sessions are being exercised):**
   ```sh
   go run ./scripts/smoke.go --gateway-bin ./bin/amg --repo . --evidence-dir .amg/logs/verify-amg/harness-integration --runtime-plugin examples/plugins/tern_runtime --runtime-harness omp --runtime-id tern-local
   ```
   Inspect `runtime.registered_target`, `trigger.runtime_real_session_launch`, `trigger.runtime_amg_open_receipt`, `trigger.runtime_no_repeat_same_event`, `trigger.runtime_entry_local_display`, `subscription.*`, `unregistered_runtime_rejected_at_creation`, `trigger.unavailable_runtime_explicit_failure`, `cli.tool_call_matches_other_transports`, and `sse.data_frames`. **Known `scripts/smoke.go` defects (not edited here):**
   - `mcp.remote_initialize_tools_list_call` and `mcp.stdio_initialize_tools_list_call` compare live exposed **24** tools against `canonicalTools`'s **19** (missing `amg_session_facts`, `amg_channels`, `amg_ops_group_post`, `amg_ops_group_messages`, `amg_ops_group_stop`).
   - `subscription.cancel_does_not_stop_started_session` expects cancelled rows to vanish rather than carry `status=cancelled`.
6. **Connect browser UI & Mac native host:** Click `.rail [data-view="connect"]` to capture onboarding instructions (`[data-sheet-toggle="agent"]` appears on Agent subscribers only). For Mac-only changes, run `make mac`, launch `dist/AMG.app/Contents/MacOS/amg-mac --data-dir .amg/logs/verify-amg/native-owned/data`, verify accessibility IDs (`amg.window.main`, `amg.webview.main`, `amg.statusitem.button`, `amg.menu.item.open`, `amg.menu.item.reload`, `amg.menu.item.quit`), hide/reopen/reload/quit, and inspect `data/logs/amg-mac.log`.

## Gotchas

`launch_settings` is additive (conflicting harness/workspace errors rather than overwriting). `amg setup` writes config artifacts only (`doctor` reports `harness.not_wired` until a live session registers). On cleanup of Runtime drives, confirm owned native sessions have ended and remove their session-scoped deployment directories on the owning host while leaving shared Runtime state untouched. (Note minor internal doc drift in product code: `cmd/amg/setup.go` usage text omits `pi`, and `internal/harness/registry.go` retains pre-resumable OMP / Codex comments.)
