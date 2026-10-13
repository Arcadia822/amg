# AMG M3 Harness 实际能力调查与 OMP 首条真实启动链路契约

本文档记录 AMG 项目针对主流 Agent Harness 的实际能力实测调查结果、首条真实启动链路（OMP）的技术契约，以及已落地的适配实现。

依据 AMG 核心约束（Standing Orders）与 `implementation-contract.md`：
1. **严禁推导与冒认**：会话内注入能力不等于新会话启动能力；MCP 工具调用不等于 Harness 插件注入；严禁“查找最新会话文件冒认 Session UUID”；严禁本地伪造随机 UUID 冒充 Harness ID。
2. **严禁假 fallback 与 echo launcher**：启动 Harness 必须启动真实进程并捕获**权威** Session ID；`exec.Start` 成功绝不算完成启动；未收到权威注册回调时必须显式失败，不得虚构新 ID。
3. **消除无证据判定**：删除“长时间无活动自动判定 session end”的猜测逻辑；会话结束严格以子进程退出或显式 `/end` 为准；严禁将单轮结束的 `Stop` hook 误当 session end。
4. **开发调度与产品边界**：herdr 仅为开发者本机的多 Session 调度工具，AMG 生产产品启动与会话生命周期严格自包含，不依赖 herdr。
5. **未安装 Harness 事实记录**：对未安装或缺失运行时前提的 Harness，如实记录状态、官方证据、访问前提与不可达项，不伪造支持、不笼统泛化。

---

## 一、OMP 权威源码证据与首条启动链路契约

### 1. 本机安装与版本
- **包名**：`@oh-my-pi/pi-coding-agent`，**版本** `18.10.3`
- **安装路径**：`/Users/arcadia/.bun/install/global/node_modules/@oh-my-pi/pi-coding-agent/`
- **全局可执行**：`/Users/arcadia/.bun/bin/omp`（`bin.omp = dist/cli.js`）

### 2. 权威源码位置与核心类型证据

#### A. Extension SDK（`src/extensibility/extensions/types.ts`）
- **`ExtensionAPI`**（行 1497-1620）：`on("session_start" | "session_shutdown" | "agent_start" | "agent_end" | "turn_start" | "turn_end" | "context" | ...)`、`registerTool(...)`。
- **`ExtensionContext`**（行 623-720）：`sessionManager`、`isIdle()`、`cwd`、`agent`、`mode`、`hasUI`。
- **TypeBox shim**：`ExtensionAPI.typebox: typeof TypeBox`（行 1505-1506，自 `@oh-my-pi/omptype/typebox`）；`ToolDefinition.parameters` 标注 “Zod, or TypeBox for legacy/extension compat”（行 816）。
- **工厂异步**：`runExtensionFactory` 以 `await factory(api)` 调用（`extensions/loader.ts:401`），**SDK 支持异步扩展加载**，可在加载期 `await fetch`。

#### B. Session Manager（`src/session/session-manager.ts`）
- **`ReadonlySessionManager`**（行 706-730）：`getSessionId()`、`getSessionFile()`、`getCwd()`、`getSessionDir()`、`getSessionName()`。

#### C. 无头 RPC 协议（`src/modes/rpc/rpc-types.ts`）
- **命令** `RpcCommand`：`prompt` / `steer` / `follow_up` / `get_state` / `new_session` / `abort` 等。
- **响应** `RpcResponse`：`prompt` 成功为 `{ type:"response", command:"prompt", success:true }`（`data` 非必需）。
- **`RpcSessionState`**（行 151+）：`sessionId`、`sessionFile?`、`isStreaming`、`isSettled`、`hasPendingAsyncWork`。
- 成功判定：**仅以 `success: true` 为充要条件**；`get_state` 是权威 `sessionFile` 的唯一来源。

#### D. 磁盘存储（`~/.omp/agent/sessions/`）
- 路径：`<escaped-cwd>/<timestamp>_<uuid>.jsonl`；活跃会话持有 `.<file>.lock.os`。
- 用于**佐证**会话存在，**不作为** Session ID 的权威来源。

### 3. 首条真实启动链路契约

#### A. 启动命令
```bash
omp --cwd <workspace> -e <amg-omp-extension> --mode rpc
```
- `--cwd` 对齐 Agent 设定的 `workspace`。
- `-e` 挂载 `extensions/omp/index.ts`。
- `--mode rpc` 建立 stdio 双向通道（仅在用户未显式传入 `--mode`/`-p`/`--print` 时追加，避免平行冲突）。
- **初始输入三要素**（见 `FormatInitialPrompt`）：模板概要 `[Title] Body` + `Event ID: <id>` + `Instruction: <instruction>`；严禁灌入完整原始事件。

#### B. 时序屏障（消除假成功）
1. `Manager.Launch` 在 `pendingLaunches[trigger_id]` 建立等待通道。
2. 子进程启动后，Extension 在 `session_start` 中取 `ctx.sessionManager.getSessionId()` 并 `POST /api/v1/sessions`（携带 `trigger_id`）。
3. AMG Core 收到注册后建立该会话对应的 `EventState`（未看红点与触发关联），再回调 `Manager.OnSessionRegistered`。
4. `Launch` 收到注册后**才**下发初始 Prompt。
5. 未注册且进程退出 / 超时 → 显式报错；**绝不**扫描目录冒认、**绝不**本地造 ID。

#### C. 会话终止与单轮空闲
- **Session End**：子进程退出（SIGCHLD）或收到 `POST /api/v1/sessions/{id}/end`。
- **HTTP 上报**：进程退出时 Manager 主动 `POST /api/v1/sessions/{id}/end`；**非 2xx 视为失败并返回错误**，不静默通过。
- **不自戕**：`/end` 的请求方常常就是 Harness 进程自身（其 `session_shutdown` hook 发起），因此 `OnSessionEnded` **不在 HTTP handler 内同步 cancel**，而是移出 map 后延迟（250ms）触发 `cancelFunc`，确保响应先写回；进程退出路径走 `removeActiveSession`（仅清理，不发信号）。
- **Turn Stop**：Extension `turn_end` + `ctx.isIdle()`；RPC `isSettled`。**不等于** session end。
- **删除**“长时间无活动自动 end”的猜测逻辑（长任务可达数十分钟）。

### 4. SessionDir 证据日志
`WriteEvidenceLog` 在 `SessionDir` 下写 `<session_id>.evidence.log`，记录：
`SESSION_UUID`、`TRIGGER_ID/EVENT_ID`、`INITIAL_PROMPT_ELEMENTS`（三要素）、`AUTHORITATIVE_SESSION_FILE`、`RPC_SEND/RPC_RECV`、`PROMPT_ACKNOWLEDGED/PROMPT_ERROR`、`STDERR`、`PROCESS_EXIT`。

### 5. 已落地实现（内部/harness 与 extensions）
| 文件 | 职责 |
| --- | --- |
| `extensions/omp/index.ts` | OMP 扩展：加载期动态拉取 `GET /api/v1/tool-schemas`（失败时用与主树 `internal/api/tools.go` 1:1 对齐的内置 Spec）；`Type.Unsafe` 注册；`session_start` 注册 / `session_shutdown` 结束上报；工具经 `POST /api/v1/tools/{name}` 转发，头带 `X-AMG-Session-ID` |
| `extensions/pi/index.ts` | pi 专用扩展：**零 OMP 运行时依赖**，同样的注册/结束/工具转发语义 |
| `internal/harness/manager.go` | `New/Launch/Notify/Close`；注册屏障；`ReportSessionEndHTTP`（非 2xx 报错）；`removeActiveSession`；延迟 `OnSessionEnded`；线程安全证据日志 |
| `internal/harness/omp.go` | OMP RPC 适配：1MB 缓冲帧解析（非 64K Scanner）、`get_state` 取权威路径、prompt 确认、stderr 转储 |
| `internal/harness/pi.go` | pi 适配：共享 RPC 方法（`sendPromptAndWait`/`queryState`）+ 扩展权威注册 |
| `internal/harness/codex.go` | Codex 适配：`codex` 启动 + stdout JSONL 权威 `session_id`/`transcript_path` 解析；Notify 走 `codex queue` |
| `internal/harness/dsh.go` | dsh 适配：`dsh --profile headless`，等待权威会话帧，超时显式报错 |
| `internal/harness/unsupported.go` | 结构化 `HarnessUnavailableError`（Reason + Prerequisite） |

### 6. pi 与 OMP 的共享 RPC 证据
`@earendil-works/pi-coding-agent@0.84.1` 的 `dist/modes/rpc/rpc-types.d.ts`：
- `RpcCommand`：`{ type: "prompt"; message: string }` / `{ type: "get_state" }` / `{ type: "follow_up" }` …
- `RpcResponse`：`{ type:"response"; command:"prompt"; success: true }`、`{ type:"response"; command:"get_state"; success:true; data: RpcSessionState }`
- `RpcSessionState`：`sessionId: string`、`sessionFile?: string`

因此 pi 与 OMP 共用同一套 RPC 方法（`sendPromptAndWait`/`queryState`/`sendFollowUp`）。

---

## 二、八大 Harness 能力矩阵

各项独立判定；无证据项明确标注前提，不从一种能力推导另一种。

| Harness | 本机状态 | 当前会话注入 | 新 Session 启动 | 标识 / 终止 | CLI·MCP 安装 | 结论与前提 |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **OMP** | v18.10.3 已装（`~/.bun/bin/omp`） | Extension `context` 注入；RPC `prompt`/`steer`/`follow_up` | `omp --cwd <dir> -e <ext> --mode rpc`，注册后下发 Prompt | `session_start`→`getSessionId()`；退出→HTTP `/end` | CLI 原生；MCP `~/.omp/mcp.json`；扩展 `-e`/`~/.omp/extensions` | **就绪**：首个真实链路 |
| **Codex** | `codex-cli` v0.162.1 已装（`~/.local/bin/codex`，本机定制 CLI） | `codex queue --thread <THREAD> --message <TEXT>`（**本机实测 help**：`Usage: codex queue [OPTIONS] --thread <THREAD> --message <TEXT>`） | `codex -C <dir> [PROMPT]`；`codex exec -C <dir> --json` | stdout JSONL 权威 `session_id`/`transcript_path`；`~/.codex/hooks.json`（`SessionStart`/`Stop`）；退出→HTTP `/end` | `codex mcp add`；`~/.codex/config.toml`；插件 `codex plugin add` | **就绪**：注入与注册均有本机证据。`Stop` 仅单轮结束 |
| **pi** | `@earendil-works/pi-coding-agent` v0.84.1 已装 | Extension `context`；RPC `prompt`/`steer`/`follow_up` | `pi --cwd <dir> -e <ext> --mode rpc`；扩展 `session_start` 权威注册 | Extension `session_start`/`session_shutdown`；`get_state.sessionFile` 权威路径 | CLI 原生；`~/.pi/agent/`；扩展 `-e`/`pi install` | **就绪** |
| **dsh** | `@deepseek-ai/dsh` v0.1.1-rc.2 存在（`~/.local/share/deepseek-harness/node_modules/.bin/dsh`） | 未验证直接注入（headless 无 mid-turn queue） | `dsh --profile headless "<task>"`；`dsh web` | 会话落盘 `~/.dsh/sessions/`；需解析 stdout 权威 ID | pnpm patch layers + `dsh plugin add` | **部分可达**：可无头单任务；**前提**：需 dsh 侧 AMG 注册上报插件方能闭环 |
| **Claude Code** | CLI 未安装（PATH 无 `claude`）；本地有历史 `~/.claude/` | Hook 拦截（`PreToolUse`/`UserPromptSubmit`） | 需安装后 `claude -p` / 终端启动 | `~/.claude/settings.json` hooks；stdin JSON | `~/.claude.json` 的 `mcpServers`；`~/.claude/plugins/` | **本机不可达**：前提 `npm i -g @anthropic-ai/claude-code` 并 `claude login` |
| **Cursor** | CLI/应用未安装（PATH 无 `cursor`，无 `/Applications/Cursor.app`）；有 `~/.cursor/` | Hook（`beforeSubmitPrompt`/`preToolUse`/`afterAgentResponse`） | **官方提供 Cursor Agent CLI**（`cursor.com/docs/cli`、`cursor.com/cli`：Shell Mode、Headless/CI、ACP） | `~/.cursor/hooks.json`（`beforeSubmitPrompt`/`stop`/`beforeShellExecution`/`beforeMCPExecution`） | `~/.cursor/mcp.json` 的 `mcpServers`；`~/.cursor/extensions/` | **本机不可达**：官方有 Agent CLI，但本机未装。前提：安装 Cursor CLI 并登录；或作为会话内 MCP 客户端 |
| **Hermes** | 包装脚本断链（`~/.local/bin/hermes-agent` 依赖的 `~/.hermes/hermes-agent/venv` 缺失）；有 `~/.hermes/skills/` | ACP（`hermes acp`，理论） | 脚本执行失败（`No such file or directory`） | 依赖 ACP 生命周期（未验证） | Python venv；`~/.hermes/skills/` | **不可运行**：前提为恢复 Hermes Python venv |
| **OpenClaw** | 未安装（PATH 无 `openclaw`；仅三方 Skill/Mock 文件） | 本机无运行时 | 无法启动（无 binary/daemon） | 未验证（仅见 `AGENTS.md` 约定） | 未验证 | **完全不可达**：前提为安装 OpenClaw 运行时 |

---

## 三、AMG 工具规格（唯一真相：`internal/api/tools.go`）

扩展在加载期请求 `GET /api/v1/tool-schemas` 获取真实 Schema 并用 `Type.Unsafe` 注册，避免本地复制漂移；离线时使用与主树 1:1 对齐的内置 Spec 保底。

| 工具 | 参数（必填 *） | 语义 |
| :--- | :--- | :--- |
| `amg_apps` | — | 应用与未看数，不改状态 |
| `amg_app` | `app_id`*、`cursor`、`limit` | 分页读概要，不标已看 |
| `amg_open` | `event_id`*、`fields[]`、`offset`、`limit` | 读原始详情并**标已看**；`fields` 点分路径，`offset/limit` 按 Unicode 字符分页 |
| `amg_notifications` | — | 读通知概要，不改红点/已看 |
| `amg_clear` | `target`* ∈ {`notifications`,`badges`}、`app_id`、`event_id` | 清除通知或红点，不删事件、不标已看 |
| `amg_wait` | `timeout_ms` | 有界等待下一条通知，不标已看 |
| `amg_subscribe` | `app_id`*、`channel`、`conditions[]`(eq/in)、`notify`、`behaviors[]` | 建会话订阅，默认静默红点 |
| `amg_unsubscribe` | `subscription_id`* | 取消一条会话订阅 |
| `amg_send` | `content`*、`target`/`channel`、`mentions[]`、`dedup_key` | 直达或频道消息 |
| `amg_catalog` | `app_id` | 发现事件类型、字段、模板 |
| `amg_validate` | `app_id`*、`conditions[]` 或 `template_id`+`parameters`（二选一） | 校验 eq/in 或展开模板，不创建订阅；返回 `{valid, conditions}` |

> `amg_validate` 的 `conditions` 与 `template_id/parameters` 二选一，`required` 仅 `app_id`；同步体现于动态 Schema 与离线 fallback。

---

## 四、接入验证前提

- **OMP / pi / Codex**：本机就绪，可直接进入真实链路验证。
- **dsh**：需 dsh 侧 AMG 上报插件（当前仅 headless 单任务可启动，双向注册未闭环）。
- **Cursor**：需安装官方 Cursor Agent CLI 并登录（或作为会话内 MCP 客户端）。
- **Claude Code**：需 `npm i -g @anthropic-ai/claude-code` 并 `claude login`。
- **Hermes**：需恢复 Python venv。
- **OpenClaw**：需安装运行时与守护环境。

未完成真实端到端投递的 Harness 一律不记为“支持”。
