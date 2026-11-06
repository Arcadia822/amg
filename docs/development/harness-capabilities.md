# AMG M3 Harness 实际能力调查与 OMP 首条真实启动链路契约

> **机器可读权威来源（2026-10-25 新增）**：本文的八个 Harness 能力事实已迁移到 Go 注册表 `internal/harness`（`registry.go`），通过 `amg integrations --json` 导出稳定 JSON（`schema: amg.integrations.v1`），供 `doctor`（FAC-24）与 `setup`/`unsetup`（FAC-28）共用同一份数据。实现是唯一权威，本文是渲染与历史证据记录，不再并行维护第二份字段定义。导出的每条记录包含 `capabilities`（register / notification_inject / badge_prompt / runtime_new_session / session_end_report）、`install`、`detection`、`verify`、`autonomy`（automatic / guided / manual）与带日期的 `evidence`；检测为只读、无写副作用、无网关也可列，且“已安装 binary”不等于“能注入 / 能启动”——能力状态以注册表证据为准，未验证项标 `unverified`，不支持项标 `unsupported`，不为不支持的 Harness 虚构自动安装命令。整体探测 context 结束时，尚未执行的 check 记入 `detected.not_probed`（静态条目与已解析的安装状态照常输出），不再记为该 Harness 自身的 `issues`。

本文保留 2026-10-13 的 Harness 能力调查与真实调用证据，注明旧 Core 执行路径已被 Runtime 插件取代。2026-10-15 的当前边界由 [实施契约](implementation-contract.md#runtime-与-harness-接口) 定义；Runtime 提供方为独立可选插件（Herdr 与 Tern 两个实现，Core 不依赖任一具体 Runtime）。2026-10-16 的三机用户旅程属于当轮 Herdr 适配的独立证据，历史 pass 不自动继承；新增 Tern 提供方须按同一协议用新证据单独判定，未验收前不宣称通过。

依据 AMG 核心约束（Standing Orders）与 `implementation-contract.md`：
1. **严禁推导与冒认**：会话内注入能力不等于新会话启动能力；MCP 工具调用不等于 Harness 插件注入；严禁“查找最新会话文件冒认 Session UUID”；严禁本地伪造随机 UUID 冒充 Harness ID。
2. **严禁假 fallback 与 echo launcher**：启动 Harness 必须通过注册的 Runtime 启动真实进程并捕获**权威** Session ID；Runtime 已创建回执与 Harness 已启动登记分开。未收到登记时保留真实创建状态；交付结果不确定则以原 request_id 查询，不虚构 ID 或重发创建请求。
3. **消除无证据判定**：删除“长时间无活动自动判定 session end”的猜测逻辑；会话结束严格以子进程退出或显式 `/end` 为准；严禁将单轮结束的 `Stop` hook 误当 session end。
4. **架构边界与 Runtime 承载**：网关自身绝不直接启动或运行 Harness，所有新 Session 创建统一交由注册的 Runtime 承载；Runtime 提供方是独立可选插件，Core 不绑定任一具体 Runtime，也不依赖 Herdr 命令、pane 概念或 Tern 会话概念。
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

### 3. 首条真实启动链路契约（Runtime 托管与 OMP 扩展交互）

#### A. 启动命令与执行入口
```sh
omp -e <amg-omp-extension> <frozen-args...> --config <private-overlay> @<absolute-initial-input.md>
```
- Runtime 在目标环境准备选定的工作区；Herdr 参考实现通过该工作区的 pane cwd 运行 OMP，Tern 参考实现通过原生 `--cwd` 指定同一工作区。
- `-e` 挂载 `extensions/omp/index.ts`；Herdr 使用可交互的原生终端会话。前节 `--mode rpc` 为 OMP 原生能力调查。
- **初始输入三要素**：事件标识、事件概要与处理指令；Runtime 负责写入会话，不复制完整原始事件载荷。
- Herdr 原生调用用外层 `--` 结束 `agent start` 选项；OMP 的 `@file` 前不再加 `--`，由原生 fileArgs 读取并自动提交初始输入。多行指令写入独有的 `0600` 文件，超过原生文本上限 5 MiB 时在启动前拒绝；私有 overlay 的顶层 `autoResume: false` 在解析会话前生效，保证新建会话。具体调用顺序、文件权限及原生版本证据见 [Herdr Runtime 的 Initial instruction](../../examples/plugins/herdr_runtime/README.md#initial-instruction)；Tern 提供方的原生启动参数、环境传递与创建回执见 [Tern Runtime 的说明](../../examples/plugins/tern_runtime/README.md)。
- Tern 的原生创建命令为 `tern new session amg-<request_id> --cwd <workspace> --keep-open --json -- /bin/sh <owned-dir>/launch.sh`。远端经 `ssh -o BatchMode=yes -o ConnectTimeout=5 -- <alias> '<command>'` 执行。提供方通过 stdin 部署四份私有材料：扩展、`autoResume: false` overlay、初始输入与 `0600` 启动脚本。脚本设置 AMG 及目标环境，再 `exec <omp> -e <extension> <frozen args...> --config <overlay> @<input>`，环境值不写进原生创建命令行。
- 会话、tab 与 block 标识只取自真实 `--json` 回执，并由目标机的 `ls` / `inspect` 复核。已有会话或 block 标识不可被同名新对象覆盖；恢复尚未记录标识的已派发请求时，还须核对本次启动材料、工作区和存活 pane。引用格式为 `tern://<runtime id>/session/amg-<request_id>/block/<block id>`，保留完整的 `tern-local` / `tern-host-c1` / `tern-box-c1` 标识。
- 用户入口统一为 `[<本机 tern>, ctl, session, switch, <原生会话名>]`，按会话定位所在主机。只读核对与清理按引用中的 Runtime 映射到本机或对应 SSH 主机，执行 `tern ls --json`、`tern inspect --json` 或 `tern kill session <原生会话名> --json`。`inspect` 不接受目标参数，须按返回的 block id 筛选。配置与原生入口限制见 [Tern Runtime 说明](../../examples/plugins/tern_runtime/README.md)。

#### B. 时序屏障与状态区分（消除假成功）
1. **网关向 Runtime 下发请求**：AMG 经 stdio JSON-RPC `runtime.create_session` 下发创建请求。
2. **创建回执（created）**：Runtime 启动进程并建立交互通道，向网关返回真实 `session_ref` 与 `entry` 对象（`kind` 及 `command` 或 `url`）。尚未登记的触发记录为 `created`；已经 `started` 的触发补齐回执且不降级。心跳在线不等于创建成功。
3. **Harness 权威注册（started）**：OMP 启动后，Extension 在 `session_start` 中取权威 ID（`ctx.sessionManager.getSessionId()`）并 `POST /api/v1/sessions` 登记（携带 `trigger_id`）。AMG Core 收到注册并确认 trigger 匹配后，才记录状态 `started`。
4. **初始输入随创建交付**：网关随 `runtime.create_session` 交付概要、标识与指令，由 Runtime 写入原生会话；Harness 注册确立 `started`，网关不在注册后再次下发初始输入。
5. **未知结果排查**：若写后连接断开或结果未知，状态记录为 `unknown`；重连仅通过 `runtime.request_status` 查询原请求结果，绝不自动重新发起创建，也不回退旧 runner。

Harness 登记与 Runtime 回执是独立事实，允许任一先到。验收不能只凭 `started` 就读取尚未返回的入口：必须在有界时间内等同一触发同时具有权威 `session_id`、`runtime_session_ref` 和 `entry`，再从该入口对应的原生会话记录证明初始输入及模型执行。

#### C. 会话终止与单轮空闲
- **Runtime 生命周期**：Runtime 负责其原生会话与进程；取消订阅只停止未来动作，已经创建的会话继续存在。
- **Session End**：OMP Extension 在 `session_shutdown` 停止通知监听并通过 `POST /api/v1/sessions/{id}/end` 上报；非 2xx 显式报错。网关记录会话结束并清理其 in-session 订阅，保留稳定 Inbox 和持久订阅。
- **Turn Stop**：`turn_end`、`ctx.isIdle()` 或 RPC `isSettled` 只表示单轮状态，不代表会话结束。长期无活动不触发自动 end。

### 4. SessionDir 证据日志
当前验收读取 Runtime 返回入口对应的原生 transcript，以及提供方实际写出的请求与交付日志，核对初始输入、模型内 `amg_open` 和报告读取。PID、心跳及历史日志不能代替本轮真实会话证据。

2026-10-13 的旧 Core 执行路径曾在 `SessionDir` 下写 `<session_id>.evidence.log`，记录权威标识、初始输入、RPC 收发和进程退出；这些文件仅保留为历史调查证据。

### 5. 核心适配与扩展组件职责
| 组件 | 职责 |
| --- | --- |
| `extensions/omp/index.ts` | OMP 扩展：加载期拉取 `GET /api/v1/tool-schemas` 并以 `Type.Unsafe` 注册；拉取失败（HTTP 错误、超时、Schema 非法或为空）时扩展初始化显式报错，不再回退到手写副本；`session_start` 注册 / `session_shutdown` 结束上报；工具经 `POST /api/v1/tools/{name}` 转发，头带 `X-AMG-Session-ID`；通知路径是持有 `GET /api/v1/sessions/{id}/endpoint` 的 SSE 流，不再后台轮询 `amg_wait`，断线只重连不补投，重连不回放，在线忙碌但已接受的 follow-up 保持在宿主队列排队 |
| `extensions/pi/index.ts` | pi 专用扩展：**零 OMP 运行时依赖**，同样的注册/结束/工具转发与端点流语义 |
| Runtime 插件（如 Herdr / Tern 适配器） | 外部 Runtime 进程：实现 `runtime.status`、`runtime.create_session`、`runtime.request_status`；负责启动、托管、展示与交互入口提供，以及真实退出上报 |
| 网关 Runtime 目录 | 维护 Runtime 声明、持续探测在线心跳、分发创建与状态查询 RPC、记录 `created` / `rejected` / `unknown` 与触发记录的 `pending` / `launching` / `started` / `failed` / `unknown` 等细分状态 |
### 6. pi 与 OMP 的共享 RPC 证据
`@earendil-works/pi-coding-agent@0.84.1` 的 `dist/modes/rpc/rpc-types.d.ts`：
- `RpcCommand`：`{ type: "prompt"; message: string }` / `{ type: "get_state" }` / `{ type: "follow_up" }` …
- `RpcResponse`：`{ type:"response"; command:"prompt"; success: true }`、`{ type:"response"; command:"get_state"; success:true; data: RpcSessionState }`
- `RpcSessionState`：`sessionId: string`、`sessionFile?: string`

上述历史调查证明 pi 与 OMP 的原生 RPC 协议相容；当前新会话的执行方式与交互入口仍由各自注册的 Runtime 提供。

---

## 二、八大 Harness 能力矩阵

下表为 2026-10-13 历史调查，各项独立判定；表中的 Core Manager 启动路径已移除。当前可用执行目标以注册 Runtime 的声明、心跳及本轮真实调用证据为准。

| Harness | 本机状态 | 当前会话注入 | 新 Session 启动 | 标识 / 终止 | CLI·MCP 安装 | 结论与前提 |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **OMP** | v18.10.3 已装（`~/.bun/bin/omp`） | Extension `context` 注入；RPC `prompt`/`steer`/`follow_up` | `omp --cwd <dir> -e <ext> --mode rpc`，注册后下发 Prompt | `session_start`→`getSessionId()`；退出→HTTP `/end` | CLI 原生；MCP `~/.omp/mcp.json`；扩展 `-e`/`~/.omp/extensions` | **真实托管启动与模型内工具调用已通过**：`amg_open` 返回详情并置 `state.seen=true`，`amg_send` 发送 `amg-omp-ack`；同事件不重复触发。证据：`.amg/logs/omp-sessions/*.evidence.log` 与 `.amg/logs/smoke-results.json`；整轮最终结果见 [smoke](smoke.md)。初次暴露的 execute ABI 缺陷已修复并由真实调用验证。 |
| **Codex** | `codex-cli` v0.163.0 已装（`~/.local/bin/codex`；`codex login status` = Logged in using ChatGPT） | `codex queue --thread <THREAD> --message <TEXT>`（帮助实测；**未实发**，注入未验证）；托管路径不依赖它 | **新会话托管已实证（Runtime 侧）**：`new-session` 快照 `runtime=tern-local`、`harness=codex` → Tern provider 在自有 Tern pane 启动真实交互式 TUI，仅携带命令级 `-c hooks={SessionStart}`、`-c mcp_servers.amg=<本次部署的 stdio 桥>`、`check_for_update_on_startup=false` 与 `--dangerously-bypass-hook-trust`；不写 `~/.codex`、不写项目 `.codex`。初始指令经 Tern paste 进入 composer；大段粘贴由 composer 的 `[Pasted Content N chars]` 占位符（字符数与本载荷一致）确认为已暂存，再按 Enter 提交 | **实测**：SessionStart 载荷的 `session_id` 为权威身份，hook 以该 id POST `/api/v1/sessions`（携 trigger 与 launch_settings）并写 0600 id 文件；`tools/call` 由桥用 `_meta.x-codex-turn-metadata.session_id` 绑定会话，缺失时回退该 id 文件。**结束由 provider 自有进程退出上报**：codex 0.163.0 在 TUI 退出路径上不派发 `SessionEnd` hook（受控 hook 探针与真实托管各证一次），因此 launch 脚本以子进程运行 codex，该进程退出后立刻以 `reason=process-exited` 与退出码 POST `/api/v1/sessions/<id>/end`；上报只认 SessionStart 登记的权威 id，0600 marker 使同一运行至多上报一次，重复退出不重复，网关 `already ended` 视为同一已结算事实。实测 `ctrl+c` 退出后网关恰收到一次 `/end`，登记会话状态为 `ended` | 桥是本次运行部署的 stdio MCP server；`codex mcp add` 不再是必需路径 | **真实一次完整托管 pass（含结束闭环）**：trigger `trg_510db6cd6d14a1469131f9cd` / request `rtreq_3228827614ff49ada11d03fa` / 权威会话 `01a1779b-0c02-7931-9712-1408089eedc8`（`originator=codex-tui`，cli 0.163.0）；初始输入 nonce 与事件概要各恰一次；模型先 `tool_search` 再调用 `amg_open` 恰一次（事件 `seen=true`），读 report 得 count=12、sum=318、sha256 匹配，经 `amg_send` 发布到 caller（`evt_a930fe617c12d76efa86e8ac`）；同一返回入口继续输入，回答 `count_plus_11=23 sum_plus_1000=1318` 且 `amg_open` 仍为 1 次。**未验证/限制**：`queue` 注入未验证；远端目标仅声明 `omp`；pane 整个进程组被强杀、或网关持续不可达（连接拒绝/5xx）使有界重试耗尽时均不上报（保留 codex 原退出码，会话保持 `active`，不伪造 `ended`）；`ended` 为 AMG 受管会话终态，codex 线程仍可 `codex resume` 在 AMG 外恢复（与 OMP/pi 一致）。结束往返证据 `docs/development/evidence/fac-55-codex-session-end-2026-10-26.json`；托管链路证据 `docs/development/evidence/fac-55-codex-managed-2026-10-26.json`（原始记录在本地 `.amg/logs/verify-amg/fac55-codex-managed-1793007989/`） |
| **pi** | `@earendil-works/pi-coding-agent` v0.84.1 已装 | Extension `context`；RPC `prompt`/`steer`/`follow_up` | `pi -e <ext> --mode rpc`（**无 `--cwd` 参数**，工作区由进程 cwd 决定）；扩展 `session_start` 权威注册 | Extension `session_start`/`session_shutdown`；`get_state.sessionFile` 权威路径 | CLI 原生；`~/.pi/agent/`；扩展 `-e`/`pi install` | **真实 pass**：隔离临时工作区 + 临时数据目录、独立端口网关下，扩展加载并注册权威会话 `01a134a8-6e27-7bdc-925b-49f0e9ad894c`（`trigger_id=trg-pi-smoke`，workspace 为临时目录），Agent 经扩展代理真实调用 `amg_apps` 并取回网关 JSON，`session_shutdown` 上报后状态为 `ended`。**未验证**：manager 托管 RPC 注入。实测发现并已修：pi 无 `--cwd`，管理器改为依赖 `cmd.Dir` |
| **dsh** | 历史本机安装 `@deepseek-ai/dsh` v0.1.1-rc.2，需显式可执行路径 | 未验证直接注入（headless 无 mid-turn queue） | Harness 自身提供 `dsh --profile headless "<task>"` 与 `dsh web` | 会话落盘 `~/.dsh/sessions/`；需权威 ID 及 AMG 注册 | pnpm patch layers + `dsh plugin add` | 旧 Core 的可执行路径搜索已移除。当前无已注册并完成验证的 DSH Runtime；接入前提为 Runtime 适配与 dsh 侧 AMG 登记插件。 |
| **Claude Code** | v2.1.304 已装（`claude auth status` 确认 `loggedIn: true`） | Hook 拦截（`PreToolUse`/`UserPromptSubmit`）；stdio MCP 主动查询 | `claude --mcp-config <cfg> --resume <id>` / `claude --mcp-config <cfg> --session-id <uuid>`；`amg connect` 生成独立配置 | `claude --session-id <uuid>`；退出由终端/进程结束触发；会话落盘 `~/.claude/projects/` | `claude --mcp-config` 独立配置；`claude mcp add`；`--allowedTools` 声明许可 | **接入通路已核对（setup-prepared）**：2026-10-24 实测 CLI 及其 `--help`、`claude mcp add --help`、`claude auth status` 均在线；`amg connect --harness claude-code` 实现独立配置输出与已有/新会话核验，stdio 桥接保真 RawMessage。**未验证项**：真实 Claude 宿主端到端模型工具调用待统一集成验证，不提前宣称已验收。 |
| **Cursor** | CLI/应用未安装（PATH 无 `cursor`，无 `/Applications/Cursor.app`）；有 `~/.cursor/` | Hook（`beforeSubmitPrompt`/`preToolUse`/`afterAgentResponse`） | **官方提供 Cursor Agent CLI**（`cursor.com/docs/cli`、`cursor.com/cli`：Shell Mode、Headless/CI、ACP） | `~/.cursor/hooks.json`（`beforeSubmitPrompt`/`stop`/`beforeShellExecution`/`beforeMCPExecution`） | `~/.cursor/mcp.json` 的 `mcpServers`；`~/.cursor/extensions/` | **本机不可达**：官方有 Agent CLI，但本机未装。前提：安装 Cursor CLI 并登录；或作为会话内 MCP 客户端 |
| **Hermes** | 包装脚本断链（`~/.local/bin/hermes-agent` 依赖的 `~/.hermes/hermes-agent/venv` 缺失）；有 `~/.hermes/skills/` | ACP（`hermes acp`，理论） | 脚本执行失败（`No such file or directory`） | 依赖 ACP 生命周期（未验证） | Python venv；`~/.hermes/skills/` | **不可运行**：前提为恢复 Hermes Python venv |
| **OpenClaw** | 未安装（PATH 无 `openclaw`；仅三方 Skill/Mock 文件） | 本机无运行时 | 无法启动（无 binary/daemon） | 未验证（仅见 `AGENTS.md` 约定） | 未验证 | **完全不可达**：前提为安装 OpenClaw 运行时 |

---

## 三、AMG 工具规格（唯一真相：`internal/api/tools.go`）

扩展在加载期请求 `GET /api/v1/tool-schemas` 获取真实 Schema 并用 `Type.Unsafe` 注册，**网关是工具定义的唯一来源**，扩展不维护手写工具规格副本。拉取失败（HTTP 错误、超时、响应非法或为空 Schema）时扩展初始化显式失败并报错，不静默降级。工具调用参数原样转发；模型可见 Schema 只隐藏已绑定的 `harness` / `workspace`，网关侧对覆盖绑定的入参显式拒绝。

| 工具 | 参数（必填 *） | 语义 |
| :--- | :--- | :--- |
| `amg_apps` | — | 应用与未看数，不改状态 |
| `amg_runtimes` | — | 返回插件声明的 Runtime、支持的 Harness、在线状态与最后成功心跳（注册与心跳是唯一来源，不从 Session 或触发状态推断） |
| `amg_app` | `app_id`*、`cursor`、`limit`、`scope`（`received` 默认 / `retained`） | 分页读概要，不标已看；`retained` 按本次授权范围升序补取保留历史，越权或跨资源游标被拒，超出保留范围返回历史缺口 |
| `amg_open` | `event_id`*、`fields[]`、`offset`、`limit` | 读原始详情并**标已看**；`fields` 点分路径，`offset/limit` 按 Unicode 字符分页 |
| `amg_notifications` | — | 读通知概要，不改红点/已看 |
| `amg_clear` | `target`* ∈ {`notifications`,`badges`}、`app_id`、`event_id` | 清除通知或红点；清红点将对应范围事件标为已读（`seen=true`），不再维护独立 `badge_cleared`；清通知不改变已看状态 |
| `amg_wait` | `timeout_ms`（1 至 300000，默认 30000） | 有界等待下一条通知，不标已看 |
| `amg_subscribe` | `app`*、`mode`（省略取 App 声明的默认模式，可选值按 App 交付声明收窄：`in-session` / `new-session`）、`filters[]`（`eq`/`in`/`exists`/`gte`/`lte`/`prefix`，按字段声明类型与枚举求交后提供可满足的操作符与 value 形状）、`enable-notify`（省略取 App 声明的默认通知，显式 `false` 保持关闭）、`once`（默认 false）、`deadline`（RFC3339，须在未来；空串与 null 拒绝）、`new-session-setup`（仅 new-session）、`launch-budget`（仅 new-session）、`channel`/`behaviors`（仅 in-session） | 创建统一订阅；默认静默红点，`enable-notify` 只决定通知；未知或未声明模式被拒并列出支持模式；`once` / `deadline` 只终止未来动作 |
| `amg_subscriptions` | — | 返回调用方可管理的订阅记录（含 `new-session`），带 `status` / `expired_at` / `terminated_at` / `terminal_event_id` 生命周期事实 |
| `amg_unsubscribe` | `subscription_id`* | 取消任一模式的未来动作，做调用方归属校验 |
| `amg_send` | `format`*、`target`*、`content`*、`title`、`data` | 发送五入参消息（`format`: `amg.message.v1`）；`target` 只接受具名 `inbox.<id>`、Inbox 资源 ID 或注册 App 资源 ID，退役的 `session.<id>` / `agent.<owner>` 默认地址、`channel:<name>` 与裸会话 ID 被拒绝。具名 Inbox 是单向投递，不授予读取权限，`reply_to` 为空；Task 内问答用 `amg_task_message`，其 `reply_to=agent://@amg/<task_id>`。`from` 由调用方上下文绑定，模型不能自报 `reply_to` / `correlation_id`；传输层 operation identity 经 HTTP `Idempotency-Key` / MCP `_meta["amg/operation-id"]` / CLI `--operation-id` 承载，不进入公开工具参数 |
| `amg_catalog` | `app_id` | 发现事件类型、字段、模板及 App 公开资源（`resources`，如已公开的 Inbox 实例，不含 token） |
| `amg_inbox_create` | `name`* | 申请创建命名 Inbox 实例；直接返回公开资源元数据与用于接收订阅的密码学随机 Bearer token |
| `amg_validate` | `app_id`*、`conditions[]` 或 `template_id`+`parameters`（二选一） | 校验过滤条件（`eq`/`in`/`exists`/`gte`/`lte`/`prefix`）或展开模板，不创建订阅；返回 `{valid, conditions}` |

> `amg_validate` 的 `conditions` 与 `template_id/parameters` 二选一，`required` 仅 `app_id`；同步体现于网关动态 Schema（扩展不再维护离线 fallback 副本）。

---

## 四、契约的权威来源（不新建派生副本）

字段与接口的权威来源是**实现本身**，不并行维护第二份字段定义，也不新建 `schemas/`、`contracts/` 副本目录（维护约定见根 README「维护约定」）。本文件只引用，不复制字段表：

| 内容 | 权威来源 |
| :--- | :--- |
| 数据结构（Event / Subscriber / Subscription / NewSessionSetup / EventState / Notification / Trigger / App / Field / RuleTemplate / PluginInfo / BehaviorEvent / BehaviorResult 等） | `internal/model/model.go`（Go 类型即定义；`data` 为原始载荷 JSON；无独立持久规则类型） |
| HTTP path、request/response、状态码 | `internal/api/server.go`（路由）与 `internal/api/tools.go`（工具与其入参 Schema、错误） |
| Agent 工具清单与参数 | `internal/api/tools.go` 的 `ToolSpecs()`；运行期经 `GET /api/v1/tool-schemas` 暴露，扩展据此注册，避免本地复制 |
| 插件声明字段与规则模板 | 插件声明的 JSON Schema（Draft 2020-12，编译为 SchemaGraph 后用于校验） |

已实现并在此引用的 HTTP path（不含未实现项）：`/health`、`/api/v1/tool-schemas`、`/webhook`、`/api/v1/events`、`/api/v1/subscribers`、`/api/v1/subscribers/{id}/apps`、`/api/v1/subscribers/{id}/apps/{app}/events`、`/api/v1/subscribers/{id}/events/{event}`、`/api/v1/subscribers/{id}/notifications`、`/api/v1/subscribers/{id}/triggers`、`/api/v1/subscribers/{id}/behaviors`、`/api/v1/subscribers/{id}/rules`（返回 `{subscriptions:[...]}`）、`/api/v1/subscriptions`、`/api/v1/subscriptions/{id}`、`/api/v1/sessions`、`/api/v1/sessions/{id}/end`、`/api/v1/agents/{id}`、`/api/v1/apps`、`/api/v1/apps/{app}/resources/{id}/credential`（可信网络边界内无鉴权）、`/api/v1/apps/{app}/resources/{id}/close`（可信网络边界内无鉴权）、`/api/v1/plugins`、`/api/v1/plugins/{id}`、`/api/v1/plugins/{id}/enabled`、`/api/v1/runtimes`、`/api/v1/tools/{name}`、`/api/v1/stream`（SSE 只读失效通知）、`/mcp`（Remote Streamable HTTP MCP）。

### 会话通知端点（FAC-366）

`GET /api/v1/sessions/{id}/endpoint` 是会话唯一的通知通道，SSE，需 `X-AMG-Session-ID` 等于路径 id（Bearer 处理与其它路由一致）。

| 帧 | 语义 |
| :--- | :--- |
| `event: ready` | attach 被接受；仅一次，先于任何通知 |
| `event: notification` | `data` 是一条 `model.Notification` 的 JSON，与 `amg_wait` 返回同一形状 |
| `: keepalive` | 每 15 s 一条注释，证明流仍可写；不携带数据 |

- **在线含义**：在线只表示“该插件进程持有这条流”，不从流量推断；Core 写 `endpoint_online`，并在 detach 时写 `endpoint_seen_at`。断开是断线，不是结束；`ended` 只由显式结束产生。
- **一个会话一个端点**：新的 attach 替换并关闭旧处理器；同一会话的旧流不会与替代者并存。
- **不回放**：attach 不补发历史，重连只承载此后产生的信号；已落库的通知行仍由工具可读，因此错过的信号用查询补齐，而不是重投。
- **重启归零**：网关启动时把所有 `endpoint_online` 置 0，因为没有进程能跨重启持有流；不重放任何事实或通知。
- **扩展侧策略**：4xx 视为真实答复并停止（未知/已结束会话、凭据不匹配、`X-AMG-Session-ID` 不符）；5xx 与传输错误 1 s 后重连；`session_before_switch` / `session_switch` / `session_shutdown` 中止流。`amg_wait` 工具保留，供某一轮主动阻塞等待。

### 扩展与 gateway 的进程约定

单一词汇表，无兼容别名：

| 名称 | 来源 | 语义 |
| :--- | :--- | :--- |
| `AMG_URL` | 环境变量 | gateway 基址。由 Runtime 创建会话时注入；手动启动时由人设置。缺失时扩展不注册并保持惰性 |
| `AMG_TRIGGER_ID` / `AMG_EVENT_ID` / `AMG_AGENT_ID` | 环境变量 | 触发关联、事件标识与 Agent 设定归属，供注册时回填 |
| `AMG_RUNTIME_ID` | 环境变量 | 当前会话所在的已注册 Runtime；扩展在 launch_settings 中保留绑定，new-session 订阅不可由模型换目标。扩展持有的会话端点是唯一通知监听路径，忙时交给宿主 followUp 队列 |
| `X-AMG-Session-ID` | 请求头 | `POST /api/v1/tools/{name}` 必填；`/mcp` 工具调用若有则读取。MCP session token 与 AMG session id 分离，不得互相顶替 |

未知或缺失的 session id 一律拒绝（HTTP 400，`AMG Session ID is required` / `unknown AMG Session ID`），不保留宽松的 pending 会话状态，也不隐式创建会话。Streamable HTTP `/mcp` 端点配置 15 分钟闲置超时（`SessionTimeout: 15m`，覆盖单次 long poll 300s 上限），仅用于失联客户端的传输层连接与内存绑定回收。传输层断连或超时绝不结束 Core 中的 Agent/会话生命周期，Agent 随时可通过新传输连接重连继续工作。

扩展在 `session_start` 注册时提交 `launch_bound: true` 与 `launch_settings`（`runtime` / `harness` / `workspace` / `args`）；网关据此解析稳定 `owner_id` 并回读，恢复同一会话不得替换绑定。`new-session` 订阅由稳定身份持有，创建者结束后仍可由同一身份的后续会话发现与取消。受保护 App 的凭据走认证上下文；新会话接管 Inbox 必须由外部提供 token 并重新创建 in-session 订阅。

---

## 五、历史真实验证记录（2026-10-13，隔离环境）

均在 `/tmp` 临时工作区 + 临时数据目录 + 独立端口（避开既有服务）执行；未安装任何运行时，未写入任何全局配置。

| Harness | 命令（实测） | 结果 |
| :--- | :--- | :--- |
| OMP | main `make smoke`（真实托管启动） | 会话 `01a134a5-71db-7707-a79f-fa364463521d`，事件 `evt_67748659f76d51c551da0105`，`amg_open` → `state.seen=true`、`details.ok=true`、`isError=false`；同事件不重复触发 pass |
| pi | `pi -e extensions/pi/index.ts -p "Call the amg_apps tool once…"`（`AMG_URL`/`AMG_TRIGGER_ID` 指向隔离网关） | 注册权威会话 `01a134a8-6e27-7bdc-925b-49f0e9ad894c`；`amg_apps` 经扩展代理返回真实网关 JSON；`session_shutdown` 后订阅者状态 `ended` |
| Codex（托管） | `new-session` 订阅匹配事件 → `Manager.Launch`（无人工注册） | 会话 `01a134b9-9a23-79e3-8765-2c3ebf7ea77b`（trigger `trg_31cb671a5808e905097cb08a`）：`REGISTERED_SUBSCRIBER` 在首轮前完成 → 模型仅输出 `ok` → `PROCESS_EXIT <nil>` → `Reported HTTP end to gateway: status 200` → 订阅者 `status=ended`；workspace 新增 0 条；evidence 无 FAILED |
| Codex（标识+操作者 CLI） | `codex exec --json` 取 `thread_id`；用该 id 注册后由**操作者 CLI** 调用 `amg_apps`/`amg_open` | `amg_apps` 返回真实 github 应用声明、`amg_open` → `state.seen=true`。这是传输路径证据，**不是 Codex 模型内的 tool call** |
| dsh | 不执行 | 无 dsh 侧 AMG 上报插件，双向注册不可闭环；仅记录为不可达 |
| Claude Code | 部分执行（setup-prepared） | 2026-10-24 实测 CLI 在线且已登录；`amg connect` 生成配置、会话核验与 stdio 桥接通过单体测试；端到端模型调用保留待集成验证 |
| Cursor / Hermes / OpenClaw | 不执行 | 本机缺运行时；**不安装、不扩大范围**，仅记录前提 |

以上为旧 Core 执行路径下的历史观察，保留用于解释 Harness 原生能力；2026-10-16 当轮（Herdr 适配）的 registered Runtime、Inbox 与三机旅程以独立历史证据留存（提供方为 Herdr，89 pass），其通过结论不自动继承给独立可选的 Tern 提供方。

## 六、Tern Runtime 与 Inbox 本轮真实验收事实清单（2026-10-16）

本轮新增 Tern 作为独立可选 Runtime 插件（`examples/plugins/tern_runtime`，声明 `tern-local`、`tern-host-c1`、`tern-box-c1`）。网关 Core 保持无具体 Runtime 依赖。本地实测证据保存在仓库下 `.amg/logs/verify-amg/tern-runtime-1792131945449/`（注：`.amg/logs/` 为 gitignored 本地证据目录）。

### 1. 本轮分项能力矩阵

| 分项能力 | 状态 | 关键指标 / 观测行为 | 相对证据路径（`.amg/logs/verify-amg/tern-runtime-1792131945449/`） | 说明 |
| :--- | :--- | :--- | :--- | :--- |
| **Inbox 协作旅程与会话接续** | **已通过** | 同一 coordinator session `01a14377-c75a-70f0-b89c-71186df9139b`：本机/host-c1/box-c1 program worker 退出后外部 post 投递；idle 自动唤醒读报告；busy 串行排队 3 条 follow-up；断连漏通知不主动注入，手动鉴权游标分页补取不触发模型；dedup stable original；旧会话结束后 replacement `01a1438f-ec16-7141-afbe-28fdaa4fcf86` 携外部 token 经普通 subscribe 接管，旧会话不复活；两个 coordinator 完成后均正常清理 | `idle-local-result.json`、`idle-host-c1-result.json`、`idle-box-c1-result.json`、`busy-start-result.json`、`busy-followup-result.json`、`busy-followup-box-result.json`、`reconnect-no-spontaneous-turn.json`、`reconnect-manual-retained-pages.json`、`duplicate-original-preserved.json`、`takeover-result-and-bindings.json`、`coordinator-transcript-redacted.jsonl`、`takeover-transcript-redacted.jsonl`、`coordinators-ended.json` | 完整验证 Inbox 生命周期与跨会话接管 |
| **本机 Runtime 托管启动与交互** | **已通过** | `new-session` 订阅，创建者先 end，外部事件触发 Tern；权威注册 `01a143bb-641c-733b-8fbc-ab3822b605e8`；`amg_open` 恰一次读取 report，正确计算 count=17, sum=153 且 sha256 匹配；原生切换入口 `[tern, ctl, session, switch, amg-...]` 真实可达且截取 GUI 截图；同会话交互计算 sum+41=194 且保留前置 event 记忆；取消订阅后已建会话继续运行 | `runtime-local-entry.json`、`runtime-local-inputs.json`、`runtime-local-native-pane.json`、`runtime-local-native-transcript.jsonl`、`runtime-local-model-result.json`、`runtime-local-native-current.png`、`runtime-local-interactive-result.json`、`runtime-local-verified.json` | 完整覆盖启动、工具调用、GUI 入口切换、交互与存活 |
| **远端 Runtime：host-c1** | **已通过** | 初始失败后已解决：本次 launch 默认使用单次启动环境变量 `OMP_SKIP_SETUP=1` 绕过首次交互 Wizard，未修改用户全局 config/auth。最终会话 `01a143dc-d0d4-7343-8582-3d6811d68998`（引用 `tern://tern-host-c1/session/amg-rtreq_a87839061dfa67fe5285ed80/block/1490353651715`）：初始 event/summary/instruction 各恰一次；真实 `amg_open` 一次（OMP 记录的 deferred write `xd://amg_open`）且回执 `state.seen=true`；模型真实读取 report 计算 count=19、sum=190 且 sha256 匹配；返回 `ctl session switch` 入口在本机 GUI 实际打开（截图）；同一会话后续交互得 sum+41=231 并记住原事件 | `runtime-host-c1-final-verified.json`、`runtime-host-c1-final-interactive-result.json`、`runtime-host-c1-final-native-owned.png`；首次失败留档与清理见 `runtime-host-c1-attempt-1.json`、`runtime-host-c1-attempt-1-cleanup.json` | 修复为已证实的隔离启动事实，不声称产品级全局自动配置 |
| **远端 Runtime：box-c1** | **已通过** | 真实解决前提限制：采用来自本机官方 Tern cache 的标准私有 OMP 18.11.1（完整 194,405,408 字节局域网传输，SHA256 校验一致，见 `box-isolated-omp.json`），未修改全局环境（旧版 18.1.16/config/auth 保留）；旧版无 TSP 限制保留为部署前提。<br>最终会话 `01a14424-7628-7282-8041-70997e0620dc`（引用 `tern://tern-box-c1/session/amg-rtreq_d50594501684a487ffb07ddf/block/4406636445699`）：`inspect.omp_session_file` 真实对应同一 JSONL UUID；event/summary/instruction 各恰一次；`amg_open` 恰一次且 `state.seen=true`；报告 count=23、sum=276 且 sha 匹配。<br>同会话交互经本机真实 Tern UI（`ctl type` 发送 JSON quoted 指令 + `key Enter`）触发，JSONL 记录第二条 user 精确一次，value=317/nonce/original_event_id 全匹配，`amg_open` 保持仅 1 次；中间模型代理 R4 退出引发 ECONNREFUSED，R5 恢复同端口后原 OMP 自动重试成功，未重启会话且未重发用户消息；Native 截图激活窗口并 `ctl wait 0.2` 等待 present 后捕获，肉眼确认完整 317 与 `INTERACTION_READY_box-c1`；恢复用户最新 selection。早期失败与连接故障均完整留档。 | `runtime-box-c1-final-verified.json`、`runtime-box-c1-final-interaction.json`、`runtime-box-c1-final-entry-interaction.json`、`runtime-box-c1-final-native-transcript.jsonl`、`runtime-box-c1-final-native-owned.png`、`box-isolated-omp.json`；早期留档见 `runtime-box-c1-attempt-1.json`、`runtime-box-c1-attempt-1-cleanup.json` | 真实克服旧 OMP 限制与断连自动重试，严禁将 R4 退出与 600s 监管相关性武断归因 |
| **最终代码质量与全量 Smoke** | **已通过** | 1. `make check` 完整通过（Go build/vet/test 所有包及 `amg-mac` 构建全过，2026-10-17 再次实测 27.07s，退出码 0；证据 `final-make-check-after.json`、`final-make-check-after.log`）。<br>2. 修复确定性通知 barrier 后，完整真实 Tern Smoke 实测取得 **90 pass / 0 fail / 0 skip**（`--end-runtime-sessions` 启用），报告见 `full-smoke-final/smoke-results.json`（首回因 barrier 时序导致的 89/1/0 保留在 `full-smoke/` 留作历史，不可混淆）。<br>3. 身份恢复回归测试（首回执 ID 权威识别）已由 red-green 双向证实：源码若去除 `RecordDispatchedIdentity` 会将 `created` 误认为异 block，修复版执行相同测试退出 0（证据 `receipt-identity-red-green.json`）。前序 red 回归（4.5MiB 帧 broken pipe 与子进程退出泄漏）见 `rpc-regression-before.json`。 | `final-make-check-after.json`、`full-smoke-final/smoke-results.json`、`receipt-identity-red-green.json`、`rpc-regression-before.json` | 历史 Herdr 89 pass 证据保留，本项由 Tern 独立全量实测验证 |
| **清理边界、原生界面与实时传输状态** | **已通过（历史验收全通；当前环境 Box 阻塞独立记录）** | 1. **历史测试清理**：3 机测试会话及其独占 launch 材料均已精确清理（`runtime-box-c1-cleanup.json`、`coordinators-ended.json`）；无用脚手架与 box 旧兼容目录已删除（`scaffold-cleanup.json`）。<br>2. **当前原生界面交付（2026-10-17）**：原生 AMG 应用当前构建已启动（服务 `AMGUserInterface1792203282152`，PID 71389，默认 `.amg/data`，网关 `http://127.0.0.1:56483`）；经 AX 菜单 `amg.menu.item.open` 真实唤出，截图 `native-window-448065-presented.png` 及元数据确认真实渲染呈现。<br>3. **当前实时传输状态（区别于历史验收）**：host 模型代理已由新持久主连接 `AMGTernHostMaster1792131945449` 恢复并实际 HTTP health 200 通过；Box LAN/TS 直连受限，via-host 建立 BoxMaster 后发生 `Timeout, server 100.68.219.107 not responding` exit 255，当前两条转发**未恢复**（证据 `current-interface-and-transport-status.json`）。旧 R5 残留的远端 sshd-session 68378 监听 60756 已由启动时间精确对齐后定向清理，未触碰系统 sshd。不可写全部当前实例依赖可用或当前三机复验通过。 | `current-interface-and-transport-status.json`、`native-window-448065-presented.png`、`runtime-box-c1-cleanup.json`、`scaffold-cleanup.json`、`retained-user-interface.json`、`ui-opened-for-user.json` | 严格区分历史已验收事实（90/0/0及三机完整旅程通过）与当前Box网络转发故障事实 |

## 七、接入验证前提

- **OMP**：历史模型内工具调用已实测；2026-10-16 当轮经 Herdr 适配，以及 Tern 本机（`tern-local`）、远端（`tern-host-c1`）与远端（`tern-box-c1`）三个独立可选目标适配，全部独立重新证明了 Runtime 创建、权威登记、通知注入、GUI 入口交互与 `amg_open`；box 旧版缺 TSP 的限制已由私有部署标准 OMP 18.11.1 事实解决并记录为环境前提。
- **pi**：历史扩展代理、权威标识和结束上报已实测；当前需注册支持 pi 的 Runtime 后才能判断新会话执行能力。
- **Codex**：当前由 Tern provider（`tern-local`）托管真实交互式 TUI 会话，模型内 `tool_search`→`amg_open`/`amg_send`、同一会话继续输入与退出→`ended` 均已实测。结束不由 codex 的 `SessionEnd` hook 产生（0.163.0 在 TUI 退出路径不派发它），而由 provider 自己的 launch 脚本在该 codex 进程真正退出后以 `reason=process-exited` 上报：同一运行至多一次、重复退出不重复、`already ended` 视为同一事实。两种退出如实保持 `active` 而不伪造 `ended`：pane 整个进程组被强杀时没有上报；网关持续不可达（连接拒绝或 5xx 重复）导致有界重试耗尽时也不上报，launch 仍按 codex 原退出码结束。`ended` 只是该次受管 AMG 会话的终态（不可复活）；codex 线程本身仍在磁盘并可 `codex resume <id>` 在 AMG 之外恢复，与 OMP/pi 保留 transcript 的语义一致。`queue` 注入仍未验证；远端目标仅声明 `omp`。
- **dsh**：需 dsh 侧上报插件。
- **Cursor**：需安装官方 Cursor Agent CLI 并登录（或作为会话内 MCP 客户端）。
- **Claude Code**：2026-10-24 使用实际 v2.1.304，先由宿主创建会话，再用 `amg connect --harness claude-code` 生成独立配置并恢复同一会话。宿主、AMG 登记与 MCP 参数的 Session ID 三方一致；真实调用 `amg_apps`、五参 `amg_send`、`amg_app`、`amg_open` 完成往返，系统 from 与业务 data.from 独立保存。采用最小 MCP 工具许可，未绕过权限。通用 stdio MCP 仍只支持主动查询，不能据此次成功推导及时唤醒或 Runtime 托管能力。本地证据为 `workspace/tmp/amg-design-20261024/evidence/claude-connect/summary.json`，不作为其他环境的运行保证。
- **Hermes**：需恢复 Python venv。
- **OpenClaw**：需安装运行时与守护环境。

只有真实事件交付跑通的部分才记为已验证；未跑通的一律标注“未验证”，不做能力推导。
