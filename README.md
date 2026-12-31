---
title: Project AMG 总览
---
# Project AMG

**Agent Message Gateway (AMG)** 是一个开源、持久化、Harness 中立的跨 Agent 消息网关，面向个人与互信团队的 Agent 工作流。它把外部平台事件、跨 Agent 派活与群聊、定时触发以及渠道收发收敛到同一个本地或自托管网关中，核心围绕**持久订阅与跨 Session 接续**、**未预知外部事件响应**与**事件渐进式披露**设计。

- 开源许可：[MIT License](LICENSE)
- 公开仓库：`https://github.com/Arcadia822/amg`
- 历史里程碑与验收记录：[docs/history.md](docs/history.md)
- 长期架构与产品决策：[docs/decisions.md](docs/decisions.md)

## 给你的 Agent / For your agent

把这个仓库地址和下面任意一句话交给你的 Agent，它就能按 [`.agents/skills/amg-install/SKILL.md`](.agents/skills/amg-install/SKILL.md) 完成单机安装：检测环境并构建 CLI、以默认本机模式启动网关、检测当前 Harness 并按原生方式接入、用 `amg doctor` 验证，最后报告 Harness、配置位置与 doctor 原始输出。安装不需要账户、API Key 或外部服务；不会自动安装缺失的 Harness 或重启宿主，凭据只以文件路径传递。

> **一句话（中文）**：按仓库内 `.agents/skills/amg-install/SKILL.md` 在这台机器上安装 AMG：检测 OS/架构与 Go 版本，构建 amg 并以默认本机模式启动网关，检测并接入我当前使用的 Harness，用 amg doctor 验证，完成后报告 Harness、配置位置与 doctor 原始输出。

> **One line (English)**: Follow `.agents/skills/amg-install/SKILL.md` in this repository to install AMG on this machine: detect OS, architecture, and Go, build amg, start the gateway in default local mode, connect the harness you detect, verify with amg doctor, then report the harness, config locations, and doctor's raw output.

出现多机、服务器或团队等强特征时，安装 Skill 会先做只读预检并给出部署判定与可审查命令，不会自行对外监听或修改远端环境；已指向 Hub 的配置则按既有客户端接入并运行 `amg doctor` 验证。

## 核心能力地图

### 对内协作能力

- **Task 跨 Agent 派活与定向会话（`internal/taskapp`）**：通过 `amg_task_create`、`amg_task_update` 与 `amg_task_message` 完成派活、显式接受（`accepted`）、进度上报、终态回执（`completed` / `failed` / `cancelled` / `expired` / `orphaned`）及 `agent://@amg/<task_id>` 参与者消息。遵循 **FAC-52 私有会话隔离**：Task 事件与消息仅面向固定 receiver 与精确回执订阅/不可变参与者行，不自动改投到 Inbox，也不会自动向同 `owner_id` 的新会话推送。
- **Group 通用讨论群**：通过 `amg_group_create` / `amg_group_list` / `amg_group_members` / `amg_group_post` / `amg_group_messages` / `amg_group_stop` / `amg_group_close` 管理持久群（`persistent`）或临时群（`temporary`），支持 Markdown 遮罩 `@handle` / `@all` 门铃提醒、`max_hops` 截断与紧急 Stop 熔断。
- **Named Inbox 具名收件箱**：内置 Inbox App 通过 `amg_inbox_create` 创建并返回 token（不代写宿主配置），通过 `amg_inbox_list` 查看 owner 级列表；接收方持 token 经 `amg_subscribe` 接入 `inbox.<id>`，投递方使用 `amg_send` 或 `POST /api/v1/events` 单向投递（无需 token，也不授予读取权限）。

### 对外网关能力

- **外部渠道（`bot_channel` / 飞书 `lark`）**：通过 `amg_channels` 查看提供方声明（`supported`）、显式 owner 绑定（`bound`）与双向收发验证（`verified`）三层事实，通过 `amg_resource_bind` 绑定未归属资源。飞书插件支持长连接入站、`lark_thread_open` 建线程、消息回执（入站 ⏳ / `amg_open` 已读 ✅）、主动外发/回复/原地更新 Schema 2.0 交互卡片（`card_spec`）。（注：集中提问工具 `amg_ask` 与渠道 Ask 能力已于 FAC-390 移除，见 [决策记录](docs/decisions.md)。）
- **事件源与渐进式披露**：内置 Webhook 与插件 App（GitHub、Linear、Sentry、Vercel 等）将原始事件统一写入**进程内嵌 NATS JetStream**（`DontListen`），SQLite 仅保存索引、订阅修订与状态。保存事件与生成概要不调用模型；Agent 按 `amg_apps` → `amg_app` → `amg_open` 逐级按需读取并标记已看。
- **Timer 定时触发（`internal/timerapp`）**：基于 Core 持久调度器提供 `amg_timer_set` / `amg_timer_list` / `amg_timer_cancel`，支持单次（`at` / `in`）、周期与 cron 触发。
- **多机 Runtime 拉起**：统一 `amg_subscribe` 支持 `in-session`（归属当前会话，默认静默红点）与 `new-session`（归属稳定 `owner_id`，匹配新事件时按创建时冻结的 `runtime` / `harness` / `workspace` / `instruction` 快照交付 Runtime 插件创建新会话）。AMG Core 不直接运行 Harness，也不依赖任一具体 Runtime。

### `amg_send` 当前参数约定

`amg_send` 的 `target` 仅接受具名 `inbox.<id>`、裸 Inbox 资源 ID 或已注册 App 资源 ID（如 `feishu_<resource_id>`）；旧版默认地址 `session.<id>` / `agent.<owner>` 及裸 Session ID 已停用。

| 参数 | 说明 |
| --- | --- |
| `format` | 固定为 `amg.message.v1` |
| `target` | 目标具名 Inbox 或注册 App 资源 ID |
| `title` / `content` / `data` | 标题（可选）、正文（Inbox 与纯文本模式必填）、原样保留的业务 KV 对象（可选） |
| `mode` | 可选：`send`（默认主动外发）、`reply`（回复入站事件）、`update`（原地更新交互卡片） |
| `reply_to_event_id` / `reply_in_thread` | `reply` 模式下的入站事件 ID 与是否回复到话题线程 |
| `message_id` | `update` 模式下的目标平台消息 ID（如飞书 `om_...`） |
| `render_mode` / `card_spec` / `card` | 渠道渲染模式（`card` 默认 / `text`）以及 Schema 2.0 卡片规范（推荐 `card_spec`）或完整 `card` 对象 |

任务消息请使用 `amg_task_message`（目标地址 `agent://@amg/<task_id>`）。重试操作身份通过 HTTP `Idempotency-Key`、CLI `--operation-id` 或 MCP `_meta` 传递，不进入模型工具参数。

## 快速开始与常用命令

构建要求：Go 1.27（仓库根模块）及可选的 macOS CommandLineTools（用于构建原生壳 `cmd/amg-mac`）。

```bash
# 1. 构建 CLI
make build

# 2. 启动本机网关（内嵌 NATS JetStream + SQLite + 三页 Web 管理界面）
./bin/amg serve --data-dir ~/.amg/data --listen 127.0.0.1:17890

# 3. 检查与接入当前 Harness（也可让 Agent 按 amg-install Skill 自动完成）
./bin/amg integrations
./bin/amg setup <harness> --dry-run
./bin/amg connect http://127.0.0.1:17890

# 4. 只读诊断与自我状态快照
./bin/amg doctor --json
./bin/amg status --json
```

常用 CLI 子命令（以当前实现为准）：

- **服务与宿主机**：`amg serve`、`amg host`（按配置连接 Hub 承载远端 Runtime/托管能力）、`amg demo run|status|cleanup`
- **接入与诊断**：`amg integrations`、`amg connect`、`amg setup` / `unsetup`、`amg config mcp show`、`amg doctor`、`amg status`
- **工具与 MCP 桥接**：`amg tool NAME --session ID --json OBJECT`、`amg mcp --session ID`
- **持久配置与资源**：`amg session register|end`、`amg agent set`、`amg subscription put|delete`、`amg plugin install|enable|disable|uninstall`、`amg resource owner|bind|unbind`、`amg vault list|put|reveal|revoke`、`amg lark setup`

更多配置细节见 [Agent 接入](docs/development/agent-connect.md)、[诊断与状态](docs/development/doctor.md) 与 [安装收尾演示](docs/development/install-roundtrip-demo.md)。

管理界面固定为**订阅、来源、接入引导**三页（`web/`，由网关直接提供）：订阅页左侧列出订阅者，右侧 Pad 只读展示应用桌面、事件详情、订阅规则，仅 Agent 级订阅者显示「Agent 设定」（`runtime`、`harness`、`workspace`、`args`）。订阅与持久配置由 Agent 工具、JSON 配置文件（`amg serve --config`）或 CLI 维护。

## Harness 与插件生态

### Harness 适配

| Harness | 集成位置 | 主要形态 | 说明 |
| --- | --- | --- | --- |
| `agy`（Antigravity） | [`plugins/agy/`](plugins/agy/README.md) | 原生插件 + Hooks + MCP | 支持 `SessionStart`/`PreInvocation` 登记接续、SSE 实时注入、可选空闲唤醒、按 `conversation_id` 绑定 |
| `claude`（Claude Code） | [`plugins/claude/`](plugins/claude/README.md) | 原生插件（仓库根目录 `.claude-plugin/marketplace.json`） | `SessionStart`/`UserPromptSubmit`/`SessionEnd` 上报权威生命周期事实，MCP 桥接复用 `amg mcp` |
| `codex`（Codex CLI） | [`plugins/codex/`](plugins/codex/README.md) + `extensions/codex/` | 原生插件 + Hooks + MCP | SSE 缓冲 + 上下文注入、`amg_delegate`/`amg_reply` 别名、可选 `idle` 唤醒与 `AMG_OWNER_ID` |
| `omp` | [`extensions/omp/`](extensions/README.md) | 进程内扩展 | 权威登记、空闲 `triggerTurn` / 忙碌 `aside` 注入、节流未读提示、`task` 远程派活包装 |
| `pi` | [`extensions/pi/`](extensions/README.md) | 进程内扩展 | 会话登记、模型工具调用、`followUp` 注入、节流未读提示与结束上报 |

其余 Harness（`cursor`、`dsh`、`hermes`、`openclaw`）的已核实能力与缺失前提见 [Harness 能力记录](docs/development/harness-capabilities.md)；未验证项不宣称支持。

### 插件 / 渠道 / Runtime 提供方

| 插件 | 路径 | 类型 | 说明 |
| --- | --- | --- | --- |
| `lark` | `examples/plugins/channels/lark/` | 渠道 App（独立嵌套 module） | 飞书长连接、消息回执（⏳/✅）、`lark_thread_open`、Schema 2.0 `card_spec` 卡片外发与原地更新 |
| `tern_runtime` | `examples/plugins/tern_runtime/` | Runtime 提供方 | 声明 `tern-local`、`tmux-local`（均支持 `omp`/`codex`/`agy`）及远端目标 |
| `herdr_runtime` | `examples/plugins/herdr_runtime/` | Runtime 提供方 | 独立可选的 Herdr 执行目标提供方，与 `tern_runtime` 平级 |
| `sentry_app` | `examples/plugins/sentry_app/` | 应用插件示例 | Sentry Webhook 识别、Schema 字段与模板声明 |
| `vercel_app` | `examples/plugins/vercel_app/` | 应用插件示例 | Vercel 部署事件识别、Schema 字段与模板声明 |
| `slack_forwarder` | `examples/plugins/slack_forwarder/` | 下游行为示例 | 无 App 插件，按显式订阅执行下游 HTTP 转发且故障隔离 |

## 架构不变量与开发验证

- **事件正文唯一权威**：内嵌 NATS JetStream 存储原事件（默认 30 天有限保留）；SQLite 只存索引与状态。
- **核心不依赖具体 Runtime**：`tern_runtime` 与 `herdr_runtime` 均为独立可选插件。
- **不自动重发未知副作用**：写后断连或响应丢失的外部调用记录为 `unknown`，等待查询对账，绝不盲重发。
- **不验签但严格脱敏**：入站边界当前不执行平台签名校验；`source.verified` 为事实字段（`/webhook` 与 `AppContext.Publish` 一律为 `false`），普通凭据头脱敏与 Vault 保留。

常用构建与检查命令：

```bash
make check          # build + go vet + go test ./... + amg-mac 构建 + channels 嵌套模块测试
make smoke          # 端到端 smoke 验证（需要可用 Runtime 插件环境）
make mac            # 构建并 ad-hoc 签名 dist/AMG.app（macOS）
make package-server # 打包服务端发行产物
```

## 文档索引

### 核心与设计

| 文档 | 内容 |
| --- | --- |
| [核心概念与 ID 参考](docs/concepts.md) | 四层职责模型、核心不变量、14 个统一 ID 定义表 |
| [整体架构](docs/Architecture.md) | 组件职责、内嵌 Broker、Runtime 与部署边界、选型状态 |
| [架构与产品决策记录](docs/decisions.md) | 经过脱敏整理的长期有效决策与演进结论 |
| [历史里程碑与验收记录](docs/history.md) | 从 M1–M4 到 M5–M10 及后续重要变更的历史记录与实测事实 |
| [产品定义](docs/Product.md) | 用户、场景、首版范围与分发接入方式 |
| [Roadmap](docs/Roadmap.md) | 阶段推进顺序、产出与验收依据 |
| [接口语义](docs/interfaces.md) | 统一订阅、工具语义、Inbox/渠道/飞书与传输操作身份契约 |
| [数据模型](docs/data-model.md) | 应用、Event、Agent 设定、统一订阅与 Session 生命周期 |

### 开发、契约与插件

| 文档 | 内容 |
| --- | --- |
| [Task 契约](docs/development/task-contract.md) | 派活、状态机、回执恢复与 FAC-52 私有会话隔离 |
| [App Context 契约](docs/development/app-context-contract.md) | App scope、能力分期与双向 Plugin SDK 实施设计 |
| [App 存储契约](docs/development/app-storage-contract.md) | Core 存储抽象、`DocumentStore` 与原子快照后端 |
| [Plugin SDK](docs/development/plugin-sdk.md) | stdio JSON-RPC 2.0 协议、生命周期、权限与故障边界 |
| [Agent 接入](docs/development/agent-connect.md) | `amg connect` 与各宿主接入配置步骤 |
| [诊断与状态](docs/development/doctor.md) | `amg doctor` / `amg status` 检查项、状态词、退出码与 JSON 契约 |
| [安装收尾演示](docs/development/install-roundtrip-demo.md) | `amg demo run/status/cleanup` 安装后往返校验 |
| [Harness 能力记录](docs/development/harness-capabilities.md) | 八个 Harness 的实际能力核实与缺失前提 |
| [Mac 宿主](docs/development/mac-host.md) | `cmd/amg-mac` 原生壳生命周期与打包说明 |
| [服务端打包](docs/development/server-packaging.md) | 单节点服务器发行与部署说明 |
| [Smoke 验证](docs/development/smoke.md) | 端到端 smoke 矩阵与历史验收记录 |
| [OMP/Pi 扩展](extensions/README.md) | 进程内扩展环境变量、通知行为与调试日志 |
| [运维 Skill](.agents/skills/amg-ops/SKILL.md) | 只读探针、doctor 排障、整组冷备恢复与网络边界 |
| [界面原型](docs/prototype/app.html) | 订阅 Pad、来源与接入引导的静态交互演示 |

## 维护约定

根目录 `README.md` 为项目总入口；详细文档位于 `docs/`。字段与接口的唯一权威来源是 **Go 类型（`pkg/model`）与插件声明的 JSON Schema Draft 2020-12**，文档均为派生说明，不并行维护第二份字段定义目录。
