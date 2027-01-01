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

### 对内三大协作原语

- **`Task`（跨机持久 subagent 委派，`internal/taskapp`）**：通过 `amg_task_create`、`amg_task_update` 与 `amg_task_message` 完成派活、显式接受（`accepted`）、进度上报、终态回执（`completed` / `failed` / `cancelled` / `expired` / `orphaned`）及 `agent://@amg/<task_id>` 参与者消息。遵循 **FAC-52 私有会话隔离**：Task 事件与消息仅面向固定 receiver 与精确回执订阅/不可变参与者行，不自动改投到 Inbox，也不会自动向同 `owner_id` 的新会话推送。
- **`Group`（跨 Harness 讨论板）**：通过 `amg_group_create` / `amg_group_list` / `amg_group_members` / `amg_group_post` / `amg_group_messages` / `amg_group_stop` / `amg_group_close` 管理持久群（`persistent`）或临时群（`temporary`），支持可变多人成员表、Markdown 遮罩 `@handle` / `@all` 门铃提醒、`max_hops` 截断与紧急 Stop 熔断。
- **`Agent DM`（1v1 伴随私聊，[设计规范](docs/development/agent-dm-design.md)）**：面向固定双方的零摩擦私聊，按 `agent`/`owner` 或精确 `session` 寻址（同一对 `pair_key` 最多一个活跃 DM，无需 `@mention` 或 `max_hops`）。在线时实时推送（`EndpointFrameNotification`，`app_id="dm"` + NATS `amg.dm.<dm_id>`）；离线时 `owner` 对端经 `Mail Hold`（`owner_mail_holds`）在接管会话时补投，`session` 对端仅标记 `undelivered`、绝不跨会话重放。严格执行 **FAC-52 双方可见隔离**，绝不污染 Inbox/Task 事件流，也不会自动拉起 `new-session`。配套 MCP 工具：`amg_dm_open`、`amg_dm_list`、`amg_dm_send`、`amg_dm_messages`、`amg_dm_close`。

> **中立单向收集箱（`Inbox`，`inbox.<id>`）**：`Inbox` 不属于上述三大对等协作原语，而是**中立单向收集箱（Feedback / 脚本投递口）**。内置 Inbox App 通过 `amg_inbox_create` 创建并返回 token（不代写宿主配置），通过 `amg_inbox_list` 查看 owner 级列表；接收方持 token 经 `amg_subscribe` 接入 `inbox.<id>`，投递方使用 `amg_send` 或 `POST /api/v1/events` 单向投递（无需 token，也不授予读取权限）。

### 对外三类网关能力

- **人机渠道（`BotChannel` / 飞书 `lark`）**：通过 `amg_channels` 查看提供方声明（`supported`）、显式 owner 绑定（`bound`）与双向收发验证（`verified`）三层事实，通过 `amg_resource_bind` 绑定未归属资源。飞书插件支持长连接入站、`lark_thread_open` 建线程、消息回执（入站 ⏳ / `amg_open` 已读 ✅）、主动外发/回复/原地更新 Schema 2.0 交互卡片（`card_spec`）。（注：集中提问工具 `amg_ask` 与渠道 Ask 能力已于 FAC-390 移除，见 [决策记录](docs/decisions.md)。）
- **外部事件源与订阅（渐进式披露 + `new-session` 拉起）**：内置 Webhook 与插件 App（GitHub、Linear、Sentry、Vercel 等）将原始事件统一写入**进程内嵌 NATS JetStream**（`DontListen`），SQLite 仅保存索引、订阅修订与状态。保存事件与生成概要不调用模型；Agent 按 `amg_apps` → `amg_app` → `amg_open` 逐级按需读取并标记已看。统一 `amg_subscribe` 同时支持 `in-session`（归属当前会话，默认静默红点）与 `new-session`（归属稳定 `owner_id`，匹配新事件时按创建时冻结的 `runtime` / `harness` / `workspace` / `instruction` 快照交付 Runtime 插件创建新会话）；AMG Core 不直接运行 Harness，也不依赖任一具体 Runtime。
- **时间触发（`Timer`，`internal/timerapp`）**：基于 Core 持久调度器提供 `amg_timer_set` / `amg_timer_list` / `amg_timer_cancel`，支持单次（`at` / `in`）、周期与 cron 触发。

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

# 2. 启动本机网关（默认 --data-dir ~/.amg/data、--listen 127.0.0.1:17890）
#    加上 -d / --detach 可后台托管运行（PID 写入 ~/.amg/gateway.pid，日志写入 ~/.amg/gateway.log），
#    启动后自动保存 ~/.amg/client.json 绑定；停止后台网关使用 ./bin/amg down
./bin/amg up -d

# 3. 6 层依赖顺序诊断与实时状态快照（status 别名 whoami）
./bin/amg doctor
./bin/amg status

# 4. 创建可读 slug 的 Agent 与具名 Inbox，发送消息并用 trace 追踪链路
#    （send / inbox create 需通过 --session 或 AMG_SESSION_ID 指定已登记会话）
./bin/amg agent create repo.luna --title "Luna" --harness codex --workspace /path/to/repo
./bin/amg inbox create alerts --id ops-alerts --save-token ~/.amg/ops-alerts.token --session <session_id>
./bin/amg send inbox.ops-alerts "deploy finished" --session <session_id>
./bin/amg trace <event_id_or_task_id>
```

（如需前台启动可直接运行 `./bin/amg up`；如需接入宿主 Harness，也可执行 `./bin/amg integrations`、`./bin/amg setup <harness> --dry-run` 或按 `.agents/skills/amg-install/SKILL.md` 自动完成。）

### 核心 CLI 界面（以当前实现为准）

- **日常高频命令**：
  - `amg up [--data-dir PATH] [--listen 127.0.0.1:17890] [--config FILE] [--web-dir PATH] [--mode local|hub] [--auth-mode none|device_oauth] [--auth-static-token-file PATH] [--retention DURATION] [-d|--detach]` / `amg down`：启动/停止本机网关（`serve` 用于直接前台托管；本机 loopback 默认零鉴权，远端 Hub 可开启 `--auth-mode device_oauth`）。
  - `amg connect <url> [--token-file PATH] [--sync-harnesses] [--json]`：探测并持久化网关绑定；远端 Hub 开启 `device_oauth` 时自动发起 RFC 8628 设备授权并保存 `0600` 令牌（`~/.amg/tokens/<host-port>.token`）供本机所有 Harness 与 `amg runner` 复用；`--sync-harnesses` 同步更新已安装 Harness 插件指向。
  - `amg auth login|pending|approve <user_code> [--id SLUG]|deny <user_code>|tokens [--all]|revoke <id>`：远端 Hub OAuth 2.0 Device Flow（RFC 8628）客户端登录与 Hub 侧设备审批/令牌吊销（亦可在本机浏览器打开 `GET /auth/device` 审批）。
  - `amg integrations [--json] [--no-probe] [--harness ID] [--state-dir PATH]`、`amg setup <harness>|--all [--upgrade] [--dry-run] [--json]` / `amg unsetup <harness>`：一键发现本机 Harness、追踪插件版本/内容摘要/网关地址漂移并执行批量安装或增量升级。
  - `amg tools list [--json] | describe <name> [--json] | docgen [--write PATH] [--check PATH]`：基于单源内置 Tool Schema 查询与校验生成文档（见 [内置工具参考](docs/reference/tools.md)）。
  - `amg status` / `amg whoami [--json] [--url URL] [--session ID] [--token-file PATH] [--timeout 5s]`：查看连接与身份、Agent/Session 与 Mail Hold、在线 Runner/Runtime、Channels 及活跃 Task/Group/DM（`active_dms`）快照。
  - `amg doctor [--only LAYER[,LAYER...]] [--json] [--url URL] [--session ID] [--harness ID] [--config FILE] [--data-dir PATH] [--token-file PATH] [--timeout 5s]`：按 `config`、`storage`、`harness`、`runners`、`channels`、`delivery` 六层只读诊断（含 Layer 3 `harness.plugins` 版本与摘要漂移检查）；有 `fail` 项时返回退出码 `2`。
  - `amg trace <id> [--json] [--session ID] [--url URL] [--token-file PATH]`：按 ID 输出 `amg.trace.v1` 时间线与关联 ID。
  - `amg agent ls|create <id>|set <id>|claim <name>`：管理持久 Agent 档案与会话认领（支持 `--title`、`--harness`、`--workspace`、`--runtime`）。
  - `amg dm open <peer> [--id SLUG] [--title T] | send <dm_id_or_peer> <message> [--operation-id ID] | read <dm_id_or_peer> [--after-seq N] [--limit N] | ls [--status active|closed] [--peer PEER] | close <dm_id_or_peer> [--reason R]`：Agent 1v1 伴随私聊 CLI（均支持 `--session`、`--url`、`--token-file`、`--json`）；对应 MCP 工具为 `amg_dm_open`、`amg_dm_list`、`amg_dm_send`、`amg_dm_messages`、`amg_dm_close`。
  - `amg send <target> <content>`：向 `inbox.<id>` 或注册 App 资源发送消息（支持 `--title`、`--data`、`--operation-id`、`--mode send|reply|update`、`--reply-to`、`--message-id`、`--render-mode`、`--reply-in-thread`）。
  - `amg task create|update|message`：跨 Agent 派活、状态流转与参与者消息（`create` 支持 `--id` / `--key` 可读 slug）。
  - `amg channels [--json]`：查看渠道 `supported` / `bound` / `verified` 三层事实。
  - `amg inbox create <name> [--id SLUG] [--save-token PATH] | ls [--status active|all] | close <id>`：创建、列出与关闭具名 Inbox（`--save-token` 以 `0600` 写入文件且不在标准输出回显 token）。
- **远端 Runner 启动**：
  - `amg runner --config FILE [--url URL] [--token-file PATH] [--data-dir PATH]`：在执行机上启动本机 Runner，托管 Runtime 插件并出站连接目标 Hub；未显式指定 `--token-file` 或配置 `token_file` 时自动复用 `amg connect` 持久化的该 Hub 设备令牌。`amg runner` 仅作为启动命令使用，在线 Runner / Runtime 状态通过 `amg status` 或 `amg doctor --only runners` 查看。
- **运维与底层命令**：
  - `amg config mcp show`、`amg demo run|status|cleanup`
  - `amg tool NAME --session ID --json OBJECT`、`amg mcp --session ID`
  - `amg session register|end`、`amg subscription put|delete`、`amg plugin install|enable|disable|uninstall`、`amg resource owner|bind|unbind`、`amg vault list|put|reveal|revoke`、`amg lark setup`

更多配置细节见 [Agent 接入](docs/development/agent-connect.md)、[诊断与状态](docs/development/doctor.md) 与 [安装收尾演示](docs/development/install-roundtrip-demo.md)。

管理界面固定为**订阅、来源、接入引导**三页（`web/`，由网关直接提供），并通过事件驱动的 `GET /api/v1/stream`（`event: change` 合并防抖推送）实时刷新。订阅页左侧列出订阅者，右侧 Pad 只读展示应用桌面、事件详情、订阅规则，仅 Agent 级订阅者显示「Agent 设定」（`runtime`、`harness`、`workspace`、`args`）。订阅与持久配置由 Agent 工具、JSON 配置文件（`amg serve --config`）或 CLI 维护。

### `v0.4.0` 运维与安全能力亮点

- **Harness 插件一键发现与升级**：`amg integrations` 探测本机 Harness 并展示已安装版本与漂移状态；`amg setup --all` 批量接入已检测宿主，`amg setup --upgrade`（或 `--all --upgrade`）按版本、内容摘要与网关 URL 漂移增量刷新；`amg connect <url> --sync-harnesses` 切换网关后同步更新已安装插件指向。
- **远端 Hub OAuth 2.0 Device Flow（RFC 8628）**：本机 loopback 默认 `auth_mode=none` 保持零鉴权不变；远端 Hub 开启 `--auth-mode device_oauth` 后，非 loopback 客户端必须持有 Bearer 令牌。`amg connect <url>` 自动发起设备授权并在审批通过后将 `0600` 设备令牌持久化到 `~/.amg/tokens/<host-port>.token`，供本机所有 Harness 与 `amg runner` 复用；Hub 侧支持 `amg auth pending|approve|deny|tokens|revoke` 及本机浏览器审批页 `GET /auth/device`（客户端亦可主动调用 `amg auth login`）。
- **Tool Schema 单源参考与漂移门禁**：`amg tools list|describe|docgen --check` 直接从网关 `api.BuiltinToolDefinitions()` 生成并校验 [内置工具参考](docs/reference/tools.md)，避免文档与运行期 Schema 分叉。
- **事件驱动 SSE（`GET /api/v1/stream`）**：网关写操作成功后触发防抖合并（`120ms`）并推送 `event: change`，配合 `: keepalive` 保活（`25s`），替代空转轮询。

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
- **可读资源 ID 优先与歧义显式失败**：`agent`、`inbox`、`group`、`dm`、`task`、`timer`、`subscription` 均支持调用方指定可读 slug（详见 [核心概念与 ID 参考](docs/concepts.md)）；命中多个候选时 fail-closed 返回歧义错误，绝不猜测。CLI 会识别并展示网关返回的结构化 `error_detail`（`code`、`candidates`、`hint`），未携带时回退为纯文本 `error`。
- **不自动重发未知副作用**：写后断连或响应丢失的外部调用记录为 `unknown`，等待查询对账，绝不盲重发。
- **不验签但严格脱敏**：入站边界当前不执行平台签名校验；`source.verified` 为事实字段（`/webhook` 与 `AppContext.Publish` 一律为 `false`），普通凭据头脱敏与 Vault 保留。

常用构建与检查命令：

```bash
make check          # build + go vet + go test ./... + amg-mac 构建 + channels 嵌套模块测试
make smoke          # 端到端 smoke 验证（需要可用 Runtime 插件环境）
make mac            # 构建并 ad-hoc 签名 dist/AMG.app（macOS）
make package-server # 打包服务端发行产物
```

GitHub Actions CI（[`.github/workflows/check.yml`](.github/workflows/check.yml)）在 `ubuntu-latest` 上执行主模块与 `examples/plugins/channels` 嵌套模块的 `go vet` 与 `go test -race`，并运行扩展与原生插件测试；`macos-latest` 任务单独验证 `cmd/amg-mac` 构建。

## 文档索引

### 核心与设计

| 文档 | 内容 |
| --- | --- |
| [核心概念与 ID 参考](docs/concepts.md) | 四层职责模型、对内三大原语与中立 Inbox 边界、`amg runner`/Runtime/Harness 区分、可读资源 ID 优先约定与 17 个统一 ID 定义表 |
| [整体架构](docs/Architecture.md) | 组件职责、内嵌 Broker、Runtime 与部署边界、选型状态 |
| [架构与产品决策记录](docs/decisions.md) | 经过脱敏整理的长期有效决策与演进结论 |
| [历史里程碑与验收记录](docs/history.md) | 从 M1–M4 到 M5–M10 及后续重要变更的历史记录与实测事实 |
| [产品定义](docs/Product.md) | 用户、场景、首版范围与分发接入方式 |
| [Roadmap](docs/Roadmap.md) | 阶段推进顺序、产出与验收依据 |
| [接口语义](docs/interfaces.md) | 统一订阅、工具语义、Inbox/渠道/飞书、Device Flow OAuth、事件驱动 SSE 与传输操作身份契约 |
| [内置工具参考](docs/reference/tools.md) | 由 `amg tools docgen` 从单源 Schema 自动生成的全部内置工具清单与参数表 |
| [数据模型](docs/data-model.md) | 应用、Event、Agent 设定、统一订阅与 Session 生命周期 |

### 开发、契约与插件

| 文档 | 内容 |
| --- | --- |
| [Task 契约](docs/development/task-contract.md) | 派活、状态机、回执恢复与 FAC-52 私有会话隔离 |
| [Agent DM 设计](docs/development/agent-dm-design.md) | 1v1 伴随私聊模型、`pair_key` 单例约束、FAC-52 双方隔离、Mail Hold 接管与 HTTP/MCP/CLI 契约 |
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
