# 核心概念与统一 ID 参考

本文档面向新贡献者与插件作者，说明 AMG 的四层职责划分、核心不变量以及全系统统一使用的标识符。具体字段正本以 `pkg/model` Go 类型与插件 manifest JSON Schema 为准。

## 四层职责模型

```text
┌────────────────────────────────────────────────────────────────────┐
│  App / Channel（内置应用 + 外部插件）                                │
│  Webhook / GitHub / Linear / Inbox / Task / Timer / Group / DM       │
│  负责：事件识别与模板、资源与授权、BotChannel 收发、下游行为           │
├────────────────────────────────────────────────────────────────────┤
│  Gateway Core（AMG 网关）                                           │
│  内嵌 NATS JetStream（事件正文）+ SQLite（索引、修订、状态、检查点）  │
│  负责：准入去重、订阅匹配、渐进披露、调度底座、会话事实与权限边界       │
├────────────────────────────────────────────────────────────────────┤
│  Harness（宿主扩展 / 原生插件 / MCP 客户端）                         │
│  OMP / Pi / Claude Code / Codex / Antigravity (agy) 等              │
│  负责：会话登记与结束上报、工具调用、上下文注入与节流未读提示           │
├────────────────────────────────────────────────────────────────────┤
│  Runtime（外部可选提供方插件）                                       │
│  Tern / tmux / Herdr 等                                             │
│  负责：按快照启动新会话、托管执行、提供交互入口与状态查询               │
└────────────────────────────────────────────────────────────────────┘
```

- **Gateway Core**：事件唯一权威存储与路由中枢。Core 不执行业务逻辑、不直接派生 Harness 进程、不依赖任一具体 Runtime，也不替插件判断平台业务语义。
- **Harness**：运行 Agent 模型与本地工具的宿主环境。通过扩展、原生插件或 CLI/MCP 接入网关；决定何时将实时帧注入上下文（如空闲起轮 vs 忙碌插入），并管理模型请求时机。
- **Runtime**：独立的 stdio JSON-RPC 插件，向 Core 注册一个或多个执行目标及其支持的 Harness 列表。`new-session` 订阅命中后，Core 仅向快照固定的 Runtime 交付创建请求；网关自身无 runner 兜底。
- **App / Channel**：内置应用（Webhook、Inbox、Task、Timer、Group、Agent DM）与外部插件应用（GitHub、Linear、Sentry、Vercel、Lark 等）。提供事件 Schema、订阅过滤字段、概要模板与可选的 `bot_channel` 双向消息能力。

### 协作原语与中立收集箱边界

AMG 将对内协作严格拆分为三个对等协作原语与一个中立单向收集箱，避免互相混用或串流：

| 表面 | 定位与参与方 | 寻址与路由 | 离线语义与边界 |
| --- | --- | --- | --- |
| **`Agent DM`**（1v1 伴随私聊） | 固定双方的低摩擦私聊（`owner` 或 `session`），活跃期每对唯一（`pair_key`），不可增删成员 | 按 `dm_id` 或对端寻址（`luna` / `agent:<id>` / `session:<id>`），自动投递，无需 `@mention` 或 `max_hops` | 在线实时推帧（`app_id="dm"` + NATS `amg.dm.<dm_id>`）；`owner` 离线走 `owner_mail_holds` 接管补投，`session` 离线标 `undelivered`；不触发 `new-session` |
| **`Group`**（多方讨论板） | 可变 N 成员讨论群（`persistent` / `temporary`） | `group_id` 或活跃群内唯一 `key`，显式 `@handle` / `@all` 门铃与 `max_hops` 截断 | 支持紧急 Stop 熔断；关闭后历史只读 |
| **`Task`**（结构化委派） | 有明确生命周期的跨机持久 subagent 派活（`preparing` → `assigned` → `accepted` → 终态） | 固定 receiver 与 `TaskParticipantGrant`（`agent://@amg/<task_id>`） | 私有受众隔离；`task.message` 仅在线实时交付（离线拒发），不自动改投 Inbox |
| **`Inbox`**（中立单向收集箱） | 面向 Feedback、外部脚本与跨系统通知的单向投递口，不属于对等协作原语 | 具名 `inbox.<id>` 资源实例 | 接收方持 token 经 `amg_subscribe` 接入；投递方无需 token 单向写入，不授予读取权 |

### 客户端 `amg runner`、`Runtime` 与 `Harness` 的边界

这三者经常同时出现在多机部署中，但职责严格分离：

| 概念 | 形态与位置 | 职责边界 |
| --- | --- | --- |
| **`amg runner`** | 客户端启动命令（`amg runner --config FILE [--url URL] [--token-file PATH] [--data-dir PATH]`），运行在执行机上 | 托管本机配置的 Runtime 插件进程，并向目标 Hub/网关发起**出站连接**导出执行目标；不开放入站监听端口，也不直接运行 Harness。它纯粹是启动命令，不提供列表/管理子命令；在线 Runner 与健康状态通过 `amg status` 或 `amg doctor --only runners` 查看。 |
| **`Runtime`** | 插件进程（如 `tern_runtime`、`herdr_runtime`），经 stdio JSON-RPC 注册执行目标 | 声明 `runtime` ID 与支持的 Harness 列表，按冻结快照启动新会话、托管执行并响应状态对账查询。 |
| **`Harness`** | 宿主 Agent 环境（OMP / Pi / Claude Code / Codex / Antigravity） | 运行模型与工具调用，主动登记/结束 `session_id`，并在合适的时机将网关帧注入会话上下文。 |

### Hub 鉴权（Device Flow OAuth）与 Harness 插件漂移管理

- **Device Flow OAuth（`auth_mode`）**：网关默认 `auth_mode="none"`，本机 loopback 保持零鉴权。远端 Hub 开启 `auth_mode="device_oauth"` 后，非 loopback 请求需携带 Bearer 令牌（设备令牌或可选的静态管理令牌）；`amg connect <url>` 会自动完成 RFC 8628 设备授权并持久化 `0600` 令牌，供本机 Harness 与 `amg runner` 复用。审批时若未显式指定 `--id`，网关按设备名自动派生可读令牌 ID **`dev-<slug>`**（冲突时追加 `-2`、`-3` 后缀，无法派生时回退 `tok_<hex>`）。Hub OAuth 令牌与 App 接收方凭据严格隔离（`device_oauth` 模式下 App 令牌改走 `X-AMG-App-Token`）。
- **Harness 插件版本与摘要漂移**：`amg setup` 在本机记录已安装插件的版本、产物内容摘要与目标网关 URL。`amg integrations` 与 `amg doctor`（Layer 3 `harness.plugins`）只读比对 `missing_version_metadata`、`version_mismatch`、`gateway_url_mismatch`、`artifact_digest_mismatch` 与 `managed_file_modified` 五类漂移；发现漂移后通过 `amg setup <harness> --upgrade` 或 `amg setup --all --upgrade` 增量刷新。

## 关键不变量

1. **内嵌 Broker + 分离元数据**：进程内嵌 NATS JetStream（`DontListen`，in-process 连接）是事件正文的唯一权威存储，默认有限保留（30 天）；SQLite 仅存信封索引、订阅修订、会话事件状态、调度与检查点，不复制事件正文。
2. **渐进式披露**：`amg_apps`（各应用未看计数）→ `amg_app`（事件概要分页，不标已看）→ `amg_open`（按字段路径与字符分页读取原文并标为当前会话已看）。保存事件与生成概要均不调用模型。
3. **至少一次 + 幂等 + `unknown` 对账**：准入与副作用调用遵循 at-least-once 语义；重试依赖传输层操作身份（`operation_id`）与事件去重键（`dedup_key`）。写后断连或响应丢失的结果记录为 `unknown`，通过事实查询对账收敛，绝不盲目重发。
4. **私有受众与会话隔离（FAC-52）**：Task 事件（`task.*`）与任务消息（`task.message`）为私有受众，只投递给固定的 receiver 与精确回执订阅或不可变参与者行，其他会话（含同 `owner_id` 新会话）默认不可枚举或读取，也不自动改投到 Inbox。Agent DM 同样执行严格双方可见隔离（第三会话一律 `403`）：`session` 对端仅限精确 `session_id`（离线标 `undelivered`，不跨会话补投），`owner` 对端允许接替的活跃会话认领并排空 `owner_mail_holds`。
5. **明确生命周期与不恢复**：断线、空闲、Runtime 离线或网关重启都不视为会话结束。只有 Harness 显式 `ended` 或 Runtime 确认退出才落盘 `ended`；已结束的 `session_id` 拒绝再登记，旧会话不复活。
6. **事实字段与验签边界**：入站边界当前不执行平台签名门禁。`source.verified` 仅为事实字段，`/webhook` 与 `AppContext.Publish` 事件一律为 `false`，且不是 `new-session` 触发的前置条件。
7. **受限清理与存储隔离**：每个 App 通过 `AppContext.Store()` 读写按 App 隔离的文档存储（CAS `Commit`），不接触 Core SQL 或物理路径；准备步骤创建的资源通过四元绑定的 `CleanupRef` 受限清理。

## 可读资源 ID 优先（Readable Resource ID First）

为了让人类、CLI 和 Agent 都能直接引用稳定、可读的资源标识，AMG 在主要可命名资源上支持**调用方可选传入可读 slug**；省略时继续回退为带类型前缀的随机 ID，保持完全向后兼容。

### Slug 语法与保留前缀

校验规则正本位于 `pkg/model/slug.go`：

- **通用严格 slug（`ValidateSlug`）**：`^[a-z0-9][a-z0-9_-]{0,63}$`（仅小写字母、数字、`_`、`-`，不允许点号，拒绝首尾空白或控制字符）。适用于 `inbox`、`group`、`dm`、`task`、`timer`、`subscription`。
- **Agent slug（`ValidateAgentSlug`）**：`^[a-z0-9][a-z0-9._-]{0,63}$`（在通用规则上额外允许点号，如 `repo.luna`）。适用于 `agent`。
- **保留前缀禁止占用**（不区分大小写）：`superseded:`、`session.`、`agent.`、`inbox.`、`channel:`。这些前缀由网关与路由命名空间保留，不允许作为用户自定义资源 ID 开头。

| 资源 | 校验函数 | 省略时的默认生成前缀 |
| --- | --- | --- |
| `agent` | `ValidateAgentSlug`（允许 `.`） | `agent_<hex>` |
| `inbox` | `ValidateSlug` | `inb_<hex>` |
| `group` | `ValidateSlug` | `grp_<hex>` |
| `dm` | `ValidateSlug` | `dm_<hex>` |
| `task` | `ValidateSlug` | `tsk_<hex>` |
| `timer` | `ValidateSlug` | `tmr_<hex>` |
| `subscription` | `ValidateSlug` | `sub_<hex>` |

### 歧义显式失败（Fail-Closed）

当调用方通过可读名称、key 或简称查找目标资源而命中**多个候选**时，AMG 不会自行猜测或默认选取其中之一，而是返回 `model.ErrAmbiguous`（`*model.AmbiguousError`，携带 `Candidates` 候选列表）。CLI 会优先解析并展示结构化错误信封中的 `error_detail`（包含 `code`、`candidates` 与 `hint`），调用方据此改用精确 ID 重试。

## 统一 ID 参考表

| ID | 含义 | 创建方 / 来源 | 作用域与生命周期 | 关键备注 |
| --- | --- | --- | --- | --- |
| `owner_id` | 长期稳定的身份归属标识（通常对应一个 Agent 角色） | 调用方登记、`amg_agent_claim` 或资源管理配置 | 跨会话长期稳定；可被新会话按规则认领/接替 | `new-session` 订阅、`explicit-owner` 资源绑定、Inbox/Timer owner 级列表与持久群成员均锚定到 `owner_id` |
| `session_id` | 单次 Harness 会话的权威标识 | Harness 自身生成并经扩展/插件/CLI 上报登记 | 单次会话生命周期（`active` → `ended`），不可复用 | 经 HTTP Header `X-AMG-Session-ID` 显式传递，与 MCP 传输层 session 分离；`in-session` 订阅随其结束而失效 |
| `agent_id` | Agent 级订阅者 / 执行目标的标识 | 配置（`agents[]`）、CLI `amg agent set` 或 `AMG_AGENT_ID` 注入 | 持久配置对象，对应 `runtime`/`harness`/`workspace`/`args` 设定 | 在统一订阅与 `DeliveryFacts` 中与稳定 Agent 归属对应；修改设定不影响已创建订阅的冻结快照 |
| `resource_id` | 具体 App 资源实例的稳定标识（如某个飞书机器人或具名 Inbox） | 插件配置、平台接入或 `amg_inbox_create` | App 内唯一，跨会话持久存在 | `explicit-owner` 模式下 `(app_id, resource_id)` 最多绑定一个 `owner_id`；`amg_send` 与 `amg_app` 通过它精确定位实例 |
| `event_id` | 一条已准入原始事件的全局唯一标识 | Gateway Core 准入时分配（或按协议重试复用） | 在 Broker 保留期内全局唯一且不可变 | `amg_open`、通知、触发关联、`reply_to_event_id` 均引用它；重复投递命中去重时返回同一事件 |
| `correlation_id` | 关联请求、回复或状态回执链的业务标识 | 发起方工具或 App（如 Task App 固定设为 `task_id`） | 跨多条相关事件存在 | 不接受普通 `amg_send` 模型参数伪造，由具备请求-响应关系的子系统填入 |
| `dedup_key` | 事件级业务去重键 | 外部插件解析规则、App effect（如 `effect_id`）或发布方 | App / 资源准入范围内的保留窗口内有效 | 相同 `dedup_key` 的重复到达合并为一条事件；Task 发布恢复凭它核对 admission 事实 |
| `operation_id` | 一次工具调用或写操作的传输幂等身份 | HTTP `Idempotency-Key`、CLI `--operation-id`、MCP `_meta` 或宿主 toolCallId | 单次操作及其重试窗口内 | 不进入模型工具参数 Schema；同身份同载荷返回原结果，同身份不同载荷返回冲突 |
| `trigger_id` | 一次 `new-session` 订阅命中并交付 Runtime 启动的触发记录标识 | Gateway Core 在匹配启用中的 `new-session` 订阅时创建 | 持久保存；状态涵盖 `pending`/`launching`/`started`/`failed`/`unknown` | 通过 `AMG_TRIGGER_ID` 注入新会话，使权威 `session_id` 登记时精确回绑该次启动 |
| `task_id` | 一项跨 Agent 派活任务的标识 | 内置 Task App 在 `amg_task_create` 时生成 | 贯穿 `preparing` → `assigned` → `accepted` → 终态，按保留期压缩 | 同时作为该任务事件链的 `correlation_id` 与任务消息地址 `agent://@amg/<task_id>` 的后缀 |
| `effect_id` | 领域状态转换产生的待发布事件身份（如 Task effect） | 领域 App（Task App 按 `eventType.taskID.rev` 生成） | 与状态变更同一次 CAS `Commit` 落盘，直至 `confirmed`/`failed`/`unknown` | 重试发布时作为事件 `dedup_key` 与 `operation_id` 使用，保证只产生一份原事件 |
| `group_id` | 通用讨论群（`persistent` / `temporary`）的唯一标识 | 内置 Group 能力在 `amg_group_create` 时生成（可配自定义 `key`） | 活跃期可发言与增删成员；关闭后历史保持只读 | 工具操作支持传 `group_id` 或活跃群内唯一的 `key` |
| `dm_id` | Agent 1v1 伴随私聊会话的唯一标识 | 调用方可选传入可读 slug，否则 Core 在 `OpenDM` 时生成 `dm_<hex>` | 活跃期可双向收发、停用静音或关闭；关闭后历史保持只读 | 查找时优先精确匹配 `dm_id`，其次按与调用方组成的活跃 `pair_key` 解析 |
| `dmsg_id` | 一条 Agent DM 消息的唯一标识（`dm_messages.id`） | Core 在 `SendDMMessage` 时生成 `dmsg_<hex>` | 不可变，与自增 `seq` 一并按时间序保存 | 供 `amg_dm_messages` 与 `amg trace` 引用（阶段 `dm_msg`）；与 `operation_id` 配合幂等去重 |
| `pair_key` | 1v1 DM 双方的规范排序唯一配对键 | Core 经 `model.CanonicalDMPairKey` 计算 | 格式为 `"<kind>:<id>\|<kind>:<id>"`（`kind` 为 `owner` 或 `session`） | 部分唯一索引保证同一对最多一个 `active` DM；拒绝自聊（self-DM） |
| `grant_id` | Task 接受后签发的不可变参与者授权标识（`TaskParticipantGrant`） | Gateway Core / Task App 在 Task `accepted` 时签发 | 绑定发起会话与被接受执行会话；Task 终态/取消/到期时关闭 | 所有 `task.message` 发送必须校验未关闭的 `grant_id`，关闭后拒绝新消息 |
| `subscription_id` | 一条统一订阅规则（`in-session` 或 `new-session`）的唯一标识 | Gateway Core 在 `amg_subscribe` 或配置写入时分配 | 生命周期为 `active` → `consumed` / `expired` / `cancelled`（终态保留墓碑，不删行） | 与单调递增的修订号配合，支撑 Task 准入路由固定与 `amg_unsubscribe` 精准取消 |

## 相关文档

- [整体架构](Architecture.md)
- [接口语义](interfaces.md)
- [数据模型](data-model.md)
- [Task 契约](development/task-contract.md)
- [Agent DM 设计](development/agent-dm-design.md)
- [Plugin SDK](development/plugin-sdk.md)
- [架构与产品决策记录](decisions.md)
