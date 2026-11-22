---
title: Project AMG 总览
---
# Project AMG

## 给你的 Agent / For your agent

把这个仓库的地址和下面任意一句话交给你的 Agent，它就能按 [`.agents/skills/amg-install/SKILL.md`](https://github.com/Arcadia822/amg/blob/main/.agents/skills/amg-install/SKILL.md) 完成单机安装：检测环境并构建 CLI、以默认本机模式启动网关、检测当前 Harness 并按该 Harness 的原生方式接入、用 `amg doctor` 验证，最后报告 Harness、配置位置与 doctor 原始输出。安装不需要账户、API Key，也不需要加入任何服务；缺失的 Harness 不会被自动安装，宿主不会被重启，凭据只以文件路径传递。出现多机、服务器或团队等强特征时，Skill 先用只读预检给出部署判定、说明理由并请你确认，不会自行部署或对外监听；已指向 Hub 的配置则只按既有客户端接入并用 `amg doctor` 验证。

> **一句话（中文）**：按仓库内 `.agents/skills/amg-install/SKILL.md` 在这台机器上安装 AMG：检测 OS/架构与 Go 版本，构建 amg 并以默认本机模式启动网关，检测并接入我当前使用的 Harness，用 amg doctor 验证，完成后报告 Harness、配置位置与 doctor 原始输出。

> **One line (English)**: Follow `.agents/skills/amg-install/SKILL.md` in this repository to install AMG on this machine: detect OS, architecture, and Go, build amg, start the gateway in default local mode, connect the harness you detect, verify with amg doctor, then report the harness, config locations, and doctor's raw output.

本仓库当前为私有。上面的相对链接对具有仓库访问权限的人有效；绝对地址 `https://github.com/Arcadia822/amg/blob/main/.agents/skills/amg-install/SKILL.md` 同样只对有权访问该私有仓库的人生效。项目没有对外公开站点，请勿把本地 checkout 路径当作公网 URL 转发。服务器与远端 Hub 的部署执行（安装服务、开启监听、创建云资源）不在该 Skill 范围内：Skill 交付的是部署判定、只读预检与可审查的部署命令交接，实际部署由你明确选择后自行执行。

Project AMG 是面向个人与互信团队 Agent 工作流的开源消息中间件，暂定项目名为 Project AMG，展开为 **Agent Message Gateway**。核心是**持久订阅与跨 Session 接续**、**未预知外部事件响应**及**事件渐进式披露**，并支持会话互聊、无原生 Monitor 的 Harness 会话内监听；飞书对话使用 `lark_thread_open`，Chat App 与 A2A 对话按用户 2026-10-26 决定暂缓。Agent 通过统一 `amg_subscribe` 选择 `in-session` 或 `new-session`，持久配置经 JSON 和 CLI 维护，Pad 只读展示。`new-session` 按创建时冻结的 Runtime、Harness、工作区与指令创建全新 Session；Runtime 托管执行并提供真实交互入口，AMG 不运行 Harness。`in-session` 默认仅累积红点，可选实时概要通知；没有监听时错过的通知不补投，历史由 Agent 主动查询。保存事件与生成概要均不调用模型，原详情通过 `amg_open` 按字段和分页读取。应用操作继续使用各平台 MCP 或已有工具。

## 当前状态

M0 已完成，已授权的 M1～M4 实现与验收完成；2026-10-14 用户授权统一订阅协议（Agent 发起的 `in-session` / `new-session` 两种模式），其实现与验收证据见下方“实现与验收状态”与 [smoke](docs/development/smoke.md)。主导航为**订阅、来源、接入引导**三页，订阅者统一通过 Pad 查看事件与详情；**Agent 设定**仅含 `runtime`、`harness`、`workspace`、`args`，只在 Agent 级订阅者显示；Runtime 目录是来源页中的一节，也是 Agent 设定 Runtime 选项的来源，不构成第四个主导航。Pad 内订阅保持只读列表，订阅由 Agent 工具创建，持久配置经 JSON 配置文件与 CLI 维护。用户已批准的生产界面由 `web/` 实现并连接真实网关；[界面原型](https://github.com/Arcadia822/amg/blob/main/docs/prototype/app.html)仍为演示数据。八个 Harness 分别记录实际可用能力和缺失前提，未验证项不宣称支持。新会话执行由独立可选的 Runtime 提供方插件承载（现有 Herdr 与 Tern 两个实现），网关 Core 不依赖任一具体 Runtime。

订阅页左侧统一列出订阅者，覆盖豆包工作、WorkBuddy、dsh、Hermes、OpenClaw 与 OMP 的办公、开发与 OPC 演示：同事补充周报、客户报价反馈、社媒提及、付款到账、会话间交接，以及无运行会话时由 `new-session` 订阅按创建时快照触发新 Session。默认展示 WorkBuddy 的客户跟进桌面，应用为企业微信、Twitter、WhatsApp、Stripe 和 Agent 消息；这些品牌、连接、消息和会话启动均为示例，专用接入能力仍需验证。

### 2026-10-24 消息与接入改动

- `amg_send` 仅接受 `format`、`target`、`title`、`content`、`data`。发送身份由当前注册会话取得，业务 KV 保存于消息内容中，不覆盖系统字段。重试操作标识通过传输元信息传递。
- `amg connect` 核对登记、探测查询并生成独立 MCP 配置。配置准备完成与宿主实际加载、授权、消息往返分别报告。接入步骤见 [Agent 接入](docs/development/agent-connect.md)。
- OMP 与 pi 扩展在正常模型请求中附带有节流的未读提示，后台检查不单独唤醒模型。打开或清红点保持已读语义，不增加业务 ACK。及时提醒仍需开启订阅通知。
- Claude Code 原生插件（`plugins/claude/`）由本仓库根目录的 `.claude-plugin/marketplace.json` 直接分发，不再依赖独立 marketplace 仓库：安装为 `claude plugin marketplace add Arcadia822/amg` 后 `claude plugin install amg@amg`（私有仓库需可读 `Arcadia822/amg` 的 git 凭据），也可用本地检出 `claude plugin marketplace add ./`。`SessionStart` 先校验网关 hello 协议，再用权威 `session_id` 登记会话并打印一行未读状态，`UserPromptSubmit` 附带节流未读提示，`SessionEnd` 回传结束事实；`Stop` 每轮触发，不作为结束事件。MCP 面仍是 `amg mcp` 的同一份网关工具列表。见 [Claude Code 插件](plugins/claude/README.md)。
- Antigravity（`agy`）原生插件（`plugins/agy/`）可通过 `agy plugin validate --strict ./plugins/agy` 与 `agy plugin install ./plugins/agy` 安装（或放置于工作区 `.agents/plugins/`）。`SessionStart` 与 `PreInvocation` 校验网关 hello 协议并登记/接续 `harness=agy` 会话，附着会话级 SSE 监听并在 `PreInvocation` / `Stop` 注入 `<amg-live-events>`、`<amg-active-subscriptions>` 与节流未读提示；`mcp_config.json` 以 `amg_gateway` 暴露网关目录与 `amg_delegate`/`amg_reply`，按每次调用的 `antigravity.google/conversation_id` 元数据绑定会话。见 [Antigravity 插件](plugins/agy/README.md)。

### 2026-10-26 诊断与状态

- `amg doctor --json` 只读诊断网关 hello/协议/模式、注册表声明的 harness 接入与检测事实、Runtime 在线状态、当前会话最近 24 小时的 failed/unknown 触发、本机 data-dir 占用。每项检查给 `ok`/`warn`/`fail`/`not_configured`/`unknown` 与稳定 `code`、事实、可执行建议；有 `fail` 时退出码 2，命令自身无法运行为 1。
- `amg status --json` 只输出当前身份的自我快照：网关事实、身份来源与 `active`/`ended`/`not_registered`/`no_identity` 等状态、Runtime 计数。没有会话身份时不伪造 active session；统计不可得时标为未知而非 0。
- 两者只使用已有只读接口和明确给出的本机路径；不写网关、不写用户配置、不自动执行 setup。约定见 [诊断与状态](docs/development/doctor.md)。

上述改动的当前验收结果另行记录，不沿用下方历史通过次数。

### 2026-10-26 会话生命周期事实与 App 观察者（Core）

- Core 在真实会话登记事务提交后发布 `registered` 事实，在显式结束事务提交后发布 `ended` 事实；重连不重发事实，重复结束被拒绝且不重放，断线、单轮空闲与网关重启都不猜测结束。事实只含会话标识、trigger/owner/harness/workspace 与两个时间，不含凭据或传输/存储细节。
- 事实由 Core 唯一写入并持久（`subscribers.status` 与 `ended_at`），重启后仍可读。`SessionFact` / `SessionFacts` 提供单次与批量读，供后续 Task/ctx 接入对账；App 经 `SubscribeSessionFacts(appID)` 的有界 channel（容量 64）只收通知，Core 从不执行 App 代码，停读或丢弃不阻断登记与结束，App 以事实读取恢复。详见 [实施契约](docs/development/implementation-contract.md#会话生命周期事实与-app-观察者fac-322026-10-26)。


### 2026-10-26 Task App 跨 Agent 派活与回执（FAC-33）

- 新增内置 Task App（`internal/taskapp`）与两个工具 `amg_task_create` / `amg_task_update`。任务、待发 effect 与操作记录放在唯一聚合 document `tasks` 中，一次 CAS `Commit` 原子提交；重启只从该 document 枚举活跃任务、准备步骤、pending/unknown effect 与操作记录，不建第二索引。
- 状态机：`preparing`（内部进度 `receipt_subbed → deadline_registered → dispatched`，不产生对外事件）→ `assigned` → `accepted` → `progress` 事件 → 显式 `completed` / `failed`；`cancelled` / `expired` / `orphaned` 与四种终态按先提交者胜出，后到操作返回 `task_conflict` 与当前终态，同一真实操作身份的重试先归还原结果。`data.assignee` 是接收方在订阅过滤里固定的类型化地址（`session:<id>` / `agent:<id>`）。
- 准入与绑定：`MatchReceiverRules` 只查本 App 与具名目标的启用规则，0 条返回 `target_not_subscribed`、多条返回 `ambiguous_receiver`；接受时以 Core 的真实交付事实绑定（new-session 取该次派活触发器登记的会话，in-session 取目标会话的接收事实），模型参数不提供 caller、owner、operation 或执行会话。
- 发布恢复：effect 与状态同一次提交，先提交再发布；发布响应丢失时以同 `dedup_key` 的 admission 事实核对为 `confirmed`，超出可核对期保留 `unknown` 可见缺口，不盲再发。
- M7 ctx 窄接口由 Core 实现：`MatchReceiverRules`、`Deliveries`、`SessionFacts`、共享 `SchedulerContext`（FAC-31 真实调度器，deadline 以 `task.dl.<task_id>` 稳定步骤身份登记）与 `Cleanup`（App+步骤+owner+资源四项绑定的不透明凭据，只取消本 App 为该步骤创建的那一个资源）。公共类型正本在 `pkg/model`；Task 只依赖 `pkg/model`，不 import Core，也不定义第二套 RPC。
- 与验证的关系：App 经 `AppContext.Publish` 发布的事件一律 `source.verified=false`（FAC-20 的不可自升保持不变）；网关入站边界不验签，`source.verified` 只是事实字段，**不是 new-session 拉起的前置条件**，派活是否拉起会话由订阅规则匹配决定。因此 `task.assigned` 事件照常触发接收方 `agent:` 规则，从不在 Task 侧伪造 verified、也不给 App 增加 Origin/受信通道。
- 与 FAC-47 的关系：取消订阅是终态 `cancelled` 行（不再投递），不是删行；`Cleanup` 对已终态记录按收敛返回成功，调度取消留下 tombstone。Task 自己的终态同样是状态字段而非删任务。
- **验收状态**：`internal/taskapp` 覆盖状态机、幂等与冲突、准备中断续做与重启恢复、截止到期（含准备期到期不发布 assigned）、明确 ended 才 orphan、发布恢复与 unknown 缺口、CAS 冲突、硬上限拒绝与允许的压缩；`internal/core/appcontext_m7_test.go` 覆盖 M7 查询与清理边界（四项绑定、tool scope 仅 at/in、owner 作用域重放）；`internal/api/task_journey_test.go` 在真实 Core（真实准入、索引、订阅匹配、触发、调度与文档存储）与真实工具边界上驱动 Claude 会话发起 → Codex 规则触发 → 执行会话 accepted/progress/completed → 发起方及其同 owner 新会话经 Task retained 读回同一条原事件链。**未覆盖**：FAC-55 的真实 Codex 进程拉起与权威会话登记完成后仍需一次实机旅程。

### 2026-10-26 App 存储后端（FAC-56）

- Core 内新增按 App 隔离的文档存储后端：`pkg/model` 的 `DocumentStore`（`Read` 与 CAS `Commit`，缺失返回 `RevisionAbsent`，stale 返回携带当前 revision 的类型化 conflict）、`internal/storage` 的文件快照引擎（`<DataDir>/appstate`，独占锁，App ID 与文档名以大小写无碰撞编码落盘、逻辑名仍区分大小写且互不串档，temp→file sync→rename→目录链逐级 sync；同步范围在任何创建之前确定并持久记录于 `appstate/CEILING`，覆盖本轮新建的目录及创建时已存在的各级祖先，失败的初始化由重试补齐整条链后才可报成功，损坏与未知版本 failClosed；校验和保护 revision 与 payload，不宣称信封任意位翻转必被拒绝）、`internal/core` 的 `Service.AppStore(appID)` 作用域绑定与 `Options.DocumentEngine` 引擎替换（所有权随 Options 转交：失败的 `New` 也恰好关闭…
- **接线状态**：ctx（FAC-20）已通过 `AppContext.Store()` 暴露该能力，绑定 App 命名空间；插件 SDK（FAC-21）的 `pkg/plugin` 基座已并入本分支并验收（`ctx.state.read` / `ctx.state.commit` 由真实子进程覆盖）。不提供删除、GC、备份自动恢复或 HA，普通卸载默认保留持久状态。

### 2026-11-04 移除集中提问工具（FAC-390）

移除 `amg_ask`、渠道 Ask 能力、问题状态机和强制作答订阅。飞书交流通过 `lark_thread_open` 建立会话线程，回复作为普通消息事件按订阅送回原会话。Task 的关联回执继续保留。

### 2026-11-04 飞书消息回执（FAC-392）

真人消息成功进入 AMG 后，Lark App 在原消息添加 `OneSecond`（⏳）；Agent `amg_open` 提交已读后，Core 通过可选来源 App 回调触发 `CheckMark`（✅）替换。平台失败不撤销读取，快读、重推和重复回调不回退已读。真实网关／插件／SDK 的假平台旅程和真实飞书 Reaction API 转换分别验证；当前网关未部署本变更，新消息完整长连接旅程仍未覆盖。协议与边界见 [Plugin SDK](docs/development/plugin-sdk.md) 和 [飞书渠道](examples/plugins/channels/lark/README.md)。

### 2026-10-27 里程碑收口（M5–M10）与规划入口

- 规划正本：[M5 至 M10 规划](docs/research/2026-10-25-app-roadmap.md)；实施契约：[App ctx 与 Plugin SDK](docs/development/app-context-contract.md)、[Task](docs/development/task-contract.md)、[App 存储](docs/development/app-storage-contract.md)。规划与契约记录目标行为与边界，当前能力以实现和已执行验收为准。
- 已交付并合入主线（截至 `6f4c015`）：M5 含 FAC-18（`92db854`）、FAC-19（`443a069`）、FAC-20（`9fde702`）、FAC-21（`1943ec3`）、FAC-56（`77916e1`）、FAC-22（`5c1f4e1`）、FAC-23（`c5de8b8`）；M6 含 FAC-24（`f3972bb`）、FAC-25（`58a75e4`）、FAC-26（`a34b07b`）、FAC-27（`39762be`）、FAC-28（`b3438de`）、FAC-29（`bf24703`）、FAC-30（`2685202`）；M7 含 FAC-31（`0a48dbd`）、FAC-32（`abf2517`）、FAC-33（`9199bc9`）、FAC-34（`9b72494`）、FAC-54（`59824fc`）、FAC-55（`ed3693f`）；M8 含 FAC-36（`b5681e1`）、FAC-37（`17dc93e`）、FAC-38（`9e96bac`）、FAC-39（`75e87dc`）；M9 含 FAC-41（`55f545b`）、FAC-42（`9beccf2`）、FAC-43（`6f4c015`）、FAC-44（`9125c04`）；M10 含 FAC-46（`3a95753`）、FAC-47（`fd14d8f`）、FAC-48（`a276c91`）、FAC-50（`4af7309`）、FAC-51（`f084097`）。本轮 M5 至 M10 的规划范围至此全部交付，**平台验签除外**：FAC-35 的入站签名门禁已于 2026-10-27 按用户要求整体下撤（`AppSignature` 声明、编译校验、`/webhook` 验签与拒绝映射、`webhook_secret` 凭据声明、`signature_invalid` 预留原因一并删除），当前不提供入站验签。FAC-50 的客户端离线发件箱、`amg outbox` 命令与 `GET /api/v1/operations/receipt` 回执端点亦于 2026-10-27 按用户决定整体移除（`4af7309` 只保留为历史交付记录），传输操作身份与在线去重保留，用户本机遗留的队列目录与数据不被迁移或清空。
- FAC-43 飞书渠道（`6f4c015`，PR #40，Linear 已 Done）：`internal/channel` 契约层与 `lark` 长连接 App 以官方 SDK（`oapi-sdk-go`）隔离在独立嵌套 module，Ask 只发问题卡片；验收使用 `internal/fakelark` 假平台跑真实网关组合（真实插件进程、官方 SDK、Core 与 `amg_ask` 边界），覆盖 @ 触发、重复帧不重发、卡片与线程作答、写出后断连记 `unknown`、凭据不落流。证据里的 Runtime 创建请求计数与 `started` 登记来自假平台用例与测试器登记的 Session，不是真实模型会话；真实飞书租户（L2）仍 blocked，断线期间事件与预编译打包形态也未验证。
- Task（FAC-33）已交付：真实 Tern + OMP 旅程 13/13、Cleanup 定向 race 检查与独立 review 通过，Linear 已 Done。真实 Codex Runtime 侧的端到端结论仍以 FAC-55 的验收记录为准，不用本次旅程代替。
- 平台验收限制照实记录：Vercel（FAC-48）、Sentry（FAC-44）与飞书（FAC-43）的真实平台凭据与租户链路均未验证。代码合入、假平台或 SDK 级验收不写成官方平台 passed。这些限制与入站验签无关：网关本就不验签。
- `source.verified` 保留为事实字段：`/webhook` 一律写 `false`，插件的识别结果不能自行把它改成 `true`（网关覆盖）；它不是 `new-session` 的启动前置，也不新增 Origin 字段或接入层门禁（`.amg/decisions.tsv` 2026-10-27 决策，本轮下撤不改该行）。
- 暂缓：FAC-45、FAC-49（A2A 对话）、FAC-52（Chat App）按用户 2026-10-26 决定本轮不实现，保留 Backlog，不作为本轮 milestone 的完成阻塞；不影响 FAC-22 Inbox 直达消息、具名 Inbox 多订阅者与 FAC-33 Task 派活回执。
- 模型层统一为 `pkg/model`（`internal/model` 已不存在），插件 SDK 与插件宿主统一为 `pkg/plugin` 与 `internal/plugin`。


## 实现与验收状态（2026-10-16）

**已定稿的选型**：Go 1.27 单模块 `github.com/arcadia/amg`；**进程内嵌 NATS JetStream**（`nats-server/v2`，`DontListen` + in-process 连接）作为事件正文的唯一权威存储，默认有限保留；**SQLite 只存索引、订阅与其修订、事件状态与流检查点**，不复制事件正文；传输用 Go 标准库 `net/http`（`/api/v1`、`/webhook`、`/mcp` Streamable HTTP、SSE `/api/v1/stream` 与静态页面）；桌面为 **cgo AppKit/WebKit 原生壳**（`cmd/amg-mac`），不使用 Wails/Tauri。

**已实现并可调用**：管理端与只读查询 HTTP 接口（`/api/v1`）、`POST /webhook`、MCP（stdio 与 Streamable HTTP，共用同一工具实现）与 CLI（`amg serve/tool/mcp/session/agent/subscription/plugin`）；工具 `amg_apps`、`amg_runtimes`、`amg_app`、`amg_open`、`amg_notifications`、`amg_clear`、`amg_wait`、`amg_subscribe`、`amg_subscriptions`、`amg_unsubscribe`、`amg_send`、`amg_ask`、`amg_inbox_create`（通用工具与 App 提供工具统一经 `/api/v1/tool-schemas` 暴露），以及规则发现用 `amg_catalog`、`amg_validate`。会话标识由显式 HTTP header `X-AMG-Session-ID` 标明，与 MCP 传输层 session 分离。**订阅持久配置由 JSON 配置文件**（`examples/amg.json`：`agents[]` / `subscriptions[]` / `plugins[]`）与 CLI 管理，管理界面只读展示，不提供订阅编辑表单。统一订阅协议的实现细节与验收状态见 [接口语义](docs/interfaces.md#订阅与交付契约)；受本仓库归属约束，README 不重复线协议字段表。

**上一轮（2026-10-13）验收记录**：`make check` 构建、vet 与全模块行为测试退出 0；`make smoke` **56 pass / 0 fail / 0 skip**，覆盖 GitHub/Linear 入站、会话隔离、详情分页、保留、CLI/两种 MCP、真实 OMP 启动与 `amg_open`/`amg_send`、触发去重及外部插件生命周期。独立插件 focused race 检查通过（5.419s）。`make mac` 打包与 ad-hoc 签名退出 0，产物 `dist/AMG.app`；真实关窗常驻、唤回、页面导航与退出回收均已验证。详见 [smoke](docs/development/smoke.md)、[Mac 宿主](docs/development/mac-host.md)、[Harness 事实记录](docs/development/harness-capabilities.md)和 [Plugin SDK](docs/development/plugin-sdk.md)。

**本轮（2026-10-16）实现与真实验收（Herdr 历史临时适配与 Tern 交付进展）：** Inbox、通用 App 授权与历史查询、Runtime 交付及旧状态迁移已落地。清红点统一为已读；notification 为尽力实时输入，错过后主动查询；Inbox 创建返回 token，普通接收每次请求验证 token；新会话全部交给已注册 Runtime。

- **历史基线（2026-10-16，Herdr 临时适配）**：当轮以 Herdr 为执行目标时，最终 `make check` 构建、vet 与全模块测试通过，完整 `make smoke` 报告为 **89 pass / 0 fail / 0 skip**，`make mac` 打包与签名通过，本机、`host-c1`、`box-c1` 均跑通全旅程。该历史证据保留，但不自动继承为新插件的验收结论。
- **本轮 Tern Runtime Provider 交付事实（`examples/plugins/tern_runtime`，声明 `tern-local`、`tern-host-c1`、`tern-box-c1`）**：本地证据见 `.amg/logs/verify-amg/tern-runtime-1792131945449/`（注：`.amg/logs/` 为本地 gitignored 目录）。
  - **Inbox 旅程与接续（已通过）**：同一 coordinator 会话（`01a14377-c75a-70f0-b89c-71186df9139b`）接收本机/远端 program worker 退出后外部投递；idle 自动唤醒读报告；busy 串行排队 3 条消息；断连漏通知不自发注入、手动分页补取；dedup 稳定；旧会话结束后 replacement 会话（`01a1438f-ec16-7141-afbe-28fdaa4fcf86`）携外部 token 普通 subscribe 成功接管 Inbox，旧会话不复活。
  - **本机 Runtime 托管与交互（`tern-local`，已通过）**：`new-session` 订阅，创建者结束，外部事件触发 Tern；权威注册 `01a143bb-641c-733b-8fbc-ab3822b605e8`；`amg_open` 恰一次读取 report，正确计算 count=17/sum=153 且 sha256 吻合；原生 GUI 入口 `[tern, ctl, session, switch, ...]` 切换及截图证实；返回入口交互计算 sum+41=194 并保留上下文记忆；取消订阅后会话存活。
  - **远端 host-c1（已通过）**：首次因模型 setup wizard 交互阻塞，修复为本次 launch 默认使用单次启动环境变量 `OMP_SKIP_SETUP=1`（仅作用于该次 launch 进程，不污染机器全局 config/auth），首次失败已留档并按 ID 清理。最终会话 `01a143dc-d0d4-7343-8582-3d6811d68998`（引用 `tern://tern-host-c1/session/amg-rtreq_a87839061dfa67fe5285ed80/block/1490353651715`）：初始 event/summary/instruction 各恰一次，真实 `amg_open` 一次且 `state.seen=true`，读取 report 计算 count=19/sum=190 且 sha256 匹配，返回 `ctl session switch` 入口在本机 GUI 实际打开（截图 `runtime-host-c1-final-native-owned.png`），同会话后续交互 sum+41=231 并记住原事件（`runtime-host-c1-final-verified.json`、`runtime-host-c1-final-interactive-result.json`）。
  - **远端 box-c1（已通过）**：Bun 1.4.2 IPv6 经 `NO_PROXY` 补齐 `[::1]` 解决 schema/health 拉取；针对旧版 OMP 18.1.16 缺 TSP 限制，从本机官方 Tern cache 完整传输 194,405,408 字节私有标准 OMP 18.11.1 二进制并校验 SHA256 一致（`box-isolated-omp.json`），未修改全局环境（旧版保留为前提）。最终会话 `01a14424-7628-7282-8041-70997e0620dc`（引用 `tern://tern-box-c1/session/amg-rtreq_d50594501684a487ffb07ddf/block/4406636445699`）：`inspect.omp_session_file` 对应同一 JSONL UUID，初始三要素各一次，真实 `amg_open` 恰一次且 `state.seen=true`，读取 report 计算 count=23/sum=276 且 sha256 匹配；经本机真实 Tern UI 交互成功（value=317/nonce/original_event_id 匹配，`amg_open` 仍仅 1 次）；中间代理断连（ECONNREFUSED）后同端口自动重试成功；Native 截图经 `ctl wait 0.2` 等待真实 present 捕获并确认完整 317 与 `INTERACTION_READY_box-c1`（`runtime-box-c1-final-verified.json`、`runtime-box-c1-final-native-owned.png` 等）。
  - **最终 check 与 smoke（已通过）**：`make check` 退出码 0，Go build/vet/全模块测试及桌面构建全过（2026-10-17 再次实测 27.07s，`final-make-check-after.json`、`final-make-check-after.log`）；修复确定性通知 barrier 后，完整真实 Tern Smoke 取得 **90 pass / 0 fail / 0 skip**（`full-smoke-final/smoke-results.json`，启用 `--end-runtime-sessions`；首回 89/1/0 保留为历史）；首回执 ID 权威识别通过 red-green 验证（`receipt-identity-red-green.json`）；前序 broken pipe 与进程泄漏 red 回归基线见 `rpc-regression-before.json`。
  - **清理边界、原生界面交付与当前实时传输状态（已完成；当前 Box 转发未恢复独立记录）**：3 机测试会话及其独占 launch 材料已精确清理（`runtime-box-c1-cleanup.json`、`coordinators-ended.json`）；废弃脚手架与旧兼容目录已删除（`scaffold-cleanup.json`）。2026-10-17 原生 AMG 当前构建已启动（服务 `AMGUserInterface1792203282152`，PID 71389，网关 `http://127.0.0.1:56483`），经 AX 菜单打开并通过真实截图确认渲染（`native-window-448065-presented.png`）。当前环境 host 代理已由新持久主连接恢复并通过健康检查；Box 因 LAN/TS 直连受限且 via-host 建立 BoxMaster 发生超时 exit 255，当前两条转发**未恢复**（`current-interface-and-transport-status.json`）；历史全量验收通过记录与当前单机网络转发故障严格区分，不可写全部当前实例依赖可用。

当前网关 Core 保持无具体 Runtime 依赖，Herdr 与 Tern 为平级独立可选插件，全量分项已由真实可验证证据支撑。详见 [smoke](docs/development/smoke.md) 和 [Harness 事实清单](docs/development/harness-capabilities.md)。

**支持边界**：2026-10-13 的 OMP、pi 与 Codex 托管及工具记录与 2026-10-16 的 Herdr 实测仅为对应时期的历史事实，旧网关 runner 不再作为支持路径。当前按 Runtime 声明的 Harness 和实际环境判断可用性；Herdr 与 Tern 均为独立可选插件，Core 保持无具体 Runtime 依赖；其余 Harness 的已核实前提见能力记录。平台 OAuth、持久 `idle` 状态、记事本与通用工作流仍不在交付中；Timer App 与订阅 `once`/`deadline` 已合入主线（FAC-51 `f084097`、FAC-47 `fd14d8f`，Task 由 FAC-33 `9199bc9` 交付）；渠道提问 `amg_ask` 与渠道 App 的 Ask 能力已交付（FAC-42 `9beccf2`），Mac 回答界面仍未实现；Vercel、Sentry 与飞书的真实平台链路仍未验证；Webhook 来源继续标为未验证。

## 全局文档导航

| 文档 | 维护内容 |
| --- | --- |
| [产品定义](docs/Product.md) | 用户、场景、首版范围、分发和接入方式 |
| [Roadmap](docs/Roadmap.md) | 推进顺序、各阶段产出与验收依据 |
| [整体架构](docs/Architecture.md) | 组件职责、部署边界与已落地选型 |
| [接口语义](docs/interfaces.md) | 统一订阅（`in-session` / `new-session`）与会话接入、按订阅快照启动新会话、红点与通知、Agent 工具和平台接入的已确认行为 |
| [数据模型](docs/data-model.md) | 应用、Event、Agent 设定、统一订阅与稳定身份、Session 及启动关联的约束与生命周期 |
| [运维 Skill](https://github.com/Arcadia822/amg/blob/main/.agents/skills/amg-ops/SKILL.md) | 只读 health/hello/status/doctor 探针、doctor 失败项排障、整组冷备与手动恢复、local/hub 网络边界 |
| [后续迭代规划](docs/research/2026-10-25-app-roadmap.md) | M5 至 M10 的规划范围、依赖与验收目标；当前里程碑状态见「2026-10-27 里程碑收口」 |
| [App ctx 与 Plugin SDK 契约](docs/development/app-context-contract.md) | App scope、能力分期与双向 Plugin SDK 实施设计；FAC-20 `9fde702`、FAC-21 `1943ec3` 已合入 |
| [Task 契约](docs/development/task-contract.md) | 派活、状态、回执恢复与 Codex 新会话验收；推荐行为 T1–T7 已确认，FAC-33 `9199bc9` 已交付 |
| [App 存储契约](docs/development/app-storage-contract.md) | Core 存储抽象、ctx state 读写与原子快照后端；FAC-56 `77916e1` 已合入 |
| [诊断与状态](docs/development/doctor.md) | `amg doctor` 与 `amg status` 的检查项、状态词、代码表、JSON 契约与只读边界 |
| [OMP/Pi 扩展](extensions/README.md) | 会话接入与通知行为、环境变量，以及启动前设置 `AMG_DEBUG_LOG_FILE` 启用本地 JSONL 调试日志（默认关闭） |
| [界面原型](https://github.com/Arcadia822/amg/blob/main/docs/prototype/app.html) | 订阅 Pad、来源与接入引导的交互演示，可在浏览器直接打开 |
| [安装收尾演示](docs/development/install-roundtrip-demo.md) | `amg demo run/status/cleanup`：安装后由独立后台程序向当前真实会话的 Inbox 投递 nonce，会话读取并回复后后台核对同一 nonce；机器 JSON 状态、清理边界与真实宿主回执 |

## 已确认的核心决定

- Mac App 与服务器单节点部署使用同一种成熟 Broker，共享管理界面和 API。
- Broker 保留唯一原事件；AMG 维护连接器、订阅匹配、渐进读取与 Runtime 请求。Harness 扩展负责登记和实时概要输入，外部 Runtime 负责创建、托管及会话交互；网关没有直接 runner 兜底。
- 核心能力是持久订阅与跨 Session 接续、未预知外部事件响应及事件渐进式披露；为无 Monitor 的 Harness 补齐会话内监听能力是补充。首版覆盖 GitHub、Linear、临时 Agent 回报，OMP 是首个专用适配器对象。
- 订阅者界面统一，订阅在 Pad 内统一以只读列表展示（应用范围、事件类型、红点或通知），复用会话订阅原有的规则列表逻辑；**Agent 设定**入口（仅 `runtime`、`harness`、`workspace`、`args`，展示名称沿用订阅者标题）只在 Agent 级订阅者显示，Session 级订阅者不显示。内部按 `mode` 区分两类生命周期：`new-session` 订阅归属稳定订阅身份（`owner_id`，不是会话行），生命周期独立于创建它的单次 Session，匹配每个新事件时按订阅创建时的启动快照启动一次新 Session，`enable-notify` 只决定是否为该触发事件建立通知、不决定是否启动；`in-session` 订阅归属创建它的会话，会话结束后失效，默认作为静默事件只计红点、不唤醒 Agent，通知为可选开启。
- 事件采用渐进式披露：保存事件与生成概要本身不调用也不触发模型；只有订阅开启通知或 `new-session` 订阅匹配事件时才唤醒或启动 Agent，且通知与新 Session 初始输入都只携带模板生成的事件概要与事件标识（新 Session 另带处理指令），完整原始事件由 Agent 按需调用 `amg_open` 读取并标为已看。
- Agent 运行与业务操作归 Harness、Agent 和 Runtime 负责。AMG 对每个新匹配事件向订阅快照的 Runtime 创建一次请求，不恢复 ended Session，也不自动重发未知创建。取消只控制未来事件；明确失败与结果未知均保留原事件和可见记录。
- 管理界面固定为**订阅、来源、接入引导**三页。所有订阅者共用同一套 Pad 查看应用桌面、事件详情与订阅，订阅以只读列表展示；仅 Agent 级订阅者的 Pad 另设“Agent 设定”（`runtime`、`harness`、`workspace`、`args`），Session 级订阅者不显示该入口。订阅由 Agent 用 `amg_subscribe` 创建，持久配置由 JSON 配置文件（`examples/amg.json`：`agents[]` / `subscriptions[]` / `plugins[]`，`amg serve --config`）与 CLI（`amg agent set`、`amg subscription put/delete`）维护，界面不新增编辑面板、触发记录面板或模拟按钮 UI；订阅、红点和通知保持只读，人查看 Pad 或事件详情不改变 Agent 的已看状态。
- Webhook、Agent 消息与 Inbox 是内置应用。Inbox 的名称、稳定地址、token 与关闭状态由 App 维护，Core 使用通用 App 资源、权限和历史能力；GitHub、Linear 等插件继续声明解析规则、订阅字段和概要模板。定时能力在首版范围外，该范围已随 M10 变更：Timer App（FAC-51）与 Task 派活回执（FAC-33）已交付，见 [M5 至 M10 交付状态](docs/Roadmap.md#m5-至-m10-的规划与交付状态2026-10-27)。
- 来源页展示内置应用、插件目录和已安装插件；插件安装与账户连接属于接入配置，不能借此修改运行会话的订阅或事件状态。首版不做记事本，也不建设插件市场。多沙盒会话集中向人提问（Ask User Question）由系统工具 `amg_ask` 与渠道 App 的提问能力实现：答案以渠道 App 自己的事件回传，提问会话结束后只保存事件不新建会话；Mac 回答界面仍未实现，也未新增独立 Ask App 或 `amg_send` 之外的工具入参。
- MVP 里程碑为 M0 需求访谈、M1 核心 CLI/MCP 链路、M2 管理界面与 Mac App、M3 主流 Agent 适配、M4 整体插件体系设计与扩展验证；专业平台事件目录、订阅字段与规则模板用于帮助 Agent 更快编写可靠 monitor，提速与稳定性收益需实测。详见 [Roadmap](docs/Roadmap.md)。

## 维护约定

根目录 README 是项目维护入口，详细文档位于 `docs/`，全局 Taco 位于 `docs/Project_AMG.taco.html`，用于离线浏览、编辑和评论。更新内容时先改源文件，再刷新同一个 Taco，保留文档身份、已有评论与 Checkpoint 状态；Taco 只是派生渲染，源文件始终是权威。

确认项、候选方案和待验证假设分别标明状态。只有取得明确决策后，才将候选方案写成正式选型。字段与接口的权威来源是**实现本身**：Go 类型（`pkg/model`）与插件声明的 JSON Schema Draft 2020-12（编译为 SchemaGraph 后用于校验）；文档、Taco 与任何 OpenAPI 均为派生渲染，不并行维护第二份字段定义，也不为此新建 `schemas/`、`contracts/` 副本目录。

## 内容依据

原项目提案的产品场景、接入要求、职责边界和立项依据已分别并入产品定义、架构、接口、数据模型与 Roadmap，旧提案不再单独维护。前期 `产品定义与市场验证.md` 是历史研究依据，原有资料保留在 `workspace/projects/agent-message-gateway`。通用 Webhook、统一订阅 Pad、Agent 设定（`runtime` / `harness` / `workspace` / `args`，仅 Agent 级订阅者显示）与统一订阅触发新 Session 的决定已纳入当前文档；订阅在 Pad 内只读展示，实际配置走 JSON 文件与 CLI。当前方案明确区分“按 `new-session` 订阅与稳定身份为新事件创建新 Session”与“已结束的旧 Session”：匹配新事件时启动全新 Session，`in-session` 订阅的通知只在原会话仍存在时注入或返回，不恢复已结束的旧 Session，也不引入通用调度或自动重投框架。
