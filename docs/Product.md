---
title: 产品定义
---
# 产品定义

## 外部事件让 Agent 开始或继续工作

需求来自项目发起者反复遇到的工作流：外部平台、线上系统、协作者或另一个助手随时可能产生未预知的事件，或者本地 Agent 发起任务后结果稍后出现在 GitHub、Linear、远端沙盒里，原本都需要人先查看结果，再手动开新会话或把信息转交给等待中的 Agent；同时，若把外部原始大载荷直接塞进会话或每条事件都打断 Agent，又会迅速消耗上下文。因此，AMG 的核心是**持久订阅与跨 Session 接续**、**未预知外部事件响应**，以及**事件渐进式披露（含 Event 概要与静默 Event）**；为缺少原生 Monitor 能力的 Harness 补齐会话内监听能力是补充。

**Agent 设定**（执行目标 `runtime` 与 `harness`、`workspace`、`args`）只显示在 Agent 级订阅者的 Pad，Session 级订阅者不显示该入口；两类订阅者的**订阅**（应用/字段条件、处理指令）在 Pad 内统一以只读列表展示（应用范围、事件类型、红点或通知），复用会话订阅原有的规则列表逻辑；订阅由 Agent 用 `amg_subscribe` 创建，持久配置写入 JSON 配置文件与 CLI。没有运行中的会话时，匹配事件到达即由关联的 **Runtime 插件**按**订阅创建时的启动快照**（`runtime`、`harness`、`workspace`、`instruction`）创建新 Session，网关自身绝不直接启动或运行 Harness；AMG 记录触发关联，初始输入只传入“事件概要 + 事件标识 + 处理指令”，Agent 启动后再按需调用 `amg_open` 读取完整事件；`enable-notify` 只决定是否为触发事件建立通知，不决定是否启动。运行中的 `in-session` 订阅收到事件时，默认走**静默 Event** 路径，只累积应用红点、不唤醒 Agent，事件完整保留不丢失；开启通知后也只投递模板概要与事件标识（尽力交付，断线不补投通知，在线忙碌但已接受的 follow-up 在宿主排队）。修改 Agent 设定只更新该订阅者之后新建 Session 的默认执行参数，不改变已创建订阅的启动快照、已运行 Session 的启动事实，也不迁移事件状态。这些问题已在发起者的工作流中出现，但其他用户的发生频率，以及网关是否比脚本或 Harness 内置功能省事，仍需验证。

AMG 保持 Harness 中立，负责接收事件、按 `new-session` 订阅快照向指定的 Runtime 交付会话创建请求、执行事件渐进式披露、维护会话收件状态和接入 Harness 的交付路径。GitHub、Slack 等应用的查询与操作继续通过各自的 MCP 或 Agent 已有工具完成。手机的桌面、红点与通知中心用于表达渐进式消息交互，首版不建设完整的手机应用运行环境。

## 专业平台事件与 monitor 编写效率

除消息交付外，AMG 还有一项补充价值：**为专业平台提供事件解析与可发现、可校验的订阅规则表达，让 Agent 更快写出可靠的 monitor**。Agent 无需每次重新研究平台 Webhook 的嵌套结构、事件类别与字段含义，而是读取插件提供的事件目录、字段类型、对象关联说明和规则示例，填写目标仓库、PR、提交或 Issue 等参数，再建立监听。该价值同样适用于已有原生 Monitor 的 Harness。

例如“监听某个 PR 当前提交的 CI 失败”：GitHub 插件需说明 CI 事件的状态与结论字段、PR 和提交之间的关联，以及哪些字段可用于严格过滤；Agent 据此生成精确订阅并校验，收到后仍须核对提交是否适用。Linear 插件则提供 Issue 关联与评论事件的对应表达。字段缺失时不猜值，规则示例沿用 `eq` / `in`、严格类型、缺失不匹配的现有语义，不保证每个平台都存在同一组字段。

事件解析、字段定义、规则模板、概要与去重/合并规则由同一插件维护，工具发现结果和开发说明引用同一份声明，减少口头说明与实际解析不一致。M1 用 GitHub、Linear 验证最小声明，M4 设计完整的发现、模板参数和规则校验能力。

这是**提速与稳定性的待验证收益**。用相同任务比较 Agent 直接查平台文档手写监听与使用插件声明生成监听，记录首次成功用时、字段或类型错误、修正次数，以及目标与非目标事件的实际匹配结果。支持少数平台、模板覆盖不足或平台结构变化都会限制收益；不能仅凭提供了模板就宣称更快、更可靠。

## 用户与场景

当前调研的目标是找到并联系上有真实消息交接痛点的用户群，建立可继续交流的关系。筛选依据是近期具体经历：需要在多个 AI 会话间传话、反复检查外部结果并催 Agent 继续，或人工转交监听消息和线上告警，且现有办法仍有不足。开发者与用 AI 做内容、接单、运营或销售的 OPC（一人公司）均可参与，不要求同时使用多个 Harness。只对 AI 或产品概念感兴趣不能作为痛点证据；访谈用来了解工作流程，试用意愿另行记录。产品也面向互信团队，首版一个部署共享事件空间。

| 场景 | 预期行为 | 首版边界 |
| --- | --- | --- |
| 未预知外部事件触发新 Session（核心） | 突发告警、业务反馈、新 Issue/Review 或转交请求匹配显式的 `new-session` 订阅，按订阅创建时的启动快照（`runtime` / `harness` / `workspace` / `instruction`）由 Runtime 插件创建新 Session，网关不直接派生进程，初始输入仅含事件概要、标识与处理指令，按需 `amg_open` 读详情 | 首版核心路径；网关 Core 不依赖具体 Runtime，Herdr 与 Tern 均为独立可选插件，Tern Provider 正按同一通用协议实施 |
| 事件渐进式披露：Event 概要与静默 Event（核心） | 静默订阅只累积红点不唤醒会话且事件不丢失；通知与新会话初始输入只送模板概要+事件标识（非模型摘要）；Agent 按 `amg_apps` 计数 → `amg_app` 概要 → `amg_open` 分页详情逐级读取 | 首版核心机制，贯穿所有内置与插件应用 |
| GitHub CI、Review 与 Linear 反馈 | 既可由 `new-session` 订阅按创建时快照启动新 Session 接续处理，也可匹配已有会话的 `in-session` 订阅（通知唤醒或静默红点）交给 Agent | 首版接入对象 |
| 临时沙盒 Agent 回报 | 执行方显式发布完成或失败结果、摘要和产物链接，供 `new-session` 订阅拉起新 Session 接手或由已有会话的 `in-session` 订阅处理 | 首版场景，退出与任务完成分别表达 |
| 多沙盒会话集中向人提问（Ask User Question） | 多个沙盒或后台 Session 经 Mac App 或 IM 统一向人发起提问（含持久问题标识与原提问 Session 关联，按概要→选项/详情渐进披露），人回答后返回原 Session 由 Harness 适配器继续执行 | 目标场景；Mac App 回答入口与 IM 双向适配待设计验证，原 Session 结束/不可达时不伪报成功且不自动替换新 Session，本轮原型尚未覆盖 |
| 持久与临时讨论群及 Session 通信 | 平台层提供域无关的持久讨论群（`persistent`）与临时讨论群（`temporary`），成员可用任意合法 `@handle` 绑定 `owner_id` 或 `session_id` 加入，不限角色或 Agent 类型 | 持久群支持 `@handle`/`@all` 离线 Mail Hold 恢复补投；临时群面向运行期实时协同（支持 `all_members_ended`、`any_member_offline` 与 `manual` 关闭策略及可选 TTL），离线/无租约不进入持久 Mail Hold、不结束成员 Session，关闭后消息保留为只读历史；一次 Orchestrate 内的两方父子通信继续使用 Task 作用域消息 |
| 长期 Agent 收件箱 | 长期 Agent 身份（例如绑定特定 OpenClaw agent 配置与 repo）持有一个稳定 Inbox；创建后须提醒创建者把 Inbox identity 凭据保存进该 Agent 的私有配置，供后续 Session 复用 | 用于跨 Session 的长期接收与补读，不用于临时 Session 对话；命名 Inbox/token、精确 profile tuple 绑定与创建结果里的凭据保存提示（`save`、`credential_saved=false`）随 FAC-52 trial 实施；与 OpenClaw config/repo 的自动生命周期绑定和代写原生配置仍未实现，AMG 不写 Harness 原生配置 |
| 个人助手转交任务 | 助手发布请求，匹配 `new-session` 订阅按创建时快照启动新 Session（或进入已有本地会话）处理并回报 | 目标场景，专用连接器需验证后决定 |
| 持续监听与线上告警响应（含无 Monitor Harness 补齐） | `new-session` 订阅常驻监听并在事件到达时按创建时快照启动新 Session；无原生 Monitor 的 Harness 也可在现有会话中设定 `in-session` 订阅条件并等待，读取详情后定位修复 | `new-session` 订阅触发新 Session 为主，会话内监听为无 Monitor Harness 的补充能力；监测与告警产生归来源系统或插件，首版不新增监控引擎或定时调度 |
| X 动态、互动与热点跟进 | `new-session` 订阅或现有 `in-session` 订阅目标动态，事件到达后创建新 Session 或在当前会话分析跟进 | 纳入需求验证；X 专用插件的接口与接入成本待验证，不新增首版平台承诺 |
| OPC 客户与业务反馈 | 客户回复、询盘、订单或内容反馈到达后，触发新 Session 或提醒已有会话开始/继续业务处理 | 纳入需求验证；通过可用事件源接入，业务操作由对应 MCP 或已有工具完成 |
| 本地 Agent 离线恢复与启动失败可见 | Harness 恢复后，已有会话显式补读并核对结果是否过时；`new-session` 订阅创建新 Session 失败时保留原始事件与失败记录供排查 | 已进入 AMG 且仍在保存期内的事件可补读；Runtime 不可用或创建失败不伪报成功 |

IM Agent 可通过对应 Harness 适配器接入。Grokbot、Muse 是场景参照，尚无已实现集成。


### Session 即时通信、Orchestrate 与长期 Inbox

临时会话消息、Task 派活与持久收件是三种不同的投递语义，不能共用 Inbox 默认地址。

**Task 作用域消息（FAC-52 trial，实施中）：** OMP 父会话通过同名 `task` 工具把**一个**任务派给远端或跨 Harness 的稳定 Agent profile；`agent = "amg:<owner_id>"` 选择远端目标。Task 接受后，父会话与被接受的子会话可在 Task 处于 `accepted` 期间通过 `amg_task_message` 或 OMP `write agent://@amg/<task_id>` 互发消息；消息只走显式的两参与者受众，离线、断线、租约过期、满缓冲、错误 Task 或非参与者一律返回错误且不落 Event。Task 进入终态即关闭消息路由；取消是协作式的，只发送一次不重放的取消帧，不声称强杀远端进程。远端子 Agent 不是 OMP 原生 Agent Hub 子节点，`wait` 不能枚举或停止它。该 trial 仍待统一验证，验证前不宣称已交付。

**持久讨论群与临时讨论群（已交付）：** AMG 作为通用聊天平台直接提供 `persistent`（持久群）与 `temporary`（临时群）两类域无关群组原语，不硬编码上层角色或成员准入限制，支持自由 `@handle` / `@all`、Markdown 遮罩门铃、自定义 `max_hops`、临时群生命周期策略（`all_members_ended` / `any_member_offline` / `manual` + 可选 TTL）与只读关闭历史，暴露于 `amg_group_*` 工具与 `/api/v1/groups*`。

**长期 Inbox（FAC-52 trial，实施中）：** Inbox 只服务绑定长期 Agent 配置与 repo 的稳定接收身份。命名 Inbox 绑定精确的 `(owner_id, harness, canonical workspace)` 私有 tuple；读取与订阅要求该 tuple 与 bearer token；人类管理面（凭据查看与关闭）沿用受信网络的既有管理授权，不要求 Agent token 或 Session 头。`legacy_unbound` 仅保留 token-only 的既有历史读取，第一次携带完整 profile 的有效订阅原子绑定；读取本身永不绑定。发布到命名 Inbox 是单向投递，不授予读取权限，`reply_to` 为空。`session.<id>` 与 `agent.<owner>` 默认地址已停用：旧规则与历史转为只读 grant，不再产生新订阅、红点、通知或发布权。创建 Inbox 会提示把 Inbox ID 与 token 存入该长期配置的私有凭据存储（`AMG_TOKEN_FILE`），AMG 不写原生 OpenClaw 配置，也不把凭据塞进普通消息或临时 Session 启动参数。

访谈工具举例同时覆盖 [WorkBuddy](https://www.workbuddy.ai/docs/zh/workbuddy/Overview)、[豆包工作](https://www.doubao.com/work/docs)、Claude Code、Codex 和 Cursor，既包含办公与业务 Agent，也包含开发 Agent。WorkBuddy 与豆包工作的接入能力需单独核实，此处列举不表示 AMG 已有对应插件。


### 命名 Inbox 与 Agent 发现（2026-10-15 已批准实施，集成中）
状态：2026-10-16 本轮实现已完成并通过验收。`make check`（构建、vet 与全部 Go 包）与 `make mac`（打包与 ad-hoc 签名）退出 0；完整 smoke 报告 `ok=true`、89 pass / 0 fail / 0 skip（MCP 未回传外层退出码，结论以最终报告与终端汇总为准）；专用 Inbox transport 40/40；本机 D、`host-c1` V6 与 `box-c1` V8 三处原生 Runtime 旅程通过自主首轮、返回入口交互、去重与取消。证据见 [smoke](development/smoke.md) 与 `.amg/logs/verify-amg/inbox-runtime-1792062490154/`。

Agent 可以通过 AMG 申请命名 Inbox。Inbox 是内置应用（`inbox`），其实例属于 App 维护的资源（`AppResource`），Core 不向内部数据模型引入 Inbox 绑定表。申请方可以自行公布 Inbox，其他 Agent 与独立程序也能通过 `amg_catalog` 直接发现已有的公开资源元数据（ID、名称、channel 目标与投递说明），资源发现结果绝不包含私有 token。

创建与鉴权契约严格遵循最小权限与职责分离：
1. **专属创建工具**：仅提供 `amg_inbox_create` 工具，入参仅需展示名 `name`，直接返回资源元数据及用于接收订阅的密码学随机 Bearer token；创建过程无需审批或 token 交换。网关不提供专用 Inbox 发送或接收工具，发送复用 `amg_send`（五入参 `format`, `target`, `title`, `content`, `data`，`target` 解析直达 Inbox），独立程序也可通过现有事件发布接口直投。
2. **私有凭据与接收订阅**：创建者在创建时获得 token，其他接收者必须通过外部私有渠道取得，网关与普通工具绝不提供 token 的反查、提取或补发；人在管理界面查看 token 通过受信任网络边界下的管理面（`GET /api/v1/apps/{app}/resources/{id}/credential`，无全局管理密钥门禁）执行，该查看行为绝不成为 Agent 自动化操作的前置条件。所有接收者统一在每次 `amg_subscribe`（`in-session` 模式，用 `channel: "inbox.<id>"` 或 `data.inbox_id eq` 指明实例）请求中携带 Bearer token，服务端按每次请求凭据动态验证，不得将凭据缓存为持久 Session 身份权限。**FAC-52 trial 增补**：已绑定 profile 的命名 Inbox 还要求 caller 的精确 `(owner_id, harness, canonical workspace)` tuple 与绑定时一致；`legacy_unbound` 只保留 token-only 的历史读取，读取永不绑定，第一次携带完整 profile 的有效订阅才原子绑定。
3. **历史补取与已读独立**：已保存消息与投递地址独立于接收 Session。新 Session 携带有效 token 重新订阅后，不扫描回放历史红点，也不重复生成旧 notification，而是通过 `amg_app`（显式指定 `scope: "retained"`）主动补取保留期内升序排列的历史事件；超出保留期返回明确的历史缺口（`ErrHistoryGap`）。清红点统一置 `seen=true`（标已读），不再维护独立 `badge_cleared`；清通知与已读独立；打开或清除红点绝不代表业务已完成。
### GitHub、Linear 的事件进入本地 Agent

外部平台事件进入本地 Agent 分两条路径：

- **`new-session` 订阅按创建时快照启动新 Session**：Agent 级订阅者的 Pad 显示 Agent 设定（执行目标 `runtime` 与 `harness`、`workspace`、`args`），统一订阅（如特定仓库 CI 失败、PR Review 请求或 Linear Issue 更新）以只读列表展示；Session 级订阅者不显示 Agent 设定。订阅由 Agent 工具创建，持久配置经 JSON 文件与 CLI 维护，本轮不提供编辑面板或模拟按钮。当没有正在运行的会话时，匹配事件到达即由关联的 Runtime 插件按订阅创建时的快照（`runtime`、`harness`、`workspace`、`instruction`）创建新 Session，初始输入包含事件概要、事件标识与处理指令；新会话中的 Agent 调用 `amg_open` 读取完整事件详情。修改 Agent 设定不影响已创建订阅的启动快照、已运行 Session 的启动事实与事件状态。若 Runtime 不可用或创建失败，AMG 保留原始事件与失败记录，不伪报成功。
- **运行中的会话继续等待**：本地 Agent 提交代码后，当前会话也可通过 `amg_subscribe`（`mode: in-session`）订阅指定 PR 的 CI 和 Review 结果并开启通知，或订阅关联 Linear Issue 的评论只看红点。事件匹配该 `in-session` 订阅后进入该会话：开启通知后尝试通过 Harness 适配器或等待中的 `amg_wait` 提醒 Agent，其余在下次查看时以红点出现。会话结束后该 `in-session` 订阅失效，不再恢复已结束的旧会话。

CI 失败时，Agent 获得结果及对应提交信息，读取日志并决定后续行动。Linear 随后出现需求澄清，Agent 可结合任务上下文继续处理。用户连接账户、选择接入范围并按需查看统一订阅列表（持久配置经 JSON 文件与 CLI 维护），不必为每次会话内临时任务手动改配置。早期验证需记录用户是否经常手动查 CI 或评论，再人工开新会话或回到会话提醒 Agent 继续。

### 持续监听与线上告警响应

持续监听包含 `new-session` 订阅常驻监听与已有会话内监听两个层次：

- **`new-session` 订阅常驻监听（核心路径）**：Agent 级订阅者的 Pad 提供“Agent 设定”（执行目标 `runtime` 与 `harness`、`workspace`、`args`），统一订阅（应用、字段条件、`enable-notify`、启停）在 Pad 内以只读列表展示，复用会话订阅原有的规则列表逻辑；订阅由 Agent 工具创建，持久配置经 JSON 文件与 CLI 维护。订阅启用期间独立于任何单次 Session 持续生效；每当新的线上告警、重点账号互动或业务反馈到达并匹配订阅时，默认每个新匹配事件触发一次新 Session（由绑定的 Runtime 承载，`enable-notify` 只决定是否为该触发事件建立通知），同一事件重送不重复触发同一订阅。停用或取消仅阻止未来事件触发，不影响已创建的 Session。
- **已有会话内监听（为无原生 Monitor 的 Harness 补齐能力）**：Agent 在当前会话中设定监听范围与字段条件，通过 `amg_subscribe`（`mode: in-session`）注册 `in-session` 订阅并开启通知，再由 Harness 适配器注入提醒或用 `amg_wait` 等待事件。收到一次事件、打开详情或一次等待返回，都不自动结束订阅；Agent 可以继续监听或显式退订，会话结束后该订阅失效，不恢复已结束的会话。

线上告警到达 AMG 后，新启动的 Session（通过初始输入）或等待中的已有 Session（通过通知/`amg_wait`）先获得事件概要与事件标识，再通过 `amg_open` 查看完整详情，使用日志、代码和来源系统工具定位 bug 或故障、实施修复并验证结果。AMG 负责事件匹配、按订阅创建时的快照交付 Runtime 拉起新会话及将事件送进会话，修复权限、执行和验证由 Harness 与 Agent 管理，消息交付或会话启动不代表故障已经修复。

监听任务描述目标和条件，来源系统或插件负责监测并产生事件，AMG 负责匹配与触发/投递。这个场景复用统一订阅与 Webhook 机制，首版不新增指标采集、探针、定时巡检或通用任务调度器。X 和 OPC 的具体接入根据真实访谈与可用接口验证后决定。


### 临时沙盒 Agent 回报给本地或 IM Agent

本地 Agent 将审查、研究或执行任务交给临时沙盒 Agent，并提供回报频道。执行方在任务完成或失败时，通过内置的 Agent 消息应用显式发布结果、摘要和产物链接。本地与 IM Agent 的会话可分别订阅该频道，各自处理同一份结果。

结果发布后，沙盒可退出，保存期内后续执行者仍可查询。大型产物留在适合的存储中。临时 Agent 回报属于首版，IM 接入依赖相应 Harness 或适配器，首版不承诺内置完整双向连接。进程退出、一次回复结束与任务完成分别表达，避免将未完成工作当成最终结果。

### 多沙盒会话集中向人提问（Ask User Question）

当多个沙盒或后台 Session 并行执行时，单个会话可能需要向人确认关键决策或补充参数。在这一目标能力中，**人作为接收者**，Question 是需要人回答的结构化 Event：由 AMG 汇总各会话提问，经 Mac App 或 IM 统一呈现，具备持久问题标识并关联原提问 Session，按“问题概要 → 选项与详情”渐进披露；人提交回答后，回答直接返回原提问 Session（不走持久订阅启动新 Session 规则），由对应 Harness 适配器继续当前会话执行。

问题的概念状态（未回答、已回答、返回失败）待实施设计确定：若原提问 Session 在回答返回前已结束或不可达，记录返回失败，不伪报成功，也不自动替换为创建新 Session。该能力不同于普通单向 Event 通知，Mac App 集中回答入口与 IM 双向适配属于待设计、待验证项，不扩大首版既有平台连接器承诺（GitHub、Linear、OMP），本轮原型未覆盖集中问答。

### 个人助手向本地 Agent 转交任务

用户在手机或个人助手中提出请求，助手将任务作为事件发布，并附上来源、关联信息和回报位置。若本地没有正在运行的接收会话，事件匹配 `new-session` 订阅后，由关联的 **Runtime 插件**按订阅创建时快照创建新 Session 接手处理；若有正在监听的本地会话，也可直接进入该会话。本地 Agent 利用工作区与开发工具处理，再发布结果，由助手读取并反馈给用户。

比如检查项目问题时，个人助手记录请求和补充已有背景，本地 Agent 检查代码并形成报告。每个 Agent 的行动权限由自己的 Harness 管理。Grokbot、Muse 只是场景参照，需验证事件接口、接入成本和用户采用意愿后，再决定专用连接器。

### 离线恢复后的过时事件

本地 Agent 离线期间，旧提交的 CI 失败，随后新提交的 CI 通过。AMG 保存两个事件。两条通知的合并键相同，新通知替换旧通知；两条事件都留在 GitHub 应用里，都计入红点。Agent 回到会话后先看到最新结果，打开详情时核对对应提交、任务关联和发生时间，再决定执行、跳过或重新查询来源系统。只依据旧失败结果行动，可能修改已经解决的问题。

网关保存事件并维护红点与通知，Harness 负责恢复会话，Agent 判断适用性。过时事件可继续作为历史查询，到期事件无法通过恢复会话找回。早期试用要检验这个流程是否引发错误动作。

## Agent 看到的交互：事件渐进式披露

AMG 通过事件渐进式披露控制进入 Agent 上下文的信息量与唤醒时机，详见[接口语义](interfaces.md#红点与通知)。保存事件与生成概要本身均不调用模型，只有订阅开启通知或 `new-session` 订阅匹配事件时才触发模型。

- **三级按需披露**：Agent 先通过 `amg_apps` 查看各应用的未看计数，再通过 `amg_app` 或 `amg_notifications` 查看应用模板生成的“标题加正文”概要（超长由 AMG 截断），仅在需要时调用 `amg_open` 获取字段与分页的原始事件详情。
- **静默 Event（会话默认红点路径）**：`in-session` 订阅默认不开启通知，匹配事件只计入应用未看红点，不唤醒 Agent，也不会因未通知而丢失；Agent 在合适时机主动查看并通过 `amg_open` 打开详情或调用 `amg_clear(target: "badges")` 清除红点后标为已读，不再维护独立 `badge_cleared` 模型状态。
- **通知（可选唤醒路径）**：订阅开启通知后，事件到达时进入通知列表，同时由扩展注入当前会话；无扩展的 CLI/MCP 形态下则由一次 `amg_wait` 直接返回。通知采用尽力实时交付，只携带模板概要与事件标识，断线期间错过的通知不补投，重连不自动回放。注入类别由 Harness 按发送时的会话状态决定：OMP 空闲会话用裸 `triggerTurn` 起轮（用户中断后宿主压制自动续跑，此时 `aside` 只排队不唤醒），忙碌会话用 `aside`，前台工具继续运行，消息在下一 step 边界注入并结束正在阻塞的 `wait`；Pi 0.84.1 只能用 `followUp` 排队到本轮 yield。清除通知不影响红点、已看与原始事件。
- **新 Session 初始输入（`new-session` 订阅触发路径）**：订阅显式配置为 `new-session` 时，由指定 Runtime 插件按创建时快照（`runtime`、`harness`、`workspace`、`instruction`）创建新 Session，网关不直接派生进程；初始输入只携带**事件概要、事件标识与处理指令**。关联事件在新会话中仍为未看状态，调用 `amg_open` 读取完整内容或清红点后才标为已看。

2026-10-13，项目发起者授权统一订阅交互与三字段 Agent 设定（仅 Agent 级订阅者显示）；2026-10-14 进一步授权统一订阅协议；2026-10-15 用户批准 Inbox 资源隔离与通用 Runtime 架构实施方案（当时以 Herdr 作为首个临时适配执行目标）。该方案已于 2026-10-16 完成集成并通过验收：`make check` 与 `make mac` 退出 0，smoke 报告 `ok=true`、89 pass / 0 fail / 0 skip，专用 Inbox transport 40/40，当时三处原生 Runtime 旅程（本机、`host-c1`、`box-c1`）通过；证据见 [smoke](development/smoke.md)。该记录属于 Herdr 临时适配时期的历史结论，不代表 Tern 或后续新增 Runtime 已通过验收。通用 Runtime 架构的当前边界是两个独立可选 Runtime 提供方：`examples/plugins/herdr_runtime/` 与新增的 `examples/plugins/tern_runtime/`，二者互不依赖，Core 无具体 Runtime 依赖；Tern 提供方正按已批准通用协议实施，其真实验收证据待主协调器在完成的 E2E 运行后补齐，未验收前不宣称通过。

## 分发与管理

Mac App 关闭窗口后留在菜单栏运行，明确退出时停止本地网关及其管理的 Broker。服务器首版支持单节点自部署，通过浏览器管理，与 Mac 版本共享界面和接口。首版不承诺高可用。

App 自带 CLI，CLI 也可独立安装，默认连接本机并支持指定服务器地址。网关提供 Remote MCP、API 和配套 Skill。用户安装 Mac App，在管理界面连接 GitHub、Linear 账户并选择范围，在 Agent 级订阅者的 Pad 中查看 Agent 设定并按只读列表查看统一订阅（持久配置经 JSON 文件与 CLI 维护）。Harness 装有关联的 **Runtime 插件**时，由 Runtime 按订阅创建时的快照创建新 Session，Harness 侧扩展只负责整个实例内的会话自动登记与通知注入；没有插件时，单个会话通过 MCP 或 CLI 接入，由 Agent 主动查看或用 `amg_wait` 等待。OMP 是首个专用适配器对象，其他 Harness 提供通用接入说明。

管理界面固定为**订阅、来源、接入引导**三个页面。**订阅**页左侧统一列出订阅者（界面不区分会话或 Agent 分栏），使用头像右上角的未看数角标，右侧统一通过 Pad 查看该订阅者订阅到的事件（应用桌面、红点、通知中心、应用内事件概要与详情）；Pad 内“订阅规则”以只读列表展示订阅（应用范围、事件类型、红点或通知），本轮不提供编辑面板、触发记录面板或模拟按钮；“订阅规则”左侧的“Agent 设定”仅对 Agent 级订阅者显示，包含执行目标 `runtime` 与 `harness`、`workspace`、`args` 四个字段（展示名称沿用订阅者标题，不设独立名称或就绪状态控件），Session 级订阅者不显示该入口。**来源**页展示内置应用、插件目录、已安装插件及其接入信息；**接入引导**说明统一订阅的两种模式（`in-session` / `new-session`）、适配器插件、MCP 与 CLI 的使用路径。详细行为统一维护在[接口语义](interfaces.md#管理界面)，可操作演示见[界面原型](https://github.com/Arcadia822/amg/blob/main/docs/prototype/app.html)。

人的管理权限与只读观察边界明确分离：**仅 Agent 级订阅者的 Pad 提供 Agent 设定（执行目标 `runtime` 与 `harness`、`workspace`、`args`）入口，Session 级订阅者不显示该入口；订阅对所有人都只读展示，订阅由 Agent 工具创建、持久配置经 JSON 文件与 CLI 维护**；**运行会话内的订阅、红点和通知只由 Agent 工具改变，对人保持只读**，人在 Pad 中查看订阅者或点开事件详情不会改变 Agent 的已看状态。修改 Agent 设定只是该订阅者的执行参数配置，不改动已创建订阅的启动快照、已运行 Session 的启动事实与事件状态。插件安装、账户连接和接入范围属于来源配置，具体配置接口待实施设计确定。界面不提供通用聊天或人工发布普通 Event 的入口；面向多沙盒会话的集中问答（Ask User Question）属于专门的目标能力，针对特定问题回传回答不等于一般自由聊天。

## 两种平台接入路径

三方应用由插件提供，可以通过账户连接接入，也可以识别 Webhook 入口的请求。账户连接路径通过 OAuth 接入 GitHub、Linear，并选择范围。授权交互参考 Magpie：本机接收 localhost 回调，远端允许用户填回浏览器重定向后的完整 URL。逐平台应用注册与回调限制尚需核实，这种交互不消除平台授权要求。

通用 Webhook 入口是内置应用，接受 Hookdeck 等第三方转发，无需先连接平台账户或创建逐平台事件源。请求交给已安装插件识别，首批为 GitHub、Linear；识别成功的归入对应应用，不再出现在 Webhook 应用里，识别失败的保留为原始请求。此路径暂不要求 secret，也不验证平台签名，来源标为未验证。事件里的 owner、触发者、installation 等按实际内容提取，缺失保持未知，不自动绑定授权账户或操作凭据。

转发保留原正文与关键请求头。Hookdeck 可替换，Mac 无公网入口时可借助第三方转发，OAuth 本地回调与 Webhook 公网入口分别配置。离线补读仅覆盖已进入 AMG 的事件，不承诺转发链路离线期间自动补收。

## 扩展边界

首版不建设成员级隔离、企业权限、插件市场、记事本或文件仓库。来源页的插件目录用于发现可接入的插件，不包含市场交易和分发体系。文件与大型产物仅携带引用。公开插件接口、开发文档与示例属于产品范围；插件定义解析规则、可订阅字段、通知模板、合并键与去重键，执行方式尚未确定。原型中的 Vercel 等插件和示例事件用于验证展示方式，首批接入承诺仍为 GitHub、Linear 与 OMP。

整体插件体系安排在 [M4](Roadmap.md#m4插件体系设计与扩展验证)：插件按能力提供 App、专业平台事件与订阅规则表达、下游行为、概要与 Harness 适配，不要求每个插件都有 App；新增行为须显式配置，不能因安装插件而改变静默订阅语义。记事本、定时事件源与集中问答原本用于检验扩展点覆盖度，不构成首版实现承诺；其中定时事件源已由 Timer App（FAC-51）落地，集中问答工具已移除，飞书交流使用会话线程；记事本仍未实现。

定时任务在首版范围外，该范围已随 M10 变更：Timer App（FAC-51）与 Task 派活回执（FAC-33）已交付，底座为 Core 持久调度器（FAC-31），见 [M5 至 M10 交付状态](Roadmap.md#m5-至-m10-的规划与交付状态2026-10-27)。IM 双向连接、个人助手专用连接器、熔断限流与轻量意图路由在首版之后按使用证据评估。Agent 群聊复用 Agent 消息应用的频道，不作为首轮验证的主要卖点，暂不建设独立成员名单或回复树。

相关：[Roadmap](Roadmap.md)、[整体架构](Architecture.md)、[接口语义](interfaces.md)。
