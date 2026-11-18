---
title: 数据模型与 Schema 边界
---
# 数据模型与 Schema 边界

统一订阅模型已由用户授权（2026-10-14）：信封字段、Agent 设定、订阅与会话状态都有对应 Go 类型（`internal/model/model.go`），订阅只有一个公开形状（`mode` 为 `in-session` 或 `new-session`），旧的独立持久规则 Wire 类型不再对外暴露；应用声明的 JSON Schema（Draft 2020-12，`internal/plugin/schema.go`）编译为 SchemaGraph 后用于字段与订阅校验；状态存储为 SQLite（`internal/core/db.go`），事件正文只存于内嵌 JetStream。本节属性既是产品语义，也是目标实现字段；统一订阅协议的端到端证据已于 2026-10-16 补齐并通过验收（见 [smoke](development/smoke.md)），字段名以代码为准。

## 核心对象

| 对象 | 定义 | 已确认约束 |
| --- | --- | --- |
| 应用 | 事件的归属，分内置应用和三方应用 | 三方应用由插件定义解析规则、可订阅字段、通知模板、合并键与去重键 |
| Event | 带业务内容的 JSON 事件信封，归属且只归属一个应用 | `data` 可含结构化内容或文本，大型产物携带链接引用；全局每条事件唯一存储，不因多会话接收或触发新 Session 而复制 |
| Agent 设定 | Agent 执行设定对象，由人在该订阅者 Pad 中配置 | 仅 Agent 级订阅者的 Pad 提供该入口，Session 级订阅者不显示；仅包含执行目标 `runtime` 与 `harness`、`workspace`、`args` 共四个字段；展示名称沿用订阅者标题，无独立名称或就绪状态字段；只在订阅创建时提供默认值，匹配时读取的是订阅快照而不是实时设置，因此修改不改变已创建订阅的启动配置，也不迁移会话事件状态 |
| 订阅（Subscription，统一模型） | 由 Agent 用 `amg_subscribe` 创建的接收配置，`mode` 为 `in-session`（默认）或 `new-session` | 字段为 `id`、`mode`、`owner_id`、`created_by_session_id`、`app`、`filters`、`enable-notify`、`once`、`deadline`、`new-session-setup`（仅 `new-session`）、`enabled`、`created_at`，既有的 `channel` / `behaviors`（仅 `in-session`），以及服务端持有的 `status`（`active` / `consumed` / `expired` / `cancelled`）、`expired_at`、`terminated_at`、`terminal_event_id`；`enable-notify` 只控制通知，不控制是否启动新会话；`once` 在首个匹配事件被选中后终止，`deadline` 到期即终止（事件只在到达时间早于截止时匹配），一次终止只有一个结果且不会因修改配置复活；`new-session` 归属稳定 `owner_id`（不是会话行），生命周期独立于创建它的会话；`in-session` 归属创建它的会话，会话结束时失效；非法组合（`new-session` 带 `channel`/`behaviors`、`in-session` 带 `new-session-setup`、setup 中给 `args`）被拒绝；两种模式共用同一记录形状、发现与取消入口，在管理界面以只读列表展示（含状态与截止/到期时间），持久配置经 JSON 配置文件与 CLI 写入 |
| 投递策略（delivery-policy） | 订阅修订上的可选投递保护 | 字段为 `window-seconds`（0 至 86400，0 表示不汇总；按字面量精确判定数学整数，`1.0`/`1e2` 归一，`1.0000000000000001`/`1e-9999` 拒绝）与 `dnd{start,end,tz}`（严格两位数字 `HH:MM`、显式非 `Local` 的 IANA 时区）；随修订冻结，只影响之后收到的事件；未知键、显式 `null`（策略对象或任一字段）、缺 `tz`、`start == end`、带符号时刻、宿主 `Local` 与未知时区在全部写入口被拒绝 |
| 投递窗口（delivery_batches） | 某订阅修订在一个汇总窗口内收集的事件集合及其唯一唤醒决策 | 以 `subscription_id`、`revision`、`window_key` 唯一；`window_key` 含服务端为每个订阅生命周期生成的世代（与客户端可回放的 `created_at` 无关）；生命周期以订阅 ID 为界，已终止的记录再次写入不换世代也不开新窗，续订须用新订阅 ID；窗口按 UTC epoch 对齐并固定翻滚；有序保存事件 ID、冻结策略、触发/通知引用与可见 `blocked_reason`；同一窗口至多一次 claim，业务事实与终态同事务提交，重启只恢复一次 |
| 事件触发记录（Trigger） | `new-session` 订阅匹配事件并向 Runtime 请求创建 Session 的记录 | 保存稳定 request ID、Runtime、事件和订阅引用、冻结启动配置、概要与指令、真实会话引用和入口；状态取值分别为 `pending`（索引恢复时保留触发意图、不执行交付）、`launching`、`started`、`failed` 与 `unknown`，交付尝试、创建回执与 Harness 已开始是不同事实；同一事件对同一订阅不重复创建 |
| 会话（Session） | Agent 在 Harness 中的一次工作上下文 | 人可直接启动；订阅触发的新会话由指定 Runtime 托管。Core 不运行 Harness；会话结束时仅使其自身的 `in-session` 订阅失效 |
| 会话事件状态 | 某条事件对某个会话的独立关注和通知状态 | `seen`、通知已清除、通知已替换分别保存；红点由未看状态派生，运行期不再维护独立 `badge_cleared`。新 Session 关联事件时初始未看，Agent 打开或清红点后已看 |
| Channel | App 声明的 canonical 作用域地址 | 由 App 在资源或授权结果里声明，不是模型可自报的自由标签：Inbox 为具名 `inbox.<id>`，Task 的 `task.message` 不按频道交付而按精确参与者受众（`event_audience`）投递。`session.<id>` / `agent.<owner>` 默认地址已随 FAC-52 停用，`channel:<name>` 与层级通配随 FAC-23 删除 |
| App 资源（AppResource） | App 声明的公开资源元数据 | 包含稳定 ID、名称、channel、状态、创建时间和投递信息；`binding_mode=explicit-owner` 的具体实例由 Core 持久绑定稳定 `owner_id`，公开 owner 是该记录的投影，不是调用者凭据。Inbox 保留 App 自有的 token/profile 政策，Core 不增加 Inbox 绑定表；发现始终不含凭据 |
| Runtime | 插件声明的执行目标 | 声明 ID、支持的 Harness 与环境约束；仅所属插件报告状态和创建结果。最后成功心跳、真实创建回执和 Harness 开始执行是不同事实 |
| 调度条目（app_schedules） | App 经上下文 API 登记、持久化在 SQLite 的定时 | 单次（`at`/`in`）、固定周期（`interval`）与标准 cron 三种形态；停机期间错过的触发在恢复后只补发一次并标 `late: true`；每个 owner 有条目数与最小间隔上限；cron 按标准 crontab 语义在该表达式时区（`CRON_TZ=<zone>` 前缀，缺省为本地时区）的墙钟上求值，其下限不只按表达式字段集算出的墙钟间隔，还按真实 `Next` 走一遍未来两年的触发序列得到实测相邻间隔：注册据此拒绝低于下限的表达式并报出实测间隔（退钟重复的墙钟时间会把一天一次的间隔缩到退钟时长，进钟跳过的时刻会拉长），派发每次推进再按与上一次触发的实际间隔复核、跳过退钟重复的那次，因此时区数据后来变化也不会产生低于下限的相邻触发；工具调用 scope 只能登记单次，长期调度仅限后台 App scope，App 上下文已取消时拒绝开始登记；取消把条目留作 tombstone：停止未来触发、释放活跃配额，但保留 id 与 operation 身份，旧请求重放只返回原回执、不重新装定时；operation 幂等按请求身份判定（同 owner、同 operation 的 kind、提交时的时间字段与 payload 原始字节必须一致，payload 按提交字节取哈希，空白不同的同一份 JSON 属于不同请求；相对 `in` 不因重试时刻重算而失配），同键不同请求返回冲突，身份匹配先于时间校验，已过期的绝对 deadline 重试仍恢复原回执，身份随条目保留到数据保留期；触发历史保留最近若干次与迟到标记。到期回调是 at-most-once 的 claim：调度器在回调前持久推进状态，claim 只证明该 occurrence 已交付，不证明 App 已提交任何业务结果；回调内崩溃即丢这一次投递，漏掉的到期事实由 App/Task 按自身持久 deadline 与未终结状态对账补齐 |

内置 Timer App（`timer`）的状态只有一个根文档 `timers`，放在 App 私有文档存储里（格式 `amg.timer.store.v1`）；上限为 timers ≤ 128、operation 记录 ≤ 512、单条 note ≤ 4 KiB、单条 data ≤ 64 KiB，且整文档不超过存储层的文档上限。达到任一上限（含单条 note/data 超限）都报 `timer_store_full`，不删除 armed/pending 条目；满额时先按 30 天保留期清理已终结条目，只清理到刚好腾出位置为止，armed 条目永不因容量被删。每个 timer 保存 caller（session、稳定 owner、operation 身份，全部来自传输而不是工具参数）、原样提交的 schedule、`due_at`、准备步骤、最近一次 `fire` 事实（`pending` 在发布前落盘，`confirmed` 表示已准入）以及 operation 回执。同一 operation、同一请求字节的重放先于任何输入与时间校验返回已提交的回执，因此已过期的绝对 `at` 不会把重试变成错误；请求字节不同报 `timer_conflict`。到期事件使用 `dedup_key = timer.fired:<timer_id>:<due RFC3339Nano>`；重启对账只在调度器已经越过持久 `due_at` 时补发一次并标 `late`，停机错过多次也只补一次。

取消只停止未来触发。Core 目前没有 App 可用的退订面，`amg_timer_cancel` 的回执因此带 `subscription_retained=true`：`timer.sub.<timer_id>` 订阅行仍会出现在 `amg_subscriptions` 中，只是不会再收到该 timer 的事件，创建会话结束后才随 `in-session` 订阅一起失效。不新增退订 API，也不把该行伪装成已退订。

Event 需要表达来源、任务关联与发生时间，使 Agent 能核对结果是否仍适用。平台事件按原正文提取提交、仓库、触发者等实际信息。任务回报分别表达完成、失败、turn 结束和进程退出，不能把一次回复或退出自动解释为任务完成。实现中的信封字段为 `id` / `app_id` / `type` / `channel` / `dedup_key` / `merge_key` / `correlation_id`（由拥有请求-回答关系的工具填写）/ `reply_to`（只由 Core 或拥有请求-回答关系的 App 填写：投递到具名 Inbox 时为空，Task 消息为 `agent://@amg/<task_id>`，不再合成 `session.<sender_id>`）/ `occurred_at` / `received_at` / `summary{title,body}` / `data`（原始 JSON 原样保留）/ `source{platform,verified,headers}`。在多沙盒集中向人提问（Ask User Question）目标能力中，人作为接收者，Question 是需回答的结构化 Event，待设计概念包含持久问题标识、原提问 Session 关联、问题概要与选项/详情分层结构，以及未回答、已回答、返回失败状态（回答只回传原提问 Session，不混入 `new-session` 订阅启动规则；原 Session 结束或不可达时记为返回失败，不伪报成功，也不自动替换为新 Session），不能用普通单向通知代替；该能力尚未实现，本轮不新增问答机器 Schema。

Event 是应用归属和内容的唯一全局记录，会话事件状态与事件触发记录是接收与触发视角。实现方式是：事件正文唯一保存在内嵌 JetStream 流中，SQLite 的 `events` 表只保存信封索引（含 `js_seq` 与概要/来源元数据），不为每个接收会话或新启动的 Session 复制全局事件；`event_states`、`triggers`、`behavior_results`、`notifications` 分别保存各会话的消费状态、触发关联与失败原因、行为执行结果与通知列表。订阅、迁移前的持久订阅规则及其修订在迁移时按事务与幂等要求合并为一张统一订阅表，保留 ID、启用与创建（含生效）时间、owner 归属与 `trigger.rule_id` 引用及唯一性；迁移代码可以解析旧列，但不保留旧的导出运行期类型或长期兼容层。

## 投递策略与窗口状态机

`delivery_batches` 是汇总策略的持久单元：一行代表某订阅修订在一个固定翻滚窗口里收集的事件，并以唯一索引 `(subscription_id, revision, window_key)` 防止同一窗口出现第二条记录。窗口按 UTC epoch 对齐，因此同一时刻在重启前后总落到同一个窗口；`policy_json` 冻结开窗时的策略，后续修订不能改变已打开窗口的判定。事件正文仍只存全局事件流，窗口只按收集顺序保存事件 ID。

| 状态 | 含义 | 允许的迁移 |
| --- | --- | --- |
| `collecting` | 窗口尚未结束，匹配事件按 `received_at` 归入并保序追加 | 到期转 `due`；订阅取消/停用或归属会话结束可转 `blocked` |
| `due` | 已到期、等待调度器 claim | claim 成功转 `dispatching`；取消/停用或会话结束可转 `blocked` |
| `dispatching` | 已被单次 claim 占有，正在同一事务内落业务事实 | 决策成功后转 `dispatched`，不投递时转 `blocked`；进程中断时由启动恢复完成 |
| `dispatched` | 已写入一次唤醒：`in-session` 的一条汇总通知，或 `new-session` 的一个 trigger 与一次 Runtime 创建请求 | 终态，重复扫描不再投递 |
| `blocked` | 决策为不投递，`blocked_reason` 可见 | 终态，时段结束或预算窗口重置后都不补发 |

可见原因来源：免打扰时段内到期、启动预算耗尽、订阅取消或停用、归属会话结束、窗口内原始事件已过保留期，以及重启恢复时无法证明唤醒未交付的窗口。`in-session` 的原因只出现在订阅列表的 `delivery.blocked_reason`；`new-session` 同时把它写入对应触发记录的 `error`（`status=failed`）且不扣启动预算。`dispatched` 的 `in-session` 窗口另存一条通知引用，`new-session` 窗口存一个 `batch_id` 唯一的 trigger 引用。

## 会话事件状态与事件触发关联

每个订阅到某事件的已有会话，以及由 `new-session` 订阅因该事件成功启动的新 Session，都对该事件有一份独立的会话事件状态。

| 状态 | 如何产生 | 影响 |
| --- | --- | --- |
| 未看 | 事件匹配 `in-session` 订阅，或事件触发 `new-session` 订阅并成功关联新 Session | 计入该会话对应应用的红点 |
| 已看 | Agent 调用 `amg_open`，或按事件、应用、全部清红点 | 对应授权范围内标记 `seen=true`，红点消失，该事件通知一并消失；不表示业务完成 |
| 通知已清除 | 会话清除通知 | 从通知列表移除，红点不变 |
| 通知已替换 | 同应用、同合并键的更新事件也触发了通知 | 旧通知不再显示，红点不变 |

`new-session` 匹配事件后，AMG 按订阅创建时的 `runtime`、`harness`、`workspace`、`instruction` 快照交付创建请求，初始输入只含概要、事件标识和指令。Runtime 提供真实会话引用及可交互入口后记创建回执；Harness 按 trigger 登记后关联事件状态并记开始执行。关联与初始输入均不标已看。`enable-notify=false` 仍创建 Session，`true` 额外建立通知展示；已作为初始输入传入的事件不再次注入。明确拒绝记失败，发出请求后回执丢失记未知，仅查询原 request ID，不自动重发或由网关启动 Harness。

被插件注入、被 `amg_wait` 返回或人在管理界面 Pad 中查看事件详情，都不会改变上述会话事件状态。

来源 App 的平台回执不改变 `event_states` 的会话隔离。`amg_open` 成功提交后可通过 `AppEventReadObserver` 通知来源；飞书在自己的 `message.receipts` 文档中按平台 `message_id` 保存目标状态与已渲染状态，因此同一原消息在任一授权会话读过后即可显示已读，其他会话的 `seen` 仍独立。普通详情、通知与清红点不调用此来源回调，平台失败也不撤销 Core 的读取。

旧状态迁移将新 `seen` 设为旧 `seen OR badge_cleared`，保留已清红点的关注事实，再移除旧列与运行期字段。四种旧组合必须单独验证；迁移、索引恢复与历史查询不注入旧 notification。旧快照缺少 Runtime 时保留 ID、启用状态、时间与历史，匹配时给出明确失败，不推断目标或复活 ended Session。

## 通知概要与渐进披露

事件采用渐进式披露：保存事件本身不触发模型，只有 `new-session` 订阅匹配事件或订阅开启通知才触发模型。概要由应用的模板从事件生成，包含可选的标题和正文，标题缺省为应用名，超长时由 AMG 截断（实现上限为标题 40、正文 120 个 Unicode 字符，常量 `plugin.MaxTitleRunes` / `MaxBodyRunes`，生成过程不调用模型）。同一模板概要同时用于应用内事件列表（`amg_app`）、通知列表与推送（`amg_notifications` / `amg_wait`），以及 `new-session` 订阅启动新 Session 的初始输入；完整字段与分页内容仅在调用 `amg_open` 时返回。

通知合并键和事件去重键的用途不同：同应用、同去重键的重复输入合为一条事件；同应用、同合并键的更新只替换通知概要，先前事件与会话红点保留，未开启通知的静默事件也同样完整保留在应用列表与历史中。

实时 notification 为尽力交付：只向当时正在监听的接收端发送，错过后不补投。持久通知展示可查询，但不能用查询结果自动重建 Harness 输入。注入类别由 Harness 的 `sendMessage` 能力按发送时的会话状态决定：OMP 空闲会话用裸 `triggerTurn` 起轮（用户中断后宿主压制自动续跑，此时 `aside` 只排队不唤醒），忙碌会话用 `aside`，前台工具继续运行，消息在下一 step 边界注入并结束正在阻塞的 `wait`；Pi 0.84.1 只能用 `followUp`，在宿主队列中排队到本轮 yield，串行执行。清除、合并与重连不撤回或重复注入；不增加交付 ACK、可靠队列或任务租约。

## Agent 设定、订阅与稳定身份

Agent 设定为新订阅提供默认执行参数，展示名称沿用订阅者标题，入口仅在 Agent 级 Pad 显示。`new-session` 在创建时固定解析后的 `runtime`、`harness`、`workspace`、`instruction`，`args` 继承已有配置；后续改默认值不改变既有快照或运行事实。workspace 由目标 Runtime 解释，不由网关按本机目录校验远端路径。

`new-session` 订阅归属稳定 `owner_id`，而不是会话行。身份由网关解析并持久化：登记的 `owner_id` 或触发上下文优先；调用方只持临时会话身份且没有可用启动上下文时，按显式解析出的 harness 与规范化 workspace 派生并保存，解析结果回读给客户端。恢复连接不得静默替换持久化的 owner 与绑定。创建它的会话结束后订阅继续生效，同一身份的后续会话可发现并取消它；已结束的调用方可以读取历史，但不能创建或取消订阅。

会话标识由 Harness 适配器或调用方显式提供，HTTP/MCP 用 X-AMG-Session-ID，CLI 用 --session 或 AMG_SESSION_ID，与传输连接 ID 分离。会话登记另用 `owner_id`、`launch_settings`（可继承的 `runtime`/`harness`/`workspace`/`args`）与 `launch_bound`（插件绑定标记），`settings` 仅保留给 Agent 级 UI 设定。OMP/pi 通过扩展登记权威 ID；Codex 托管启动从 thread.started 读取 thread_id，先成功登记再释放启动屏障，退出上报结束。上述适用链路已有实机记录，注入与模型工具支持分别见 [Harness 能力](development/harness-capabilities.md)。active 重连保留 harness、创建时间及 trigger 事实；空 title/workspace 沿用库值，库中 trigger 为 NULL 不接受调用方误绑；ended 再登记与跨 kind 登记拒绝。Agent 消息的自述 agentId 只作发送方展示，首版不把它视为成员授权。

### 具体 App 实例归属（FAC-428）

逻辑 App ID（例如 `lark`）标识提供事件的应用类型。具体飞书资源的 ID 由规范化平台域名与实际 Feishu App ID 确定，不使用机器人 open ID、人类收件人、Session 或凭据。事件与订阅的可选 `resource_id` 明确实例范围；空值保留旧契约。Core 的通用资源记录只保存资源元数据与稳定 owner，Runtime、Harness、workspace 与 instruction 仍由普通订阅的冻结快照决定。

显式绑定只影响后续已归属该实例的新事件。Core 在原有准入边界冻结 `owner` 受众，其 key 为稳定 owner；SQL 查询与逐事件检查使用同一受众规则。未绑定资源与没有实例证据的旧事件保持原有权限，不自动绑定、不改写历史，也不为同一消息复制一份 owner 事件。解绑不改变已保存事件的受众。

App 代真实调用者建立的 `session_scoped` 临时订阅同时固定资源、精确 channel 和原 Session。该范围优先于 owner 持久订阅，使用既有 `explicit_sessions` 事件受众。结束或取消只停止交付，保留范围的终态记录；晚到回复不能落到 owner 规则，同一 owner 的新 Session 也不继承旧工作线程。线程前缀和平台卡片显示不构成范围授权。

owner 受众允许同一稳定身份的替代 Session 在保存期内主动补读，无需复制前任状态。工作区或 Harness 不同不改变显式稳定 owner；新会话执行目标仍须通过普通 Runtime 配置授权。实时通知重连不回放，保存期不因读取或替换接收会话延长。

## 过滤规则

字段过滤支持嵌套路径（点分，作用于完整 Event JSON），操作符为 `eq` 和 `in`，在订阅中即 `filters`（`[{path, op, value}]`，空数组表示该应用全部事件）。多个条件按 AND 组合，严格类型匹配：JSON 数值按数值比较，字段缺失不匹配且与 JSON `null` 不同（`null` 只等于 `null`）。可订阅字段由应用的 JSON Schema 声明，未知字段与错误类型在入口拒绝；工具 schema 按 `app` 判别分支给出字段与取值枚举，工作区自定义取值保持自由输入，网关校验仍是权威。

## 生命周期与顺序

事件默认保存 30 天，用户可全局配置有限时长。从网关接收时计时，读取、交付、打开和清除都不延长期限，交付成功不提前删除。到期后不可恢复，不提供永久保存。

任务等待时长不影响保存期，因为结果到达前事件尚未进入网关。事件发生时间和 AMG 接收时间语义不同，不能用补读或转发时间重置保留期限。

订阅默认只处理建立或启用之后到达的事件。`amg_app` 的默认 `received` 范围查看当前 Session 已接收事件，沿用新到旧分页；App 显式允许的 `retained` 范围按本次请求授权 channel 读取保留历史，索引升序分页，游标绑定 App、资源范围和位置，超出保留范围报告历史缺口。补取不生成历史红点、不补触发新 Session，也不注入旧通知。停用后的 `session.<id>` 历史只在迁移时写入的 `legacy_inbox_read_grants` 与同 owner 关系范围内只读可补取，不再由任何默认规则产生新投递。

`in-session` 随创建它的 Session 显式结束而失效；连接断开保留订阅与状态，恢复监听只接收之后的新实时信号。`new-session` 归属稳定身份，创建者结束后仍可由同身份后续会话发现和取消。取消只停止未来动作，不终止已启动会话。事件继续遵循保留期，同一应用按接收顺序处理，不承诺跨应用全局顺序。**FAC-52 起 Session 登记不再初始化任何默认 Inbox 地址规则**：`subscribers.inbox_defaults_done` 与对应初始化步骤已退役，登记只提交会话行，不写订阅；旧数据库的 `session.<id>` / `agent.<owner>` 规则由一次性 cutover 以新修订停用，保留其只读历史授权与已保存事件，重连不会复活。

## 来源与授权

`POST /webhook` 是 server 自带的入站 endpoint，没有账户凭据门禁。请求先交给已安装插件识别：识别成功的归入对应三方应用；无认领、或认领后被 App 规范化拒绝（类型/字段/内容不合法）时，请求以 `unrecognized.received` 事件暂存在内置 Unrecognized App：信封为 `{format: "amg.unrecognized.v1", reason, detail?, content_type?, payload_encoding, payload}`（`reason` 为 `no_plugin_claimed` / `schema_invalid`）。原始字节无损保存（JSON 原样、文本 JSON 字符串、其余 base64），凭据类头部不落库；该 App 只声明 in-session 且默认不通知，所以暂存永不唤醒会话；只有真实 provider 投递身份（如 `X-GitHub-Delivery`）才作为去重键，无身份的同内容请求各自独立。入站边界不验签，来源状态一律 `verified=false`，且 App 无法自行升级该字段。

退役 App 的历史（`agent_message` 的 `direct`/`channel` 事件与旧 `webhook` 事件）由一次性迁移重写为只读归档身份 `historical`：事件保留原 ID、真实 channel、type、`summary`、`source` 与原始载荷，`data = {format: "amg.historical.v1", original: {app_id, type, channel}, payload}`，并向事件流重新发布同一 ID 的消息，索引行与流检查点在同一事务内切换；`event_states`、triggers 与更早的检查点进度不变。归档没有 catalog 条目，只授予读权限（未看徽标、按原 ID `amg_open`、`scope=retained` 分页），拒绝发布、订阅与规范化。`mentions` 专用参数与提醒特配已彻底移除，业务提及值按普通业务 KV 在原载荷内保留。

Inbox 的权限由 App 的通用 `AppAuthorizer` 验证，Core 仅使用验证后的 App/channel 范围。请求上下文携带当前 Session 与 Bearer token；管理面依赖受信任网络边界，不使用全局管理密钥。token 不持久化为 Session 权限，不进入订阅快照、通知、事件 Source 或日志。普通订阅保存非秘密的规范 channel，读取概要、未看、通知、详情与清除时重新验证本次权限，已有 `event_states` 不构成授权。**FAC-52 起**，已绑定命名 Inbox 的 Agent 读取与订阅同时要求该 Inbox 的 token 与精确 `(owner_id, harness, canonical workspace)` tuple；`legacy_unbound` 只有 token-only 历史读取，第一次携带完整 profile 的有效订阅原子绑定，读取本身永不绑定。受众按 `audience_mode` 区分：命名 Inbox Event 为 `profile`（绑定 tuple 的摘要键），`task.message` 为 `explicit_sessions`（不可变的 `event_audience` 参与者行）。

Inbox 实例文件由 App 在私有目录内原子保存为 0600。版本 2 记录私有 `creator_session_id`、harness、workspace 与绑定状态，公开 `OwnerID` 改写为稳定 owner，token 不公开。创建返回 token 且不自动订阅；创建结果带 `credential_saved=false` 与 `save{inbox_id, token, how}`，提示把凭据存进该长期配置的私有存储（`AMG_TOKEN_FILE`），AMG 不代写 Harness 原生配置。名称可重复，ID 和地址稳定。关闭拒绝新发布与新订阅，但合法 token 仍可补取保存期内历史。人的凭据查看与关闭在受信任网络边界下的管理面直接执行（`GET .../credential`、`POST .../close`，无全局管理密钥门禁）；该管理面操作不能替代 Inbox token 与 profile tuple 创建接收订阅。

## 定向投递、私有受众与 Inbox 迁移（FAC-52）

Core 在追加任何 Task 定向事件或绑定 profile 的 Inbox 事件前，先写入 `targeted_event_admissions`：operation 与 payload 摘要、稳定 Event ID、`dispatch_kind`（`task_receiver` / `task_receipt` / `task_live_message` / `inbox_profile`）、Task/effect 或 Inbox 身份、pinned receiver 的 `subscription_id` / `revision` / `profile_generation`、父回执订阅、受众（`explicit_sessions` / `profile` / legacy grant）以及分离的 admission 与 live-delivery 状态。`event_audience(event_id, session_id)` 保存 `task.message` 的精确参与者；`task_participant_grants` 绑定父回执 Session 与被接受子 Session，Task 终态关闭；`legacy_inbox_read_grants` 保存 cutover 前的只读历史授权；`core_migrations` 记录 `inbox.default_routes.v1` 与逐 Inbox 的 profile 绑定。TaskStore v2 持久化 receiver route、participant grant 与 `legacy_fanout` 分类；Inbox 文件版本 2 保存私有 creator session 与 profile tuple。启动顺序为 Inbox 文件 v2、Core cutover 与定向表迁移、TaskStore v2、TaskApp 恢复；任一步失败都保持定向派活禁用，不回退到默认地址。

## Schema 的维护方式

字段与接口的权威定义是代码本身：Go 类型（`internal/model`）与插件声明的 JSON Schema（Draft 2020-12，`internal/plugin`）。数据库结构由 SQLite 迁移（`internal/core/db.go`）定义，事件正文由内嵌 JetStream 承载。本轮不生成 OpenAPI 或 `contracts/` 副本，避免把派生视图当成第二份契约；概念模型继续解释关系、生命周期与不变量。

仍未定稿：会话结束时未看事件的呈现与保留、集中问答（Question）结构与回传、对外线协议的冻结与版本兼容、插件权限边界。平台 OAuth 尚未实现，来源授权不成立。

相关：[接口语义](interfaces.md)、[整体架构](Architecture.md)。

