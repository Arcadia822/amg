---
title: AMG App 体系设计：从唤醒与通信模式推导
---
# AMG App 体系设计：从唤醒与通信模式推导

> 历史研究依据。2026-10-25 的规划调整已获用户同意，当前范围与里程碑以 [整合规划](2026-10-25-app-roadmap.md) 为准，具体待审设计见 [App ctx 契约](../development/app-context-contract.md) 和 [Task 契约](../development/task-contract.md)。
> 本文后续正文保留当时的推导，不作为当前实施要求。账户鉴权、独立 Ask、Watch、System、Ingest App 均已撤回。当前不新增 `amg_watch`，Timer 和 Chat App 按需放在 M10。任意 App 的截止等待组合在 Timer App 交付前尚未提供。

状态：历史设计建议。下文按当时的假设推导，包含已经被新决定取代的认证、工具和 App 方案；不得据此恢复已取消范围。

相关调研：[同类 infra 调研](2026-10-25-infra-benchmark.md)。

## 0. 结论先行

1. 用户旅程背后的唤醒与通信可以归为 **7 种模式**：外部事件、点对点投递、请求与回执、人在环、时间驱动、条件等待、系统生命周期。每种模式对应一个 App，加上若干三方来源，就能覆盖原型里所有场景，以及你提到的第 5～7 点。
2. 内置 App 建议 6 个：**Inbox**（扩展）、**Task**、**Timer**、**Ask**、**Watch**、**System**，另加一个内置入口 **Ingest**（通用 Webhook，带来源验证）。三方 App 按信号类型分为 IM 群聊、邮件、告警与错误、部署、业务信号、通用轮询几类。
3. 这些 App 依赖 8 项 Core 能力。其中**账户认证与 App 凭据保险箱、交付模式与订阅服务接口、关联字段（`correlation_id` / `reply_to`）、调度器、系统生命周期事件**是地基，Task、Timer、Ask、Watch 都建立在它们之上，应当先做。
4. Agent 消息不再作为独立 App：**直达投递由 Inbox 的默认地址承担（只收消息、不拉起会话），派活与“收到就新开会话”由 Task 承担**。这样“给谁发”和“发的是不是任务”分开了，也解决了“完成”和“退出”混在一起的问题。
5. 工具数量按需扩展：每个 App 只通过已有的 `AppToolCatalog` 导出一两个专属工具，其余操作复用 `amg_send`、`amg_subscribe`、`amg_app`、`amg_open`、`amg_wait`，因此默认工具集不会膨胀。

## 1. Core 认证：账户模型

（2026-10-25 按你的意见修订：认证与 Agent、Session 无关。）

可以类比手机上的 Apple 账号：账号只负责“这台设备是不是我的”，不关心每个 App 怎么登录，只负责保存你在各个 App 里的登录状态和设置。

**Core 只回答一个问题：这个请求属不属于本 AMG 账户。**

- 请求带着已绑定的 credential 就通过，不区分它来自哪个会话、Agent 或 workspace。
- 单机模式下，loopback 请求默认视为已认证，可以配置为也要求 credential。Hub 模式下，非 loopback 请求必须带 credential。
- credential 可以有多份，例如每台设备一份并加上标签。**各份权限完全相同**，分开只是为了能单独吊销、能看出请求来自哪台设备，不用于隔离。
- 现有的 `management.key` 可以直接作为第一份账户 credential。

**账户还负责保存 App 的登录和设置**，相当于 iCloud 钥匙串：

- 各 App 自己决定需要什么登录、怎么用，例如 GitHub/Linear 的 webhook secret、飞书 bot token、Ingest 端点 secret、Inbox token。
- Core 负责加密保存这些凭据和设置，让它们在账户内可用（Hub 模式下即保存在 Hub 上），并在管理界面提供统一的查看和吊销入口。
- 插件声明自己需要哪些凭据和设置，Core 只负责保存和下发，不理解其中的含义。

**Core 不做的事**：会话之间、Agent 之间、workspace 之间的隔离，以及发送方身份认证。账户内默认互信，这与 Product 文档中“个人与互信团队”的定位一致。以后需要隔离时，由 App 在 `AppAuthorizer` 里自己实现。Inbox token 就是现成的例子：它属于 Inbox App 的规则，不属于 Core。

**事件来源标记**：Core 只在事件上标注 `source.authenticated`，用来区分“账户内的请求”和“未认证入口进来的请求”（例如没有配置 secret 的 Webhook）。会话 ID、Agent 名称是账户内的自述信息，Core 不保证它们无法伪造。

**带来的简化**：

- `X-AMG-Session-ID` 继续只作为标识使用，OMP/pi 扩展和 MCP 桥接都不用改。
- 多机部署只需要“加入链接换取账户 credential”这一步。
- 待确认：现在“管理凭据不能替代 Inbox token”这条规则，改为 Inbox App 自己的规则即可。

## 2. 唤醒与通信模式

### 2.1 七种模式

| 模式 | 谁产生 | 怎么寻址 | 期待什么 | 对应 App |
| --- | --- | --- | --- | --- |
| P1 外部事件 | 平台（GitHub、群聊、告警……） | 平台对象（PR #12、群、issue 指纹） | 知道发生了什么，最新状态覆盖旧状态 | GitHub、Linear、IM、邮件、告警等三方 App，以及 Ingest |
| P2 点对点投递 | 任意 Agent、脚本、人 | 可寻址的收件地址 | 送达；不预设回复 | **Inbox** |
| P3 请求与回执 | Agent | 接收方身份 | 有生命周期：接受、进度、完成或失败，**回执自动回到发起方** | **Task** |
| P4 人在环 | Agent | 人 | 阻塞式提问或审批，答案只回给提问的会话 | **Ask** |
| P5 时间驱动 | 时钟 | 自己、某个身份或某个地址 | 在某个时间点唤醒；**“到期时还没发生”本身就是一个事件** | **Timer** |
| P6 条件等待 | 若干事件的组合 | 自己 | 只在条件成立时唤醒一次，不必被每条中间事件打扰 | **Watch** |
| P7 系统生命周期 | AMG 自身 | 关心者（协调者、人） | 会话退出、Runtime 离线、触发失败 | **System** |

### 2.2 交付模式由 Core 提供，App 自己选择

（2026-10-25 按你的意见修订。）

`in-session` 和 `new-session` 是 **Core 的底座能力**，与 App 无关。App 决定“发生了什么”，并声明自己支持哪些交付模式；订阅决定“怎么叫醒”。

**Core 提供的交付模式：**

| 模式 | 现状 | 语义 |
| --- | --- | --- |
| `in-session` 静默红点 | 已有 | 归属会话，Agent 在下一轮看到 |
| `in-session` 加通知 | 已有 | 需要在跑的会话立即处理 |
| `new-session` | 已有 | 归属 Agent 身份，按快照通过 Runtime 新开会话 |
| 推送给人 | 新增 | Mac App 通知、IM；Ask 和 System 会用到 |
| 汇总（digest） | 新增，依赖调度器 | 按时间窗口把多条事件合并成一次唤醒 |
| 唤醒预算 | 新增 | 按订阅限制唤醒次数，超出后降级为红点 |

**App 怎么选择：**

1. **声明支持的模式**：App 清单中声明 `delivery.modes`（可以按事件类型分别声明），以及默认模式和默认是否开启通知。Core 拒绝使用未声明模式的订阅。现在 Inbox“只接受 `in-session`”是单独写死的规则，改为由 Inbox 自己声明。
2. **代调用方创建订阅**：App 的专属工具在执行时，可以以调用会话或其 Agent 身份的名义创建订阅。例如 `amg_timer_set` 在建定时器的同时，建一条指向自己的订阅；`amg_task_create` 为发起方建一条接收回执的订阅。

**订阅仍是唯一的交付机制。** 代创建的订阅和 Agent 自己创建的没有区别：同样归属调用方，在 Pad 里只读可见，可以用 `amg_unsubscribe` 取消。App 不能绕过订阅直接唤醒会话。

为此 Core 需要向 App 开放一个**订阅服务接口**：`CallAppTool` 的上下文中带上调用方的信息和一个创建订阅的句柄。

**各 App 的模式选择（建议）：**

| App | `in-session` | `new-session` | 默认 | 订阅由谁创建 |
| --- | --- | --- | --- | --- |
| Inbox（具名与默认地址） | ✓ | ✗（**已确认**：Inbox 只接收消息，不拉起会话） | 红点 | 具名地址由 Agent 自己订阅；默认地址在注册时自动订阅 |
| Task `assigned` | ✓ | ✓ | `new-session` | 接收方的 Agent 身份预先订阅（相当于“上岗”），或由在跑的会话订阅 |
| Task 回执 | ✓ | ✗ | 通知 | `amg_task_create` 代发起方创建 |
| Timer | ✓ | ✓ | 通知 | `amg_timer_set` 代创建 |
| Ask `answered` | ✓ | ✗ | 通知（强制） | `amg_ask` 代创建；`asked` 走推送给人 |
| Watch | ✓ | ✓ | 通知 | `amg_watch_create` 代创建 |
| System | ✓ | ✓（运维 Agent） | 红点 | Agent 自己订阅 |
| Ingest（未识别的请求） | ✓ | ✗ | 红点 | Agent 自己订阅 |
| GitHub、Linear | ✓ | ✓ | 红点 | Agent 自己订阅（与现状一致） |
| IM | ✓ | ✓ | 被 @ 时 `new-session`，旁听时红点或汇总 | Agent 自己订阅 |
| 告警 | ✓ | ✓ | `new-session` 加唤醒预算 | Agent 自己订阅 |

## 3. 内置 App

### 3.1 Inbox（扩展现有能力）

**定位**：相当于手机的短信收件箱，承接 P2。它**只负责接收消息**：任何人都能投递，持有凭据的会话可以接收；不预设语义，**只支持 `in-session`，不拉起会话**（2026-10-25 已确认）。“收到消息就新开会话处理”属于派活，由独立的 Task App 承担（§3.2）。

**在现有契约上增加：**

- **隐式地址**：每个 Agent 身份自动拥有 `agent.<owner_id>`，每个会话自动拥有 `session.<id>`，无需调用 `amg_inbox_create`。账户内默认可以接收；是否要求同一会话或同一 `owner_id` 才能读，由 Inbox App 自己决定，不需要 token。具名 Inbox 保留 token 语义，用于给外部程序或他人公布地址。
- **发送方可信度**：Core 只标 `source.authenticated`，区分账户内请求与未认证入口；发送会话和 Agent 名称是自述信息，接收方据此判断是否采信。
- **`reply_to`**：投递时可以附带回复地址，接收方回复不需要另外查找对方。
- **频道广播**：一个具名 Inbox 可以有多个订阅者（现有契约已允许），配合层级 channel（例如 `release.*`）实现团队广播。

**所需能力**：账户认证、关联字段、App 资源（已有）、`retained` 历史（已有）、`AppTargetResolver`（已有）。

**Agent 用法**：

```text
发送：amg_send {target: "agent.reviewer" | "inbox.<id>", title, content, data, reply_to?}
接收：会话默认可以收到 session.<id> 与 agent.<owner_id>，只需订阅一次（或注册时自动订阅）
      → 看到红点或通知 → amg_app {app_id:"inbox"} → amg_open
新会话接续：同一 owner_id 的新会话执行 amg_app {scope:"retained"}，补取上一个会话没读完的消息
```

**场景**：OpenClaw 或 Hermes 把社媒、客户进展投递给办公 Agent（第 7 点）；CI 脚本或远端沙盒把结果投递给协调者；另一台机器上的 Agent 通过 Hub 交接上下文。

### 3.2 Task（新增，承接“像 subagent 一样”）

**定位**：Agent 之间有生命周期的请求与回执，承接 P3。它和 Inbox 的区别是：Inbox 只管送达，Task 管**状态和回执路由**。

**资源**：`task {id, title, requester(session/agent), assignee(target), state, deadline?, reply_to, result_ref?}`。

**事件**：

| 事件 | 发给谁 | 说明 |
| --- | --- | --- |
| `task.assigned` | 接收方 | 接收方可以是在跑的会话（`in-session`），也可以是 Agent 身份（`new-session`）。**“给某个 Agent 发一件事，它就新开会话处理”由这里承担，不由 Inbox 承担** |
| `task.accepted` / `task.progress` | 发起方 | 进度类事件使用同一个合并键（task id），通知只保留最新一条 |
| `task.completed` / `task.failed` | 发起方 | 携带结果概要与产物引用（PR 链接、文件路径） |
| `task.cancelled` | 接收方 | 发起方取消 |
| `task.expired` | 双方 | 由 Timer 在 deadline 到期时产生 |
| `task.orphaned` | 发起方 | **接收会话已结束，但任务没有进入终态**，由 System 的会话结束事件推导得出 |

**关键规则**：

- 回执**自动路由**到发起方，发起方不需要自己订阅。发起方的会话若已结束，回执投递到它的 `agent.<owner_id>`，下一个会话可以补读。
- “完成”只能由显式的 `task.completed` 表达。会话退出、turn 结束都不算完成（与 data-model.md 中“完成与退出分开”一致）。
- 账户内默认可见。是否限制为只有发起方和接收方能更新，由 Task App 自己决定，不需要 token。

**所需能力**：订阅服务接口（代发起方订阅回执）、关联字段、调度器（deadline）、System 生命周期事件、App 资源、`AppToolCatalog`。

**Agent 用法**：

```text
发起方：amg_task_create {to:"agent.codex-reviewer", title:"审查 PR #12", content, data:{pr:12}, deadline:"2h"}
        → 继续自己的工作 → 收到 task.completed 通知 → amg_open 读取结果
接收方：初始输入或通知中是 task.assigned → amg_open → amg_task_update {id, state:"accepted"}
        → 工作 → amg_task_update {id, state:"completed", content:"…", data:{pr_url}}
```

**场景**：Claude Code 派 Codex 做 review；主 OMP 把反馈整理交给 dsh（原型中的“dsh 发回反馈整理结果”）；把长任务派给远端 box 上的 worker，再由协调者汇总。

### 3.3 Timer（新增）

**定位**：时间驱动，承接 P5。它只**产生事件**，后续是唤醒还是新开会话仍由订阅决定，所以不违反“网关不做调度器、不运行 Harness”的原则。

**资源**：`timer {id, owner, schedule: at | every | cron, tz, target, note, data}`，其中 `target` 默认是自己的会话（`in-session`），也可以是某个 Agent 身份（`new-session`）。Timer 的事件归属 Timer 自己，不投进 Inbox。

**事件**：`timer.fired {timer_id, scheduled_at, fired_at, late, note, data}`。

**关键规则**：

- 定时器持久化在 SQLite 中，重启后保留。
- 停机期间错过的多次触发，恢复后**只补发一次**，并标记 `late=true`。
- 每个 owner 的定时器数量和最小间隔有上限。
- 其他 App 的 deadline 统一复用 Timer，不各自实现。

**所需能力**：Core 调度器、订阅服务接口、App 资源、`AppToolCatalog`。

**Agent 用法**：

```text
自我唤醒：amg_timer_set {at:"+30m", note:"回来看 PR #12 CI"} → 到点后通知当前会话
周期巡检：amg_timer_set {cron:"0 9 * * 1-5", target:"agent.ops"} + 该身份的 new-session 订阅
          → 每个工作日 9 点新开一个会话执行巡检
取消：amg_timer_cancel {id}
```

**场景**：给没有 ScheduleWakeup 或 loop 能力的 Harness 补上“过一会儿回来看”；原型里的“AMG 主仓 CI 与阻塞巡检”；周五 17:00 检查周报是否交齐；为 Task、Ask、Watch 提供 deadline。

### 3.4 Ask（新增，即已规划的“集中问答”）

**定位**：Agent 向人提问或请求审批，答案只回给提问的会话，承接 P4。这是界面上唯一允许人写入的入口。

**事件**：

| 事件 | 发给谁 | 说明 |
| --- | --- | --- |
| `question.asked` | 人 | 推送到 Mac App 通知、Web Pad、IM（由 IM App 以卡片形式发出） |
| `question.answered` | 提问的会话 | **强制实时通知**，答案来自账户内的人工入口 |
| `question.expired` | 提问的会话 | 由 Timer 在 deadline 到期时产生 |
| `question.return_failed` | 人 | 提问的会话已结束或不可达；**不自动改为新开会话**，与现有约定一致 |

**变体**：`kind: question | approval`。`approval` 只有批准和拒绝两个选项，可以附带说明，与 HumanLayer 的审批卡片相当。

**所需能力**：订阅服务接口、人作为接收者（推送给人）、回答写入入口（Mac App 与 Web）、调度器、IM App 的卡片回调事件（可选）。

**Agent 用法**：

```text
amg_ask {question:"生产回滚到 v0.9.1？", kind:"approval", detail, deadline:"30m"}
  → 返回 question_id → 继续做别的事，或 amg_wait
  → question.answered 通知 → amg_open 读取答案与说明
```

**场景**：多个沙盒会话集中向你提问；夜间值守 Agent 请求生产操作审批；OPC 场景中报价发出前请你确认。

### 3.5 Watch（新增，即原型中“记事本 / 等待项”的正式化）

**定位**：Agent 声明一个期待，条件成立时只唤醒一次，承接 P6。目的是在等待期间把 N 条中间事件压缩成一次唤醒。

**资源**：`watch {id, owner, all | any: [{app, filters}], per_object_key?, deadline?, target}`。

**事件**：

- `watch.satisfied`：附带满足条件的各条事件 ID；
- `watch.expired`：到期时仍未满足，**附带当前各条件的最新状态**；
- 可选的 `watch.changed`：只在某个条件由满足变为不满足时产生，例如 CI 先绿后红。

**关键规则**：

- Watch 是**派生 App**：它消费其他 App 的事件，读取范围与 owner 在账户内能订阅的范围相同；受保护的 App（如具名 Inbox）仍需对应凭据。
- 按平台对象（合并键）维护“最新状态”，例如 PR #12 当前 CI 状态与 review 状态。

**所需能力**：Core 派生消费（新）、按对象的最新状态表（新）、调度器、订阅服务接口、`AppToolCatalog`。

**Agent 用法**：

```text
amg_watch_create {all:[
    {app:"github", filters:[{path:"data.pull_request.number",op:"eq",value:12},{path:"type",op:"eq",value:"check_suite.completed"},{path:"data.check_suite.conclusion",op:"eq",value:"success"}]},
    {app:"github", filters:[…review approved…]}
  ], deadline:"18:00"}
→ 只在“CI 绿且 review 通过”时唤醒一次；到 18:00 仍未满足则收到 expired 及当前状态
```

**场景**：“PR #12 CI 绿且 review 通过后再合并”；“客户确认交付范围且付款到账后开始交付”；“等同事补充周报，周五还没补就提醒”（Watch 加 deadline）。

**取舍**：Watch 最复杂，可以分两步做。第一步只支持单条件加 deadline，本质上是“订阅 + Timer + 到期取消”的组合，已经覆盖大部分等待场景；第二步再做多条件组合。

### 3.6 System（新增）

**定位**：AMG 自身的生命周期事件，承接 P7，供协调者 Agent、人和运维 Skill 使用。

**事件**：`session.registered`、`session.ended`、`trigger.started`、`trigger.failed`、`trigger.unknown`、`runtime.online`、`runtime.offline`、`plugin.error`、`source.disconnected`（三方长连接断开）。

**关键规则**：账户内都可以订阅。App 默认的过滤条件是**与自己相关的**事件，即自己的 `owner_id`、自己发起的 trigger、自己派出的 Task，避免被无关事件打扰；这属于默认值，不是权限控制。

**所需能力**：Core 生命周期事件发布（新）。

**Agent 用法**：协调者订阅自己 worker 的 `session.ended`，与 Task 状态对照，判断任务是“完成后退出”还是“没做完就退出”；`amg-ops` Skill 读取 `runtime.offline`、`plugin.error` 进行排障。

**场景**：原型中 Inbox 旅程里“worker 退出后外部投递”的协调；Runtime 离线时推送提醒给你；三方长连接断开时提醒你重新授权。

### 3.7 Ingest（内置入口，替代原来的“Webhook 应用”）

**定位**：外部系统推送的统一入口。它不是事件的最终归属，事件识别成功后归入对应的三方 App；未识别的保留在 Ingest 里，并带上来源验证结果。

**资源**：`endpoint {id, url, verify: none | hmac | provider, secret}`，每个端点有自己的 URL 和 secret。

**关键规则**：

- 每条事件带 `source.verified`。~~三方 App 可以声明“只接受已验证来源的事件触发 `new-session`”~~ —— **2026-10-27 已废弃**：验签只记录事实，是否拉起新会话由订阅规则决定，不引入 App 侧 verified 门禁（`d8209dc`，决议见 `.amg/decisions.tsv`）。
- ~~签名校验需要原始请求体，因此由 Core 在 Ingest 层完成，校验算法由插件声明，例如 GitHub 的 `X-Hub-Signature-256`、Linear 的签名头。~~ **2026-10-27 下撤**：入站验签按用户要求整体撤除，`/webhook` 不验签；签名头仍作为凭据头在识别前剥掉。本节其余内容保留为设计记录，`source.verified` 字段本身保留。

**所需能力**：账户凭据保险箱（保存端点 secret）、插件的 `recognize` 接口（已有）。~~签名声明（新）~~（2026-10-27 下撤，不实施）。

**场景**：GitHub、Linear 的 Webhook（为现有两个 App 补上签名校验）；没有专属插件的 APM 或脚本推送原始 JSON；Hookdeck 转发。

## 4. 三方 App

### 4.1 GitHub、Linear（现有，补充）

- 补充事件类型：`review_requested`、`mention`、`assigned`，并支持“与我有关”的过滤（`data.requested_reviewer.login eq <me>`），覆盖“帮我盯 Review”这类场景。
- 通过 Ingest 校验签名（2026-10-27 下撤：网关不验签，签名头在识别前被剥掉）。
- 合并键继续按 PR 或 issue 维护最新状态，作为 Watch 的输入。
- 操作仍然通过 `gh`、Linear 自己的 MCP 或 CLI 完成，AMG 不提供写操作。

### 4.2 IM 群聊（飞书 / Slack / 企业微信 / Discord / Telegram）

这是“像 OpenClaw、Hermes 一样的原生助手”体验的核心。

| 项目 | 设计 |
| --- | --- |
| 事件 | `message.mention`（@bot）、`message.received`（只限被监听的群）、`thread.reply`、`card.action`（卡片按钮回调，承接 Ask 的答案） |
| 来源 | **优先使用长连接**（飞书事件长连接、Slack Socket Mode），**不需要公网入口**，适合个人 tailnet 部署；Webhook 作为备选，经 Ingest 进入 |
| 可订阅字段 | `chat_id`、`thread_id`、`sender`、`mentions_bot`、`chat_type` |
| 合并键 | 按 thread 合并，同一线程的新消息替换旧通知 |
| 保护 | 唤醒预算与 digest：被监听但未 @ 的群默认只累积红点，或每 N 分钟汇总一次 |
| 下游行为 | Ask 的 IM 通道：把 `question.asked` 渲染成卡片发到指定会话 |
| 不做 | 发消息、回复：由 Agent 使用 `lark-cli`、Slack MCP 完成 |

**所需能力**：Core 长连接 EventSource（新）、账户凭据保险箱（bot 凭据）、唤醒预算与 digest、过滤操作扩展（见 §5）。

**Agent 用法**：

```text
助手模式：Agent 身份订阅 {app:"lark", filters:[mentions_bot eq true], mode:"new-session"}
          → 每次被 @ 新开会话 → amg_open 读取原消息与上下文 → 用 lark-cli 回复
旁听模式：会话订阅 {app:"lark", filters:[chat_id in [...]]}，默认静默红点或每小时 digest
```

**场景**：群聊里 @ 助手；客户群里有人询问企业版价格；同事在群里补充周报。

### 4.3 邮件（Gmail / IMAP）

- 事件：`message.received`，可按 `from`、`label`、`thread_id` 过滤；概要取主题与摘要。
- 来源：Gmail push，或 IMAP IDLE 长连接。
- 场景：OPC 场景中“客户发来报价反馈”“客户确认了交付范围”。

### 4.4 告警与错误（Sentry / Alertmanager / Grafana / Datadog / PagerDuty）

- 事件：`issue.created`、`issue.regressed`、`issue.resolved`、`alert.firing`、`alert.resolved`。
- **合并键使用告警指纹**，`resolved` 替换 `firing` 的通知，Agent 回来时看到的是当前状态。
- 可按 `severity`、`project`、`environment` 过滤，需要 `gte` 类操作。
- 默认组合：`new-session` 交给值守 Agent，并配置唤醒预算，防止告警风暴变成会话风暴。
- 场景：生产错误出现后，值守 Agent 新开会话定位并提 PR；告警恢复后通知自动替换。

### 4.5 部署（Vercel / Cloudflare 等）

- 事件：`deployment.failed`、`deployment.ready`，按项目和环境合并。
- 场景：原型里的“taco 预览部署失败”“生产部署失败”。

### 4.6 业务信号（Stripe / X / 日历）

- Stripe：`payment.succeeded`、`invoice.overdue`，对应“客户付款已到账”。
- X：mention、reply，通常没有推送，靠轮询，依赖 §4.7。
- 日历：`event.starting`，在会议开始前 N 分钟唤醒 Agent 做会前准备。会前提醒由 Timer 驱动，日历 App 负责同步日程。

### 4.7 通用轮询（官方插件）

- 定期调用 URL、RSS 或 API，用 JSON 路径比较前后结果，有变化时产生 `changed` 事件。
- 依赖 Timer，可以为没有 Webhook 的平台（X、部分 SaaS）补上事件源。
- 这类插件声明调度周期，由 Core 统一执行，插件不自己起定时器。

## 5. Core 能力清单

| Core 能力 | 现状 | 依赖它的 App |
| --- | --- | --- |
| C1 账户认证（credential 绑定，`source.authenticated`）与 App 凭据、设置保险箱 | 部分：有 `management.key`、Inbox token 存放于 App 私有目录 | 全部 |
| C1b 交付模式声明与订阅服务接口（App 代调用方订阅） | 部分：两种模式已有，Inbox 的模式限制是单独写死的 | Task、Timer、Ask、Watch |
| C2 关联字段 `correlation_id`、`reply_to`（写入信封） | 无 | Inbox、Task、Ask、未来的 A2A |
| C3 调度器（持久化、错过补发一次、上限） | 无 | Timer、Task、Ask、Watch 的 deadline，digest，轮询 |
| C4 系统生命周期事件 | 无（状态有，但不发布事件） | System、Task（orphaned） |
| C5 派生消费与按对象的最新状态 | 无 | Watch |
| C6 人作为接收者与回答写入 | 无（界面只读） | Ask、System 推送 |
| C7 长连接与轮询型 EventSource | SDK 列出了 `EventSource`，实际只有 Webhook 识别 | IM、邮件、轮询 |
| C8 投递策略：唤醒预算、digest、免打扰时段 | 只有去重与合并键 | IM、告警及所有高频来源 |
| 补充：过滤操作 `exists`、`gte`/`lte`、`prefix` | 只有 `eq`、`in` | 告警 severity、IM 关键字前缀、邮件发件域名 |

## 6. 组合起来的五个旅程

**J1 跨 Harness 派活（第 5 点）**：你在 Claude Code 里说“让 Codex review 这个 PR”。Claude Code 调用 `amg_task_create` 发给 `agent.codex-reviewer`，该身份有 `new-session` 订阅，于是新开 Codex 会话。Codex 完成后调用 `amg_task_update completed`，Claude Code 下一轮看到红点，或通过 `amg_wait` 拿到回执。如果 Codex 会话中途崩溃，System 事件推导出 `task.orphaned`；如果 2 小时内没有结果，Timer 产生 `task.expired`。

**J2 群聊助手（第 5 点的监听场景）**：飞书长连接收到 @助手 的消息，按订阅新开 OMP 会话。Agent 调用 `amg_open` 读取消息，查资料后用 `lark-cli` 回复。遇到需要你拍板的事项就调用 `amg_ask`，问题以卡片形式发到你的飞书，你点击“批准”后，`card.action` 转换为 `question.answered`，回到原会话。

**J3 生产告警值守**：Sentry 产生 `issue.regressed`，新开值守会话。值守 Agent 定位问题后，把修复派给另一个 Agent（Task），再用 Watch 等待“修复 PR 的 CI 变绿”加“Sentry issue resolved”两个条件，满足后汇报给你。整个过程中，告警风暴受唤醒预算限制。

**J4 OPC 客户跟进**：邮件 App 收到“客户确认范围”，Stripe 收到“付款到账”。Watch 在两者都满足时唤醒 WorkBuddy 开始交付；如果 3 天内客户没有回复报价，Watch 到期产生 `watch.expired`，唤醒 Agent 起草跟进邮件。

**J5 没有 loop 能力的 Harness（第 6 点）**：Agent 调用 `amg_timer_set +30m` 后结束本轮。30 分钟后，通知注入当前会话，或者 Agent 在下一轮看到红点，然后调用 `amg_app github` 查看最新的合并键状态。这个过程中只在必要时花 token。

## 7. 优先级与里程碑

标记沿用调研报告：🔴 重要且紧急 · 🟠 重要不紧急 · 🟡 紧急不重要 · ⚪ 不紧急不重要。

| 里程碑 | 内容 | 优先级 | 理由 |
| --- | --- | --- | --- |
| A 地基 | C1 账户认证与 App 凭据保险箱 | 🔴 | 多机部署的前提；模型简单，工作量小 |
| | C1b 交付模式声明与订阅服务接口 | 🔴 | Task、Timer、Ask、Watch 都通过它代调用方订阅 |
| | C2 关联字段，Inbox 隐式地址与发送方可信度 | 🔴 | 替代 Agent 消息，直接支撑第 7 点 |
| | C3 调度器与 Timer App | 🔴 | 工作量小、收益大，Task、Ask、Watch 都要用 |
| | C4 System 生命周期事件 | 🔴 | Task 区分“完成”与“退出”的依据 |
| B 协作 | Task App | 🔴 | 第 5 点“像 subagent 一样”的核心 |
| | Ingest 与 GitHub、Linear 签名校验 | 🟠 | 自主运作之前必须完成 |
| | C8 唤醒预算 | 🟠 | 接入监听类来源之前必须完成 |
| C 人与监听 | Ask App（Mac App 与 Web 回答入口） | 🟠 | 已规划的目标场景 |
| | C7 长连接 EventSource 与飞书 IM App（含卡片回调） | 🟠 | 原生助手体验；本机已有 `lark-cli` |
| | Sentry 告警 App（由 example 升级）与过滤操作扩展 | 🟠 | 值守场景 |
| D 进阶 | Watch App 第一步（单条件加 deadline） | 🟠 | 可由订阅与 Timer 组合实现 |
| | digest 投递 | 🟠 | 群聊旁听 |
| | 邮件、部署、Stripe、通用轮询 | ⚪ | 按真实用户需求逐个添加 |
| E 对话 | Watch 多条件组合；基于 Inbox 与 `correlation_id` 的 A2A 对话 | ⚪ | 按你的计划放到后面 |

## 8. 与现有文档的冲突点（需要你决策）

1. **Agent 消息 App 取消**：直达投递改由 Inbox 隐式地址承担，频道改由具名 Inbox 承担。这会影响 interfaces.md 中“内置 Agent 消息”与“每个会话默认订阅发给自己的直达消息”两处。
2. **定时任务**：interfaces.md 写的是“首版不做，多数 Agent 已在内部实现”。本设计把 Timer 列为地基，理由是没有 loop 能力的 Harness、deadline 和 digest 都依赖它。
3. **界面只读**：Ask 需要人在界面上回答问题，是三页只读原则的第一个例外，可以限定为“只能回答挂起的问题”。
4. **管理凭据的区分**：账户模型下 `management.key` 成为账户 credential，“管理凭据不能替代 Inbox token”这条规则改由 Inbox App 自己保留或放宽。
