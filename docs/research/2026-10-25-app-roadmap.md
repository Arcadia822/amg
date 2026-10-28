---
title: AMG App 体系、缺口、架构改动与里程碑（整合版）
---
# AMG App 体系、缺口、架构改动与里程碑（整合版）

状态：2026-10-25 用户同意架构评估后的规划调整，并要求产出实施契约。2026-10-26 更新：Task 契约的推荐行为 T1–T7 已由用户确认采用；Core App 存储方向（FAC-56，M5，阻塞 FAC-20 / FAC-21 / FAC-33）已明确；ctx 的 D1/D2 按推荐作为实现方案、按行为验收，D3/D4 与已确认的窄范围交付事实查询、准备资源清理（T5/T7）是同一能力，随 M7 后端与 SDK 实施。本文记录已确认的方向、范围、依赖与验收目标，不代表功能已经实现，Task 端到端仍待功能验收。

实施设计以 [App ctx 与 Plugin SDK 契约](../development/app-context-contract.md)、[Task 契约](../development/task-contract.md) 与 [App 存储契约](../development/app-storage-contract.md) 为评审入口。Task 推荐行为已确认；ctx D1/D2 按实现方案推进；D3/D4 与已确认的 T5/T7 为同一能力，随 M7 后端与 SDK 实施。

**交付状态（2026-10-27，主线 `6f4c015`）**：M5 至 M10 的规划范围已全部交付并入主线（M5：FAC-18 `92db854`、FAC-19 `443a069`、FAC-20 `9fde702`、FAC-21 `1943ec3`、FAC-22 `5c1f4e1`、FAC-23 `c5de8b8`、FAC-56 `77916e1`；M6：FAC-24～FAC-30；M7：FAC-31 `0a48dbd`、FAC-32 `abf2517`、FAC-33 `9199bc9`、FAC-34 `9b72494`、FAC-35 `2596b9b`、FAC-54 `59824fc`、FAC-55 `ed3693f`；M8：FAC-36～FAC-39；M9：FAC-41 `55f545b`、FAC-42 `9beccf2`、FAC-43 `6f4c015`、FAC-44 `9125c04`；M10：FAC-46 `3a95753`、FAC-47 `fd14d8f`、FAC-48 `a276c91`、FAC-50 `4af7309`、FAC-51 `f084097`）。M9 的 FAC-43 飞书渠道以假飞书平台完成验收并合入主线，真实租户未验证。**2026-10-27 补记**：FAC-35 的入站签名门禁已按用户要求整体下撤（声明、编译校验、`/webhook` 验签与拒绝映射、`webhook_secret` 凭据、`signature_invalid` 原因一并删除）。平台验签属延后事项，不是已实施事实；下文相关段落保留为本轮之前的设计与交付记录。

FAC-56 对 FAC-20 / FAC-21 / FAC-33 的阻塞关系已按实施顺序解除：`pkg/model` 与 `internal/storage` 的存储抽象先落地，再接 ctx、SDK 与 Task；文本中「阻塞」保留为当时的实施顺序记录。`source.verified` 只作事实记录（`/webhook` 恒为 `false`，App 不可自升），不作为 `new-session` 的启动前置，本轮也不新增 Origin 字段或接入层门禁（`d8209dc`）；2026-10-27 的撤除后不再存在入站验签环节。Vercel（FAC-48）、Sentry（FAC-44）与飞书（FAC-43）的真实平台凭据与租户链路均未验证，合入与假平台或 SDK 级验收不等同平台通过；FAC-33 的真实 Codex Runtime 端到端以 FAC-55 验收记录为准。FAC-45、FAC-49 与 FAC-52 按用户 2026-10-26 决定暂缓。模型层统一为 `pkg/model`，下文出现的历史路径以该结构为准。下文 §1 至 §7 保留规划原文、依据与决策记录，当前状态以本段为准。

**2026-10-27 补记**：FAC-50 的客户端离线发件箱、操作回执端点（`GET /api/v1/operations/receipt`）与 `amg outbox` 命令按用户决定整体移除，传输操作身份与在线去重保留；下文 §1 至 §7 中「客户端离线发件箱」相关规划项只作历史记录，当前能力与边界以 [产品 Roadmap](../Roadmap.md) 与 [接口语义](../interfaces.md) 为准。

本文取代以下两份文档中的里程碑与建议，那两份只保留作依据和细节参考：

- [同类 infra 调研](2026-10-25-infra-benchmark.md)：部署拓扑、安装旅程、CLI 与插件分发；
- [App 体系设计](2026-10-25-app-design.md)：Inbox、Task、Timer 及三方 App 的事件、用法与场景。该文中 Ask、Watch、System、Ingest 四节已被本文 §1 的 P5～P8 推翻。

代码事实依据：规划撰写时为本仓库 `4a83bea`；交付状态见上段（`9199bc9`）。

## 1. 设计原则

### 1.1 本轮已确认

| # | 原则 | 含义 |
| --- | --- | --- |
| P1 | **暂不做鉴权** | 能连上网关的请求都有全局权限，连上即视为“已登录设备”；安全边界完全由网络决定（本机回环、tailnet 或内网），Hub 不得暴露到公网。`owner_id` 保持现有机制。Inbox token 规则保留为 Inbox App 自身规则。日后需要鉴权时重新立项（FAC-18；FAC-53、FAC-40 已取消） |
| P2 | **交付模式由 Core 提供，App 选择** | `in-session` 和 `new-session` 是 Core 的底座能力，App 声明自己支持哪些、默认用哪个 |
| P3 | **订阅是唯一的交付方式** | App 的工具可以替调用方创建订阅，但订阅仍然归属调用方，在界面上可见、可以取消 |
| P4 | **Inbox 只收消息** | 相当于短信收件箱，只支持 `in-session`，不拉起会话。“收到就新开会话处理”由 Task 负责 |
| P5 | **没有独立的 Ask App** | 向人提问由各渠道 App（飞书、Slack、Discord 等）各自实现。AMG 提供一个系统工具，让 Agent 通过任一支持提问的渠道 App 发问。目前没有明确的“Agent 问 Agent”场景，Agent 之间派活用 Task |
| P6 | **不新增 Watch** | 监听任意 App 的事件由 `amg_subscribe` 完成。多条件等待由 Agent 根据合并键给出的最新状态判断。Timer App 交付后，Agent 可组合订阅、定截止时间和取消订阅；M7 Core 调度器不自动提供 Agent 定时工具，因此 M10 前这项通用截止等待组合尚未交付。只有实际使用证明组合方式不便时，才考虑订阅可选字段 `once` 和 `deadline` |
| P7 | **没有 System App** | 跟踪 worker 的任务是否结束属于 Task 的职责。Core 没有 worker、任务这类概念，只通过内部钩子把会话生命周期告诉 App。Runtime 离线、插件出错等运维信息走 `doctor` 和管理界面，不作为事件发出 |
| P9 | **agent_message 视为 Chat App，以后再做** | 直达消息并入 Inbox 默认地址；Agent 之间的会话消息与频道（含层级通配）随 Chat App 一起设计。2026-10-26 用户决定暂缓：本轮（M10）不实现 Chat App 与 A2A 对话，见 §5 M10 与决策记录 10 |
| P10 | **调度器是底座，Timer App 往后放** | Core 调度器服务截止时间、汇总窗口与轮询；面向 Agent 的 Timer App 暂无明确场景，放到 M10 |
| P11 | **插件不直接调用 Core** | Core 通过 ctx 向 App 暴露封装的能力，外部插件经 Plugin SDK 使用相同语义。M5 完整交付发布本 App 事件与代当前调用方订阅。定时与生命周期能力随 M7 后端和 SDK 同时交付，不提前暴露不可用方法，不冻结未来全部签名。产品未上线，直接迁移协议和现有插件，不保留兼容层 |
| P8 | **Webhook 是 server 自带的入站 endpoint，不是 App** | 三方 webhook 转发进来的请求由 Core 入站层交给插件识别，识别成功的归入对应 App；没有插件认领的、或认出后没通过 Schema 校验的请求，进入内置 App **Unrecognized** 供人和 Agent 调试查看。不做单独的 Ingest App |

### 1.2 沿用的既有原则

- 网关不运行 Harness，新会话只能由 Runtime 插件创建。
- 保存事件、生成概要都不调用模型，详情由 Agent 按需读取（渐进式披露）。
- 业务操作走各平台自己的 MCP 或 CLI。
- 字段和接口以实现为准，文档是派生的说明。

### 1.3 分层

| 层 | 包含 | 原则 |
| --- | --- | --- |
| **Core 底座** | hello 探测、凭据保险箱、入站转发、交付模式、订阅、调度器、App 生命周期钩子、投递保护、过滤 | 不带业务概念 |
| **系统工具** | `amg_apps`、`amg_app`、`amg_open`、`amg_clear`、`amg_wait`、`amg_subscribe` 等现有工具，新增 **`amg_ask`** | 作用于任意 App，与具体 App 无关 |
| **内置 App** | Inbox、Task、Unrecognized（Timer 放到 M10；Chat 由用户暂缓，本轮不做） | 各有自己的资源和语义 |
| **三方 App** | GitHub、Linear，以及渠道类、告警类等 | 由插件提供；渠道类 App 可以选择实现 Ask 能力 |

## 2. App 清单

### 2.1 内置 App

| App | 定位 | `in-session` | `new-session` | 默认 | 状态 |
| --- | --- | --- | --- | --- | --- |
| **Inbox** | 短信收件箱。默认地址 `session.<id>`、`agent.<owner>` 接收直达消息；具名 Inbox 用 token 对外公布地址，可以有多个订阅者 | ✓ | ✗ | 红点 | 改造：增加默认地址，回复地址由 Core 自动填写。2026-10-27 已交付（FAC-22 `5c1f4e1`） |
| **Task** | Agent 之间派活与回执。接收方先登记自己的 Task 订阅，工具只代发起方建回执订阅。Task 自己维护业务状态与执行会话绑定，根据明确的会话结束事实产生 `task.orphaned` | ✓ | ✓（`assigned`） | 匹配接收方规则时由 Runtime 新开会话；回执走通知 | M7；状态、回执与清理方案已确认（Task 契约 §8，T1–T7），存储经 Core 抽象（FAC-56，M5）。2026-10-27 已交付（FAC-33 `9199bc9`） |
| **Timer** | 面向 Agent 的定时唤醒，基于 Core 调度器 | ✓ | ✓ | 通知 | M10，按需（P10）。2026-10-27 已交付（FAC-51 `f084097`） |
| **Chat** | Agent 之间的会话消息与频道 | 待设计 | 待设计 | 待设计 | M10 候选（P9）；2026-10-26 用户暂缓，本轮不实现 |
| **Unrecognized**（未识别事件） | 入站 endpoint 收到、但没有插件认领的请求；以及插件认出了、但没通过 Schema 校验的请求（附失败原因）。按原样保留请求头和正文，敏感头照常脱敏；人可以在 Pad 中查看，Agent 可以用 `amg_app` / `amg_open` 查看，用于调试 | ✓ | ✗（未识别也未验证的请求不能触发新会话） | 红点 | 由现有 `webhook` App 改名并收窄。2026-10-27 已交付（FAC-23 `c5de8b8`） |

**移除现有的 `agent_message` 内置 App**（`internal/plugin/builtin.go`），原有职责拆分如下：

- 直达消息 → Inbox 默认地址；
- 频道与层级通配 → 原计划归 M10 Chat App；2026-10-26 用户暂缓，本轮不实现。具名 Inbox 可有多个订阅者，但不因此提供完整频道或对话模型；
- 派活 → Task。

**现有的 `webhook` 内置 App 一分为二**（见 P8 和 §4 的 A14）：入站能力变成 server 自带的 endpoint `POST /webhook`，留存未识别请求的职责交给 Unrecognized App。

### 2.2 三方 App（插件）

| App | 典型事件 | 来源 | 实现 Ask 能力 | 状态 |
| --- | --- | --- | --- | --- |
| **GitHub** | PR、CI、review、评论，补充 `review_requested`、`mention` | 入站转发，加签名校验 | — | 已有，需补充 |
| **Linear** | issue 状态、评论、分配 | 入站转发，加签名校验 | — | 已有，需补充 |
| **飞书**（第一个渠道 App） | 被 @、群消息、线程回复、卡片按钮回调 | **长连接**，不需要公网入口 | ✓ 发问题卡片，用卡片回调或线程回复接收答案 | 新增 |
| Slack、Discord 等渠道 | 同上 | Socket Mode 或 Gateway 长连接 | ✓ | 后续 |
| **Sentry**（第一个告警 App） | issue 新建、回归、解决（按指纹合并） | 入站转发 | — | 新增（由 `examples/plugins/sentry_app` 升级） |
| **Vercel**（第一个部署 App，FAC-48） | `deployment.ready`、`deployment.failed`，按项目与环境合并 | 入站转发，加签名校验 | — | 后续 |

### 2.3 新的系统工具

**`amg_ask`：通过某个渠道 App 向人提问**

- 入参：`app`（例如 `lark`）、`target`（群、私聊或线程）、`question`、可选的 `options`、`deadline`。
- 只能用于声明了 Ask 能力的渠道 App。具体怎么发、怎么收答案，都由该 App 自己实现。
- Core 负责三件事：
  1. 通过订阅服务，替提问会话建一条 `in-session` 订阅，并强制开启通知；
  2. 用 `correlation_id` 把答案事件关联回原问题；
  3. 用调度器处理到期。
- 提问的会话已经结束时，答案作为渠道事件照常保存，但**不会自动新开会话**。

## 3. 当前缺口

本节记录 2026-10-25 撰写时的代码事实，用于说明改动来源；其中已解决项的状态见文首「交付状态」段，不再逐行回填。

### 3.1 Core 底座

| 缺口 | 现状（代码事实，2026-10-25） | 影响 |
| --- | --- | --- |
| 探测与网络边界 | 没有 hello 接口；非 loopback 监听没有无鉴权提示；现有资源凭据查看与关闭接口仍依赖 `management.key` | M5 需撤除全局管理门禁及 CLI、Mac 壳的依赖，保留 Inbox App 自身的接收 token 规则 |
| 凭据与设置保险箱 | 插件靠环境变量拿凭据（例如 `SLACK_WEBHOOK_URL`） | 签名 secret、bot token 没有统一的保存和吊销入口 |
| 交付模式声明 | `model.App` 没有模式字段；Inbox 拒绝 `new-session` 的逻辑写在它自己的授权代码里（依据 `AppAccessRequest.Mode`） | 规则分散在各 App，Core 无法统一校验，界面也无法展示 |
| App 替调用方订阅 | `CallAppTool(ctx, name, args)` 拿不到创建订阅的接口 | Task、Timer、`amg_ask` 都无法实现 |
| 插件协议单向 | stdio JSON-RPC 只有 Core 调插件，插件不能主动推送事件，也不能回调 Core | 长连接、轮询类来源做不了；外部插件也无法替调用方订阅 |
| 关联字段 | 事件信封里没有 `correlation_id`、`reply_to` | 任务和回执、问题和答案都关联不上；Inbox 收到消息后不知道回给谁 |
| 调度器 | 没有 | Timer、截止时间、汇总投递、轮询都缺少基础 |
| App 生命周期钩子 | 会话状态已经入库，但 App 拿不到会话结束等通知 | Task 无法判断接收方是否“没做完就退出” |
| 投递保护 | 只有去重和合并键 | 群聊或告警刷屏时会出现唤醒风暴 |
| 过滤操作 | 只有 `eq`、`in`（`internal/core/filter.go`） | 表达不了告警级别、前缀匹配之类的条件 |
| 入站签名校验 | `POST /webhook` 不校验签名，来源一律标为未验证 | Agent 收到事件后无法判断能否据此行动（2026-10-27 决定延后：本轮按用户要求下撤 FAC-35，不实施入站验签） |

### 3.2 接入与分发

- 缺面向 Agent 的安装 Skill（`SKILL.md`）。
- 缺 `amg doctor` 和 `/api/v1/hello`。
- Harness 能力只记录在 Markdown 里，没有机器可读的注册表。
- 缺 Claude Code 原生插件，目前只能用 `amg connect` 生成的 MCP 配置。
- 缺 `amg setup/unsetup`。
- 缺行为 Skill 和运维 Skill。
- 当前隔离二进制暴露 14 个工具；工具精简以完整安装、发现、读取和订阅旅程可用为依据。

### 3.3 部署

- 远端接入只需指向 Hub 地址，但缺少对应的 setup 参数与网络边界说明。
- 缺服务器打包：Linux 构建、systemd、Docker，以及数据目录的约定。
- 远端执行依赖 Hub 经 Tern/SSH 主动连过去，链路脆弱。
- 现有 Tern 与 Herdr Runtime 均仅声明支持 OMP。FAC-33 的 Codex 新会话验收缺少目标 Runtime 启动适配依赖；Codex MCP 接入不能替代该能力。

## 4. 架构改动

| 编号 | 改动 | 涉及 | 说明 |
| --- | --- | --- | --- |
| A1 | **hello 探测与无鉴权迁移** | `internal/api/server.go`、`cmd/amg`、Mac 宿主 | 新增 `GET /api/v1/hello`（name、version、protocol、mode），展示已连接会话；非 loopback 监听输出可信网络提示。撤除现有 `management.key` 生成、全局管理门禁及客户端传递，不新增账户。Inbox App token 校验和请求作用域保留 |
| A2 | ~~来源标记 `authenticated`~~（随不做鉴权取消） | — | 保留现有的平台签名结果 `verified` |
| A3 | **凭据与设置保险箱** | FAC-34 主密钥（同目录 `<data-dir>/vault.key`，0600）、独立 CoreVault capability、插件清单 | 插件在清单里声明 `credentials[]`、`settings[]`；Core 加密保存并下发给插件，在管理界面提供查看和吊销。方向（2026-10-26 用户已定）：同目录主密钥 `vault.key` 以 0600 保存，整组备份含密钥，需按 secret 保管；CoreVault 是独立 capability，普通 state 读写与 `Read` 不得返回 credential。实现由 FAC-34 负责，实现记录以 docs/development/implementation-contract.md 为准；未通过功能验收前不宣称已支持。Inbox token 是 App 自己签发的资源凭据，仍由 App 自己保存 |
| A4 | **交付模式声明** | `model.App`、`internal/core/service.go` | `App` 增加 `delivery` 字段：支持的模式（可以按事件类型声明）、默认模式、默认是否通知；创建订阅时由 Core 统一校验。删掉 Inbox 授权代码里单独的模式判断 |
| A5 | **App 上下文 API（ctx）** | `model.AppToolCatalog`、Core | M5 提供本 App 发布与代当前调用方订阅，记录 `created_by_app`、可见可取消。工具调用 scope 与后台 App scope 分开，后台不能留存调用方权限。定时和生命周期随 M7 实现。契约见 FAC-20 |
| A6 | **插件 SDK 的 ctx API** | `internal/plugin/host.go`、Plugin SDK | 外部插件与内置 App 使用相同能力语义。双向 RPC 区分请求、响应与主动事件，工具处理中 ctx 调用和必要的同插件规范化、授权回调必须能完成。按进程代际隔离迟到响应；协议直接迁移，示例插件同步更新。契约见 FAC-21 |
| A7 | **信封关联字段** | `model.Event` | 增加 `correlation_id`、`reply_to`。**`amg_send` 的五个入参不变**：Inbox 的回复地址由 Core 自动填成发送方的默认地址；关联 ID 由 Task、`amg_ask` 等工具填写 |
| A8 | **调度器** | 新增 Core 组件，持久化在 SQLite | 支持某个时刻、固定周期和 cron。停机期间错过的触发，恢复后只补发一次并标记为迟到；每个 owner 有数量和最小间隔上限。供 Timer、截止时间、汇总投递、轮询共用 |
| A9 | **App 生命周期钩子** | Core 会话服务、App SDK | M7 通知会话注册与明确结束事实，提供现有持久会话事实供 Task 对账。钩子失败不阻塞 EndSession；断线、空闲、Hub 重启不推导 ended。Task 解释业务状态，不新建通用可靠生命周期事件平台 |
| A10 | **系统工具 `amg_ask` 与 App 的 Ask 能力接口** | `model` 新增 `AppAsker`，`internal/api/tools.go` | 渠道 App 实现两件事：发出问题，并把收到的答案标上对应的 `correlation_id`。Core 负责路由、强制通知和到期处理。界面保持只读，不新增回答入口 |
| A11 | ~~系统工具 `amg_watch`~~（已取消） | — | 监听继续用 `amg_subscribe`。面向 Agent 的 Timer 交付前，不宣称已提供订阅截止等待组合；不以 Task deadline 替代任意 App 等待 |
| A12 | **投递保护分期** | Core 交付与订阅模型 | M7 完整交付所有 `new-session` 路径的基础启动限额和可见降级，覆盖 Task、GitHub、Linear；不以调度条目数量上限代替启动限额。M9 交付窗口汇总和免打扰，基础限额必须先于渠道与告警上线 |
| A13 | **过滤操作扩展** | `internal/core/filter.go`、Schema 校验 | 新增 `exists`、`gte`、`lte`、`prefix`，仍按严格类型匹配 |
| A14 | **移除 `agent_message`；拆分 webhook 入站与 Unrecognized** | `internal/plugin/builtin.go`、入站层、迁移、工具说明 | 直达消息并入 Inbox 默认地址，频道与通配原计划交给 M10 Chat（2026-10-26 用户暂缓，本轮不做，见决策记录 10）。入站请求经插件识别后归对应 App；未认领、Schema 校验失败的请求归 Unrecognized，并保留脱敏调试信息和失败原因，仅支持 `in-session`。~~M7 验签使用原始请求正文与头，验证后再脱敏存储~~（2026-10-27 下撤，未实施）。历史事件迁移可读，不留长期兼容层 |
| A15 | **Core App 存储抽象（ctx state 读写）** | 新增 Core 组件、Plugin Host ctx 接口、Plugin SDK | Core 拥有持久引擎，App 只经 ctx 读写按 App 命名的 document（初始简单刷盘、引擎可换，FAC-56）。阻塞 FAC-20 / FAC-21 / FAC-33：三者不得自建私有持久层；停用或卸载默认保留数据 |

**依赖关系**：

```text
A3 ──► 签名校验、渠道 bot 凭据
A1 ──► doctor、Claude Code 插件、Hub 远端接入
A4 ──► A5 ──► Task、Timer、amg_ask
A6 ──► 长连接渠道、轮询、外部插件代订阅、外部插件接收 A9 钩子
A7 ──► Inbox 回复、Task、amg_ask
A8 ──► Timer、amg_ask 到期、汇总投递
A9 ──► Task 的 orphaned
A10 ──► 渠道 App 的提问
A12 基础限额 ──► Task、GitHub/Linear 的新会话触发；A12 汇总与免打扰 ──► 渠道与告警 App
A15 ──► A5 / A6 的 ctx state 读写；FAC-56（A15）阻塞 FAC-20、FAC-21、FAC-33
```

Task 还依赖接收方自有订阅、经 Core 存储抽象（A15 / FAC-56，M5）的独立持久状态和 Codex Runtime 启动适配。具体状态与恢复规则见 Task 契约，推荐行为已确认（T1–T7）。

## 5. 里程碑

标记：🔴 重要且紧急 · 🟠 重要不紧急 · 🟡 紧急不重要 · ⚪ 不紧急不重要。“紧急”指它会阻塞开箱旅程、阻塞后续里程碑，或者存在安全风险。

### M5 消息与订阅契约切换

目标：统一当前消息、交付模式与订阅契约，迁移现有调用方和历史数据。后续 Core 能力随真实 App 需求逐步交付，不承诺 Core 永不修改。

| 项 | 改动 | 优先级 |
| --- | --- | --- |
| hello 探测、无鉴权提示与现有全局管理门禁撤除 | A1 | 🔴 |
| 交付模式声明，Inbox 改为声明式 | A4 | 🔴 |
| 完整的 App 发布与代订阅 ctx | A5 | 🔴 |
| Core App 存储抽象与 ctx state 读写，阻塞 FAC-20 / FAC-21 / FAC-33 | A15 | 🔴 |
| 外部 Plugin SDK 与双向调用 | A6 | 🔴 |
| 关联字段、Inbox 默认地址与自动回复地址 | A7 | 🔴 |
| 删除 `agent_message`，拆分 webhook 入站与 Unrecognized | A14 | 🔴 |

验收覆盖现有 smoke 迁移、Inbox 直达与回复、旧事件可读、Unrecognized 失败原因、Inbox 拒绝 `new-session`，以及真实外部插件在工具处理中完成 ctx 发布和代订阅。无鉴权迁移覆盖 CLI、HTTP、MCP 与 Mac 宿主，Inbox token 接收规则继续有效。存储验收：App 读写只经 ctx、无路径与 SQL 暴露，单 document 提交在崩溃后可恢复且无中间态（见 App 存储契约）。

### M6 一句话安装（单机）

doctor、Harness 注册表和安装检测可与 M5 独立部分并行。安装 Skill 与演示必须在 M5 契约切换后完成真实验收。

| 项 | 优先级 |
| --- | --- |
| `amg doctor --json` | 🔴 |
| 安装 Skill 与 README 的 Agent 入口 | 🔴 |
| Harness 注册表 `amg integrations --json` | 🔴 |
| Claude Code 原生插件 | 🔴 |
| `amg setup/unsetup <harness>` | 🔴 |
| 安装结束的真实消息往返 | 🔴 |
| 行为 Skill 与默认工具精简 | 🟠 |

出口条件是在干净环境完成接入、doctor 检查、后台消息投递、Agent 读回与回复，并验证订阅可见可取消。卸载只撤销 AMG 写入内容，保留用户改动并报告漂移。未观察到真实收发，不算完成安装验收。工具数量根据这条旅程决定，不硬性删到六个。

### M7 Task 与恢复语义

| 项 | 依赖 | 优先级 |
| --- | --- | --- |
| Core 调度器，保留单次、周期和 cron 全部范围 | A5、A8 | 🔴 |
| 生命周期钩子与现有会话事实查询，内置和外部 SDK 同步交付 | A5、A6、A9 | 🔴 |
| Task 独立持久状态（经 Core 存储抽象 FAC-56 读写）、回执发布恢复与跨会话查询 | A5、A7、A8、A9、FAC-56（M5） | 🔴 |
| Codex Runtime 启动适配与权威登记（FAC-55） | 通用 Runtime 协议 | 🔴 |
| 所有 `new-session` 路径的基础启动限额与可见降级（FAC-54） | A12 基础部分 | 🔴 |
| App 凭据与设置保险箱 | A3 | 🟠 |
| GitHub、Linear 验签与事件补充 | A3、A14、基础启动限额 | 🟠（2026-10-27 决定延后：验签下撤，事件补充已交付） |

Task 的接收方订阅前提、任务状态与终态竞争、会话绑定、回执归属、状态提交后的发布恢复等推荐行为已由用户确认（T1–T7，见 Task 契约 §8），按确认结论实施。调度回调按至多一次投递，不建独立可靠重投：Task 在启动、读取与生命周期核对持久 deadline 并按需周期核对，漏回调可由此恢复；不为此改动 FAC-31 的投递队列范围，也不新增独立 monitor 引擎。保留 FAC-33 的 Claude Code 发起、真实 Codex 新会话接收并显式完成回执验收，不以 OMP 或 MCP 接入代证；Task 端到端仍待功能验收。验证明确结束产生 `orphaned`、超时与完成竞争、重启后回执恢复和同身份新会话补读。断线、空闲和 Hub 重启都不结束 Session。

~~平台验签仍在 M7 交付，使用原始正文和请求头，验证后再脱敏存储。~~（2026-10-27 下撤：验签按用户要求整体撤除，不实施；签名头仍作为凭据头剥离。）Timer App 留在 M10，M7 不新增面向 Agent 的定时工具。

### M8 Hub 多机接入

| 项 | 优先级 |
| --- | --- |
| 已运行的远端 Harness 会话指向 Hub 接入，明确网络边界 | 🟠 |
| Linux、systemd、Docker 与 data、config、cache 目录契约 | 🟠 |
| 运维 Skill `amg-ops` | 🟠 |
| 安装 Skill 中服务器部署判定 | 🟠 |

验收第二台机器已有会话实际收发、doctor 与 hello 正确识别 Hub，并在界面可见。接入依赖 hello、setup 与 doctor。Hub 仍是单节点、单一权威存储，不新增联邦或状态复制。

只出站连接的远端 Runtime 执行属于 M10 的 `amg host`。若要在 M8 交付，须把 FAC-46 与远端真实启动、入口交互、断线后原请求查询验收一起前移，不凭接入收发宣称远端启动已完成。

### M9 渠道与监听

| 项 | 依赖 | 优先级 |
| --- | --- | --- |
| 汇总投递与免打扰 | A8、M7 基础启动限额 | 🔴 |
| 飞书长连接、被 @ 触发与 Ask 能力，系统工具 `amg_ask` | A3、A6、A10、A12 | 🟠 |
| Sentry 告警 App 与过滤扩展 | A13、A12 | 🟠 |
| Slack、Discord 渠道 App | 飞书旅程已验证 | ⚪ |

验收真实渠道消息、答案关联原问题，以及高频输入下启动次数不超过限额。`amg_ask` 会话结束后保存答案但不拉起新会话。汇总和免打扰只影响交付，不能改写事件、伪造已读或撤回宿主已接受的输入。

### M10 按需扩展

| 项 | 优先级 |
| --- | --- |
| `amg host` 出站连接与 Runtime 反向注册，移除加入链接依赖 | 🟠 |
| 订阅 `once`、`deadline`，仅在真实组合使用证据支持时启动 | ⚪ |
| Timer App（FAC-51） | ⚪ |
| ~~Chat App（FAC-52）与 A2A（FAC-49）共同评审对话模型~~ | 暂缓：用户 2026-10-26 决定本轮不做（见决策记录 10） |
| Vercel 部署 App（FAC-48，只做部署信号） | ⚪ |
| 客户端离线发件箱 | ⚪ |

本轮 M10 的实际实施范围是 FAC-46、FAC-47、FAC-48（只做 Vercel 部署信号）、FAC-50、FAC-51。Chat App（FAC-52）与 A2A 对话（FAC-49）由用户暂缓，两单保留在 Backlog、不指派执行者，也不作为本轮 milestone 的完成阻塞。这两项暂缓只影响会话式频道与多轮对话状态机；Inbox 默认地址的直达消息（FAC-22）、具名 Inbox 的多订阅者，以及 Task 派活与回执（FAC-33）都不受影响，仍按各自 Issue 实施。

Timer 交付前不承诺通用截止等待组合。Chat 和 A2A 原要求先确定共同的对话、关联与历史模型再拆实现；用户 2026-10-26 暂缓后，本轮不做该模型设计，日后按真实需求重新评估时再评审。`amg host` 保持原 Runtime 创建未知时只查询原请求、不自动重发的规则。

### 5.1 优先级与交付顺序

| 类别 | 范围 |
| --- | --- |
| 近期必需 | M5 契约迁移；M6 doctor、注册表、安装、setup 与真实往返；M7 调度器、生命周期、Task、Codex 启动适配和基础启动限额 |
| 按阶段完整交付 | M7 凭据保险箱（平台验签已于 2026-10-27 下撤）；M8 接入与打包；M9 汇总、免打扰和真实渠道 |
| 真实需求触发 | Timer、订阅 once/deadline、其他 App、离线发件箱（Chat、A2A 用户已暂缓，重新评估时另立设计） |

顺序为 M5、M6、M7、M8、M9、M10，按真实依赖并行。Hub 已有会话接入可提前，仍须满足 hello、setup、doctor 和网络边界条件。Core 调度器、Task 存储或协议范围若需缩减，应单独提交范围变更，不因分期默认删掉验收。

## 6. 决策记录

1. ~~频道层级通配是否保留~~ 已确认：agent_message 视为 Chat App 以后再做，通配随 Chat App 设计（P9，FAC-52）。
2. ~~Timer 是否进入 M7~~ 已确认：Core 调度器进入 M7（FAC-31），Timer App 放到 M10（P10，FAC-51）。与 interfaces.md“定时任务首版不做”不冲突。
3. ~~`management.key` 与 Inbox token~~ 已确认：暂不做鉴权，能连上即全局权限、连上即已登录设备，安全边界由网络决定；人打开界面即可查看；Inbox token 规则保留为 Inbox 自身规则（P1）。此前讨论的 AI 账户、key 登录与注册路由暂缓，日后需要时重新立项。
4. ~~插件协议升级~~ 已确认：插件不直接调用 Core，经 ctx 封装的 API 使用 Core 能力；产品未上线，不考虑兼容与升级（P11，FAC-20、FAC-21）。
5. ~~入站转发中插件识别不了的请求怎么处理~~ 已确认：保留在内置 App Unrecognized 中，供人和 Agent 调试查看；认出但未通过 Schema 校验的请求也放进来，并附上失败原因（P8，FAC-23）。
6. 2026-10-25 架构评估调整已获用户同意。M5 收敛为契约切换，M6 以真实安装收发和卸载为门槛，M7 补 Task 恢复、Codex 启动依赖与基础启动限额，M8 区分接入和执行，M9 保留汇总和免打扰。实施契约进入待审设计阶段，未启动功能开发。

7. 2026-10-26 已确认：Task 契约推荐行为 T1–T7 采用；Task 存储经 Core 抽象（FAC-56，M5，阻塞 FAC-20 / FAC-21 / FAC-33），不采用 Task 私有 SQLite；ctx D1/D2 作为实现方案按行为验收，D3/D4 与已确认的 T5/T7 为同一能力，随 M7 实施。Task 端到端待功能验收。

8. 2026-10-26 凭据保险箱方向已定：主密钥为同目录 `<data-dir>/vault.key`（0600），整组备份含密钥，需按 secret 保管；CoreVault 是独立 capability，普通 state 读写不得返回 credential；实现归 FAC-34，未通过功能验收前不宣称已支持（实现记录以 implementation-contract 为准）。

9. 2026-10-26 FAC-48 范围缩小为只做 Vercel 部署信号：`deployment.ready` 与 `deployment.failed` 按项目和环境合并成当前状态，依赖不变，仍是插件协议双向化（FAC-20 / FAC-21）、Core 调度器（FAC-31）与凭据保险箱（FAC-34）。此前同列的邮件（Gmail push / IMAP IDLE）、业务信号（Stripe、X、日历）与通用轮询插件本轮不纳入规划，也不另开替代单；日后按真实用户需求单独立项。Vercel 的接入方式与真实平台凭据（Webhook 签名 secret、访问 token 的项目和团队范围）待定，拿到真实凭据前不启动实现，也不宣称已支持任何部署来源。

10. 2026-10-26 用户决定暂缓 Chat App 与 A2A 对话：「建议先不做，这是要做 Slock 了，比较复杂」。本轮 M10 不实现 FAC-52 与 FAC-49，不做统一 Chat / A2A 领域模型设计。两单保持 Backlog、不指派执行者，不作为本轮 milestone 的完成阻塞项，也不阻塞 FAC-46 / FAC-47 / FAC-48 / FAC-50 / FAC-51。数据与历史不取消、不删除；日后按真实需求重新评估，重新评估时另立设计评审。暂缓只覆盖会话式频道与多轮对话状态机，Inbox 直达消息（FAC-22）、具名 Inbox 多订阅者与 Task 派活回执（FAC-33）继续实施。本轮不产出 Chat / A2A 契约；日后若在本地草拟 `chat-a2a-contract*.md` 一类候选稿，未经用户批准不能作为实施依赖，也不能在 Issue 中当作已确认设计引用。

## 7. 契约与现状的关系

- Chat / A2A 暂缓（决策记录 10），本轮没有对应实施契约；不要把规划期草稿当成已确认设计。
- [App ctx 与 Plugin SDK 实施契约](../development/app-context-contract.md) 定义 M5 与 M7 的能力边界、scope、双向调用和实际验收。新的协议草图须先评审。
- [Task 实施契约](../development/task-contract.md) 定义业务状态、接收订阅、执行会话绑定与回执恢复；推荐行为 T1–T7 已确认，按 §8 实施与验收。
- [App 存储契约](../development/app-storage-contract.md) 定义 Core 存储抽象、ctx state 读写与原子快照后端（FAC-56，M5）。
- [现有实施记录](../development/implementation-contract.md) 与 [Plugin SDK](../development/plugin-sdk.md) 继续描述已实现基线。新契约中的目标行为不能冒充当前能力。

