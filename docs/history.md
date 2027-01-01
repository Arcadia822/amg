# 历史里程碑与验收记录

本文档保存从根目录 `README.md` 迁移出来的历史阶段验收、架构切换与迭代收口记录。当前能力与快速上手请回到 [README](../README.md)，长期有效决策见 [架构与产品决策记录](decisions.md)。

> 注：以下各条记录均只反映对应日期与提交快照下的实测事实，不自动等同于后续改动后的最新状态。

## 2027-01-02：`v0.4.0` 发布里程碑

- **可读资源 ID、`error_detail`、`trace` 与 6 层诊断**：`agent`/`inbox`/`group`/`dm`/`task`/`timer`/`subscription` 支持调用方传入可读 slug 与歧义 fail-closed（`ErrAmbiguous` + `error_detail.candidates`）；新增 `GET /api/v1/trace/{id}`（`amg trace`）、`GET /api/v1/diagnostics/summary`、6 层 `amg doctor`、实时快照 `amg status`（`whoami`）及 `amg up/down/runner/agent/send/task/channels/inbox` CLI。
- **Agent Companion 1v1 DM**：新增固定双方 `pair_key` 单例的 1v1 私聊原语（`HTTP /api/v1/dms*`、`amg_dm_*` MCP 工具、`amg dm` CLI），严格遵循 FAC-52 双方可见隔离与 `Mail Hold` 接管语义，设计见 [Agent DM 设计](development/agent-dm-design.md)。
- **Harness 插件全生命周期管理**：`amg setup` 记录安装版本、产物摘要与目标网关 URL；新增 `amg setup --all`、`--upgrade`、`amg connect --sync-harnesses`、`amg integrations` 漂移展示以及 `amg doctor` Layer 3 `harness.plugins`（`harness.plugin_drift`）检查。
- **单源 Tool Docgen 与事件驱动 SSE**：新增 `amg tools list|describe|docgen --check` 及自动生成的 [内置工具参考](reference/tools.md)；`GET /api/v1/stream` 切换为防抖合并的事件驱动 `event: change` 推送；同步完成 `internal/core/service.go` 与 `scripts/smoke.go` 结构化拆分及安全 CSRF 边界加固。
- **远端 Hub OAuth 2.0 Device Flow（RFC 8628）**：本机 loopback 默认 `auth_mode=none` 保持零鉴权；远端 Hub 支持 `--auth-mode device_oauth`（可选 `--auth-static-token-file`），提供 `/api/v1/auth/device/*`、`/api/v1/auth/tokens*`、`GET /auth/device` 浏览器审批页、`X-AMG-App-Token` 凭据隔离、`amg auth login|pending|approve|deny|tokens|revoke` 及 `amg connect <url>` 自动设备授权与 `0600` 令牌复用（CLI、`amg runner`、所有 Harness 共用）。

## 2026-10-13：M1–M4 首轮基线

- **已定稿选型**：Go 1.27 单模块；进程内嵌 NATS JetStream（`DontListen` + in-process 连接）作为事件正文唯一权威存储，默认有限保留；SQLite 只存索引、订阅修订、事件状态与流检查点；HTTP 基于标准库 `net/http`；Mac 桌面采用 cgo AppKit/WebKit 原生壳（`cmd/amg-mac`）。
- **验收记录**：`make check` 构建、vet 与全模块测试退出 0；`make smoke` **56 pass / 0 fail / 0 skip**，覆盖 GitHub/Linear 入站、会话隔离、详情分页、保留、CLI/两种 MCP、真实 OMP 启动与 `amg_open`/`amg_send`、触发去重及外部插件生命周期。独立插件 focused race 检查通过（5.419s）。`make mac` 打包与 ad-hoc 签名退出 0，产出 `dist/AMG.app`；真实关窗常驻、唤回、页面导航与退出回收均已验证。
- 详见 [smoke](development/smoke.md)、[Mac 宿主](development/mac-host.md)、[Harness 能力记录](development/harness-capabilities.md) 与 [Plugin SDK](development/plugin-sdk.md)。

## 2026-10-16：统一订阅、Inbox 与 Runtime 交付

2026-10-14 授权统一订阅协议（`in-session` / `new-session`）；2026-10-15 批准 Inbox 资源隔离、清红点即已读、实时通知错过不补投以及新会话全部交给外部 Runtime 插件承载。

- **Herdr 临时适配历史基线（2026-10-16）**：`make check` 与 `make mac` 退出 0，完整 `make smoke` 报告 **89 pass / 0 fail / 0 skip**，专用 Inbox transport 40/40，本机及两台远端开发机均跑通全旅程。该记录仅对应当轮 Herdr 适配。
- **Tern Runtime Provider 交付（`examples/plugins/tern_runtime`）**：
  - **Inbox 旅程与接续**：协调会话接收本机/远端外部程序投递；空闲自动唤醒、忙时串行排队 3 条消息、断连漏通知不自发注入且手动分页补取、去重稳定；旧会话结束后新会话携外部 token 普通 `amg_subscribe` 接管 Inbox，旧会话不复活。
  - **本机 Runtime 托管与交互（`tern-local`）**：`new-session` 订阅在创建者结束后由外部事件触发 Tern，权威登记并恰一次 `amg_open` 读取报告、原生 GUI 入口切换与后续上下文交互均通过，取消订阅后会话存活。
  - **远端开发机验证**：两台远端开发机均完成 `new-session` 触发、权威登记、恰一次 `amg_open`、原生 GUI 切换与交互校验（分别记录单次启动 `OMP_SKIP_SETUP=1`、IPv6 `NO_PROXY` 补齐 `[::1]` 以及隔离标准 OMP 二进制等环境前提）。
  - **最终检查与烟测**：`make check` 退出 0（2026-10-17 复测 27.07s）；修复确定性通知 barrier 后，完整 Tern smoke 取得 **90 pass / 0 fail / 0 skip**（开启 `--end-runtime-sessions`；首轮 89/1/0 保留为历史）。
- **边界说明**：历史验收通过记录与当次某台远端机的 SSH 转发故障严格区分；Core 始终保持无具体 Runtime 依赖，Herdr 与 Tern 为平级独立可选插件。

## 2026-10-24：消息与接入改动

- `amg_send` 收敛基础五字段（`format`、`target`、`title`、`content`、`data`），发送身份由当前注册会话取得，业务 KV 保存于消息内容中不覆盖系统字段，重试操作标识通过传输元信息传递。（后续在飞书外发/更新能力落地时扩展了可选渠道字段。）
- `amg connect` 核对登记、探测查询并生成独立 MCP 配置；配置准备完成与宿主实际加载、授权、消息往返分别报告。见 [Agent 接入](development/agent-connect.md)。
- OMP 与 pi 扩展在正常模型请求中附带有节流的未读提示，后台检查不单独唤醒模型。
- Claude Code 原生插件（`plugins/claude/`）并入仓库根目录 `.claude-plugin/marketplace.json` 直接分发；`SessionStart` / `UserPromptSubmit` / `SessionEnd` 上报真实生命周期事实，`Stop` 不作为结束事件。
- Antigravity（`agy`）原生插件（`plugins/agy/`）落地，支持 `SessionStart` / `PreInvocation` 登记与接续、`mcp_config.json` 暴露网关目录。

## 2026-10-26：诊断、生命周期事实、Task 与 App 存储

- **诊断与状态**：`amg doctor --json` 与 `amg status --json` 落地，严格只读，使用稳定状态词与退出码（`0`/`1`/`2`）。见 [诊断与状态](development/doctor.md)。
- **会话生命周期事实（FAC-32）**：Core 在登记与显式结束事务提交后发布 `registered` / `ended` 事实；`subscribers.status` 与 `ended_at` 持久可读；`SubscribeSessionFacts(appID)` 以有界通道（容量 64）通知 App，不阻断 Core 登记与结束。见 [实施契约](development/implementation-contract.md#会话生命周期事实与-app-观察者fac-322026-10-26)。
- **Task App 跨 Agent 派活与回执（FAC-33，`9199bc9`）**：内置 `internal/taskapp` 与 `amg_task_create` / `amg_task_update`，采用单一聚合 document CAS 原子提交与 effect 发布恢复。真实 Tern + OMP 旅程 13/13、Cleanup 定向 race 检查与独立 review 通过。
- **App 存储后端（FAC-56，`77916e1`）**：`pkg/model` 定义 `DocumentStore`，`internal/storage` 实现 `<DataDir>/appstate` 文件快照后端（独占锁、大小写无碰撞编码、`appstate/CEILING` 同步范围持久化、temp→fsync→rename→目录链 fsync），由 `AppContext.Store()` 暴露给 App 与插件 SDK。

## 2026-10-27：M5–M10 里程碑收口

- **规划正本**：[M5 至 M10 规划](research/2026-10-25-app-roadmap.md)；实施契约：[App ctx 与 Plugin SDK](development/app-context-contract.md)、[Task](development/task-contract.md)、[App 存储](development/app-storage-contract.md)。
- **已合入范围（截至 `6f4c015` 批次）**：
  - M5：FAC-18（`92db854`）、FAC-19（`443a069`）、FAC-20（`9fde702`）、FAC-21（`1943ec3`）、FAC-56（`77916e1`）、FAC-22（`5c1f4e1`）、FAC-23（`c5de8b8`）
  - M6：FAC-24（`f3972bb`）、FAC-25（`58a75e4`）、FAC-26（`a34b07b`）、FAC-27（`39762be`）、FAC-28（`b3438de`）、FAC-29（`bf24703`）、FAC-30（`2685202`）
  - M7：FAC-31（`0a48dbd`）、FAC-32（`abf2517`）、FAC-33（`9199bc9`）、FAC-34（`9b72494`）、FAC-54（`59824fc`）、FAC-55（`ed3693f`）
  - M8：FAC-36（`b5681e1`）、FAC-37（`17dc93e`）、FAC-38（`9e96bac`）、FAC-39（`75e87dc`）
  - M9：FAC-41（`55f545b`）、FAC-42（`9beccf2`）、FAC-43（`6f4c015`）、FAC-44（`9125c04`）
  - M10：FAC-46（`3a95753`）、FAC-47（`fd14d8f`）、FAC-48（`a276c91`）、FAC-50（`4af7309`，同日按用户决定整体移除）、FAC-51（`f084097`）
- **变更与下撤**：
  - FAC-35 入站签名门禁整体下撤，`source.verified` 保持事实字段（`/webhook` 与 App 事件均为 `false`），且不是 `new-session` 的启动前置。
  - FAC-50 客户端离线发件箱整体移除，仅保留传输操作身份与 Core 在线幂等去重。
- **平台验收限制**：Vercel（FAC-48）、Sentry（FAC-44）与飞书（FAC-43）当时的真实平台凭据与租户端到端链路未在 CI 中验证；假平台与 SDK 级测试不等同于官方平台端到端通过。
- **当时暂缓项**：FAC-45、FAC-49（A2A 对话）与当时旧编号的 Chat App 项保持 Backlog，不阻塞里程碑收口。
- **包结构统一**：模型层统一为 `pkg/model`，插件 SDK 与宿主统一为 `pkg/plugin` 与 `internal/plugin`。

## 2026-11-04：移除 `amg_ask` 与新增飞书消息回执

- **移除集中提问工具（FAC-390）**：移除 `amg_ask`、渠道 Ask 能力、问题状态机与强制作答订阅。飞书交流改用 `lark_thread_open` 建立会话线程，回复作为普通消息事件按订阅送回原会话；Task 的关联回执保留。
- **飞书消息回执（FAC-392）**：真人消息成功进入 AMG 后，Lark App 在原消息添加 `OneSecond`（⏳）；Agent `amg_open` 提交已读后，Core 通过可选来源 App 回调触发 `CheckMark`（✅）替换。平台失败不撤销读取，快读、重推和重复回调不回退已读。
