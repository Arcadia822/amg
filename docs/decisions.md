# 架构与产品决策记录

本文档整理自项目演进过程中的长期有效决策（不含本机路径、测试主机名或中间过程日志）。每条记录注明背景、结论与边界影响。

| 日期 | 主题 | 决策 | 理由与边界 |
| --- | --- | --- | --- |
| 2026-10-13 | 工程底座与桌面壳 | 采用 Go 1.27 单模块；事件内核内嵌 NATS JetStream，元数据使用 SQLite；Mac 桌面采用 cgo AppKit/WebKit 原生壳（`cmd/amg-mac`），不使用 Wails/Tauri | 单进程内嵌 Broker 避免外部依赖与端口竞争，同时满足仅有 CommandLineTools 环境下的原生构建 |
| 2026-10-15 | Inbox 授权模型 | Inbox 为内置 App，仅创建提供专用工具 `amg_inbox_create` 并直接返回 token；接收统一复用 `amg_subscribe`，通过标准请求鉴权验证 token | 不增加额外创建审批、token 交换或独立订阅者类型；非创建者需从外部取得 token，AMG 工具不代为查询或补发 token；人可在管理界面经独立管理凭据查看 |
| 2026-10-15 | 已读、通知与补取语义 | 清红点即标为已读；实时通知在无监听时错过不补投；断线或新会话的历史通过显式分页（`scope: "retained"`）主动补取 | 借鉴宿主队列与 `unknown` 边界，但不引入通用任务租约、宿主输入 ACK 或可靠通知重投队列 |
| 2026-10-15 | 新会话托管边界 | 网关 Core 不直接启动或运行 Harness，所有 `new-session` 创建请求统一交付给已注册的 Runtime 插件承载 | 缺少 Runtime 或目标不可用时保留原事件并显式失败，不保留网关本机 runner 兜底 |
| 2026-10-16 | Runtime 提供方中立性 | Herdr 与 Tern 均作为独立可选的 Runtime 提供方插件保留；Core 不依赖任一具体 Runtime，各提供方使用独立 Runtime ID | 设备侧停用或卸载某一 Runtime 软件不授权删除适配插件、改派旧订阅快照或强制变更默认配置 |
| 2026-10-27 | 入站验签与触发解耦 | 解除 `source.verified` 与 `new-session` 触发之间的耦合，并整体下撤 FAC-35 入站签名门禁（不保留 disabled 开关或兼容 shim） | `source.verified` 保留为事实字段，App 通过 `AppContext.Publish` 发布的事件及 `/webhook` 入站事件一律为 `false`，插件不能自行升为 `true`；普通凭据头脱敏（`Authorization`、签名、token、secret）与 Vault 能力保留 |
| 2026-10-27 | 移除客户端离线发件箱（FAC-50） | 删除 `internal/outbox`、`amg outbox` 命令、`amg_send` 的离线队列参数及 `GET /api/v1/operations/receipt` 回执端点 | 传输操作身份（`Idempotency-Key` / `--operation-id` / MCP `_meta`）与 Core 在线幂等去重已覆盖重试场景，避免维护多余的客户端持久队列层 |
| 2026-11-04 | 移除集中提问工具（FAC-390） | 移除 `amg_ask`、渠道 Ask 能力、问题状态机与强制作答订阅 | 飞书等渠道交流改用 `lark_thread_open` 建立会话线程，回复作为普通消息事件按订阅送回原会话；Task 的关联回执保留 |

## 长期不变的产品边界

- **事件全局唯一**：原始事件保存在内嵌 NATS JetStream 中，按有限保留策略留存；读取、通知、触发新会话或清除操作不延长保留期，也不提前删除原事件。
- **渐进式披露**：保存事件与生成概要不调用模型；完整原始详情仅在 Agent 显式调用 `amg_open` 时按字段和分页返回。
- **配置与只读界面分离**：管理界面固定为**订阅、来源、接入引导**三页，订阅在 Pad 内只读展示，不新增人工规则编辑表单；持久配置通过 JSON 配置文件与 CLI 维护。
- **不自动重发未知副作用**：写后断连或结果不确定的外部调用（Runtime 创建、渠道发信、Task effect 发布）一律标记为 `unknown`，等待查询对账，绝不盲目重发。
- **不恢复已结束会话**：断线、空闲与网关重启均不猜测会话结束；显式 `ended` 后的旧 Session ID 拒绝再登记，后续工作通过新会话及显式历史查询接续。

## 相关文档

- [核心概念与 ID 参考](concepts.md)
- [整体架构](Architecture.md)
- [历史里程碑与验收记录](history.md)
