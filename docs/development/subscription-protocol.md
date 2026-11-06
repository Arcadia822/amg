# AMG 统一订阅协议开发交接

**历史工作笔记（2026-10-14 统一订阅协议交接；非当前契约）**：本文记录当时的目标、验收与实施契约，不随后续方案改写，也不据此推断当前能力——其后批准的 Runtime 执行目标、Inbox 资源隔离与已读合并以[实现契约](implementation-contract.md)与[接口语义](../interfaces.md)为准。状态：用户已授权先完成 verify-amg，然后以 Poteto Mode 开发此目标。verify-amg 已完成真实浏览器与 CLI 验证。2026-10-14 用户撤销 Herdr 专属执行约束、强制独立 Session/worktree 与禁止 subagent 的要求。此文件记录当时的实施契约，不宣称现有实现已经支持它。

## 目标与验收

Agent 通过统一 amg_subscribe 创建 in-session 或 new-session 订阅。使用 app、filters、new-session-setup、enable-notify 表达配置。当前会话可管理自己的临时订阅，同一稳定身份的后续会话可发现并取消持久订阅。共享 Web UI 保持规则只读。迁移存量数据并保留事件状态、触发关联与去重事实。

必须证明以下行为：

1. 省略 mode 取 App 交付声明的 default_mode，enable-notify 省略或为 null 取 default_notify、显式 false 保持关闭；in-session 匹配后仅当前会话累积红点。
2. in-session 显式开启通知后可查询并交付通知；会话结束后失效。
3. new-session 在创建者结束后仍可匹配并启动全新会话，同一事件对同一订阅不重复启动。
4. 新会话初始输入只有概要、事件 ID 与 instruction；完整原始事件通过 amg_open 读取，初始输入不标已看。
5. 新会话启动配置是订阅创建时快照，后续 Agent 设定修改不隐式重写它。
6. new-session 的 enable-notify=false 仍启动新会话；true 为触发事件建立新会话通知，不重复 Harness 注入同一初始事件。
7. 不合法字段、类型、枚举、模式与 setup 组合被拒绝。
8. OMP/pi 工具自动绑定调用上下文的 harness/workspace，网关检查一致性。不能仅隐藏 Schema 字段。无法执行的工作区显式失败。
9. amg_subscriptions 返回可管理订阅；amg_unsubscribe 取消两种 mode 的未来动作，不终止已启动会话。
10. 旧数据迁移后保留未看状态、历史、修订有效时间和触发去重；恢复不重新执行副作用。

## 参数与数据形状

- mode 可选，省略时取 App 交付声明的 default_mode（内置 App 当前为 in-session）；枚举 in-session/new-session，实际可选值受 App 声明的 modes 与 by_event_type 约束。
- app 必填，值为 App 的稳定 ID。
- filters 可选，空数组表示该 App 全部事件。复用 path/op/value 与严格 `eq`/`in`/`exists`/`gte`/`lte`/`prefix`（全条件 AND）；运行时校验与对外发布的 `amg_subscribe` 输入 schema 共用同一份操作符表，字段按声明类型与枚举求交后只提供可满足的操作符与 value 形状，交集为空不发布。
- new-session-setup 仅用于 new-session，最终解析出 harness/workspace/instruction，instruction 非空。in-session 带 setup 拒绝。（演进：当前契约还要求快照固定 `runtime`，见[接口语义](../interfaces.md)「Runtime 执行目标」。）
- enable-notify 可选，省略或显式 null 时取 App 交付声明的 default_notify，显式 false 保持关闭。它控制通知，mode 控制新会话创建。
- channel 与 behaviors 仅 in-session 可用。channel 是 App 声明的 canonical 作用域地址：Inbox 为具名 `inbox.<id>`，已绑定 profile 的实例还要求精确 `(owner_id, harness, canonical workspace)` tuple 与 token。FAC-23 删除了 `agent_message` 的频道通配订阅，不再有 `channel:<name>` 或通配模式；FAC-52 停用了 `session.<id>` / `agent.<owner>` 默认地址，它们既不能发送也不能订阅，只剩只读历史授权。
- 对外统一 Subscription 定义，包含 id、owner_id、created_by_session_id、mode、app、filters、enable-notify、启动快照与现有扩展行为。
- 稳定 owner 优先来自登记上下文，托管会话沿用触发订阅的 owner。未绑定的 CLI/MCP 调用方没有可用启动上下文时，网关可从显式 setup 的 harness 与规范化 workspace 派生稳定身份并持久保存；模型不能任意指定 owner。后续同一身份会话可发现并取消持久订阅。
- 现有 Agent 订阅者作为持久订阅归属。Agent 设定提供创建时默认值。已配置 args 保留，但不新增自由填写 args 的模型参数。

filters 枚举从现有 App.Schema/目录派生。按 app 为模型工具输入提供字段/值枚举；网关是校验权威。对工作区自定义值保持自由输入，分支限制仍严格校验。

## 已确认实现与风险位置

- internal/model/model.go 中 Subscription 与 PersistentRule 是分离类型；AgentSettings 与 LaunchRequest 已有真实启动配置与 instruction。
- internal/api/tools.go 的 amg_subscribe 当前仅接受 app_id/conditions/notify 等参数；Call 强制 SessionID 为调用方。新增 amg_subscriptions 并更新取消契约。
- internal/core/service.go 的 Subscribe、PutRule、RegisterSession、EndSession、dispatchAndIndexTx 是主要变更点。
- internal/core/db.go 的 subscriptions/persistent_rules/rule_revisions、触发唯一索引及迁移是存储权威。
- persistent_rules.agent_id 当前没有 kind 校验。不得将持久规则归属到 session 行，否则已结束会话可重新获得事件状态。
- 规则匹配按 event.ReceivedAt 选择有效修订。setup 快照必须和对应修订一起保存，不能只改最新行而让历史修订引用最新设置。
- 当前 triggers.settings_json 在匹配时读取 Agent 最新设置；需改为订阅快照。保持恢复模式不发起新的启动/通知副作用。
- current new-session 初始 event_states 是 RegisterSession 建立。通知列表状态在此链路建立，避免再向 Harness 注入一份初始消息。
- extensions/omp/index.ts 与 extensions/pi/index.ts 手写工具 Schema；迁移时从网关定义派生，保留各宿主 execute ABI。
- web/app.js 同时只读渲染 persistent_rules/subscriptions，需要改为统一协议视图，保留 data-* 验证句柄。
- cmd/amg/main.go、examples/amg.json、scripts/smoke.go、所有受影响测试与文档必须同步迁移。旧字段/调用路径不保留长期兼容层。

## 执行工作流

使用用户要求的 Poteto Mode。此目标是公开协议、所有权与存储迁移，按 figure-it-out 路由执行。当前方案已提供用户可审阅的目标和行为；具体实现选择不得缩减上述验收或引入自动重试。

1. 读取项目 standing-orders 与此交接。执行不依赖 Herdr、固定 pane 或特定 Session 调度工具。
2. 在 AMG 主目录按文件归属实施并由主 Session 集成。已准备的 .worktrees/subscription-protocol 与 feature/amg-subscription-protocol 分支保留为开发前基线副本，可按需要使用；不强制 worktree。保留原有未提交改动，不覆盖用户内容。
3. 先冻结统一模型、稳定身份登记和迁移契约，再实施 core/model/API。涉及未获授权的身份或生命周期方向变更时先提交具体评审，不凭实现便利替用户决定。
4. 按文件归属隔离 core/API、extensions、web/docs 与验证工作。一个集成负责人拥有共享模型、迁移及最终集成。worktree 按需要选择，工作者不运行 build/lint/tests/formatters，不自行合并。
5. 迁移 CLI/config、MCP、OMP/pi、UI、已有消费者测试和 smoke。修改 verify-amg 功能地图，使其反映新参数。
6. 集成负责人运行 make check，再运行 make smoke，并按 verify-amg 驱动真实新协议路径。真实 OMP 启动必须观察模型内 amg_open 回执。不得以 started/PID 或模拟 launcher 宣称模型验证通过。
7. 保留 .amg/logs/verify-amg 下的新一轮证据。清理本轮实例后读回证据。更新源文档及项目 Taco 派生视图，保留原文档身份和评论。

## 已有验证入口

- .agents/skills/verify-amg/SKILL.md 是新生成的完整操作说明。
- .agents/skills/verify-amg/scripts/verify.py 管理独占网关、CLI/API 日志与清理。
- make build 构建 bin/amg。
- make check 执行 vet、全模块测试与 Mac 壳构建。
- go run ./scripts/smoke.go --gateway-bin ./bin/amg --repo . --evidence-dir .amg/logs/verify-amg/protocol-integration 运行现有全量黑盒验证。需要 omp 已认证。
- 新协议专项需覆盖上述十项验收，使用真实公开工具入口，不通过 SQL setter 或页面内部状态赋值造证明。

## 当前证据与归属

主工作树 .amg/logs/verify-amg/skill-proof 已保留 actions.jsonl、浏览器动作、三张截图、ARIA 与 before/after 状态查询，以及 cleanup.json。事件从 seen=false/unread=1 经浏览器只读查看保持不变，再经真实 CLI amg_open 变为 seen=true/unread=0；sender unread 始终为 0。清理确认 gateway_stopped=true、scratch_removed=true。

当前仓库没有 remote，也没有核实的 Linear Issue。不开空 PR、不向他人项目提 PR。准备本地 worktree 不等于已实现协议。Herdr 执行上下文不再是开发前置条件。

## 迁移与回退

在停止旧实例后备份数据库，再运行新版本迁移。旧事件正文仍由 JetStream 承载，不复制到 SQLite。回退使用旧版本与备份数据库；新增订阅不能由旧二进制解释，因此不承诺单换二进制即可无损回退。隔离开发验证不修改用户现用数据目录。
