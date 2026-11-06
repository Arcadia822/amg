# AMG M1～M4 实施契约

> 2026-10-25 状态说明：本文保留 M1 至 M4 已实现契约与历史批准记录。M5 至 M10 的目标调整见 [后续规划](../research/2026-10-25-app-roadmap.md)，新实施设计见 [App ctx 与 Plugin SDK 契约](app-context-contract.md) 和 [Task 契约](task-contract.md)。已确认不鉴权的迁移（FAC-18）已实现：撤除 `management.key` 全局管理门禁及 `amg management key` CLI、Mac 壳凭据注入，`serve` 默认 loopback 并新增 `GET /api/v1/hello` 探测（name/version/protocol/mode/可信网络提示），Inbox App 的接收 token 规则保留不变。M5 的 App 上下文已实现（FAC-20）：长期 `AppContext` 提供 Publish/Store，短期 `ToolCallScope` 绑定登记 Session 并代建带 `created_by_app` 的订阅；M7 的调度、生命周期、会话事实与凭据尚未暴露，也不提供空 stub。下文历史管理凭据记录不作为新阶段继续建设鉴权的依据。

状态：M0 已完成，M1～M4 已授权并实现；2026-10-14 用户授权统一订阅协议（Agent 发起的 `in-session` / `new-session` 两种模式），2026-10-16 完成集成并通过当轮端到端验收（`make check` 与 `make mac` 退出 0；smoke 报告 `ok=true`、89 pass / 0 fail / 0 skip；专用 Inbox transport 40/40）。Go 单模块 `github.com/arcadia/amg`，嵌入官方 NATS JetStream，SQLite 保存关系状态；统一协议迁移后的构建与行为测试结果已确认通过，当轮证据见 [smoke 证据](smoke.md) 与 `.amg/logs/verify-amg/inbox-runtime-1792062490154/`。Mac 采用 AppKit/WebKit 薄壳，实际生命周期证据见 [Mac 宿主](mac-host.md)。用户已批准三页、统一 Pad 与接入引导；不新增人工订阅配置表单，配置文件/CLI 的订阅与实际结果解析并只读展示。通用 Runtime 架构的当前边界是两个独立可选 Runtime 提供方（Herdr 与 Tern），Core 不依赖任一具体 Runtime；新增 Tern 提供方正按本文已批准的通用协议实施，其真实验收证据待主协调器在完成的 E2E 运行后补齐。

## 数据与模块所有权

模块边界：`internal/model/` 定义共享模型；`internal/core/` 负责嵌入 Broker、SQLite、订阅匹配与状态查询；`internal/plugin/` 负责 App、授权、消息组合及 Runtime 注册与 RPC；`internal/api/` 和 `cmd/amg/` 组装入口；`extensions/` 负责 Harness 会话登记、工具代理及通知注入；`web/` 展示应用、订阅者和执行目标。真实进程创建属于独立 Runtime 插件，例如 `examples/plugins/herdr_runtime/` 与 `examples/plugins/tern_runtime/`；Core 内的 `internal/harness/` 执行包已移除。

共同类型位于 `internal/model/model.go`。依赖方向：model 无项目依赖；plugin/core 依赖 model；core 接收 `model.Catalog`、`model.AppAuthorizer`、`model.RuntimeDirectory`；api 依赖 core 并合并 App 工具；cmd 组装插件、core 与 API。Runtime 通过 RPC 创建独立会话；Harness 扩展向网关登记权威会话。不得创建另一套状态机、模型或用户工具语义。

## 统一数据形状

Event 为不可变唯一信封，字段 id/app_id/type/channel/dedup_key/merge_key/occurred_at/received_at/summary/data/source；data 保留原始 JSON，source 区分来源格式与验证状态，认证与会话凭据不得写入来源元数据。Subscriber 为 agent 或 session；AgentSettings 为 runtime/harness/workspace/args。统一 Subscription 使用 `[]Condition`，每项 path/op/value，op 为 `eq`/`in`/`exists`/`gte`/`lte`/`prefix`；没有独立的持久规则类型，`mode` 与 `new-session-setup` 描述两种生命周期。path 为点分嵌套字段路径，作用于完整 Event JSON，JSON 数值按 number 匹配，缺失不匹配，null 与缺失不同。平台声明字段来自 data 及信封元数据。未知字段/错误类型在入口拒绝。

SessionState 为 active/ended；断开连接不改变为 ended。Harness 显式结束或 Runtime 适配器确认进程实际退出后回传结束，Core 不持有 Harness 子进程。Subscriber 的 connected 是连接观察。恢复连接沿用同一 ID；不得恢复 ended 会话。单轮空闲不作为 ended，idle 尚未实现为持久状态。已提交的 `registered` / `ended` 事实另经 App 观察者下发（见“会话生命周期事实与 App 观察者”），重连、断线与重启都不产生结束事实。

会话可触达性由端点事实表示，不由流量推断：`GET /api/v1/sessions/{id}/endpoint`（SSE，需 `X-AMG-Session-ID` 等于路径 id）是会话唯一的通知通道，插件进程持有该流即 `endpoint_online=true`；断开把端点置为离线并记录最后一次可见时间，但绝不写 ended。一个会话同时只有一个端点，新的 attach 替换并关闭旧的处理器；attach 不回放历史，重连只承载此后产生的信号，已落库的通知行仍可经工具读取。网关重启把所有 `endpoint_online` 归零（没有进程能跨重启持有流），且不重放任何事实或通知。

EventState 按 (subscriber_id,event_id) 唯一，seen/notification_cleared/notification_replaced 分别记录已读和通知展示状态；红点直接由 seen 推导。旧 seen 与 badge_cleared 以 OR 合并迁移后删除旧字段。持久 agent 接收者也有自己的事件引用和只读 Pad；触发新 session 再建立该 session 的独立状态。原始 Event 仅由 JetStream 保存一份，SQLite 保存引用、索引、去重和状态。去重按 (app_id,dedup_key) 在有限保留期内稳定；接收时计时，读取/重投不刷新。重启后从持久分发游标接续，恢复索引不补发通知或重发创建请求。Runtime 已创建回执与 Harness 已启动登记分开；创建结果不确定时保留原 request_id 查询，不自动重试、换目标或回退 Core 启动器。

## 核心对外 Go API

`core.New(ctx, core.Options{DataDir,Retention,Catalog,GatewayURL,AppAuthorizer,MessageComposer,Runtimes}) (*core.Service,error)`；Close() error。Core 不接收 Launcher 或 Inbox 专用存储；App 与执行目标均通过共享接口协作。

Service 方法均使用 context：Ingest(ctx, model.Event)；RegisterSession(ctx, model.Subscriber)（含 `owner_id`、`launch_settings`、`launch_bound`）；EndSession(ctx, id)；PutAgent(ctx, model.Subscriber, model.AgentSettings)；CreateSubscription(ctx, model.Subscription)；Subscriptions(ctx, ownerID)；SubscriptionsForSubscriber(ctx, subscriberID)；Unsubscribe(ctx, sessionID, subscriptionID)；CancelSubscription(ctx, id)；Subscriber(ctx, id)；Subscribers(ctx)；Apps(ctx, subscriberID)；Events(ctx, subscriberID, appID, cursor, limit)；EventsRetained(ctx, subscriberID, appID, cursor, limit)；Detail(ctx, subscriberID, eventID, markSeen)；Notifications(ctx, subscriberID)；Clear(ctx, subscriberID, model.ClearRequest)；Wait(ctx, subscriberID, timeout)；Triggers(ctx, subscriberID)；Send(ctx, sessionID, model.SendRequest)；SessionFact(ctx, id)；SessionFacts(ctx)；SubscribeSessionFacts(appID) (<-chan model.SessionFactUpdate, func())。Runtimes() 返回执行目标快照。统一订阅形状为 `model.Subscription` 与 `model.NewSessionSetup`，模式常量为 `SubscriptionModeInSession` / `SubscriptionModeNewSession`；Trigger 的 JSON 键为 `subscription_id`，数据库 `rule_id` 仅保留历史存储含义。

Detail(false) 纯只读，人类接口只用 false；Agent amg_open 使用 true，并在 API 层进行字段投影与字符分页。Events 默认查询接收记录，按新到旧返回 next_cursor；EventsRetained 经 App 授权后按升序索引游标查询保留原文，游标绑定 app/channel，已到期断点显式返回 HistoryGap。结束会话保留历史状态至事件到期并停止新接收；历史查询不产生红点或通知。每 session 注册即由 Inbox 授权建立自己的默认地址与 owner 地址规则；`agent_message` 的 direct/频道通配接收路径已由 FAC-23 删除，旧频道事件只读归档，正文 @ 不作匹配。

（注：FAC-52 起 Session 注册不再由 Inbox 授权建立默认地址与 owner 地址规则，`inbox_defaults_done` 初始化退役；存量默认地址规则由一次性 cutover 以新修订停用并转为只读历史 grant，`amg_send` 只投向具名 `inbox.<id>`。）

应用红点列表按 `App.ID` 升序返回，避免 map 遍历导致 Pad 顺序跳动或 CLI/HTTP 相同状态返回不同顺序。`make smoke` 保持跨传输返回值的严格比较，不在验收脚本内重排结果。

## 插件接口

`plugin.New(ctx,plugin.Options{DataDir}) (*plugin.Registry,error)`；Registry 实现 model.Catalog：Apps() []model.App；Validate(appID string,conditions []model.Condition) error；Normalize(appID string,event model.Event) (model.Event,error)；RecognizeInbound(ctx,headers map[string]string,body []byte) (*model.Event,model.InboundFailure)（认领返回未规范化的候选事件，否则返回暂存原因）；Dispatch(ctx,model.BehaviorEvent) error。Close() error。另提供 Install(ctx,path string) error；SetEnabled(ctx,id string,enabled bool) error；Uninstall(ctx,id string) error；Plugins() []model.PluginInfo。退役 App（`agent_message`/`webhook`）只保留只读授权：可读、可 retained 分页，拒绝发布、订阅与规范化。

每个 App 提供标准 JSON Schema 2020-12（`App.Schema`，作用于完整 Event 信封），作为可订阅字段、类型和枚举值的权威声明；`Fields` 和 `EventTypes` 是从 Schema 解析出的目录视图，不维护平行真相。平台 `type`、`data.action`、结论和状态等字段明确声明 enum，nullable 按 Schema 定义。规则解析按该 App Schema 校验 eq 值、in 数组逐项的类型和枚举；未知字段、无效枚举或混合类型拒绝，并返回路径和允许值。不同事件类型的限制按 Schema 分支解释。Schema 用于规则发现与校验，事件原始数据完整保留，不因目录删未知正文。外部 App 同样必须声明 Schema；只提供 App 图标与泛型条件不足以通过验收。参数化规则模板、配置文件解析、amg_catalog/amg_validate 与界面只读目录共用这一 Schema。概要统一 title 40/body 120 Unicode 字符；不调用模型。内置 App 现为 Inbox 与 Unrecognized（入站暂存），GitHub/Linear 同时实现。Recognize 无插件匹配、或插件认领后规范化失败时，请求进入 Unrecognized 暂存并附失败原因，源标未验证且不唤醒会话。Registry.Normalize 处理统一概要/归属/去重字段，不复制载荷。外部插件 stdio JSON-RPC，显式启用的无 App 下游行为与故障隔离；示例新增 App 与无 App 插件可实际运行。生命周期保持历史 Event 和状态，禁用只影响后续。

## Runtime 与 Harness 接口

Runtime 由插件声明，Core 仅通过 `model.RuntimeDirectory` 查询状态、提交 `RuntimeCreateRequest` 和按原 request_id 查询 `RuntimeCreateResult`；RPC 为 `runtime.status`、`runtime.create_session`、`runtime.request_status`。每个 new-session 快照显式指定 runtime/harness/workspace/instruction。创建成功必须返回真实 session_ref 与可交互 entry；Harness 向网关登记权威 Session 后才标 started。初始输入含事件标识、概要与快照指令，不含原文或 token。扩展负责 session_start/session_shutdown、真实 amg_* 工具与当前会话通知注入；忙时 followUp 由宿主串行消费。无活动监听时通知允许错过；重连、查询与恢复不自动补注入。失败与未知结果显式可见，无自动重发或启动回退。

## 传输

HTTP 基础 `/api/v1`，管理端 subscribers/agents/subscriptions/apps/plugins；只读 subscriber/{id}/apps/events/notifications/triggers 与 subscriber/{id}/rules（返回 `{subscriptions:[...]}`）。`POST /webhook`；`POST /api/v1/events`；Harness `POST /api/v1/sessions` 与 `POST /api/v1/sessions/{id}/end`。Agent `POST /api/v1/tools/{name}`，JSON 参数，`X-AMG-Session-ID` 必须标明会话；Agent 工具只能创建/发现/取消订阅（含 `new-session`，需稳定身份），不能写 Agent 级持久设定。SSE `/api/v1/stream` 为只读实时失效通知，客户端刷新真实数据。stdio MCP 与 Remote Streamable HTTP `/mcp` 共用同一工具 handler；MCP session token 与 Harness Session ID 分开，显式 AMG ID 推荐，不把 HTTP 请求当新工作会话。`/mcp` 传输层配置 15 分钟闲置超时回收失联会话，仅回收传输层连接与内存绑定，不影响 Core 会话生命周期，Agent 可随时重连。

CLI `amg serve --data-dir --listen --retention --config --web-dir`、`amg tool <name> --session <id> --token-file <path> --json <object>`、`amg mcp --url --session --token-file`、`amg session register/end`、`amg agent set`、`amg subscription put/delete`、`amg plugin install/enable/disable/uninstall`。通用工具及 App 工具统一经 `/api/v1/tool-schemas` 暴露，包括 amg_runtimes 与 App 提供的 amg_inbox_create。凭据走标准认证上下文，不能塞入业务工具参数、事件或诊断。默认静默；amg_open 或 clear target=badges 标已读，清通知独立；无监听时错过的通知不补发。

## 验证与证据

工作者不跑 build/lint/test/formatter，协调者集成后运行。交付需行为测试覆盖隔离、通知替换、去重跨重启、保留到期、失败与不重复启动等消费者可见不变量，并覆盖统一订阅协议的两模式、订阅创建时快照、通知不关闭启动、发现/取消与归属校验、以及旧库迁移。make check 构建/vet/行为测试；make smoke 实际启动服务、投递 GitHub/Linear、CLI/MCP、真实 OMP 新 Session 和两种外部插件；smoke 的 Runtime 由 `--runtime-plugin`（或 `--runtime-id`）显式选择，脚本自身不启动任何原生服务。Mac 实际走查另记。每失败验收最多三轮。无占位实现、echo 启动器或伪通过。**统一订阅协议迁移后的 `make check` / `make smoke` 已由协调者集成结果确认通过：2026-10-16 当轮（以 Herdr 为临时适配执行目标）`make check`（构建、vet 与全部 Go 包）退出 0，完整 smoke 报告 `ok=true`、89 pass / 0 fail / 0 skip。** 该记录不外推到新增的 Tern 提供方，其 `make check` / `make smoke` 与三机旅程证据在完成运行后补入。

## 统一订阅协议的历史迁移（2026-10-14）

迁移把既有 `subscriptions`、`persistent_rules` 与 `rule_revisions` 合并进一张统一订阅表，事务化、可重复执行（幂等），且不改变上文字段与接口的权威：Go 模型、实际 API 与插件声明的 Schema 仍是唯一权威，本文档不另建字段副本。

- **保留事实**：既有订阅与规则的 ID、`enabled`、创建与生效时间、owner 归属、`triggers.rule_id` 引用关系与既有唯一性约束都保留；旧规则映射为 `mode: new-session`，其 instruction 与当时的 Agent 设定组成启动快照。
- **修订与匹配不改语义**：匹配仍按事件到达时间选择当时生效的修订，快照与修订一起保存；既有规则的历史边界与 future-only 语义不变。
- **不改事件侧数据**：迁移不触碰 `events`、`event_states`、`triggers`、`notifications` 与 `stream_checkpoints`，因此不回放历史事件、不补触发新 Session、不改变持久分发游标；恢复过程也不重新执行任何启动或通知副作用。
- **不回退旧类型**：迁移代码可以解析旧列，但不保留旧的导出运行期类型、旧 `rules[]` 配置字段或旧 `/api/v1/persistent-rules*` 路由作为兼容层；公开输出统一按订阅标识表达。

旧库首次由新二进制启动时完成上述合并；不需要手工改表，也不引入通用迁移框架。回退需要用旧二进制加迁移前的备份数据库：新增订阅无法被旧二进制解释，因此不承诺只换二进制即可无损回退。

**验证状态：2026-10-16 已通过。** 统一订阅协议迁移后，上述保留项（ID、时间、owner、触发去重、未看状态与历史）已由迁移行为测试与真实旧库启动证据覆盖并通过；证据见 [smoke 证据](smoke.md) 与 `.amg/logs/verify-amg/inbox-runtime-1792062490154/`。上一轮（2026-10-13）的 `persistent_rules.revision` 补列迁移记录见 [smoke 证据](smoke.md) 的历史段。

## 会话登记：稳定身份、ended 拒绝与重连事实保留

`RegisterSession` 写前读取既有行，并解析稳定身份与绑定，据此区分重连与禁止的复活：

- **不得恢复 ended**：既有 `status` 为 ended 时返回 `ErrAlreadyEnded`，不写入任何内容，会话状态、历史与其临时订阅都保持不变（临时订阅在结束时已清除，不因重连复活）。
- **不得跨 kind 覆盖**：既有 `kind` 非 session 时返回 `ErrInvalid`，该行及 agent 设定原样保留。
- **active 重连保留 launch 事实**：`status` 保持 active、`connected` 置位，并保留已记录的 `harness`、`created_at`、`title`、`workspace` 与 trigger 关联；入参为空时返回并沿用库中原值（与 upsert 的 `CASE WHEN excluded.x != ""` 行为一致），库中 trigger 为 NULL 时清除入参 trigger，避免重连误绑新 trigger。冲突分支只更新 `connected` 与非空 `title`/`workspace`，不再覆写 `status`/`kind`/`harness`/`created_at`/`settings_json`/`trigger_id`。

- **稳定身份与绑定（统一订阅协议）**：入参的 `owner_id`、`launch_settings`（可继承的 `runtime` / `harness` / `workspace` / `args`）与 `launch_bound` 决定该会话的稳定归属与可继承启动上下文。网关优先采用登记的 `owner_id` 或触发上下文；调用方只持临时会话身份且没有可用启动上下文时，按显式解析出的 harness 与规范化 workspace 派生稳定 owner 并持久化。解析结果随注册响应回读。`settings` 仍只服务 Agent 级 UI 设定。与已登记绑定冲突的 `runtime` / `harness` / `workspace` / `args` 显式拒绝，不静默丢弃；重连不得静默替换已持久化的 owner 与绑定。`new-session` 订阅归属该身份，因此创建它的会话结束后订阅仍有效。

回归测试 `TestEndedSessionCannotBeRevived`（ended 拒绝、历史与临时订阅不变、agent ID 交叉登记被拒且 agent 事实保留）与 `TestSessionReconnectPreservesFacts`（harness/created_at/title/workspace 保留、status active、临时订阅存活、入参 stray trigger 被清除）覆盖原有的 ended 与重连行为。

**验证状态：2026-10-16 已通过（统一订阅协议）。** 上一轮（2026-10-13）ended 拒绝与重连保留行为已由 check（2.236s）与真实 HTTP 隔离复验确认（对已 ended 的 ID 再次登记返回 400 `session already ended`，原标题与 `status=ended` 保留，进程 SIGTERM 退出码 0）。新增的 `owner_id` / `launch_settings` / `launch_bound` 解析、回读与冲突拒绝已由协调者集成后的新证据确认通过。

## 会话生命周期事实与 App 观察者（FAC-32，2026-10-26）

Core 只把已提交的会话生命周期事实交给 App，不解释任务，也不猜测结束：

- **事实**：`model.SessionFact` 含 `session_id`、`trigger_id`、`owner_id`、`title`、`harness`、`workspace`、`status`、`registered_at` 与 `ended_at`，不含凭据、传输或存储细节。`registered` 只在真实登记事务提交后产生；`ended` 只在显式结束（或权威进程退出据此上报）的事务提交后产生。重连不产生新事实（会话事实已存在），重复结束返回 `ErrAlreadyEnded` 且不重放，断线、单轮空闲与网关重启都不产生任何结束事实。
- **持久与读取**：事实由 Core 唯一写入 `subscribers`（`status`、`ended_at`，旧库经 `ensureColumn` 补列），重启后 `status=ended` 与 `ended_at` 仍在。`SessionFact(ctx, id)` 单次读、`SessionFacts(ctx)` 批量读（按 `created_at` 升序）供 App 与后续 ctx 接入对账；Agent 行不是会话事实。
- **观察者**：`SubscribeSessionFacts(appID)` 为每个 App 返回唯一有界事实 channel（容量 64）与幂等 detach 函数；重复订阅替换旧订阅，Core 关闭被替换的 channel（已入队事实仍可排空，之后不再进入新事实），detach 按订阅代际只解除自己创建的那一代，过期 detach 不影响替代者。Core 从不执行 App 代码：事实在事务提交后的提交 goroutine 上非阻塞入队，App 停读只填满自己的 mailbox 并按容量丢弃溢出通知，绝不阻断 `RegisterSession`/`EndSession`，也不回滚已提交状态；每个收到的 update 携带独立的 `ended_at` 副本，一个 App 修改所收指针不影响其他 App 与持久事实。丢弃由事实读取恢复，不提供通用可靠事件队列。channel 只由 Core 关闭；`Close` 关闭全部订阅并停止一切投递，已入队事实仍可排空。新订阅不回放历史，重启后由 `SessionFact`/`SessionFacts` 对账。
- **边界**：事实不解释任务，也不复制事件接收状态（红点、通知、已读仍在既有事件状态表，由后续 Task 窄查询读取）；`trigger_id` 即新会话触发登记事实，供 Task 对账使用。App 只观察所需事实，不接触传输与数据库。
- **端点事实（FAC-366）**：`model.SessionFact` 另含 `endpoint_online`（bool）与 `endpoint_seen_at`（可空时间）：它们记录“插件进程是否持有该会话的通知流”，不从流量推断。`endpoint_online` 只在 `AttachEndpoint` 提交后产生，`endpoint_offline` 只在当前代端点 detach 提交后产生并带上最后一次可见时间；被替换、已结束或已关闭端点的 detach 是空操作，已结束会话不产生离线事实。`EndSession` 在同一事务里把端点置离线并先关闭流，再发布 `ended` 事实（`endpoint_online=false`）；`registered` 与 `ended` 事实都携带端点字段。旧库经 `ensureColumn` 补 `endpoint_online INTEGER NOT NULL DEFAULT 0` 与 `endpoint_seen_at TIMESTAMP`，每次启动把 `endpoint_online` 归零且不重放事实。验证见 `internal/core/sessionendpoint_test.go`（attach/detach 事实与持久一致、替换关闭旧流且过期 detach 不影响替代者、无 waiter 时投递、窗口聚合唤醒、拒绝非活跃会话、结束关闭端点、重启归零）与 `internal/api/endpoint_test.go`（`X-AMG-Session-ID` 校验、ready/notification 帧、替换与结束、断线不结束会话）。
- **验证**：`internal/core/sessionfacts_test.go` 以消费者可观察行为覆盖：停读 App 不阻断 `EndSession` 与 `Close`、两个 App 各自的 `ended_at` 副本互不影响、detach/替换后旧 channel 不再收到新事实、mailbox 溢出丢弃后全部事实仍可读、重启订阅不回放历史、重连与重复结束不重放、登记/结束事实词汇与订阅方回读 Core 不死锁；`internal/api/sessionfacts_test.go` 用真实 loopback 监听驱动 HTTP 登记、结束、重复结束（HTTP 400）、订阅观察事实与 Core 持久对账。

## Task App 与 M7 ctx 窄接口（FAC-33，2026-10-26）

Task App 是跨 Agent 派活与回执闭环的第一个 M7 消费方。它只经 ctx 与 Core 协作：不 import `internal/core`，不读 SQL 或路径，也不定义第二套 RPC。

- **存储与恢复**：任务记录、准备步骤、待发 effect 与操作记录同处唯一聚合 document `tasks`（`{"format":"amg.task.store.v1","seq":N,"tasks":{...},"ops":{...}}`），每次领域变更一次 CAS `Commit`；`ErrDocConflict` 重读重放，`ErrDocCorrupt` failClosed。启动只读该 document 枚举活跃任务、preparing 步骤、pending/unknown effect 与操作记录，不建第二索引。硬上限：序列化总量 ≤`MaxDocBytes`(1 MiB)、任务 ≤512、每任务 effect ≤32、操作记录 ≤1024、instruction ≤64 KiB、data ≤256 KiB；满限显式返回 `task_store_full`，绝不删除 active/pending/unknown 状态腾空间。唯一允许的删除是 confirmed 且超龄 effect 的 envelope 正文、terminal 且 effect 全 confirmed 的超龄任务、超龄操作记录（丢失重试去重是已知代价），压缩本身也是普通 CAS `Commit`。
- **状态机**：`preparing`（内部步骤 `receipt_subbed`/`deadline_registered`，不产生对外事件或用户订阅唤醒）→ `assigned` → `accepted` → `progress` 事件（不改状态）→ 显式 `completed`/`failed`；`cancelled`/`expired`/`orphaned` 与前述终态按单 document 先提交者胜出。幂等判定先于终态拒绝：同一真实操作身份（`CallerRef.SessionID` + `OperationID`，工具参数不含）同载荷归还原结果，异载荷返回 `task_conflict`；无真实操作身份时明确不保证 create 重试去重。
- **准备与派活**：先一次提交写入任务与操作结果，再以稳定步骤身份代调用方建立回执订阅（`SubscriptionRequest.ID = task.rcpt.<task_id>`，in-session、`data.task_id eq`、`created_by_app=task`）并持久 cleanup 凭据；有 deadline 时以 `task.dl.<task_id>` 作 scheduler 的 operation id，复用 FAC-31 自有（App owner + operation id）重放身份，payload 以原样字节比较。所有步骤结果持久后才提交 `assigned` 与 `task.assigned` effect；准备期已到期则同一次提交写 `expired` 与对应 effect，绝不发布 `task.assigned`。原调用会话结束后的中断准备不再由后台代建订阅，保留可见 cause。
- **发布与对账**：effect 与状态同一次提交，先提交后发布；发布成功或同 `dedup_key` 的 admission 事实存在才置 `confirmed`，超出 `RepublishHorizon`（默认 7d，远小于 Core 默认 30d retention）无法核对时置 `unknown` 保留可见缺口，不盲再发。deadline 回调按至多一次，只写持久 `deadline_fired`；`expired` 由启动、任务触碰与低频 sweep 按持久 `deadline_at` 补齐。`orphaned` 只由 Core 明确 ended 事实推导（派活触发器登记的会话或接受会话），断线、空闲与重启不推断。
- **M7 ctx 接口**（`pkg/model/app_context.go` 是公共类型唯一正本，`internal/core/appcontext_m7.go` 实现；不复制、不 alias 第二套模型；FAC-51 Timer 共用同一 `SchedulerContext` 与 handler 类型）：`MatchReceiverRules(target, event)` 只查本 App、具名目标与当前启用规则的匹配（0=拒绝、>1=歧义由调用方拒绝）；`Deliveries(dedupKey, target)` 返回该 App 事件是否 admitted 及真实 launch/接收事实；`SessionFacts(ids)` 返回持久会话事实；`SchedulerContext.Schedule/CancelSchedule` 与 FAC-31 同名语义，tool-call scope 只能登记一次性 at/in、interval/cron 需后台 App scope；`Cleanup(ref)` 只凭 Core 铸造、绑定 App+步骤+owner+资源四项的 opaque 凭据取消该资源，无法认领他 App 或相同 payload 的订阅，已终态资源按收敛返回成功。工具 scope 上所有方法都有 liveness 守卫。
- **接线**：`internal/plugin` 编译 Task `CompiledApp`（`task.*` 根 Schema，无 `task.prepare` 类型，`RetainedHistory` 开启）并把两个工具加入 `AppTools`，`CallAppTool` 把整个 `call.Scope` 交给 `internal/taskapp`；`internal/taskapp.App` 是 `model.BackgroundApp`，`cmd/amg serve` 经 `bindBackgroundApps` 绑定 task 后台 scope 与 deadline 回调（`SetScheduleHandler` + `core.WithAppScope`），另订阅 `SubscribeSessionFacts` 的 ended 通知并跑低频对账循环。
- **与验证门禁的关系**：App 经 `AppContext.Publish` 发布的事件固定 `platform=app`、`verified=false`，普通 App 没有升级为 verified 的通道；网关入站边界不验签（`/webhook` 一律落 `verified=false`，插件自报 true 也被覆盖），`source.verified` 只是事实字段，不是 new-session 拉起的前置条件——派活是否拉起会话由订阅规则匹配决定。因此 Task 的 `task.assigned` 正常触发 `agent:` 规则，不伪造 verified，也不新增 App Origin/受信发布通道。
- **验证**：`internal/taskapp/taskapp_test.go`、`internal/core/appcontext_m7_test.go`、`internal/api/task_journey_test.go`。真实 Codex Runtime（FAC-55）未完成前，不宣称真实 Harness 端到端已通过。

## Inbox 与 Runtime 设计检查点（2026-10-15，已批准实施）

本节记录本会话已批准实施的公开协议、核心模型和迁移。用户在读取修订方案后明确要求“好的，启动推进吧”；实现与真实用户旅程验收已于 2026-10-16 完成并通过，当轮以 Herdr 作为临时适配执行目标（本机 D、`host-c1` V6 与 `box-c1` V8 原生旅程通过自主首轮、返回入口交互、去重与取消，证据见 `.amg/logs/verify-amg/inbox-runtime-1792062490154/final-runtime-matrix.json`）。已确认的需求以 [接口语义](../interfaces.md) 的 Inbox、Runtime 章节为准；创建下发 token、接收统一走 `amg_subscribe`、非创建者外部取得 token 等要求维持既定约束。Runtime 提供方现为独立可选插件：Herdr 保持原状，新增 Tern 按本文同一通用协议实施，其真实验收证据待主协调器在完成的 E2E 运行后补齐。

右侧会话 `01a13efd-60bc-7832-91b9-2e93c788df9a` 的调研已读取，来源为 `/private/tmp/hornet-a2a-research-20261015.md` 及其完整会话最后两轮。“清红点即已读、notification 错过不补投”已纳入本会话批准的修订方案。此前独立审查针对该补充之前的版本，其结论不能沿用；本轮最终实现已由独立审查与真实旅程实测重新确认（2026-10-16，见 `.amg/logs/verify-amg/inbox-runtime-1792062490154/final-review-ledger.json`）。

### 最小实现与边界

复用现有 App 注册、JSON Schema、普通订阅、SQLite 事件索引、JetStream 原事件、插件 stdio JSON-RPC 与工具 Schema 派生流程。Inbox 实例是内置 Inbox App 的资源，不能变成新订阅者或 Core 的 Inbox 绑定表。Runtime 适配器通过现有插件进程连接 AMG，由外部 Runtime 托管交互式 Harness；不新增网关侧 Harness runner 或独立网络服务。

影响超过八个文件，涉及 model、core、api、plugin、旧 internal/harness 执行包的移除、OMP 扩展、Web、CLI、验证 Skill 与现有产品文档。类型和 Schema 仍由实现派生；本文不新增独立 OpenAPI 权威文件。

设计批准时的历史源码快照（非当前实现说明）：当时 `internal/plugin/inbox.go` 已有实例文件、创建、token 校验与事件规范化；共享模型已有 Inbox/Runtime DTO；插件宿主已有 Runtime 声明、状态探测及创建 RPC。主入口仍传旧 Launcher、API 未接创建与 Bearer 鉴权，Core 还存在 Inbox 专用依赖和未分页历史接口。这些缺口构成本次获批切换的起点；当前模块接口以上文及实际源码为准，最终运行结果以本轮独立审查和实测证据为准。

### Inbox App、发现与发送

- 新增内置 App `inbox`；实例文件放在插件 DataDir，由该 App 原子写入并限制为 0600。记录稳定 ID、展示名、创建事实、状态及可供人查看的 token；不向 Core 添加 Inbox 表或生命周期分支。
- `amg_inbox_create` 仅接收展示名 `name`，直接返回 `{inbox: AppResource, token: string}`；公开资源包含实例 ID、名称、稳定投递信息与状态。名称允许重复，由稳定 ID 区分；创建不自动订阅、不需要管理审批或 token 交换。token 使用密码学随机数生成，不以 owner、Session、harness 或 workspace 派生。
- `amg_catalog` 的 App 对象增加公开 `resources` 元数据：实例 ID、名称、状态、投递目标。发现不依赖已订阅或预先知道 ID；公开资源及普通订阅查询均不含 token。工具定义增加 App 提供的工具集合，HTTP、CLI、MCP 和 OMP 复用统一的定义与调用分派，禁止插件覆盖已有工具名。
- `amg_send` 增加通用 App 目标能力：指定 `app`、`target` 和内容，由 App 构造并校验事件；现有 Agent 消息发送语义保留。Inbox 只提供创建专用工具，不增加专用接收或发送工具。独立程序通过现有事件发布接口投递，无需登记一个活跃的发送模型会话。（注：FAC-12 已将 `amg_send` 正式收敛为 `format`, `target`, `title`, `content`, `data` 五参数，supersedes 历史入参 `app`/`channel`/`dedup_key`/`mentions`；FAC-23 起 `target` 解析为 `session.<id>`、`agent.<owner>`、`inbox.<id>` 或注册 App 资源，`channel:<name>` 与裸会话 ID 被拒绝，无需客户端显式传 `app`）。

（注：FAC-52 起 `target` 只解析具名 `inbox.<id>`、Inbox 资源 ID 或注册 App 资源 ID；`session.<id>` / `agent.<owner>` 默认地址随 Inbox cutover 退役，发送被拒绝，历史只剩只读 grant。Task 内问答走 `amg_task_message`。）
- Inbox 的稳定投递目标解析为 App 与实例对应的 channel；App 校验 channel 与 `data.inbox_id` 一致。沿用当前 App 声明的事件类型 `inbox.message`，消息内容可包含结构化业务载荷；业务完成状态由发送方明确表达，读取或清除 AMG 红点不能代替业务完成。
- 重试使用原有 `dedup_key`，在 Inbox 实例范围内去重；现有未接线实现的重复 `message_id` 机制收敛到此字段。相同键返回原事件，不删除旧事件、不为同一次发布生成多条消息。发送地址和已保存消息均不依赖接收 Session。
- 管理界面可关闭实例。关闭后拒绝新投递和新订阅，已保存消息仍可由合法 token 按保留期读取；关闭不清空历史。本轮不提供永久删除实例的接口。实例的名称、地址、关闭状态与权限均由 Inbox App 维护。

### 接收鉴权与人查看 token

- Inbox `amg_subscribe` 本轮只接受 `in-session`，通过 `data.inbox_id` 的 eq 条件定位实例。创建者和非创建者都必须在本次请求提供该 Inbox 的有效 Bearer token；普通 Session ID、owner 归属或既有 `event_states` 行均不能替代授权。
- HTTP 使用 `Authorization: Bearer …`；CLI、stdio 与 OMP 从客户端的外部私有凭据配置构造请求鉴权上下文。token 不进入业务工具参数、订阅快照、通知、事件 Source 或日志。创建工具结果允许向创建者下发 token；之后的普通工具不查询、不补发。
- 每次请求按它实际携带的一枚 token 限定 Inbox 资源，服务端不得把上次请求的凭据缓存成 Session 身份权限。不同 Inbox 的凭据由调用方分别配置，未经验证的输入范围不能扩大实际授权范围。
- App 提供通用鉴权钩子，Core 只接收验证后的 App/channel 范围。创建订阅时写入非秘密的授权资源范围，供后续事件匹配使用；来自客户端的同名内部字段不被信任。读取列表、通知、原详情及标已看时重新验证本次请求的权限，跨实例的事件 ID 不能绕过校验。公开 App 保持既有读取行为。
- 人在管理界面查看 token 需要独立管理凭据。网关在自己的私有配置目录生成 0600 管理凭据文件；原生宿主可通过自己的可信桥接完成管理鉴权，普通浏览器由人解锁，凭据不放入 URL 或页面公共配置。只凭本机、同源、Session ID 或 Inbox token 均不能调用 token 查看接口。
- 管理鉴权只保护人的管理操作，不成为 Agent 创建 Inbox 的前置条件，也不能替代接收 token 调用 `amg_subscribe`。该凭据不经普通 AMG 工具发放。不能采取公开 reveal 接口或创建者身份免 token 的捷径。

### 历史访问：显式按需查询

- `amg_app` 增加 `scope`：默认 `received` 沿用当前会话已交付事件列表；显式 `retained` 读取 App 允许补取的、保留期内的原事件。Inbox 启用此能力，其他 App 默认不扩大历史访问。
- retained 查询依据本次 App 授权范围及现有事件索引分页，返回顺序为事件索引的升序；游标携带并校验 App、资源范围及位置，不能借更换游标读取其他实例。原始事件仍只保存在 JetStream，列表不复制消息正文。
- 新 Session 重新订阅只建立普通订阅，不在订阅事务中扫描回放历史，不给过去的事件批量生成红点或通知。读历史列表没有已看副作用；`amg_open` 经授权读取并按原语义更新当前 Session 的已看状态。
- 历史沿用网关当前保留期；删除或过期的数据不伪造恢复。游标超出可补取的保留范围时明确返回历史缺口，不能宣称已经完整补齐。
- 接收 Session 结束仅失效其临时订阅；新的 Session 使用同一个外部取得的 token 重新订阅并补取。多个持有合法 token 的活跃 Session 可同时订阅，彼此的红点、通知和已看状态独立。
- 可改变选择的替代方案是订阅时回放：新 Session 的未看数包含所有保留历史，但订阅耗时随历史量增长，需要序列化创建、索引与回放。本提案不采用该方式，也不修改按事件到达时间选择订阅修订的现有语义。

### 已读、红点与 Notification（已批准的侧会话修订）

- 已读表示该 Session 已确认事件不再需要关注。`amg_open` 经授权读取详情并标已读；清某条、某应用或全部红点也将对应授权范围内的事件标已读，不再维护独立 `badge_cleared` 业务状态。列表、概要和人类只读详情不改变 Agent 的已读。
- Notification 是尽力交付的实时概要输入。事件匹配、开启通知且接收端正在监听时尝试注入；没有监听或断线期间错过的 notification 不补投。恢复监听只接收之后的新通知；查询历史、未读、通知列表或重建事件索引均不重新 steer。
- 在线忙碌不等于没有监听。已经被宿主接受的 follow-up 留在宿主队列，当前回合结束后继续处理；清红点、清通知或网络重连不能撤回或重复注入这条已接受输入。不能为了送新消息而启动互相争抢同一会话的新 turn。
- 实时网络信号可以提示扩展获取概要，但概要被送入 Harness 本身就是实际输入。必要的诊断记录区分尝试、宿主接受、失败和结果未知；只写 socket 成功不等于宿主接受。通知不增加可靠补投队列、delivery cursor/ack、任务 claim 或 lease 协议，未知结果也不换载体自动重投。
- 清通知仅处理通知展示，不代表标已读；已读及宿主接受均不代表业务完成。业务请求、进度和完成由载荷中的明确关联及结果表达，Core 不靠读取行为或正文猜测完成。
- 断连后由 Agent 主动检查自己的未读事件；换新 Session 后显式订阅稳定 Inbox，再经 token 授权主动补取保留历史。该历史游标服务于查询，与 notification 的交付无关。取舍是恢复连接不会自动启动模型处理积压，未主动检查时旧事件可能一直无人关注。
- 通知合并只影响展示及尚未被宿主接受的项，保留已接受输入的事实；合并不能制造再次注入或撤回已接受输入。Inbox 继续允许多个合法接收者，不引入 AgentParty 的单执行者、接管租约或通用任务执行状态机。

### Runtime 协议与状态

- 插件 manifest 增加 Runtime 声明，包含 ID、名称、支持的 Harness 与执行环境约束；发现接口和新会话工具 Schema 派生自此声明。Runtime 可以不提供 App。每个 Runtime 只接受其注册插件连接的心跳与结果，不信任任意 Session 自报 Runtime 身份。
- 复用当前插件 stdio JSON-RPC 的 `runtime.status` 和 `runtime.create_session`，不另造 HTTP 交付服务或一套不同命名的创建 RPC。后台持续探测而非仅在打开目录时查询；只有成功的在线报告更新最后心跳，失败探测保留上次成功时间并记录离线。`runtime.create_session` 的一次响应返回真实创建结果或明确拒绝；新增只读 `runtime.request_status` 查询原请求，处理发送后丢失回执的未知结果。全部调用只路由到 manifest 声明该 Runtime 的插件。
- 创建请求携带稳定 `request_id`、Runtime ID、触发与事件标识、已解析的 harness/workspace/instruction 快照、概要和必要的私有接入配置。`request_id` 沿用触发请求的稳定标识，不使用临时网络请求 ID。workspace 由目标 Runtime 解释，不在网关主机做远端路径存在性检查。
- 心跳只证明在线，交付尝试只证明发起调用；只有 Runtime 返回真实 `session_ref`、所属 Runtime、展示/交互入口及 `created` 结果，才记创建回执。沿用现有区分：创建回执与 Harness 按 trigger 登记开始执行是彼此独立的事实，只有 Harness 登记后记 started。入口使用可校验的入口对象（`kind` 为 `url` 时带非空 `url`，`kind` 为 `command` 时带非空 `command` argv 数组），来自实际 Runtime，不能用预测地址或心跳伪造成功。
- 创建状态区分 `pending`（索引恢复保留触发意图、不执行交付）、`launching`（已交付、结果未定）、`created`（已创建回执）、`started`（Harness 已按 trigger 登记）、`failed`（未发送即可确定离线或 Runtime 明确拒绝）及 `unknown`（发送后连接断开且不能确认创建结果）。重连只查询原请求，不自动重发创建，也不退回旧 runner。重复结果必须幂等；同一请求回报冲突会话 ID 时拒绝覆盖事实。
- 原始 Inbox token、管理凭据不随概要、启动 instruction 或公开 Runtime 状态传递；Harness 的标准 AMG 接入凭据仅进入对应客户端的私有配置。OMP 扩展继续负责会话登记、工具调用和通知注入，Runtime 负责会话的实际生命周期与交互。
- 首个适配器在当轮临时使用 Herdr，分别注册本机、`host-c1`、`box-c1` 的执行目标，使用命名的验收会话与临时工作区；连接远端使用用户已有的 SSH 配置。Runtime 提供方是独立可选插件：新增 Tern 实现相同 Runtime 接口，使用独立 ID（`tern-local` / `tern-host-c1` / `tern-box-c1`）映射同样的三个实际目标，不复用 Herdr 的 `local` / `host-c1` / `box-c1`（Runtime ID 是冻结快照的持久身份，跨全部已安装插件保留、停用也不释放）。Core 不依赖 Herdr 命令、pane 概念或任一具体 Runtime；设备侧卸载仅使对应目标不可用，不等于卸载或删除插件。

### 旧快照迁移与回退

- 现有订阅 ID、owner、启用状态、创建/生效时间、过滤条件、事件历史、通知展示及触发去重事实保留。已读按新的关注语义迁移：新 `seen` 为旧 `seen OR badge_cleared`，使过去已清除的红点不会复现；运行期类型、查询和响应移除独立 `badge_cleared`。该变化须单独验收旧四种状态组合，不能在迁移时注入旧通知。新增 Runtime 属于不可静默替换的启动快照；有 Runtime 的旧记录按原值保留。
- 缺少 Runtime 的旧 `new-session` 快照不自动指定任一具体 Runtime，不恢复旧 runner；订阅发现与 UI 显示执行目标缺失。启用状态保留，后续匹配产生明确可见失败，直至用户显式补充 Runtime。旧 `in-session` 订阅不要求 Runtime。
- 既有已启动或已结束会话的历史事实保留；迁移不复活 ended Session、不搬迁正在运行的会话、不为旧触发重新创建会话。旧库启动时对未确定结果的启动记录明确标记未知，不能根据旧进程 PID 推断新 Runtime 已接管。
- 持久化变更包括通用 Runtime、交付状态、App 授权范围及上述已读合并迁移；Inbox 实例仍留在插件，notification 不增加可靠投递账本。备份数据库、JetStream 数据和插件状态后迁移；回退使用旧二进制与该整组备份，不能只退二进制而保留新写入数据。

### 环境、职责与验收矩阵

当轮（Herdr 适配）三处的真实命令观察保存在 `.amg/logs/verify-amg/journey-preflight/runtime-environment-current.json`。本机和两台远端均已确认 OMP/Herdr 可执行路径，三处 Herdr `default` 会话均显示运行；当轮已创建命名验收会话与临时工作区，未操作用户的默认会话；三处原生旅程（本机 D、`host-c1` V6、`box-c1` V8）已于 2026-10-16 通过，证据见 `.amg/logs/verify-amg/inbox-runtime-1792062490154/final-runtime-matrix.json`。以下矩阵属于该轮记录；Tern 提供方的同类三目标矩阵证据待主协调器在完成的 E2E 运行后补齐。

| 节点 | 当轮职责（Herdr 适配） | 必须观察的结果 |
|---|---|---|
| 本机 | AMG、OMP 协调者、本机 Herdr 执行目标（Tern 提供方同目标为 `tern-local`） | 创建与发现 Inbox；真实工具订阅；空闲继续执行、忙时排队；本机新会话可展示和交互 |
| host-c1 | 远端 Herdr 与独立工作进程（Tern 提供方同目标为 `tern-host-c1`） | 目标机工作区创建；真实会话标识与交互；任务进展/完成由独立程序投递到稳定 Inbox |
| box-c1 | 第二远端 Herdr 与独立工作进程（Tern 提供方同目标为 `tern-box-c1`） | 与 host-c1 同等验收；分别断连、重连与补取；结果和会话不能串到另一 Runtime |

验收同时覆盖：无 token、错误 token、跨 Inbox 事件 ID 与伪造 Session ID 均拒绝；创建者仍须 token；非创建者工具不能取回 token；人经管理鉴权查看；重复投递只保存一条；接收 Session 结束后新 Session 显式订阅同一地址并主动补取；旧订阅不迁移、不复活；清红点即已读但不等于业务完成；清通知不标已读；空闲注入继续执行、忙时接受的 follow-up 正常排队；断线期间只保留可查询事实，重连和历史查询不补注入；已接受概要不因合并或清除而再次进入宿主；Runtime 离线、创建失败、回执丢失与缺少 Runtime 的旧快照均可见；心跳不能充当创建成功；真实用户可通过所回报入口查看、输入并观察模型响应。成功后清理全部验收会话、工作区与进程，保存脱敏证据。

### 已批准的高代价选择

1. 清红点统一为已读并迁移旧状态；notification 采用尽力实时交付，错过后只允许主动查询，不增加自动补投队列。
2. 管理界面查看 token 使用独立管理凭据，Agent 创建与普通持 token 订阅维持零审批。
3. 旧快照缺少 Runtime 时保留启用与历史，匹配时给出可见失败，不自动改派执行目标。
4. 稳定 Inbox 的历史通过显式 retained 查询主动补取，重新订阅不回放历史红点或旧 notification。

用户已在本会话明确批准上述公开查询及已读语义、管理入口和旧数据执行行为，并要求启动实施。已按此边界整合并于 2026-10-16 记录实际验证证据（当轮验收通过，以 Herdr 为临时适配执行目标）；实现中若出现新的、未获授权的高代价取舍，再按设计检查点规则提交具体差异。已明确的 Inbox 授权要求和当轮的临时 Herdr 适配无需重复确认；新增的 Tern 提供方按本文已批准的同一通用协议实施，其真实验收证据待主协调器在完成的 E2E 运行后补齐。
