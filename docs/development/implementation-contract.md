# AMG M1～M4 实施契约

状态：M0 已完成，M1～M4 已授权。协调者选择 Go 单模块 `github.com/arcadia/amg`，嵌入官方 NATS JetStream，SQLite 保存关系状态。此为实施决定，不代表构建或平台接入已通过。Mac 采用 AppKit/WebKit 薄壳，必须实际验证。Rust 候选关于构建与 DMG 的实证已撤回。用户已批准之前三页、统一 Pad 与接入引导；不新增人工规则配置表单，配置文件/CLI 的规则与实际结果须解析并只读展示。

## 数据与模块所有权

协调者拥有 `go.mod`、`internal/model/`、`contracts/`、`schemas/`、`internal/api/`、`cmd/amg/`、`Makefile` 和最终集成。amg-design-go 拥有 `internal/core/`（嵌入 Broker、SQLite、规则分发与状态查询）。amg-design-rust 转任插件实现，拥有 `internal/plugin/`、`examples/plugins/` 和插件 SDK 文档，使用 Go 实现。amg-harness 拥有 `internal/harness/`、`extensions/` 和 Harness 能力文档。amg-ui-review 拥有已批准范围的生产 `web/`，规则与结果只读展示，无人工规则配置表单。

共同类型位于 `internal/model/model.go`。依赖方向：model 无项目依赖；plugin/harness/core 依赖 model；core 接收 model.Catalog、model.Launcher；api 依赖 core；cmd 组装插件、launcher、core、API。不得创建另一套状态机、模型或用户工具语义。

## 统一数据形状

Event 为不可变唯一信封，字段 id/app_id/type/channel/dedup_key/merge_key/occurred_at/received_at/summary/data/source；data 保留原始 JSON，source 区分来源格式与验证状态。Subscriber 为 agent 或 session，AgentSettings 严格三字段 harness/workspace/args。Subscription 和 PersistentRule 使用同一 `[]Condition`，每项 path/op/value，op 仅 eq/in。path 为点分嵌套字段路径，作用于完整 Event JSON，JSON 数值统一按 number 匹配，缺失不匹配，null 与缺失不同。平台声明字段来自 data 及信封元数据。未知字段/错误类型在入口拒绝。

SessionState 为 active/idle/ended；断开连接不改变为 ended。只有 Harness 显式结束或 AMG 托管子进程实际退出结束 Session，锁文件仅佐证。Subscriber 的 connected 是连接观察。恢复连接沿用同一 ID；不得恢复 ended 会话。

EventState 按 (subscriber_id,event_id) 唯一，seen/badge_cleared/notification_cleared/notification_replaced 独立。持久 agent 接收者也有自己的事件引用和只读 Pad；触发新 session 再建立该 session 的独立状态。所有原始 Event 仅 JetStream 保存一份，SQLite 保存引用/索引/去重和状态。去重按 (app_id,dedup_key) 在有限保留期内稳定；JetStream 短去重窗口不能替代整个事件保留期去重。接收时计时，读取/重投不刷新。重启后从持久分发游标接续，历史补读不补触发新会话。不承诺跨 SQLite/NATS/子进程的恰好执行一次；记录 pending/launching/started/failed，崩溃不盲目重复启动，失败显式可见。

## 核心对外 Go API

`core.New(ctx, core.Options{DataDir,Retention,Catalog,Launcher}) (*core.Service,error)`；Close() error。

Service 方法均使用 context：Ingest(ctx, model.Event) (model.Event,error)；RegisterSession(ctx,model.Subscriber) (model.Subscriber,error)；EndSession(ctx,id) error；PutAgent(ctx,model.Subscriber,model.AgentSettings) error；PutRule(ctx,model.PersistentRule) (model.PersistentRule,error)；DeleteRule(ctx,id) error；Subscribers(ctx) ([]model.Subscriber,error)；Rules(ctx,subscriberID) ([]model.PersistentRule,error)；Subscriptions(ctx,subscriberID) ([]model.Subscription,error)；Subscribe(ctx,sessionID,model.Subscription) (model.Subscription,error)；Unsubscribe(ctx,sessionID,subscriptionID) error；Apps(ctx,subscriberID) ([]model.AppBadge,error)；Events(ctx,subscriberID,appID,cursor string,limit int) (model.EventPage,error)；Detail(ctx,subscriberID,eventID string,markSeen bool) (model.EventDetail,error)；Notifications(ctx,subscriberID) ([]model.Notification,error)；Clear(ctx,subscriberID string,model.ClearRequest) error；Wait(ctx,subscriberID string,timeout time.Duration) (*model.Notification,error)；Triggers(ctx,subscriberID) ([]model.Trigger,error)；Send(ctx,sessionID string,model.SendRequest) (model.Event,error)。

Detail(false) 纯只读，人类接口只用 false；Agent amg_open 使用 true，并在 API 层进行字段投影与字符分页。Events 游标是排他接收序号字符串，默认新到旧，返回 next_cursor。结束会话保留历史状态至事件到期并停止新接收；历史查询不产生红点。每 session 默认接收自己的 direct 消息，频道以 Channel 通配订阅，正文 @ 不作匹配。

## 插件接口

`plugin.New(ctx,plugin.Options{DataDir}) (*plugin.Registry,error)`；Registry 实现 model.Catalog：Apps() []model.App；Validate(appID string,conditions []model.Condition) error；Normalize(appID string,event model.Event) (model.Event,error)；Recognize(ctx,headers map[string]string,body json.RawMessage) (model.Event,error)；Dispatch(ctx,model.BehaviorEvent) error。Close() error。另提供 Install(ctx,path string) error；SetEnabled(ctx,id string,enabled bool) error；Uninstall(ctx,id string) error；Plugins() []model.PluginInfo。

每个 App 提供标准 JSON Schema 2020-12（`App.Schema`，作用于完整 Event 信封），作为可订阅字段、类型和枚举值的权威声明；`Fields` 和 `EventTypes` 是从 Schema 解析出的目录视图，不维护平行真相。平台 `type`、`data.action`、结论和状态等字段明确声明 enum，nullable 按 Schema 定义。规则解析按该 App Schema 校验 eq 值、in 数组逐项的类型和枚举；未知字段、无效枚举或混合类型拒绝，并返回路径和允许值。不同事件类型的限制按 Schema 分支解释。Schema 用于规则发现与校验，事件原始数据完整保留，不因目录删未知正文。外部 App 同样必须声明 Schema；只提供 App 图标与泛型条件不足以通过验收。参数化规则模板、配置文件解析、amg_catalog/amg_validate 与界面只读目录共用这一 Schema。概要统一 title 40/body 120 Unicode 字符；不调用模型。内置 agent_message/webhook，GitHub/Linear 同时实现。Recognize 无插件匹配时归 webhook，格式识别标未验证。Registry.Normalize 处理统一概要/归属/去重字段，不复制载荷。外部插件 stdio JSON-RPC，显式启用的无 App 下游行为与故障隔离；示例新增 App 与无 App 插件可实际运行。生命周期保持历史 Event 和状态，禁用只影响后续。

## Harness 接口

`harness.New(harness.Options{GatewayURL,ExtensionPath,SessionDir}) (*harness.Manager,error)`；Manager 实现 model.Launcher：Launch(ctx,model.LaunchRequest) (model.LaunchResult,error)；Notify(ctx,sessionID string,model.Notification) error；Close() error。LaunchRequest 含 trigger_id/event_id/agent_id/settings/summary/instruction，仅这些生成初始输入。须真正启动新 OMP 并得到权威 UUID，exec.Start 不算成功。启动时用 AMG URL/trigger ID 登记会话，先建立 EventState 再交初始输入，避免工具读事件竞态。无模型配置/认证时报告实际错误，不假 fallback。扩展负责 session_start/session_shutdown 登记、真实 amg_* 工具、notify 拉取并注入当前 session；仅本轮结束表示 idle。八个 Harness 记录版本、工具路径、身份/启动/注入证据，不可用者明确前提，不虚构。

## 传输

HTTP 基础 `/api/v1`，管理端 subscribers/agents/persistent-rules/apps/plugins；只读 subscriber/{id}/apps/events/notifications/triggers。`POST /webhook`；`POST /api/v1/events`；Harness `POST /api/v1/sessions` 与 `POST /api/v1/sessions/{id}/end`。Agent `POST /api/v1/tools/{name}`，JSON 参数，`X-AMG-Session-ID` 必须标明会话；不允许借 Agent 工具写持久设定/规则。SSE `/api/v1/stream` 为只读实时失效通知，客户端刷新真实数据。stdio MCP 与 Remote Streamable HTTP `/mcp` 共用同一工具 handler；MCP session token 与 Harness Session ID 分开，显式 AMG ID 推荐，不把 HTTP 请求当新工作会话。

CLI `amg serve --data-dir --listen --retention`、`amg tool <name> --session <id> --json <object>`、`amg mcp --url --session`、`amg session register/end`、`amg agent set`、`amg rule put/delete`、`amg plugin install/enable/disable/uninstall`。工具 amg_apps/app/open/notifications/clear/wait/subscribe/unsubscribe/send，加 amg_catalog/amg_validate 用于专业平台规则发现。默认静默，工具返回/推送不标已看；只有 open 标已看。

## 验证与证据

工作者不跑 build/lint/test/formatter，协调者集成后运行。交付需行为测试覆盖隔离、通知替换、去重跨重启、保留到期、失败与不重复启动等消费者可见不变量。make check 构建/vet/行为测试；make smoke 实际启动服务、投递 GitHub/Linear、CLI/MCP、真实 OMP 新 Session 和两种外部插件。Mac 实际走查另记。UI 未批准保持 blocked，独立后端继续。每失败验收最多三轮，凭据/不可用平台明确标阻塞。无占位实现、echo 启动器或伪通过。
