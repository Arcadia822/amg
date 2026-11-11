# App 上下文（Context API）实施契约

> **状态**：规划方向已获用户同意；D1/D2 已按推荐作为公开协议的实现方案采用，按 §8 行为验收，用户本轮未逐字段定案；D3/D4 与用户已确认的窄范围交付事实查询、准备资源清理（T5/T7）是同一能力，随 M7 后端与 SDK 实施、按行为验收。存储方向与初始后端已由用户明确（见 [App 存储契约](app-storage-contract.md)，FAC-56 属 M5）。未通过功能验收前不宣称已交付。
> **实现状态（2026-10-27，主线 `9199bc9`）**：FAC-56（`77916e1`）、FAC-20（`9fde702`）、FAC-21（`1943ec3`）与 M7 窄接口（FAC-31 `0a48dbd`、FAC-32 `abf2517`，Task 消费方 FAC-33 `9199bc9`）均已合入主线，`pkg/model/app_context.go` 是公共类型唯一正本，`internal/core/appcontext_m7.go` 为实现。下方按行为验收的约定仍然有效；未覆盖到的行为不因合入而视为已验证。
> **关联文档**：[Task 实施契约](task-contract.md) · [App 存储契约](app-storage-contract.md) · [AMG App 体系、缺口、架构改动与里程碑（整合版）](../research/2026-10-25-app-roadmap.md)
> **涉及任务**：FAC-20（App 上下文 API 与代建订阅）、FAC-21（插件 SDK ctx API）、FAC-33（跨 Harness 派活与回执）、FAC-54（基础 new-session 启动限额与可见降级）、FAC-55（Codex Runtime 启动适配与权威会话登记）。

---

## 1. 范围与能力分期

App 上下文是 Core 向内置 App 与外部插件统一暴露的编程界面。外部插件通过 Plugin SDK 使用同构的 API 签名，底层由 stdio 双向 JSON-RPC 2.0 承载。产品未上线前协议直接调整，不保留旧接口兼容层。

| 里程碑 | 交付范围 | 验收边界 |
| :--- | :--- | :--- |
| **M5 消息与订阅契约切换** | App scope 与工具调用 scope；完整 Publish、Subscribe；按 App 命名的 ctx state 读写（[存储契约](app-storage-contract.md)，FAC-56）；双向 RPC 分流与再入；撤除 `management.key` 门禁，保留 Inbox 接收 token | 真实外部子进程主动发布、工具内代订阅和必要的同插件回调均完成；订阅归属与取消可观察；读写仅经 ctx，无路径与 SQL 暴露 |
| **M7 Task 与恢复语义** | 调度器的单次、周期、cron；同批交付调度 SDK、生命周期钩子与现有会话事实查询 | App 到期回调与停机单次补发；Task 对明确结束事实对账；Timer App 仍在 M10 |

---

## 2. 模块边界与状态所有权

| 模块 | 拥有的决定与状态 | 对外提供 |
| --- | --- | --- |
| Core | 事件准入、索引、订阅及修订、Session 事实、Runtime 交付事实、持久状态引擎 | 发布、订阅、查询、Runtime 协议与状态读写（[存储契约](app-storage-contract.md)） |
| Plugin Host | 子进程代际、帧分流、待响应请求、取消与超时 | 双向 stdio 传输与 scope 绑定 |
| App | 自身 Schema、资源、业务状态和资源 token | 领域工具与事件 |

调用者旅程如下。Agent 调用外部 App 工具，宿主将当前 App 和调用会话绑定到一次短期 scope。App 在工具处理中代调用方建立订阅，随后发布本 App 事件，Core 经普通订阅产生红点或通知。工具返回后该调用 scope 失效，插件长连接产生的后续事件使用无 caller 的后台 App scope。

1. **Core 服务**：唯一拥有事件信封校验、分发与持久化索引；拥有订阅规则权威存储与规则匹配；维护会话事实（`RegisterSession`、`EndSession`）；记录 Runtime 与 Trigger 启动结果；唯一拥有持久状态引擎与 data-dir（见 [App 存储契约](app-storage-contract.md)），配置和数据读写经 ctx 的命名 document 能力交给 App，不透出 SQL 或文件路径。Core 不维护业务任务状态，不提供通用可靠消息总线。
2. **Plugin Host**：拥有插件子进程生命周期、进程代际（generation）、stdio 帧分流器与调用超时控制器。Plugin Host 不持久化业务数据。
3. **App 模块**：内置 App（Inbox、Task、Unrecognized）与外部插件拥有自身领域数据模型、Schema 校验规则与资源凭据。
4. **调用作用域隔离**：
   - **短期工具调用 Scope（`ToolCallContext`）**：在 Agent 触发工具调用时创建，绑定当前调用的短期 caller 上下文（`SessionID`、`AgentID`、`Workspace`）。允许代表当前调用方创建订阅（自动标记 `created_by_app`），允许发布本 App 事件。工具返回或 context 取消后该作用域立即作废。严禁缓存已取消调用的 caller 引用，严禁伪造 caller 身份。
   - **后台 App Scope（`AppContext`）**：用于插件长连接（如飞书 WebSocket）、外部 webhook 转发或后台 worker。该作用域仅持有持久化的 App 身份，没有短期 caller 上下文。仅允许以本 App 身份发布事件，或在 M7 注册与执行后台定时/生命周期钩子。禁止调用需要 caller 绑定的操作（如代建会话临时订阅）。

---

## 3. 概念类型与接口签名

以下定义为 Go 概念类型与纯接口签名，不包含实现占位代码。

```go
type AppContext interface {
	AppID() string
	Publish(context.Context, EventDraft, OperationRef) (EventReceipt, error)
}

type ToolCallContext interface {
	AppContext
	Caller() CallerRef
	Subscribe(context.Context, SubscriptionDraft, OperationRef) (SubscriptionReceipt, error)
}

// 以下能力仅随 M7 的完整后端交付，M5 不暴露不可用方法。
type SchedulerContext interface {
	AppContext
	Schedule(context.Context, ScheduleSpec, OperationRef) (ScheduleReceipt, error)
	CancelSchedule(context.Context, ScheduleID) error
}

type LifecycleContext interface {
	AppContext
	RegisterSessionHook(context.Context, SessionHook) error
	SessionFacts(context.Context, []SessionID) ([]SessionFact, error)
}

// 状态与配置读写，完整签名与持久语义见 App 存储契约。
type StorageContext interface {
	Store() DocumentStore
}
```

签名表达领域边界；D1/D2 已按推荐采用为实现方案，D3/D4 与已确认的 T5/T7 是同一能力，随 M7 实施并按行为验收。`EventDraft`、`SubscriptionDraft`、`CallerRef` 等复用或由现有 `model.Event`、`model.Subscription`、登记会话事实映射，不另建第二份 JSON Schema。事件业务数据沿用 `json.RawMessage`，避免经 `map[string]any` 解码损失大整数精度。App ID、caller、`created_by_app` 由宿主绑定，插件工具参数不能覆盖。

状态与配置读写经 `StorageContext.Store()` 返回的 `DocumentStore`：按 App 命名 document `Read` 与 CAS `Commit`，作用域绑定 App，插件不能自传 app 或路径。错误形态、持久语义与故障矩阵见 [App 存储契约](app-storage-contract.md)。

`ctx.Publish` 与其他入站路径共用完整事件准入。宿主先绑定真实 App 与 scope，经所属 App 的规范化和发布授权，使用该 App 已编译的根 JSON Schema 校验完整信封，成功后才持久化、匹配订阅。事件类型、业务字段或信封不合法时返回明确的校验错误，不生成事件、红点或启动触发，不能用“来自本 App”替代 Schema 校验。

订阅字段名与默认值沿用实现，包括 `enable-notify`、`new-session-setup` 与完整的 `runtime`、`harness`、`workspace`、`args`、`instruction` 启动快照。M5 不因为 ctx 接入另造同义 DTO 或改变公开字段拼写。`OperationRef` 表达可选、真实的业务操作身份，不是新工具参数。

---

## 4. Wire 协议、RPC 分流与再入控制

外部插件子进程经 stdio 使用 JSON-RPC 2.0 协议通信。

### 4.1 Request-ID 与 Operation-ID 分离

1. **Request-ID（传输层）**：单调递增整数或短字符串，由各自主叫方生成。它的生命周期严格限于单次 RPC 往返。调用超时、context 取消或进程换代后，Plugin Host 立即将该 Request-ID 记为 retired。后续若有迟到的响应帧到达，一律丢弃，绝不串入后续调用。
2. **Operation-ID（业务层）**：沿用 HTTP、MCP 和宿主内部传递的真实操作身份。一次工具调用的多个写操作还需稳定的步骤标识，不能只用 Task ID 去重不同的进度或终态。按 App、操作类型与稳定操作身份限定去重范围，同身份不同载荷显式冲突。无真实身份时不伪造重试去重保证。传输超时仅表示调用方停止等待，已经提交的写入不会自动回滚。

### 4.2 进程代际（Generation）与 App 绑定

1. Plugin Host 为每个插件子进程分配唯一的进程代际编号（`generation`）。
2. 子进程崩溃、被杀死或重新启动时，`generation` 递增。
3. 所有已发出的 RPC 请求均绑定当时的 `generation`。旧代际进程退出的同时，其所有在途请求立即终止并返回进程退出错误；即使旧进程残留管道输出，帧读取器遇到代际不匹配也直接丢弃。
4. 反向请求包含方法、参数、当前 `call_id` 或后台 scope 标识。宿主按当前进程连接与清单绑定 App，不接受插件自报的 caller、App 或 generation 扩大范围。工具 scope 标识只在当前工具调用存活期间有效；后台 scope 不包含调用方。请求 ID 按方向与 generation 配对。
5. M5 方法集限于 `ctx.publish` 与 `ctx.subscribe`。M7 才加入调度、取消定时、生命周期注册与会话事实查询。`publish`、`subscribe` 必须使用带响应的请求帧，禁止用无确认通知声称写入成功。精确线字段与错误码按 D1 采用的实现方案由实现派生，按 §8 行为验收。

### 4.3 双向 RPC 解耦与再入死锁消除

1. **独立读取与写入所有权**：保留现有每代进程一个 reader 的不变量，增加请求、响应和通知分流。读取协程不执行业务等待；帧写入串行，响应按方向、generation 与 request ID 配对。Core 等待外层工具返回时，不占用反向处理或必要的插件回调需要的执行槽。
2. **多路分流（Demux）**：
   - 响应帧（带 `id` 且无 `method`）：按 `id` 唤醒等待的客户端请求；
   - 请求帧（带 `id` 且有 `method`）：派发给 Core API 处理协程；
   - 通知帧（无 `id` 且有 `method`）：直接异步分发，不阻塞读取协程。
3. **消除再入死锁**：当 Core 调用插件的工具方法时，插件在工具执行逻辑内反向调用 Core 的 `ctx.Publish` 或 `ctx.Subscribe`。反向调用的请求帧直接由独立协程处理，不与外层工具调用的响应等待通道竞争同一槽位。
4. **必要回调可完成**：Core 处理 `ctx.Publish` 或 `ctx.Subscribe` 时，如需同插件的 normalize 或 App 授权，宿主和 SDK 必须允许这条有限调用链完成，不以 `ErrReentry` 规避。规范化与授权处理本身不得再次发起发布、订阅或递归工具调用。对额外工具递归显式拒绝，不影响正常链路。实现由独立分发或本地等价处理满足同一语义，不能强制所有逻辑搬到子进程。

### 4.4 调用异常处理

1. **超时与取消**：宿主停止等待并注销当前 Request-ID，通过已协商的取消通知尽力告知对端。取消只停止尚未提交的工作，响应丢失不撤销已经持久化的事件或订阅。取消帧的方法名按 D1 的实现方案在实现中确定，不借用保留命名空间作为既定标准。
2. **响应丢失与进程退出**：区分明确拒绝、尚未发送与已发送但结果未知。只有具备真实操作身份且实现提供去重事实时，才允许按同身份查询或重发；否则写结果保持未知，不自动重复写入。

---

## 5. 事务边界、订阅规则与安全策略

### 5.1 事务边界

1. **无跨服务分布式事务**：Core 提供的 `ctx.Publish` 与 `ctx.Subscribe` 为独立单步操作，不与外部插件或 Task 存储建立分布式两阶段提交。
2. **Task 局部原子性**：Task 状态、待发 effects 与操作记录在同一份命名 document 中一次 `Commit` 提交（见 [App 存储契约](app-storage-contract.md)）。发布 Core 事件、建立回执订阅与调度登记分别是独立操作，Task 的准备、恢复与失败规则见 [Task 契约](task-contract.md)，不能宣称跨这些操作自动回滚。
3. **状态 API 不提供跨 document 事务**：`Commit` 的原子边界是单份 document，CAS 冲突是并发正常状态。

### 5.2 订阅归属与匹配规则

1. **订阅归属调用方**：`in-session` 的 `owner_id` 为当前登记 Session，`new-session` 的 `owner_id` 为当前调用会话已绑定的稳定 Agent 身份。`created_by_app` 为当前 App ID，不是插件 ID。ctx 不接受任意其他 owner，不绕过交付模式、Schema 或 Inbox token 校验。
2. **可见与可取消**：该订阅在管理界面可见，调用方可使用 `amg_subscriptions` 查询，并可使用 `amg_unsubscribe` 取消。App 不得创建脱离调用方所有权的孤儿订阅。
3. **事件到达时间权威**：订阅匹配严格以事件到达网关的时间（`event.ReceivedAt`）对应的有效规则快照为准。
4. **不回放旧事件通知**：新订阅生效后，仅对后续到达的新事件进行匹配。Core 不向新订阅回放历史旧事件，也不补发旧通知。
5. **具体资源与临时线程**（FAC-428）：`resource_id` 复用 canonical 资源 ID，不能把逻辑 App ID 当作具体实例。App 工具声明自身资源，Core 在调用插件前检查真实 caller 的稳定 owner。只有仍有效的 App 工具 scope 可以代当前 Session 建立 `session_scoped` 精确资源/channel 订阅；普通工具参数或管理订阅不能伪造这项 App 权限。范围终态保留原 Session，后台发布只经过统一准入，不获得任意代订阅权。

### 5.3 门禁调整与 Token 隔离

1. **落实 P1 原则（撤除管理门禁）**：AMG 依赖网络拓扑（本机 loopback、Tailscale 或安全内网）作为边界，连上网关即视为可信网络调用。`management.key` 校验逻辑已在 M5 撤除（FAC-18 `92db854`：移除 `amg management key` CLI 与 Mac 壳凭据注入），所有管理端点直接向内网开放；非 loopback 监听时在日志与 `hello` 接口输出未鉴权提示。
2. **保留 Inbox Token**：Inbox App 具名收件箱使用的 token 是 Inbox 自身的资源访问凭据，并非 AMG 平台网关鉴权。Inbox 验证 token 的逻辑完整保留在 Inbox App 内部。

---

## 6. M7 调度器与生命周期事实说明

### 6.1 Core 调度器完整保留

Core 调度器是系统底座组件，服务于定时截止、汇总投递与轮询机制。M7 完整交付调度器全部能力，不缩减为仅单次调度：

- **单次触发（at / in）**：在指定时间戳或相对延迟后触发一次；
- **周期触发（interval）**：按固定时间间隔循环触发；
- **标准 cron 触发**：按标准 cron 表达式周期触发。

调度任务持久化于 SQLite。停机期间错过的触发，在系统恢复后只补发一次并打上迟到标记（`late: true`）。面向 Agent 的交互式 Timer App 延后至 M10，按需实现。

- **回调至多一次**：调度回调按至多一次投递，不建立独立的可靠重投队列；漏掉的到期回调由 App 侧核对恢复。Task 在启动、读取与生命周期时机核对未终结任务的持久 deadline，并按需周期核对，据此补齐 `expired`；不为此新增独立 monitor 引擎，也不借此改动 FAC-31 调度器的投递队列范围。

### 6.2 生命周期仅限事实通知

1. **事实驱动而非语义推断**：Core 会话服务只在会话发生显式状态变化（如调用 `EndSession`）时，向已注册钩子的 App 发送 `SessionFact{Status: "ended"}`。
2. **不建复杂事件总线**：Core 不做通用的可靠生命周期事件平台，不持久化生命周期事件队列。App 钩子处理失败时自行依靠会话事实接口对账。
3. **结束事实不推断**：断线、空闲、插件或 Hub 重启均不代表 Session ended。Task 只对已经绑定的执行 Session 查询明确结束事实，并按 Task 终态规则决定是否生成 `orphaned`。Core 不写 Task 状态。

---

## 7. 设计取舍：采用方案与实施边界

| # | 议题 | 备选方案 A | 备选方案 B | 采用方案 / 推荐与依据 |
| :--- | :--- | :--- | :--- | :--- |
| **D1** | 双向 API 的线字段与取消协议 | JSON-RPC params 携带 `scope_id`、`app_id`、`input` 和可选 `operation_id`、`step_id`，宿主核对连接绑定；取消用协商的 `ctx.cancel` 方法。 | 将 scope 编入逐次方法标识，并为调用取消使用独立控制通道。 | **采用 A（实现方案，按行为验收）**。复用现有 stdio 与帧分流，避免第二条连接；作用域分离已经确认，具体线格式与错误分类随实现派生、按行为验收，不逐字段另行确认。|
| **D2** | 必要同插件回调的执行结构 | SDK 和宿主共同分流，允许工具、Core API、规范化或授权的有限调用链。 | SDK 在插件内提供与 Core 完全等价的本地规范化和授权，再提交 Core。 | **采用 A（实现方案，按行为验收）**。复用现有 Core 准入和插件规则，避免两套验证政策；须以真实进程验收。额外递归工具调用均拒绝。|
| **D3** | Task 所需的窄查询扩展 | M7 ctx 增加本 App 的接收规则和派活交付事实查询，返回领域事实而非表结构。 | 仅靠发布、代订阅和会话事实。 | **采用 A，用户已确认 T1/T5 推荐行为**。只查询本 App 与具名派活目标，不开放 Core SQL 或其他 App 的交付记录。|
| **D4** | App 创建的准备资源如何清理 | 创建回执返回按 App、步骤和资源 ID 限定的后台清理能力。 | 仅原调用会话重试或结束时清理。 | **采用 A，用户已确认 T7 推荐行为**。可恢复失败准备，但不能创建订阅或取消其他 owner 的任意规则。|

D1、D2 按推荐作为实现方案采用，精确线字段、错误码和取消方法由实现派生并按 §8 验收。D3、D4 与用户已明确采用的窄范围交付事实查询、准备资源清理是同一能力，不因文档编号不同重复要求确认。M5 先交付发布、代订阅与存储，M7 随 Task 对接 D3、D4 后端与 SDK；未完成部分不计作已交付。

以下事项已经确认，不重复列为待决策项。插件只能发布自己 App 的事件，代订阅仅限当前调用方，工具 scope 随调用结束失效，后台 scope 不保留 caller。新会话启动限额由 FAC-54 统一提供，本契约不增加新的事件摄入限流项目。

Task 保留每个 Session 的独立 seen，不新增 owner 共享未读账本。跨会话回执采用用户已确认的 Task retained 原事件查询，不复制为 Inbox 事件。同 App 查询不得遍历其他 App 的交付或替任意 owner 建订阅。

---

## 8. 验收矩阵

| 编号 | 场景 | 前置条件 | 验证动作 | 预期结果 | 里程碑 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **TC-CTX-01** | 内外 App 行为一致 | 同一接收会话分别调用内置与外部 App 工具 | 观察代建规则、匹配事件与取消结果 | 属主正确、`created_by_app` 为 App ID；取消后不匹配未来事件；两条路径遵守相同规则 | M5 |
| **TC-CTX-02** | 外部插件代建订阅 | 启动真实外部插件子进程 | 工具内代订阅后发布匹配事件，再由调用会话读取 | 规则在查询和 Pad 可见；事件只交给规则选中的接收方 | M5 |
| **TC-CTX-03** | 后台主动发布 | 插件持有 App scope，接收方已有订阅 | 工具返回后由后台发布事件，再尝试用过期 call scope 代订阅 | 后台本 App 发布成功；过期 caller 写入拒绝，不继承旧 caller | M5 |
| **TC-CTX-04** | 双向并发与必要再入 | 工具内发布或代订阅需要同插件规范化或授权 | 并发执行真实工具和反向调用 | 正常链路完成，事件与回执不串号，不以 `ErrReentry` 拒绝必要回调 | M5 |
| **TC-CTX-05** | 超时和进程换代 | 一条已发送写请求响应延迟 | 注销等待，重启插件，再发送新调用 | 旧响应不满足新调用；已提交写不回滚；真实同操作身份不重复，无身份时结果未知 | M5 |
| **TC-CTX-06** | 无全局门禁，Inbox 接收规则保留 | 网关中有具名 Inbox | 无 key 查看资源管理接口；无 token、错 token 订阅及读历史；独立程序投递 | 管理无需 key；不合法接收被拒绝；公开投递仍无需接收 token，原规则不反转 | M5 |
| **TC-CTX-07** | 调度器多规格与单次补发 | M7 调度器就绪，注册 at、interval、cron 任务 | 1. 验证三种定时到期唤醒。<br>2. 模拟停机期间错过的任务并重启。 | 1. 三种任务正常触发。<br>2. 重启后仅补发一次并打上 `late: true`。 | M7 |
| **TC-CTX-08** | 生命周期事实与钩子失败 | 未终结 Task 已关联权威执行 Session，App 注册钩子 | 显式 EndSession，并分别观察成功钩子与失败后的事实查询 | Session 结束成功；Task 只依据明确 ended 对账生成 orphaned；已完成 Task 不被改写 | M7 |
| **TC-CTX-09** | 完整 Schema 准入 | 正确 App scope，已有接收订阅 | 发布错误事件类型、错误业务字段，再发布合法信封 | 错误请求无持久事件或启动；合法请求按同一编译根 Schema 保存和交付 | M5 |

### 对自动化测试的后续要求

- `make check` 覆盖所变更 Core 与 Plugin Host 的行为、并发和错误边界。只为会导致用户可见错误的行为保留回归测试，不以接口签名复制测试代替执行。
- `make smoke` 使用现有真实外部子进程路径，覆盖主动发布、工具内代订阅、必要再入、取消与换代。验收读取持久结果和真实接收会话，不只核对 RPC echo。新协议按 D1/D2 采用方案实施；存储形态采用方案见 [App 存储契约](app-storage-contract.md) §7；两者均按行为验收。
