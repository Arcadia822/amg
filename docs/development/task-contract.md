# Task App 实施契约

> 用户已授权 milestone 开发，并明确采用本契约的推荐 Task 行为（T1–T7，见 §8）。存储由 Core 抽象经 ctx 提供（FAC-56，M5），初始简单刷盘、暂不考虑高可用。实现与验收分别记录：FAC-33 已按真实 Tern + OMP 旅程验收，真实 Codex Runtime 侧结论仍见 FAC-55 记录。
> **实现状态（2026-10-27，主线 `9199bc9`）**：`internal/taskapp` 与 `amg_task_create` / `amg_task_update` 已合入；真实 Tern + OMP 旅程 13/13、Cleanup 定向 race 检查与独立 review 通过，Linear 已 Done。
> 关联契约：[App Context 契约](app-context-contract.md) · [App 存储契约](app-storage-contract.md)。

## 1. 目标与用户旅程

本契约规范跨 Agent 派活与回执闭环。典型旅程为在跑的 Claude Code 会话发起任务，Codex Agent 接收并新开会话执行，最终产出显式 `completed` 回执并返回发起方。

1. **接收方预先订阅**：接收 Agent 通过既有 `amg_subscribe` 登记 Task 规则。事件过滤使用完整信封路径 `data.assignee` 和 `type=task.assigned` 的 `eq` 条件，只让派活事件创建新会话。启动快照固定已安装 Runtime 的真实 ID、`harness=codex`、工作区、args 与指令，不能把字符串 `codex` 当作已存在的 Runtime ID。当前会话通过 Core 登记的稳定 `owner_id` 决定规则属主。
2. **发起方创建任务**：Claude Code 调用 `amg_task_create`。Task App 仅代调用方建立回执订阅（接收该任务的终态与进度），将 Task 写入存储，并发布 `task.assigned` 事件。
3. **Core 触发启动**：Core 匹配接收方既有订阅，检查 FAC-54 启动限额，再经该订阅冻结的 Runtime 创建 Codex 会话。发往已运行 Session 的任务须匹配该 Session 自有的 `in-session` Task 订阅。
4. **接收方显式接受**：Codex 启动后读取初始事件，调用 `amg_task_update(status="accepted")` 绑定当前会话。
5. **显式回执**：Codex 完成工作后调用 `amg_task_update(status="completed", result=...)`。Task App 提交终态并发布 `task.completed`。
6. **发起方获取结果**：存活发起会话通过精确回执订阅收到 Task 回执提示，并用 `amg_open` 读取原事件。发起会话已结束或错过通知时，按 §10（FAC-52）私有受众隔离约定处理：所有 Task 事件仅面向该任务的固定 receiver 与精确回执订阅，其他会话（含同 `owner_id` 新会话）默认不可枚举或自动补读，也不自动改投或复制为 Inbox 事件。

### 未配置订阅接收方的处理方案（T1 已确认：采用推荐准入拒绝）

- **推荐方案（显式准入）**：Task 通过 ctx 查询目标是否有当前启用且模式适配的 Task 接收规则。查询只覆盖本 App、目标与当前派活条件，不要求 Runtime 此刻在线。无规则返回 `target_not_subscribed`，不建立任务和回执订阅。
- **替代方案（接受但不自动执行）**：仍保存和发布任务，响应明确报告无接收规则，任务保持 `assigned`。之后新建订阅不回放旧派活；若有 deadline，最终可进入 `expired`，否则只能显式取消或失败处置，不能声称迟订阅会自动执行。
- **竞态与代价**：准入查询不预留规则，也不保证发布时仍匹配。检查后接收方取消订阅、变更快照或配额耗尽时，任务保留并显示真实投递状态，不自动重派。精确作用域查询是已确认的 ctx 扩展（T5，对应 app-context-contract D3），随 M7 后端与 SDK 实施，不能让 Task 直接读 Core 数据库或调用 Core 实现。两案均不增加通用 claim、lease 或 `task_opt_in` 工具。

一项任务只接受一个执行 Session，但普通 Core 订阅仍是广播语义。多个匹配的 `new-session` 规则可能创建多个会话，因此不能把“第一次 accepted 胜出”当作防止重复启动。T6 已确认推荐：接收配置和任务准入同时校验一个明确的接收规则；存在多个匹配时返回歧义，不派活。该校验不冻结接收方规则，发布前变更仍是可见竞态，不能承诺网络级恰好执行一次。需要强保证时，应在 Task 专属交付选择策略中处理，不能全局改变普通订阅语义。

## 2. 存储隔离与原子提交保证

Task 拥有领域内容，Core 拥有持久引擎。Task 通过 ctx 的 `DocumentStore`（见 [App 存储契约](app-storage-contract.md)）读写自身命名空间内的 document，不接触 SQL、文件路径或引擎句柄。

- **单 document 原子提交**：每个任务的任务记录、准备步骤、操作记录与待发 effects 放在同一 document，一次 CAS `Commit` 全量替换。`Read` 取 revision，改后以期望 revision 提交；冲突返回类型化 conflict，重读合并后重试，属并发正常状态。其余组件只通过领域接口读取，不共享任何存储句柄。
- 每个任务保留 `revision`、发起 Session 与稳定 owner、类型化接收目标、原始回复地址、可选 deadline、已交付的执行 Session 事实、接受后的 Session 绑定、结果引用与时间事实。业务 KV 沿用 `json.RawMessage`，不得经浮点转换丢失精度。
- 每个 effect 保存稳定 `effect_id`、task ID、transition revision、完整待发布信封、发生时间、发布结果与失败原因。状态转换同时登记 effect，先提交再通过 App 后台 scope 发布。不复制已经由 Core 保存的原事件正文作为第二份已发布历史正本。**容量预留**：单任务 effect 列表设有上限（`MaxEffectsPerTask`），其中为终态转换（`completed` / `failed` / `cancelled` / `expired` / `orphaned`）预留专属槽位，确保高频 `progress` 更新不会饿死终态回执 effect；达到非终态上限时仅拒绝新增 `progress`，保留终态落盘能力。
- 真实操作身份来自 HTTP `Idempotency-Key`、MCP 内部元信息或宿主 toolCallId，任务工具参数不新增 `operation_id`。操作记录保存身份范围、请求摘要、Task ID 和已提交结果，恢复后同身份同载荷返回原结果，不同载荷报冲突。无真实身份不保证 create 重试去重。存储协议不携带操作身份。
- **旧备选已撤回**：Task 私有 SQLite 与 Core 数据库内私有表都不再采用。单写与原子边界由 Core 持久引擎提供，Task 不拥有物理存储，也不能靠“共享同一个库”假设跨模块操作自动原子。
- **发布恢复**：状态提交但 Core 发布前崩溃，或 Core 已保存而发布响应丢失，都用同一 `effect_id`、事件 ID 和发生时间重新核对或提交。Core 在约定保存范围内按持久准入身份去重，不能只依赖内存缓存或 JetStream 的短期重复窗口。若已超出可核对保存范围，保留缺口和未知，不盲目生成第二个事件或新会话。
- 发布状态只区分待发布、Core 已确认、明确失败与结果未知。Core 确认前不把 effect 标为已发布。此机制保证 Task 的领域事件可恢复，不增加 notification 的可靠重投或宿主输入 ACK。

### 创建准备与独立操作的恢复

1. 验证调用方、目标、输入与目标接收规则后，Task 先以一次 document `Commit` 写入任务 ID、准备记录和真实操作结果。准备状态不等于业务 `assigned`，对重试返回同一准备进度。
2. 工具 scope 尚有效时，使用该任务稳定的准备步骤身份，通过 ctx 建立发起方回执订阅。订阅过滤任务 ID，按进度或终态接收，不为发起方创建 `new-session` 订阅。
3. 有 deadline 时，通过 M7 调度 SDK 持久登记所属 Task 的 deadline 回调。任务、回执订阅与调度登记是独立步骤，记录各步结果后再提交 `assigned` 与 `task.assigned` effect；不能先发布任务再补回执订阅。
   deadline 在准备期间到期时，Task 持久记录到期事实。最终提交前在单 document 提交中核对该事实和当前绝对 deadline，已到期则提交 expired 与对应 effect，不发布 `task.assigned`。没有新会话执行的准备任务也能结束，不依赖单次定时再次触发；T4 只裁决正式 assigned 之后的并发终态。
4. 调用中断后，后台 App scope 可以核对和重发已登记的领域 effect，不能恢复已经失效的 caller scope。准备尚未完成时，只有原会话的合法重试可继续代订阅；原会话明确 ended 则停止准备并保留可见原因，不发布派活。
5. 已创建的回执订阅和定时不能因其他一步失败而假装回滚。T7 已确认：ctx 随创建返回按 App、准备步骤、资源 ID 限定的清理凭据，后台只可取消自己为该步骤创建的资源，不获得 caller 或任意订阅权限。恢复按稳定步骤身份复用已有结果，避免重复规则和定时。备选是依赖原会话重试或结束清理；其间必须显示等待清理，不承诺后台已清完。

## 3. 资源定义与状态转换

### 资源字段

每个任务包含以下权威字段：
- `id`、`revision` 表示任务身份与状态版本，`correlation_id` 固定等于 task ID。
- `caller_session_id`、`caller_owner_id`、`reply_to` 从调用会话登记事实生成，模型不能自报覆盖。
- `assignee` 是类型化目标，区分指定 Session 与稳定 Agent 身份；FAC-52 起它不再复用 Inbox 默认地址语义，而是只用于匹配该目标自己的 Task receiver 规则，准入后由固定的 `receiver{subscription_id, revision, profile_generation}` 决定唯一收件人。
- `title`、`instruction`、普通 `data` 是任务内容。结果保存概要和产物引用，读取原事件仍走 `amg_open`。
- `status`、`deadline_at`、创建与转换时间定义业务状态。`progress` 是事件，不新增持久状态枚举。
- `execution_session_id` 保存 Core 对该次派活的权威 Session 登记，`accepted_session_id` 保存显式接受者，两者都不能取自模型参数。首次接受前若已投递的执行 Session 明确 ended，也必须可产生 `orphaned`。

### 状态转换表

| 当前状态 | 触发动作 / 事件 | 目标状态 | 前置条件与副作用 |
|---|---|---|---|
| 无 | `amg_task_create` | `assigned` | 仅代发起方订阅回执；生成 `task.assigned` effect |
| `assigned` | `amg_task_update(status="accepted")` | `accepted` | 验证当前登记会话匹配 assignee；Agent 目标还须核对该任务派活对应的 trigger 登记，绑定接受者并发布 `task.accepted` |
| `assigned` | 发起方取消 / 截止时间到期 | `cancelled` / `expired` | 未有会话承接，直接进入终态；发布对应事件 |
| `accepted` | `amg_task_update(status="progress")` | `accepted` | 仅绑定的 session 可调用；记录进度并发布 `task.progress` |
| `accepted` | `amg_task_update(status="completed")` | `completed` | 必须显式调用；保留历史执行和接受绑定事实；发布 `task.completed` |
| `accepted` | `amg_task_update(status="failed")` | `failed` | 记录失败原因；发布 `task.failed` |
| `accepted` | 发起方调用取消 | `cancelled` | 记录取消标记；发布 `task.cancelled`；不强制杀死远端进程 |
| `accepted` | 截止时间到期（调度器触发） | `expired` | 先到先得终态；发布 `task.expired`；不强制杀死远端进程 |
| `assigned` 或 `accepted` | 该任务权威执行会话明确 ended | `orphaned` | 任务尚未终结，且 Core 事实确认执行 Session 已结束；未 accepted 也不应永久挂起 |
| 任意终态 | 后续不同操作试图变更状态 | 不变 | 返回状态冲突并携带当前终态；同一真实操作的重复请求先返回已有结果 |

### 转换原则与并发裁决

- **启动与接受分开**：Runtime `created` 和 Harness `started` 只记录交付事实，不算 accepted 或 completed。Agent 目标通过 ctx 查询本 App 派活关联的 trigger 与登记 Session。指定 Session 的 `in-session` 目标没有启动 trigger，依据类型化 assignee 与 Core 对原派活事件的接收事实关联该 Session。两类均保存权威执行事实用于结束对账，不读取 Core 表，不从 RuntimeSessionRef 猜 AMG Session ID。
- **并发终态规则（T4 已确认）**：`completed`、`failed`、`cancelled`、`expired`、`orphaned` 以 Task 单 document `Commit` 先提交的终态胜出。后提交返回当前终态与冲突，不能改写历史。deadline 触发依据持久时间；到期已过而回调迟到时是否拒绝完成，已由第 8 节 T4 确认按提交顺序裁决，不覆盖已提交终态。
- **操作身份与冲突**：幂等判定先于终态拒绝，真实同操作身份同载荷返回原结果；同身份不同载荷报冲突。身份只走内部传输上下文，无身份的 create 重试可能产生新任务。

## 4. 最小工具契约

Task App 向 Agent 暴露最小工具集：发起、更新，以及（FAC-52）在已接受 Task 上互发消息，严格隔离发起与接收权限。

### `amg_task_create`

发起方派活工具。
- **待审输入形态**：`receiver`、`instruction` 必填，`title`、普通 `data` 和绝对 `deadline` 可选。目标为类型化的 Session 或 Agent 地址，deadline 是 RFC3339 时间；相对时间可由调用者换算，不同时新增多套时间参数。
- **行为**：执行第 2 节的独立准备步骤，记录真实结果后提交任务和派活 effect。调用返回不能代表 Runtime 已创建或接收方已接受。
- **输出**：任务 ID、当前业务状态、准备或发布状态、回复地址，以及实际已知的投递事实。发布尚未确认时如实返回 pending 或 unknown，不伪报已经启动。

### `amg_task_update`

任务执行方与发起方更新状态工具。
- **待审输入形态**：`task_id`、`status` 必填。可选进度正文、结果概要与产物引用、普通业务 `data`、错误说明。操作身份不进入模型工具 Schema。
- **状态更新前提**：发起会话或同稳定 owner 的合法登记会话可取消；接收方显式接受后，进度、完成与失败只由绑定的接受 Session 写入。这是 Task 业务状态一致性约束，不建立 AMG 账户认证。
- **输出**：任务 ID、状态版本、转换时间和当前持久结果。重复操作返回原结果，冲突返回当前状态。

### `amg_task_message`（FAC-52）

Task 参与者之间的定向消息工具。
- **输入形态**：`task_id`、`content` 必填，`data` 选填且必须是 JSON 对象；不接受 sender、recipient、`reply_to`、`from` 或 `correlation_id`，出现即报 `invalid_argument`。
- **参与者**：Task App 只从自己的记录派生两个参与者——发起 Session 与显式接受的确切 Session。第三方 Session、错误 task ID 与 v1 `legacy_fanout` 任务都报 `invalid_task_actor` / `not_accepted`，不生成事件。
- **前提**：Task 必须仍为 `accepted`，且存在未关闭的 `TaskParticipantGrant`。deadline 到期在同一个 gate 内先提交 `expired` 再拒绝消息；任何终态、迁移或 grant 关闭后的消息调用都不会追加事件。
- **投递**：消息是 `task.message` 事件，`correlation_id=task_id`、`reply_to=agent://@amg/<task_id>`，受众为不可变的 `event_audience(event_id, session_id)` 两行。它只尝试一次实时帧，不落离线队列；接收方离线、断线、endpoint 租约过期、帧缓冲已满都返回错误且不产生事件。
- **幂等**：同一传输操作身份与同一载荷返回首次提交的结果，不同载荷报 `task_conflict`；同一操作不会追加第二条事件或第二次实时帧。

### 显式错误定义

- `target_not_subscribed`：目标接收方未配置有效的 Task 订阅，拒绝建单。
- `task_conflict`：试图修改已达终态的任务，或同一 `operation_id` 携带冲突载荷。
- `invalid_task_actor`：当前登记会话不满足任务更新角色或执行绑定，不因调用方自报 owner 放行。
- `quota_exceeded` 属于 Core 交付事实。异步发布后遇限额，不能回溯伪装为 task_create 同步拒绝，也不自动生成业务 failed。

## 5. 会话事实对账与生命周期

Task 的 `orphaned` 推导必须建立在 Core 持久化的 Session 事实之上：

1. **事实来源**：通过 ctx 的会话事实查询与本 App 派活交付查询，取得权威 Session 登记和 ended 状态。Task 不直接读 `subscribers` 或 `triggers` 表。
2. **非结束事实**：断线、空闲、Runtime 离线、插件或 Hub 重启均不是结束事实。无法确认的执行状态保持未知，不推断 `orphaned`。
3. **钩子丢失恢复**：Task 在启动初始化、任务详情或历史读取前，对未终结任务核对执行会话。已存在明确 ended 事实时提交 `orphaned` 和待发 effect；没有事实时保留原状态。钩子只是及时提示，恢复不要求通用可靠事件平台。

## 6. 回执正本与已读语义（T3 已确认）

`task.*` 事件严格归属 Task App，不复制或包装为 `inbox.*` 事件发布。

- **推荐方案（Task retained）**：`task.*` 原事件仍由 Core 的 JetStream 与索引保存，Task 开启 App 历史能力，使用现有 `amg_app {app_id:"task", scope:"retained"}` 和 `amg_open`。Task 仓储仅保存领域状态、结果引用、操作记录与未确认 effect，不建第二套原事件历史，不新增 `amg_task_get`。
- **替代方案（Inbox 引用入口）**：由 Inbox 以自己的身份创建指向原 Task 事件的引用条目，Task 不直接越权发布 Inbox 事件。保留用户按 agent 地址查看回执的入口，但需要跨 App 引用与生命周期契约。实施前必须选择，不能把两案混用成两份业务回执。
- **私有受众与跨会话读取（FAC-52 对齐）**：T3 确立了 `task.*` 事件仅保留在 Task 命名空间、不复制为 Inbox 事件的单一正本原则。在 FAC-52 下进一步收紧为私有受众隔离：即使 Task 开启保留历史，所有 Task 事件仍只对发起会话（精确回执订阅）、被选中接收会话或不可变参与者行可见；其他 Session（包括同 `owner_id` 的新会话）无法通过普通 `retained` 查询枚举或读取他人/旧会话的私有任务事件。`seen` 仍属于读取 Session，Task 状态不替代已读，保留窗口与历史缺口沿用 Core。

## 7. 运行边界与前置适配

### 运行边界

- **取消**：业务取消只提交 Task 终态和取消事件，不删除接收方持久规则、不杀进程，也不撤回已发给 Runtime 的请求。已索引触发继续保留真实结果。若尚未发布派活 effect，可停止该未发布 effect；若已经发布，Core 可能仍创建会话，接收方接受前检查 Task 终态并停止业务执行。发布与取消并发不承诺“取消后绝不出现会话”。
- **超时**：deadline 回调产生 `expired`，不隐式杀死 Runtime。迟到结果按终态规则返回冲突，不改写原终态。调度回调按至多一次投递，不建立独立的可靠重投队列；Task 在启动、读取与生命周期时机核对未终结任务的持久 deadline，并按需周期核对，漏掉的回调可据此补齐 `expired`。不为此新增独立 monitor 引擎，也不借此改动 FAC-31 调度器的投递队列范围。Core 调度器由 FAC-31 提供，面向 Agent 的 Timer App 不参与。
- **启动限额**：FAC-54 适用于 Task。超额只限制模型唤醒或新会话创建，不丢事件、不伪造已读，明确记录启动受限事实。Task 保持真实业务状态，未启动不等于接受或失败；无额外授权不在限额解除后重放旧派活。

### Runtime 适配依赖（规划依赖与当前事实）

- **规划时的依赖**：撰写本契约时 Tern 与 Herdr 都只声明 `Harnesses: ["omp"]`，因此把「为至少一个已注册 Runtime 增加真实 Codex 启动、权威 AMG Session 登记与用户可交互入口」列为 FAC-33 的前置，并要求可扩展现有提供方、不强制新增第二套提供方或固定 Runtime ID。
- **当前事实**：该前置已由 FAC-55 交付（`ed3693f`，Linear Done），`examples/plugins/tern_runtime/plugin.json` 中本地目标（`tern-local`、`tmux-local`）声明 `["omp", "codex", "agy"]`，具备真实 Codex 启动、权威登记与交互入口；其余远端目标与 Herdr 目标仍只声明 `["omp"]`。FAC-33 的实机旅程只在 Tern + OMP 边界取得 13/13，Codex 接收方的端到端结论以 FAC-55 的验收记录为准，不用该次旅程代替。
- **发起端接入**：Claude Code 作为发起方时，仅作为标准客户端调用 AMG 工具接口（in-session 模式），不依赖 Claude Code Runtime 提供方。禁止强行引入不必要的 Claude Runtime 启动实现。

## 8. 已确认决策与 Issue 分工

### 推荐方案已由用户确认

| 决策点 | 推荐方案 | 替代方案 | 推荐理由与代价分析 | 状态 |
|---|---|---|---|---|
| 接收方无订阅 | 精确准入查询后拒绝，无规则不建单 | 接受任务并明确显示无接收规则 | 采用推荐方案；检查不消除发布前取消竞态，不保证未来规则回放 | 已确认 T1 |
| Task 存储 | Core 经 ctx 提供按 App 隔离的 document 读写，初始原子文件快照 | App 私有 SQLite 或直接写文件 | 用户明确要求 Core 抽象与引擎可替换；Task 状态、effect 与操作结果同 document CAS 提交 | 已确认 T2 |
| 回执正本入口 | 复用 Core Task retained（单一正本，不复制为 Inbox 事件），无独立历史库或新查询工具；FAC-52 下收紧为私有受众隔离 | Inbox 自己创建原事件引用入口 | 采用 Task 作为单一正本，不自动改投 Inbox；跨会话可见性严格服从 §10 私有受众规则 | 已确认 T3（并由 §10 FAC-52 收紧可见性） |
| deadline 与并发终态 | 任意终态先提交胜出，调度迟到时允许此前提交的完成 | 每次更新核对绝对 deadline，过期后优先写 expired | 采用提交顺序裁决；恢复和读取未终结任务时核对持久 deadline，补齐漏掉的到期处理，不靠 callback claim 假设业务已完成 | 已确认 T4 |
| 接受前的执行绑定 | ctx 查询本 App 派活的交付事实，new-session 返回 trigger 登记，in-session 返回目标接收事实 | 仅接受时绑定，未接受退出等待 deadline | 采用窄查询，完整覆盖接受前退出；不改变订阅和 Runtime 状态所有权 | 已确认 T5 |
| 多个匹配接收规则 | Task 配置和准入拒绝明确歧义，接受时单 document 提交绑定一会话 | 广播创建多会话，首次接受胜出 | 采用歧义拒绝；发布竞态下仍如实记录实际创建事实，不承诺恰好创建一次，不新增 claim 或 lease | 已确认 T6 |
| 准备资源清理 | ctx 返回按 App、步骤和资源限定的后台清理能力 | 原会话重试或结束时清理 | 采用受限清理；不保留 caller scope，不取得其他 owner 的任意订阅修改权，与 ctx D4 对齐 | 已确认 T7 |

### 关联 Issue 与职责分工

- `FAC-33`（Task App 跨 Agent 派活与回执）：实现 TaskRepository、Task 状态机、`amg_task_create` 与 `amg_task_update` 工具及回执通知。保持原单验收范围，不缩减。
- `FAC-20`：M5 交付发布、代当前调用方订阅、scope 与按 App 命名的 state 读写；存储抽象 FAC-56 是其 M5 前置。Task 的目标规则准入和本 App 派活交付查询是 T1、T5 所需的 M7 ctx 窄查询扩展（对应 app-context-contract D3，与已确认的 T5 为同一能力，随 M7 实施），不倒灌成 M5 已交付能力。
- `FAC-21`：外部插件和内置 App 共享语义，M7 接收 FAC-31 定时与 FAC-32 生命周期、会话事实查询的 SDK 扩展。
- `FAC-31`：提供单次、周期、cron 的完整 Core 调度器；Task 使用单次 deadline，不能据此删掉其余范围。
- `FAC-32`：明确注册、结束事实和可查询的持久会话状态，钩子失败不阻 EndSession。
- `FAC-55`（Codex Runtime 启动适配与权威会话登记）：实现 Codex 进程拉起与参数注入，作为 FAC-33 验收的前置依赖。
- `FAC-54`（基础 new-session 启动限额与可见降级）：在 Core 启动链路提供按订阅的启动次数上限和可见降级，Task 不豁免。并发或全局预算是该 Issue 的待审政策，不由本契约顺带定案。

## 9. 真实验收矩阵

| 验收场景 | 输入条件与操作 | 预期行为与系统断言 |
|---|---|---|
| 创建未知与真实身份 | 丢失工具响应，以同一内部操作身份重试，再以冲突载荷重试 | 同载荷取得原任务及准备进度，不重复订阅、定时或派活；冲突显式拒绝；无身份不伪称去重 |
| 独立准备恢复 | 分别在任务准备、回执订阅、deadline 登记后中断 | 同一合法会话可续做，caller 已 ended 不用后台 scope 越权完成代订阅；不提前发布派活 |
| 发布前与发布后丢回执 | 状态已提交后崩溃，以及 Core 已存事件后丢失响应 | 同 effect 恢复一份原事件；保留期内即使超过短期 Broker 去重窗口也不重复触发；不补投错过的实时 notification |
| 接受前后明确结束 | 分别在 started 未 accepted 与 accepted 后结束真实执行 Session，并令钩子失败 | 根据权威派活关联与 ended 事实生成一份 orphaned；无事实的断线或重启不误判 |
| 终态竞争 | 并发完成、取消、到期与结束对账 | 按评审确认的 T4 规则只有一个业务终态，同操作重试可读原结果，其余返回冲突 |
| 接收规则与额度 | 无规则、检查后取消规则、额度耗尽、取消后延迟 Runtime 登记 | 不绕过订阅或限额、不丢原事件、不伪报完成；不承诺撤回已创建请求 |
| 多接收规则 | 为同一接收 Agent 配置两条匹配派活规则，并在准入后修改规则 | 按 T6 已确认策略拒绝歧义或报告真实多次创建事实；接受只绑定一个 Session，不伪称只创建一次 |
| 私有受众与回执隔离（FAC-52） | S1 发起并结束，Task 完成，S2 以同 owner 登记 | 按 T3 与 §10 私有受众规则，不复活 S1、不回放通知、不迁移其他 Session 已读；S2 默认不可枚举或读取 S1 的私有 Task 事件，也不自动改投 Inbox |
| 真实 Codex 旅程 | Claude Code 发起，真实 Codex Runtime 接收；核对返回入口并继续输入 | `created`、权威 `started`、显式 accepted 与 completed 分别观察，AMG Session ID、Runtime 引用和交互入口对应同一实例 |
| 存储崩溃与冲突 | 在 document 提交点注入崩溃，并发更新同一任务 | 一次 `Commit` 保住 task、effects、operations；按[存储契约](app-storage-contract.md)故障矩阵核 revision，无丢失更新 |

后续实施运行仓库 `make check` 和适用的 `make smoke`，保留真实 Runtime 与外部 SDK 证据。FAC-33 的功能验收记录见 `internal/taskapp`、`internal/core/appcontext_m7_test.go` 与 `internal/api/task_journey_test.go`；本文不重复验收输出。

## 10. FAC-52 远程 Task、定向派发与 Task 会话（trial）

FAC-52 在既有 Task App 上收敛了一条 trial 路径，不新增 Task 存储引擎，也不改本地 OMP Task 行为：

- **远程目标**：父会话用 OMP 同名 `task` 包装器发起，`agent="amg:<owner_id>"`（batch 时只能是唯一一项）转成 `amg_task_create(receiver="agent:<owner_id>")`；本地调用与本地 batch 原样委派给原生工具。包装器返回 `amg_task_create` 的真实字段，绝不把 `preparing`、`expired`、`publish=pending|unknown` 渲染成“子会话已启动”。
- **单接收者**：准入用目标自己的启用规则选出唯一 receiver，并把 `subscription_id`、修订与 profile 代际固定在任务记录；零匹配报 `target_not_subscribed`，多匹配报歧义。派发前在同一事务里重核规则、`task.assigned` 过滤与 profile 代际，任一变化都显式失败，Core 不回退为广播或另选接收者。规则修订号在每次有效编辑后单调递增，在线状态与心跳变化不会使待发派活失效。
- **受众**：`task.assigned` 只给被选中 receiver 与发起方精确回执订阅；后续生命周期事件只给回执订阅；`task.message` 用不可变参与者行。所有 Task 事件即使开启保留历史也是私有受众，其他 Session 无法枚举或读取。
- **端点租约**：租约与重连遵循[扩展端点契约](../../extensions/README.md#notification-path)。租约过期或干净断开只阻断 Task 消息，不把 Task 变成终态；同一 Session 恢复端点后可在 Task 仍 `accepted` 时继续收发，替代 Session 不能继承。
- **终态 effect 预留容量**：每任务 effect 存储为终态转换保留专属容量，高频 `progress` 事件在达到非终态上限后被显式拒绝，不会饿死 `completed`、`failed`、`cancelled`、`expired` 或 `orphaned` 终态回执的落盘与发布。
- **取消**：在每 Task 的 gate 下先提交终态与待发父回执 effect，再关闭 `TaskParticipantGrant`，之后才尝试一次 `task_cancelled` 控制帧；提交失败不发帧，发帧失败不回滚终态也不重放。Runtime 没有硬取消能力，因此只承诺协作式取消。
- **恢复与迁移**：TaskStore v2 持久化 receiver route、grant 与 `legacy_fanout` 分类，且在 `TaskApp.Recover` 或任何待发发布之前完成 CAS 迁移。v1 effect 只在能证明“一个被接受子会话 + 精确父回执”时才补发 grant；多执行 receiver、未决额外启动或无法分类的任务标记 fanout/unknown 并拒绝消息，绝不重新发布已准入 effect。
- **Harness 映射**：OMP 扩展把 `task_message` 帧以全文注入（空闲会话用裸 `triggerTurn` 起轮，忙碌会话用 `aside` 在下一 step 边界注入），把 `control` 帧作为协作取消提示；`write agent://@amg/<task_id>` 映射到 `amg_task_message`，其余 `agent://` 与文件写入仍走原生工具。其他 Harness 直接调用 `amg_task_message`，或显式报告不支持 Task 帧。

该 trial 仍以设计检查点的 Verification plan 为验收清单；统一验证通过前，本文不宣称远程 Task 已交付。
