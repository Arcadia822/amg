---
title: 整体架构
---
# 整体架构

## 已确认的逻辑架构

[整体架构图](diagrams/System.mmd)与[界面原型](https://github.com/Arcadia822/amg/blob/main/docs/prototype/app.html)展示组件职责与交互关系（2026-10-13 授权统一订阅 Pad 与三字段 Agent 设定，仅 Agent 级订阅者显示；2026-10-14 授权统一订阅协议；2026-10-15 批准 Inbox 与通用 Runtime 架构实施方案）。原型仍使用演示数据；生产三页界面与真实链路已实现并通过评审，各模块已于 2026-10-16 完成该方案的集成并通过验收（`make check` 与 `make mac` 退出 0；smoke 报告 `ok=true`、89 pass / 0 fail / 0 skip；专用 Inbox transport 40/40），实际进展见[实施契约](development/implementation-contract.md#会话登记稳定身份ended-拒绝与重连事实保留)。

AMG 是 Harness 中立的消息中间件，核心围绕**持久订阅与跨 Session 接续**、**未预知外部事件响应**与**事件渐进式披露（含 Event 概要与静默 Event）**设计；同时按运行中的会话维护 `in-session` 订阅与交付状态（包括为无原生 Monitor 的 Harness 补齐会话内监听能力）。网关自身绝不直接启动或运行 Harness，所有新 Session 创建统一交由注册的 Runtime 插件承载；AMG 只在匹配启用中的 `new-session` 订阅时向其绑定的 Runtime 交付创建请求，不恢复已结束的旧 Session。Core 只提供持久调度器作为底座，不承担业务任务编排：首版范围不含记事本与定时任务，该范围已随 M10 变更——Task 派活回执（FAC-33）与 Timer App（FAC-51）已交付，调度底座由 FAC-31 提供，见 [M5 至 M10 交付状态](Roadmap.md#m5-至-m10-的规划与交付状态2026-10-27)。Agent 查询来源系统或执行业务操作时，直接调用对应系统的 MCP 或工具。

外部平台与 Agent 发布的事件进入 AMG 后，由五部分职责协作完成处理、渐进披露、新会话触发与会话内交付：

- **来源与应用**：内置应用包含 Agent 消息（直达消息与免创建频道）和通用 Webhook 入口；三方应用由插件提供，定义事件识别、解析规则、可订阅字段、通知模板、合并键与去重键。平台事件可通过账户连接进入，也可经通用 Webhook 入口交由已安装插件识别，识别成功的归入对应插件应用，未识别的保留在内置 Webhook 应用。同一事件经账户连接和 Webhook 重复到达时，按插件声明的去重键合并为一条。
- **事件归一、过滤与渐进披露概要**：保存事件与生成概要本身不调用也不触发模型。新 Session 初始输入、通知列表和应用内事件列表共用插件模板生成的“标题加正文”概要（标题 40、正文 120 Unicode 字符上限，由 `plugin.MaxTitleRunes` / `MaxBodyRunes` 统一截断），标题缺省为应用名；完整原始事件仅在 Agent 调用 `amg_open` 时按字段与分页返回。JSON 正文的嵌套字段过滤（`eq`、`in` 多条件 AND，JSON 数值按数值比较，字段缺失不匹配且与 JSON null 不同）由 AMG 适配层完成，频道匹配使用 JetStream 原生层级通配；应用声明的 JSON Schema（Draft 2020-12）编译为 SchemaGraph 后用于校验，未知字段与错误类型在入口拒绝。
- **Broker 存储与回放**：**进程内嵌 NATS JetStream** 作为事件正文的唯一权威存储，承担频道通配订阅、按游标的历史回放与默认 30 天有限保留；SQLite 只保存信封索引、订阅与其修订、事件状态与流检查点，不复制事件正文。客户端经 in-process 连接（`DontListen`），不与外部 NATS 竞争端口。
- **Agent 设定、统一订阅与事件触发记录**：**Agent 设定**包含 `runtime`、`harness`、`workspace`、`args` 四个执行参数（展示名称沿用订阅者标题，无独立名称或就绪状态控件），仅 Agent 级订阅者的 Pad 设有该入口，Session 级订阅者不显示。**订阅只有一个公开契约**：Agent 用 `amg_subscribe` 创建统一 `Subscription`，`mode` 为 `in-session`（归属调用它的会话，会话结束即失效）或 `new-session`（归属稳定 `owner_id`，独立于创建它的会话）。`new-session` 订阅在创建时把解析后的 `runtime`、`harness`、`workspace`、`instruction`（`args` 沿用已有配置）作为启动快照随所选修订保存。当新事件匹配启用中的 `new-session` 订阅时，AMG 写入**事件触发记录**，通过 **Runtime 目录**向对应 Runtime 交付创建请求，将“事件概要 + 事件标识 + 处理指令”作为初始输入，并关联触发事件与新建 Session。默认每个新匹配事件触发一次新 Session，同一事件对同一订阅不重复触发；`enable-notify` 只控制是否为触发事件建立通知，不控制是否启动；Runtime 不可用、快照配置无效或创建失败时保留原始事件与失败记录，不伪报成功，也不引入自动重试框架或复杂并发策略。
- **AMG 会话状态**：订阅与会话事件状态挂在具体 Session 上（包含人直接启动的会话与 `new-session` 订阅触发创建的新 Session）。AMG 按会话独立维护订阅、各应用的未看红点数、当前通知列表，以及每条事件的已看状态（红点与未看由 `seen` 派生，运行期不再维护独立 `badge_cleared` 模型状态，清红点即标已看；通知清除与已读相互独立）。`new-session` 订阅触发新 Session 并建立事件关联后，该事件在新会话中仍处于未看状态；只有会话内 Agent 调用 `amg_open` 读取完整事件或执行清红点才标为已看。同应用、同合并键的新通知会替换通知列表中的旧通知，但不删除 Broker 与应用列表里的原事件，也不影响红点计数。

Harness 是运行 Agent、管理会话与工具调用的宿主环境。新会话的创建与生命周期管理统一由外部 Runtime 插件承载，网关不直接派生 Harness 进程；会话建立后，Harness 内的 Agent 既可通过扩展与网关交互（自动登记、代传会话标识及在订阅通知到达时注入消息），也可通过 MCP 或 CLI 直接调用 Agent 工具（如调用 `amg_open` 读取事件详情、调用 `amg_subscribe` 创建或管理订阅）。

只有订阅开启通知或 `new-session` 订阅匹配事件才触发模型。`in-session` 订阅默认是静默红点路径：匹配事件只增加对应应用的未看计数并保留在应用列表中，不唤醒 Agent；通知是订阅上可开启的尽力交付行为。触发会话通知时，三条交付路径彼此独立并行：事件概要写入该会话的通知列表；会话所在 Harness 实例装有适配器扩展且正在监听时，向已有会话注入概要与事件标识（断线或未监听期间错过的通知不补投，重连不自动回放）；会话在无扩展的 CLI/MCP 形态下调用 `amg_wait` 时直接返回该通知概要与标识。注入的交付类别由 Harness 决定：OMP 在发送时读取会话状态，空闲会话用裸 `triggerTurn` 起轮（用户中断会让宿主压制自动续跑，该状态下 `aside` 只排队、不唤醒，裸 `triggerTurn` 不受影响），忙碌会话用 `aside`，保持前台工具继续运行、在下一 step 边界注入，并结束正在阻塞的 `wait`（`wait` 只竞速自有任务、IRC、service 与自身 30 分钟上限，`followUp` 会被压到该上限之后）；Pi 0.84.1 无 `aside`，只能用 `followUp` 排队到本轮 yield。Harness 决定会话执行时机，Agent 按 `amg_apps` → `amg_app` / 通知 → `amg_open` 逐级按需读取详情并决定后续行动。

人的管理配置与 Agent 的会话内操作边界清晰分离：

- **持久层配置与订阅创建分离**：仅 Agent 级订阅者的 Pad 在“订阅规则”左侧提供“Agent 设定”（`runtime`、`harness`、`workspace`、`args`），Session 级订阅者不显示该入口；订阅在 Pad 内以只读列表展示（应用范围、事件类型、红点或通知），复用会话订阅原有的规则列表逻辑，数据取自 `GET /api/v1/subscribers/{id}/rules` 的 `{subscriptions:[...]}`。订阅创建走 Agent 工具 `amg_subscribe`（两种模式都由 Agent 写入），人经 JSON 配置文件（`amg serve --config`：`agents[]` / `subscriptions[]` / `plugins[]`）或 CLI（`amg agent set`、`amg subscription put/delete`）管理持久配置；界面不提供编辑面板、触发记录面板或模拟按钮。修改 Agent 设定只影响之后新建 Session 的默认执行参数，不改动已创建订阅的启动快照、已运行 Session 的启动事实、订阅或事件状态。
- **运行会话状态归 Agent 工具改变、对人只读**：只有会话中的 Agent 能通过工具创建或修改订阅（`amg_subscribe` / `amg_subscriptions` / `amg_unsubscribe`）、清除红点或通知（`amg_clear`），也只有 Agent 的显式读取操作（`amg_open` 打开详情，或 `amg_clear target=badges` 清红点）才会把事件标为已看（含 `new-session` 订阅创建新 Session 时关联的初始事件）。
- **管理界面三页结构**：面向人提供**订阅**、**来源**、**接入引导**三个页面（已实现，`web/` 由网关内静态服务提供）。订阅页左侧统一列出订阅者（界面不区分会话或 Agent 分栏），右侧统一通过 Pad 查看应用桌面、通知中心、事件概要与详情（字段、原始详情及触发关联），并在 Pad“订阅规则”中只读查看订阅列表，仅在 Agent 级订阅者的 Pad 左侧查看“Agent 设定”执行参数。原始事件在全局唯一保存，不为接收会话或触发的新 Session 复制事件；人在 Pad 中查看订阅者、浏览应用或点开事件详情不会改变 Agent 的已看状态或订阅，人在来源页安装插件也不修改订阅（平台账户连接因 OAuth 未实现而不可用）。界面不设一般聊天入口；多沙盒 Session 经 Mac App 或 IM 集中向人提问（Ask User Question）并把回答回传原提问 Session 属于专门的目标场景，本轮尚未实现，其回答入口、Harness 适配器回传与 IM 双向适配待设计验证，不能将普通 Event 通知当成已实现的问答机制。

整体插件体系已落地：App、事件识别、规则目录、概要、下游行为与 Harness 适配按能力注册，一个插件可以不提供 App。字段与模板复用 JSON Schema 2020-12；显式选择的下游行为在事件状态保存后执行，失败不撤销红点或改变已看。stdio JSON-RPC、版本兼容、生命周期及故障边界见 [Plugin SDK](development/plugin-sdk.md)。

具体渠道实例可通过 `AppResource.binding_mode=explicit-owner` 声明稳定身份归属（FAC-428）。Core 持久保存 `(app_id, resource_id)` 的唯一 owner，App 保留平台连接与业务状态；逻辑插件名不等于某个用户的实际机器人。绑定经受信任的资源管理入口显式执行，不由第一条订阅或读取建立。Inbox 继续使用自身的 token/profile 授权。

通道提供方可在 manifest 的 `capabilities` 中声明 `bot_channel`（FAC-439），并用必填的 `modes` 说明实现的对话形态：`core`（一对一单聊）、`thread`（平台线程或 issue/PR 一类工作项会话）、`group`（群聊）、`group_thread`（群内话题线程）。Core 只为 `core` 建立回复契约——会话解析、单聊证明、独占认领与双向验证；`thread` / `group` / `group_thread` 是提供方事实，路由、幂等与证据由 App 在 channel、resource 与订阅之上自行组合，因此 `verified` 仅在声明包含 `core` 时可能为真。Core 分开记录三层事实——提供方声明（含 `modes`）、`explicit-owner` 绑定、以及由真实「已投递入站 + 同会话发送回执」构成的双向验证；单向通知、临时线程与手动补读不构成验证证据。完整契约见[接口语义](interfaces.md)。

统一准入按顺序确定新事件受众：已建立的工作线程固定到原 Session，其余已绑定实例固定到稳定 owner，未绑定或无实例证据的旧路径保持原策略。随后仍由同一 JetStream、索引、订阅修订和 Runtime 触发链交付。owner 级订阅通过已冻结的 Runtime 创建新 Session，不新增「当前 Hornet 会话」注册表；替代会话的历史接续通过显式 retained 查询完成。

绑定和解绑与该资源的 App 工具操作互斥。工具从 owner 授权开始到平台副作用及临时范围提交完成始终持有资源操作权限，身份变更等待其结束；准入仍使用原有 pipeline 顺序。资源事件按稳定 Event ID 重试时复用已准备的原信封与受众，冲突载荷明确拒绝，不重复创建准入记录。

## 新会话由 Runtime 承载（2026-10-15 已批准实施，通用协议）
状态：2026-10-15 批准后，本节通用协议已于 2026-10-16 完成实现并通过当轮验收；当轮以 Herdr 作为首个临时适配执行目标。`make check`（构建、vet 与全部 Go 包）与 `make mac`（打包与 ad-hoc 签名）退出 0；smoke 报告 `ok=true`、89 pass / 0 fail / 0 skip；专用 Inbox transport 40/40；当时本机、`host-c1`、`box-c1` 三处原生 Runtime 旅程通过自主首轮、返回入口交互、去重与取消。证据见 [smoke](development/smoke.md) 与 `.amg/logs/verify-amg/inbox-runtime-1792062490154/`。该记录只对应当轮 Herdr 适配；当前边界是两个独立可选 Runtime 提供方（Herdr 与 Tern），Core 无具体 Runtime 依赖，Tern 提供方正按同一通用协议实施，其真实验收证据待主协调器在完成的 E2E 运行后补齐。

网关自身绝不直接启动或运行 Harness，AMG 不承担 runner。`new-session` 匹配事件后，AMG 向订阅快照指定的 Runtime 插件交付创建请求，并保存触发、事件与真实新会话的关联。Runtime 负责启动、托管、展示、交互和结束会话。本机执行也必须对接已注册的 Runtime，不保留直接在后台启动 Harness 进程的网关兜底路径。缺少 Runtime 的旧快照在匹配时给出明确可见失败，不自动指派任一具体 Runtime 或默认 runner。

`new-session-setup` 必须显式指定 `runtime`，与 Harness、工作区和初始指令一起固定为创建时快照。插件能力通过 manifest 声明支持的 Runtime，提供可发现的执行目标及其支持的 Harness 与环境约束。执行环境和工作区由 Runtime 解释，网关所在主机不再隐含决定执行位置。

Runtime 插件通过 stdio JSON-RPC 与 AMG 建立连接、报告心跳并处理会话创建：
1. **心跳与状态探测**：后台持续探测 `runtime.status`，仅成功报告在线时推进最后心跳时间戳；探测失败保留上次成功时间并记录离线。心跳仅证明通道存活，绝不充当创建成功回执。
2. **会话创建交付**：AMG 经 `runtime.create_session` 下发请求。触发记录严格区分 `launching`（已交付、结果未定）、`started`（仅当 Harness 依 trigger 回调完成注册才成立）、`failed`（发送前已知不可达或 Runtime 明确拒绝）、`unknown`（如写后断连）与 `pending`（索引恢复保留触发意图、不执行交付）；Runtime 创建结果本身取 `created`（必须携带真实 `session_ref` 与真实入口 `entry`）、`rejected` 与 `unknown`。
3. **未知状态排查**：新增 `runtime.request_status` 查询原请求的实际结果。连接断开或结果未知时，重连仅查询原请求，绝不自动重试创建，更不回退到旧 runner。

Runtime 提供方是独立的可选插件，互不依赖，也不改变产品默认配置。现有两个实现：`examples/plugins/herdr_runtime/` 与 `examples/plugins/tern_runtime/`；二者各自向 Core 注册自己的执行目标，Tern 使用独立 ID（`tern-local`、`tern-host-c1`、`tern-box-c1`）以映射实际的本机 / `host-c1` / `box-c1` 目标。Runtime ID 是冻结快照的持久身份，跨全部已安装插件保留，停用也不释放，因此新提供方不复用旧 ID，旧快照与旧历史保持原样。Core 保持与任一具体 Runtime 解耦；新增提供方的真实验收证据单独判定。设备侧卸载仅使对应目标不可用，不等于卸载或删除该插件。
## 部署边界

Mac App 管理本地网关及其 Broker，关窗后常驻菜单栏，明确退出一并停止。`cmd/amg-mac` 为 cgo AppKit/WebKit 原生壳，关窗走 `orderOut:`；退出先向自身派生网关发 SIGTERM 并回收，再终止 UI。真实导航、关窗/唤回与正常退出已验证，见 [Mac 宿主](development/mac-host.md)。服务器单节点通过浏览器提供同一套三页与 API；CLI 可独立连接本机或远端网关。

Broker 已确定为**网关进程内嵌**（in-process NATS JetStream，`DontListen`），不引入独立 sidecar 或外部 NATS 依赖；架构图中的子模块只划分职责边界，不预设多节点集群拓扑。

## 选型状态

| 项目 | 已确认（含实现依据） | 仍未定稿 |
| --- | --- | --- |
| 消息内核 | **内嵌 NATS JetStream**（`nats-server/v2 v2.15.1`）：事件正文唯一权威存储、频道通配订阅、按游标回放、默认 30 天有限保留 | 容量耗尽与长期运行下的保留策略调优 |
| Agent 设定、统一订阅与会话状态 | Agent 设定（`runtime` / `harness` / `workspace` / `args`）、统一订阅（`in-session` / `new-session`，含创建时启动快照与稳定 `owner_id`）与触发记录、按会话独立维护订阅/红点/通知/已看状态；状态存于 **SQLite**（只存索引与状态，不存事件正文） | 统一订阅协议迁移后的 `make check` / `make smoke` 证据已于 2026-10-16 补齐并通过（89 pass / 0 fail / 0 skip，`ok=true`）；会话结束时未看事件的呈现方式 |
| 分发 | Mac App、服务器单节点、独立 CLI；Mac 侧 `make mac` 产出 ad-hoc 签名 `.app` | 构建、更新与正式安装方式；开发者签名与公证 |
| 管理界面 | 桌面与服务器共享订阅、来源、接入引导三页，来源页内含只读 Runtime 目录；订阅者统一使用 Pad，订阅只读展示，仅 Agent 级订阅者显示 Agent 设定入口；**Go 标准库 `net/http` + 静态页面**，无前端框架依赖 | 显示偏好保存方式与后续交互细节 |
| 插件与来源 | GitHub、Linear、外部 App 与无 App 下游行为已运行验证；OMP、pi 与 Codex 适用链路有实机证据，八个 Harness 分别记录能力与前提；Runtime 提供方为独立可选插件（Herdr 与 Tern 两个实现，Core 无具体 Runtime 依赖） | OAuth 未实现；未验证 Harness 与 Runtime 能力不宣称支持；外部插件当前无操作系统沙箱 |
| 核心语言与协议 | **Go 1.27 单模块**，进程内嵌 NATS + SQLite + 标准库 HTTP；MCP（stdio 与 Streamable HTTP）与 CLI 共用同一工具实现；会话标识用显式 HTTP header `X-AMG-Session-ID` | 对外线协议与错误码的正式冻结 |

**上一轮（2026-10-13）验收记录**：`make check`、`make smoke`、`make mac` 均退出 0，smoke 为 **56 pass / 0 fail / 0 skip**。生产三页、只读 Pad 与原生生命周期实测通过；八个 Harness 事实记录与插件 SDK 已交付。证据见 [smoke](development/smoke.md)、[Harness](development/harness-capabilities.md)及 [Plugin SDK](development/plugin-sdk.md)。**2026-10-16 批准方案验证结果（当轮以 Herdr 为临时适配执行目标）**：统一订阅、Inbox 资源隔离与通用 Runtime 架构已完成集成并通过当轮验收：`make check`（构建、vet 与全部 Go 包）与 `make mac`（打包与 ad-hoc 签名）退出 0；完整 smoke 报告 `ok=true`、89 pass / 0 fail / 0 skip（MCP 未回传外层退出码，结论以最终报告与终端汇总为准）；专用 Inbox transport 40/40；当时本机 D、`host-c1` V6 与 `box-c1` V8 原生 Runtime 旅程通过自主首轮、返回入口交互、去重与取消。证据见 [smoke](development/smoke.md) 与 `.amg/logs/verify-amg/inbox-runtime-1792062490154/`。上述结果不代表所有 Harness 或 Tern 提供方均可用，也不推导市场收益；Tern 的真实验收证据待主协调器在完成的 E2E 运行后补齐。

NATS JetStream 已选定并落地为内嵌 Broker：Limits 保留策略、年龄限制、独立 Consumer 与序号起点与需求相符；JSON 嵌套字段过滤由 AMG 适配层实现（`eq` / `in`，严格类型），因为 JetStream 原生过滤不覆盖该语义；Broker 内部的投递确认（ACK）不等于 Agent 已看或已处理。

语言与桌面框架为 Go + cgo AppKit/WebKit。外部插件使用 stdio JSON-RPC 2.0 子进程，继承宿主用户的访问权限；单次调用超时回收坏流、响应按请求 ID 配对，启动与停用并发由状态和 generation 校验。当前不提供操作系统沙箱，详见 Plugin SDK。

## 故障与生命周期约束

事件从进入 AMG 起按有限保存期（默认 30 天）留存，读取、通知推送、触发创建新 Session、`amg_open` 打开或 `amg_clear` 清除都不延长保存期，也不会提前删除事件。只有已进入 AMG 且尚未到期的事件属于离线补读范围；第三方转发工具离线期间未送入网关的事件不在这一保证内。

`new-session` 订阅与单次 Session 的生命周期彼此独立：任何 Session 结束只会使该 Session 自己所创建的 `in-session` 订阅失效，不会取消或停用 `new-session` 订阅。`new-session` 订阅的停用与取消由创建它的 Agent 会话（或同一稳定身份的后续会话）经工具，或人经配置文件/CLI 执行，且仅影响未来到达事件的触发，不终止已启动的会话。默认每个新匹配事件对同一条启用中的 `new-session` 订阅触发创建一次新 Session，同一事件重复投递不重复触发同一订阅。当 Runtime 不可用、订阅快照无效或创建会话失败时，AMG 保留原始事件并记录触发失败状态，绝不伪报成功；系统不引入自动重试框架或复杂并发控制。

MCP、CLI 或适配器断连不等于会话结束。当前持久状态为 active 与 ended；Harness 显式 end 或 Runtime 报告退出置 ended，旧 ID 再登记被拒，历史按保存期保留。飞书对话通过 `lark_thread_open` 建立线程并由普通订阅接续原会话。系统不承诺 Agent 恰好执行一次。

相关：[接口语义](interfaces.md)、[数据模型](data-model.md)、[Roadmap](Roadmap.md)。
