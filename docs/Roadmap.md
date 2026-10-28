---
title: 产品 Roadmap
---
# 产品 Roadmap

## M5 至 M10 的规划与交付状态（2026-10-27）

规划正本为 [App 体系、缺口、架构改动与里程碑](research/2026-10-25-app-roadmap.md)，实施契约见 [App ctx 与 Plugin SDK](development/app-context-contract.md)、[Task 契约](development/task-contract.md) 与 [App 存储契约](development/app-storage-contract.md)。下表把规划的出口条件与当前实现状态并列，M0 至 M4 的历史记录继续保留在原处，不改写为已交付范围。

| 阶段 | 规划范围 | 当前状态（截至 `6f4c015`） |
| --- | --- | --- |
| M5 消息与订阅契约切换 | hello 与可信网络边界、交付模式声明、App ctx 发布与代订阅、双向 Plugin SDK、关联字段与 Inbox 默认地址、`agent_message`/`webhook` 拆分、Core App 存储抽象 | 已交付：FAC-18（`92db854`）、FAC-19（`443a069`）、FAC-20（`9fde702`）、FAC-21（`1943ec3`）、FAC-22（`5c1f4e1`）、FAC-23（`c5de8b8`）、FAC-56（`77916e1`） |
| M6 一句话安装（单机） | `amg doctor`、安装 Skill、Harness 注册表、Claude 原生插件、`amg setup/unsetup`、真实消息往返、行为 Skill 与工具分层 | 已交付：FAC-24（`f3972bb`）、FAC-25（`58a75e4`）、FAC-26（`a34b07b`）、FAC-27（`39762be`）、FAC-28（`b3438de`）、FAC-29（`bf24703`）、FAC-30（`2685202`） |
| M7 Task 与恢复语义 | 调度器、生命周期事实、Task 状态与回执恢复、Codex 启动适配、基础启动限额、凭据保险箱、平台验签 | 已交付：FAC-31（`0a48dbd`）、FAC-32（`abf2517`）、FAC-33（`9199bc9`）、FAC-34（`9b72494`）、FAC-54（`59824fc`）、FAC-55（`ed3693f`）；Task 由真实 Tern + OMP 旅程 13/13、Cleanup 定向 race 检查与独立 review 验收。平台验签（FAC-35）已按用户 2026-10-27 决定整体下撤，当前不提供入站验签 |
| M8 Hub 多机接入 | 已有远端会话接入 Hub、Linux/systemd/Docker 打包与目录契约、运维 Skill、服务器部署判定 | 已交付：FAC-36（`b5681e1`）、FAC-37（`17dc93e`）、FAC-38（`9e96bac`）、FAC-39（`75e87dc`） |
| M9 渠道与监听 | 汇总投递与免打扰、渠道 App 长连接与 Ask、告警 App 与过滤扩展 | 已交付：FAC-41（`55f545b`）、FAC-42（`9beccf2`）、FAC-43 飞书渠道（`6f4c015`，Linear 已 Done）、FAC-44（`9125c04`）；FAC-43 的验收出口是假飞书平台，真实租户未验证 |
| M10 按需扩展 | `amg host`、订阅 `once`/`deadline`、Timer App、Vercel 部署信号、客户端离线发件箱 | 已交付：FAC-46（`3a95753`）、FAC-47（`fd14d8f`）、FAC-48（`a276c91`）、FAC-50（`4af7309`）、FAC-51（`f084097`）；Chat（FAC-52）与 A2A（FAC-49）暂缓；FAC-50 的客户端离线发件箱与操作回执端点已于 2026-10-27 按用户决定移除，`4af7309` 只作为历史交付记录 |

边界说明：

- 合入不等于平台可用。Vercel（FAC-48）、Sentry（FAC-44）与飞书（FAC-43）的真实平台凭据与租户链路均未验证；代码合入、假平台覆盖或 SDK 级验收不写成官方平台通过。这些限制与入站验签无关：网关不验签。
- FAC-33 的真实 Codex Runtime 端到端结论仍以 FAC-55 的验收记录为准，真实 Tern + OMP 旅程不代替它。
- 入站边界不验签：`source.verified` 只是事实字段（`/webhook` 恒为 `false`，App 不可自升），不作为 `new-session` 的启动前置，也不新增 Origin 字段或接入层门禁（`.amg/decisions.tsv` 2026-10-27）。
- FAC-45、FAC-49（A2A 对话）与 FAC-52（Chat App）按用户 2026-10-26 决定暂缓，保留 Backlog，不作为本轮 milestone 的完成阻塞；不影响 FAC-22 Inbox 直达消息、具名 Inbox 多订阅者与 FAC-33 Task 派活回执。
- 模型层统一为 `pkg/model`，插件 SDK 与插件宿主分别为 `pkg/plugin` 与 `internal/plugin`。
- FAC-50 的客户端离线发件箱（`amg outbox status/flush/prune`、`tool amg_send --offline`、`--outbox-dir`、`AMG_OUTBOX_DIR`）与 `GET /api/v1/operations/receipt` 回执端点于 2026-10-27 按用户决定整体移除，不保留迁移命令、兼容开关或后台投递进程；用户本机遗留的队列目录与数据保持原样、不被迁移或清空。传输操作身份（HTTP `Idempotency-Key`、MCP `_meta["amg/operation-id"]`、CLI `--operation-id`）与 Core 的在线去重仍保留，是唯一的重试幂等来源（`.amg/decisions.tsv` 2026-10-27）。

本轮 M5 至 M10 的规划范围除平台验签外已全部交付；FAC-35 的入站签名门禁于 2026-10-27 按用户要求下撤，路线图不再把它计为已交付能力。FAC-43 的验收在假飞书平台上跑真实网关组合（真实插件进程、官方 SDK、Core 与 `amg_ask` 边界），Runtime 创建计数与 `started` 登记来自假平台用例与测试器登记的 Session，不是真实模型会话；真实飞书租户（L2）、断线期间事件与预编译打包形态仍未验证。

## M0 至 M4 的实现与历史验收

M0 已完成，项目发起者于 2026-10-13 确认沿用已更新结论并授权启动 M1～M4 开发。AMG 的核心是订阅在外部事件到达时按创建时快照启动全新 Session，以及事件渐进式披露。静默事件只累积红点，通知与新 Session 初始输入仅携带模板概要与标识，完整详情按需读取。专业平台事件与订阅规则表达作为补充价值。管理界面保留订阅、来源、接入引导三页和统一 Pad，生产三页界面已由用户评审通过并实现。2026-10-14 用户授权统一订阅协议；2026-10-15 用户批准 Inbox 资源隔离与通用 Runtime 架构实施方案，该方案已于 2026-10-16 完成集成并通过当轮（Herdr 临时适配）验收（`make check` 与 `make mac` 退出 0；smoke 报告 `ok=true`、89 pass / 0 fail / 0 skip），实际进展见[实施契约](development/implementation-contract.md#会话登记稳定身份ended-拒绝与重连事实保留)。通用 Runtime 架构的当前边界为两个独立可选 Runtime 提供方（Herdr 与 Tern），Core 不绑定任一具体 Runtime；Tern 提供方正按同一通用协议实施，其真实验收证据待主协调器在完成的 E2E 运行后补齐，未验收前不宣称通过。下列阶段按实际完成度标注，未验证项不视为已支持，也不构成发布日期承诺。

| 阶段 | 状态 | 产出 | 进入下一阶段的依据 |
| --- | --- | --- | --- |
| 交互定义 | 已授权并通过评审，生产界面已实现 | 统一订阅 Pad、只读订阅规则列表与 Agent 级订阅者的 Agent 设定（`runtime` / `harness` / `workspace` / `args`）、来源与接入引导三页原型（`prototype/app.html`）与生产实现（`web/`），以及渐进式披露与状态语义 | 作为实施设计与验收依据，视觉细节可在实现阶段优化 |
| 需求验证 | M0 已完成，用户确认进入开发 | 沿用已更新的真实痛点、工作流程与产品范围结论 | 2026-10-13 用户明确授权开发 M1～M4；不重新设置访谈前置 |
| 接入验证 | 上一轮（2026-10-13）已通过 | GitHub/Linear Webhook、会话状态、规则启动真实 OMP、Agent 消息与插件扩展 | 上一轮 `make smoke` 56 pass / 0 fail / 0 skip；具体证据见 [smoke](development/smoke.md)。统一订阅、Inbox 与通用 Runtime 架构实施方案已批准，端到端接入验证已于 2026-10-16 完成并通过（89 pass / 0 fail / 0 skip） |
| 首版试用 | 当前产物可运行 | Mac App、独立 CLI、stdio/Streamable HTTP MCP、管理 API 与三页真实界面 | Mac 常驻、唤回与退出回收已实测；OAuth 未实现；集中问答已由 `amg_ask`（FAC-42）与渠道 App 的 Ask 能力交付，Mac 回答界面仍未实现；Harness 支持以逐项证据为准 |
| 扩展评估 | 条件性后续 | 多 Sandbox Session 集中问答（Mac App 回答入口与 IM 双向问答）、IM、个人助手、定时任务内置应用及可选规则插件的接入与收益评估 | 首版使用证据支持扩展，问答路由与目标系统接口完成设计与验证 |

## 需求验证

当前调研首先要找到并联系上有真实痛点的用户群，建立可以继续交流和验证的关系。招募开头直接描述为未预知外部事件手动开新 Session、人工传话、反复盯结果、催 Agent 继续、转交监听消息和告警等具体经历，让遇到问题的人能辨认自己的情况。首轮建议与 6 至 8 位符合条件的用户交流，该数量是调研建议，不以完成访谈数量代替找到目标用户。

用近期真实实例确认匹配：做什么任务、卡在哪一步、人做了哪些动作、频率与实际影响、现有办法哪里还不够。记录用户是否愿意保持联系，是否愿意试用单独记录，不把两者等同。交流时先问实际经历，再展示产品概念；只对 AI 感兴趣或泛泛赞同产品，不计入真实痛点用户。

逐位取得一条具体工作流，记录任务在哪里发起、等待什么结果或监听什么对象、条件由谁设定、事件在哪里产生、使用哪些 Harness、如何确定工作区与运行参数（`harness` / `workspace` / `args`）、人工查询与转述频率、已有办法哪里够用或不足，以及安装、授权和常驻运行意愿。工具举例包含 WorkBuddy、豆包工作、Claude Code、Codex 和 Cursor，不预设它们已可接入 AMG。按未预知外部事件触发新 Session、多 Sandbox Session 集中问答（通过 Mac App 或 IM 统一向用户提问并回传答复）、多 Session 互聊、平台反馈、临时 Agent 回报、个人助手转交、Monitor 监听补齐与线上告警响应、X 运营和 OPC 业务反馈分别记录，不将对一个场景的兴趣视为对整个产品的认可。多 Session 互聊要区分同一 Harness 与跨 Harness，核实双方如何发送、回复和继续讨论，是否仍需人工搬运。集中问答需核实多个沙箱或后台 Session 同时等待人工确认时的提问方式、选项结构，以及用户倾向在 Mac App 还是 IM 统一作答。外部事件接续与 Monitor 访谈还需核实：原 Session 结束后事件到达时的实际做法、收到一次事件后是否继续监听，以及告警后的定位、修复与验证由谁完成。

如果需求主要在单一平台或 Harness 内，评估收缩成专用连接器。如果配置成本超过收益，或只有演示兴趣而没有安装意愿，重新检查通用网关定位。量化目标在取得基线后制定。

替代方案包括 Harness 内置能力、脚本与 Hook、Webhook 自动化、现成消息系统和 Agent 协作工具。竞品能力核实后再比较，当前没有证据支持独占市场或不可替代的判断。

进入开发需要两类依据：多位用户能展示重复出现的问题并愿提供真实工作流试用，平台接入与 Harness 交付路径能够验证。试用比较人工查询、转述和催促是否减少，同时记录安装配置成本、错误交付和过时事件引发的错误动作。量化目标在取得基线后制定，不预设节省时间或用户规模。

M0 结论与范围沿用用户已更新内容，M1～M4 本轮开发与验收已完成。试用期间继续记录人工交接、安装成本、错误交付与过时事件，作为收益证据，不以招募回应或浏览量替代实际效果。当前文件不补造受访人数、试用承诺或未提供的访谈统计。

## 已确认的交互与后续验证

2026-10-13 已授权统一订阅交互：主导航收敛为**订阅、来源、接入引导**三页，订阅者不再区分会话与 Agent 分栏，统一使用 Pad 查看应用桌面、通知中心、事件概要与详情；订阅在 Pad 内以只读列表展示（应用范围、事件类型、红点或通知），复用会话订阅原有的规则列表逻辑，仅 Agent 级订阅者的 Pad 内“订阅规则”左侧提供 **Agent 设定**（执行目标 `runtime` 与 `harness`、`workspace`、`args`；Agent 展示名称沿用订阅者标题，不设独立名称或就绪状态控件），Session 级订阅者不显示该入口。权限边界上，仅运行期 Session 状态与订阅保持只读；2026-10-14 进一步授权统一订阅协议：订阅由 Agent 用 `amg_subscribe` 创建（`mode` 为 `in-session` 或 `new-session`），持久配置（含启停，启停仅控制未来触发）写入 JSON 配置文件（`amg serve --config`：`agents[]` / `subscriptions[]` / `plugins[]`）或 CLI（`amg agent set`、`amg subscription put/delete`），界面只读展示且不新增编辑面板、触发记录面板或模拟按钮 UI。修改 Agent 设定只影响之后新建 Session 的默认执行参数，不改动已创建订阅的启动快照、已运行 Session 的启动事实或事件状态；`enable-notify` 只控制通知，不控制是否启动。新 Session 仅由 `new-session` 订阅触发，`in-session` 订阅不会意外启动新 Session。事件触发记录与关联新 Session 或失败原因作为底层数据保留，可通过只读接口查询（`GET /api/v1/subscribers/{id}/triggers`、`/behaviors`）。原型使用演示数据，只供交互走查。

真实网关已验证 Agent 设定、订阅与稳定身份、触发记录、OMP 启动与渐进披露；统一订阅协议迁移后的端到端证据已于 2026-10-16 补齐并通过验收，最终结果见 [smoke](development/smoke.md)。多 Sandbox Session 集中问答尚需另行设计与验证，不作为本轮门槛。当前支持 GitHub、Linear、通用 Webhook 与 Agent 消息；不恢复已结束 Session，不加入记事本、定时任务或原型目录中的全部示例插件。

## MVP 里程碑

**M1～M4 上一轮（2026-10-13）已完成**：`make check` 与 `make smoke` 均退出 0，smoke 为 **56 pass / 0 fail / 0 skip**；独立插件 focused race 检查通过。Mac 打包、真实导航、关窗常驻、唤回与退出回收已验证。M3 完成八个 Harness 的事实记录，OMP、pi 与 Codex 的适用链路有实机证据；缺失前提与未验证能力分别记录。M4 插件契约、SDK、Schema 目录与外部 App/无 App 行为插件已交付。**2026-10-16 批准方案验证结果**：统一订阅、Inbox 资源隔离与通用 Runtime 架构实施方案已完成集成并通过验收：`make check`（构建、vet 与全部 Go 包）与 `make mac`（打包与 ad-hoc 签名）退出 0；smoke 报告 `ok=true`、89 pass / 0 fail / 0 skip；专用 Inbox transport 40/40；本机 D、`host-c1` V6 与 `box-c1` V8 原生 Runtime 旅程通过自主首轮、返回入口交互、去重与取消。证据见 [smoke](development/smoke.md) 与 `.amg/logs/verify-amg/inbox-runtime-1792062490154/`。OAuth、集中问答与持久 `idle` 状态未实现。

| Milestone | 目标与产出 | 验收依据与依赖 |
| --- | --- | --- |
| M0：需求访谈 | 已完成，沿用用户更新的结论 | 用户已确认开发前置满足并授权 M1～M4；无需再次访谈 |
| M1：核心链路（上一轮验收通过） | CLI/MCP/API、Agent 设定与统一订阅、红点/通知/按需详情、消息、Webhook、内嵌 JetStream 与 SQLite | 上一轮 `make check` 与 `make smoke` 通过，真实 OMP 启动、amg_open、amg_send 与触发去重通过；统一订阅协议迁移后的证据已于 2026-10-16 补齐并通过 |
| M2：管理界面与 Mac App（验收通过） | 已批准三页连接真实数据，统一 Pad 只读观察；菜单栏常驻与进程管理 | 真实浏览器与原生窗口走查通过；打包、关窗/唤回与退出清理见 [Mac 宿主](development/mac-host.md) |
| M3：八个 Harness 事实记录（完成） | 分别核实启动、身份、结束与注入能力，按可达能力接入 | OMP、pi、Codex 适用链路实测；其余缺失前提与未验证能力见 [Harness 记录](development/harness-capabilities.md)，不宣称八个均可用 |
| M4：插件体系（验收通过） | 能力注册、stdio JSON-RPC、JSON Schema 2020-12 目录与 eq/in 校验、模板、生命周期及参考插件 | 新 App 与无 App 下游行为真实运行，失败不改核心状态；停用/卸载/重装与并发 race 通过；见 [Plugin SDK](development/plugin-sdk.md) |

M1 核心、M2 桌面、M3 Harness 适配与 M4 插件共用已实现契约；不保留第二套事件状态或字段定义。平台 monitor 编写提速与稳定性收益尚无对照实测结果，不能从模板存在推导收益。

## 核心链路实施顺序（M1～M3 内部任务）

核心能力由 **Agent 设定 + `new-session` 订阅 + 事件触发新 Session**（OMP 为首个启动适配器）与 **事件渐进式披露**（静默红点、模板概要、按需读取详情）共同组成；第一条可运行路径从事件触发新 Session 跑通，运行中 `in-session` 订阅与多 Session 互聊保留，无 Monitor Harness 的运行期监听补齐作为补充。下表按当前实现状态标注。

| 顺序 | 状态 | 本段产出 | 验收依据 |
| --- | --- | --- | --- |
| 1. Agent 设定与统一订阅 | 已实现并通过验收（2026-10-16） | Agent 级订阅者的 Agent 设定（`runtime` / `harness` / `workspace` / `args`）及统一订阅（应用/字段条件、`enable-notify`、启停、`new-session` 启动快照）的底层存储与统一 Pad 只读展示；订阅由 Agent 工具创建，持久配置经 JSON 文件（`subscriptions[]`）与 CLI（`amg subscription put/delete`）写入 | 人可在 Agent 级订阅者的 Pad 中查看 Agent 设定与只读订阅列表；Session 结束不取消 `new-session` 订阅；修改 Agent 设定或查看状态不改动已创建订阅的启动快照、现有订阅、事件状态与已运行 Session 的启动事实 |
| 2. 事件触发 OMP 新 Session 与初始披露 | 已实现并通过实机验证 | 规则匹配、触发去重、触发记录、概要/标识/指令初始输入及 amg_open 字段分页 | 真实 OMP 启动、详情读取置 seen=true、amg_send 回信与同事件不重复触发通过 |
| 3. 启动失败可见性 | 已实现 | 适配器不可用、Agent 设定无效或进程启动失败的错误捕获、原事件保留与触发失败记录（`triggers.status` / `error`，行为失败另记 `behavior_results`） | 适配器不可用或启动失败时保留原事件并记录失败原因，不伪报成功（core 行为测试覆盖“失败可见性”）；不引入自动重试框架或复杂并发策略 |
| 4. 运行中 Session 渐进式披露与互聊 | 已通过验收 | 静默红点、可选通知、按需详情与直达/频道消息 | 会话隔离、通知替换、只读观察、Agent 读取与真实回信 smoke 通过 |
| 5. Monitor 补齐与首版联调 | 可达路径已验证 | Webhook、CLI/MCP/API、桌面与 OMP 适配 | 实际验证覆盖当前可达路径；其余 Harness 前提见能力记录，不宣称未验证注入 |

## M4：插件体系设计与扩展验证

插件按能力组合注册：安装与生命周期管理以插件为单位，App 是其中一种能力，插件可以不提供 App。Go 宿主、stdio JSON-RPC 2.0、协议版本校验与 JSON Schema 2020-12 已落地；契约、故障边界与参考实现见 [Plugin SDK](development/plugin-sdk.md)。外部进程继承宿主访问权限，当前不提供操作系统沙箱。

### 扩展点与职责

| 扩展点 | 插件能力与示例 | 契约边界 |
| --- | --- | --- |
| App 提供 | 注册应用身份、图标、事件类型、订阅字段与详情展示；一个插件可提供多个 App | App 不必连接外部平台；沿用 AMG 的事件列表与渐进披露，插件展示不自动改变已看、红点或通知 |
| 事件源与解析 | Webhook 识别、账户连接、平台事件接入，或自定义本地事件源 | 标准化后进入同一事件存储与订阅路径；声明来源、去重键与识别归属，不将来源身份自动绑定操作凭据 |
| 订阅规则表达与发现 | 提供平台事件目录、可订阅字段的类型与含义、对象关联说明、参数化规则模板及正反事件样例，供 Agent 快速编写 monitor | 发现、工具说明与校验复用同一插件声明；沿用 `eq` / `in` 的严格过滤语义，未知字段、错误类型和缺失模板参数明确报错，不另建规则语言 |
| 概要与详情呈现 | 标题/正文模板、通知合并键、详情字段和产物链接 | 保存与模板概要不调用模型；完整原始事件保留并可按需读取；显示加工不覆盖原事件 |
| 下游行为 | 注册新的行为类型，例如向指定 IM 目标转发概要、发出系统通知、调用已配置的 Webhook | 行为明确选择“订阅匹配事件”或“通知产生/替换”作为触发点；不监听界面渲染，不因人查看而执行，不默认唤醒 Agent |
| Harness 适配 | 会话登记、当前会话注入、等待通知与新 Session 启动 | 分别声明支持能力；创建新 Session 仍须匹配显式的 `new-session` 订阅并按创建时快照执行，不恢复已结束 Session |
| 配置与观察 | 插件配置字段、账户连接入口、能力与行为执行结果展示 | 沿用来源页与统一配置方式；界面只读观察 Session 状态，插件不能绕过 Agent 工具写已看或清除状态 |

记事本、定时事件源与集中问答作为**扩展性设计案例**：分别检验插件是否能提供带少量持久数据的 App、主动产生事件的来源、关联原 Session 的请求与回答能力。本阶段据此检查扩展接口是否遗漏，但不将这些产品功能或任意自定义页面全部纳入 MVP 实现。业务操作继续复用已有 MCP 或 Agent 工具；插件体系承担消息接入、呈现与交付扩展。

### 红点、通知与新增行为的组合

红点继续是 `in-session` 订阅的默认记录，通知继续是可选行为。新增行为按插件命名空间登记并显式配置，允许与通知并列开启；只选择通知触发的行为必须在通知开启时才有效，配置不满足依赖时明确报错。静默事件不会因安装了行为插件自动转发或唤醒。独立新增行为可从匹配事件取得事件标识与必要概要，按需通过受控读取接口取字段，而非默认复制完整载荷。

核心先保存事件与各订阅的状态，再交给已启用行为执行；行为回报单独记录“已接受、成功、失败或目标不可达”，不解释为 Agent 已看或任务完成。某个行为失败不阻止其他已选行为，也不撤销红点、删除原事件或标记已看。通知合并时明确提供产生或替换语义，替换通知不删除旧事件，也不撤销已发生的外部行为；红点计数不作为行为触发标识。扩展行为默认只处理配置生效后到达的事件，查看历史或重连不自动重新执行。

以“事件标识 + 订阅/规则标识 + 行为类型及配置实例”为执行关联，隔离重复投递与独立订阅；插件接收稳定关联标识供支持幂等的目标使用，不承诺外部操作恰好一次。首版仍不建立自动重试或通用工作流引擎；可能产生新事件的行为需保留来源关联，显式限制自触发，验证不会无限循环。

### 阶段交付与验收

1. **插件能力契约**：完成插件标识与版本、兼容范围、所提供能力、配置 Schema、事件和行为类型命名空间、调用输入输出及错误契约。区分 AMG 服务端插件与安装在 Harness 内的适配插件，明确双方协议与部署位置；基于已选核心语言确定一种执行方式并写明取舍。
2. **生命周期与访问边界**：定义安装、启用、停用、升级、卸载及配置校验；停用后停止未来接入或行为执行，历史事件仍可在保存期内查询，依赖该插件的配置显示不可用；升级保持 App 与类型身份稳定，不能静默丢弃规则或消费状态。声明读取事件、访问网络、使用凭据或启动 Harness 等能力，规定宿主如何约束，防止插件故障阻断核心接收。
3. **迁移与开发入口**：将 GitHub、Linear 的最小声明及 OMP 等已验证适配能力迁到同一套契约，提供 SDK/开发文档、示例、安装与兼容校验；复用来源页管理 App 插件与无 App 插件，不为每类插件另建管理体系。
   专业平台插件需提供可由 CLI/MCP 查询的事件与字段目录、参数化订阅示例，以及基于同一声明的规则校验。GitHub 的 PR/提交/CI 关联与 Linear 的 Issue/评论关联作为首轮案例，明确平台缺失关联时的限制；不默认引入模型解析或自然语言规则执行器。
4. **参考扩展验证**：提供一个新增 App 插件和一个不提供 App 的新增下游行为插件，证明新增类型无需修改 AMG 核心分支；分别验证多个能力组合与无 App 插件不生成桌面图标。
5. **状态与失败验证**：覆盖静默红点、通知与独立行为组合；两条订阅状态隔离；通知合并与事件重复投递；单行为失败、停用、卸载和不兼容升级；插件执行不自动标为已看、不改变保存期；自触发无循环。最后复跑 M1～M3 的事件读取、当前会话注入与新 Session 启动场景，保留相同语义。
6. **monitor 编写收益验证**：让 Agent 分别用平台原始文档与插件目录/模板完成同一监听任务，记录首次成功用时、错误规则与修正次数；用实际平台样例验证目标事件命中、其他 PR/Issue 和旧提交不误命中、字段缺失或类型错误不匹配。支持收益结论需有结果，模板存在本身不算提速或稳定性证明。

## 接入验证的验收场景

- 人可在 Agent 级订阅者的 Pad 中查看 Agent 设定（`runtime`、`harness`、`workspace`、`args`），并在 Pad 内只读查看含应用/字段条件、`enable-notify` 与启停状态的统一订阅；启停或取消仅控制未来事件触发，配置经 JSON 文件（`subscriptions[]`）与 CLI（`amg subscription put/delete`）写入。
- 当前无运行中 Session 时，匹配 `new-session` 订阅的事件到达后，AMG 记录触发关联，并通过绑定的 Runtime 插件按订阅创建时的启动快照（`runtime`、`harness`、`workspace`、`instruction`）创建真实新 Session，网关不直接派生进程。
- 事件采用渐进式披露：新 Session 初始输入与运行中 Session 通知仅携带模板生成的事件概要与标识（非模型摘要），新 Session 初始输入另附处理指令；Agent 按 `amg_apps`（应用红点计数）→ `amg_app`（事件概要列表）→ `amg_open`（字段与分页原始详情）按需读取，建立触发关联不标已看，调用 `amg_open` 后才标为已看。
- 默认每个新匹配事件触发一次新 Session；同一事件重送不重复触发同一订阅，也不恢复已结束 Session；`enable-notify: false` 仍会启动，`true` 只为触发事件在新会话中建立通知。
- 适配器不可用、Agent 设定无效或启动失败时，保留原事件并记录失败原因（`triggers.status` / `error`），不伪报成功；失败可通过 `GET /api/v1/subscribers/{id}/triggers` 与 `GET /api/v1/subscribers/{id}/behaviors` 只读查看。
- Session 结束后仅该 Session 自己的 `in-session` 订阅失效，`new-session` 订阅保持有效；同一事件同时匹配 `new-session` 订阅与运行中 `in-session` 订阅时，双方状态彼此隔离。
- GitHub 事件携带对应提交信息，订阅了它的运行中 Session 能在 GitHub 应用里读到 CI 或 Review 结果；匹配 `new-session` 订阅时按创建时快照触发新 Session 接续处理。
- Linear 评论或反馈匹配 `in-session` 订阅后计入红点，Agent 查看红点时能找到；匹配 `new-session` 订阅时按快照启动新 Session。
- 开了通知的 `in-session` 订阅：事件到达时同时进入通知列表（仅含模板摘要与事件标识）、由插件注入当前 Session、让等待中的 `amg_wait` 返回；三者互不依赖。
- Monitor 补充场景通过通用 Webhook 送入目标事件：匹配 `in-session` 订阅时由运行中 Session 收到，匹配 `new-session` 订阅时按快照启动新 Session；Agent 打开详情后可用已有工具开展定位、修复与验证，投递或启动状态不被解释为修复完成。
- 同一有效 `in-session` 订阅先后收到两次匹配事件；首次 `amg_wait` 返回和打开事件不结束订阅，Agent 继续等待仍可收到第二次事件；退订或 Session 结束后停止向该 Session 投递。通知合并按既有规则验证，不承诺每个事件分别触发一次 Session 内执行。
- 没开通知的静默 `in-session` 订阅只累积红点，不唤醒当前 Session，也不意外启动新 Session；静默事件在保存期内完整保留，不会因未通知而丢失。
- 在 Session 中调用 `amg_open` 打开详情后红点消失、对应通知消失；清除通知后红点保留；按应用或全局清除红点后不再计数。
- 同一合并键的新通知替换旧通知，旧事件仍在应用列表里，红点不受影响。
- 临时 Agent 通过 Agent 消息应用发布显式任务结果后退出，订阅了频道的 Session 或 `new-session` 订阅各自按规则收到或触发新 Session，后续 Session 仍可在保存期内查询。
- 两个独立 Session 通过 Agent 消息应用进行请求、回复和追问，分别验证同一 Harness 与跨 Harness 的路径；不要求 Subagent 父子关系，直达消息无需额外订阅，回复仍由 Agent 显式发送。仅对实际完成接入验证的 Harness 记录支持结论。
- 两个 Session 订阅同一事件，各自维护红点与通知状态，互不影响。
- 连接断开不结束 Session；Session 结束后该 Session 订阅失效，事件本身仍按保存期保留。
- 旧提交失败、新提交通过时，新启动或恢复后的 Agent 先看到最新结果，打开详情能核对当前状态，避免依据旧结果误操作。
- 已交付或已触发启动的事件继续保留，到期后不可读取，读取、打开和清除都不延长保存期。
- 通用 Webhook 不依赖已授权账户；被插件识别的请求归入对应应用、不再出现在 Webhook 应用里；来源标为未验证，身份字段不自动绑定操作凭据。
- 仅运行期 Session 状态与订阅保持只读：人查看 Pad、事件详情或订阅列表，或查看 Agent 设定，都不改变任何 Session 中 Agent 的已看、红点、通知或订阅状态；原型旅程中的 Agent 动作在真实工具与启动适配器路径验证。
- 订阅者通过 Pad 统一查看订阅到的应用与事件，可浏览事件概要并进入事件详情查看字段、原始载荷及触发关联。
- 来源页区分内置应用、插件目录和已安装插件，展示关联的订阅并只读展示哪些 Session 在订阅；插件、账户或配置变更不修改已有订阅的启动快照。

## 已批准实施：内置 Inbox 资源与通用权限隔离（2026-10-16 已完成并通过验收）

状态：2026-10-15 经用户明确批准启动推进，2026-10-16 完成集成并通过验收（`make check` 与 `make mac` 退出 0；smoke 报告 `ok=true`、89 pass / 0 fail / 0 skip；专用 Inbox transport 40/40）。产品场景见[命名 Inbox 与 Agent 发现](Product.md#命名-inbox-与-agent-发现2026-10-15-已批准实施集成中)，实施契约见[实施契约](development/implementation-contract.md#会话登记稳定身份ended-拒绝与重连事实保留)。

验收需覆盖：

- **App 资源与发现隔离**：Inbox 是内置应用（`inbox`）的公开资源（`AppResource`），Core 不引入专用 Inbox 绑定表。创建通过专属工具 `amg_inbox_create`，直接返回资源元数据及密码学随机 Bearer token；`amg_catalog` 资源发现结果包含 ID、名称、状态与投递目标，绝不包含 token。
- **标准请求鉴权与可信网络边界**：接收会话必须在每次 `amg_subscribe`（`in-session`，通过 `data.inbox_id eq` 过滤）请求中携带 Bearer token 授权；服务端动态验证，不将凭据缓存为持久 Session 身份权限。人在管理界面查看 token 通过受信任网络边界下的管理面（`GET /api/v1/apps/{app}/resources/{id}/credential`，无全局管理密钥门禁，2026-10-25 FAC-18 撤除 `management.key`）执行，该查看行为绝不成为 Agent 创建或接收的前置条件。
- **主动补取与已读独立**：新 Session 重新订阅后不扫描回放历史红点或通知，而是通过 `amg_app(scope: "retained")` 主动补取保留期内升序排列的历史事件；超出保留期返回明确的历史缺口（`ErrHistoryGap`）。清红点统一置 `seen=true`（标已读），不再维护独立 `badge_cleared`；清通知与已读独立；清红点或读取绝不代替业务完成。

## 已批准实施：通用 Runtime 创建与管理（2026-10-16 当轮验收通过，通用协议）

状态：2026-10-15 经用户明确批准启动推进；2026-10-16 完成集成并通过当轮验收，当轮以 Herdr 作为临时适配执行目标（本机 D、`host-c1` V6 与 `box-c1` V8 原生旅程通过自主首轮、返回入口交互、去重与取消）。网关自身绝不直接启动或运行 Harness，AMG 不承担 runner，所有会话创建统一由外部 Runtime 承载，网关侧本地 Harness 启动路径已移除，会话结束由 Harness 显式结束决定。架构边界见 [Runtime 承载](Architecture.md#新会话由-runtime-承载2026-10-15-已批准实施通用协议)。该结论属于 Herdr 适配时期；Runtime 提供方现为独立可选插件（Herdr 与 Tern 两个实现，Core 无具体 Runtime 依赖），新增 Tern 提供方正按同一通用协议实施，其真实验收证据待主协调器在完成的 E2E 运行后补齐。

验收需覆盖：

- **Runtime 声明与快照固定**：插件 manifest 声明支持的 Runtime，`new-session-setup` 显式指定 `runtime` 并随启动快照固定；缺少 Runtime 的旧快照在匹配时给出明确可见失败，不自动指派任一具体 Runtime 或默认 runner。
- **真实会话与入口回报**：Runtime 插件通过 stdio JSON-RPC（`runtime.create_session`）接收请求，必须返回真实 `session_ref`、所属 Runtime 及真实入口 `entry`（对象，`kind` 为 `url` 或 `command`，分别带非空 `url` 或非空 `command` 命令行参数数组），才记创建回执（`created`）；Harness 按 trigger 登记后才记已开始（`started`），创建回执与 Harness 登记是彼此独立的事实；未知结果（写后断连等）记为 `unknown`，通过 `runtime.request_status` 查询原请求排查，重连绝不自动重发创建或回退旧 runner。
- **心跳独立**：持续后台探测 `runtime.status`，仅成功报告在线推进最后心跳；心跳仅代表通道存活，绝不充当创建成功回执。
- **适配范围**：Runtime 提供方是独立可选插件，互不依赖、也不改变产品默认配置；已有 Herdr（`local` / `host-c1` / `box-c1`）实现，新增 Tern 实现使用独立 ID（`tern-local` / `tern-host-c1` / `tern-box-c1`）映射实际的本机 / `host-c1` / `box-c1` 目标。Runtime ID 是冻结快照的持久身份，跨全部已安装插件保留、停用也不释放，故新提供方不复用旧 ID，旧快照与历史保持原样。Core 不与任一具体 Runtime 强绑定；新增提供方的真实验收证据单独判定。设备侧卸载仅使对应目标不可用，不等于卸载或删除该插件。

## 实施设计需收敛的决定

| 决定 | 当前状态 | 收敛依据 |
| --- | --- | --- |
| Broker | 已定稿并落地：内嵌 NATS JetStream（`nats-server/v2`，`DontListen` + in-process） | 保留、通配订阅、去重、回放与 30 天有限保留均已按需求实现；容量耗尽策略待长期观察 |
| 核心语言 | 已定稿：Go 1.27 单模块 `github.com/arcadia/amg` | 内嵌 NATS 与 SQLite、单二进制分发、静态网页与 cgo 原生壳均已在同一语言内完成 |
| 桌面框架 | 已定稿：cgo AppKit/WebKit 原生壳（`cmd/amg-mac`），不使用 Wails/Tauri | 菜单栏常驻、关窗 `orderOut:`、退出回收子进程与 `make mac` 打包均已在 CLT 环境下验证 |
| 接口及消息 Schema | 已实现：HTTP `/api/v1`、`/webhook`、`/mcp`、SSE 与 CLI；权威定义为 Go 类型与插件 JSON Schema；`GET /api/v1/tool-schemas` 为工具定义唯一来源 | 上一轮端到端行为测试通过；统一订阅协议迁移后的证据已于 2026-10-16 补齐并通过；不另建 `schemas/`、`contracts/` 副本，对外线协议冻结与错误码仍待定 |
| Agent 设定与启动适配器 | 2026-10-15 批准，2026-10-16 当轮（Herdr 适配）完成并通过验收：网关绝不直接启动 Harness，新会话统一由注册的 Runtime 承载 | setup 必须指定 Runtime，创建通过插件 stdio JSON-RPC 下发，并返回真实 `session_ref` 与 `entry`（`kind` 为 `url` 或 `command` 的对象）；创建回执与 Harness 登记相互独立；缺少 Runtime 的旧快照产生明确可见失败；Runtime 提供方为独立可选插件，Core 无具体 Runtime 依赖，新增 Tern 提供方待真实 E2E 验收 |
| Session 标识 | 显式 X-AMG-Session-ID、CLI 参数或环境变量，与 MCP 传输 session 分离 | OMP/pi 与 Codex ID 来源的 2026-10-13 实测保留为历史；2026-10-16 当轮 OMP 在本机、`host-c1`、`box-c1` 的原生权威登记经 Herdr 适配验证，新增 Tern 提供方的原生登记待真实 E2E 验收 |
| Session 结束判定与状态 | active / ended；idle 未持久化；`registered` / `ended` 为已提交事实 | 通过显式 end 上报结束会话；断连与单轮空闲不结束，ended 再登记拒绝；`new-session` 订阅不受影响；App 观察者只接收已提交事实，重连与重启不产生结束事实（FAC-32） |
| 通知长度上限 | 已实现：标题 40、正文 120 个 Unicode 字符（`plugin.MaxTitleRunes` / `MaxBodyRunes`） | 由插件模板统一截断，具体数值可按实机效果调整 |
| 管理视图 | 三页已获授权并实现；Session 状态只读 | 订阅由 Agent 工具创建、持久配置经 JSON 文件与 CLI 维护；触发记录与行为结果已可通过只读接口查询，界面呈现方式与显示偏好保存待定 |
| 平台 OAuth | **未实现**（仓库内无相关代码），Webhook 来源标记未验证 | GitHub、Linear 的注册与回调限制；接入前不得声明已支持 |
| 集中问答 | 已实现一部分：`amg_ask` 与渠道 App 的 Ask 能力已交付（FAC-42 `9beccf2`），答案经 `correlation_id` 回传；Mac App 回答入口、IM 双向交互与多沙箱统一作答界面未实现，不作为首版门槛 | 题目标识、发起 Session 关联与选项 Schema 已落地；剩余项以回答入口与多渠道往返验证为准 |

相关：[产品定义](Product.md)、[接口语义](interfaces.md)、[数据模型](data-model.md)。
