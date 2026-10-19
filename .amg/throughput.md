# M1～M4 依赖与调度历史

本文件记录此前开发过程。2026-10-14 用户撤销 Herdr 专属执行约束，下面的 Session 和 pane 记录不约束当前开发。

2026-10-16 的 Inbox/Runtime 本轮交付与真实验收已完成，最终状态见文末；此前暂停、集成中与失败记录按发生顺序保留。

完成条件是 make check 与 make smoke 均退出 0，Mac App 实际走查通过，八个 Harness 均有核实及适用接入记录，M4 新 App 和无 App 行为插件可运行。

当前六个 herdr 独立 Session 分别实现核心状态、Go 插件、Harness 适配、已批准三页 UI、Mac 宿主与真实 smoke 程序。协调者实现 CLI/MCP/HTTP 与配置文件解析并负责唯一集成。共享前置为 Go 单模块、model 类型与实施契约。

用户批准之前三页、统一 Pad 与接入引导，不新增人工规则配置入口。规则由配置文件/CLI 维护，解析结果只读呈现。每个 App 的 JSON Schema 是字段、类型与 enum 规则解析权威。核心与插件接口稳定后集成并实际运行，避免把工作者 READY 当已验收。

工作完成通过 herdr agent prompt wR:p1 报告，Session 间依赖同样通过 herdr agent prompt 传递。后台 lifecycle wait 在任务完成后唤醒当前会话，不反复轮询。

每项失败验收最多三轮修复。外部条件缺失不记为通过。当前已发现核心数据库查询死锁、重复载荷与插件伪转发等实现问题并交回修正；运行结果尚未验收。

## 2026-10-15：Inbox 与 Runtime 用户旅程

用户授权先更新 `.agents/skills/verify-amg`，随后开发并反复验收，直到本机 OMP 与 `host-c1` / `box-c1` 双开发机用户旅程完成。AMG 不做 runner，本机新会话也必须交给提供展示与交互能力的 Runtime。旧版后台直接启动 Harness 的证据不满足新目标。

完成判据：独立外部程序投递带真实结果引用的消息，空闲的原协调会话自动继续并读取结果，无追加人工提示；忙时消息串行进入同一上下文；断连后在保存期内分页补取；重复投递可识别；新会话用一个工具显式接管原 Inbox，地址与历史保留。`new-session` 按快照指定的已注册 Runtime 创建可展示、可交互的真实会话，启动结果与原触发关联，网关没有本机 runner 兜底。本机与两台开发机均保留真实操作、会话标识、状态和结果读取证据。

执行顺序：

1. 迁移并更新验证 Skill、维护契约和行为验收矩阵，保留旧状态基线。
2. 只读核实本机和两台开发机的 Runtime、OMP、工作区和展示交互入口；缺失前提明确记录。
3. 对齐 Inbox、接收绑定、消息消费与 Runtime 执行的数据形状，审查公开协议和既有数据迁移。用户已确定的职责边界直接沿用；需要人判断的高代价选择在实现前提交具体检查点。
4. 按 Inbox 接收和 Runtime 执行两个所有权边界实施，父代理负责共享模型、接口与唯一集成。独立工作隔离文件或工作树，工作者不在实施中途运行构建、测试或格式化。
5. 每个可验证单元完成后运行相关真实场景，失败按根因修复并保留前后证据；最后统一检查、独立审查并验收完整双开发机旅程。

当前已完成 Skill 的目录迁移，结构校验和新位置 `verify.py --help` 均通过。新旅程仍未验收；既有工作树修改保留，不用历史通过数代替本轮证据。决策沿用 `.amg/decisions.tsv` 追加记录，验收证据沿用 `.amg/logs/verify-amg/`。

### 实施前暂停点记录

验证 Skill 的主契约、维护契约、来源记录及消息、订阅、Runtime feature 映射已更新，结构校验与七个已改文件的标点检查通过。新增旅程是验收要求，不代表产品已有对应能力。基线运行 `inbox-runtime-baseline-1792035521306` 的 Launch、Doctor、seed、未看检查、工具 Schema 查询、实际 `amg_open`、已看检查及 Cleanup 全部退出 0；清理证明网关已停止、临时目录已删除，证据保留。

上述证据位于 `.amg/logs/verify-amg/journey-preflight/` 和 `.amg/logs/verify-amg/inbox-runtime-baseline-1792035521306/`，仅证明先前的 Skill 与现有 CLI/HTTP 基线，不能证明 Inbox/Runtime 旅程已完成。当前源码已出现实例存储、token 校验、Runtime 模型、插件探测与交付等部分组件，但主入口、API 和既有接口尚未完成统一接线；双开发机、模型继续执行及 Runtime 展示交互仍无本轮通过证据。

已恢复全目标，旧环境调查由新的只读调查复核。候选 A、B 的 Inbox 独立绑定、额外订阅者类型和单接收者约束均已被用户否定。用户明确创建工具直接返回订阅 token，不要求额外创建审批或 token 交换；接收统一使用 `amg_subscribe`，token 走标准请求鉴权，非创建者只能外部取得，人在界面可查看。这些已确定要求不重复确认。用户原先指定 Tern integration，本轮明确允许临时使用 Herdr，后续再做 Tern；通用 Runtime 接口不绑定 Herdr。

本机、`host-c1`、`box-c1` 的可执行路径、连接身份和 Herdr 会话运行前提已核实；职责与验收矩阵写入 `docs/development/implementation-contract.md`，实际观察保存在 `.amg/logs/verify-amg/journey-preflight/runtime-environment-current.json`。没有创建本轮验收 Harness，也没有操作用户默认会话，不能把 CLI 能力与状态查询当成交互验收。

当前公开协议、核心模型与旧快照迁移草案在 `docs/development/implementation-contract.md:76`。复用现有 `runtime.status` / `runtime.create_session`，保留可复用组件，补齐通用 App 权限与历史查询并移除 Core 的 Inbox 专属依赖及旧 runner。前版只读独立审查无重大问题，证据为 `.amg/logs/verify-amg/journey-preflight/checkpoint-review.json`；该审查只覆盖快照 574C，不覆盖下述调研后修订，也不是功能验收。

用户要求读取右侧「调研 agent2agent 跨会话通信实现」会话。已通过 Tern 只读 inspect/capture 确认 pane `4780298600449`，并读取其 Codex 持久会话 `01a13efd-60bc-7832-91b9-2e93c788df9a` 的 AMG 分析及最终讨论，以及 `/private/tmp/hornet-a2a-research-20261015.md`。侧会话最后提出清红点即已读、实时 notification 无监听时错过不补投；这已纳入推荐草案，历史仍主动补取，忙时已接受的 follow-up 保留，业务完成仍独立，Runtime 创建未知仍不自动重发。不引入 AgentParty 的任务租约、认领或可靠通知补投队列。

本次是读取研究并修订待评审方案，没有按侧会话的历史文字直接执行实现，也没有把读取请求视为整份方案批准。原三项问卷已不覆盖修订版；当前检查点增加已读合并的旧状态迁移，人的管理鉴权及缺少 Runtime 的旧快照处理仍保留。后续继续本轮临时 Herdr 旅程，Tern integration 单独延后；功能端到端、双机交互与最终验收均未完成。

### 已获批准并启动实施

用户在本会话读取修订方案后明确要求“好的，启动推进吧”；上述等待评审状态至此解除。按修订后的检查点实施：清红点即已读、实时通知错过不补投、历史显式分页补取、管理凭据独立、旧快照无 Runtime 时可见失败。

Core/模型、插件能力、API/CLI/原生桥接、Herdr Runtime、OMP/pi 与 Web、验证 Skill/脚本六个切片分别推进，统一接口与写入范围记录于 local://amg-approved-integration-contract.md。整合后集中运行检查、隔离网关及真实本机/host-c1/box-c1 用户旅程，再进行独立审查。Tern 后续适配继续独立延期；此记录不宣称任何新功能已通过验收。

## 2026-10-16：Inbox / Runtime 本轮交付完成

已完成已批准契约的实现、旧状态迁移、独立审查和真实用户旅程。Inbox 接收通过标准请求鉴权；新会话只交给已注册 Runtime，网关 runner 已移除。通知错过不补投，历史显式补取；清红点即已读；业务完成独立。

- 最终 `make check` 构建、vet、全部 Go 包通过；`make mac` 打包与签名退出 0。
- 完整 smoke 的最终报告 `ok=true`，89 pass / 0 fail / 0 skip；独立 Inbox 传输检查 40/40。外层 MCP 未传回 shell 退出码，审计注明推定依据，未冒充直接观测。
- 独立程序跨两台开发机投递、原 OMP 空闲自动继续与忙时串行、断连不重放及主动分页补取、去重、新会话普通订阅接管全部通过。
- 同一最终 Runtime provider 的 local D、host-c1 V6、box-c1 V8 均在首轮零人工输入下真实调用 `amg_open` 并计算报告，经返回入口完成后续交互，重复事件不重建、取消订阅后原生会话仍存活。box-c1 最终样本走原有 Tailscale SSH 路由，早前强制 LAN 的失败不删除。
- Web 分页的 38 条事件无重复，末页停止；原始整数/小数精度保留；普通 HTTP 页复制由真实系统剪贴板回读证明；Mac 原生 bridge 与管理凭据隔离通过。29 项审查修复均已验证，补充剪贴板审查无阻塞。

最终证据位于 `.amg/logs/verify-amg/inbox-runtime-1792062490154/`：`final-smoke.json`、`final-make-check.json`、`final-runtime-matrix.json`、`coordinator-journey-current.json`、`final-review-ledger.json`。具体矩阵及验收边界见 `docs/development/smoke.md` 本轮章节。

85/4 与 86/3 smoke 失败、各机失败样本及迁移前后快照均保留。专用 smoke server `amg-smoke-final-1792062490154` 已停止并观察到退出 0；三机验收原生会话 `amg-v-1792062490154` 与模型产物保留，验收方 attach、浏览器及临时浏览器配置已清理。Herdr 是本轮临时适配；Tern integration 继续按用户决定延期，不计入本轮已交付范围。
