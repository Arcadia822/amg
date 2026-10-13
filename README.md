---
title: Project AMG 总览
---
# Project AMG

Project AMG 是面向个人与互信团队 Agent 工作流的开源消息中间件，暂定项目名为 Project AMG。AMG 的展开说明为 **Agent Message Gateway**。产品围绕三个核心设计：**持久订阅与跨 Session 接续**、**未预知外部事件响应**、**事件渐进式披露（含 Event 概要与静默 Event）**；在此基础上支持多 Session 互聊、多个沙盒 Session 经 Mac App 或 IM 集中向人提问（Ask User Question，目标场景），并为无原生 Monitor 的 Harness 补齐会话内监听能力。用户连接事件源并在订阅者 Pad 中配置 **Agent 设定**（`harness`、`workspace`、`args`）与**持久订阅规则**，未预知的事件到达并匹配规则时，由 Harness 适配器按 Agent 设定启动新 Session，只传入“事件概要 + 事件标识 + 处理指令”；运行中的会话订阅默认走静默红点路径（只累积未看数、不唤醒会话、事件保留不丢失），Agent 按 `amg_apps`（未看计数）→ `amg_app` / 通知（模板概要）→ `amg_open`（字段与分页原始详情）按需读取。保存事件与生成概要均不调用模型，只有开启通知或命中持久订阅启动规则才触发 Agent。应用操作能力继续由各平台 MCP 或已有工具提供，AMG 负责事件触发新会话、渐进披露与进入已有会话的过程。

## 当前状态

M0 已完成。2026-10-13，项目发起者确认沿用已更新结论并授权开发 M1～M4。主导航为**订阅、来源、接入引导**三页，订阅者统一通过 Pad 查看事件与详情；**Agent 设定**仅含 `harness`、`workspace`、`args`，只在 Agent 级订阅者显示。Pad 内订阅规则保持只读列表。[界面原型](docs/prototype/app.html)使用演示数据，生产 UI 整体设计须再次交用户评审并明确通过后开发。真实网关、平台接入、Harness 适配器和通知链路进入开发与验证，语言、Broker、桌面框架及传输协议仍需依据实测定稿。独立开发工作使用 herdr Session 与独立 worktree，通过跨 Session 通讯协作，禁止 subagent；当前会话负责集成。

订阅页左侧统一列出订阅者，覆盖豆包工作、WorkBuddy、dsh、Hermes、OpenClaw 与 OMP 的办公、开发与 OPC 演示：同事补充周报、客户报价反馈、社媒提及、付款到账、会话间交接，以及无运行会话时由持久订阅按 Agent 设定触发新 Session。默认展示 WorkBuddy 的客户跟进桌面，应用为企业微信、Twitter、WhatsApp、Stripe 和 Agent 消息；这些品牌、连接、消息和会话启动均为示例，专用接入能力仍需验证。

## 全局文档导航

| 文档 | 维护内容 |
| --- | --- |
| [产品定义](docs/Product.md) | 用户、场景、首版范围、分发和接入方式 |
| [Roadmap](docs/Roadmap.md) | 推进顺序、各阶段产出与验收依据 |
| [整体架构](docs/Architecture.md) | 组件职责、部署边界和候选选型 |
| [架构图](docs/diagrams/System.mmd) | 与架构说明配套的 Mermaid 源码 |
| [接口语义](docs/interfaces.md) | 订阅与会话接入、按 Agent 设定启动新会话、红点与通知、Agent 工具和平台接入的已确认行为 |
| [数据模型](docs/data-model.md) | 应用、Event、Agent 设定、持久订阅与会话订阅、Session 及启动关联的约束与生命周期 |
| [界面原型](docs/prototype/app.html) | 订阅 Pad、来源与接入引导的交互演示，可在浏览器直接打开 |

## 已确认的核心决定

- Mac App 与服务器单节点部署使用同一种成熟 Broker，共享管理界面和 API。
- Broker 承担事件存储、订阅与回放，AMG 建设连接器、统一事件接口及 Harness 适配器（登记会话、向已有会话注入通知、按 Agent 设定创建新 Session）。
- 核心能力是持久订阅与跨 Session 接续、未预知外部事件响应及事件渐进式披露；为无 Monitor 的 Harness 补齐会话内监听能力是补充。首版覆盖 GitHub、Linear、临时 Agent 回报，OMP 是首个专用适配器对象。
- 订阅者界面统一，订阅规则在 Pad 内统一以只读列表展示（应用范围、事件类型、红点或通知），复用会话订阅原有的规则列表逻辑；**Agent 设定**入口（仅 `harness`、`workspace`、`args`，展示名称沿用订阅者标题）只在 Agent 级订阅者显示，Session 级订阅者不显示。内部保留两类生命周期：持久订阅独立于单次 Session，其订阅规则（应用、字段条件、处理指令、启停）由人配置，每个新匹配事件默认按该订阅者的 Agent 设定启动一次新 Session；运行中 Session 的会话订阅在会话结束后失效，默认作为静默事件只计红点、不唤醒 Agent，通知为可选开启。修改 Agent 设定只更新该订阅者的执行参数，不改变已运行 Session 的启动事实，也不迁移事件状态。
- 事件采用渐进式披露：保存事件与生成概要本身不调用也不触发模型；只有会话订阅开启通知或匹配显式的持久订阅规则时才唤醒或启动 Agent，且通知与新 Session 初始输入都只携带模板生成的事件概要与事件标识（新 Session 另带处理指令），完整原始事件由 Agent 按需调用 `amg_open` 读取并标为已看。
- Agent 运行、会话内决策与业务操作归 Harness 与 Agent 负责。AMG 只在匹配持久订阅规则时启动全新 Session，不恢复已结束的旧 Session，不做通用调度器，也不引入自动重试或复杂并发策略；同一事件对同一持久订阅规则不重复触发，规则启停仅控制未来事件，启动失败或适配器不可用时保留事件与失败记录。
- Webhook 与 Agent 消息是内置应用；GitHub、Linear 等三方应用由插件定义解析规则、可订阅字段和通知模板。首版不做定时任务。
- 管理界面固定为**订阅、来源、接入引导**三页。所有订阅者共用同一套 Pad 查看应用桌面、事件详情与订阅规则，订阅规则以只读列表展示；仅 Agent 级订阅者的 Pad 另设“Agent 设定”（`harness`、`workspace`、`args`），Session 级订阅者不显示该入口。执行参数与订阅规则的配置管理细节待设计，本轮不新增编辑面板、触发记录面板或模拟按钮 UI；会话订阅、红点和通知保持只读，人查看 Pad 或事件详情不改变 Agent 的已看状态。
- 来源页展示内置应用、插件目录和已安装插件；插件安装与账户连接属于接入配置，不能借此修改运行会话的订阅或事件状态。首版不做记事本，也不建设插件市场。多沙盒会话经 Mac App 或 IM 集中向人提问（Ask User Question）纳入目标场景，其回答入口与双向回传契约待设计与验证，本轮原型尚未覆盖。
- MVP 里程碑为 M0 需求访谈、M1 核心 CLI/MCP 链路、M2 管理界面与 Mac App、M3 主流 Agent 适配、M4 整体插件体系设计与扩展验证；专业平台事件目录、订阅字段与规则模板用于帮助 Agent 更快编写可靠 monitor，提速与稳定性收益需实测。详见 [Roadmap](docs/Roadmap.md)。

## 维护约定

根目录 README 是项目维护入口，详细文档位于 `docs/`，全局 Taco 位于 `docs/Project_AMG.taco.html`，用于离线浏览、编辑和评论。更新内容时先改源文件，再刷新同一个 Taco，保留文档身份和已有评论。

确认项、候选方案和待验证假设分别标明状态。只有取得明确决策后，才将候选方案写成正式选型。接口和字段结构确定后，再增加唯一的 OpenAPI、消息 Schema 或 JSON Schema 定义，并在接口语义和数据模型中链接，避免并行维护两份契约。

## 内容依据

原项目提案的产品场景、接入要求、职责边界和立项依据已分别并入产品定义、架构、接口、数据模型与 Roadmap，旧提案不再单独维护。前期 `产品定义与市场验证.md` 是历史研究依据，原有资料保留在 `workspace/projects/agent-message-gateway`。通用 Webhook、统一订阅 Pad、Agent 设定（`harness` / `workspace` / `args`，仅 Agent 级订阅者显示）与持久订阅触发新 Session 的决定已纳入当前文档；订阅规则本轮在 Pad 内只读展示，配置管理细节待设计。当前方案明确区分“按持久订阅与 Agent 设定为新事件创建新 Session”与“已结束的旧 Session”：持久订阅规则匹配新事件时启动全新 Session，会话订阅的通知只在原会话仍存在时注入或返回，不恢复已结束的旧 Session，也不引入通用调度或自动重投框架。
