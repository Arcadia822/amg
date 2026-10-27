# AMG 整体 UI 设计规范与用户评审材料 (UI Review)

**状态：设计已获用户批准，生产实现已实测；2026-10-14 用户授权统一订阅协议（Agent 发起的 `in-session` / `new-session` 两种模式）。** 管理界面为**人只读**视角：人通过统一 Pad 查看订阅者桌面、应用红点、通知中心与事件详情，查看本身绝不改变 Agent 的已看状态；**只有 Agent 级订阅者的 Pad 显示「Agent 设定」，且字段收敛为执行目标 `runtime` 与 `harness` / `workspace` / `args`**；**订阅不由界面维护：订阅由 Agent 用 `amg_subscribe` 创建，持久配置通过 JSON 配置文件（`agents[]` / `subscriptions[]` / `plugins[]`）与 CLI（`amg subscription put/delete`）维护，界面只读展示**。统一订阅协议迁移后的界面证据待集成补齐。

本文档是 Project AMG 管理界面的 UI 设计规范与实测记录。遵循 `.amg/standing-orders.md` 第 7 条“整体 UI 必须先交用户评审调整并明确通过，才能实施生产 UI”以及 `skill://ui` 规范，忠实沿用已有原型（`docs/prototype/app.html`）验证的三页结构与统一 Pad 架构，不重设计品牌风格，彻底剔除工具弹出说明、模拟按钮与规则编辑表单，无独立事件流页，整理全体状态、空态、失败态、Agent 设定、来源 App 与无 App 行为插件、账户与只读规则展示设计。

---

## 1. 评审背景与核心架构原则

### 1.1 管理界面三页结构
AMG 管理界面（涵盖 Mac 桌面 App 与服务端单节点 Web 端）严格收敛为三大主页面，禁止引入任何第四个主导航入口或独立的事件流页：
1. **订阅（Subscriptions）**：左侧统一呈现所有订阅者列表，右侧通过统一 Pad 查看订阅者桌面、应用红点、通知中心与事件详情。
  2. **来源（Sources）**：分组展示内置应用、插件目录与已安装三方应用，查看数据解析规则、字段目录、通知模板与接入状态；订阅不在此配置，界面仅只读展示其依据（订阅由 Agent 工具创建，持久配置经 JSON 文件与 CLI）。
3. **接入引导（Connect）**：面向开发者提供 Agent 设定、渐进披露路径、Harness 插件/MCP 配置与 Agent 工具词典。

### 1.2 核心不变量与交互红线
- **界面只读观察绝不标记已看**：人类在 Pad 桌面浏览应用、下拉通知中心或打开事件详情，均为纯只读观察行为。后端绝不将事件状态置为 `seen=true`，绝不清除未看红点。**只有 Agent 实例在会话内的显式读取操作（调用 `amg_open` 打开详情，或调用 `amg_clear` 且 `target=badges` 清除红点）才会把事件标记为已看并递减红点**。
- **Pad 内订阅保持严格只读**：Pad 内的“订阅规则”面向所有订阅者默认以只读列表展示，不混杂随意的内嵌编辑表单，保持观察视图的整洁与可信。订阅的创建走 Agent 工具，持久配置收敛在 JSON 配置文件与 CLI；界面任何页面都不提供创建、编辑、删除或启停控件。
- **Agent 设定严格收敛**：仅在 Agent 级订阅者的 Pad 显示“Agent 设定”入口，Session 级订阅者绝对不显示；字段严格限定为执行目标 `runtime` 与 `harness`、`workspace`、`args` 四项，展示名称直接沿用订阅者标题，不设立独立名称或就绪状态控件。
- **剔除所有演示伪态**：禁止重新加入 Agent 工具注释悬浮框/弹出说明、Pad 底部或顶部的模拟触发按钮、额外规则编辑表单或独立事件流视图。

```mermaid
graph LR
    subgraph Client["管理界面 (Mac App / Web)"]
        Nav["主导航 Rail (68px)"] --> PageSub["订阅页 (统一 Pad)"]
        Nav --> PageSrc["来源页 (应用/插件/只读订阅依据)"]
        Nav --> PageConn["接入引导 (Harness/MCP)"]
    end

    subgraph Core["AMG Core & Broker"]
        State["会话与订阅状态"]
        Storage["Broker 有限期存储 (30天)"]
    end

    subgraph Runtime["Runtime 插件 (Core 之外)"]
        Exec["会话创建与托管"]
    end

    subgraph Agent["Agent 运行环境"]
        Tool["Agent 工具 (amg_open / amg_apps)"]
    end

    PageSub -.->|"只读观察 (绝不标已看)"| State
    PageSrc -.->|"账户连接 / 订阅只读展示"| State
    Agent -->|"唯有 Agent 显式读取 (amg_open / amg_clear target=badges) 标为已看"| State
    Core -->|"交付 runtime.create_session 创建请求"| Exec
    Exec -->|"回传创建结果 (created / rejected / unknown)"| Core
```

---

## 2. 界面设计语言与视觉规范 (Design Tokens)

AMG 界面采用温暖、克制的工程生产力风格（Warm Utility Canvas），完全沿用 `docs/prototype/app.html` 已有原型的样式系统，基于 OKLCH 色彩空间构建。

### 2.1 色彩与表面层次 (Tokens)

| Token 类别 | 变量名 | OKLCH 数值 | 设计语义与用途 |
| :--- | :--- | :--- | :--- |
| **画布背景** | `--canvas` | `oklch(0.955 0.007 70)` | 视窗外围或宿主环境底色 |
| **主视窗** | `--window` | `oklch(0.985 0.004 70)` | 管理界面主窗口底色 |
| **导航导轨** | `--rail` | `oklch(0.925 0.009 70)` | 最左侧 68px 紧凑导航底色 |
| **列表侧栏** | `--list` | `oklch(0.965 0.006 70)` | 300px 订阅者/来源列表底色，内阴影描边 |
| **卡片表面** | `--surface` | `oklch(0.998 0.002 70)` | 通知卡片、弹层表单、高亮选中背景 |
| **文本墨水 1** | `--ink` | `oklch(0.25 0.012 60)` | 一级标题、主要操作、高亮文本 |
| **文本墨水 2** | `--ink-2` | `oklch(0.42 0.012 60)` | 正文、事件摘要、标签内容 |
| **弱化辅助** | `--muted` | `oklch(0.56 0.012 60)` | 次级说明、时间戳、占位符 |
| **分割线** | `--line` | `oklch(0.895 0.008 70)` | 结构边框、列表项分割线 |
| **红点 (Dot)** | `--dot` | `oklch(0.62 0.205 33)` | 未看事件角标、失败警示状态 |
| **就绪 (Ok)** | `--ok` | `oklch(0.58 0.12 150)` | 活跃运行中、成功关联状态 |
| **空闲 (Idle)** | `--idle` | `oklch(0.7 0.11 75)` | 运行中但无任务、等待输入 |
| **下线 (Off)** | `--grey` | `oklch(0.75 0.01 60)` | 会话已结束、断开连接 |
| **Pad 壳体** | `--pad-shell` | `oklch(0.27 0.01 60)` | 拟物化 Pad 深色外壳 (R=30px) |
| **Pad 屏幕** | `--wall` | `oklch(0.905 0.024 75)` | Pad 屏幕壁纸底色 (R=20px) |

### 2.2 统一卡片与信息节奏 (The Rhythm Rule)
在 Pad 通知中心（`ncard`）与应用内事件列表（`erow`）中，**严格共用同一种三段式网格结构**：
- **左侧**：34px 应用图标（三方应用或内置应用 SVG/PNG）。
- **中间**：`minmax(0, 1fr)` 弹性文本区。第一行加粗展示标题（不超过 40 字符，超长省略），并附带状态标签（如“启动失败”、“已启动新会话”）；第二行展示正文摘要（不超过 120 字符，超长省略）。
- **右侧**：等宽时间戳（12px Tabular Nums），如 `12:46`。

```svg
<svg viewBox="0 0 760 90" width="100%" height="90" xmlns="http://www.w3.org/2000/svg">
  <!-- Card Background -->
  <rect x="5" y="10" width="750" height="70" rx="14" fill="var(--surface, #ffffff)" stroke="var(--border, #e5e5e5)" stroke-width="1"/>
  <!-- App Icon (34x34) -->
  <rect x="25" y="28" width="34" height="34" rx="9" fill="var(--accent, #2b3137)"/>
  <text x="42" y="50" font-size="14" font-family="-apple-system, sans-serif" font-weight="bold" fill="#ffffff" text-anchor="middle">GH</text>
  <!-- Content Block -->
  <text x="75" y="42" font-size="13.5" font-family="-apple-system, sans-serif" font-weight="600" fill="var(--fg, #111111)">PR #19 热修分支 CI 失败</text>
  <rect x="250" y="28" width="60" height="18" rx="9" fill="var(--error, #e5484d)" opacity="0.15"/>
  <text x="280" y="41" font-size="11" font-family="-apple-system, sans-serif" font-weight="500" fill="var(--error, #e5484d)" text-anchor="middle">启动失败</text>
  <text x="75" y="62" font-size="12.5" font-family="-apple-system, sans-serif" fill="var(--muted, #666666)">f41d8c2 · test_cursor_wal_recovery panic · 远端沙盒未连接</text>
  <!-- Timestamp -->
  <text x="725" y="50" font-size="12" font-family="ui-monospace, monospace" fill="var(--muted, #666666)" text-anchor="end">12:46</text>
</svg>
```

---

## 3. 三页信息架构与交互全景

```svg
<svg viewBox="0 0 1000 600" width="100%" height="600" xmlns="http://www.w3.org/2000/svg">
  <!-- Window Outline -->
  <rect x="0" y="0" width="1000" height="600" rx="12" fill="var(--surface, #fcfcfc)" stroke="var(--border, #e2e2e2)" stroke-width="1"/>
  
  <!-- Navigation Rail (68px) -->
  <rect x="0" y="0" width="68" height="600" fill="var(--canvas, #f3f3f3)"/>
  <circle cx="20" cy="24" r="5" fill="#ff5f56"/>
  <circle cx="34" cy="24" r="5" fill="#ffbd2e"/>
  <circle cx="48" cy="24" r="5" fill="#27c93f"/>
  
  <!-- Rail Nav Buttons -->
  <rect x="10" y="60" width="48" height="48" rx="10" fill="var(--surface, #ffffff)" stroke="var(--border, #dddddd)" stroke-width="1"/>
  <text x="34" y="88" font-size="12" font-weight="bold" fill="var(--fg, #222)" text-anchor="middle">订阅</text>
  <circle cx="50" cy="68" r="7" fill="var(--error, #e5484d)"/>
  <text x="50" y="72" font-size="9" fill="#fff" font-weight="bold" text-anchor="middle">4</text>
  
  <rect x="10" y="116" width="48" height="48" rx="10" fill="transparent"/>
  <text x="34" y="144" font-size="12" fill="var(--muted, #666)" text-anchor="middle">来源</text>
  
  <rect x="10" y="172" width="48" height="48" rx="10" fill="transparent"/>
  <text x="34" y="200" font-size="12" fill="var(--muted, #666)" text-anchor="middle">引导</text>

  <!-- Left Column: Subscribers List (300px) -->
  <rect x="68" y="0" width="300" height="600" fill="var(--canvas, #f8f8f8)" stroke="var(--border, #e5e5e5)" stroke-width="1"/>
  <text x="88" y="36" font-size="13" font-weight="bold" fill="var(--fg, #111)">订阅 <tspan fill="var(--muted, #888)" font-weight="normal">11</tspan></text>
  
  <!-- Subscriber Item (Active) -->
  <rect x="76" y="56" width="284" height="64" rx="10" fill="var(--surface, #ffffff)" stroke="var(--border, #d8d8d8)" stroke-width="1"/>
  <rect x="88" y="68" width="38" height="38" rx="10" fill="#e0e7ff"/>
  <text x="107" y="92" font-size="11" font-weight="bold" fill="#3730a3" text-anchor="middle">WB</text>
  <circle cx="122" cy="70" r="7" fill="var(--error, #e5484d)"/>
  <text x="122" y="74" font-size="9" fill="#fff" font-weight="bold" text-anchor="middle">3</text>
  <text x="136" y="80" font-size="13" font-weight="bold" fill="var(--fg, #111)">WorkBuddy · 客户跟进</text>
  <text x="136" y="98" font-size="11.5" fill="var(--muted, #666)">款已到账，客户追问交付日期</text>
  
  <!-- Subscriber Item 2 -->
  <rect x="76" y="126" width="284" height="64" rx="10" fill="transparent"/>
  <rect x="88" y="138" width="38" height="38" rx="10" fill="#fef3c7"/>
  <text x="107" y="162" font-size="11" font-weight="bold" fill="#92400e" text-anchor="middle">OMP</text>
  <text x="136" y="150" font-size="13" font-weight="bold" fill="var(--fg, #111)">OMP · PR #12 巡检</text>
  <text x="136" y="168" font-size="11.5" fill="var(--muted, #666)">amg · PR #12 CI 通过</text>

  <!-- Right Area: Unified Pad (632px) -->
  <rect x="368" y="0" width="632" height="600" fill="var(--surface, #fcfcfc)"/>
  
  <!-- Pad Bezel Outer (30px radius) -->
  <rect x="400" y="25" width="568" height="550" rx="30" fill="#2d3139" stroke="#1f2227" stroke-width="2"/>
  
  <!-- Pad Screen (20px radius) -->
  <rect x="412" y="37" width="544" height="526" rx="20" fill="#e9edf2"/>
  
  <!-- Pad Status Bar -->
  <rect x="412" y="37" width="544" height="34" fill="transparent"/>
  <text x="432" y="58" font-size="12" font-family="ui-monospace, monospace" fill="#444">12:46</text>
  <rect x="590" y="44" width="70" height="20" rx="10" fill="rgba(255,255,255,0.6)"/>
  <text x="625" y="58" font-size="11" fill="#333" text-anchor="middle">3 条通知</text>
  <rect x="800" y="44" width="76" height="20" rx="10" fill="rgba(255,255,255,0.6)"/>
  <text x="838" y="58" font-size="11" fill="#333" text-anchor="middle">Agent 设定</text>
  <rect x="882" y="44" width="62" height="20" rx="10" fill="rgba(255,255,255,0.6)"/>
  <text x="913" y="58" font-size="11" fill="#333" text-anchor="middle">订阅规则</text>
  
  <!-- Pad Home Desk: App Grid Icons -->
  <rect x="445" y="95" width="64" height="64" rx="16" fill="#2563eb"/>
  <circle cx="505" cy="97" r="10" fill="var(--error, #e5484d)"/>
  <text x="505" y="101" font-size="11" font-weight="bold" fill="#fff" text-anchor="middle">1</text>
  <text x="477" y="175" font-size="12" fill="#222" text-anchor="middle">企业微信</text>
  
  <rect x="545" y="95" width="64" height="64" rx="16" fill="#000000"/>
  <text x="577" y="175" font-size="12" fill="#222" text-anchor="middle">Twitter</text>
  
  <rect x="645" y="95" width="64" height="64" rx="16" fill="#10b981"/>
  <circle cx="705" cy="97" r="10" fill="var(--error, #e5484d)"/>
  <text x="705" y="101" font-size="11" font-weight="bold" fill="#fff" text-anchor="middle">1</text>
  <text x="677" y="175" font-size="12" fill="#222" text-anchor="middle">WhatsApp</text>

  <rect x="745" y="95" width="64" height="64" rx="16" fill="#6366f1"/>
  <circle cx="805" cy="97" r="10" fill="var(--error, #e5484d)"/>
  <text x="805" y="101" font-size="11" font-weight="bold" fill="#fff" text-anchor="middle">1</text>
  <text x="777" y="175" font-size="12" fill="#222" text-anchor="middle">Stripe</text>
  
  <rect x="845" y="95" width="64" height="64" rx="16" fill="#475569"/>
  <text x="877" y="175" font-size="12" fill="#222" text-anchor="middle">Agent 消息</text>
  
  <!-- Pull Down Notification Center Hint -->
  <rect x="430" y="220" width="508" height="70" rx="14" fill="#ffffff" stroke="#ddd" stroke-width="1"/>
  <rect x="445" y="238" width="34" height="34" rx="9" fill="#10b981"/>
  <text x="490" y="252" font-size="13" font-weight="bold" fill="#111">客户发来报价反馈</text>
  <text x="490" y="272" font-size="12" fill="#666">Maya：报价已收到，想确认周五前能否交付。</text>
  <text x="915" y="260" font-size="11" font-family="ui-monospace" fill="#888" text-anchor="end">12:44</text>
</svg>
```

### 3.1 页面 1：订阅（Subscriptions）与统一 Pad 体系

#### A. 左侧统一订阅者列表（300px）
- **订阅者分类与平等对待**：无论是运行中 Session 级订阅者，还是持有 `new-session` 订阅的 Agent 级订阅者，左侧列表完全共用统一的布局卡片，不设标签页分栏或歧视性列表。
- **卡片构成**：
  - 头像（38px）：右上角悬浮红点未看数角标（未看事件总和）。
  - 标题行：执行载体 Harness 名称 + 标题名称（如 `WorkBuddy · 跟进客户报价`；若为事件触发拉起，带 `<span class="tag ok">事件启动</span>` 标记）。
  - 副标题：最新一条事件的标题/正文，或者工作区工程名。
  - 状态指示点：`ok`（活跃）、`idle`（等待/空闲）、`off`（已结束）。若已被人手动停用，文本降级为浅灰色（`.quiet`）。
- **排序规则**：严格按照该订阅者最新一条事件的到达时间降序排列；没有事件的按创建时间排后。

#### B. 右侧统一 Pad 桌面系统
- **状态栏（Status Bar, Sbar）**：
  - 左侧：当前时间（12px mono）。
  - 中间：通知下拉按钮（如 `3 条通知` 或 `没有通知`）。用户可在状态栏向下滑动，或直接点击按钮拉出通知中心。
  - 右侧入口按钮：
    - **Agent 设定**：**仅当选中的是 Agent 级订阅者时出现**；点击呼出右侧设定抽屉。
    - **订阅规则**：所有订阅者均显示；点击呼出规则只读列表抽屉。
- **Pad 桌面视图（Pad Home Desk）**：
  - 自动聚合该订阅者“实际订阅到事件”或“配置了规则”的应用，以 64px 高清大图标网格平铺展示。
  - 每个应用右上角标注该应用在当前会话中的未看事件数角标（`-7px` 偏移）。点击图标进入该应用事件列表。
- **应用事件列表视图（Pad App Event View）**：
  - 顶部导航栏：返回桌面图标按钮、右侧应用图标（点击可直达来源页对应插件详情）。
  - 列表区：按时间倒序排列的事件行（`erow`）。未看事件带有清晰未看标记。
  - 触发标记：若事件触发了持久订阅并启动新会话，行内标注 `<span class="tag ok">已启动新会话</span>`；若启动失败，标注 `<span class="tag dot">启动失败</span>`。
- **事件详情视图（Pad Event Detail View）**：
  - 返回上一级按钮、应用标题、事件主标题与正文。
  - 元数据行：展示应用、范围、发生时间，以及**当前观察状态（如 `Agent 未看 · 通知 · 未唤醒`）**。
  - 结构化键值对（`fields`）：仓库、PR、提交、结论、触发方式等解析字段。
  - **触发记录与关联会话区块（Triggers）**：展示命中的规则条件、当时的 Agent 设定快照、新启动会话标识、或者启动失败的具体报错信息（如沙盒未连接）。若已启动会话，提供“进入新会话”按钮。**严格不设人工重试拉起按钮，纯自动化记录事实**。
  - 原始载荷（Raw Payload）：代码块展示完整原始 JSON，支持滚动查阅。
- **下拉通知中心（Pull-down Notification Center, NC）**：
  - 从 Pad 顶部向下拉出，具备流畅的过渡。收录当前所有开启了通知、未看且未被替换的有效通知卡片。
  - 点击任何卡片直接跳转到该事件的详情视图；点击外部遮罩平滑收起。
- **实时通知横幅（Banner）**：
  - 开启通知的事件实时到达时，从 Pad 屏幕顶部滑入，停留 4.2 秒后自动淡出。点击横幅可直接打开事件详情。

---

### 3.2 页面 2：来源（Sources）与应用管理

来源页用于管理所有向 AMG 发送事件的实体，列表与订阅页保持一致的左右分栏比例。**订阅不在来源页配置**：此处只提供只读的接入与字段依据，供人核对 Agent 创建或配置文件写入的订阅。

```svg
<svg viewBox="0 0 1000 480" width="100%" height="480" xmlns="http://www.w3.org/2000/svg">
  <rect x="0" y="0" width="1000" height="480" rx="12" fill="var(--surface, #fcfcfc)" stroke="var(--border, #e2e2e2)" stroke-width="1"/>
  <!-- Left Column: Sources List (300px) -->
  <rect x="68" y="0" width="300" height="480" fill="var(--canvas, #f8f8f8)" stroke="var(--border, #e5e5e5)" stroke-width="1"/>
  <text x="88" y="36" font-size="13" font-weight="bold" fill="var(--fg, #111)">来源</text>
  
  <text x="88" y="66" font-size="11.5" fill="var(--muted, #888)">内置</text>
  <rect x="76" y="76" width="284" height="44" rx="8" fill="transparent"/>
  <text x="130" y="103" font-size="13" font-weight="600" fill="var(--fg, #222)">Agent 消息</text>
  <rect x="76" y="122" width="284" height="44" rx="8" fill="transparent"/>
  <text x="130" y="149" font-size="13" font-weight="600" fill="var(--fg, #222)">通用 Webhook</text>

  <rect x="76" y="170" width="284" height="44" rx="8" fill="transparent"/>
  <text x="130" y="197" font-size="13" font-weight="600" fill="var(--fg, #222)">插件目录 <tspan fill="var(--muted, #888)" font-weight="normal">(4 可安装)</tspan></text>

  <text x="88" y="235" font-size="11.5" fill="var(--muted, #888)">三方应用</text>
  <rect x="76" y="245" width="284" height="44" rx="8" fill="var(--surface, #ffffff)" stroke="var(--border, #d8d8d8)" stroke-width="1"/>
  <text x="130" y="272" font-size="13" font-weight="bold" fill="var(--fg, #111)">GitHub</text>
  <text x="290" y="272" font-size="11" fill="var(--muted, #888)">账户已连接</text>

  <!-- Right Column: Source Detail Panel (632px) -->
  <rect x="368" y="0" width="632" height="480" fill="var(--surface, #ffffff)"/>
  <text x="400" y="44" font-size="18" font-weight="bold" fill="var(--fg, #111)">GitHub</text>
  <text x="400" y="68" font-size="13" fill="var(--muted, #666)">账户连接与 Webhook 识别 · Arcadia822/amg 等 3 个仓库</text>
  
  <!-- Connection Info -->
  <rect x="400" y="85" width="580" height="56" rx="8" fill="var(--canvas, #f9f9f9)"/>
  <text x="415" y="108" font-size="12" font-weight="bold" fill="var(--fg, #444)">账户连接</text>
  <text x="500" y="108" font-size="12" fill="var(--fg, #222)">Arcadia822 (已授权 · 范围: amg, taco, dsh-message-gateway)</text>
  <text x="415" y="128" font-size="12" font-weight="bold" fill="var(--fg, #444)">Webhook</text>
  <text x="500" y="128" font-size="12" fill="var(--muted, #666)">同时自动识别通过公网 Webhook 入口投递的 GitHub 事件</text>

  <!-- Notification Template Table -->
  <text x="400" y="165" font-size="13" font-weight="bold" fill="var(--fg, #222)">通知模板 (确定性模板非模型摘要)</text>
  <rect x="400" y="175" width="580" height="90" rx="8" fill="var(--canvas, #f9f9f9)"/>
  <text x="415" y="196" font-size="12" font-weight="bold" fill="var(--muted, #666)">事件类型</text>
  <text x="515" y="196" font-size="12" font-weight="bold" fill="var(--muted, #666)">标题模板</text>
  <text x="680" y="196" font-size="12" font-weight="bold" fill="var(--muted, #666)">正文模板</text>
  <text x="860" y="196" font-size="12" font-weight="bold" fill="var(--muted, #666)">合并键</text>
  <line x1="400" y1="205" x2="980" y2="205" stroke="var(--border, #e5e5e5)"/>
  <text x="415" y="226" font-size="12" fill="var(--fg, #111)">CI 结果</text>
  <text x="515" y="226" font-size="12" fill="var(--fg, #111)">PR #{pr} CI {结论}</text>
  <text x="680" y="226" font-size="12" fill="var(--fg, #111)">{sha} · {job} · {耗时}</text>
  <text x="860" y="226" font-size="11" font-family="ui-monospace" fill="var(--muted, #666)">pr:{pr}:ci</text>

  <!-- Persistent Rules Configuration in Sources View -->
  <text x="400" y="295" font-size="13" font-weight="bold" fill="var(--fg, #222)">订阅只读一览 (来源页仅展示依据，不提供配置)</text>
  <rect x="400" y="305" width="580" height="74" rx="8" fill="#f8fafc" stroke="#e2e8f0"/>
  <text x="415" y="328" font-size="12" font-weight="600" fill="var(--fg, #111)">订阅: Arcadia822/amg · main/release CI 失败</text>
  <text x="750" y="328" font-size="11" fill="var(--ok, #10b981)">[已启用]</text>
  <text x="415" y="348" font-size="11.5" fill="var(--muted, #666)">目标 Agent: OMP · amg 巡检 | 触发时启动新 Session</text>
  <text x="415" y="366" font-size="11" font-family="ui-monospace" fill="var(--muted, #888)">指令: 先调用 amg_open 读取完整 CI 失败日志与提交信息，提交修复草案。</text>

  <!-- Subscribers list (Read-only) -->
  <text x="400" y="405" font-size="13" font-weight="bold" fill="var(--fg, #222)">当前 in-session 订阅列表 (只读展示 · 3)</text>
  <rect x="400" y="415" width="580" height="50" rx="8" fill="var(--canvas, #f9f9f9)"/>
  <text x="420" y="445" font-size="12" fill="var(--fg, #111)">• OMP · PR #12 巡检 (amg · PR #12 · 通知)</text>
  <text x="700" y="445" font-size="12" fill="var(--fg, #111)">• OMP · PR #19 热修 (Arcadia822/amg · 通知)</text>
</svg>
```

- **分组列表**：
  1. **内置应用**：`Inbox`（默认地址与命名收件箱）、`未识别请求`（`POST /webhook` 入站暂存，只读排障；FAC-23 后不再有 `Agent 消息` 与 `通用 Webhook` 活体应用），以及存在归档事件时出现的 `历史归档`（已退役 App 的只读历史）。
  2. **插件目录**：展示可安装的生态插件（如 Sentry, GitLab, Jira, Buildkite）。
  3. **三方应用**：已安装并启用的插件（如 GitHub, Linear, Vercel, 企业微信, Twitter, WhatsApp, Stripe）。
  4. **Runtime 目录**：只读展示插件声明的已注册执行目标（名称、ID、在线状态与最后成功心跳），它是「Agent 设定」Runtime 选项的来源；该列表读取后台探测维护的缓存快照，不在每次页面查询时发起 `runtime.status` 调用，也不进入每秒 SSE 重取路径。
- **详情面板内容规范**：
  - **接入与账户连接信息**：连接状态、授权用户、作用域，或 Webhook 识别规则。
  - **解析规则**：请求头特征（如 `x-github-event`）、事件类型组合机制、去重键（Delivery ID 等）。
  - **可订阅字段标签**：以标签（Tag）展示可供 `eq` / `in` 精确匹配的嵌套字段。
  - **通知模板表**：显式展示各事件类型的确定性标题模板、正文模板与合并键（Merge Key）。超长内容由 AMG 自动按 40/120 字符截断，**绝对不调用大模型生成摘要**。
  - **订阅只读一览**：只读展示该应用下的订阅（应用范围、字段条件、通知或静默、启停），不提供创建、编辑、删除或启停控件；创建与修改由 Agent 工具或配置文件/CLI 完成。
  - **当前订阅者只读列表**：展示哪些会话正在临时监听该应用，保持只读，不提供反向修改入口。
  - **通用 Webhook 专属：最近请求日志表**：展示最近通过公网送达的未识别请求（时间、Content-Type、大小、归属判定），识别成功的标出“归入对应应用”，未识别的保留在 Webhook 应用中。

---

### 3.3 页面 3：接入引导（Connect / Onboarding）

接入引导页是连接人机协作的协议蓝图，采用四步阶梯卡片设计：
  1. **查看订阅与 Agent 设定**：解释 Agent 级订阅如何通过 `new-session` 订阅拉起新会话，新会话如何接收初始输入（概要 + 事件 ID + 处理指令）。
2. **事件渐进式披露路径**：图解 `amg_apps`（未看计数）→ `amg_app`（模板概要列表）→ `amg_open`（按需字段与分页详情）的三层递进机制。
3. **选择接入方式与会话临时订阅**：
   - 方式 A：Harness 实例加载 OMP 扩展（`AMG_URL=http://127.0.0.1:17890 omp --extension /ABS/amg/extensions/omp/index.ts`），支持自动登记与会话内消息注入。
   - 方式 B：单个会话 MCP 接入（标准 JSON 配置），Agent 主动调用工具。
   - 订阅说明：通过 `amg_subscribe`（`mode: in-session`）创建，随会话结束失效，默认静默红点，`enable-notify: true` 开启通知。
4. **无插件时等待通知与跨会话通讯**：无 Monitor 能力的 Harness 可通过 `amg tool amg_wait --session <ID> --json '{"timeout_ms":300000}'` 阻塞等待（`timeout_ms` 取值 1–300000，默认 30000），通过 `amg tool amg_send --session <ID> --json '{"format":"amg.message.v1","target":"<目标会话ID>","content":"…"}'` 进行会话间消息互通。
5. **底层 Agent 工具字典**：收录标准工具（`amg_apps`, `amg_runtimes`, `amg_app`, `amg_open`, `amg_notifications`, `amg_clear`, `amg_wait`, `amg_subscribe`, `amg_subscriptions`, `amg_unsubscribe`, `amg_send`）的功能与参数契约，并标注规则发现用 `amg_catalog` / `amg_validate`。

---

## 4. Agent 设定规格 (Agent Settings Specification)

Agent 设定是 AMG 创建 `new-session` 订阅时的默认执行参数来源（执行目标 `runtime` 与 `harness` / `workspace` / `args`），必须严格受到界面控制。

### 4.1 核心字段与界面形态
- **访问控制**：**仅在 Agent 级订阅者的 Pad 状态栏显示“Agent 设定”入口**。Session 级订阅者绝对不展示此按钮，从根源上杜绝权限混淆。
- **严格四字段约束**：
  1. `runtime`：下拉单选框。枚举**已注册的执行目标**（`GET /api/v1/runtimes` / `amg_runtimes`），并保留该订阅者已存但当前未注册的 Runtime 值；未选择表示保留当前值，绝不静默改派其他执行目标。
  2. `harness`：文本输入框。可选范围由所选 Runtime 声明的 Harness 决定（声明为空表示该 Runtime 接受调用方指定的任意 Harness），界面**不维护编译期的“支持启动”枚举列表**。
  3. `workspace`：单行文本输入框（带等宽字体渲染）。填入目标工程的本地绝对路径或沙盒挂载路径，如 `/Users/arcadia/Documents/amg`。
  4. `args`：多行文本区域（Textarea，等宽字体）。填入启动命令行参数，支持换行，例如：
     ```text
     --model claude-sonnet-4-6
     --worktree isolated
     --timeout 30m
     ```
- **展示名称继承性**：Agent 设定的展示名称完全沿用该订阅者的标题（Title），**不提供独立的“Agent 名称”输入框，不提供多余的“就绪/禁用状态”开关**。

```svg
<svg viewBox="0 0 440 326" width="440" height="326" xmlns="http://www.w3.org/2000/svg">
  <!-- Sheet Panel Outline -->
  <rect x="0" y="0" width="440" height="326" rx="14" fill="var(--surface, #ffffff)" stroke="var(--border, #d0d0d0)" stroke-width="1"/>
  <!-- Header -->
  <text x="24" y="32" font-size="14" font-weight="bold" fill="var(--fg, #111)">Agent 设定</text>
  <text x="105" y="32" font-size="12" fill="var(--muted, #666)">· AMG 主仓 CI 与阻塞巡检</text>
  <line x1="0" y1="46" x2="440" y2="46" stroke="var(--border, #e5e5e5)"/>

  <!-- Row 1: Runtime（已注册执行目标；未选择即保留当前值） -->
  <text x="24" y="78" font-size="12" font-weight="bold" fill="var(--fg, #333)">Runtime</text>
  <rect x="100" y="60" width="316" height="30" rx="6" fill="#f8fafc" stroke="#cbd5e1"/>
  <text x="112" y="80" font-size="12" fill="var(--fg, #111)">Local Herdr (local)</text>

  <!-- Row 2: Harness -->
  <text x="24" y="124" font-size="12" font-weight="bold" fill="var(--fg, #333)">Harness</text>
  <rect x="100" y="106" width="316" height="30" rx="6" fill="#f8fafc" stroke="#cbd5e1"/>
  <text x="112" y="126" font-size="12" fill="var(--fg, #111)">OMP</text>

  <!-- Row 3: Workspace -->
  <text x="24" y="170" font-size="12" font-weight="bold" fill="var(--fg, #333)">Workspace</text>
  <rect x="100" y="152" width="316" height="30" rx="6" fill="#f8fafc" stroke="#cbd5e1"/>
  <text x="112" y="172" font-size="11.5" font-family="ui-monospace" fill="var(--fg, #111)">/Users/arcadia/Documents/amg</text>

  <!-- Row 4: Args -->
  <text x="24" y="216" font-size="12" font-weight="bold" fill="var(--fg, #333)">Args</text>
  <rect x="100" y="198" width="316" height="64" rx="6" fill="#f8fafc" stroke="#cbd5e1"/>
  <text x="112" y="218" font-size="11.5" font-family="ui-monospace" fill="var(--fg, #111)">--model claude-sonnet-4-6</text>
  <text x="112" y="236" font-size="11.5" font-family="ui-monospace" fill="var(--fg, #111)">--worktree isolated</text>

  <!-- Action Bar -->
  <rect x="316" y="278" width="100" height="32" rx="6" fill="var(--ink, #1f2937)"/>
  <text x="366" y="298" font-size="12" font-weight="600" fill="#ffffff" text-anchor="middle">保存设定</text>
</svg>
```

### 4.2 变更时序与生命周期效应
- **仅影响未来启动**：修改并保存 Agent 设定后，只作为该订阅者之后创建 `new-session` 订阅的默认执行参数；已创建订阅的启动快照不随之改变。
- **不篡改历史事实**：绝不影响此前已经通过旧参数拉起的任何历史 Session 或正在运行的 Session。
- **不迁移事件状态**：已到达的事件及其未看/已看状态保持不变。
- **保存时保留 Runtime**：`runtime` 未重新选择时，保存沿用该订阅者已存的 Runtime（含已从注册表移除的 Runtime），不静默改派其他执行目标；`new-session` 订阅快照必须解析出 Runtime（快照显式指定，或回落到该 Agent 设定的 Runtime），普通 `in-session` 订阅与会话登记不要求 Runtime。

---

## 5. 来源 App 与无 App 行为插件设计

遵循 Roadmap M4 插件体系规范，AMG 插件分为两类，界面呈现机制严格区分：

| 插件类别 | 核心能力 | 来源页呈现形式 | Pad 桌面呈现形式 | 典型示例 |
| :--- | :--- | :--- | :--- | :--- |
| **来源 App 插件** | 引入事件源、定义数据解析、字段目录、通知模板与合并键 | 在三方应用列表以专属 App 展现；包含连接信息、模板与订阅情况 | **生成 Pad 桌面大图标**，角标展示未看计数 | GitHub, Linear, Stripe, 企业微信, Twitter |
| **无 App 行为插件** | 纯下游外部动作适配器（例如广播到指定 IM、触发系统声音、调用远端 Webhook） | 在来源页归入“行为扩展”独立卡片；配置目标参数与触发条件 | **绝不生成 Pad 桌面图标**，不破坏 Pad 作为事件桌面的纯粹性 | 飞书群机器人通知、系统原生通知中心广播、Webhook 转发器 |

### 5.1 行为插件的交互契约
- **触发点选择**：行为插件必须显式配置触发点：
  - `on_event`（订阅匹配事件时执行）。
  - `on_notification`（产生或替换通知时执行）。
- **执行回报与只读隔离**：行为插件执行后记录“已接受、成功、失败、目标不可达”等底层状态。**行为插件执行绝不等于 Agent 已看，绝不清除红点，绝不直接将事件从未看改为已看**。

---

## 6. 账户配置设计 (Account Configuration) — 设计，尚未实现

三方应用计划支持两条并行路径：“免密 Webhook 识别”与“OAuth / 账户连接”。**账户连接（OAuth）目前仅为设计，尚未实现**：当前生产 UI 不提供连接入口，也不伪造已连接状态；接口不可用时按实际错误呈现。

### 6.1 授权交互模式（设计）
- **本机模式 (Localhost)**：本地回调闭环换票的交互设计。
- **远端/服务器模式 (Remote Server)**：由用户把重定向后的完整 URL 填回以完成换票的交互设计。
- **账户边界**：账户连接只作用于该三方应用在 AMG 侧的数据拉取与凭据校验，不自动把外部 identity 绑定到运行中 Agent，断开连接不删除历史事件。

---

## 7. 订阅维护方式（用户已否决界面表单）

用户最终决定：**订阅不由管理界面维护**；订阅由 Agent 用 `amg_subscribe` 创建，持久配置统一通过**配置文件（`examples/amg.json`，`agents[]` / `subscriptions[]` / `plugins[]`）或 CLI（`amg subscription put <ID> --json <object>` / `amg subscription delete <ID>`）**维护。

- **Pad 内「订阅规则」保持 100% 纯只读**：只展示该订阅者已生效的应用范围/事件类型与红点、通知标记，不提供新建、编辑、删除或启停控件。
- **来源页不提供订阅配置入口**：只读展示应用接入信息、解析规则、声明字段（含 Enum）与通知模板，作为订阅依据。
- **匹配依据**：每 App 的 `App.Schema`（JSON Schema 2020-12）是其可订阅字段、类型与枚举的权威声明；`Fields` / `EventTypes` 为从 Schema 解析出的目录视图。匹配为严格 `eq` / `in` 精确类型匹配，字段缺失不匹配；`amg_subscribe` 以 `filters` 表达同一组条件。
- **启停语义**：停用或取消只控制未来事件是否触发，不删除历史、不改变已存事件、不终止已启动会话；命中停用订阅的事件仍入库并保留在应用列表中。
- 早期为讨论而准备的来源页规则配置表单方案及其走查图**已作废**，不进入生产。

---

## 8. 全体状态、空态与失败态矩阵

### 8.1 会话事件状态矩阵

| 状态 | 触发机制 | 界面视觉表现 | 对 Agent 产生的影响 |
| :--- | :--- | :--- | :--- |
| **未看 (Unseen)** | 事件到达匹配 `in-session` 订阅，或触发 `new-session` 订阅关联新会话 | 图标右上角红点、事件行红色圆点提示 | 计入应用红点总数，Agent 上下文未消费 |
| **已看 (Seen)** | Agent 在会话内调用 `amg_open` 读取详情 | 红点消失，事件行红点移除 | 从应用红点扣减，通知中心对应卡片移除 |
| **红点清除** | 会话调用 `amg_clear`（`target: badges`）清除红点 | 角标清零，事件行红点移除 | 该范围事件标为已看（`seen=true`），通知不受影响，原始事件保留 |
| **通知清除** | 会话调用 `amg_clear`（`target: notifications`）清除通知 | 通知中心卡片移除 | 红点与已看状态不受影响，原始事件保留 |
| **通知替换** | 同应用、同合并键的新事件到达并开启通知 | 旧卡片由新模板摘要替换 | 旧事件保留在应用列表中，红点不扣减 |
| **会话断开** | 进程或网络临时断线 | `connected=false` 仅表示连接观察；状态**不变为** `idle`，也不变为 `ended` | 订阅不失效；重连沿用同一会话 ID，可继续读取 |
| **会话结束** | 会话进程彻底退出或 Harness 声明结束 | 状态灯置灰 `off`，文字变淡 | 该会话的 `in-session` 订阅立即失效，**`new-session` 订阅绝不失效** |

### 8.2 全体空态设计 (Empty States)

| 界面区域 | 触发条件 | 视觉文案与设计表现 |
| :--- | :--- | :--- |
| **左侧订阅者列表** | 首次启动无任何会话连接与持久配置 | 居中展示灰色图标，文案：“暂无订阅者”，下方提示“请在接入引导页查看连接方式”。 |
| **Pad 桌面应用网格** | 订阅者尚未收到任何应用事件且无规则 | 桌面展示欢迎网格，提示“等待事件接入以生成应用图标”。 |
| **下拉通知中心** | 当前无任何开启通知的未看事件 | 居中展示文案：“没有通知”，下方辅以“从状态栏往上推收起”。 |
| **应用事件列表** | 该应用下无历史事件 | 虚线边框占位卡片，文案：“没有事件”。 |
| **Pad 订阅规则抽屉** | 该订阅者暂无订阅 | 居中展示文案：“暂无订阅”。 |
| **来源页插件目录** | 全部插件已安装 | 文案：“所有可用插件均已安装”。 |
| **Webhook 最近请求** | 尚未收到公网 Webhook 请求 | 列表占位文案：“暂无外部 Webhook 请求记录”。 |

### 8.3 全体失败态与异常处理 (Failure States)

| 失败/异常场景 | 触发根因 | 界面视觉与状态表现 | 容错与恢复机制 (无人工重试按钮) |
| :--- | :--- | :--- | :--- |
| **Harness 启动失败** | 沙盒未连接 (ECONNREFUSED)、路径不存在、执行超时 | 事件行打上 `<span class="tag dot">启动失败</span>`；事件详情 Triggers 区块红色高亮展示具体报错（如 `Codex 远端沙盒未连接`） | **原始事件完整保留不丢失**；触发记录留存；绝不伪报成功；绝不静默自动无限重试；**不设人工重试按钮，维持纯自动化记录与排障**。 |
| **重送幂等去重** | 同一事件通过 Webhook 或账户连接重复到达 | 触发记录打上 `<span class="tag dot">重送去重 ×N</span>`，提示“第 N 次投递已幂等忽略” | 保证同一事件对同一订阅只拉起一次新会话，避免会话风暴。 |
| **订阅停用未触发** | 事件到达但命中处于停用状态的订阅 | 事件正常入库并在应用列表可见，详情显示 `<span class="tag">已停用未触发</span>` | 启停仅控制未来事件触发，不改变事件数据持久化。 |
| **Webhook 无法识别** | 外部载荷格式未知或无对应插件识别 | 事件完整保留在“通用 Webhook”内置应用，来源标记为“未验证” | 安全隔离，不污染其他插件应用，可通过详情查阅原始请求头与正文。 |
| **Broker 断线** | NATS / Broker 进程重启或网络中断 | Pad 状态栏或窗口顶栏滑出黄色告警横幅：“网关连接断开，正在尝试重连...” | 自动重连；重连后按已持久状态恢复订阅与红点计数，事件本身不丢失；断线期间错过的实时通知不补投，需由 Agent 主动查询。 |

---

## 9. 原型走查截图证据与文件索引

本规范的界面状态均通过 `ego-browser` 实际浏览已有原型（`docs/prototype/app.html`）捕获真实截图，存放在 `docs/development/screenshots/`：

| 截图文件名 | 对应状态/视图 | 关键走查验证点 |
| :--- | :--- | :--- |
| `01-subscriptions-desk.png` | 订阅页 · WorkBuddy 客户跟进 Pad 桌面 | 验证多应用网格（企业微信、Twitter、WhatsApp、Stripe）及未看红点角标布局。 |
| `02-notification-center.png` | Pad · 下拉通知中心展开态 | 验证从状态栏下拉展开、多卡片折叠、手柄提示及通知概要。 |
| `03-app-event-list.png` | Pad · GitHub 应用内事件概要列表 | 验证应用头部直达按钮、事件行三段式网格（`erow`）及未看红点指示灯。 |
| `04-event-detail.png` | Pad · 事件详情视图与原始载荷 | 验证模板概要、元数据观察状态、结构化字段、触发记录与完整 JSON 预览。 |
| `05-agent-settings-sheet.png` | Pad · Agent 设定抽屉面板 | 验证仅 Agent 级订阅者显示、原型阶段的三字段（`harness`, `workspace`, `args`）及保存反馈；生产界面已按四项（`runtime` 与 `harness` / `workspace` / `args`）实现。 |
| `06-subscription-rules-sheet.png`| Pad · 订阅规则只读抽屉面板 | 验证规则纯只读展示（应用、范围、红点/通知标记），无任何编辑表单。 |
| `07-sources-app-detail.png` | 来源页 · GitHub 插件详情面板 | 验证账户连接信息、解析规则、可订阅字段、确定性通知模板表及压缩率对比。 |
| `08-sources-catalog.png` | 来源页 · 插件目录列表 | 验证可安装生态插件（Sentry, GitLab, Jira, Buildkite）卡片与安装入口。 |
| `09-connect-onboarding.png` | 接入引导页 · 四阶开发者指引 | 验证三阶段接入、插件/MCP 示例代码块及 Agent 工具词典。 |
| `10-trigger-failure-state.png` | 失败态走查 · 触发记录与沙盒未连接报错 | 验证事件 `d2` 启动失败时，原始事件完整保留，详情显式展示沙盒未连接报错原因（无重试按钮）。 |

> **特别说明**：截图 `01`～`10` 顶部出现的步骤栏与说明文字（`class="journey"`）仅用于原有原型的演示走查，不属于正式管理界面的产品内容，不会带入生产页。

---

## 10. 用户审定结论与生产 UI 实施状态 (Approval & Implementation)

### 10.1 用户审定结论
- **整体 UI 明确批准**：用户明确批准整体 UI 设计（三页结构：订阅、来源、接入引导 + 统一 Pad 桌面系统），严守“界面只读观察绝不标记已看”不变量与 Agent 设定字段规范。
- **订阅维护决策**：2026-10-13 选择**“整体通过，订阅持久配置用配置文件 + CLI 维护”**；2026-10-14 授权统一订阅协议后进一步明确：订阅由 Agent 用 `amg_subscribe` 创建，生产 UI 彻底杜绝来源页与 Pad 内的人工订阅编辑表单，Pad 订阅规则维持 100% 纯只读展示；严守“界面只读观察绝不标记已看”不变量与 Agent 设定字段规范（`runtime` / `harness` / `workspace` / `args`）。
- **权威 Schema 与枚举约束解析**：遵循 commit `2292b83`，以每 App 一个标准 JSON Schema 2020-12（`App.Schema`）作为规则解析与字段枚举权威依据；生产来源页只读展示平台声明字段的精确类型与 Enum 枚举约束；接入引导重点呈现 `amg_catalog` 目录发现与 `amg_validate` 严格校验工作流，而非泛型规则 DSL。

### 10.2 生产 UI 实施交付清单 (`web/`)
生产 UI 已严格基于标准库原生 HTML/JS/CSS 实施于 `web/` 目录，无外部构建依赖，零 node_modules：
1. `web/index.html`：生产单页入口，挂载核心视窗应用。
2. `web/app.css`：生产样式表，完整继承已审视觉 Tokens (OKLCH 色彩、统一卡片三段式节奏、Pad 外壳与抽屉)。
3. `web/app.js`：生产前端应用逻辑，全部数据真实对接 `/api/v1/...` 接口：
   - 真实拉取 `GET /api/v1/subscribers`、`GET /api/v1/apps`、`GET /api/v1/plugins`、`GET /api/v1/subscribers/{id}/apps`、`GET /api/v1/subscribers/{id}/rules`、`GET /api/v1/subscribers/{id}/notifications`、`GET /api/v1/subscribers/{id}/apps/{app}/events`、`GET /api/v1/subscribers/{id}/events/{event}`（纯只读详情，绝不写 `seen` 状态）。
   - `GET /api/v1/subscribers/{id}/apps` 返回 `[]model.AppBadge`，即 `{ app: {...}, unread_count: N }`。
   - `GET /api/v1/subscribers/{id}/rules` 返回 `{ subscriptions: [...] }`（统一订阅记录），Pad 只读抽屉按同一列表呈现两种模式。
   - Agent 设定更新真实调用 `PUT /api/v1/agents/{id}`（body `{ title, settings: { runtime, harness, workspace, args } }`）；`args` 为 argv 字符串数组，前端按换行逐行解析，绝不按空格切分。
   - 插件管理真实调用安装 `POST /api/v1/plugins`（body `{ path }`）、启停 `PUT /api/v1/plugins/{id}/enabled`（body `{ enabled }`）、卸载 `DELETE /api/v1/plugins/{id}`。
   - `Fields[].enum` 为 `[]json.RawMessage`，来源页逐项按 JSON 值友好呈现（字符串/数字/布尔/对象）。
4. **SSE `/api/v1/stream` 实时流契约与状态语义**：
   - 服务端当前发送 `event: refresh` 命名事件帧；协调方同时改为标准默认 `data:` 帧。前端**同时监听**默认 `message` 与命名 `refresh` 事件，两种帧均触发真实数据重取。
   - `onopen` 仅表示连接建立，**不代表已取得新数据**：不得在 `onopen` 中清除陈旧标记或错误文本。
   - 仅当一次真实数据重取成功后才清除陈旧标记与错误；重取失败或流断开时保留上次已读取数据并显式标注陈旧。
   - 流断开（`onerror`）时，即使无具体错误文本也须显示明确离线文案：**“实时流已断开 (stream offline)，正在尝试重连”**，并在顶部横幅提示“当前展示上次已读取的保留数据”。
5. **接入引导事实校正（严格对齐真实 CLI 与服务）**：
   - 配置为 **JSON** 文件（`examples/amg.json`），启动：`amg serve --data-dir .amg/data --config examples/amg.json`；默认监听 `127.0.0.1:17890`。
   - Harness 接入为挂载 OMP 扩展（**不存在 `omp plugin install @amg/omp` 这类未发布包命令**）：
     `AMG_URL=http://127.0.0.1:17890 omp --extension /ABS/amg/extensions/omp/index.ts`
   - 单会话 MCP：`{ "mcpServers": { "amg": { "url": "http://127.0.0.1:17890/mcp" } } }`。
   - `amg_catalog` / `amg_validate` 不是独立命令，正确形式为 `amg tool <name> --session <ID> --json <object>`（`--session` 必带）：
     - 发现：`amg tool amg_catalog --session SESSION --json '{"app_id":"github"}'`
     - 校验：`amg tool amg_validate --session ID --json '{"app_id":"github","conditions":[{"path":"data.check_run.conclusion","op":"eq","value":"failure"}]}'`
     - 订阅：`amg tool amg_subscribe --session 4f2a --json '{"app":"github","filters":[{"path":"data.repository.full_name","op":"eq","value":"Arcadia822/amg"}],"enable-notify":true}'`
     - 等待与发送：`amg tool amg_wait --session 4f2a --json '{"timeout_ms":300000}'`（上限 `300000`）、唤醒后 `amg tool amg_notifications --session 4f2a --json '{}'`、`amg tool amg_send --session 4f2a --json '{"format":"amg.message.v1","target":"session_b","content":"..."}'`
   - 订阅通过 `examples/amg.json`（`subscriptions[]`）或 `amg subscription put <ID> --json <object>` 维护。
6. **来源字段空态语义**：`App.Schema` 为权威来源；若某应用未声明可过滤字段，界面显示“该应用未声明可过滤字段，无可用于 eq/in 的过滤条件”，**不得**以 `data.*` 假装可匹配。
7. **插件路径与安装**：`POST /api/v1/plugins`（body `{ path }`）与 `amg plugin install <PATH>` 等价，`path` 为插件清单路径（绝对路径或相对配置文件目录）；也可写入 `examples/amg.json` 的 `plugins` 数组随 `amg serve --config` 装载。界面占位不写具体不存在的示例路径。
8. **SSE 重绘与快照稳定性**：`/api/v1/stream` 每秒推送失效通知；前端比对数据快照，**仅当真实数据或视图状态变化时才重建 DOM**，否则每秒整页重绘会让点击目标脱离 DOM（表现为点不动的订阅者）。快照构建时对 `subscribers/apps/plugins/deskApps/notifications/eventList` 及 rules 的两个数组**按 id 规范化排序**；后端插件 `Apps()` 来自 map 遍历、元素顺序不稳定，协调方将改为稳定排序，前端同时做顺序无关化以防误判重绘。
9. **图标资产路径解析与内置优先级（真实网络根因）**：插件元数据常给出裸文件名（如 `github.png`），若直接当作 URL 请求会命中站点根路径 `/github.png` → 404。前端按仓库实际资产定位：`icons/<stem>.png`、`avatars/<stem>.png`（`muse` 为 `avatars/muse.jpg`）；已是绝对 URL 或站内绝对路径（`/…`）则原样使用；**未知插件图标 URI 按插件实际契约原样引用，不拼 root 猜测**。**内置应用的优先级固定**：`unrecognized` 与 `historical` 无位图资产，优先使用已存在的前端内联 SVG 图标（`plug` / `apps`）；其余内置应用按 `icons/<app>.png`。图片加载失败仅隐藏自身并显示同级兜底文本。
10. `web/icons/` 与 `web/avatars/`：生产静态资产。应用名称、字段、事件类型与枚举全部来自真实 `/api/v1/apps` 与 `/api/v1/plugins` 元数据，绝不伪造应用能力。
11. **会话身份头部为强制项**：所有 Agent 工具调用 **REQUIRED** `X-AMG-Session-ID`；MCP 客户端配置必须显式给出：
    ```json
    { "mcpServers": { "amg": {
      "url": "http://127.0.0.1:17890/mcp",
      "headers": { "X-AMG-Session-ID": "HARNESS_SESSION_ID" } } } }
    ```
    优先使用 Harness 给出的**真实会话 UUID**；Harness 扩展接入时自动登记并附带，无需手工配置。手工 `amg session register` 不传 `id` 时，AMG 签发一个自注册 ID（**不是 Harness UUID**）并在响应中返回。**该头部为 REQUIRED：缺失或未知会话被 API 直接拒绝**（`AMG Session ID is required` / `unknown AMG Session ID`，见 `internal/api/tools.go` 的 `Tools.Call`）。CLI 以 `--session` 或 `AMG_SESSION_ID` 标明同一身份。

12. **字段类型目录（已实现，nullable 敏感）**：`Field { path, type, types?, description, enum? }`；展示时**优先 `types` 并以 ` | ` 连接**，`types` 含 `null` 时标注 `nullable` 并说明「空值与字段缺失不同，缺失不参与匹配」；`types` 缺失时回落 `type`。

13. **行为执行结果只读展示（已实现）**：`EventDetail { event, state, triggers, behavior_results }`；`behavior_results[]` 为 `{ id, event_id, subscriber_id, subscription_id, behavior_id, point, status, error?, created_at, completed_at? }`，`status ∈ accepted / succeeded / failed / unavailable`。在**原事件详情内**只读呈现 `behavior_id`、状态、触发点、订阅、时间与 `error`，**不新增 panel 或表单**；并声明行为失败不撤销红点、不改变已看状态，也不等于任务完成。

14. **`AMG_URL` 为统一入口地址**：默认 `http://127.0.0.1:17890`，CLI、MCP 客户端与 Harness 扩展共用同一地址；实际监听地址由 `amg serve --listen` 决定并在启动时打印，改用其他地址后用 `AMG_URL`（或 CLI `--url`）指向它。

15. **维护说明文案**：来源页维护说明改为事实陈述「订阅由 Agent 工具创建，持久配置通过配置文件（`examples/amg.json`）或 CLI（`amg subscription put`）维护，界面只读展示」；已删除无依据的安全营销文案（如“杜绝未经授权的人工表单篡改”）。

### 10.3 实现状态
第 12、13 项已按确认接口在 `web/app.js` 落地（字段类型 nullable 展示、事件详情 `behavior_results` 只读区块）；第 9 项内置图标优先级（`unrecognized`/`historical` 内联 SVG 优先于 API metadata）与第 14、15 项同步落地；FAC-23 后内置应用分组改为 Inbox/未识别请求/历史归档。

### 10.4 真实服务走查证据（历史记录：协调方在 2026-10-13 基线 backend 实测）
- **人类只读观察成立**：浏览器打开事件详情后，`seen=false`、`notification_cleared=false` 均保持不变（旧四字段走查时 `badge_cleared=false` 亦保持不变；2026-10-15 架构演进后运行期移除独立 `badge_cleared` 模型状态，红点由未看派生，旧数据迁移按 `seen = seen OR badge_cleared` 合并）；与 `internal/api/server.go` 中人类端点调用 `Core.Detail(..., false)` 一致。
- **行为失败可见**：`harness_notify` 失败的 `behavior_results` 在原事件详情内正确显示（`status=failed` + `error`）。
- **内置应用图标**：已退役的 webhook/agent_message 位图不再被请求；`unrecognized` 与 `historical` 使用内联 SVG，metadata 中不存在的位图一律被忽略。
- **通知中心点击流程**：需先点状态栏「N 条通知」拉出通知中心再点卡片进入详情；未拉出时卡片位于关闭态覆盖层内（`pointer-events:none`），属预期交互，非产品缺陷。
- **Mac 打包**：`make mac` 打包成功且无警告。

### 10.5 只读复查结论（协调方核实后定稿）
复查范围：`internal/api/server.go`、`internal/api/tools.go`、`internal/core/{service,db}.go`、`internal/model/model.go` 与 `web/` 改动路径。

**已撤回（不可达，非缺陷）**
- **通知重复**：曾疑 `notifications` 无 `UNIQUE(subscriber_id,event_id)`，重复分发会多出一条通知。经核实 `catchUpToSeq` 在重放时先查询 `events` 是否已索引：若已存在则**直接 `advanceCheckpointOnly` 跳过，不重新执行任何分发**（`internal/core/service.go` 的 catch-up 分支）。因此回退/重放不会重新走通知写入路径，该路径不可达，结论撤回。

**语义澄清（非缺陷）**
- **`amg_open` 与已看**：`amg_open` 一经显式读取事件详情即标记该事件在当前会话为已看，这是既定语义；`offset/limit/has_more` 分页控制的是**响应体积**，不是“必须读完全部 payload 才算已看”。实际第一页读取即通过验收，行为与设计一致；不引入 ACK 或“读完全部才标已看”的新语义。

**契约确认（非缺陷）**
- **`PUT /api/v1/agents/{id}` 为整套替换**：请求体为完整的 `{ title, settings }`，不是 partial PATCH。现有 CLI、`--help` 与 UI 配置路径都完整传入 `title`，因此不存在“省略 title 清空标题”的合法用法；**接口约定要求同时提供 `title` 与 `settings`**，不新扩 PATCH 语义。
- **响应回填 `settings`（已实测通过）**：协调方已在 main 让该接口响应回填 `settings`；在隔离 gateway 上实际调用 `PUT /api/v1/agents/{id}`（body 为 `{ title, settings }`），响应返回的 `harness` / `workspace` / `args` 均正确。同轮实测该 gateway 的 SSE 连接保持不断，收到 SIGTERM 后 5ms 内以 code 0 正常退出。

**已确认为无风险**：Agent 工具会话身份（`Tools.Call` 对空与未知会话直接报错）、人类详情只读（`markSeen=false` 实测 `seen` 与 `notification_cleared` 等关注状态保持不变；历史实测包含已移除的 `badge_cleared`）、通知中心先 `pull` 再点卡片的预期交互、`PUT /api/v1/agents/{id}` 完整替换语义与响应 `settings` 回填。

> 无任何工具弹出说明、无模拟按钮、无演示伪步骤；空态展示真实接入指引。编辑态（Agent 设定输入中）拦截 SSE 整页重绘，避免覆盖用户输入。

---
*当前状态：整体 UI 已获用户批准，生产 UI (web/) 实施完成；2026-10-15 批准方案（Inbox 资源隔离、通用 Runtime 架构及已读合并迁移）目前正处于多模块集成推进中，迁移后的界面走查与真实验证证据由集成完成后补齐，本文档不提前宣称通过。*
