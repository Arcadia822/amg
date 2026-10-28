---
title: 同类 Agent Infra 调研：HumanLayer、Magpie、Nowledge Mem 对 AMG 的借鉴
---
# 同类 Agent Infra 调研：HumanLayer、Magpie、Nowledge Mem 对 AMG 的借鉴

> 历史调研依据。当前已确认范围与里程碑见 [整合规划](2026-10-25-app-roadmap.md)，具体待审设计见 [App ctx 契约](../development/app-context-contract.md) 和 [Task 契约](../development/task-contract.md)。账户、key、加入链接方案已撤回，网络构成网关权限边界。M8 验收已有远端会话接入，反向 Runtime 执行仍按 `amg host` 单独交付。

状态：历史调研与建议。下文保留原始对比与推导，已被后续决定取代的身份方案和旧里程碑不作为实施要求。Taco 收录当前整合规划与实施契约，本文不作为当前评审正本。

> 2026-10-27：客户端离线发件箱已按用户决定移除（连同 `GET /api/v1/operations/receipt` 回执端点与 `amg outbox` 命令），下文涉及该功能的对比、规划与优先级只作历史记录，不代表当前范围。

调研日期 2026-10-25。资料来源：三个项目当日的 `main` 浅克隆（`humanlayer/humanlayer`、`yetone/magpie`、`nowledge-co/community`），以及 `mem.nowledge.co` 的公开文档。AMG 现状依据本仓库 `4a83bea`。

## 0. 结论先行

1. **安装入口应该是“一个 URL 加一句话”，而不是一份说明文档。** Nowledge 把 `https://mem.nowledge.co/SKILL.md` 当作 Agent 的安装程序：检测宿主、连接、`nmem doctor` 验证、交接给行为 Skill，每一步都写明何时停下来问人。AMG 的“给 Agent 一个 repo url 让它调研并安装”旅程，最缺的就是这份可执行的安装 Skill 和一个 `amg doctor`。
2. **多机部署选中心 Hub，不选联邦。** Nowledge（一个常开实例，多个客户端）和 HumanLayer（一个 API，每台主机一个 daemon）都是中心化的。Magpie 的 Remote magpie 是联邦式的，但它路由的是无状态请求。AMG 的事件、红点、已看状态必须只有一个权威来源，这与已确定的“内嵌 JetStream 单节点”一致。从 Magpie 借鉴的是另一点：**每台机器仍由本机 CLI 负责接好自己的 Harness**，Hub 只做消息与状态。
3. **进入 tailnet 或公司网之前，必须先补身份与凭据。** 当前会话身份依赖明文 `X-AMG-Session-ID` 请求头，网关默认只监听 `127.0.0.1:17890`。单机这样没问题，一旦监听 tailnet 地址，任何能连到端口的进程都可以冒充会话。三个项目都有“单次兑换链接或令牌 → 每主机或每客户端密钥”的机制，这是 BS 模式的前置条件，不是可选优化。
4. **Harness 能力要写成机器可读的注册表，并如实标注自主程度。** Nowledge 的 `integrations.json` 为每个宿主记录 capabilities、install、detection、verify，以及 `automatic / guided / manual` 三档自主程度。原文的说法是：“有工具可用，不等于 Agent 会自主使用”。AMG 现有的八个 Harness 事实记录在 Markdown 里，可以迁移成由实现导出的注册表，供 `amg doctor`、安装 Skill 和接入引导页共用。
5. **插件写入要“只撤销自己写的”。** Magpie 的 Library 会把 skills、MCP、hooks、subagents 写进各 Agent 的原生配置，同时记录 `Applied`，写之前备份，并能发现被别人改动的漂移，卸载时只拿走自己写入的部分。这正好补上 `amg connect`“只生成独立文件、不碰用户全局配置”之后的下一步：真正做到无感安装和干净卸载。

## 1. 三个项目怎么做

### 1.1 HumanLayer（Riptide / CodeLayer 新版）

| 维度 | 做法 | 证据 |
| --- | --- | --- |
| 部署拓扑 | 云端 API（oRPC + Hono）+ Postgres，通过 Electric SQL 同步到客户端；**每台主机一个 daemon**，桌面 App 自带一个本地 daemon。daemon 把事件广播到 API，API 再流式推给 Web 和桌面端 | `apps/docs/explanation/remote-daemons.md`、`CLAUDE.md` |
| 连接方向 | daemon 从 API 领取“可执行的工作”，**只建立出站连接**，所以能跑在笔记本连不上的私网机器上 | 同上，“run near private infrastructure that your laptop cannot reach” |
| 主机凭据 | 两条路径：交互式 `humanlayer login`（设备码，刷新令牌存于 `~/.humanlayer/riptide/`，适合 systemd 常驻）；**短期 launch token**（只供一个 daemon 进程使用，不落盘，适合一次性引导脚本） | `guide/remote-daemons.md` |
| 无人值守 | `humanlayer automation run --pat ...` 在 CI 任务里启动**临时 daemon**，跑完一个会话后按 `--shutdown-on inactivity` 退出，退出码反映会话结果 | `guide/automation-sessions.md` |
| Harness 插件 | Claude Code 插件、OpenCode 插件、pi 扩展把“用户自己启动的会话”**镜像**到云端：Web 端的回复作为新 prompt 注入，或排在当前 turn 之后；Web 端可以审批工具调用；15 秒一次心跳；footer 显示状态（`ready`、`<task> ↑3 · plan.md`、`⚠ <reason>`） | `apps/riptide-claude-code-plugin/README.md` |
| 防重复 | 如果会话本身由 daemon 启动（设置了 `HUMANLAYER_SESSION_ID`），插件什么也不做 | 同上 |
| 分发 | 源码在 monorepo 里，每个 Harness 有**独立的分发仓库**（`humanlayer-claude` marketplace、`humanlayer-pi` git install），构建产物打包成单文件，可按 tag 固定版本 | `riptide-pi-extension/DISTRIBUTING.md` |
| Skill 分层 | 行为插件 `humanlayer`（会话镜像、工具）与工作流插件 `rpi`（Research-Plan-Implement skills）分开安装，后者可选 | Claude 插件 README |
| 透明度 | 公开注入到系统提示里的全部附加文本 | `reference/system-prompt-additions.md` |

对 AMG 的启示：HumanLayer 的中心是云端，AMG 的中心是用户自己的 Hub，但“主机 daemon 只出站”“launch token 与 login 两种凭据”“插件在由 Runtime 启动的会话里自动让位”这三点可以直接借用。AMG 扩展已经通过 `AMG_TRIGGER_ID` 区分由 Runtime 启动的会话，思路与 HumanLayer 一致。

### 1.2 Magpie（yetone/magpie）

| 维度 | 做法 | 证据 |
| --- | --- | --- |
| 形态 | 同一个 Go 二进制提供菜单栏 App、窗口、TUI、Web UI、CLI、Docker（`ghcr.io/yetone/magpie`）与 Termux 版本，默认监听 `127.0.0.1:3425` | README |
| 多机 | **Share on local network**：为每个客户端签发具名 gateway key，每个 key 可设日、周、月的 token 与费用上限，还可限制可用模型；**Remote magpie**：另一台电脑把这台 magpie 当作一个 provider，**但每台电脑仍由自己的 magpie 接管本机的 Agent** | `docs/reference.md` |
| 机器本地设置 | 同步时 `Settings.KeepOwn` 不覆盖仅属于本机的字段（端口、代理、LAN 共享、`AllowIPs` 等）。**在一台机器上开启共享，不会连带开启另一台**，在新机器上恢复备份后共享默认关闭 | `docs/subsystems/sync-backup.md` |
| 发现 | `GET /api/hello` 返回 `{"name":"magpie","version":…}`；第三方读取 `settings.json` 拿端口，但不得写入 | `docs/integrating.md` |
| 身份 | 本机请求用 key 命名调用方（`magpie-<app-id>`），远程请求必须带 gateway key | 同上 |
| 接管 Agent | `internal/agent` 记录每个 Agent 的检测方式（`Bin`、`Dir`）、配置路径和字段；写入是原子的，并保留注释与格式；同时记录写入了什么，后来被别的程序改动会被识别为**漂移**；断开时恢复原值 | `docs/subsystems/agent-wiring.md` |
| Library | 把 instructions、MCP、skills、hooks、subagents 写入各 Agent 的原生格式。`Applied` 记录写入内容，**只撤销自己写的部分**；每次变更前备份（保留 30 份）；hook 事件统一抽象为 turn-end、after-tool、before-tool、prompt、session-start | `docs/subsystems/library.md` |
| 给 Agent 的 Skill | 官方 `magpie-quota` Skill 教 Agent 读 `magpie quota --json`，并用 `magpie quota wait` 阻塞等待 | 同上 |

对 AMG 的启示：Magpie 最值得借鉴的是“接管 Agent 配置”的工程纪律（检测、原子写、漂移识别、只撤销自己写的、备份），以及“开放网络必须由人在那台机器上手动打开”的安全默认。它的联邦拓扑不适合 AMG，原因见第 3 节。

### 1.3 Nowledge Mem（nowledge-co/community 与官方文档）

| 维度 | 做法 | 证据 |
| --- | --- | --- |
| 拓扑 | “one always-on Mem instance, many connected clients”。桌面版可以作为服务端，也有官方无头 Docker 镜像（REST、MCP、`/app` Web UI） | `mem.nowledge.co/docs/remote-access`、`docker/README.md` |
| 远程通道 | LAN（“Allow devices on same Wi-Fi”）、内置 `cloudflared` 的 Quick link 或自有域名、付费的 Nowledge Link。**远程请求一律需要 API key，本机请求默认免 key** | remote-access 文档 |
| 客户端配置 | `nmem config client set url/api-key` 写入 `~/.nowledge-mem/config.json`，其他集成都读这一份；优先级依次为 flag、env、文件、默认值。`nmem config mcp show --host codex` 为指定宿主生成 MCP 配置 | 同上 |
| Agent 安装入口 | `connect.prompt`：“读取 https://mem.nowledge.co/SKILL.md，按其中说明为我当前使用的 AI 工具安装或更新 Nowledge Mem。” SKILL.md 分为 Step 0–5：取得 CLI、连接凭据（**单次使用的 connect link**，遇到 410 不重试）、`nmem doctor`、检测宿主（Agent 当前运行的宿主优先于配置目录）、按五种模式安装、请人重启宿主、在新会话里确认能读到上下文 | `mem.nowledge.co/SKILL.md`、`integrations.json` |
| 完成定义 | 必须报告宿主名、凭据路径、所用 connector、引用 `nmem doctor` 的原始输出、人已确认重启；**不打印 key**；失败后只自行恢复一次，仍失败就交还给人 | SKILL.md |
| 注册表 | `integrations.json` 是 54 个集成的唯一权威来源：每项包含 `capabilities`、`autonomy`（bootstrap、recall、distill、threads 各自为 automatic、guided 或 manual）、`install.command`、`updateCommand`、`detectionHint`、`agentGuide.prompt`（中英）以及 `bestResultRequires` | `integrations.json` |
| 运维 Skill | Docker 版 README 顶部写着：“For your agent. Drop this URL into Claude / Codex / Cursor”，指向 `skills/nowledge-mem-docker/SKILL.md`。Agent 负责安装、巡检、升级；**破坏性操作由人自己在键盘上执行**，无论用户多么确定地要求 Agent 去做 | `skills/nowledge-mem-docker/SKILL.md` |
| 数据契约 | 数据分三档目录：`data` 不可替代，`config` 有价值，`cache` 可重建。UID、容器内挂载路径、设备身份被写成永不破坏的公共契约；`nmemctl up/upgrade/export/wipe` 是统一的生命周期控制器 | `docker/README.md` |
| 渐进披露 | Claude Code 插件只用 CLI、**不注册 MCP**：SessionStart 在时间预算内注入 Context Bundle，并给出可见的读取回执；UserPromptSubmit 只在特定类型任务前提示先检索一次。本会话开头的提示正是这条机制 | `integrations.json` 中 claude-code 的 `toolNaming.note` |
| 编排器 | 编排器启动子 CLI 时传入 `NMEM_AGENT_ID`，子插件仍上报自己真实的 `source_app` | community README |
| 共享核心 | 多个插件共用的算法放在 `shared/plugin-core`（TypeScript），**构建时嵌入**各插件，不单独发布公共包；每个插件独立发版，制品写明所含 core 版本 | `docs/SHARED_PLUGIN_CORE_SPEC.md` |

对 AMG 的启示：Nowledge 与 AMG 定位最接近（Harness 中立、本地优先，接入点都是 MCP、Skill、Hook、CLI 和专用插件，Product 文档也明确参照过它），也是三者中“Agent 无感安装”做得最完整的一个，可以几乎原样移植。

## 2. AMG 现状与差距

| 方面 | 现状（本仓库证据） | 差距 |
| --- | --- | --- |
| 安装入口 | `amg connect` 要求显式传入 `--harness --session --workspace --output`，阶段分明，结构化报告列出 `Missing` 和 `NextSteps`（`docs/development/agent-connect.md`） | 没有面向 Agent 的“从 URL 开始”入口，没有 `doctor`，不检测宿主。`connect` 适合作为底层命令，但不是旅程本身 |
| Harness 接入 | OMP 与 pi 有进程内扩展（`extensions/`，加载时从 `/api/v1/tool-schemas` 拉取工具 schema），也有节流的未读提示（FAC-16）；Claude Code 只能使用生成的独立 MCP 配置；Codex 注入未验证 | 缺 Claude Code 原生插件（hook 与 marketplace），而它可能是最大的用户入口；能力事实只记录在 Markdown 里 |
| 网络与身份 | 默认 `--listen 127.0.0.1:17890`；会话身份来自 `X-AMG-Session-ID`；凭据只有 `management.key`（0600）和 Inbox receiver token | 没有账户 credential，非 loopback 监听时没有强制鉴权；没有 `hello` 探测（会话 ID 在账户内属于自述信息，按账户模型不需要防伪） |
| 多机执行 | Runtime 插件由 Hub 经 Tern 去远端起会话（`tern-host-c1`、`tern-box-c1` 已验收）；但 README 记录 Box 转发曾因 via-host 超时“未恢复” | 由 Hub 主动连入远端的链路依赖 SSH 和转发，比较脆弱；远端机器上人自己启动的会话要接入 Hub，目前也没有标准做法 |
| 服务器形态 | Product 文档写明“服务器单节点自部署”，但仓库里没有 Docker 镜像、systemd 单元，也没有数据目录契约 | 缺服务器打包、生命周期控制器和运维 Skill |
| 事件源 | GitHub、Linear、通用 Webhook（来源标为未验证）、Agent 消息、Inbox；`examples/plugins/` 下有 `sentry_app` 和 `slack_forwarder` 示例；OAuth 未实现；定时任务明确不在首版 | 监听类场景（群聊、工单、APM）需要的连接器、签名校验和定时事件源都还没有 |

## 3. 部署架构建议

### 3.1 三档拓扑

```text
A 单机一体（默认）          B 个人 tailnet Hub              C 公司网 / 互信团队
┌──────────────┐           ┌──────── hub (常开) ────────┐     同 B，另加：
│ AMG.app      │           │ amg serve --listen ts-ip   │     - TLS 入口（Caddy/内网证书）
│  └ gateway   │           │  JetStream + SQLite        │     - 每成员一个客户端 key
│ harness ─MCP─┤           │  Runtime 插件 (Tern …)     │     - 审计：谁的 key 发了什么
│ harness ─ext─┤           └──▲──────────▲───────▲─────┘     - Hub 只接受内网/零信任入口
└──────────────┘              │credential│       │
                         laptop CLI   box CLI  CI 临时 key
                         (接自己的    (接自己的
                          harness)     harness)
```

- **A 单机一体**：保持现状，也就是 Mac App 或 `amg serve` 监听 loopback、本机免 key。安装 Skill 默认走这一档。
- **B 个人 tailnet Hub**：一台常开机器作为 Hub，其他机器只装 CLI 和 Harness 扩展，配置都指向 Hub。每台机器持有一份账户 credential。
- **C 团队**：拓扑与 B 相同，鉴权粒度从“主机”细化到“成员 + 主机”。仍然是单节点，不承诺高可用，这与 Product 文档一致。

**为什么不做 Magpie 式联邦**：Magpie 每次转发的是无状态的模型请求，联邦只需转发流量。AMG 的订阅、红点、已看和触发记录都是有状态的，联邦就意味着要跨节点复制并解决冲突，与已定稿的“进程内嵌 JetStream、单一权威存储”相矛盾。离线缓冲（例如笔记本断网时把发出的事件暂存在本地）可以以后做成客户端发件箱，不影响 Hub 的单一权威。

### 3.2 身份与凭据（BS 模式的前置条件）

> 2026-10-25 更新：已确认**暂不做鉴权**，能连上即全局权限，安全边界由网络决定；本节的 credential 与 join link 设计暂缓。

认证是 AMG Core 的内置能力，不由 App 承担。Principal 模型见 [App 体系设计 §1](2026-10-25-app-design.md#1-core-内置认证)。下面参照 Nowledge 的单次 connect link 和 HumanLayer 的 launch token 设计：

1. **非 loopback 监听必须开启鉴权**：`--listen` 为非回环地址时，没有客户端 key 的请求一律返回 401。本机 loopback 是否免 key 保持可配置（Nowledge 提供“Require API key on localhost”开关）。
2. **主机加入**：Hub 用 `amg hub invite` 生成单次、短期有效的 join link；新机器执行 `amg hub join <link>`，换得一份长期的账户 credential，标签为该机器名，写入 `~/.amg/client.json`（0600）。链接用过即失效，再次使用返回 410。
3. **账户内互信**：各份 credential 权限相同，按设备分开只是为了单独吊销和看出请求来自哪台机器。会话、Agent、workspace 之间的隔离不由 Core 负责，以后需要时由 App 自己实现（2026-10-25 按你的意见修订）。
4. **临时凭据**：参照 `humanlayer automation run`，为 CI 或一次性任务签发短期 key，不落盘，过期自动失效。
5. **网络开关只能在 Hub 本机打开**：参照 Magpie 的 `KeepOwn`，任何配置导入、恢复或同步都不能远程把 Hub 改为对外监听。

### 3.3 远端执行：中期改为出站 host agent

目前 Hub 通过 Tern 或 SSH 主动连到远端起会话。建议中期（重要、不紧急）引入 `amg host` 常驻进程：在远端机器上以出站长连接（SSE 或 WebSocket）连到 Hub，**由它向 Hub 反向注册本机的 Runtime 能力**，并代理本机 Harness 扩展的通知流。好处：

- 消除 SSH 转发这类脆弱链路（README 已记录 box-c1 转发未恢复）；
- 公司网里只需让 Hub 的 HTTPS 入口可达，不要求 tailnet 双向互通；
- 现有 Runtime 协议（`runtime.status`、`create_session`、`request_status`）可以保持不变，只是传输从“Hub 启动的 stdio 子进程”换成“远端出站连接”。

### 3.4 何时询问用户装 BS 版

安装 Skill 默认选 A。出现以下**强特征**之一时，向用户说明理由并请其确认，不自行决定：

- 用户的原话提到多台机器、服务器、团队、同事，或“在另一台机器上也要收到”；
- `tailscale status --json` 显示有其他在线 peer，且当前机器是无桌面的 Linux；
- 本机已经有 Herdr 或 Tern 远端 Runtime 目标的配置。

即使用户确认，Agent 也只负责在 Hub 机器上安装、启动和验证；开放监听地址、签发第一份 invite 交给人执行（理由见 §4.5）。

### 3.5 发现与探测

新增 `GET /api/v1/hello`，返回 `{name, version, protocol, mode: local|hub, auth: none|key}`，作用相当于 Magpie 的 `/api/hello`。CLI、扩展和安装 Skill 先用它判断“有没有网关、是哪一档、要不要 key、协议版本是否兼容”。

## 4. 让 Agent 快速上手：CLI、Skill、插件与 MCP

### 4.1 用户旅程与对应产物

| 旅程步骤 | 用户说的话 | Agent 读取或执行 | 需要新增的产物 |
| --- | --- | --- | --- |
| 1 调研 | “看看这个 repo 有没有用” | README 顶部的 “For your agent” 段落，以及 `llms.txt` 或 `docs/agent-overview.md`（一屏讲清能做什么、不做什么、典型场景） | README 段落、面向 Agent 的概览 |
| 2 安装 | “装上吧” | `https://<repo>/SKILL.md`（安装 Skill），并附中英两版的一句话 prompt | 安装 Skill |
| 3 选择档位 | （大多数时候用户什么也不用说） | 默认 A；满足 §3.4 的特征时询问 | Skill 里的判定表 |
| 4 接入 Harness | “给我的 Claude Code / Codex 也装上” | 运行 `amg setup <harness>`，检测、写入、备份并记录 Applied | `amg setup` 与注册表 |
| 5 验证 | — | `amg doctor --json`，再做一次真实往返：本会话创建 Inbox、后台发一条消息、看到红点 | `amg doctor`、演示步骤 |
| 6 交接 | — | 安装完成后加载行为 Skill `amg`，按需再加载运维 Skill `amg-ops` | 两份 Skill |

第 5 步的“真实往返”同时就是首次体验：用户在安装结束时亲眼看到一条跨进程消息出现在会话里。

### 4.2 CLI 设计

在现有 `serve/connect/tool/mcp/session/agent/subscription/plugin/management` 之上补充：

| 命令 | 作用 | 借鉴来源 |
| --- | --- | --- |
| `amg doctor [--json]` | 网关可达性、版本与协议、档位、凭据文件权限、各 Harness 接入状态、Runtime 在线情况、最近失败的触发记录、存储占用；每一行给出 `ok/warn/fail` 和一条修复建议 | `nmem doctor` |
| `amg setup <harness> [--dry-run]` / `amg unsetup <harness>` | 检测宿主，按注册表写入插件、MCP、hook 或 skill；写之前备份，写之后记录 Applied；卸载只撤销自己写的部分 | Magpie Library、Nowledge 的五种安装模式 |
| `amg integrations [--json]` | 输出 Harness 注册表（由实现导出，见 §4.3） | `integrations.json` |
| `amg hub invite` / `amg hub join <link>` | §3.2 的主机加入流程 | Nowledge connect link、HumanLayer launch token |
| `amg config mcp show --host <h>` | 只打印某个宿主所需的 MCP 片段，不写文件，适合不支持插件的宿主 | `nmem config mcp show` |
| `amg status --json` | 给 Agent 的自我认知快照，即 doctor 的精简版 | — |

统一约定：所有命令支持 `--json`，输出结构稳定，退出码有明确语义，从不交互式提问（可用本仓库的 `cli-for-agents` 准则审查）。凭据只通过文件或环境变量传入，从不出现在输出里。

### 4.3 Harness 注册表

把 `docs/development/harness-capabilities.md` 中的事实迁移成机器可读的注册表。为遵守 README 中“实现是唯一权威”的约定，注册表定义在 Go 代码里（例如 `internal/harness/registry.go`），通过 `amg integrations --json` 输出，文档只是渲染结果。每个条目建议包含：

```text
id, name, detect{bin, dir, env}, transport(ext|plugin|mcp|cli),
capabilities{register, inject_notify, in_session_monitor, red_dot_hint, new_session_runtime, end_report},
autonomy{register: automatic|guided|manual, notify: …, subscribe: …, clear: …},
install{command, update, uninstall, restart_hint}, verify{command}, evidence{date, status}
```

`autonomy` 按 Nowledge 的三档如实填写。例如 OMP 的注册与提示属于 automatic，`amg_subscribe` 属于 guided；Claude Code 在只有 MCP 配置时，注册属于 manual。`evidence` 字段延续本仓库“未验证项不宣称支持”的做法。

### 4.4 插件分发

- **源码集中，渠道分散**：源码都放在本仓库 `extensions/`，按宿主的原生渠道各自发布，参照 HumanLayer 的独立分发仓库：Claude Code 走 marketplace 仓库（例如 `amg-claude`），pi 和 OMP 走 git install，Codex 走 plugin marketplace。产物打包成单文件，可以按 tag 固定版本。
- **共享逻辑在构建时嵌入**：`extensions/shared/` 已经有 `hints.ts`，沿用 Nowledge 的 plugin-core 做法，构建时嵌入各插件，不单独发布公共包；制品写明所含的 shared 版本。
- **协议握手**：扩展加载时已经从 `/api/v1/tool-schemas` 拉取 schema，这个基础很好。再加上 `hello.protocol` 版本比对，不兼容时在 footer 或提示里明确显示，而不是静默失败。
- **自动让位**：检测到 `AMG_TRIGGER_ID` 时（会话由 Runtime 启动），通用插件不重复注册。HumanLayer 对 daemon 启动的会话也是这样处理的。

### 4.5 渐进式披露的节奏

| 层级 | 触发时机 | 内容 | 成本 | 现状 |
| --- | --- | --- | --- | --- |
| L0 会话开场 | SessionStart hook 或扩展的 `session_start` | 最多一行：`AMG ok · 3 unread (github 2, inbox 1)` | 约 20 token | OMP、pi 有部分；Claude Code 缺 |
| L1 正常 turn | 节流的未读提示 | 同上，有变化才出现 | 极低 | 已有（FAC-16） |
| L2 行为 Skill | Skill 描述命中“派任务给另一个 harness / 等外部结果 / 开收件箱 / 监听群聊或告警” | 何时用哪个工具、模式选择（`in-session` 还是 `new-session`）、反模式 | 按需加载 | 缺 |
| L3 工具 | `amg_apps` → `amg_app` → `amg_open` | 概要 → 字段 → 分页原文 | 按需 | 已有 |
| L4 运维 Skill | doctor 失败、升级、要加 Harness、要部署 Hub | 安装、升级、排障表、人与 Agent 的边界 | 很少加载 | 缺 |

MCP 工具数量也属于渐进披露：目前对外暴露 12 个以上工具，建议默认只暴露核心的 6 个左右（`amg_apps`、`amg_app`、`amg_open`、`amg_send`、`amg_subscribe`、`amg_wait`），其余通过 `amg_catalog` 发现，或在 Skill 里点名后再使用。Nowledge 的 Claude Code 插件甚至完全不注册 MCP，只用 CLI，可以作为极简的参照。

### 4.6 人与 Agent 的运维边界

| Agent 可以自行完成 | 交给人执行 |
| --- | --- |
| 安装、`setup` 与 `unsetup` Harness、`doctor`、读日志、补丁版本升级、重启自己安装的服务 | 把监听地址开放到 tailnet 或公网、签发或轮换共享 Hub 的 key、删除数据目录、降级跨协议版本、开启需要特权的自动更新 |

依据：Nowledge 的 Docker 运维 Skill 明确写着“无论用户多么确定地要求，这些都由人自己在键盘上执行”。AMG 的 `management.key` 已经采用“人工管理凭据不作为 Agent 自动化前置条件”的原则，两者一致。

### 4.7 数据目录契约（服务器形态）

照 Nowledge 的做法分三档，并写成稳定契约：

- `data/`（不可替代）：JetStream 存储、SQLite 索引；
- `config/`（有价值）：`amg.json`、`management.key`、各设备 credential、App 凭据保险箱、插件配置；
- `cache/`（可重建）：日志、临时文件。

配合 `amgctl up/upgrade/backup/export` 或等价的 `amg server ...` 子命令，以及 systemd 单元和 Docker 镜像。

## 5. 场景价值评估（对应你的第 5–7 点）

**第 5 点“跨 Harness 任务像 subagent 一样通信”**：现有的 `amg_send`、Inbox、`new-session` 已经能把消息送到，缺的是**关联语义**。subagent 的体验来自“发出任务后，回执自然回到发起方”。建议用最轻的约定解决，不引入工作流引擎：发送时在 `data` 里带 `reply_to`（发起方 Inbox 或会话目标）与 `correlation_id`，行为 Skill 教接收方完成后按 `reply_to` 回发，发起方用 `amg_wait` 等待或靠红点得知。这样仍然符合“AMG 不做调度”的边界。

**定时调度**：你希望有，Roadmap 目前把定时任务列为“扩展评估”。建议做成**内置 App“timer”事件源**：只按 cron 产生事件，后续是唤醒还是新建会话仍交给已有订阅决定。这样不必新建调度器概念，也不违反“网关不运行 Harness”。

**监听类场景（群聊、工单、APM）**：这是“像 OpenClaw、Hermes 那样的原生助手”体验的关键，但依赖连接器。现有 `examples/plugins/sentry_app`、`slack_forwarder` 可以升级为正式插件，加上飞书（本机已有 `lark-cli`）。Webhook 签名校验应先于“自主运作”落地，否则 Agent 会对伪造事件做出动作。

**第 6 点“和 loop 的区别”**：定位准确。对外可以更直白地讲成本：loop 每一轮都要花 token 去查，AMG 保存事件和生成概要都不调用模型，**只在有匹配事件时才花 token**，红点就是一份已经算好、零成本的查询结果。

**第 7 点 Inbox**：已经实现。后续缺的是**发送方可信度**：投递方的身份目前不可验证，接收方 Agent 至少应该能区分“账户内的请求”和“未认证入口进来的请求”，即 Core 标注的 `source.authenticated`。更细的发送方认证由 App 按需实现。A2A 对话放到后面做，赞同；届时可以评估是否兼容 Google A2A 协议的外壳，不必现在定。

**可能的疏漏**：

1. **信任与身份**：见 §3.2，这是多机之后最大的风险。
2. **成本护栏**：每个订阅每小时最多唤醒或新建会话几次。目前已有去重、合并键与“不自动重试”，但没有唤醒频率上限；监听群聊时，一个刷屏的群就可能触发一连串新会话。
3. **人能看到“谁因为什么被唤醒”**：HumanLayer 的核心价值就是镜像会话给人看。AMG 不必做镜像，但 Pad 里从触发记录跳到会话入口（`entry`）的链路应当是一等功能。
4. **升级与协议兼容**：插件、CLI 与 Hub 版本不一致时的行为，目前没有约定。
5. **卸载与回滚**：无感安装的另一面是干净卸载，即 §4.2 的 `unsetup`。
6. **首次体验**：如果安装后要等真实的 GitHub 事件才能感受到价值，就太慢了；§4.1 第 5 步的演示往返可以解决这一点。

## 6. 里程碑与优先级

标记：🔴 重要且紧急 · 🟠 重要不紧急 · 🟡 紧急不重要 · ⚪ 不紧急不重要。“紧急”指它阻塞你描述的开箱旅程或会带来安全风险；“重要”指它决定长期的产品价值。

### M5 一句话安装（单机旅程打通）

| 项 | 优先级 | 说明 |
| --- | --- | --- |
| `amg doctor --json` | 🔴 | 安装 Skill、运维 Skill 和人工排障都依赖它 |
| 安装 Skill（`SKILL.md`）+ README “For your agent” 段落 + 中英 prompt | 🔴 | 旅程第 1、2 步的入口 |
| Harness 注册表（Go 定义，`amg integrations --json` 导出） | 🔴 | doctor、setup 和接入引导页的共同数据源 |
| Claude Code 原生插件（SessionStart 红点行、注册、marketplace 分发） | 🔴 | 很可能是最大的入口，目前只有手动的 MCP 配置 |
| `GET /api/v1/hello` | 🔴 | 工作量小，所有探测都依赖它 |
| `amg setup/unsetup <harness>`（备份、Applied、漂移识别） | 🟠 | 无感安装与干净卸载 |
| 安装结束时的演示往返 | 🟡 | 首次体验，工作量小 |
| 行为 Skill `amg`（L2） | 🟠 | 决定 Agent 是否会**自主**使用 |
| MCP 默认工具精简到 6 个左右 | 🟠 | 降低上下文成本 |

### M6 Hub 模式（tailnet 与公司网）

| 项 | 优先级 | 说明 |
| --- | --- | --- |
| 非 loopback 监听强制要求账户 credential；App 凭据保险箱 | 🔴 | 一旦有人开始用 BS 模式就成了安全问题，必须先于“支持多机”落地 |
| `amg hub invite/join`（单次 join link → 账户 credential） | 🔴 | 多机接入的唯一入口 |
| 服务器打包：Linux 二进制、systemd 单元、Docker 镜像、三档数据目录 | 🟠 | Product 文档已承诺“服务器单节点自部署” |
| 运维 Skill `amg-ops`（人与 Agent 的边界表、升级、排障） | 🟠 | “自我学会运维” |
| §3.4 的 BS 询问判定写进安装 Skill | 🟠 | 旅程第 3 步 |
| CI 临时 key（参照 `humanlayer automation run`） | ⚪ | 有需求时再做 |

### M7 跨 Harness 协作语义

| 项 | 优先级 | 说明 |
| --- | --- | --- |
| `reply_to` / `correlation_id` 约定与行为 Skill 教学 | 🟠 | 让体验接近 subagent |
| 唤醒频率上限（按订阅） | 🟠 | 成本护栏；进入监听场景之前完成 |
| 内置 timer 事件源 | 🟠 | 定时调度需求，无需新的调度器 |
| Codex、Claude Code 会话内注入的真实验证 | 🟠 | 缺少原生 Monitor 的 Harness 的核心承诺 |
| Pad 中从触发记录跳转到会话入口的强化 | ⚪ | 可观测性 |

### M8 监听类集成

| 项 | 优先级 | 说明 |
| --- | --- | --- |
| Webhook 签名校验（GitHub、Linear 先做） | 🟠 | 自主运作之前必须完成 |
| 飞书/Slack 群聊、Sentry APM 插件升级为正式插件 | 🟠 | “原生助手”体验 |
| OAuth 账户连接 | ⚪ | Webhook 转发已能覆盖大部分需求 |

### M9 远端与对话

| 项 | 优先级 | 说明 |
| --- | --- | --- |
| 出站 `amg host` 与 Runtime 反向注册 | 🟠 | 替换脆弱的 SSH 转发；公司网友好 |
| A2A 直接对话 | ⚪ | 按你的计划放在后面 |
| 客户端离线发件箱 | ⚪ | 有真实断网痛点后再做 |

### 四象限汇总

| | 紧急 | 不紧急 |
| --- | --- | --- |
| **重要** | doctor、安装 Skill、注册表、Claude Code 插件、hello、Hub 强制要求账户 credential、invite/join | setup/unsetup、行为 Skill、工具精简、服务器打包、运维 Skill、BS 判定、reply_to 约定、唤醒上限、timer、注入验证、签名校验、监听插件、出站 host agent |
| **不重要** | 安装演示往返 | CI 临时 key、触发跳转强化、OAuth、A2A、离线发件箱 |

建议顺序：先完成 M5 的 🔴 项，再做 M6 的两个 🔴 项，之后才对外宣称支持多机。M7 与 M8 可以按真实使用反馈交替推进。

## 附：本次调研未覆盖或未核实的部分

- HumanLayer 云端与 daemon 之间的具体传输协议（只读到“work is available”和“broadcast events”这一层），未读源码确认。
- Magpie 的 Remote 模式只读了文档，未实测，也未读到 `AllowIPs` 的具体语义。
- Nowledge 的 connect link 签发端（桌面 App 内）未开源，只能从 SKILL.md 推断其单次使用与 410 语义。
- 第 6 节的优先级是基于本文证据的判断，尚未经过你的确认，也没有创建 Linear issue。
