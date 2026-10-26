# AMG Claude Code 插件

Claude Code 原生插件：把当前会话接入 AMG 网关。它做四件事——`SessionStart` 登记会话并打印一行未读状态，`UserPromptSubmit` 在正常轮次附带节流未读提示，`SessionEnd` 回传结束事实，`.mcp.json` 暴露网关自己的 MCP 工具面。

工具列表不在这里定义。`.mcp.json` 启动 `amg mcp`，工具来自网关的 `GET /api/v1/tool-schemas`，与 `amg connect` 生成的配置是同一个桥、同一份工具面。

## 安装

插件的正式分发入口是**独立私有** marketplace 仓库 `Arcadia822/amg-claude-marketplace`（仅含 manifest 与 README，不含源码）；其 `git-subdir` source 指向本仓库 `plugins/claude` 并按 tag 固定版本。安装（需可读两个私有仓库的 git 凭据）：

```sh
claude plugin marketplace add Arcadia822/amg-claude-marketplace
claude plugin install amg@amg
```

也可直接用本仓库根目录的 `.claude-plugin/marketplace.json` 按 tag 安装：

```sh
claude plugin marketplace add Arcadia822/amg#amg--v0.1.0
claude plugin install amg@amg
```

直接用当前检出（本地路径）也行：

```sh
claude plugin marketplace add ./
claude plugin install amg@amg
```

也可只在本会话临时加载，不做全局安装：

```sh
claude --plugin-dir ./plugins/claude
```

更新与卸载：

```sh
claude plugin update amg
claude plugin uninstall amg
```

`claude plugin validate --strict ./plugins/claude` 与 `claude plugin validate --strict ./`（仓库根 marketplace 清单）均通过。

网关需要 FAC-18 及之后的版本（提供 `GET /api/v1/hello`）。插件在接入前先做 hello 握手：网关缺少 hello 或协议版本不兼容时，hook 打印明确原因且不登记会话（不破会话），MCP 启动器报错并非零退出。

## 运行期配置

运行期只从环境读取，分发物里不含任何机器绝对路径：

| 变量 | 必填 | 含义 |
| :--- | :--- | :--- |
| `AMG_URL` | 否 | 网关地址，默认 `http://127.0.0.1:17890`。 |
| `AMG_BIN` | 否 | `amg` 可执行文件名或路径，一律按可执行文件解析（名字走 `PATH` 查找）。解析不到或无法执行时 MCP 启动器报错并非零退出。 |
| `AMG_TOKEN_FILE` | 否 | Inbox 接收凭据文件，每次请求重读，作为标准 `Authorization: Bearer` 发送。 |
| `AMG_TRIGGER_ID` | 否 | 由 Runtime 启动的会话会带上它，插件据此让位，不重复登记也不回传结束。 |

会话身份不是猜出来的：hook 用 stdin 载荷里的 `session_id`，MCP 启动器用 Claude Code 为子进程导出的 `CLAUDE_CODE_SESSION_ID`。二者在真实会话中同值。

## 生命周期

| 事件 | 插件行为 |
| :--- | :--- |
| `SessionStart`（`startup`/`resume`/`clear`/`compact`/`fork`） | 先做 hello 握手（见安装节）。通过后读取权威 `session_id` 与 `cwd`，登记会话（`harness=claude-code`，`workspace=cwd`），打印一行未读状态。已登记则不重复写入；已结束则明确拒绝，不复活。 |
| `UserPromptSubmit` | 按 FAC-16 节流（检查间隔 60s、快照新鲜度 120s、展示节流 600s）附带一行未读提示；只报计数与入口，不展开正文，不标已读。 |
| `SessionEnd`（全部官方 `reason`，刻意不设 matcher） | 用同一权威 `session_id` 回传 `POST /api/v1/sessions/{id}/end`。重复回传或已结束不视为失败。不筛 `reason`：`/clear`、`/resume` 等结束都会产生结束事实，官方日后新增 `reason` 也不会被丢弃。 |
| `Stop` | **刻意不挂。** 真实会话中 `Stop` 每个助手轮次触发一次（两轮即两次），`SessionEnd` 才是每个会话一次。把结束事实挂到 `Stop` 会在第一轮就把会话标成 ended。 |
| `clear` | `/clear` 会产生**新的** `session_id`（实测：旧 id 收到 `SessionEnd`，新 id 收到 `SessionStart`）。因此清空不是结束当前会话，而是新会话登记。 |

插件不修改 `~/.claude.json`、不新增全局鉴权、不改写用户既有 MCP 配置。

## 与 `amg connect` 的关系

`amg connect` 面向一次性接入：核对登记、探测查询、生成一份独立 MCP 配置文件。本插件是同一契约的宿主原生形态——同样的 `harness`、`workspace`、同样的 `amg mcp` 桥、同样的工具面，但登记发生在会话生命周期里，不需要用户先跑一次 CLI。两者可并存；插件只登记自己的会话 id。

## 验证

`plugins/claude/scripts/smoke.py` 对活网关执行真实断言（61 项，全部通过；会话 id 每轮派生，同一网关可重复运行）：

```sh
make build
./bin/amg serve --data-dir /tmp/amg-fac27/data --listen 127.0.0.1:17991 &
AMG_URL=http://127.0.0.1:17991 python3 plugins/claude/scripts/smoke.py
```

被驱动的 `./bin/amg` 需包含 FAC-18 的 `GET /api/v1/hello`（main 合并 PR #5 后满足）；缺少 hello 的旧网关会被插件判定为未接入，这是预期行为。

覆盖：登记/重连/结束事实（含 `reason=clear`/`resume`）、Runtime 让位、真实 Inbox 收件（创建→订阅→投递→未读→`amg_open`→清零，MCP 建的 Inbox 归属活跃会话）、节流、网关不可达时 hook 不阻塞会话、凭据文件缺失或非 UTF-8 时准确归因到凭据文件（不误报网关）、hello 协议分类（兼容、404 缺失、未知协议：hook 报未接入且不登记，MCP 非零退出）、MCP `initialize`/`tools/call` 真实业务、stdin 关闭即退出、缺失会话身份或 `AMG_BIN` 无效时拒绝启动、裸 `AMG_BIN` 名走 `PATH` 解析。

真实 Claude Code 会话另验：`claude --plugin-dir ... -p --session-id <uuid>` 中 MCP 连上、`amg_apps` 报 1 条未读、`amg_open` 读回正文、网关未读归零。
