# AMG Doctor 与 Status 诊断契约

`amg doctor` 面向“这台机器和它连的网关到底哪里没配好”，`amg status`（别名 `amg whoami`）面向“我现在是谁、网关当前状态是什么”。两者都只读：只调用已有只读 HTTP 接口、读取本机文件，不写网关、不写用户配置、不安装插件、不重启服务。命令本身不代替人做修复。

```sh
amg doctor [--json] [--only LAYER[,LAYER...]] [--url URL] [--session ID] [--harness ID] [--config FILE] [--data-dir PATH] [--token-file PATH] [--timeout 5s]
amg status [--json] [--url URL] [--session ID] [--token-file PATH] [--timeout 5s]
amg whoami [--json] [--url URL] [--session ID] [--token-file PATH] [--timeout 5s]
```

两条命令默认输出简洁可读的终端视图，传入 `--json` 时输出稳定机器可读文档。环境默认值与其它子命令相同：`AMG_URL`、`AMG_SESSION_ID`、`AMG_TOKEN_FILE`、`AMG_HARNESS`。

---

## 一、`amg doctor` 六层诊断

`amg doctor` 按依赖顺序固定组织为 6 层、14–15 项检查（仅在本机存在已安装的 `setup` 记录时输出 `harness.plugins`）：

1. `config` — Config & Gateway：`client.binding`、`client.credential`、`gateway`、`protocol`、`mode`、`config`
2. `storage` — Core Storage & Vault：`storage`、`vault`
3. `harness` — Harness & Wake：`harness`、`harness.plugins`（存在已安装 setup 记录时）
4. `runners` — Runners & Launches：`runtime`
5. `channels` — Channels：`channels`
6. `delivery` — Delivery & Task Health：`triggers`、`mail_holds`、`tasks`

可通过 `--only <layer>` 只运行指定层（支持逗号分隔，如 `--only storage,channels`）。未知层名返回参数错误（退出码 `1`）。

| 层 | 检查 | 建立的事实 | 来源 |
| :--- | :--- | :--- | :--- |
| `config` | `client.binding` | 持久客户端绑定是否存在、可解析，以及它指向的网关与 token 文件路径 | 本机 `~/.amg/client.json`（或 `AMG_CLIENT_CONFIG`），只读 |
| `config` | `client.credential` | token 文件是否可读、是否目录、权限是否私有 | 本机文件，只读 |
| `config` | `gateway` | 网关是否可达、身份、版本、协议、模式、可信网络说明 | `GET /api/v1/hello` |
| `config` | `protocol` | 网关协议是否等于本 CLI 支持的协议 | hello + 编译期 `plugin.SupportedProtocolVersion` |
| `config` | `mode` | 部署模式是否为 `local` / `hub` | hello |
| `config` | `config` | `--config` 指定的 serve 配置能否被解析、其插件路径是否存在 | 本机文件，只读 |
| `storage` | `storage` | 本机 `--data-dir` 占用与网关 SQLite/JetStream 状态及 checkpoint lag | 本机文件系统 + `GET /api/v1/diagnostics/summary` |
| `storage` | `vault` | Vault 状态（`ready` / `sealed` / `unknown` / `closed`） | `GET /api/v1/diagnostics/summary` |
| `harness` | `harness` | 注册表声明的接入方式、能力、本机检测结果、网关活跃会话与当前会话 endpoint 在线状态 | `internal/harness` + 本机只读探测 + `GET /api/v1/subscribers` |
| `harness` | `harness.plugins` | 已安装 Harness 插件的版本、产物内容摘要、目标网关 URL 与受管文件是否漂移（无安装记录时省略） | 本机 setup 状态目录 + `setup.InspectDrift` |
| `runners` | `runtime` | Runtime 目录声明的执行目标、在线状态以及最近 24h `unknown` 启动数 | `GET /api/v1/runtimes` + `GET /api/v1/diagnostics/summary` |
| `channels` | `channels` | 机器人渠道 `supported / bound / verified` 闭环状态 | `GET /api/v1/channels` |
| `delivery` | `triggers` | 最近 24 小时的 `failed` / `unknown` 触发（有 `--session` 查会话级；否则查全局摘要） | `GET /api/v1/subscribers/{id}/triggers` 或 `GET /api/v1/diagnostics/summary` |
| `delivery` | `mail_holds` | 当前待领取邮件（按 owner 统计） | `GET /api/v1/diagnostics/summary` |
| `delivery` | `tasks` | 活跃/准备中任务及 `unknown_effects` / `pending_effects` / `orphaned_24h` | `GET /api/v1/diagnostics/summary` |

若网关较旧尚未暴露 `GET /api/v1/diagnostics/summary`（返回 HTTP 404），`vault`、`mail_holds`、`tasks` 优雅降级为 `unknown`，无 `--session` 时的 `triggers` 降级为 `triggers.no_identity`，不会误报 `fail`。

### 1. 人读输出

默认输出按 6 层分组展示：
- `✓`：`ok`
- `!`：`warn`
- `✗`：`fail`
- `-`：`not_configured` / `unknown`

末尾输出汇总统计以及 `Next actions` 区块，集中列出所有 `warn`/`fail` 检查的可执行修复命令。

### 2. JSON Schema（`amg.doctor.v1`）

每项检查包含以下字段（保留全部旧字段并新增 `layer` / `target_resource` / `summary` / `next_action`）：

| 字段 | 含义 |
| :--- | :--- |
| `id` | 检查项唯一 ID |
| `layer` | 所属诊断层（`config` / `storage` / `harness` / `runners` / `channels` / `delivery`） |
| `status` | `ok` / `warn` / `fail` / `not_configured` / `unknown` |
| `code` | 稳定诊断代码 |
| `target_resource` | 可选，关联资源（URL、路径、harness、runtime、channel 资源、owner 或会话 ID） |
| `summary` | 一句话摘要 |
| `detail` | 完整观测事实 |
| `next_action` | 可选，针对 `warn`/`fail` 的可执行下一步动作 |
| `suggestion` | 兼容保留的建议文本 |
| `facts` | 可选，结构化证据对象 |

顶层新增可选字段 `only_layers`（仅在传入 `--only` 时出现）。

### 3. 状态词与代码表

| `status` | 含义 | 退出码影响 |
| :--- | :--- | :--- |
| `ok` | 事实已建立且健康 | 无 |
| `warn` | 事实已建立，需要人处理，但不阻塞 | 无 |
| `fail` | 事实已建立，功能不可用 | 有 |
| `not_configured` | 该能力本来就没部署（空 Runtime 目录、未指定 config、未选 harness、无渠道支持） | 无 |
| `unknown` | 事实无法建立（网关不可达、无会话身份、旧网关 404、远程网关的本地路径、目录不可读） | 无 |

`not_configured` 与 `fail` 严格分开：Runtime 目录没有插件时空列表是 `not_configured`，不是“所有 Runtime 都离线”。后端统计不可得时结论是 `unknown`，绝不以 `0` 冒充。

新增检查代码：

| `code` | 状态 | 含义与建议 |
| :--- | :--- | :--- |
| `storage.gateway_ok` | ok | 网关 SQLite/JetStream 正常且无显著 checkpoint lag |
| `storage.gateway_unhealthy` | fail | 网关报告 SQLite 或 JetStream 异常 |
| `storage.checkpoint_lag` | warn | JetStream checkpoint 落后达到阈值（1000 seq） |
| `vault.ready` | ok | Vault 已解锁可用 |
| `vault.sealed` | fail | Vault 处于 sealed 状态，需恢复主密钥后重启/解锁 |
| `vault.unknown` | fail | Vault 状态未知或损坏，需恢复密钥或冷备 |
| `vault.closed` | warn | Vault 已关闭 |
| `vault.unverified` | unknown | 诊断摘要不可达或缺少 vault 字段 |
| `harness.plugins_ok` | ok | 所有已安装 Harness 插件的版本、产物摘要与当前网关地址一致 |
| `harness.plugin_drift` | warn | 已安装插件存在漂移（`missing_version_metadata`、`version_mismatch`、`gateway_url_mismatch`、`artifact_digest_mismatch` 或 `managed_file_modified`）；单个插件建议 `amg setup <harness> --upgrade`，多个插件建议 `amg setup --all --upgrade` |
| `harness.plugins_unverified` | unknown | 无法读取 setup 记录或无法完成漂移检查 |
| `runtime.unknown_launches` | warn | 有在线 Runtime，但 24h 内存在 `unknown` 启动结果，可用 `amg trace <id>` 排查 |
| `channels.not_configured` | not_configured | 无 App 声明 bot-channel 支持 |
| `channels.no_resources` | warn | 支持 bot-channel 但没有注册任何渠道资源 |
| `channels.unbound` | warn | 有资源但均未绑定 owner，建议 `amg resource bind <app> <resource-id> --owner <owner-id>` |
| `channels.partially_bound` | warn | 部分已绑定验证、部分未绑定 |
| `channels.bound_unverified` | warn | 已绑定但尚未完成双向收发验证 |
| `channels.verified` | ok | 所有已声明资源已绑定并验证 |
| `channels.endpoint_missing` | unknown | 网关缺少 `GET /api/v1/channels` |
| `channels.unverified` | unknown | 渠道列表读不到或不可解析 |
| `mail_holds.clear` | ok | 无待领取邮件 |
| `mail_holds.held` | warn | 存在等待 owner 会话接管的滞留邮件 |
| `mail_holds.unverified` | unknown | 诊断摘要不可达或缺少 `mail_holds` |
| `tasks.ok` | ok | 无卡住的 effect 或 24h 孤儿任务 |
| `tasks.attention` | warn | 存在 `pending_effects` 或 `orphaned_24h` |
| `tasks.unknown_effects` | fail | 存在 `unknown_effects`，需用 `amg trace <task-id>` 排查后再重试 |
| `tasks.unverified` | unknown | 诊断摘要不可达或缺少 `tasks` |

### 4. 边界与安全

- **协议比较只对当前 supported 值**：与 `plugin.SupportedProtocolVersion` 逐字比较。
- **harness 自动选择**：`--harness` > `AMG_HARNESS` > 网关给该会话登记的 harness。
- **已安装不等于已接入**：`harness.wired` 需要网关上有该 harness 的活跃会话；同时在 `facts` 中记录 `endpoint_connected` 与 `wake_ready` 真实状态。
- **配置只读**：`config` 检查不会修改配置文件。
- **storage 只测明确给出的本机目录**：`--data-dir` 未给出、或网关 URL 不是 loopback 时不会猜本机路径。
- **凭据脱敏**：`--token-file` 读不到退出 `1`；人读与 JSON 输出均按 `net/url` userinfo 边界抹除凭据，无法解析的 URL 打码为 `[redacted-url]`。

### 5. 退出码

| 退出码 | 含义 |
| :--- | :--- |
| `0` | 没有 `fail`（允许 `warn` / `not_configured` / `unknown`） |
| `2` | 至少一项检查为 `fail`；报告已完整输出 |
| `1` | 命令本身无法运行：参数错误、未知 `--only` 层、token 文件不可读、编码失败 |

---

## 二、`amg status`（别名 `amg whoami`）实时快照

`status` 只陈述实时事实，不做健康判定、不给修复建议；**即使网关不可达仍退出 `0`**。

默认输出为一屏 5 节人读视图（在线 runners/runtimes 统一在此查看，不设独立的 `runner ls` 命令）：

1. **Connection & Identity**：网关 URL（含配置来源 `flag` / `env` / `client` / `default`）、可达性、版本/协议/模式、调用方 `session_id` / `owner_id` / `source` / `state` / `harness` / `workspace`
2. **Agents & Sessions**：活跃/已结束会话数、活跃 endpoint 数、注册 agent 数、Mail Hold 数量（总计 + 当前 owner）
3. **Online Runners / Runtimes**：注册数/在线数及各 runtime 的 `id`、状态、支持 harness 列表
4. **Channels**：来自 `GET /api/v1/channels` 的各 app `supported / bound / verified` 计数及可读资源到 owner 绑定关系
5. **Active Work & Attention**：活跃/准备中任务数、活跃群组数、未读数（有 session 时）、Needs You 数（`GET /api/v1/overview` 可用时）

`--json` 输出向后兼容的 `amg.status.v1` 文档，保留原有 `schema`、`gateway`、`identity`、`runtime` 字段，并新增可选字段 `config_source`、`sessions`、`runtime.runtimes`、`channels`、`work`（后端接口返回 404 或网关不可达时省略未知字段，不用 `0` 冒充）。

```json
{
  "schema": "amg.status.v1",
  "config_source": "default",
  "gateway": { "url": "http://127.0.0.1:17890", "reachable": true, "name": "amg", "version": "...", "protocol": "1", "supported_protocol": "1", "mode": "local", "trusted_network": "..." },
  "identity": { "session_id": "abc", "owner_id": "repo.luna", "source": "flag", "state": "active", "harness": "omp", "workspace": "/work", "title": "omp session abc", "connected": true },
  "sessions": { "active_sessions": 1, "ended_sessions": 0, "agents": 1, "connected_sessions": 1, "mail_holds_total": 0, "mail_holds_mine": 0 },
  "runtime": { "known": true, "registered": 2, "online": 1, "runtimes": [ { "id": "rt-mac", "enabled": true, "online": true, "harnesses": ["omp"] } ] },
  "channels": { "apps": [ { "app_id": "lark", "app_name": "Lark", "supported": true, "bound": 1, "verified": 1, "resources": [] } ] },
  "work": { "active_tasks": 2, "preparing_tasks": 0, "active_groups": 1, "unread": 0, "needs_you": 0 }
}
```
