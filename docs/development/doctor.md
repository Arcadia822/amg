# AMG Doctor 与 Status 诊断契约

`amg doctor` 面向“这台机器和它连的网关到底哪里没配好”，`amg status` 面向“我现在是谁、网关怎么记我”。两者都只读：只调用已有只读 HTTP 接口、读取本机文件，不写网关、不写用户配置、不安装插件、不重启服务。命令本身不代替人做修复。

```sh
amg doctor --json [--url URL] [--session ID] [--harness ID] [--config FILE] [--data-dir PATH] [--token-file PATH] [--timeout 5s]
amg status --json [--url URL] [--session ID] [--token-file PATH] [--timeout 5s]
```

两条命令都要求 `--json`，与 `amg integrations` 一致，只输出机器可读文档，不维护第二套人读文案。环境默认值与其它子命令相同：`AMG_URL`、`AMG_SESSION_ID`、`AMG_TOKEN_FILE`、`AMG_HARNESS`。

---

## 一、`amg doctor` 检查项

每次运行固定输出 10 项检查，顺序固定为 `client.binding`、`client.credential`、`gateway`、`protocol`、`mode`、`config`、`harness`、`runtime`、`triggers`、`storage`。

| 检查 | 建立的事实 | 来源 |
| :--- | :--- | :--- |
| `client.binding` | 持久客户端绑定是否存在、可解析，以及它指向的网关与 token 文件路径 | 本机 `~/.amg/client.json`（或 `AMG_CLIENT_CONFIG`），只读 |
| `client.credential` | token 文件是否可读、是否目录、权限是否私有 | 本机文件，只读 |
| `gateway` | 网关是否可达、身份、版本、协议、模式、可信网络说明 | `GET /api/v1/hello` |
| `protocol` | 网关协议是否等于本 CLI 支持的协议 | hello + 编译期 `plugin.SupportedProtocolVersion` |
| `mode` | 部署模式是否为 `local` / `hub` | hello |
| `config` | `--config` 指定的 serve 配置能否被解析、其插件路径是否存在 | 本机文件，只读 |
| `harness` | 注册表声明的接入方式、能力、检测结果，以及网关是否已有该 harness 的活跃会话 | `internal/harness` 注册表 + 本机只读探测 + `GET /api/v1/subscribers` |
| `runtime` | Runtime 目录声明的执行目标与在线状态 | `GET /api/v1/runtimes` |
| `triggers` | 当前会话最近 24 小时的 `failed` / `unknown` 触发 | `GET /api/v1/subscribers/{id}/triggers` |
| `storage` | 本机 data-dir 的占用（字节、文件数） | 本机文件系统 |

### 1. 状态词

| `status` | 含义 | 退出码影响 |
| :--- | :--- | :--- |
| `ok` | 事实已建立且健康 | 无 |
| `warn` | 事实已建立，需要人处理，但不阻塞 | 无 |
| `fail` | 事实已建立，功能不可用 | 有 |
| `not_configured` | 该能力本来就没部署（空 Runtime 目录、未指定 config/data-dir、未选 harness） | 无 |
| `unknown` | 事实无法建立（网关不可达、无会话身份、远程网关的本地路径、目录不可读） | 无 |

`not_configured` 与 `fail` 严格分开：Runtime 目录没有插件时空列表是 `not_configured`，不是“所有 Runtime 都离线”。后端统计不可得时结论是 `unknown`，绝不以 `0` 冒充。`fail` 计数的唯一来源是 `status: fail`，不存在“空成功”。

### 2. 代码表

| `code` | 状态 | 含义与建议 |
| :--- | :--- | :--- |
| `client.binding_present` | ok | 持久绑定存在且可解析，facts 给出路径、URL、token 文件与 hello 事实 |
| `client.binding_missing` | not_configured | 没有持久绑定，正在使用 loopback 默认值或 `AMG_URL`；可用 `amg connect URL` 固化 |
| `client.binding_invalid` | fail | 绑定文件不可读、非 JSON、schema 不支持或缺少 `url`；修复或删除后重新 `amg connect URL` |
| `client.credential_ready` | ok | token 文件可读且权限私有 |
| `client.credential_none` | not_configured | loopback 网关没有配置 token 文件 |
| `client.credential_missing` | warn | 非 loopback 网关没有配置 token 文件；需要鉴权时补 `--token-file` |
| `client.credential_unreadable` | fail | token 文件不存在或无权限 |
| `client.credential_not_file` | fail | token 路径是目录 |
| `client.credential_permissions` | warn | token 文件带 group/other 权限，建议 `chmod 600` |
| `gateway.ok` | ok | hello 正常 |
| `gateway.identity_unexpected` | warn | 有服务应答但不是 AMG，检查 `--url` |
| `gateway.unreachable` | fail | 连接被拒/无服务，启动 `amg serve` 或改 `--url` |
| `gateway.timeout` | fail | 超过探测期限，检查负载或用更大的 `--timeout` |
| `gateway.permission` | fail | HTTP 401/403，提供 `--token-file` 或走可信网络 |
| `gateway.hello_missing` | fail | `/api/v1/hello` 返回 404，网关过旧或 `--url` 指向别的服务 |
| `gateway.http_error` | fail | 其它非 2xx |
| `gateway.invalid_response` | fail | 响应不是 AMG hello JSON |
| `gateway.probe_failed` | fail | 未归类的探测失败兜底，detail 带原始错误 |
| `gateway.protocol_ok` | ok | 两侧协议一致 |
| `gateway.protocol_unsupported` | fail | 网关协议与本 CLI 支持的协议不同，detail 同时给出两个值 |
| `gateway.protocol_missing` | fail | hello 未携带协议 |
| `gateway.protocol_unverified` | unknown | hello 读取失败，未做比较 |
| `gateway.mode_ok` | ok | 模式为 local 或 hub |
| `gateway.mode_unknown` | warn | 模式不是 local/hub |
| `gateway.mode_unverified` | unknown | hello 读取失败，未读到模式 |
| `config.not_specified` | not_configured | 未给 `--config` |
| `config.valid` | ok | 与 `loadConfig` 相同的解码规则通过 |
| `config.invalid` | fail | JSON 无效、含未知字段或多于一个对象 |
| `config.unreadable` | fail | 文件不存在或无权限 |
| `config.plugin_missing` | warn | 配置里的插件路径不存在 |
| `harness.not_selected` | not_configured | 未指定 harness，且没有可用于推断的会话 |
| `harness.unknown_id` | warn | 注册表没有该 harness 的事实，列出可用 ID |
| `harness.not_installed` | fail | 本机未检测到该 harness，建议取注册表声明的安装命令 |
| `harness.not_wired` | warn | 二进制已安装，但网关上没有它的活跃会话（“已安装未接入”） |
| `harness.issues` | warn | 已安装且已接入，但检测报告了问题 |
| `harness.wired` | ok | 已安装且有活跃会话 |
| `harness.wiring_unverified` | unknown | 已检测到安装，但网关订阅者列表读不到 |
| `runtime.not_configured` | not_configured | Runtime 目录没有任何执行目标 |
| `runtime.online` | ok | 至少一个启用的 Runtime 在线 |
| `runtime.disabled` | warn | 全部 Runtime 被禁用 |
| `runtime.offline` | fail | 有启用的 Runtime 但都离线，detail 带各自错误 |
| `runtime.unverified` | unknown | Runtime 目录读不到或响应不可解析 |
| `runtime.endpoint_missing` | fail | 网关没有 `/api/v1/runtimes` |
| `triggers.ok` | ok | 窗口内无 failed/unknown |
| `triggers.failed` | fail | 窗口内有明确失败，detail 给出触发 ID |
| `triggers.unknown` | warn | 窗口内有无法判定的结果，需按原请求 ID 查询 |
| `triggers.no_identity` | unknown | 没有会话身份，且现有只读接口没有全局触发列表 |
| `triggers.unverified` | unknown | 触发列表读不到或不可解析 |
| `storage.ok` | ok | 已测量且低于阈值 |
| `storage.large` | warn | 超过 1 GiB 复核阈值 |
| `storage.absent` | not_configured | 该 data-dir 不存在 |
| `storage.not_a_directory` | fail | 路径不是目录 |
| `storage.unreadable` | unknown | 无权限或读取中断 |
| `storage.not_specified` | unknown | 未给 `--data-dir`，CLI 不猜测网关的数据目录 |
| `storage.remote_gateway` | unknown | 网关 URL 非 loopback，本机路径不能当作它的存储 |

### 3. 边界

- **协议比较只对当前 supported 值**：本 CLI 用编译期 `plugin.SupportedProtocolVersion` 与 hello 的 `protocol` 逐字比较；不一致时只说明两个具体值，不推断“所有版本都不兼容”，也不尝试降级协商。
- **harness 自动选择**：`--harness` > `AMG_HARNESS` > 网关给该会话登记的 harness；三者都没有时是 `harness.not_selected`，不遍历本机去猜。
- **已安装不等于已接入**：`DetectionResult.Installed` 只说明二进制存在；`harness.wired` 需要网关上有该 harness 的活跃会话。存在此类配置路径只作为事实列出，不据此宣称宿主已加载。
- **配置只读**：`config` 检查用与 `loadConfig` 相同的解码规则（含 `DisallowUnknownFields`、单一对象）验证，但不产生安装、注册或写入副作用。
- **storage 只测明确给出的本机目录**：`--data-dir` 未给出、或网关 URL 不是 loopback 时一律 `unknown`。远程 Hub 的本机路径不会被描述成它的磁盘占用。
- **建议可执行**：`suggestion` 只包含真实存在的命令（`amg serve`、`amg connect`、`amg setup`、`amg plugin install/enable`、`amg integrations --json`）或注册表声明的安装命令；doctor 只给出建议，不在探测时自动执行 `amg setup`，也不代替人写文件。
- **凭据**：`--token-file` 读不到是命令错误（退出 1），不会退化成未鉴权的静默探测；解析发生在 flag 解析之后，显式凭据优先于环境变量与持久绑定；持久绑定的 token 只在目标 URL 与绑定网关一致时继承，跨网关不发送。报告、detail 与错误文本按 `net/url` 解析出的 userinfo 边界整段抹除（凭据内含原始 `@` 也不会漏出后半段），无法解析的 URL 整体打码为 `[redacted-url]`，请求构造失败只报告 `invalid gateway URL`，避免解析器在 URL 外再次引用错误的凭据片段；stdout 不含凭据值。

### 4. 退出码

| 退出码 | 含义 |
| :--- | :--- |
| `0` | 没有 `fail`（允许 `warn` / `not_configured` / `unknown`） |
| `2` | 至少一项检查为 `fail`；JSON 已完整输出 |
| `1` | 命令本身无法运行：参数错误、缺少 `--json`、编码失败 |

`2` 与 `1` 分开，脚本可以区分“诊断出问题”和“诊断没跑起来”。

---

## 二、`amg status` 自我快照

`status` 只回答“当前身份与网关对它的事实”，不做检查、不给建议、不重复 doctor 的策略判断。

```json
{
  "schema": "amg.status.v1",
  "gateway": { "url": "http://127.0.0.1:17890", "reachable": true, "name": "amg", "version": "...", "protocol": "1", "supported_protocol": "1", "mode": "local", "trusted_network": "..." },
  "identity": { "session_id": "abc", "source": "flag", "state": "active", "harness": "omp", "workspace": "/work", "title": "omp session abc" },
  "runtime": { "known": true, "registered": 2, "online": 1 }
}
```

| `identity.state` | 含义 |
| :--- | :--- |
| `no_identity` | 未提供会话身份；不会伪造 active session，`session_id` 为空 |
| `active` | 网关确认该 session 未结束 |
| `ended` | 会话已结束；ended 不可复活 |
| `not_registered` | 网关没有该 ID |
| `not_a_session` | 该 ID 是 agent 等非 session 订阅者 |
| `unverified` | 网关订阅者列表读不到，身份无法确认 |

- `identity.source`：`flag`、`env`、`none`，说明 ID 来自哪里。
- `runtime.known=false` 时 `registered` / `online` 省略，不用 0 冒充未知。
- 网关不可达时 `gateway.reachable=false` 并带 `gateway.error`，命令仍退出 0：这是快照事实，健康判定属于 `amg doctor`。

---

## 三、验证记录

本地实测（macOS，隔离临时网关 `127.0.0.1:17931`，data-dir 在 `/tmp` 下）：

| 场景 | 结果 |
| :--- | :--- |
| 网关未启动 | `gateway.unreachable`，协议/模式/运行时为 `unknown`，退出码 2 |
| 真实网关 hello | `gateway.ok` + `protocol.ok` + `mode.ok`，Runtime 空目录为 `not_configured`，退出码 0 |
| 未知协议 HTTP fixture | `gateway.protocol_unsupported`，detail 同时给出 `99` 与本 CLI 的 `1`，退出码 2；fixture 无 harness/runtime，两项不会变 `ok` |
| 404 / 403 / 非 JSON 应答 | 分别为 `gateway.hello_missing` / `gateway.permission` / `gateway.invalid_response` |
| 超时 fixture | `gateway.timeout`，`reachable=false` |
| 本机 omp 检测 | `installed=true`、版本 18.12.6、检测到 `~/.omp/agent/sessions`，无活跃会话 → `harness.not_wired`（warn） |
| 注册 omp 会话后 | `harness.wired`（ok），`triggers.ok`，`status` 为 `active` |
| 坏 config / 未知字段 / 缺插件 | `config.invalid` / `config.invalid` / `config.plugin_missing`，文件内容未被修改 |
| 远程 URL + 本地 data-dir | `storage.remote_gateway`（unknown），不把它当作远端磁盘 |
| 不存在的 data-dir / 不可读目录 / 文件路径 | `storage.absent` / `storage.unreadable` / `storage.not_a_directory` |
| 带 `--token-file` 运行 | Authorization 正常发出，stdout 不含凭据内容 |
| `--url` 内嵌 userinfo（含凭据内原始 `@`、percent-encode） | 报告的 `gateway.url` 与错误文本去掉整个 userinfo，不出现凭据值；无法解析的 URL 整体打码为 `[redacted-url]` |
| 读取不到的 `--token-file` | 命令错误、退出 1，不发未鉴权探测 |

上述场景的行为断言固化在 `cmd/amg/doctor_test.go` 与 `cmd/amg/status_test.go`：断言 JSON 结构与退出码，不对整段输出做文本快照。
